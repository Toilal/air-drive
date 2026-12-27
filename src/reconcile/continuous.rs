//! Continuous reconciliation.
//!
//! Two entry points consumed by the daemon's main loop:
//!
//! - [`apply_local`] — `WatchEvent` → SQL inserts into `pending_operation`.
//! - [`apply_batch`] — `RemoteBatch` → same, on the Drive side, one [`apply_remote`] for
//!   each change.
//!
//! Both consult `sync_item` to suppress echoes (a change we caused via our own
//! upload) and to represent native Google Docs as local shortcut files
//! ([`crate::reconcile::shortcut`]).
//!
//! The functions are stateless beyond the database, but for what was applied of a batch
//! that comes again ([`Applied`]). They don't talk to the engine; the dispatcher
//! (`daemon::runtime`) does.

use std::collections::HashMap;
use std::path::Path;

use globset::GlobSet;

use crate::config::SymlinkPolicy;
use crate::daemon::in_flight::InFlightOps;
use crate::drive::changes::{FileSnapshot, FolderRef, RemoteBatch, RemoteChange};
use crate::error::{Error, Result};
use crate::reconcile::{conflict, links, shortcut};
use crate::state::Db;
use crate::state::cursor;
use crate::state::items::{self, ItemId, ItemKind, ItemState, NewSyncItem, SyncItem};
use crate::state::mapping::MappingId;
use crate::state::ops::{self, Operation};
use crate::state::renames;
use crate::state::unix_now;
use crate::watch::{LocalKind, WatchEvent, classify_local, has_ignored_name};

/// Have the deletion of what was at `rel`, `item`, follow on Drive. Returns whether its row is
/// dropped at once, as Drive never had it.
async fn delete_item(
    db: &Db,
    mapping_id: MappingId,
    rel: &str,
    item: Option<SyncItem>,
) -> Result<bool> {
    // Conflict cleanup: if the deleted path is one side of an open
    // conflict_record, the user just resolved it — drop the row.
    conflict::cleanup_on_local_delete(db, rel).await?;
    if let Some(item) = item {
        if item.trashed_at.is_some() {
            // The row is a tombstone: this Deleted event is the echo of our
            // own local removal after a remote trash. Keep the tombstone
            // (it anchors a future restore) and do NOT propagate a delete
            // back to Drive — that would be a feedback loop (#8).
            return Ok(false);
        }
        if ops::is_local_delete_pending(db.connection(), mapping_id, rel).await? {
            // Echo of a removal still being carried out, of this item or of
            // a folder above it: its rows are not settled yet.
            return Ok(false);
        }
        if item.is_import_pending()
            || ops::is_queued(db.connection(), item.id, Operation::WriteShortcut).await?
        {
            // What was removed is something else, which was at this path before.
            return Ok(false);
        }
        let conn = db.connection();
        if item.remote_id.is_none() {
            return renames::drop_never_sent(conn, item.id, unix_now()).await;
        }
        ops::enqueue(conn, item.id, Operation::DeleteRemote, None, unix_now()).await?;
    }
    Ok(false)
}

/// Convert a `WatchEvent` into `pending_operation` rows. `symlinks` decides how
/// symlinks encountered while rescanning a new directory are treated. A file whose name matches
/// `ignore` is never sent.
pub async fn apply_local(
    event: WatchEvent,
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    ignore: &GlobSet,
    symlinks: SymlinkPolicy,
) -> Result<()> {
    match event {
        WatchEvent::Created(p) | WatchEvent::Modified(p) => {
            if links::find(local_root, &strip_root(&p, local_root)?, symlinks).is_some() {
                // The watcher also reports what changes in the folder a link leads to.
                return Ok(());
            }
            if p.is_dir() {
                let rel = strip_root(&p, local_root)?;
                enqueue_local_dir(db, mapping_id, &rel).await?;
                // inotify new-dir race: a file created inside a brand-new
                // directory can land before `notify` registers the recursive
                // watch on it, so the file's own Created event is never
                // delivered. Walk the new dir and enqueue everything already
                // inside it (parent-first) so nothing is silently dropped, but the files to ignore.
                for (child_rel, is_dir) in walk_subtree(&p, local_root, symlinks)? {
                    if is_dir {
                        enqueue_local_dir(db, mapping_id, &child_rel).await?;
                    } else if has_ignored_name(Path::new(&child_rel), ignore) {
                        keep_on_drive(db, mapping_id, &child_rel).await?;
                    } else {
                        enqueue_local_file(db, mapping_id, local_root, &child_rel).await?;
                    }
                }
                return Ok(());
            }
            if !p.is_file() {
                // Neither a regular file nor a directory — it vanished between the
                // event and now, or it's a special file. Nothing to do.
                return Ok(());
            }
            let rel = strip_root(&p, local_root)?;
            if has_ignored_name(&p, ignore) {
                return keep_on_drive(db, mapping_id, &rel).await;
            }
            enqueue_local_file(db, mapping_id, local_root, &rel).await?;
        }

        WatchEvent::Deleted(p) => {
            let rel = strip_root(&p, local_root)?;
            if links::is_below(local_root, &rel, symlinks) {
                return Ok(());
            }
            let item = items::get_by_relative_path(db.connection(), mapping_id, &rel).await?;
            // A move out of the tree is reported about a second late: the path may
            // hold a new item by now, whose own event the debouncer may have merged
            // into this one.
            if let Some(found) = classify_local(&p, local_root, symlinks)
                && item.as_ref().is_none_or(|i| same_kind(i.kind, found))
            {
                return Box::pin(apply_local(
                    WatchEvent::Modified(p),
                    db,
                    mapping_id,
                    local_root,
                    ignore,
                    symlinks,
                ))
                .await;
            }
            let is_dropped = delete_item(db, mapping_id, &rel, item).await?;
            // A folder where it was a file, or the reverse.
            if is_dropped && std::fs::symlink_metadata(&p).is_ok() {
                let created = WatchEvent::Created(p);
                let applied = apply_local(created, db, mapping_id, local_root, ignore, symlinks);
                return Box::pin(applied).await;
            }
        }

        WatchEvent::DeletedIfDir(p) => {
            let rel = strip_root(&p, local_root)?;
            let item = items::get_by_relative_path(db.connection(), mapping_id, &rel).await?;
            if classify_local(&p, local_root, symlinks) == Some(LocalKind::Dir) {
                // A new folder, whose own event the debouncer may have merged into
                // this one.
                let modified = WatchEvent::Modified(p);
                let applied = apply_local(modified, db, mapping_id, local_root, ignore, symlinks);
                return Box::pin(applied).await;
            }
            // A file that took its place has an ignored name, and is not sent.
            if item.as_ref().is_some_and(|i| i.kind == ItemKind::Dir)
                && !links::is_below(local_root, &rel, symlinks)
            {
                delete_item(db, mapping_id, &rel, item).await?;
            }
        }

        // These are for the daemon, which looks for what changed ([`crate::reconcile::missed`]).
        WatchEvent::Lost(_) | WatchEvent::Checkpoint(_) => {}

        WatchEvent::Renamed { from, to } => {
            let from_rel = strip_root(&from, local_root)?;
            let to_rel = strip_root(&to, local_root)?;
            let event = match (
                links::is_below(local_root, &from_rel, symlinks),
                links::is_below(local_root, &to_rel, symlinks),
            ) {
                (false, false) => None,
                (true, _) => Some(WatchEvent::Created(to.clone())),
                (false, true) => Some(WatchEvent::Deleted(from.clone())),
            };
            if let Some(event) = event {
                return Box::pin(apply_local(
                    event, db, mapping_id, local_root, ignore, symlinks,
                ))
                .await;
            }
            let item = items::get_by_relative_path(db.connection(), mapping_id, &from_rel).await?;
            match item {
                Some(item)
                    if !conflict::set_aside(db, local_root, item.id, &from_rel, &to_rel)
                        .await? =>
                {
                    if item.kind == ItemKind::File
                        && classify_local(&to, local_root, symlinks) == Some(LocalKind::File)
                        && conflict::yield_to_new_on_drive(db, local_root, &item, &to_rel).await?
                    {
                        return Ok(());
                    }
                    let conn = db.connection();
                    renames::follow_local(conn, item.id, &to_rel, unix_now()).await?;
                    // The start-up scan missed them at their former path.
                    for item in renames::with_queued_deletion(conn, mapping_id, &to_rel).await? {
                        let found = classify_local(
                            &local_root.join(&item.relative_path),
                            local_root,
                            symlinks,
                        );
                        if found.is_some_and(|found| same_kind(item.kind, found))
                            && !links::is_below(local_root, &item.relative_path, symlinks)
                        {
                            ops::cancel_remote_delete(conn, &item).await?;
                        }
                    }
                }
                _ => {
                    // Renamed from outside the watched tree (or the daemon never saw
                    // `from`), or the local version of a conflict: `from` stays the
                    // path of the Drive file. Treat as a fresh create at `to`.
                    return Box::pin(apply_local(
                        WatchEvent::Created(to),
                        db,
                        mapping_id,
                        local_root,
                        ignore,
                        symlinks,
                    ))
                    .await;
                }
            }
        }
    }
    Ok(())
}

fn same_kind(kind: ItemKind, found: LocalKind) -> bool {
    matches!(
        (kind, found),
        (ItemKind::File, LocalKind::File) | (ItemKind::Dir, LocalKind::Dir)
    )
}

/// Persist a local directory as a `kind='dir'` item and enqueue its remote
/// creation. Idempotent: of a directory we already track, only a pending deletion is
/// cancelled.
async fn enqueue_local_dir(db: &Db, mapping_id: MappingId, rel: &str) -> Result<()> {
    let existing = items::get_by_relative_path(db.connection(), mapping_id, rel).await?;
    if let Some(item) = existing {
        if item.kind == ItemKind::Dir {
            ops::cancel_remote_delete(db.connection(), &item).await?;
        }
    } else {
        items::insert_with_operation(
            db.connection(),
            &NewSyncItem {
                mapping_id,
                relative_path: rel.to_owned(),
                kind: ItemKind::Dir,
                remote_id: None,
                size: None,
                md5: None,
                local_inode: None,
                last_synced_at: 0,
                state: ItemState::PendingLocal,
            },
            Operation::CreateDirRemote,
            None,
            unix_now(),
        )
        .await?;
    }
    Ok(())
}

/// Cancel the deletion on Drive of a file that is back here and whose name is ignored: Drive can
/// have it, but nothing of it is sent.
pub(super) async fn keep_on_drive(db: &Db, mapping_id: MappingId, rel: &str) -> Result<()> {
    let item = items::get_by_relative_path(db.connection(), mapping_id, rel).await?;
    if let Some(item) = item.filter(|item| item.kind == ItemKind::File) {
        ops::cancel_remote_delete(db.connection(), &item).await?;
    }
    Ok(())
}

/// Enqueue an upload for a local file. A shortcut pointer (native Google Doc) is
/// never uploaded back; a tracked file re-uploads on its existing row; an
/// unknown file is recorded `pending_local` first. No fingerprinting here — the
/// dispatcher hashes once just before uploading and skips a no-op.
async fn enqueue_local_file(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    rel: &str,
) -> Result<()> {
    match items::get_by_relative_path(db.connection(), mapping_id, rel).await? {
        Some(item) => {
            if shortcut::is_back(&item, &local_root.join(rel)).await {
                ops::cancel_remote_delete(db.connection(), &item).await?;
            }
            if item.state != ItemState::Skipped {
                ops::enqueue(
                    db.connection(),
                    item.id,
                    Operation::Upload,
                    None,
                    unix_now(),
                )
                .await?;
            }
        }
        None if shortcut::is_shortcut(&local_root.join(rel)).await => {}
        None => queue_new_file(db, mapping_id, rel, None).await?,
    }
    Ok(())
}

/// Record a local file that is not on Drive, and queue its upload from `rel`, which no row may
/// have. `payload` is that of the operation.
pub(super) async fn queue_new_file(
    db: &Db,
    mapping_id: MappingId,
    rel: &str,
    payload: Option<&str>,
) -> Result<()> {
    items::insert_with_operation(
        db.connection(),
        &NewSyncItem {
            mapping_id,
            relative_path: rel.to_owned(),
            kind: ItemKind::File,
            remote_id: None,
            size: None,
            md5: None,
            local_inode: None,
            last_synced_at: 0,
            state: ItemState::PendingLocal,
        },
        Operation::Upload,
        payload,
        unix_now(),
    )
    .await
}

/// Walk every descendant of `dir` (a path under `local_root`), returning
/// `(relative_path, is_dir)` sorted parent-first so a directory is always
/// enqueued before its children. Skips the staging directory and a desktop trash;
/// symlinks are handled per `symlinks` ([`classify_local`]), mirroring the watcher.
fn walk_subtree(
    dir: &Path,
    local_root: &Path,
    symlinks: SymlinkPolicy,
) -> Result<Vec<(String, bool)>> {
    let mut out = Vec::new();
    let mut visited = std::collections::HashSet::new();
    collect_subtree(dir, local_root, symlinks, &mut visited, &mut out)?;
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

fn collect_subtree(
    dir: &Path,
    local_root: &Path,
    symlinks: SymlinkPolicy,
    visited: &mut std::collections::HashSet<std::path::PathBuf>,
    out: &mut Vec<(String, bool)>,
) -> Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(Error::Io(e)),
    };
    for entry in entries {
        let entry = entry.map_err(Error::Io)?;
        let path = entry.path();
        if entry.file_name().to_str() == Some(crate::engine::staging::PARTIAL_DIR)
            || crate::trash::is_in_trash(&path, local_root)
        {
            continue;
        }
        let rel = strip_root(&path, local_root)?;
        match classify_local(&path, local_root, symlinks) {
            Some(LocalKind::Dir) => {
                out.push((rel, true));
                // Loop guard: when following symlinks, descend into each
                // canonical dir at most once so a link cycle can't recurse
                // forever. `Skip` never follows a link, so it descends freely.
                let descend = match symlinks {
                    SymlinkPolicy::Follow => match std::fs::canonicalize(&path) {
                        Ok(canon) => visited.insert(canon),
                        Err(_) => false,
                    },
                    SymlinkPolicy::Skip => true,
                };
                if descend {
                    collect_subtree(&path, local_root, symlinks, visited, out)?;
                }
            }
            Some(LocalKind::File) => out.push((rel, false)),
            None => {}
        }
    }
    Ok(())
}

/// The last change applied to each Drive item since the cursor is held.
#[derive(Default)]
pub struct Applied(HashMap<String, RemoteChange>);

/// Apply a batch of remote changes, then advance the cursor. Returns whether something was
/// applied.
///
/// The cursor stays when a change fails or waits for its path, for the poller to fetch it
/// again. As when other changes are held back, the same batch then comes at each poll: what is
/// in `applied` is not applied again, as each time would queue its operations once more.
pub async fn apply_batch(
    batch: RemoteBatch,
    applied: &mut Applied,
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    in_flight: &InFlightOps,
) -> bool {
    let mut all_applied = true;
    let mut any_applied = false;
    for change in &batch.changes {
        if applied.0.get(&change.file_id) == Some(change) {
            continue;
        }
        match apply_remote(change.clone(), db, mapping_id, local_root, in_flight).await {
            Ok(()) => {
                any_applied = true;
                applied.0.insert(change.file_id.clone(), change.clone());
            }
            Err(e) => {
                all_applied = false;
                tracing::warn!(error = %e, "apply_remote failed; cursor will not advance past this batch");
            }
        }
    }
    for change in &batch.changes {
        match waits_for_its_path(change, db, mapping_id, local_root).await {
            Ok(false) => continue,
            Ok(true) => tracing::debug!(file_id = %change.file_id, "waits for its path"),
            Err(e) => tracing::warn!(error = %e, "failed to look for the item of a change"),
        }
        applied.0.remove(&change.file_id);
        all_applied = false;
    }
    let Some(new_token) = batch.new_token.filter(|_| all_applied) else {
        return any_applied;
    };
    applied.0.clear();
    if let Err(e) = cursor::set(db.connection(), mapping_id, &new_token, unix_now()).await {
        tracing::warn!(error = %e, "failed to persist new cursor");
    }
    any_applied
}

/// Whether a change was left out until a path is settled: that of a file that is new on Drive,
/// because of another one that leaves it, as when an application saves by a new file of the same
/// name, or that of an item back on Drive at a path it is leaving here.
async fn waits_for_its_path(
    change: &RemoteChange,
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
) -> Result<bool> {
    let conn = db.connection();
    let Some(file) = &change.file else {
        return Ok(false);
    };
    if change.removed || file.trashed {
        return Ok(false);
    }
    let known = items::get_by_remote_id(conn, &change.file_id).await?;
    if known.is_none() && (file.is_folder() || file.md5.is_none()) {
        return Ok(false);
    }
    let on_drive = change.relative_path.clone();
    let known = known.as_ref();
    let path = local_path_of(db, mapping_id, &change.folders, on_drive, file, known).await?;
    let Some(path) = path else {
        return Ok(false);
    };
    if let Some(item) = known {
        return Ok(
            item.relative_path == path && ops::is_local_rename_underway(conn, item.id).await?
        );
    }
    let Some(row) = items::get_by_relative_path(conn, mapping_id, &path).await? else {
        return Ok(true);
    };
    Ok(row.remote_id.is_some()
        && (row.trashed_at.is_some() && !is_created_again(db, local_root, &row).await?
            || ops::is_queued(conn, row.id, Operation::DeleteLocal).await?
            || ops::is_queued(conn, row.id, Operation::RenameLocal).await?))
}

/// Convert a `RemoteChange` into `pending_operation` rows. Filters native
/// Google Docs, our own in-flight ops ([`InFlightOps`]), and post-echo md5
/// matches.
pub async fn apply_remote(
    change: RemoteChange,
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    in_flight: &InFlightOps,
) -> Result<()> {
    // First gate: is this an echo of a write the dispatcher is performing
    // right now? Eliminates the race between `engine.update` returning and
    // the dispatcher persisting the new fingerprint to `sync_item`.
    if in_flight.skips(&change) {
        tracing::debug!(file_id = %change.file_id, "skipping in-flight echo");
        return Ok(());
    }
    // Drive tells that the creation of a file went through before its upload does. If it is
    // gone again, the upload creates another one.
    if let Some((item, creation)) = ops::created_by(db.connection(), &change.file_id).await? {
        let Some(file) = change.file.as_ref().filter(|file| !file.trashed) else {
            tracing::debug!(file_id = %change.file_id, "skipping a file being created");
            return Ok(());
        };
        let (size, md5) = (file.size, file.md5.as_deref());
        renames::link_creation(db.connection(), item, &creation, size, md5, unix_now()).await?;
    }

    if change.removed {
        // Permanent delete / loss of access (NOT a trash). The file is gone for
        // good, so remove the local copy and drop the row — no tombstone, since
        // there's nothing to restore.
        if let Some(item) = items::get_by_remote_id(db.connection(), &change.file_id).await? {
            if item.trashed_at.is_none() {
                enqueue_local_delete(db, item.id, false).await?;
            } else if !is_created_again(db, local_root, &item).await? {
                // The local copy went when the file was trashed. A file recreated
                // there since keeps the row, on which it is uploaded.
                items::delete(db.connection(), item.id).await?;
            }
        }
        return Ok(());
    }

    let Some(file) = change.file else {
        return Ok(());
    };

    if file.trashed {
        // A trash surfaces as a normal change with the file still present. Treat
        // it as a removal of the local copy. The rows of files, including those in
        // a trashed folder, are kept as tombstones so a later restore (an untrash →
        // non-trashed change) re-links to them.
        if let Some(item) = items::get_by_remote_id(db.connection(), &change.file_id).await? {
            if item.trashed_at.is_none() {
                enqueue_local_delete(db, item.id, true).await?;
            }
            // else: already tombstoned — echo of our own trash handling.
        }
        return Ok(());
    }

    // The item is live on Drive: a removal still queued, such as one retried while
    // the desktop trash is full, must not run after a restore.
    let known = items::get_by_remote_id(db.connection(), &change.file_id).await?;
    let Some(rel) = local_path_of(
        db,
        mapping_id,
        &change.folders,
        change.relative_path,
        &file,
        known.as_ref(),
    )
    .await?
    else {
        tracing::debug!(file_id = %file.id, "replaced locally, its deletion is on its way");
        return Ok(());
    };
    match known {
        Some(item) => {
            ops::cancel_local_delete(db.connection(), item.id).await?;
            if item.relative_path == rel {
                ops::cancel_local_rename(db.connection(), item.id).await?;
                if ops::is_local_rename_underway(db.connection(), item.id).await? {
                    // The change is read again once the rename is over, and undoes it.
                    tracing::debug!(file_id = %file.id, "waits for the rename that has begun");
                    return Ok(());
                }
            }
        }
        None => release_tombstoned_path(db, mapping_id, local_root, &rel).await?,
    }

    if file.is_folder() {
        match items::get_by_remote_id(db.connection(), &change.file_id).await? {
            None if items::get_by_relative_path(db.connection(), mapping_id, &rel)
                .await?
                .is_some() =>
            {
                // We already track something at this path but not under this
                // remote id: it's the echo of a folder WE just created locally,
                // whose `CreateDirRemote` hasn't linked the remote id yet. Re-
                // creating it locally would churn / risk a duplicate (#21). The
                // pending op owns the remote-id link; suppress the echo.
                tracing::debug!(
                    relative_path = %rel,
                    "suppressing echo of locally-created folder (remote id not yet linked)"
                );
            }
            None => {
                // Brand-new folder → persist as kind='dir' and enqueue a local mkdir.
                items::insert_with_operation(
                    db.connection(),
                    &NewSyncItem {
                        mapping_id,
                        relative_path: rel,
                        kind: ItemKind::Dir,
                        remote_id: Some(file.id.clone()),
                        size: None,
                        md5: None,
                        local_inode: None,
                        last_synced_at: 0,
                        state: ItemState::PendingLocal,
                    },
                    Operation::CreateDirLocal,
                    None,
                    unix_now(),
                )
                .await?;
            }
            Some(existing) if existing.relative_path != rel => {
                // Known folder whose path changed on Drive → renamed or moved.
                // Propagate locally; the descendants follow on disk and are
                // rewritten in the DB by the dispatcher (no per-child events).
                enqueue_local_rename(db, &existing, &rel, &change.folders).await?;
            }
            Some(_) => { /* same path — echo of a folder we created; nothing to do */ }
        }
        return Ok(());
    }
    if shortcut::is_native(&file.mime_type) {
        // Native Google Doc/Sheet/Slide: no md5, no opaque byte stream. Instead of
        // skipping silently we materialise a local shortcut file (issue #3). Its
        // path is the doc's path plus a per-type extension (`Notes` → `Notes.gdoc`),
        // and its `sync_item` is marked `skipped` so the local watcher never tries
        // to upload the pointer and `status` can surface it.
        match items::get_by_remote_id(db.connection(), &change.file_id).await? {
            None => {
                let payload = shortcut_payload(&file.mime_type, &file.id);
                items::insert_with_operation(
                    db.connection(),
                    &NewSyncItem {
                        mapping_id,
                        relative_path: rel,
                        kind: ItemKind::File,
                        remote_id: Some(file.id.clone()),
                        size: None,
                        md5: None,
                        local_inode: None,
                        last_synced_at: 0,
                        state: ItemState::Skipped,
                    },
                    Operation::WriteShortcut,
                    Some(&payload),
                    unix_now(),
                )
                .await?;
            }
            Some(existing) if existing.trashed_at.is_some() => {
                // Restored from trash → clear the tombstone and re-write the pointer.
                let payload = shortcut_payload(&file.mime_type, &file.id);
                let op = Operation::WriteShortcut;
                revive_tombstone(db, local_root, &existing, &rel, op, &payload).await?;
            }
            Some(existing) if existing.relative_path != rel => {
                // The doc was renamed on Drive → rename the local shortcut to match.
                enqueue_local_rename(db, &existing, &rel, &change.folders).await?;
            }
            Some(_) => { /* unchanged (e.g. a content edit) — the pointer is stable */ }
        }
        return Ok(());
    }
    let Some(remote_md5) = file.md5.clone() else {
        return Ok(());
    };
    let remote_size = file.size.unwrap_or(0);

    match items::get_by_remote_id(db.connection(), &change.file_id).await? {
        Some(item) => {
            // Restore: the row is a tombstone (file was trashed on Drive, local
            // copy removed) and the file is back. Clear the tombstone and
            // re-download to where Drive has it now, usually the original path —
            // re-using this row, so no duplicate is created (#8). Checked before echo suppression because
            // a restore usually carries the same md5 the row still remembers.
            if item.trashed_at.is_some() {
                let payload = ops::encode_payload(&ops::DownloadPayload {
                    remote_id: file.id.clone(),
                    size: remote_size,
                    md5: remote_md5.clone(),
                });
                let op = Operation::Download;
                return revive_tombstone(db, local_root, &item, &rel, op, &payload).await;
            }
            // The content is the last one synced, or our own: that of an upload whose answer
            // was lost, which is still queued and settles it.
            let is_known = item.md5.as_deref() == Some(remote_md5.as_str())
                && item.size == Some(remote_size)
                || ops::maybe_sent(db.connection(), item.id)
                    .await?
                    .contains(&remote_md5);
            // Rename / move: the file's resolved path changed. Propagate the move
            // locally (mirrors the folder + gdoc rename branches) instead of
            // letting echo suppression swallow a pure rename (same md5). After
            // our OWN local rename, this row already has the new path, so the echo
            // resolves to the same path and skips this branch.
            if rel != item.relative_path {
                // Distinguish a parent-folder rename from a genuine file move.
                // When a folder is renamed in place on Drive its children keep
                // the same parent id but their resolved path changes, and Drive
                // may deliver only the child's change (or deliver it before the
                // folder's). Moving the child on its own would strand the emptied
                // old directory and make the local watcher re-upload it as a brand
                // new folder (#19). So if the file's current parent id still
                // matches the directory we track at its OLD parent path, the
                // *directory* was renamed: enqueue the subtree rename for that
                // directory. It is idempotent across siblings and carries every
                // child, so the old directory is removed rather than left behind.
                // The file is then only renamed when its own name changed too.
                let old_parent = parent_dir(&item.relative_path);
                let new_parent = parent_dir(&rel);
                if old_parent != new_parent
                    && !old_parent.is_empty()
                    && let Some(parent_id) = file.parents.first()
                    && let Some(dir) =
                        items::get_by_relative_path(db.connection(), mapping_id, old_parent).await?
                    && dir.remote_id.as_deref() == Some(parent_id.as_str())
                {
                    let above = change.folders.split_last().map_or(&[][..], |(_, f)| f);
                    enqueue_local_rename(db, &dir, new_parent, above).await?;
                    // A name it had on Drive meanwhile can still be queued.
                    if file_name(&rel) != file_name(&item.relative_path)
                        || ops::is_queued(db.connection(), item.id, Operation::RenameLocal).await?
                    {
                        enqueue_local_rename(db, &item, &rel, &change.folders).await?;
                    }
                } else {
                    enqueue_local_rename(db, &item, &rel, &change.folders).await?;
                }
                // Rename + content edit: also pull the new bytes. A pure rename
                // skips the Download.
                if !is_known {
                    let dl = ops::encode_payload(&ops::DownloadPayload {
                        remote_id: file.id.clone(),
                        size: remote_size,
                        md5: remote_md5.clone(),
                    });
                    ops::enqueue(
                        db.connection(),
                        item.id,
                        Operation::Download,
                        Some(&dl),
                        unix_now(),
                    )
                    .await?;
                }
                return Ok(());
            }
            // Echo suppression: a notification of our own upload — nothing to do.
            if is_known {
                return Ok(());
            }
            // Conflict detection, by comparing the local file's CURRENT md5 to
            // both the last-synced fingerprint and the remote md5:
            //   - local == remote → the on-disk content already matches the
            //     remote. This is a re-delivery of a change we already applied
            //     (the change feed can hand us the same entry again before the
            //     Download's dispatcher has persisted the new fingerprint to
            //     `sync_item`). Not a conflict and nothing to pull — skip, so we
            //     don't open a spurious conflict against bytes that already agree.
            //   - local != last_synced → both sides drifted independently →
            //     queue the Download, so the remote keeps the canonical name (Q2:
            //     remote keeps canonical), then open a conflict (record it, rename
            //     the local copy).
            //   - otherwise → local untouched, a pure remote update → Download.
            // What a symlink leads to is only looked at by the Download, which knows whether
            // links are followed.
            let canonical_local = local_root.join(&item.relative_path);
            let mut is_conflict = false;
            if canonical_local.is_file()
                && !links::is_linked(local_root, &item.relative_path)
                && let Some(last_synced_md5) = item.md5.as_deref()
            {
                match crate::reconcile::fingerprint::compute_local(&canonical_local).await {
                    Ok((_, local_md5)) if local_md5 == remote_md5 => return Ok(()),
                    Ok((_, local_md5)) => is_conflict = local_md5 != last_synced_md5,
                    Err(e) => tracing::warn!(
                        error = %e,
                        path = %canonical_local.display(),
                        "could not fingerprint local for conflict check; treating as remote-only update"
                    ),
                }
            }
            // Real divergence — enqueue a Download to pull the new content.
            let payload = ops::encode_payload(&ops::DownloadPayload {
                remote_id: file.id.clone(),
                size: remote_size,
                md5: remote_md5.clone(),
            });
            ops::enqueue(
                db.connection(),
                item.id,
                Operation::Download,
                Some(&payload),
                unix_now(),
            )
            .await?;
            // Only once the Download is queued: without it, the start-up scan would take the
            // file set aside for deleted. It opens the conflict itself when this fails, so the
            // change is not to be read again, which would queue another one at each poll.
            if is_conflict
                && let Err(e) = conflict::open_conflict(db, &item, local_root, unix_now()).await
            {
                tracing::warn!(
                    error = %e,
                    path = %canonical_local.display(),
                    "could not open a conflict; leaving it to the download"
                );
            }
        }
        None => {
            // Brand-new remote file. The poller already walked the parent chain
            // and packaged the full relative path into `change.relative_path`,
            // so a nested create (`docs/spec.txt` on Drive) lands at the right
            // place locally rather than being flattened to `<root>/spec.txt`.
            // Echo of our own local create: a file we already track at this path
            // but not yet under this remote id (its `Upload` hasn't linked it).
            // Re-downloading it would duplicate/churn the freshly-uploaded file
            // (#21), and inserting a second row at `rel` would hit the unique
            // index. Suppress; the pending upload op owns the remote-id link.
            if items::get_by_relative_path(db.connection(), mapping_id, &rel)
                .await?
                .is_some()
            {
                tracing::debug!(
                    relative_path = %rel,
                    "suppressing echo of locally-created file (remote id not yet linked)"
                );
                return Ok(());
            }
            import_file(db, mapping_id, &rel, &file.id, remote_size, &remote_md5).await?;
        }
    }
    Ok(())
}

/// Record a file of Drive that is new here, and queue its download to `rel`, which no row
/// may have.
pub(super) async fn import_file(
    db: &Db,
    mapping_id: MappingId,
    rel: &str,
    remote_id: &str,
    size: i64,
    md5: &str,
) -> Result<()> {
    let payload = ops::encode_payload(&ops::DownloadPayload {
        remote_id: remote_id.to_owned(),
        size,
        md5: md5.to_owned(),
    });
    items::insert_with_operation(
        db.connection(),
        &NewSyncItem {
            mapping_id,
            relative_path: rel.to_owned(),
            kind: ItemKind::File,
            remote_id: Some(remote_id.to_owned()),
            size: Some(size),
            md5: Some(md5.to_owned()),
            local_inode: None,
            last_synced_at: 0,
            state: ItemState::PendingLocal,
        },
        Operation::Download,
        Some(&payload),
        unix_now(),
    )
    .await
}

/// The local path of a live Drive item, or `None` when something else was renamed over
/// it, or over a folder above it: its deletion from Drive is on its way.
///
/// It is where Drive has the item, unless a local rename has not reached Drive yet. The
/// local rename wins: an item waiting to be renamed keeps the path of its row, and what is
/// in a folder that waits, or below one, is found from the row of the closest such folder.
async fn local_path_of(
    db: &Db,
    mapping_id: MappingId,
    folders: &[FolderRef],
    path_on_drive: Option<String>,
    file: &FileSnapshot,
    known: Option<&SyncItem>,
) -> Result<Option<String>> {
    let conn = db.connection();
    if let Some(item) = known {
        if renames::is_replaced(item) {
            return Ok(None);
        }
        if renames::is_waiting(conn, item.id).await? {
            return Ok(Some(item.relative_path.clone()));
        }
    }
    let mut path = path_on_drive.unwrap_or_else(|| file.name.clone());
    for (i, folder) in folders.iter().enumerate().rev() {
        let Some(row) = items::get_by_remote_id(conn, &folder.id).await? else {
            continue;
        };
        if renames::is_replaced(&row) {
            return Ok(None);
        }
        if renames::is_waiting_at_or_above(conn, mapping_id, &row.relative_path).await? {
            let below = folders[i + 1..].iter().map(|f| f.name.as_str());
            path = std::iter::once(row.relative_path.as_str())
                .chain(below)
                .chain([file.name.as_str()])
                .collect::<Vec<_>>()
                .join("/");
            break;
        }
    }
    Ok(Some(if shortcut::is_native(&file.mime_type) {
        shortcut::relative_path(&path, &file.mime_type)
    } else {
        path
    }))
}

/// Make room at `rel` for a live Drive item when only a tombstone is there: it holds
/// the path for its own file. A file recreated locally keeps the path, as it is about
/// to be uploaded on that row.
async fn release_tombstoned_path(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    rel: &str,
) -> Result<()> {
    if let Some(item) = items::get_by_relative_path(db.connection(), mapping_id, rel).await?
        && item.trashed_at.is_some()
        && !is_created_again(db, local_root, &item).await?
    {
        items::delete(db.connection(), item.id).await?;
    }
    Ok(())
}

/// Turn the tombstone of a file restored on Drive into a live row at `rel`, where
/// Drive has it now, and queue the operation that writes it there. Nothing is done when
/// another item holds that path.
///
/// The row stays a tombstone until the operation is queued: Drive's change is then handled
/// as a restore again if the daemon stops halfway.
async fn revive_tombstone(
    db: &Db,
    local_root: &Path,
    item: &SyncItem,
    rel: &str,
    op: Operation,
    payload: &str,
) -> Result<()> {
    let conn = db.connection();
    if rel != item.relative_path {
        release_tombstoned_path(db, item.mapping_id, local_root, rel).await?;
        if items::get_by_relative_path(conn, item.mapping_id, rel)
            .await?
            .is_some()
        {
            tracing::warn!(
                relative_path = rel,
                "restored on Drive where another item already is; not brought back"
            );
            return Ok(());
        }
        items::set_relative_path(conn, item.id, rel).await?;
    }
    ops::enqueue(conn, item.id, op, Some(payload), unix_now()).await?;
    let state = match item.state {
        ItemState::Skipped => ItemState::Skipped,
        _ if exists(&local_root.join(rel)) => ItemState::Synced,
        _ => ItemState::PendingLocal,
    };
    items::revive(conn, item.id, state).await
}

/// Whether a file that is to be uploaded was created where the one of a tombstone was. A symlink
/// is one only when it is followed: its upload is then queued.
async fn is_created_again(db: &Db, local_root: &Path, tombstone: &SyncItem) -> Result<bool> {
    let path = &tombstone.relative_path;
    Ok(exists(&local_root.join(path))
        && (!links::is_linked(local_root, path)
            || ops::is_queued(db.connection(), tombstone.id, Operation::Upload).await?))
}

/// Whether something is at `path`, a dangling symlink included.
fn exists(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok()
}

/// Enqueue the removal of an item's local copy, in place of one already pending:
/// Drive may report the same item again while its removal is being retried.
async fn enqueue_local_delete(db: &Db, item_id: ItemId, tombstone: bool) -> Result<()> {
    ops::cancel_local_delete(db.connection(), item_id).await?;
    let payload = ops::encode_payload(&ops::DeleteLocalPayload { tombstone });
    ops::enqueue(
        db.connection(),
        item_id,
        Operation::DeleteLocal,
        Some(&payload),
        unix_now(),
    )
    .await?;
    Ok(())
}

/// Enqueue the move of an item to `path`, in the last of `folders` on Drive.
async fn enqueue_local_rename(
    db: &Db,
    item: &SyncItem,
    path: &str,
    folders: &[FolderRef],
) -> Result<()> {
    if renames::stays_out(db.connection(), item, path, unix_now()).await? {
        return Ok(());
    }
    let payload = ops::encode_payload(&ops::RenamePayload {
        new_relative_path: path.to_owned(),
        folder_id: folders.last().map(|folder| folder.id.clone()),
        begun: false,
    });
    ops::enqueue(
        db.connection(),
        item.id,
        Operation::RenameLocal,
        Some(&payload),
        unix_now(),
    )
    .await?;
    Ok(())
}

/// The payload of an [`Operation::WriteShortcut`]: the body of the pointer, rendered here so that
/// the dispatcher only has to write bytes.
fn shortcut_payload(mime: &str, id: &str) -> String {
    ops::encode_payload(&ops::ShortcutPayload {
        content: shortcut::content(mime, id),
    })
}

fn strip_root(absolute: &Path, root: &Path) -> Result<String> {
    let rel = absolute
        .strip_prefix(root)
        .map_err(|e| Error::Mapping(format!("strip_prefix: {e}")))?;
    Ok(rel
        .to_string_lossy()
        .replace(std::path::MAIN_SEPARATOR, "/"))
}

/// The parent-directory portion of a `/`-separated relative path, or `""` for a
/// root-level entry (`"a/b/c.txt"` → `"a/b"`, `"c.txt"` → `""`).
fn parent_dir(rel: &str) -> &str {
    rel.rsplit_once('/').map(|(p, _)| p).unwrap_or("")
}

/// The last component of a `/`-separated relative path (`"a/b/c.txt"` → `"c.txt"`).
fn file_name(rel: &str) -> &str {
    rel.rsplit_once('/').map_or(rel, |(_, name)| name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drive::changes::FileSnapshot;
    use crate::reconcile::startup_local_scan;
    use crate::state::{accounts, mapping};
    use crate::watch::build_ignore_matcher;

    const DOC_MIME: &str = "application/vnd.google-apps.document";

    async fn setup() -> (tempfile::TempDir, Db, MappingId) {
        let tmp = tempfile::tempdir().unwrap();
        let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
        let account_id = accounts::upsert(db.connection(), "alice@gmail.com", 1)
            .await
            .unwrap();
        let mapping_id = mapping::upsert(
            db.connection(),
            account_id,
            "/home/alice",
            "root-id",
            None,
            None,
            1,
        )
        .await
        .unwrap();
        (tmp, db, mapping_id)
    }

    fn native_change(id: &str, name: &str, rel: &str) -> RemoteChange {
        RemoteChange {
            file_id: id.to_owned(),
            removed: false,
            file: Some(FileSnapshot {
                id: id.to_owned(),
                name: name.to_owned(),
                mime_type: DOC_MIME.to_owned(),
                size: None,
                md5: None,
                parents: vec!["root-id".to_owned()],
                trashed: false,
            }),
            relative_path: Some(rel.to_owned()),
            folders: Vec::new(),
        }
    }

    async fn insert_synced(db: &Db, mapping_id: MappingId, rel: &str, kind: ItemKind) -> ItemId {
        items::insert(
            db.connection(),
            &NewSyncItem {
                mapping_id,
                relative_path: rel.to_owned(),
                kind,
                remote_id: Some(rel.to_owned()),
                size: Some(1),
                md5: Some("m".to_owned()),
                local_inode: None,
                last_synced_at: 1,
                state: ItemState::Synced,
            },
        )
        .await
        .unwrap()
    }

    async fn local_event(event: WatchEvent, db: &Db, mapping_id: MappingId, root: &Path) {
        apply_local(
            event,
            db,
            mapping_id,
            root,
            &GlobSet::empty(),
            SymlinkPolicy::Skip,
        )
        .await
        .unwrap();
    }

    /// `draft` renamed to `report`, the name of a new Drive file whose last version is `v1`.
    /// Returns the open conflicts, and the paths of the Drive files with what is queued for them.
    async fn renamed_to_a_new_drive_file(
        content: &str,
        queued: &[(&str, Operation)],
    ) -> (usize, Vec<(String, String, Operation)>) {
        let (tmp, db, mapping_id) = setup().await;
        let (root, conn) = (tmp.path().join("root"), db.connection());
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("report"), content).unwrap();
        let draft = insert_synced(&db, mapping_id, "draft", ItemKind::File).await;
        let new = insert_synced(&db, mapping_id, "report", ItemKind::File).await;
        let theirs = tmp.path().join("theirs");
        std::fs::write(&theirs, "v1").unwrap();
        let (size, md5) = crate::reconcile::fingerprint::compute_local(&theirs)
            .await
            .unwrap();
        items::set_state(conn, new, ItemState::PendingLocal)
            .await
            .unwrap();
        for md5 in ["m", &md5] {
            let version = ops::encode_payload(&ops::DownloadPayload {
                remote_id: "report".to_owned(),
                size,
                md5: md5.to_owned(),
            });
            ops::enqueue(conn, new, Operation::Download, Some(&version), 1)
                .await
                .unwrap();
        }
        // The conflict of `draft` with a former version goes along.
        crate::state::conflicts::insert(conn, draft, "draft", "draft.old", 1)
            .await
            .unwrap();
        for (path, op) in queued {
            let item = items::get_by_relative_path(conn, mapping_id, path).await;
            let id = item.unwrap().unwrap().id;
            ops::enqueue(conn, id, *op, None, 1).await.unwrap();
        }
        let event = WatchEvent::Renamed {
            from: root.join("draft"),
            to: root.join("report"),
        };
        local_event(event, &db, mapping_id, &root).await;

        let mut left = Vec::new();
        for op in ops::all(conn).await.unwrap() {
            let item = items::get_by_id(conn, op.sync_item_id).await;
            let item = item.unwrap().unwrap();
            let path = &item.relative_path;
            let path = match path.split_once(".conflict-") {
                Some((name, _)) => {
                    assert!(root.join(path).is_file());
                    format!("{name}.conflict")
                }
                None if renames::is_replaced(&item) => "replaced".to_owned(),
                None => path.clone(),
            };
            left.push((path, item.remote_id.unwrap(), op.op));
        }
        left.sort_by_key(|(path, _, op)| (path.clone(), op.as_sql()));
        left.dedup();
        let open = crate::state::conflicts::list_unresolved(conn)
            .await
            .unwrap();
        assert!(open.iter().all(|c| c.original_relative_path != "draft"));
        if left.iter().all(|(_, id, _)| id != "report")
            && let Some(row) = items::get_by_id(conn, new).await.unwrap()
        {
            assert_eq!((row.state, row.md5), (ItemState::Synced, Some(md5)));
        }
        (open.len() - 1, left)
    }

    #[tokio::test]
    async fn a_file_renamed_to_the_name_of_a_new_drive_file_is_it_or_a_conflict_copy() {
        let named = |path: &str, id: &str, op| (path.to_owned(), id.to_owned(), op);
        let download = named("report", "report", Operation::Download);
        assert_eq!(
            renamed_to_a_new_drive_file("v0", &[]).await,
            (
                1,
                vec![
                    download.clone(),
                    named("report.conflict", "draft", Operation::RenameRemote),
                    named("report.conflict", "draft", Operation::Upload),
                ]
            )
        );
        let deletion = named("replaced", "draft", Operation::DeleteRemote);
        assert_eq!(
            renamed_to_a_new_drive_file("v1", &[]).await,
            (0, vec![deletion])
        );
        // It is deleted on Drive since.
        let (conflicts, left) =
            renamed_to_a_new_drive_file("v1", &[("report", Operation::DeleteLocal)]).await;
        assert_eq!(conflicts, 0);
        assert!(
            left.iter()
                .all(|(path, id, _)| (path.as_str(), id.as_str()) == ("report", "draft"))
        );
        // One of them has another version or another name on Drive.
        for other in [
            ("draft", Operation::Download),
            ("draft", Operation::RenameLocal),
            ("report", Operation::RenameLocal),
        ] {
            let (conflicts, left) = renamed_to_a_new_drive_file("v1", &[other]).await;
            assert_eq!(conflicts, 1, "{other:?}");
            assert!(left.iter().all(|(_, _, op)| *op != Operation::DeleteRemote));
        }
    }

    #[tokio::test]
    async fn a_file_renamed_to_a_shortcut_not_written_yet_leaves_it_its_name() {
        let (tmp, db, mapping_id) = setup().await;
        let (root, conn) = (tmp.path(), db.connection());
        let draft = insert_synced(&db, mapping_id, "draft", ItemKind::File).await;
        let doc = insert_synced(&db, mapping_id, "a.gdoc", ItemKind::File).await;
        items::set_state(conn, doc, ItemState::Skipped)
            .await
            .unwrap();
        ops::enqueue(conn, doc, Operation::WriteShortcut, None, 1)
            .await
            .unwrap();
        std::fs::write(root.join("a.gdoc"), "mine").unwrap();
        let to = root.join("a.gdoc");
        let from = root.join("draft");
        let renamed = WatchEvent::Renamed {
            from,
            to: to.clone(),
        };
        local_event(renamed, &db, mapping_id, root).await;
        let copy = items::get_by_id(conn, draft).await.unwrap().unwrap();
        let copy = root.join(copy.relative_path);
        assert_eq!(std::fs::read_to_string(&copy).unwrap(), "mine");
        // The rename made by the daemon is reported in turn.
        let renamed = WatchEvent::Renamed { from: to, to: copy };
        local_event(renamed, &db, mapping_id, root).await;
        let row = items::get_by_id(conn, doc).await.unwrap().unwrap();
        assert_eq!(row.relative_path, "a.gdoc");
        let counts = ops::count_by_op(conn).await.unwrap();
        assert_eq!(counts.get(&Operation::DeleteRemote), None);
        assert_eq!(counts.get(&Operation::WriteShortcut), Some(&1));
    }

    /// The download found `draft` at `report` before its rename was reported.
    #[tokio::test]
    async fn a_file_renamed_just_before_a_download_keeps_the_new_drive_file() {
        const COPY: &str = "report.conflict-20260101T000000Z";
        // Renamed over a file synced before, `draft` replaces it.
        for (is_copied, synced_in, expected) in [
            (true, 5, [Some(COPY), Some("report")]),
            (false, 5, [None, Some("report")]),
            (true, -5, [Some("report"), None]),
            (false, -5, [Some("report"), None]),
        ] {
            let (tmp, db, mapping_id) = setup().await;
            let (root, conn) = (tmp.path(), db.connection());
            let draft = insert_synced(&db, mapping_id, "draft", ItemKind::File).await;
            let report = insert_synced(&db, mapping_id, "report", ItemKind::File).await;
            std::fs::write(root.join("report"), "v").unwrap();
            let (size, md5) = crate::reconcile::fingerprint::compute_local(&root.join("report"))
                .await
                .unwrap();
            let synced_at = unix_now() + synced_in;
            items::update_fingerprint(conn, report, Some(size), Some(&md5), synced_at)
                .await
                .unwrap();
            if is_copied {
                std::fs::write(root.join(COPY), "mine").unwrap();
                crate::state::conflicts::insert(conn, report, "report", COPY, 1)
                    .await
                    .unwrap();
            }
            let event = WatchEvent::Renamed {
                from: root.join("draft"),
                to: root.join("report"),
            };
            local_event(event, &db, mapping_id, root).await;
            for (id, path) in [draft, report].into_iter().zip(expected) {
                let item = items::get_by_id(conn, id).await.unwrap().unwrap();
                let kept = (!renames::is_replaced(&item)).then_some(item.relative_path.as_str());
                assert_eq!(kept, path, "{is_copied} {synced_in}");
            }
        }
    }

    /// `a` leaves the path when it is trashed or renamed, before or after `b` takes it.
    #[tokio::test]
    async fn a_new_file_waits_for_the_one_that_leaves_its_path_only() {
        let change = |id: &str, name: &str| {
            let mut change = native_change(id, name, name);
            let file = change.file.as_mut().unwrap();
            file.mime_type = "text/plain".to_owned();
            (file.size, file.md5) = (Some(1), Some("m".to_owned()));
            change
        };
        let mut trashed = change("a", "a");
        trashed.file.as_mut().unwrap().trashed = true;
        let new = change("b", "a");
        let cases = [
            (vec![trashed.clone(), new.clone()], true),
            (vec![new.clone(), trashed], true),
            (vec![change("a", "c"), new.clone()], true),
            (vec![new.clone(), change("a", "c")], true),
            (vec![new.clone()], false),
            (vec![new, change("a", "a")], false),
        ];
        for (i, (changes, waits)) in cases.into_iter().enumerate() {
            let (tmp, db, mapping_id) = setup().await;
            let conn = db.connection();
            let row = insert_synced(&db, mapping_id, "a", ItemKind::File).await;
            let mut applied = Applied::default();
            let is_renamed = changes.contains(&change("a", "c"));
            for round in 0..3 {
                let (changes, new_token) = (changes.clone(), Some("1".to_owned()));
                let batch = RemoteBatch { changes, new_token };
                let in_flight = InFlightOps::new();
                let root = tmp.path();
                apply_batch(batch, &mut applied, &db, mapping_id, root, &in_flight).await;
                let is_held = cursor::get(conn, mapping_id).await.unwrap().is_none();
                assert_eq!(is_held, waits && round < 2, "{i} {round}");
                let queued = ops::all(conn).await.unwrap().len();
                if round < 2 {
                    assert_eq!(queued, usize::from(waits), "{i} {round}");
                }
                if round == 1 && is_renamed {
                    items::set_relative_path(conn, row, "c").await.unwrap();
                } else if round == 1 && waits {
                    items::mark_trashed(conn, row, 1).await.unwrap();
                }
            }
            let new = items::get_by_remote_id(conn, "b").await.unwrap();
            assert_eq!(new.is_some(), waits, "{i}");
        }
    }

    #[tokio::test]
    async fn deletion_events_below_a_folder_being_removed_are_not_sent_to_drive() {
        let (_tmp, db, mapping_id) = setup().await;
        let root = Path::new("/nonexistent");
        let folder = insert_synced(&db, mapping_id, "d", ItemKind::Dir).await;
        insert_synced(&db, mapping_id, "d/sub/a.txt", ItemKind::File).await;
        enqueue_local_delete(&db, folder, true).await.unwrap();

        for rel in ["d/sub/a.txt", "d"] {
            local_event(WatchEvent::Deleted(root.join(rel)), &db, mapping_id, root).await;
        }
        let counts = ops::count_by_op(db.connection()).await.unwrap();
        assert_eq!(counts.get(&Operation::DeleteRemote), None);

        ops::cancel_local_delete(db.connection(), folder)
            .await
            .unwrap();
        local_event(
            WatchEvent::Deleted(root.join("d/sub/a.txt")),
            &db,
            mapping_id,
            root,
        )
        .await;
        let counts = ops::count_by_op(db.connection()).await.unwrap();
        assert_eq!(counts.get(&Operation::DeleteRemote), Some(&1));
    }

    /// The daemon was stopped when the links took the place of `a.txt`, `doc.gdoc` and `d`.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_event_about_a_link_or_what_it_leads_to_is_not_about_the_item_it_replaced() {
        use std::os::unix::fs::symlink;
        let (tmp, db, mapping_id) = setup().await;
        let conn = db.connection();
        let (root, outside) = (tmp.path().join("root"), tmp.path().join("outside"));
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("private.txt"), "private").unwrap();
        for path in ["a.txt", "d/b.txt", "d/private.txt"] {
            insert_synced(&db, mapping_id, path, ItemKind::File).await;
        }
        insert_synced(&db, mapping_id, "d", ItemKind::Dir).await;
        let doc = insert_synced(&db, mapping_id, "doc.gdoc", ItemKind::File).await;
        items::set_state(conn, doc, ItemState::Skipped)
            .await
            .unwrap();
        for link in ["a.txt", "doc.gdoc", "d"] {
            symlink(&outside, root.join(link)).unwrap();
        }
        // The pattern is about files: it leaves the folder of that name synced.
        let ignored = ["d".to_owned()];
        crate::reconcile::startup_local_scan(&db, mapping_id, &root, &ignored, SymlinkPolicy::Skip)
            .await
            .unwrap();
        let queued = ops::all(conn).await.unwrap();
        assert_eq!(queued.len(), 5, "{queued:?}");

        let (below, aside) = (root.join("d/b.txt"), root.join("aside.txt"));
        std::fs::write(&aside, "mine").unwrap();
        let through = root.join("d/private.txt");
        for event in [
            WatchEvent::Modified(through.clone()),
            WatchEvent::Created(root.join("d/new.txt")),
            WatchEvent::Deleted(below.clone()),
            WatchEvent::Deleted(through),
        ] {
            local_event(event, &db, mapping_id, &root).await;
        }
        for link in ["a.txt", "doc.gdoc", "d"] {
            std::fs::remove_file(root.join(link)).unwrap();
            local_event(WatchEvent::Deleted(root.join(link)), &db, mapping_id, &root).await;
        }
        symlink(&outside, root.join("d")).unwrap();
        insert_synced(&db, mapping_id, "d/synced.txt", ItemKind::File).await;
        let event = WatchEvent::Deleted(root.join("d/synced.txt"));
        local_event(event, &db, mapping_id, &root).await;
        assert_eq!(ops::all(conn).await.unwrap(), queued);

        let (from, to) = (below, aside);
        local_event(WatchEvent::Renamed { from, to }, &db, mapping_id, &root).await;
        let row = async |path| {
            items::get_by_relative_path(conn, mapping_id, path)
                .await
                .unwrap()
        };
        assert!(row("d/b.txt").await.is_some());
        let created = row("aside.txt").await.unwrap();
        assert_eq!(created.remote_id, None);
        assert!(
            ops::is_queued(conn, created.id, Operation::Upload)
                .await
                .unwrap()
        );
        let (from, to) = (root.join("aside.txt"), root.join("d/aside.txt"));
        std::fs::remove_file(&from).unwrap();
        local_event(WatchEvent::Renamed { from, to }, &db, mapping_id, &root).await;
        assert!(row("d/aside.txt").await.is_none());
        assert!(row("aside.txt").await.is_none());
    }

    /// The debouncer may merge the creation into the late deletion, so the file
    /// must be uploaded, not only kept.
    #[tokio::test]
    async fn deletion_event_for_a_path_that_exists_again_is_an_edit() {
        let (tmp, db, mapping_id) = setup().await;
        insert_synced(&db, mapping_id, "a.txt", ItemKind::File).await;
        let file = tmp.path().join("a.txt");
        std::fs::write(&file, b"new").unwrap();

        local_event(WatchEvent::Deleted(file), &db, mapping_id, tmp.path()).await;

        let counts = ops::count_by_op(db.connection()).await.unwrap();
        assert_eq!(counts.get(&Operation::DeleteRemote), None);
        assert_eq!(counts.get(&Operation::Upload), Some(&1));
    }

    #[tokio::test]
    async fn deletion_event_for_a_file_replaced_by_a_folder_is_a_deletion() {
        let (tmp, db, mapping_id) = setup().await;
        insert_synced(&db, mapping_id, "a", ItemKind::File).await;
        let path = tmp.path().join("a");
        std::fs::create_dir(&path).unwrap();

        local_event(WatchEvent::Deleted(path), &db, mapping_id, tmp.path()).await;

        let counts = ops::count_by_op(db.connection()).await.unwrap();
        assert_eq!(counts.get(&Operation::DeleteRemote), Some(&1));
    }

    #[tokio::test]
    async fn a_conflict_is_resolved_only_when_one_of_its_files_is_gone() {
        for (exists, conflicts_left) in [(true, 1), (false, 0)] {
            for deleted in ["a.txt", "k/copy.txt", "k"] {
                let (tmp, db, mapping_id) = setup().await;
                let id = insert_synced(&db, mapping_id, "a.txt", ItemKind::File).await;
                let conn = db.connection();
                crate::state::conflicts::insert(conn, id, "a.txt", "k/copy.txt", 1)
                    .await
                    .unwrap();
                let file = tmp.path().join(deleted);
                if exists {
                    std::fs::create_dir(tmp.path().join("k")).unwrap();
                }
                if exists && deleted != "k" {
                    std::fs::write(&file, b"new").unwrap();
                }

                local_event(WatchEvent::Deleted(file), &db, mapping_id, tmp.path()).await;

                let left = crate::state::conflicts::list_unresolved(conn)
                    .await
                    .unwrap();
                assert_eq!(left.len(), conflicts_left, "{deleted}, exists: {exists}");
            }
        }
    }

    /// The operations queued by a `DeletedIfDir`, given what is synced and what is on
    /// disk at its path.
    async fn deleted_if_dir(synced: Option<ItemKind>, disk: Option<LocalKind>) -> Vec<Operation> {
        let (tmp, db, mapping_id) = setup().await;
        if let Some(kind) = synced {
            insert_synced(&db, mapping_id, "x~", kind).await;
        }
        let path = tmp.path().join("x~");
        match disk {
            Some(LocalKind::Dir) => std::fs::create_dir(&path).unwrap(),
            Some(LocalKind::File) => std::fs::write(&path, b"new").unwrap(),
            None => {}
        }
        local_event(WatchEvent::DeletedIfDir(path), &db, mapping_id, tmp.path()).await;
        let counts = ops::count_by_op(db.connection()).await.unwrap();
        counts.into_keys().collect()
    }

    #[tokio::test]
    async fn removing_an_ignored_name_deletes_only_a_folder_that_is_gone() {
        use ItemKind::{Dir, File};
        let gone = [Operation::DeleteRemote];
        assert_eq!(deleted_if_dir(Some(Dir), None).await, gone);
        assert_eq!(deleted_if_dir(Some(Dir), Some(LocalKind::File)).await, gone);
        for disk in [None, Some(LocalKind::File), Some(LocalKind::Dir)] {
            assert_eq!(deleted_if_dir(Some(File), disk).await, []);
        }
        assert_eq!(deleted_if_dir(Some(Dir), Some(LocalKind::Dir)).await, []);
        assert_eq!(deleted_if_dir(None, None).await, []);
        assert_eq!(deleted_if_dir(None, Some(LocalKind::File)).await, []);
    }

    /// Drive can have them: they are put there by another client.
    #[tokio::test]
    async fn an_ignored_file_that_is_back_is_not_deleted_on_drive_nor_sent() {
        use Operation::DeleteRemote;
        let ignored = ["*~".to_owned()];
        let ignore = build_ignore_matcher(&ignored).unwrap();
        for found_by in ["its folder", "itself", "the start-up scan"] {
            let (tmp, db, mapping_id) = setup().await;
            // Not where the database is.
            let (root, conn) = (&tmp.path().join("root"), db.connection());
            std::fs::create_dir_all(root.join("d")).unwrap();
            insert_synced(&db, mapping_id, "d", ItemKind::Dir).await;
            for path in ["d/back~", "d/kept~", "d/gone~"] {
                let id = insert_synced(&db, mapping_id, path, ItemKind::File).await;
                if path != "d/kept~" {
                    ops::enqueue(conn, id, DeleteRemote, None, 1).await.unwrap();
                }
            }
            for path in ["d/back~", "d/kept~", "d/new~"] {
                std::fs::write(root.join(path), "v1").unwrap();
            }
            let skip = SymlinkPolicy::Skip;
            let paths = match found_by {
                "its folder" => vec!["d"],
                "itself" => vec!["d/back~", "d/kept~", "d/new~"],
                _ => {
                    crate::reconcile::startup_local_scan(&db, mapping_id, root, &ignored, skip)
                        .await
                        .unwrap();
                    vec![]
                }
            };
            for path in paths {
                let event = WatchEvent::Modified(root.join(path));
                apply_local(event, &db, mapping_id, root, &ignore, skip)
                    .await
                    .unwrap();
            }
            let new = items::get_by_relative_path(conn, mapping_id, "d/new~").await;
            assert!(new.unwrap().is_none(), "{found_by}");
            let queued = ops::count_by_op(conn).await.unwrap();
            assert_eq!(queued, [(DeleteRemote, 1)].into(), "{found_by}");
        }
    }

    #[tokio::test]
    async fn a_shortcut_that_is_back_keeps_its_document_and_is_not_sent() {
        for found_by in ["its folder", "itself", "the start-up scan"] {
            let (tmp, db, mapping_id) = setup().await;
            // Not where the database is.
            let (root, conn) = (&tmp.path().join("root"), db.connection());
            std::fs::create_dir_all(root.join("d")).unwrap();
            insert_synced(&db, mapping_id, "d", ItemKind::Dir).await;
            for path in [
                "d/back.gdoc",
                "d/gone.gdoc",
                "d/replaced.gdoc",
                "d/other.gdoc",
            ] {
                let id = insert_synced(&db, mapping_id, path, ItemKind::File).await;
                items::set_state(conn, id, ItemState::Skipped)
                    .await
                    .unwrap();
                ops::enqueue(conn, id, Operation::DeleteRemote, None, 1)
                    .await
                    .unwrap();
            }
            for (path, content) in [
                ("d/back.gdoc", shortcut::content(DOC_MIME, "d/back.gdoc")),
                ("d/replaced.gdoc", "mine".to_owned()),
                ("d/other.gdoc", shortcut::content(DOC_MIME, "another")),
            ] {
                std::fs::write(root.join(path), content).unwrap();
            }
            let skip = SymlinkPolicy::Skip;
            match found_by {
                "its folder" => {
                    local_event(WatchEvent::Created(root.join("d")), &db, mapping_id, root).await;
                }
                "itself" => {
                    for path in ["d/back.gdoc", "d/replaced.gdoc", "d/other.gdoc"] {
                        let event = WatchEvent::Created(root.join(path));
                        local_event(event, &db, mapping_id, root).await;
                    }
                }
                _ => {
                    crate::reconcile::startup_local_scan(&db, mapping_id, root, &[], skip)
                        .await
                        .unwrap();
                }
            }
            let queued = ops::all(conn).await.unwrap();
            let mut left = Vec::new();
            for op in queued {
                let item = items::get_by_id(conn, op.sync_item_id).await.unwrap();
                left.push((op.op, item.unwrap().relative_path));
            }
            let expected = ["d/gone.gdoc", "d/replaced.gdoc", "d/other.gdoc"]
                .map(|path| (Operation::DeleteRemote, path.to_owned()));
            assert_eq!(left, expected, "{found_by}");
        }
    }

    #[tokio::test]
    async fn a_rename_undone_on_drive_before_it_ran_is_dropped() {
        const FOLDER_MIME: &str = "application/vnd.google-apps.folder";
        for (path, on_drive, renamed, mime, md5, expected) in [
            ("a.txt", "a.txt", "b.txt", "text/plain", "m", vec![]),
            (
                "a.txt",
                "a.txt",
                "b.txt",
                "text/plain",
                "edited",
                vec![Operation::Download],
            ),
            ("d", "d", "e", FOLDER_MIME, "m", vec![]),
            ("Notes.gdoc", "Notes", "Plan", DOC_MIME, "m", vec![]),
        ] {
            let (tmp, db, mapping_id) = setup().await;
            let conn = db.connection();
            let kind = match mime {
                FOLDER_MIME => ItemKind::Dir,
                _ => ItemKind::File,
            };
            let id = insert_synced(&db, mapping_id, path, kind).await;
            let other = insert_synced(&db, mapping_id, "other", kind).await;
            if kind == ItemKind::File {
                items::update_fingerprint(conn, id, Some(1), Some("m"), 1)
                    .await
                    .unwrap();
            }
            ops::enqueue(conn, other, Operation::RenameLocal, None, 1)
                .await
                .unwrap();
            let reported = async |name: &str, md5: &str| {
                let mut change = restored(path, name, mime);
                let file = change.file.as_mut().unwrap();
                file.md5 = file.md5.take().map(|_| md5.to_owned());
                apply_remote(change, &db, mapping_id, tmp.path(), &InFlightOps::new())
                    .await
                    .unwrap();
                let mut queued = ops::all(conn).await.unwrap();
                queued.retain(|op| op.sync_item_id == id);
                queued.into_iter().map(|op| op.op).collect::<Vec<_>>()
            };
            assert_eq!(reported(renamed, "m").await, [Operation::RenameLocal]);
            assert_eq!(reported(on_drive, md5).await, expected, "{path} {md5}");
            let is_kept = ops::is_queued(conn, other, Operation::RenameLocal).await;
            assert!(is_kept.unwrap(), "{path}");
        }
    }

    /// The disk can have a part of it: it goes on, and is undone once it is over. Given up, it must
    /// not be tried again at the next start.
    #[tokio::test]
    async fn a_rename_that_has_begun_is_undone_once_it_is_over() {
        const FOLDER_MIME: &str = "application/vnd.google-apps.folder";
        for (path, on_drive, renamed, mime) in [
            ("a.txt", "a.txt", "b.txt", "text/plain"),
            ("d", "d", "e", FOLDER_MIME),
            ("Notes.gdoc", "Notes", "Plan", DOC_MIME),
        ] {
            for is_given_up in [false, true] {
                let (tmp, db, mapping_id) = setup().await;
                let conn = db.connection();
                let kind = match mime {
                    FOLDER_MIME => ItemKind::Dir,
                    _ => ItemKind::File,
                };
                let id = insert_synced(&db, mapping_id, path, kind).await;
                let change = restored(path, renamed, mime);
                apply_remote(change, &db, mapping_id, tmp.path(), &InFlightOps::new())
                    .await
                    .unwrap();
                let mut queued = ops::all(conn).await.unwrap();
                queued.retain(|op| op.op == Operation::RenameLocal);
                let [rename] = queued.try_into().unwrap();
                ops::record_begun(conn, rename.id).await.unwrap();
                if is_given_up {
                    for _ in 0..ops::MAX_ATTEMPTS {
                        ops::mark_attempt(conn, rename.id, None, 1).await.unwrap();
                    }
                }

                let mut applied = Applied::default();
                let mut read_again = async || {
                    let batch = RemoteBatch {
                        changes: vec![restored(path, on_drive, mime)],
                        new_token: Some("1".to_owned()),
                    };
                    let in_flight = InFlightOps::new();
                    apply_batch(batch, &mut applied, &db, mapping_id, tmp.path(), &in_flight).await;
                    cursor::get(conn, mapping_id).await.unwrap().is_some()
                };
                let renames = async || {
                    let mut queued = ops::all(conn).await.unwrap();
                    queued.retain(|op| op.op == Operation::RenameLocal);
                    queued
                };
                for _ in 0..2 {
                    assert_eq!(read_again().await, is_given_up, "{path}");
                    let left: Vec<_> = renames().await.iter().map(|op| op.id).collect();
                    let expected: &[_] = if is_given_up { &[] } else { &[rename.id] };
                    assert_eq!(left, expected, "{path}");
                }
                if is_given_up {
                    continue;
                }
                let (_, extension) = path.rsplit_once('.').unwrap_or_default();
                let moved_to = match mime {
                    DOC_MIME => format!("{renamed}.{extension}"),
                    _ => renamed.to_owned(),
                };
                items::rename_subtree(conn, mapping_id, path, &moved_to)
                    .await
                    .unwrap();
                ops::delete(conn, rename.id).await.unwrap();
                assert!(read_again().await, "{path}");
                let [back] = renames().await.try_into().unwrap();
                let back: ops::RenamePayload = ops::decode_payload(&back.payload).unwrap();
                assert_eq!(back.new_relative_path, path);
                let row = items::get_by_id(conn, id).await.unwrap().unwrap();
                assert_eq!(row.relative_path, moved_to);
            }
        }
    }

    #[tokio::test]
    async fn removing_an_ignored_name_does_not_hide_a_new_folder() {
        assert_eq!(
            deleted_if_dir(None, Some(LocalKind::Dir)).await,
            [Operation::CreateDirRemote]
        );
    }

    /// The operations left on an item whose deletion is still queued when `path` is
    /// created again as `now`, after a rename of another item there or not.
    async fn back_before_its_deletion(
        kind: ItemKind,
        now: LocalKind,
        renamed_there: bool,
    ) -> Vec<String> {
        let (tmp, db, mapping_id) = setup().await;
        let conn = db.connection();
        let path = tmp.path().join("x");
        let id = insert_synced(&db, mapping_id, "x", kind).await;
        let gone = WatchEvent::Deleted(path.clone());
        local_event(gone, &db, mapping_id, tmp.path()).await;
        if renamed_there {
            insert_synced(&db, mapping_id, "y", kind).await;
            let renamed = WatchEvent::Renamed {
                from: tmp.path().join("y"),
                to: path.clone(),
            };
            local_event(renamed, &db, mapping_id, tmp.path()).await;
        }
        match now {
            LocalKind::Dir => std::fs::create_dir(&path).unwrap(),
            LocalKind::File => std::fs::write(&path, b"new").unwrap(),
        }
        local_event(WatchEvent::Created(path), &db, mapping_id, tmp.path()).await;
        conn.call(move |c| {
            Ok(
                c.prepare("SELECT op FROM pending_operation WHERE sync_item_id = ?1 ORDER BY id")?
                    .query_map([id.0], |r| r.get(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?,
            )
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn an_item_back_before_its_deletion_ran_is_not_deleted() {
        let file = back_before_its_deletion(ItemKind::File, LocalKind::File, false).await;
        assert_eq!(file, ["upload"]);
        let folder = back_before_its_deletion(ItemKind::Dir, LocalKind::Dir, false).await;
        assert!(folder.is_empty());

        let replaced = back_before_its_deletion(ItemKind::File, LocalKind::Dir, false).await;
        assert_eq!(replaced, ["delete_remote"]);
        let taken = back_before_its_deletion(ItemKind::File, LocalKind::File, true).await;
        assert_eq!(taken, ["delete_remote"]);
    }

    #[tokio::test]
    async fn a_late_deletion_spares_a_new_file_not_downloaded_yet() {
        let (tmp, db, mapping_id) = setup().await;
        let mut change = native_change("new", "a.txt", "a.txt");
        let file = change.file.as_mut().unwrap();
        file.mime_type = "text/plain".to_owned();
        file.size = Some(3);
        file.md5 = Some("md5".to_owned());
        apply_remote(change, &db, mapping_id, tmp.path(), &InFlightOps::new())
            .await
            .unwrap();

        let gone = WatchEvent::Deleted(tmp.path().join("a.txt"));
        local_event(gone, &db, mapping_id, tmp.path()).await;
        let counts = ops::count_by_op(db.connection()).await.unwrap();
        assert_eq!(counts.get(&Operation::Download), Some(&1));
        assert_eq!(counts.get(&Operation::DeleteRemote), None);
    }

    #[test]
    fn walk_subtree_skips_a_trash_at_the_root() {
        let tmp = tempfile::tempdir().unwrap();
        for dir in [".Trash-1000/files", "d/.Trash-1000"] {
            std::fs::create_dir_all(tmp.path().join(dir)).unwrap();
        }
        let found = walk_subtree(tmp.path(), tmp.path(), SymlinkPolicy::Skip).unwrap();
        let expected = ["d", "d/.Trash-1000"].map(|p| (p.to_owned(), true));
        assert_eq!(found, expected);
    }

    /// The Drive id holding `a.txt`, a tombstone, after another file landed there.
    async fn file_landing_on_a_tombstone(recreated_locally: bool) -> Option<String> {
        let (tmp, db, mapping_id) = setup().await;
        let id = insert_synced(&db, mapping_id, "a.txt", ItemKind::File).await;
        items::mark_trashed(db.connection(), id, 5).await.unwrap();
        if recreated_locally {
            std::fs::write(tmp.path().join("a.txt"), b"mine").unwrap();
        }
        let mut change = native_change("other", "a.txt", "a.txt");
        let file = change.file.as_mut().unwrap();
        file.mime_type = "text/plain".to_owned();
        file.size = Some(3);
        file.md5 = Some("md5-of-other".to_owned());
        apply_remote(change, &db, mapping_id, tmp.path(), &InFlightOps::new())
            .await
            .unwrap();
        items::get_by_relative_path(db.connection(), mapping_id, "a.txt")
            .await
            .unwrap()
            .unwrap()
            .remote_id
    }

    #[tokio::test]
    async fn a_new_item_takes_the_path_of_a_tombstone() {
        let holder = file_landing_on_a_tombstone(false).await;
        assert_eq!(holder.as_deref(), Some("other"));
    }

    #[tokio::test]
    async fn a_file_recreated_at_a_tombstoned_path_keeps_it() {
        let holder = file_landing_on_a_tombstone(true).await;
        assert_eq!(holder.as_deref(), Some("a.txt"));
    }

    #[tokio::test]
    async fn emptying_the_drive_trash_drops_the_tombstone() {
        let (tmp, db, mapping_id) = setup().await;
        for rel in ["gone.txt", "recreated.txt"] {
            let id = insert_synced(&db, mapping_id, rel, ItemKind::File).await;
            items::mark_trashed(db.connection(), id, 5).await.unwrap();
        }
        std::fs::write(tmp.path().join("recreated.txt"), b"new").unwrap();
        for rel in ["gone.txt", "recreated.txt"] {
            let change = RemoteChange {
                file_id: rel.to_owned(),
                removed: true,
                file: None,
                relative_path: None,
                folders: Vec::new(),
            };
            apply_remote(change, &db, mapping_id, tmp.path(), &InFlightOps::new())
                .await
                .unwrap();
        }
        let rows = items::list_for_mapping(db.connection(), mapping_id)
            .await
            .unwrap();
        let paths: Vec<_> = rows.iter().map(|i| i.relative_path.as_str()).collect();
        assert_eq!(paths, ["recreated.txt"]);
        assert!(ops::count_by_op(db.connection()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_doc_restored_under_another_name_is_written_there() {
        let (tmp, db, mapping_id) = setup().await;
        let id = insert_synced(&db, mapping_id, "Notes.gdoc", ItemKind::File).await;
        items::mark_trashed(db.connection(), id, 5).await.unwrap();
        apply_remote(
            native_change("Notes.gdoc", "Plan", "Plan"),
            &db,
            mapping_id,
            tmp.path(),
            &InFlightOps::new(),
        )
        .await
        .unwrap();
        let item = items::get_by_id(db.connection(), id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(item.relative_path, "Plan.gdoc");
        assert_eq!(item.trashed_at, None);
        let counts = ops::count_by_op(db.connection()).await.unwrap();
        assert_eq!(counts.get(&Operation::WriteShortcut), Some(&1));
        assert_eq!(counts.get(&Operation::RenameLocal), None);
    }

    #[tokio::test]
    async fn native_doc_creates_skipped_item_and_write_shortcut_op() {
        let (_tmp, db, mapping_id) = setup().await;
        let in_flight = InFlightOps::new();
        apply_remote(
            native_change("doc1", "Notes", "Notes"),
            &db,
            mapping_id,
            Path::new("/home/alice"),
            &in_flight,
        )
        .await
        .unwrap();

        // A skipped, md5-less shortcut item is tracked at the doc path + `.gdoc`.
        let item = items::get_by_relative_path(db.connection(), mapping_id, "Notes.gdoc")
            .await
            .unwrap()
            .expect("shortcut item should exist");
        assert_eq!(item.state, ItemState::Skipped);
        assert_eq!(item.remote_id.as_deref(), Some("doc1"));
        assert_eq!(item.md5, None);

        // A WriteShortcut op carrying a valid JSON pointer body is queued.
        let op = ops::next_due(db.connection(), unix_now() + 1)
            .await
            .unwrap()
            .expect("a write_shortcut op should be queued");
        assert_eq!(op.op, Operation::WriteShortcut);
        let payload: serde_json::Value =
            serde_json::from_str(op.payload.as_deref().unwrap()).unwrap();
        let body: serde_json::Value =
            serde_json::from_str(payload["content"].as_str().unwrap()).unwrap();
        assert_eq!(
            body["url"].as_str().unwrap(),
            "https://docs.google.com/document/d/doc1/edit"
        );
    }

    #[tokio::test]
    async fn native_doc_rename_enqueues_rename_local() {
        let (_tmp, db, mapping_id) = setup().await;
        let in_flight = InFlightOps::new();
        let root = Path::new("/home/alice");
        apply_remote(
            native_change("doc1", "Notes", "Notes"),
            &db,
            mapping_id,
            root,
            &in_flight,
        )
        .await
        .unwrap();
        // Drain the initial WriteShortcut op so the rename op is the next due one.
        let first = ops::next_due(db.connection(), unix_now() + 1)
            .await
            .unwrap()
            .unwrap();
        ops::delete(db.connection(), first.id).await.unwrap();

        // Same doc, renamed on Drive.
        apply_remote(
            native_change("doc1", "Renamed", "Renamed"),
            &db,
            mapping_id,
            root,
            &in_flight,
        )
        .await
        .unwrap();

        let op = ops::next_due(db.connection(), unix_now() + 1)
            .await
            .unwrap()
            .expect("a rename_local op should be queued");
        assert_eq!(op.op, Operation::RenameLocal);
        let payload: serde_json::Value =
            serde_json::from_str(op.payload.as_deref().unwrap()).unwrap();
        assert_eq!(
            payload["new_relative_path"].as_str().unwrap(),
            "Renamed.gdoc"
        );
    }

    #[tokio::test]
    async fn apply_local_does_not_upload_shortcut_files() {
        let (tmp, db, mapping_id) = setup().await;
        let root = tmp.path();
        // A shortcut pointer the daemon already wrote: a `skipped` row + the file.
        items::insert(
            db.connection(),
            &NewSyncItem {
                mapping_id,
                relative_path: "Notes.gdoc".into(),
                kind: ItemKind::File,
                remote_id: Some("doc1".into()),
                size: None,
                md5: None,
                local_inode: None,
                last_synced_at: 0,
                state: ItemState::Skipped,
            },
        )
        .await
        .unwrap();
        let path = root.join("Notes.gdoc");
        tokio::fs::write(&path, "{}\n").await.unwrap();

        // The watcher echo of our own write must NOT enqueue an upload.
        apply_local(
            WatchEvent::Created(path),
            &db,
            mapping_id,
            root,
            &GlobSet::empty(),
            SymlinkPolicy::Skip,
        )
        .await
        .unwrap();
        assert!(
            ops::next_due(db.connection(), unix_now() + 1)
                .await
                .unwrap()
                .is_none(),
            "no upload should be queued for a shortcut file"
        );
    }

    #[tokio::test]
    async fn apply_remote_suppresses_echo_of_locally_created_file() {
        let (_tmp, db, mapping_id) = setup().await;
        let in_flight = InFlightOps::new();

        // A local create whose upload hasn't linked the remote id yet: a
        // `pending_local` row at `newdir/note.txt` with no remote_id.
        items::insert(
            db.connection(),
            &NewSyncItem {
                mapping_id,
                relative_path: "newdir/note.txt".into(),
                kind: ItemKind::File,
                remote_id: None,
                size: None,
                md5: None,
                local_inode: None,
                last_synced_at: 0,
                state: ItemState::PendingLocal,
            },
        )
        .await
        .unwrap();

        // The change feed reports that file under a FRESH remote id (the echo of
        // our own upload). It must NOT enqueue a Download or insert a second row
        // (#21) — the pending upload op owns linking the remote id.
        let change = RemoteChange {
            file_id: "remote-new".into(),
            removed: false,
            file: Some(FileSnapshot {
                id: "remote-new".into(),
                name: "note.txt".into(),
                mime_type: "text/plain".into(),
                size: Some(21),
                md5: Some("babb5939d214eedee9136da7913ee59e".into()),
                parents: vec!["dir-id".into()],
                trashed: false,
            }),
            relative_path: Some("newdir/note.txt".into()),
            folders: Vec::new(),
        };
        apply_remote(
            change,
            &db,
            mapping_id,
            Path::new("/home/alice"),
            &in_flight,
        )
        .await
        .unwrap();

        assert!(
            ops::next_due(db.connection(), unix_now() + 1)
                .await
                .unwrap()
                .is_none(),
            "echo of a locally-created file must not enqueue any op"
        );
        let item = items::get_by_relative_path(db.connection(), mapping_id, "newdir/note.txt")
            .await
            .unwrap()
            .expect("the original local item is still tracked");
        assert!(
            item.remote_id.is_none(),
            "the pending upload op owns the remote-id link, not the echo path"
        );
    }

    /// Whether it is renamed there too or not.
    #[tokio::test]
    async fn what_an_upload_without_an_answer_sent_is_not_a_change_of_drive() {
        for (rel, expected) in [
            ("a.txt", vec!["upload"]),
            ("b.txt", vec!["upload", "rename_local"]),
        ] {
            let (tmp, db, mapping_id) = setup().await;
            let conn = db.connection();
            let id = insert_synced(&db, mapping_id, "a.txt", ItemKind::File).await;
            items::update_fingerprint(conn, id, Some(2), Some("v0"), 1)
                .await
                .unwrap();
            std::fs::write(tmp.path().join("a.txt"), b"edited since").unwrap();
            ops::enqueue(conn, id, Operation::Upload, None, 1)
                .await
                .unwrap();
            let upload = ops::next_due(conn, 1).await.unwrap().unwrap();
            ops::record_sending(conn, upload.id, "m").await.unwrap();
            let change = restored("a.txt", rel, "text/plain");
            apply_remote(change, &db, mapping_id, tmp.path(), &InFlightOps::new())
                .await
                .unwrap();
            let queued = ops::all(conn).await.unwrap();
            let queued: Vec<_> = queued.iter().map(|op| op.op.as_sql()).collect();
            assert_eq!(queued, expected);
            assert!(tmp.path().join("a.txt").exists(), "no conflict");
        }
    }

    fn restored(id: &str, rel: &str, mime: &str) -> RemoteChange {
        let mut change = native_change(id, rel, rel);
        let file = change.file.as_mut().unwrap();
        file.mime_type = mime.to_owned();
        if mime != DOC_MIME {
            (file.size, file.md5) = (Some(1), Some("m".to_owned()));
        }
        change
    }

    /// The restore of `rel`, a tombstone, applied under `root`.
    async fn restore(db: &Db, mapping_id: MappingId, root: &Path, rel: &str) -> Result<()> {
        let change = restored(rel, rel, "text/plain");
        apply_remote(change, db, mapping_id, root, &InFlightOps::new()).await
    }

    #[tokio::test]
    async fn a_restore_interrupted_at_any_step_is_done_when_drive_reports_it_again() {
        for step in [
            "BEFORE INSERT ON pending_operation",
            "BEFORE UPDATE OF state ON sync_item",
            "BEFORE UPDATE OF trashed_at ON sync_item WHEN NEW.trashed_at IS NULL",
        ] {
            let (tmp, db, mapping_id) = setup().await;
            let conn = db.connection();
            let id = insert_synced(&db, mapping_id, "a.txt", ItemKind::File).await;
            items::mark_trashed(conn, id, 1).await.unwrap();
            let sql =
                format!("CREATE TRIGGER stop {step} BEGIN SELECT RAISE(ABORT, 'stopped'); END");
            conn.call(move |c| Ok(c.execute_batch(&sql)?))
                .await
                .unwrap();
            restore(&db, mapping_id, tmp.path(), "a.txt")
                .await
                .unwrap_err();
            conn.call(|c| Ok(c.execute_batch("DROP TRIGGER stop")?))
                .await
                .unwrap();
            let row = items::get_by_id(conn, id).await.unwrap().unwrap();
            assert!(row.trashed_at.is_some(), "{step}");

            restore(&db, mapping_id, tmp.path(), "a.txt").await.unwrap();
            let row = items::get_by_id(conn, id).await.unwrap().unwrap();
            assert!(row.trashed_at.is_none() && row.is_import_pending());
            let counts = ops::count_by_op(conn).await.unwrap();
            assert!(counts[&Operation::Download] >= 1, "{step}");
        }
    }

    /// Fail the queuing of any operation, as when the daemon is killed just before it.
    async fn stop_queuing(db: &Db) {
        let sql = "CREATE TRIGGER stop BEFORE INSERT ON pending_operation
                   BEGIN SELECT RAISE(ABORT, 'stopped'); END";
        db.connection()
            .call(move |c| Ok(c.execute_batch(sql)?))
            .await
            .unwrap();
    }

    async fn queue_again(db: &Db) {
        db.connection()
            .call(|c| Ok(c.execute_batch("DROP TRIGGER stop")?))
            .await
            .unwrap();
    }

    async fn poll(db: &Db, mapping_id: MappingId, root: &Path, change: &RemoteChange) {
        let batch = RemoteBatch {
            changes: vec![change.clone()],
            new_token: Some("next".to_owned()),
        };
        let (mut applied, in_flight) = (Applied::default(), InFlightOps::new());
        apply_batch(batch, &mut applied, db, mapping_id, root, &in_flight).await;
    }

    async fn queued(db: &Db) -> Vec<Operation> {
        let counts = ops::count_by_op(db.connection()).await.unwrap();
        counts.into_keys().collect()
    }

    /// A file, a folder and a Google Doc, with the operation that brings each here.
    fn new_on_drive() -> [(RemoteChange, Operation); 3] {
        [
            ("text/plain", Operation::Download),
            (
                "application/vnd.google-apps.folder",
                Operation::CreateDirLocal,
            ),
            (DOC_MIME, Operation::WriteShortcut),
        ]
        .map(|(mime, op)| {
            let name = format!("{op:?}");
            (restored(&name, &name, mime), op)
        })
    }

    #[tokio::test]
    async fn what_is_new_on_drive_comes_after_its_queuing_was_interrupted() {
        let mut missing = Vec::new();
        for (change, op) in new_on_drive() {
            let (tmp, db, mapping_id) = setup().await;
            stop_queuing(&db).await;
            poll(&db, mapping_id, tmp.path(), &change).await;
            let token = cursor::get(db.connection(), mapping_id).await.unwrap();
            assert_eq!(token, None, "{op:?}");
            queue_again(&db).await;

            poll(&db, mapping_id, tmp.path(), &change).await;
            if queued(&db).await != [op] {
                missing.push(op);
            }
        }
        assert_eq!(missing, []);
    }

    #[tokio::test]
    async fn a_conflict_that_cannot_be_opened_is_left_to_a_single_download() {
        let (tmp, db, mapping_id) = setup().await;
        let conn = db.connection();
        let id = insert_synced(&db, mapping_id, "a.txt", ItemKind::File).await;
        items::update_fingerprint(conn, id, Some(2), Some("v0"), 1)
            .await
            .unwrap();
        std::fs::write(tmp.path().join("a.txt"), b"mine").unwrap();
        let change = restored("a.txt", "a.txt", "text/plain");
        let sql = "CREATE TRIGGER stop BEFORE INSERT ON conflict_record
                   BEGIN SELECT RAISE(ABORT, 'stopped'); END";
        conn.call(move |c| Ok(c.execute_batch(sql)?)).await.unwrap();

        poll(&db, mapping_id, tmp.path(), &change).await;

        let token = cursor::get(conn, mapping_id).await.unwrap();
        assert!(token.is_some(), "the change would be read again");
        assert_eq!(queued(&db).await, [Operation::Download]);
        assert_eq!(std::fs::read(tmp.path().join("a.txt")).unwrap(), b"mine");
    }

    /// A folder and a file, with the operation that creates each on Drive.
    fn create_locally(root: &Path) -> [(std::path::PathBuf, Operation); 2] {
        let (dir, file) = (root.join("dir"), root.join("file"));
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(&file, b"new").unwrap();
        [(dir, Operation::CreateDirRemote), (file, Operation::Upload)]
    }

    #[tokio::test]
    async fn what_is_new_here_is_sent_after_its_queuing_was_interrupted() {
        let (tmp, db, mapping_id) = setup().await;
        let root = tmp.path().join("root");
        std::fs::create_dir(&root).unwrap();
        let created = create_locally(&root);
        stop_queuing(&db).await;
        for (path, _) in &created {
            let event = WatchEvent::Created(path.clone());
            apply_local(
                event,
                &db,
                mapping_id,
                &root,
                &GlobSet::empty(),
                SymlinkPolicy::Skip,
            )
            .await
            .unwrap_err();
        }
        queue_again(&db).await;

        startup_local_scan(&db, mapping_id, &root, &[], SymlinkPolicy::Skip)
            .await
            .unwrap();
        let queued = queued(&db).await;
        for (_, op) in created {
            assert!(queued.contains(&op), "{op:?}");
        }
    }

    #[tokio::test]
    async fn a_new_item_whose_operation_is_not_queued_leaves_no_row() {
        let (tmp, db, mapping_id) = setup().await;
        let root = tmp.path().join("root");
        std::fs::create_dir(&root).unwrap();
        stop_queuing(&db).await;
        let mut left = Vec::new();
        for (path, op) in create_locally(&root) {
            let event = WatchEvent::Created(path.clone());
            apply_local(
                event,
                &db,
                mapping_id,
                &root,
                &GlobSet::empty(),
                SymlinkPolicy::Skip,
            )
            .await
            .unwrap_err();
            let rel = strip_root(&path, &root).unwrap();
            let row = items::get_by_relative_path(db.connection(), mapping_id, &rel).await;
            left.extend(row.unwrap().map(|_| op));
        }
        for (change, op) in new_on_drive() {
            poll(&db, mapping_id, &root, &change).await;
            let row = items::get_by_remote_id(db.connection(), &change.file_id).await;
            left.extend(row.unwrap().map(|_| op));
        }
        assert_eq!(left, []);
    }

    #[tokio::test]
    async fn a_restored_item_is_pending_only_when_it_is_not_on_disk() {
        for (mime, on_disk, was, expected) in [
            (
                "text/plain",
                false,
                ItemState::Synced,
                ItemState::PendingLocal,
            ),
            ("text/plain", true, ItemState::Synced, ItemState::Synced),
            (
                "text/plain",
                true,
                ItemState::PendingLocal,
                ItemState::Synced,
            ),
            (DOC_MIME, false, ItemState::Skipped, ItemState::Skipped),
        ] {
            let (tmp, db, mapping_id) = setup().await;
            let conn = db.connection();
            let id = insert_synced(&db, mapping_id, "a", ItemKind::File).await;
            items::set_state(conn, id, was).await.unwrap();
            items::mark_trashed(conn, id, 1).await.unwrap();
            if on_disk {
                std::fs::write(tmp.path().join("a"), b"new").unwrap();
            }
            let in_flight = InFlightOps::new();
            apply_remote(
                restored("a", "a", mime),
                &db,
                mapping_id,
                tmp.path(),
                &in_flight,
            )
            .await
            .unwrap();
            let row = items::get_by_id(conn, id).await.unwrap().unwrap();
            assert_eq!((row.state, row.trashed_at), (expected, None));
        }
    }

    /// They were deleted, then replaced by links, before the folder is renamed: `b.txt` has a
    /// namesake where the link of its folder leads.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rename_keeps_the_deletion_of_what_a_link_replaced_since() {
        let (tmp, db, mapping_id) = setup().await;
        let conn = db.connection();
        for path in ["d", "d/sub"] {
            insert_synced(&db, mapping_id, path, ItemKind::Dir).await;
        }
        let mut deleted = Vec::new();
        for path in ["d/a.txt", "d/sub/b.txt"] {
            let id = insert_synced(&db, mapping_id, path, ItemKind::File).await;
            ops::enqueue(conn, id, Operation::DeleteRemote, None, 1)
                .await
                .unwrap();
            deleted.push(id);
        }
        let (root, outside) = (tmp.path().join("root"), tmp.path().join("outside"));
        std::fs::create_dir_all(root.join("e")).unwrap();
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("b.txt"), "x").unwrap();
        for link in ["e/a.txt", "e/sub"] {
            std::os::unix::fs::symlink(&outside, root.join(link)).unwrap();
        }
        let (from, to) = (root.join("d"), root.join("e"));
        local_event(WatchEvent::Renamed { from, to }, &db, mapping_id, &root).await;
        for id in deleted {
            let is_queued = ops::is_queued(conn, id, Operation::DeleteRemote).await;
            assert!(is_queued.unwrap(), "{id:?}");
        }
    }

    /// `d` holds links that replaced a file and a folder. The start-up scan misses all of it, as
    /// it is renamed to `e` meanwhile.
    #[cfg(unix)]
    #[tokio::test]
    async fn links_in_a_folder_renamed_during_the_start_up_scan_delete_nothing() {
        use crate::reconcile::{compare_renamed, startup_local_scan};
        let (tmp, db, mapping_id) = setup().await;
        let conn = db.connection();
        for path in ["d", "d/sub"] {
            insert_synced(&db, mapping_id, path, ItemKind::Dir).await;
        }
        let mut files = Vec::new();
        for path in ["d/a.txt", "d/sub/b.txt", "d/sub/c.txt"] {
            files.push(insert_synced(&db, mapping_id, path, ItemKind::File).await);
        }
        let (root, outside) = (tmp.path().join("root"), tmp.path().join("outside"));
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&outside).unwrap();
        for name in ["a.txt", "b.txt"] {
            std::fs::write(outside.join(name), "x").unwrap();
        }
        startup_local_scan(&db, mapping_id, &root, &[], SymlinkPolicy::Skip)
            .await
            .unwrap();
        let (from, to) = (root.join("d"), root.join("e"));
        std::fs::create_dir(&to).unwrap();
        std::os::unix::fs::symlink(outside.join("a.txt"), to.join("a.txt")).unwrap();
        std::os::unix::fs::symlink(&outside, to.join("sub")).unwrap();
        let renamed = [to.clone()].into();
        local_event(WatchEvent::Renamed { from, to }, &db, mapping_id, &root).await;
        compare_renamed(&renamed, &db, mapping_id, &root, &[], SymlinkPolicy::Skip)
            .await
            .unwrap();
        for file in files {
            for (op, expected) in [
                (Operation::DeleteRemote, false),
                (Operation::Download, true),
            ] {
                let is_queued = ops::is_queued(conn, file, op).await.unwrap();
                assert_eq!(is_queued, expected, "{op:?} of {file:?}");
            }
        }
    }

    /// The links are found by the start-up scan, or only by what follows it, as when they come
    /// with a renamed folder. What was moved from there is followed all the same.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_link_is_no_deletion_for_what_is_compared_after_the_start_up_scan_either() {
        use crate::reconcile::{compare_renamed, startup_local_scan};
        for is_scanned in [true, false] {
            let (tmp, db, mapping_id) = setup().await;
            let conn = db.connection();
            let (root, outside) = (tmp.path().join("root"), tmp.path().join("outside"));
            std::fs::create_dir_all(root.join("moved")).unwrap();
            std::fs::create_dir(&outside).unwrap();
            let content = "x";
            std::fs::write(root.join("moved/a.txt"), content).unwrap();
            std::fs::write(outside.join("gone.txt"), content).unwrap();
            for path in ["d", "linked"] {
                insert_synced(&db, mapping_id, path, ItemKind::Dir).await;
                std::os::unix::fs::symlink(&outside, root.join(path)).unwrap();
            }
            let (size, md5) =
                crate::reconcile::fingerprint::compute_local(&outside.join("gone.txt"))
                    .await
                    .unwrap();
            for path in ["d/a.txt", "linked/b.txt", "linked/gone.txt"] {
                let id = insert_synced(&db, mapping_id, path, ItemKind::File).await;
                items::update_fingerprint(conn, id, Some(size), Some(&md5), 1)
                    .await
                    .unwrap();
            }
            let row = async |path| {
                let row = items::get_by_relative_path(conn, mapping_id, path).await;
                row.unwrap().unwrap()
            };
            let gone = row("linked/gone.txt").await.id;
            ops::enqueue(conn, gone, Operation::DeleteRemote, None, 1)
                .await
                .unwrap();
            if is_scanned {
                startup_local_scan(&db, mapping_id, &root, &[], SymlinkPolicy::Skip)
                    .await
                    .unwrap();
            }
            let (from, to) = (root.join("d"), root.join("moved"));
            local_event(WatchEvent::Renamed { from, to }, &db, mapping_id, &root).await;
            for renamed in [vec!["linked/gone.txt"], vec!["linked/b.txt", "moved"]] {
                let renamed = renamed.into_iter().map(|path| root.join(path)).collect();
                compare_renamed(&renamed, &db, mapping_id, &root, &[], SymlinkPolicy::Skip)
                    .await
                    .unwrap();
            }

            row("moved/a.txt").await;
            // The scan took what was moved for new: Drive has nothing for the rows it made.
            let mut deleted = Vec::new();
            for op in ops::all(conn).await.unwrap() {
                let item = items::get_by_id(conn, op.sync_item_id).await.unwrap();
                if op.op == Operation::DeleteRemote && item.unwrap().remote_id.is_some() {
                    deleted.push(op.sync_item_id);
                }
            }
            assert_eq!(deleted, [gone]);

            let renamed = [root.join("linked")].into();
            compare_renamed(&renamed, &db, mapping_id, &root, &[], SymlinkPolicy::Skip)
                .await
                .unwrap();
            let kept = row("linked/b.txt").await;
            assert_eq!(kept.state, ItemState::PendingLocal);
            assert!(
                ops::is_queued(conn, kept.id, Operation::Download)
                    .await
                    .unwrap()
            );
        }
    }

    /// The start-up scan queues the deletion of what it misses at its former path.
    #[tokio::test]
    async fn a_rename_cancels_the_deletion_of_what_is_at_the_new_path_only() {
        let (tmp, db, mapping_id) = setup().await;
        let conn = db.connection();
        insert_synced(&db, mapping_id, "d", ItemKind::Dir).await;
        for path in ["d/kept", "d/gone", "e2"] {
            let id = insert_synced(&db, mapping_id, path, ItemKind::File).await;
            ops::enqueue(conn, id, Operation::DeleteRemote, None, 1)
                .await
                .unwrap();
        }
        let root = tmp.path().join("root");
        std::fs::create_dir_all(root.join("e")).unwrap();
        for path in ["e/kept", "e2"] {
            std::fs::write(root.join(path), "x").unwrap();
        }
        let renamed = WatchEvent::Renamed {
            from: root.join("d"),
            to: root.join("e"),
        };
        apply_local(
            renamed,
            &db,
            mapping_id,
            &root,
            &GlobSet::empty(),
            SymlinkPolicy::Skip,
        )
        .await
        .unwrap();
        for (path, is_deleted) in [("e/kept", false), ("e/gone", true), ("e2", true)] {
            let item = items::get_by_relative_path(conn, mapping_id, path).await;
            let id = item.unwrap().unwrap().id;
            let queued = ops::is_queued(conn, id, Operation::DeleteRemote).await;
            assert_eq!(queued.unwrap(), is_deleted, "{path}");
        }
    }
}
