//! Reconciler: turn watcher + remote-change events into atomic `SyncEngine` operations.
//!
//! For the MVP only the **initial** reconciliation pass lives here. It walks
//! the local tree and the remote tree once, reconciles directories (so empty
//! folders propagate and every dir is persisted as a `kind='dir'` `sync_item`),
//! then classifies every leaf as `local-only`, `remote-only`, or `both`, and
//! dispatches `upload` / `download` to the configured [`SyncEngine`] until the
//! queue drains. After convergence it captures a Drive
//! `changes.getStartPageToken` baseline so the continuous-sync loop only sees
//! events that happened *after* the initial pass.
//!
//! A file that is on both sides with the same md5 is only recorded in `sync_item`. With
//! another content it is queued like a new local file, whose upload opens a conflict: the one
//! from Drive keeps the name.

pub mod conflict;
pub mod continuous;
pub mod fingerprint;
mod first_uploads;
pub mod shortcut;

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use globset::GlobSet;
use tokio_rusqlite::Connection;

use crate::config::SymlinkPolicy;
use crate::drive::http::DriveHttp;
use crate::drive::metadata;
use crate::engine::{BulkDownload, SyncEngine};
use crate::error::{Error, Result};
use crate::reconcile::first_uploads::{FirstUploads, NewFile};
use crate::state::Db;
use crate::state::clashes;
use crate::state::conflicts;
use crate::state::cursor;
use crate::state::items::{self, ItemId, ItemKind, ItemState, NewSyncItem, SyncItem};
use crate::state::mapping::MappingId;
use crate::state::ops::{self, Operation};
use crate::state::renames;
use crate::state::unix_now;
use crate::watch::{LocalKind, WatchEvent, classify_local};

/// One file under the local watched root, as discovered by [`walk_local`].
#[derive(Debug, Clone)]
struct LocalEntry {
    /// Path relative to the watched root, using `/` as separator.
    relative_path: String,
    /// `true` for directories.
    is_dir: bool,
}

/// One file under the remote root, as discovered by [`walk_remote`].
#[derive(Debug, Clone)]
struct RemoteEntry {
    /// Path relative to the remote root, using `/` as separator.
    relative_path: String,
    /// Drive file ID.
    id: String,
    /// `true` for folders.
    is_dir: bool,
    /// Size in bytes (0 for folders).
    size: i64,
    /// Drive `md5Checksum`; `None` for folders and for native Google Docs.
    md5: Option<String>,
    /// Drive MIME type. Used to tell native Google Docs (`vnd.google-apps.*`) apart
    /// from regular files that simply lack an md5.
    mime_type: String,
}

/// Run the initial reconciliation. Caller passes the engine wrapped in `Arc<dyn …>`
/// so swapping rclone for the HTTP engine at the binary level is a no-op for the
/// reconciler.
#[allow(clippy::too_many_arguments)] // wiring collaborators by name is clearer than a struct
pub async fn initial(
    http: &DriveHttp,
    engine: Arc<dyn SyncEngine>,
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    remote_root_id: &str,
    ignore_patterns: &[String],
    symlinks: SymlinkPolicy,
) -> Result<()> {
    let ignore = crate::watch::build_ignore_matcher(ignore_patterns)?;

    let local_entries = walk_local(local_root, symlinks)?;
    let mut remote_entries = walk_remote(http, remote_root_id).await?;
    forget_what_moved(http, db, mapping_id, remote_root_id, &mut remote_entries).await?;

    let local_files: Vec<&LocalEntry> = local_entries.iter().filter(|e| !e.is_dir).collect();
    let remote_files: Vec<&RemoteEntry> = remote_entries.iter().filter(|e| !e.is_dir).collect();

    // Drive can have several files of the same name in a folder.
    let mut remote_by_path: HashMap<&str, Vec<&RemoteEntry>> = HashMap::new();
    for remote in &remote_files {
        let same_path = remote_by_path.entry(&remote.relative_path).or_default();
        same_path.push(remote);
    }
    let local_paths: HashSet<&str> = local_files
        .iter()
        .map(|e| e.relative_path.as_str())
        .collect();

    // Cache of remote folder IDs, keyed by relative path. Seeded with "" (the root).
    let mut remote_folder_ids: HashMap<String, String> = HashMap::new();
    remote_folder_ids.insert(String::new(), remote_root_id.to_owned());
    for r in remote_entries.iter().filter(|e| e.is_dir) {
        remote_folder_ids.insert(r.relative_path.clone(), r.id.clone());
    }

    // 0. Reconcile directories first. The union of local + remote dirs is walked
    //    parent-first (a parent path is a strict prefix of its children, so it
    //    sorts before them). Each dir is created on whichever side lacks it and
    //    persisted as a kind='dir' sync_item — this is how *empty* folders
    //    propagate, and it gives folder rename/move (#7) a row to anchor to.
    //    Doing it up front also means every file's remote parent folder exists
    //    (and its id is cached) before the uploads run.
    let mut dir_paths: BTreeSet<String> = BTreeSet::new();
    for e in local_entries.iter().filter(|e| e.is_dir) {
        dir_paths.insert(e.relative_path.clone());
    }
    for e in remote_entries.iter().filter(|e| e.is_dir) {
        dir_paths.insert(e.relative_path.clone());
    }
    for dir in &dir_paths {
        let (parent_rel, name) = split_parent(dir);
        let remote_id = match remote_folder_ids.get(dir) {
            Some(id) => id.clone(),
            None => {
                // Local-only dir: create it on Drive under its (already-processed)
                // parent, then cache the new id for any children.
                let parent_id = remote_folder_ids
                    .get(parent_rel)
                    .cloned()
                    .unwrap_or_else(|| remote_root_id.to_owned());
                let created = engine.create_dir_remote(&parent_id, name).await?;
                remote_folder_ids.insert(dir.clone(), created.id.clone());
                created.id
            }
        };
        // Remote-only dir: materialise it locally (idempotent if already present).
        tokio::fs::create_dir_all(local_root.join(dir)).await?;
        record_synced_dir(db, mapping_id, dir, &remote_id).await?;
    }

    // 1. Native Google Docs (no md5, `vnd.google-apps.*`) → write a local
    //    shortcut pointer + a `skipped` row, never download bytes that don't
    //    exist (issue #3). Done before the bulk lists are built so these are
    //    excluded from the download set; the on-disk `.gdoc` is excluded from
    //    the upload set below. Idempotent on re-run.
    for remote in &remote_files {
        if remote.md5.is_some() {
            continue;
        }
        if shortcut::is_native(&remote.mime_type) {
            let rel = shortcut::relative_path(&remote.relative_path, &remote.mime_type);
            if items::get_by_relative_path(db.connection(), mapping_id, &rel)
                .await?
                .is_none()
            {
                let body = shortcut::content(&remote.mime_type, &remote.id);
                shortcut::write(&local_root.join(&rel), &body).await?;
                record_skipped_shortcut(db, mapping_id, &rel, &remote.id).await?;
            }
        } else {
            tracing::info!(
                relative_path = %remote.relative_path,
                "skipping remote file with no md5"
            );
        }
    }

    // 2. Classify leaf files into the three buckets the transfers / state
    //    pass act on. The engine is a dumb pipe: it only ever moves the exact
    //    paths we give it, so every special case (ignore patterns,
    //    native Docs, conflicts) is resolved *here*, by inclusion/exclusion.
    let mut downloads: Vec<BulkDownload> = Vec::new();
    let mut uploads: Vec<NewFile> = Vec::new();
    // remote-only files we'll record as synced once they are on the disk.
    let mut remote_only: Vec<(&str, &str, i64, String)> = Vec::new();

    // Remote-only → download (skip ignored, skip md5-less which §1 handled).
    for remote in &remote_files {
        if local_paths.contains(remote.relative_path.as_str()) {
            continue; // both-sides — handled below
        }
        if is_ignored(&ignore, &remote.relative_path) {
            continue;
        }
        let Some(md5) = remote.md5.clone() else {
            continue; // native Doc / md5-less: handled in §1
        };
        downloads.push(BulkDownload {
            remote_id: remote.id.clone(),
            rel_path: remote.relative_path.clone(),
        });
        remote_only.push((&remote.relative_path, &remote.id, remote.size, md5));
    }

    // Local-only → upload (skip ignored, skip shortcut pointers we wrote).
    for local in &local_files {
        if remote_by_path.contains_key(local.relative_path.as_str()) {
            continue; // both-sides — handled below
        }
        if is_ignored(&ignore, &local.relative_path) {
            continue;
        }
        if let Some(it) =
            items::get_by_relative_path(db.connection(), mapping_id, &local.relative_path).await?
        {
            if it.state == ItemState::Skipped {
                continue; // a `.gdoc` shortcut — never upload it back
            }
        }
        if shortcut::is_shortcut(&local_root.join(&local.relative_path)).await {
            continue;
        }
        let (parent_rel, _) = split_parent(&local.relative_path);
        let parent_id = remote_folder_ids
            .get(parent_rel)
            .cloned()
            .unwrap_or_else(|| remote_root_id.to_owned());
        uploads.push(NewFile {
            path: local.relative_path.clone(),
            parent_id,
        });
    }

    // Both-sides files: the same content is recorded as synced, without any transfer. One
    // that differs is only queued: the operations look at both sides just before they change
    // anything. A new version from Drive of a file that an interrupted pass had synced is
    // downloaded, anything else is a local change.
    for local in &local_files {
        let path = local.relative_path.as_str();
        let Some(on_drive) = remote_by_path.get(path) else {
            continue;
        };
        if is_ignored(&ignore, path) {
            continue;
        }
        let local_path = local_root.join(path);
        let (size, md5) = fingerprint::compute_local(&local_path).await?;
        let is_same = |r: &&&RemoteEntry| r.md5.as_deref() == Some(md5.as_str()) && r.size == size;
        if let Some(same) = on_drive.iter().find(is_same) {
            let id = Some(same.id.clone());
            record_synced_item(db, mapping_id, path, id, size, md5).await?;
            continue;
        }
        let row = items::get_by_relative_path(db.connection(), mapping_id, path).await?;
        if let Some(row) = row.filter(|row| row.trashed_at.is_none())
            && let Some(linked) = on_drive
                .iter()
                .find(|r| Some(&r.id) == row.remote_id.as_ref())
            && let Some(remote_md5) = linked.md5.as_deref()
            && row.synced_md5() != Some(remote_md5)
        {
            let payload = ops::encode_payload(&ops::DownloadPayload {
                remote_id: linked.id.clone(),
                size: linked.size,
                md5: remote_md5.to_owned(),
            });
            let op = Operation::Download;
            ops::enqueue(db.connection(), row.id, op, Some(&payload), unix_now()).await?;
        } else {
            let event = WatchEvent::Modified(local_path);
            continuous::apply_local(event, db, mapping_id, local_root, symlinks).await?;
        }
    }

    // 3. Download in one batched call (see `SyncEngine`): `RcloneEngine` runs a
    //    single `rclone copy --files-from-raw` with live progress; `HttpEngine`
    //    loops per file. The list contents already encode every policy decision
    //    from §1–§2.
    tracing::info!(
        downloads = downloads.len(),
        uploads = uploads.len(),
        dirs = dir_paths.len(),
        "initial reconciliation: starting the transfers"
    );
    engine
        .bulk_download(&downloads, remote_root_id, local_root)
        .await?;
    // Before the uploads: a file deleted here while they run is then known, and its deletion
    // is not taken for a missing download. One that was not downloaded must not be taken for
    // synced: the start-up scan would delete it on Drive.
    for (rel, id, size, md5) in remote_only {
        if look_for(local_root, &[rel.to_owned()]) == Look::Found {
            record_synced_item(db, mapping_id, rel, Some(id.to_owned()), size, md5).await?;
        } else {
            queue_missing_download(db, mapping_id, rel, id, size, &md5).await?;
        }
    }
    // 4. Upload the rest, each file recorded once Drive has it.
    let first_uploads = FirstUploads {
        http,
        engine: &engine,
        db,
        mapping_id,
        local_root,
    };
    first_uploads.run(uploads).await?;

    // 5. Persist the changes-cursor baseline AFTER convergence so the continuous loop
    //    doesn't replay events the initial pass already covered.
    let cursor_body = http.get_json("changes/startPageToken", &[]).await?;
    let token = cursor_body
        .get("startPageToken")
        .and_then(|x| x.as_str())
        .ok_or_else(|| Error::Drive("missing startPageToken in response".into()))?
        .to_owned();
    cursor::set(db.connection(), mapping_id, &token, unix_now()).await?;
    tracing::info!("initial reconciliation complete");

    Ok(())
}

/// Match the relative path of a **file** against the watcher's ignore globs — by name
/// only, mirroring [`crate::watch`]'s steady-state behaviour so a pattern means the
/// same thing during bootstrap and during continuous sync. Folders are synced whatever
/// their name.
fn is_ignored(matcher: &GlobSet, rel_path: &str) -> bool {
    crate::watch::has_ignored_name(Path::new(rel_path), matcher)
}

/// Take up the local renames that had not reached Drive when the daemon stopped. Must run
/// before anything looks up a path, [`startup_local_scan`] included.
///
/// Those queued by a version that left the rows at their former path are applied to the
/// rows, unless the disk tells that they were undone since.
pub async fn resume_local_renames(db: &Db, mapping_id: MappingId, local_root: &Path) -> Result<()> {
    let conn = db.connection();
    let on_disk = |rel: &str| std::fs::symlink_metadata(local_root.join(rel)).is_ok();
    for (op, id, to) in renames::queued_with_a_path(conn, mapping_id).await? {
        if let Some(item) = items::get_by_id(conn, id).await?
            && (on_disk(&to) || !on_disk(&item.relative_path))
        {
            renames::follow_local(conn, id, &to, unix_now()).await?;
        }
        // It keeps its rank, which the deletions of folders go by.
        renames::forget_path(conn, op).await?;
    }
    Ok(())
}

/// Replay local changes that occurred while the daemon was stopped: diff the
/// local tree against the last-synced fingerprints in `sync_item` and feed the
/// differences through [`continuous::apply_local`] as synthesized watch events.
/// The change cursor is intentionally **not** touched — remote-side offline
/// changes are recovered by the change poller from the persisted cursor.
///
/// Drive is not asked anything, so that the changes are queued even when it is unreachable.
/// What it has is compared just before it is replaced or deleted ([`SyncEngine::update`],
/// [`SyncEngine::delete_remote`]), so a concurrent remote edit is never overwritten.
///
/// Runs on every daemon start. On the very first start it is a near-no-op: the
/// initial reconciliation already converged every path. Returns the number of
/// replayed events (for logging).
pub async fn startup_local_scan(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    ignore_patterns: &[String],
    symlinks: SymlinkPolicy,
) -> Result<usize> {
    let ignore = crate::watch::build_ignore_matcher(ignore_patterns)?;
    let local_entries = walk_local(local_root, symlinks)?;
    let local_file_paths: HashSet<&str> = local_entries
        .iter()
        .filter(|e| !e.is_dir)
        .map(|e| e.relative_path.as_str())
        .collect();

    let mut replayed = 0usize;

    // New or modified local entries → Created / Modified events.
    for entry in &local_entries {
        if !entry.is_dir && is_ignored(&ignore, &entry.relative_path) {
            continue;
        }
        let abs = local_root.join(&entry.relative_path);
        let existing =
            items::get_by_relative_path(db.connection(), mapping_id, &entry.relative_path).await?;

        if entry.is_dir {
            // A directory we don't track yet → propagate its creation (empty
            // dirs included). A known dir needs nothing, unless its deletion is
            // still queued.
            if let Some(item) = existing {
                if item.kind == ItemKind::Dir {
                    ops::cancel_remote_delete(db.connection(), &item).await?;
                }
            } else {
                continuous::apply_local(
                    WatchEvent::Created(abs),
                    db,
                    mapping_id,
                    local_root,
                    symlinks,
                )
                .await?;
                replayed += 1;
            }
            continue;
        }

        match existing {
            // Shortcut pointer for a native Google Doc — never re-upload it.
            Some(item) if item.state == ItemState::Skipped => {}
            // A file at a tombstoned path was recreated while the daemon was down.
            // Its remote is in the trash, so there is nothing to compare against.
            Some(item) if item.trashed_at.is_some() => {
                continuous::apply_local(
                    WatchEvent::Created(abs),
                    db,
                    mapping_id,
                    local_root,
                    symlinks,
                )
                .await?;
                replayed += 1;
            }
            // Tracked file: replay only if its content actually drifted from the
            // last-synced fingerprint.
            Some(item) => {
                let (size, md5) = fingerprint::compute_local(&abs).await?;
                let changed_locally =
                    item.md5.as_deref() != Some(md5.as_str()) || item.size != Some(size);
                let is_queued = ops::is_queued(db.connection(), item.id, Operation::Upload).await?;
                if changed_locally && !is_queued {
                    continuous::apply_local(
                        WatchEvent::Modified(abs),
                        db,
                        mapping_id,
                        local_root,
                        symlinks,
                    )
                    .await?;
                    replayed += 1;
                } else if item.kind == ItemKind::File {
                    // It can be back while its deletion is still queued.
                    ops::cancel_remote_delete(db.connection(), &item).await?;
                }
            }
            // Brand-new local file created while the daemon was down.
            None => {
                continuous::apply_local(
                    WatchEvent::Created(abs),
                    db,
                    mapping_id,
                    local_root,
                    symlinks,
                )
                .await?;
                replayed += 1;
            }
        }
    }

    // Files we had synced that vanished locally while down → Deleted events.
    for item in items::list_for_mapping(db.connection(), mapping_id).await? {
        let abs = local_root.join(&item.relative_path);
        if item.remote_id.is_none()
            && std::fs::symlink_metadata(&abs).is_err()
            && ops::creation_of(db.connection(), item.id).await?.is_none()
        {
            // Never sent, and there is nothing left to send.
            items::delete(db.connection(), item.id).await?;
            continue;
        }
        let conn = db.connection();
        if local_file_paths.contains(item.relative_path.as_str())
            || !deletion_is_to_queue(conn, &item, &ignore).await?
        {
            continue;
        }
        // With a download queued, it is about to be written: the daemon may have set the
        // local version aside itself, for a conflict that is still open.
        if ops::is_queued(conn, item.id, Operation::Download).await? {
            continue;
        }
        continuous::apply_local(
            WatchEvent::Deleted(abs),
            db,
            mapping_id,
            local_root,
            symlinks,
        )
        .await?;
        replayed += 1;
    }

    Ok(replayed)
}

/// Whether the start-up scan has to delete `item` on Drive when it is missing here.
async fn deletion_is_to_queue(
    conn: &Connection,
    item: &SyncItem,
    ignore: &GlobSet,
) -> Result<bool> {
    Ok(item.kind == ItemKind::File
        && item.state != ItemState::Skipped
        && item.trashed_at.is_none()
        && !is_ignored(ignore, &item.relative_path)
        && !ops::is_queued(conn, item.id, Operation::DeleteRemote).await?)
}

/// The files the synced folder has to hold when it holds none of them: those that were
/// synced, or that Drive may have got, and whose deletion, or that of a folder above it, is
/// queued on neither side. Empty as soon as one of them is found. The local version of a file in conflict, set aside, stands
/// for it. The rows can still be at their former path when a rename was queued by an earlier
/// version (see [`resume_local_renames`]): the new one is looked at too.
///
/// The rows of folders and of native Google Docs do not tell, as they stay when those are
/// deleted while the daemon is stopped.
pub async fn missing_files(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    ignore_patterns: &[String],
) -> Result<Vec<String>> {
    let conn = db.connection();
    let ignore = crate::watch::build_ignore_matcher(ignore_patterns)?;
    let mut set_aside: HashMap<i64, Vec<String>> = HashMap::new();
    for conflict in conflicts::list_unresolved(conn).await? {
        set_aside
            .entry(conflict.sync_item_id.0)
            .or_default()
            .push(conflict.conflict_relative_path);
    }
    let rows = items::list_for_mapping(conn, mapping_id).await?;
    let renamed = renames::queued_with_a_path(conn, mapping_id).await?;
    let mut missing = Vec::new();
    for (item, on_disk) in rows.iter().zip(possible_paths(&rows, &renamed)) {
        if item.kind != ItemKind::File
            || (item.remote_id.is_none() && ops::creation_of(conn, item.id).await?.is_none())
        {
            continue;
        }
        let mut paths = set_aside.remove(&item.id.0).unwrap_or_default();
        paths.extend(on_disk);
        let is_expected = deletion_is_to_queue(conn, item, &ignore).await?
            && !clashes::is_leaving(conn, item).await?
            && !(item.is_import_pending()
                && ops::is_queued(conn, item.id, Operation::Download).await?);
        if !is_expected {
            continue;
        }
        if matches!(look_for(local_root, &paths), Look::Found) {
            return Ok(Vec::new());
        }
        missing.append(&mut paths);
    }
    Ok(missing)
}

/// The paths each row can be at on disk, given the renames that [`resume_local_renames`] has
/// still to apply: each one or not, in their order.
fn possible_paths(rows: &[SyncItem], renamed: &[(ops::OpId, ItemId, String)]) -> Vec<Vec<String>> {
    let mut paths: Vec<_> = rows
        .iter()
        .map(|row| vec![row.relative_path.clone()])
        .collect();
    for (_, id, to) in renamed {
        let Some(moved) = rows.iter().position(|row| row.id == *id) else {
            continue;
        };
        let from = paths[moved].clone();
        for paths in &mut paths {
            for i in 0..paths.len() {
                for from in &from {
                    let Some(below) = paths[i].strip_prefix(from.as_str()) else {
                        continue;
                    };
                    let path = format!("{to}{below}");
                    if (below.is_empty() || below.starts_with('/')) && !paths.contains(&path) {
                        paths.push(path);
                    }
                }
            }
        }
    }
    paths
}

/// What [`look_for`] sees.
#[derive(Debug, PartialEq, Eq)]
pub enum Look {
    /// At least one of the files is there.
    Found,
    /// None is.
    Absent,
    /// None is seen, but the disk could not tell for all of them: why, for the first one.
    Unknown(String),
}

/// Look for the files at `paths`, relative to `root`, until one is found.
pub fn look_for(root: &Path, paths: &[String]) -> Look {
    let mut unknown = None;
    for path in paths {
        let path = root.join(path);
        match std::fs::symlink_metadata(&path) {
            Ok(meta) if !meta.is_dir() => return Look::Found,
            Ok(_) => {}
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {}
            Err(e) => {
                unknown.get_or_insert_with(|| format!("`{}`: {e}", path.display()));
            }
        }
    }
    unknown.map_or(Look::Absent, Look::Unknown)
}

/// Walk the local tree, returning every file and directory beneath `root` (excluding
/// the root itself, any `.air-drive-partial/` staging artefacts and a desktop trash). `policy`
/// decides how symlinks are treated ([`classify_local`]).
fn walk_local(root: &Path, policy: SymlinkPolicy) -> Result<Vec<LocalEntry>> {
    let mut out = Vec::new();
    let mut visited = HashSet::new();
    collect_local(root, root, policy, &mut visited, &mut out)?;
    out.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    Ok(out)
}

fn collect_local(
    root: &Path,
    dir: &Path,
    policy: SymlinkPolicy,
    visited: &mut HashSet<PathBuf>,
    out: &mut Vec<LocalEntry>,
) -> Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == crate::engine::staging::PARTIAL_DIR || crate::trash::is_in_trash(&path, root) {
            continue;
        }
        let rel = path
            .strip_prefix(root)
            .map_err(|e| Error::Mapping(format!("strip_prefix: {e}")))?
            .to_string_lossy()
            .replace(std::path::MAIN_SEPARATOR, "/");
        match classify_local(&path, root, policy) {
            Some(LocalKind::Dir) => {
                out.push(LocalEntry {
                    relative_path: rel.clone(),
                    is_dir: true,
                });
                // Loop guard: when following symlinks, a directory link can point
                // back into the tree and cycle. Descend into each canonical dir
                // at most once. In `Skip` mode no link is followed, so there is
                // no cycle and we descend unconditionally (no canonicalize cost).
                let descend = match policy {
                    SymlinkPolicy::Follow => match std::fs::canonicalize(&path) {
                        Ok(canon) => visited.insert(canon),
                        Err(_) => false,
                    },
                    SymlinkPolicy::Skip => true,
                };
                if descend {
                    collect_local(root, &path, policy, visited, out)?;
                }
            }
            Some(LocalKind::File) => {
                out.push(LocalEntry {
                    relative_path: rel,
                    is_dir: false,
                });
            }
            // Symlink under Skip, escaping/broken link under Follow, or a special
            // file — skipped.
            None => {}
        }
    }
    Ok(())
}

/// Walk the remote tree under `root_id` via `list_children` calls in BFS order.
///
/// `list_children` now requests `size`+`md5Checksum` alongside id/name/mime in a
/// single `files.list` call, so each leaf needs zero follow-up requests. The walk
/// costs exactly one `files.list` per directory.
async fn walk_remote(http: &DriveHttp, root_id: &str) -> Result<Vec<RemoteEntry>> {
    let mut out = Vec::new();
    let mut queue: VecDeque<(String, String)> = VecDeque::new();
    queue.push_back((root_id.to_owned(), String::new()));
    while let Some((parent_id, parent_path)) = queue.pop_front() {
        let children = metadata::list_children(http, &parent_id).await?;
        for c in children {
            // Reject attacker-controlled names that aren't a single safe path
            // component (`..`, `a/b`, …) before they're joined into a path the
            // engine writes under `local_root` — they could otherwise escape it.
            if !metadata::is_safe_name(&c.name) {
                tracing::warn!(
                    name = %c.name,
                    "skipping remote entry with an unsafe path component"
                );
                continue;
            }
            let rel = if parent_path.is_empty() {
                c.name.clone()
            } else {
                format!("{parent_path}/{}", c.name)
            };
            if c.is_folder() {
                out.push(RemoteEntry {
                    relative_path: rel.clone(),
                    id: c.id.clone(),
                    is_dir: true,
                    size: 0,
                    md5: None,
                    mime_type: c.mime_type,
                });
                queue.push_back((c.id, rel));
            } else {
                out.push(RemoteEntry {
                    relative_path: rel,
                    id: c.id,
                    is_dir: false,
                    size: c.size.unwrap_or(0),
                    md5: c.md5,
                    mime_type: c.mime_type,
                });
            }
        }
    }
    out.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    Ok(out)
}

/// Split a relative path into `(parent_dir, file_name)`. `"a/b/c.txt"` → `("a/b", "c.txt")`,
/// `"top.txt"` → `("", "top.txt")`.
fn split_parent(rel: &str) -> (&str, &str) {
    match rel.rsplit_once('/') {
        Some((parent, name)) => (parent, name),
        None => ("", rel),
    }
}

async fn record_synced_dir(
    db: &Db,
    mapping_id: MappingId,
    relative_path: &str,
    remote_id: &str,
) -> Result<()> {
    // Idempotent: an interrupted initial pass (cursor not yet written) may have
    // already recorded this row. On re-run, leave the existing one in place
    // rather than hitting the (mapping_id, relative_path) unique constraint.
    if items::get_by_relative_path(db.connection(), mapping_id, relative_path)
        .await?
        .is_some()
    {
        return Ok(());
    }
    items::insert(
        db.connection(),
        &NewSyncItem {
            mapping_id,
            relative_path: relative_path.to_owned(),
            kind: ItemKind::Dir,
            remote_id: Some(remote_id.to_owned()),
            size: None,
            md5: None,
            local_inode: None,
            last_synced_at: unix_now(),
            state: ItemState::Synced,
        },
    )
    .await?;
    Ok(())
}

/// Record a native Google Doc shortcut as a `skipped`, md5-less file `sync_item`.
/// The on-disk pointer is written by the caller; this row keeps the daemon from
/// uploading it back and lets `air-drive status` surface it (issue #3).
async fn record_skipped_shortcut(
    db: &Db,
    mapping_id: MappingId,
    relative_path: &str,
    remote_id: &str,
) -> Result<()> {
    items::insert(
        db.connection(),
        &NewSyncItem {
            mapping_id,
            relative_path: relative_path.to_owned(),
            kind: ItemKind::File,
            remote_id: Some(remote_id.to_owned()),
            size: None,
            md5: None,
            local_inode: None,
            last_synced_at: unix_now(),
            state: ItemState::Skipped,
        },
    )
    .await?;
    Ok(())
}

async fn record_synced_item(
    db: &Db,
    mapping_id: MappingId,
    relative_path: &str,
    remote_id: Option<String>,
    size: i64,
    md5: String,
) -> Result<()> {
    // Idempotent on re-run of an interrupted initial pass — see `record_synced_dir`.
    if items::get_by_relative_path(db.connection(), mapping_id, relative_path)
        .await?
        .is_some()
    {
        return Ok(());
    }
    items::insert(
        db.connection(),
        &NewSyncItem {
            mapping_id,
            relative_path: relative_path.to_owned(),
            kind: ItemKind::File,
            remote_id,
            size: Some(size),
            md5: Some(md5),
            local_inode: None,
            last_synced_at: unix_now(),
            state: ItemState::Synced,
        },
    )
    .await?;
    Ok(())
}

/// Drop the rows that an interrupted pass left, with their operations, unless Drive still has
/// the same item at the same path. Such a row would tie what is at its path now to an item
/// that was moved or deleted on Drive since.
///
/// A file that the pass uploaded is linked to its row, if it is not yet. `remote_entries` can be
/// late to tell of it: it is then asked for by its id, and added to them.
async fn forget_what_moved(
    http: &DriveHttp,
    db: &Db,
    mapping_id: MappingId,
    remote_root_id: &str,
    remote_entries: &mut Vec<RemoteEntry>,
) -> Result<()> {
    let conn = db.connection();
    let mut on_drive: HashMap<String, Vec<(String, RemoteEntry)>> = HashMap::new();
    let mut folders: HashSet<(String, String)> = HashSet::new();
    folders.insert((String::new(), remote_root_id.to_owned()));
    for entry in remote_entries.iter() {
        let path = &entry.relative_path;
        let is_shortcut = !entry.is_dir && shortcut::is_native(&entry.mime_type);
        let local = match is_shortcut {
            true => shortcut::relative_path(path, &entry.mime_type),
            false => path.clone(),
        };
        if entry.is_dir {
            folders.insert((path.clone(), entry.id.clone()));
        }
        let same_id = on_drive.entry(entry.id.clone()).or_default();
        same_id.push((local, entry.clone()));
    }
    for row in items::list_for_mapping(conn, mapping_id).await? {
        let creation = match row.remote_id {
            Some(_) => None,
            None => ops::creation_of(conn, row.id).await?,
        };
        let id = row.remote_id.as_ref().or(creation.as_ref().map(|c| &c.id));
        let mut found = None;
        if let Some(id) = id {
            found = match on_drive.get(id) {
                Some(listed) => {
                    let mut listed = listed.iter();
                    let there = listed.find(|(path, _)| *path == row.relative_path);
                    there.map(|(_, entry)| entry.clone())
                }
                None if row.kind == ItemKind::File && row.state != ItemState::Skipped => {
                    let late = find_unlisted(http, &folders, &row.relative_path, id).await?;
                    remote_entries.extend(late.clone());
                    late
                }
                None => None,
            };
        }
        match (found, creation) {
            (None, _) => items::delete(conn, row.id).await?,
            (Some(file), Some(creation)) => {
                let (size, md5) = (Some(file.size), file.md5.as_deref());
                renames::link_creation(conn, row.id, &creation, size, md5, unix_now()).await?;
            }
            (Some(_), None) => {}
        }
    }
    Ok(())
}

/// The file `id` that a listing of Drive did not tell of, if it is at `path`. It is only asked
/// for when its folder, among `folders`, is still there: with it, all that it had can be gone.
async fn find_unlisted(
    http: &DriveHttp,
    folders: &HashSet<(String, String)>,
    path: &str,
    id: &str,
) -> Result<Option<RemoteEntry>> {
    let (parent, name) = split_parent(path);
    if !folders.iter().any(|(folder, _)| folder == parent) {
        return Ok(None);
    }
    let found = metadata::find_live(http, id).await?;
    let is_there = |file: &metadata::LiveItem| {
        let mut parents = file.parents.iter();
        let is_in = parents.any(|id| folders.contains(&(parent.to_owned(), id.clone())));
        is_in && file.meta.name == name
    };
    Ok(found.filter(is_there).map(|file| RemoteEntry {
        relative_path: path.to_owned(),
        id: file.meta.id,
        is_dir: false,
        size: file.meta.size.unwrap_or(0),
        md5: file.meta.md5,
        mime_type: file.meta.mime_type,
    }))
}

/// Queue the download of a file that is not at `rel` once the bulk transfer is over, as for
/// one that is new on Drive. The row that an interrupted pass left for it is replaced; that of
/// another file of the same name on Drive keeps the path.
async fn queue_missing_download(
    db: &Db,
    mapping_id: MappingId,
    rel: &str,
    remote_id: &str,
    size: i64,
    md5: &str,
) -> Result<()> {
    let conn = db.connection();
    if let Some(row) = items::get_by_relative_path(conn, mapping_id, rel).await? {
        if row.remote_id.as_deref() != Some(remote_id) {
            return Ok(());
        }
        items::delete(conn, row.id).await?;
    }
    tracing::warn!(relative_path = %rel, "not downloaded by the bulk transfer, queued");
    continuous::import_file(db, mapping_id, rel, remote_id, size, md5).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{accounts, mapping};

    #[test]
    fn split_parent_root_vs_nested() {
        assert_eq!(split_parent("a.txt"), ("", "a.txt"));
        assert_eq!(split_parent("dir/a.txt"), ("dir", "a.txt"));
        assert_eq!(split_parent("a/b/c.txt"), ("a/b", "c.txt"));
    }

    #[tokio::test]
    async fn a_row_of_an_interrupted_pass_stays_only_for_the_same_item_at_the_same_path() {
        let tmp = tempfile::tempdir().unwrap();
        let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
        let conn = db.connection();
        let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
        let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1)
            .await
            .unwrap();
        for (path, id) in [
            ("same.txt", Some("same")),
            ("moved.txt", Some("moved")),
            ("replaced.txt", Some("old")),
            ("deleted.txt", Some("deleted")),
            ("unsent.txt", None),
            ("late", Some("late")),
            ("d/late-below", Some("late-below")),
            ("d/late-moved", Some("late-moved")),
            ("late-renamed", Some("late-renamed")),
            ("late-trashed", Some("late-trashed")),
            ("gone/below", Some("below-gone")),
        ] {
            let (id, md5) = (id.map(str::to_owned), "v0".to_owned());
            record_synced_item(&db, mapping_id, path, id, 2, md5)
                .await
                .unwrap();
        }
        for path in ["listed-lost", "late-lost", "never-created"] {
            let payload = ops::encode_payload(&ops::UploadPayload {
                creates: Some(ops::Creation {
                    id: path.to_owned(),
                    path: path.to_owned(),
                }),
                sent: vec!["v0".to_owned()],
            });
            continuous::queue_new_file(&db, mapping_id, path, Some(&payload))
                .await
                .unwrap();
        }
        for (path, id) in [("d", "d"), ("replaced", "old-d")] {
            record_synced_dir(&db, mapping_id, path, id).await.unwrap();
        }
        for (path, id) in [("doc.gdoc", "doc"), ("old.gdoc", "moved-doc")] {
            let recorded = record_skipped_shortcut(&db, mapping_id, path, id).await;
            recorded.unwrap();
        }

        let entry = |path: &str, id: &str, mime: &str, md5: Option<&str>| RemoteEntry {
            relative_path: path.to_owned(),
            id: id.to_owned(),
            is_dir: mime.ends_with("folder"),
            size: 2,
            md5: md5.map(str::to_owned),
            mime_type: mime.to_owned(),
        };
        let file = |path, id| entry(path, id, "text/plain", Some("v1"));
        let folder = |path, id| entry(path, id, "application/vnd.google-apps.folder", None);
        let doc = |path, id| entry(path, id, "application/vnd.google-apps.document", None);
        let on_drive = [
            file("same.txt", "same"),
            entry("listed-lost", "listed-lost", "text/plain", Some("v0")),
            file("elsewhere.txt", "moved"),
            file("replaced.txt", "new"),
            file("unsent.txt", "theirs"),
            folder("d", "d"),
            folder("replaced", "new-d"),
            doc("doc", "doc"),
            doc("new", "moved-doc"),
        ];
        let is_file = |request: &wiremock::Request| {
            let id = request.url.path().strip_prefix("/files/").unwrap();
            let (name, parent, trashed) = match id {
                "late" | "late-lost" => (id, "rid", false),
                "late-below" => (id, "d", false),
                "late-moved" => (id, "old-d", false),
                "late-renamed" => ("other", "rid", false),
                "late-trashed" => (id, "rid", true),
                _ => return wiremock::ResponseTemplate::new(404),
            };
            wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": id, "name": name, "parents": [parent], "trashed": trashed,
                "size": "2", "md5Checksum": "v0",
            }))
        };
        let drive = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .respond_with(is_file)
            .mount(&drive)
            .await;
        let token = Arc::new(crate::drive::auth::StaticToken::new("t"));
        let http = DriveHttp::with_bases(token, drive.uri(), drive.uri()).unwrap();
        let mut entries = on_drive.to_vec();
        forget_what_moved(&http, &db, mapping_id, "rid", &mut entries)
            .await
            .unwrap();

        let rows = items::list_for_mapping(conn, mapping_id).await.unwrap();
        let left: Vec<_> = rows.iter().map(|row| row.relative_path.as_str()).collect();
        let kept = [
            "d",
            "d/late-below",
            "doc.gdoc",
            "late",
            "late-lost",
            "listed-lost",
            "same.txt",
        ];
        assert_eq!(left, kept);
        for path in ["late-lost", "listed-lost"] {
            let row = rows.iter().find(|row| row.relative_path == path).unwrap();
            assert_eq!(row.remote_id.as_deref(), Some(path));
            assert_eq!(row.md5.as_deref(), Some("v0"));
        }
        let mut added: Vec<_> = entries[on_drive.len()..]
            .iter()
            .map(|entry| (entry.relative_path.as_str(), entry.id.as_str()))
            .collect();
        added.sort();
        let late = [
            ("d/late-below", "late-below"),
            ("late", "late"),
            ("late-lost", "late-lost"),
        ];
        assert_eq!(added, late);
        let asked = drive.received_requests().await.unwrap();
        assert!(!asked.iter().any(|r| r.url.path() == "/files/below-gone"));
    }

    /// A pass that runs again finds the rows of the one that was interrupted.
    #[tokio::test]
    async fn a_missing_download_is_queued_once_whatever_row_it_had() {
        let tmp = tempfile::tempdir().unwrap();
        let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
        let conn = db.connection();
        let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
        let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1)
            .await
            .unwrap();
        for (path, id) in [("synced.txt", "f"), ("namesake.txt", "other")] {
            let (id, md5) = (Some(id.to_owned()), "v0".to_owned());
            record_synced_item(&db, mapping_id, path, id, 2, md5)
                .await
                .unwrap();
        }

        for (path, id) in [("synced.txt", "f"), ("new.txt", "n"), ("namesake.txt", "s")] {
            for _ in 0..2 {
                queue_missing_download(&db, mapping_id, path, id, 3, "v1")
                    .await
                    .unwrap();
            }
        }

        let mut queued = Vec::new();
        for op in ops::all(conn).await.unwrap() {
            let row = items::get_by_id(conn, op.sync_item_id).await.unwrap();
            let row = row.unwrap();
            assert!(row.is_import_pending() && row.md5.as_deref() == Some("v1"));
            queued.push((row.relative_path, op.op));
        }
        let expected = ["synced.txt", "new.txt"].map(|p| (p.to_owned(), Operation::Download));
        assert_eq!(queued, expected);
        let namesake = items::get_by_relative_path(conn, mapping_id, "namesake.txt").await;
        let namesake = namesake.unwrap().unwrap();
        assert_eq!(namesake.remote_id.as_deref(), Some("other"));
        assert_eq!(namesake.state, ItemState::Synced);
    }

    /// As when the daemon is started several times without network.
    #[tokio::test]
    async fn startup_local_scan_queues_each_change_once() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        std::fs::create_dir(&root).unwrap();
        let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
        let conn = db.connection();
        let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
        let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1)
            .await
            .unwrap();
        let mut ids = HashMap::new();
        for path in ["back.txt", "changed.txt", "gone.txt"] {
            let (id, md5) = (Some(path.to_owned()), "v0".to_owned());
            record_synced_item(&db, mapping_id, path, id, 2, md5)
                .await
                .unwrap();
            let item = items::get_by_relative_path(conn, mapping_id, path).await;
            ids.insert(path, item.unwrap().unwrap().id);
        }
        for path in ["back.txt", "changed.txt", "created.txt"] {
            std::fs::write(root.join(path), "v1").unwrap();
        }
        let now = unix_now();
        for op in [Operation::Upload, Operation::DeleteRemote] {
            ops::enqueue(conn, ids["back.txt"], op, None, now)
                .await
                .unwrap();
        }

        for replayed in [3, 0] {
            let scanned = startup_local_scan(&db, mapping_id, &root, &[], SymlinkPolicy::Skip);
            assert_eq!(scanned.await.unwrap(), replayed);
            let mut queued = Vec::new();
            for op in ops::all(conn).await.unwrap() {
                let item = items::get_by_id(conn, op.sync_item_id).await.unwrap();
                queued.push((item.unwrap().relative_path, op.op));
            }
            let expected = [
                ("back.txt", Operation::Upload),
                ("changed.txt", Operation::Upload),
                ("created.txt", Operation::Upload),
                ("gone.txt", Operation::DeleteRemote),
            ];
            assert_eq!(queued, expected.map(|(path, op)| (path.to_owned(), op)));
        }
    }

    #[tokio::test]
    async fn a_file_is_expected_unless_it_left_or_never_came() {
        type Setup = (ItemState, Option<i64>, Option<Operation>);
        let cases: [(&str, Setup, bool); 10] = [
            ("a.txt", (ItemState::Synced, None, None), true),
            (
                "a.txt",
                (ItemState::Synced, None, Some(Operation::Upload)),
                true,
            ),
            (
                "a.txt",
                (ItemState::Synced, None, Some(Operation::Download)),
                true,
            ),
            ("a.txt", (ItemState::PendingLocal, None, None), true),
            (
                "a.txt",
                (ItemState::PendingLocal, None, Some(Operation::Download)),
                false,
            ),
            (
                "a.txt",
                (ItemState::Synced, None, Some(Operation::DeleteRemote)),
                false,
            ),
            ("a.txt", (ItemState::Synced, Some(1), None), false),
            ("a.gdoc", (ItemState::Skipped, None, None), false),
            ("a.swp", (ItemState::Synced, None, None), false),
            (
                "a.txt",
                (ItemState::Synced, None, Some(Operation::DeleteLocal)),
                false,
            ),
        ];
        for (path, (state, trashed_at, op), expected) in cases {
            let tmp = tempfile::tempdir().unwrap();
            let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
            let conn = db.connection();
            let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
            let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1)
                .await
                .unwrap();
            let expects = async || {
                let ignored = ["*.swp".to_owned()];
                let missing = missing_files(&db, mapping_id, tmp.path(), &ignored).await;
                !missing.unwrap().is_empty()
            };
            record_synced_dir(&db, mapping_id, "d", "d").await.unwrap();
            record_synced_item(&db, mapping_id, "new.txt", None, 1, "m".into())
                .await
                .unwrap();
            assert!(!expects().await);

            record_synced_item(&db, mapping_id, path, Some("id".into()), 1, "m".into())
                .await
                .unwrap();
            let item = items::get_by_relative_path(conn, mapping_id, path).await;
            let id = item.unwrap().unwrap().id;
            items::set_state(conn, id, state).await.unwrap();
            if let Some(at) = trashed_at {
                items::mark_trashed(conn, id, at).await.unwrap();
            }
            if let Some(op) = op {
                ops::enqueue(conn, id, op, None, 1).await.unwrap();
            }
            assert_eq!(expects().await, expected, "{path} {state:?} {op:?}");
        }
    }

    #[tokio::test]
    async fn a_file_is_not_expected_once_its_folder_leaves() {
        for (op, expected) in [
            (Operation::DeleteRemote, false),
            (Operation::DeleteLocal, false),
            (Operation::RenameRemote, true),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
            let conn = db.connection();
            let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
            let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1)
                .await
                .unwrap();
            for dir in ["d", "d/sub", "other"] {
                record_synced_dir(&db, mapping_id, dir, dir).await.unwrap();
            }
            let id = Some("id".to_owned());
            record_synced_item(&db, mapping_id, "d/sub/a.txt", id, 1, "m".into())
                .await
                .unwrap();
            for (dir, expected) in [("other", true), ("d", expected)] {
                let item = items::get_by_relative_path(conn, mapping_id, dir).await;
                ops::enqueue(conn, item.unwrap().unwrap().id, op, None, 1)
                    .await
                    .unwrap();
                let missing = missing_files(&db, mapping_id, tmp.path(), &[]).await;
                assert_eq!(!missing.unwrap().is_empty(), expected, "{op:?} on {dir}");
            }
        }
    }

    #[tokio::test]
    async fn files_are_missing_until_one_of_them_is_found() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        std::fs::create_dir_all(root.join("a.txt")).unwrap();
        for stray in ["stray.txt", ".a.swp", "d"] {
            std::fs::write(root.join(stray), "stray").unwrap();
        }
        let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
        let conn = db.connection();
        let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
        let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1)
            .await
            .unwrap();
        for path in ["a.txt", "d/b.txt"] {
            record_synced_item(&db, mapping_id, path, Some(path.into()), 1, "m".into())
                .await
                .unwrap();
        }
        record_synced_item(&db, mapping_id, "stray.txt", None, 1, "m".into())
            .await
            .unwrap();
        let missing = async || missing_files(&db, mapping_id, &root, &[]).await.unwrap();
        assert_eq!(missing().await, ["a.txt", "d/b.txt"]);

        let item = items::get_by_relative_path(conn, mapping_id, "a.txt").await;
        let id = item.unwrap().unwrap().id;
        conflicts::insert(conn, id, "a.txt", "a.conflict.txt", 1)
            .await
            .unwrap();
        assert_eq!(
            missing().await,
            ["a.conflict.txt", "a.txt", "d/b.txt"],
            "nor is its copy there"
        );
        std::fs::write(root.join("a.conflict.txt"), "mine").unwrap();
        assert!(missing().await.is_empty());
        std::fs::remove_file(root.join("a.conflict.txt")).unwrap();

        std::fs::remove_file(root.join("d")).unwrap();
        std::fs::create_dir(root.join("d")).unwrap();
        assert!(!missing().await.is_empty());
        std::fs::write(root.join("d/b.txt"), "b").unwrap();
        assert!(missing().await.is_empty());
    }

    #[tokio::test]
    async fn a_file_drive_may_have_got_is_expected() {
        let tmp = tempfile::tempdir().unwrap();
        let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
        let conn = db.connection();
        let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
        let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1)
            .await
            .unwrap();
        record_synced_item(&db, mapping_id, "a.txt", None, 1, "m".into())
            .await
            .unwrap();
        let item = items::get_by_relative_path(conn, mapping_id, "a.txt").await;
        let id = item.unwrap().unwrap().id;
        let op = ops::enqueue(conn, id, Operation::Upload, None, 1)
            .await
            .unwrap();
        let missing = async || {
            missing_files(&db, mapping_id, tmp.path(), &[])
                .await
                .unwrap()
        };
        assert!(missing().await.is_empty(), "never sent");

        let creation = ops::Creation {
            id: "new".to_owned(),
            path: "a.txt".to_owned(),
        };
        ops::record_creation(conn, op, &creation).await.unwrap();
        assert_eq!(missing().await, ["a.txt"]);
    }

    /// The queue as an earlier version left it, see [`resume_local_renames`].
    #[tokio::test]
    async fn a_file_renamed_by_an_earlier_version_is_found_at_its_new_path() {
        let renames = [
            ("d/sub/x.txt", "d/sub/y.txt"),
            ("d/sub", "d/s"),
            ("d", "e"),
            ("a.txt", "b.txt"),
            ("a.txt", "c.txt"),
        ];
        for (on_disk, found) in [
            ("d/sub/x.txt", true),
            ("e/sub/x.txt", true),
            ("e/s/x.txt", true),
            ("e/s/y.txt", true),
            ("d/s/y.txt", true),
            ("b.txt", true),
            ("c.txt", true),
            ("d2/y.txt", true),
            ("e2/y.txt", false),
            ("stray.txt", false),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path().join("root");
            let on_disk = root.join(on_disk);
            std::fs::create_dir_all(on_disk.parent().unwrap()).unwrap();
            std::fs::write(&on_disk, "v").unwrap();
            let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
            let conn = db.connection();
            let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
            let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1)
                .await
                .unwrap();
            for dir in ["d", "d/sub", "d2"] {
                record_synced_dir(&db, mapping_id, dir, dir).await.unwrap();
            }
            for file in ["a.txt", "d/sub/x.txt", "d2/y.txt"] {
                record_synced_item(&db, mapping_id, file, Some(file.into()), 1, "m".into())
                    .await
                    .unwrap();
            }
            for (from, to) in renames {
                let item = items::get_by_relative_path(conn, mapping_id, from).await;
                let payload = serde_json::json!({ "new_relative_path": to }).to_string();
                let id = item.unwrap().unwrap().id;
                ops::enqueue(conn, id, Operation::RenameRemote, Some(&payload), 1)
                    .await
                    .unwrap();
            }
            let missing = missing_files(&db, mapping_id, &root, &[]).await.unwrap();
            assert_eq!(missing.is_empty(), found, "{}", on_disk.display());
        }
    }

    #[test]
    fn a_file_the_disk_does_not_tell_about_is_not_absent() {
        let tmp = tempfile::tempdir().unwrap();
        // A link to itself fails with ELOOP, whoever runs the tests.
        std::os::unix::fs::symlink("loop", tmp.path().join("loop")).unwrap();
        std::fs::write(tmp.path().join("a.txt"), "a").unwrap();
        let look = |paths: &[&str]| {
            let paths: Vec<_> = paths.iter().map(|p| (*p).to_owned()).collect();
            look_for(tmp.path(), &paths)
        };
        assert_eq!(look(&["gone.txt", "a.txt/b.txt"]), Look::Absent);
        assert_eq!(look(&[]), Look::Absent);
        let unknown = look(&["gone.txt", "loop/b.txt"]);
        assert!(
            matches!(&unknown, Look::Unknown(why) if why.contains("loop/b.txt")),
            "{unknown:?}"
        );
        assert_eq!(look(&["loop/b.txt", "a.txt"]), Look::Found);
    }

    #[test]
    fn walk_local_skips_partial_dir() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("real.txt"), b"r").unwrap();
        let partial = tmp.path().join(crate::engine::staging::PARTIAL_DIR);
        std::fs::create_dir_all(&partial).unwrap();
        std::fs::write(partial.join("op-1"), b"stale").unwrap();
        let entries = walk_local(tmp.path(), SymlinkPolicy::Skip).unwrap();
        let names: Vec<&str> = entries.iter().map(|e| e.relative_path.as_str()).collect();
        assert!(names.contains(&"real.txt"));
        assert!(
            !names
                .iter()
                .any(|n| n.contains(crate::engine::staging::PARTIAL_DIR)),
            "partial entries should be filtered out: {names:?}"
        );
    }

    #[test]
    fn walk_local_skips_a_trash_at_the_root() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("real.txt"), b"r").unwrap();
        let trash = tmp.path().join(".Trash-1000/files");
        std::fs::create_dir_all(&trash).unwrap();
        std::fs::write(trash.join("a.txt"), b"a").unwrap();
        let entries = walk_local(tmp.path(), SymlinkPolicy::Skip).unwrap();
        let names: Vec<&str> = entries.iter().map(|e| e.relative_path.as_str()).collect();
        assert_eq!(names, ["real.txt"]);
    }

    #[test]
    fn walk_local_lists_nested_paths_with_forward_slashes() {
        let tmp = tempfile::tempdir().unwrap();
        let nested = tmp.path().join("a/b/c");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(nested.join("leaf.txt"), b"L").unwrap();
        let entries = walk_local(tmp.path(), SymlinkPolicy::Skip).unwrap();
        let paths: Vec<&str> = entries.iter().map(|e| e.relative_path.as_str()).collect();
        assert!(paths.contains(&"a/b/c/leaf.txt"), "got {paths:?}");
    }

    #[test]
    fn is_ignored_matches_on_file_name_at_any_depth() {
        let patterns: Vec<String> = ["*.swp", ".DS_Store"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let m = crate::watch::build_ignore_matcher(&patterns).unwrap();

        // Matches by base name, regardless of directory depth.
        assert!(is_ignored(&m, ".DS_Store"));
        assert!(is_ignored(&m, "docs/notes/.DS_Store"));
        assert!(is_ignored(&m, "deep/dir/scratch.swp"));
        assert!(is_ignored(&m, "d/.DS_Store.conflict-20260101T000000Z"));

        // Non-ignored files are kept.
        assert!(!is_ignored(&m, "keep.txt"));
        assert!(!is_ignored(&m, "docs/keep.txt"));
        assert!(!is_ignored(&m, "keep.conflict-20260101T000000Z.txt"));
        // The pattern matches the name, not a path segment.
        assert!(!is_ignored(&m, "swp/keep.txt"));
    }
}
