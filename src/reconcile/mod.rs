//! Reconciler: turn watcher + remote-change events into atomic `SyncEngine` operations.
//!
//! For the MVP only the **initial** reconciliation pass lives here. It walks
//! the local tree and the remote tree once, reconciles directories (so empty
//! folders propagate and every dir is persisted as a `kind='dir'` `sync_item`),
//! then classifies every leaf as `local-only`, `remote-only`, or `both`, and
//! dispatches `upload` / `download` to the configured [`SyncEngine`] until the
//! queue drains. The Drive `changes.getStartPageToken` it stores at the end is
//! asked for before the walk, so that the continuous-sync loop sees what changed
//! *during* the initial pass, along with what the pass did itself.
//!
//! A file that is on both sides with the same md5 is only recorded in `sync_item`. With
//! another content it is queued like a new local file, whose upload opens a conflict: the one
//! from Drive keeps the name.

pub mod conflict;
pub mod continuous;
mod downloads;
pub mod fingerprint;
mod first_uploads;
pub mod links;
pub mod missed;
pub mod shortcut;

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use globset::GlobSet;
use tokio_rusqlite::Connection;

use crate::config::SymlinkPolicy;
use crate::drive::http::DriveHttp;
use crate::drive::metadata;
use crate::engine::{SyncEngine, staging};
use crate::error::{Error, Result};
use crate::reconcile::first_uploads::FirstUploads;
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

use self::downloads::Downloads;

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

    // What changes on Drive from here on is for the first poll to report.
    let token = start_page_token(http).await?;
    let folder = identity_of(local_root)?;
    let mut local_entries = walk_local(local_root, symlinks)?.into_complete()?;
    let mut remote_entries = walk_remote(http, remote_root_id).await?;
    forget_what_moved(
        http,
        db,
        mapping_id,
        remote_root_id,
        &local_entries,
        &mut remote_entries,
    )
    .await?;
    let folders: Vec<_> = remote_entries
        .iter()
        .filter(|e| e.is_dir)
        .cloned()
        .collect();
    for folder in folders {
        let local = local_root.join(&folder.relative_path);
        if classify_local(&local, local_root, symlinks) == Some(LocalKind::File)
            && links::find(local_root, &folder.relative_path, symlinks).is_none()
        {
            let entries = (&mut local_entries, remote_entries.as_mut_slice());
            give_name_to_folder(db, mapping_id, local_root, &folder, entries).await?;
        }
    }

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
        // The conflict of a link that is set aside is held by the row.
        record_synced_dir(db, mapping_id, dir, &remote_id).await?;
        links::move_aside(db, mapping_id, local_root, dir, symlinks).await?;
        // Remote-only dir: materialise it locally (idempotent if already present).
        staging::create_folders(&local_root.join(dir)).await?;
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
                let (mime, id) = (&remote.mime_type, &remote.id);
                if links::find(local_root, &rel, symlinks).is_none() {
                    shortcut::write(&local_root.join(&rel), &shortcut::content(mime, id)).await?;
                }
                // With a link there, the start-up scan queues the writing.
                record_skipped_shortcut(db, mapping_id, &rel, id).await?;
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
    let downloads = Downloads {
        db,
        mapping_id,
        local_root,
        folder,
        symlinks,
    };
    let mut to_download: Vec<&RemoteEntry> = Vec::new();
    let mut uploads: Vec<String> = Vec::new();

    // Remote-only → download (skip ignored, skip md5-less which §1 handled).
    for remote in &remote_files {
        if local_paths.contains(remote.relative_path.as_str()) {
            continue; // both-sides — handled below
        }
        if is_ignored(&ignore, &remote.relative_path) {
            continue;
        }
        if remote.md5.is_none() {
            continue; // native Doc / md5-less: handled in §1
        }
        // The engine may go by path, which does not tell items of the same name apart.
        let namesakes = &remote_by_path[remote.relative_path.as_str()];
        if namesakes.iter().filter(|r| r.md5.is_some()).count() > 1
            || dir_paths.contains(&remote.relative_path)
        {
            downloads.queue(remote).await?;
        } else {
            to_download.push(remote);
        }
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
        uploads.push(local.relative_path.clone());
    }

    // Both-sides files: the same content is recorded as synced, without any transfer. One
    // that differs is only queued: the operations look at both sides just before they change
    // anything. A new version from Drive of a file that an interrupted pass had synced is
    // downloaded, anything else is a local change, queued once the transfer is over.
    let mut unsettled: Vec<&str> = Vec::new();
    let mut identical = Vec::new();
    for local in &local_files {
        let path = local.relative_path.as_str();
        let Some(on_drive) = remote_by_path.get(path) else {
            continue;
        };
        if is_ignored(&ignore, path) {
            continue;
        }
        let Some((size, md5)) = fingerprint_if_there(&local_root.join(path)).await? else {
            unsettled.push(path);
            continue;
        };
        let is_same = |r: &&&RemoteEntry| r.md5.as_deref() == Some(md5.as_str()) && r.size == size;
        if let Some(same) = on_drive.iter().find(is_same) {
            let id = Some(same.id.clone());
            identical.push((path, id, size, md5));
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
            unsettled.push(path);
        }
    }

    let paths = identical.iter().map(|(path, ..)| local_root.join(path));
    staging::sync_all_in_place(paths.collect(), local_root).await?;
    for (path, id, size, md5) in identical {
        record_synced_item(db, mapping_id, path, id, size, md5).await?;
    }

    // 3. Download, by batches of one transfer each. The list already encodes every policy
    //    decision from §1–§2.
    tracing::info!(
        downloads = to_download.len(),
        uploads = uploads.len(),
        dirs = dir_paths.len(),
        "initial reconciliation: starting the transfers"
    );
    // Before the uploads: a file deleted here while they run is then known.
    downloads
        .run(engine.as_ref(), remote_root_id, to_download)
        .await?;
    // 4. Upload the rest, each file recorded once Drive has it.
    let first_uploads = FirstUploads {
        http,
        engine: &engine,
        db,
        mapping_id,
        local_root,
        symlinks,
        folders: &remote_folder_ids,
    };
    first_uploads.run(uploads).await?;

    for path in unsettled {
        if local_root.join(path).is_file() {
            let event = WatchEvent::Modified(local_root.join(path));
            continuous::apply_local(event, db, mapping_id, local_root, &ignore, symlinks).await?;
        } else if items::get_by_relative_path(db.connection(), mapping_id, path)
            .await?
            .is_none()
            && let Some(remote) = remote_by_path[path].iter().find(|r| r.md5.is_some())
        {
            // Deleted since the listing: the version from Drive was never here.
            downloads.queue(remote).await?;
        }
    }

    ensure_same_folder(local_root, folder)?;

    // 5. Persist the changes cursor last: without it, the next start makes the pass again.
    cursor::set(db.connection(), mapping_id, &token, unix_now()).await?;
    tracing::info!("initial reconciliation complete");

    Ok(())
}

/// The device and the inode of a folder.
pub(crate) fn identity_of(folder: &Path) -> Result<(u64, u64)> {
    let meta = std::fs::metadata(folder)?;
    Ok((meta.dev(), meta.ino()))
}

/// Fail when another folder is at `root` than the one that had this identity: its disk was
/// unmounted, or another one mounted there. The files recorded would be taken for deleted. As
/// the cursor is not stored, the next start looks for them first.
fn ensure_same_folder(root: &Path, identity: (u64, u64)) -> Result<()> {
    if identity_of(root)? == identity {
        return Ok(());
    }
    Err(Error::Mapping(format!(
        "another folder is at `{}` since the first synchronization started: its disk was \
         probably unmounted. It starts over at the next start",
        root.display()
    )))
}

async fn start_page_token(http: &DriveHttp) -> Result<String> {
    let body = http.get_json("changes/startPageToken", &[]).await?;
    body.get("startPageToken")
        .and_then(|x| x.as_str())
        .map(str::to_owned)
        .ok_or_else(|| Error::Drive("missing startPageToken in response".into()))
}

fn is_gone(kind: ErrorKind) -> bool {
    use ErrorKind::{IsADirectory, NotADirectory, NotFound};
    matches!(kind, NotFound | NotADirectory | IsADirectory)
}

/// [`fingerprint::compute_local`], or `None` when the file is gone.
async fn fingerprint_if_there(path: &Path) -> Result<Option<(i64, String)>> {
    match fingerprint::compute_local(path).await {
        Ok(found) => Ok(Some(found)),
        Err(Error::Io(e)) if is_gone(e.kind()) => Ok(None),
        Err(e) => Err(e),
    }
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

/// Replay local changes that occurred while the daemon did not watch, stopped or making the
/// initial reconciliation: diff the local tree against the last-synced fingerprints in
/// `sync_item` and feed the differences through [`continuous::apply_local`] as synthesized watch events.
/// The change cursor is intentionally **not** touched — remote-side offline
/// changes are recovered by the change poller from the persisted cursor.
///
/// Drive is not asked anything, so that the changes are queued even when it is unreachable.
/// What it has is compared just before it is replaced or deleted ([`SyncEngine::update`],
/// [`SyncEngine::delete_remote`]), so a concurrent remote edit is never overwritten.
///
/// Runs on every daemon start, once the watcher is live. What is gone when its turn comes is
/// left to the events, and what they tell was renamed to [`compare_renamed`]. Returns how many
/// changes were replayed.
pub async fn startup_local_scan(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    ignore_patterns: &[String],
    symlinks: SymlinkPolicy,
) -> Result<usize> {
    let ignore = crate::watch::build_ignore_matcher(ignore_patterns)?;
    let entries = walk_local(local_root, symlinks)?.entries;
    compare(
        &entries, None, db, mapping_id, local_root, &ignore, symlinks,
    )
    .await
}

/// Do the same for what is at the paths of `renamed`, and below, once the rows have followed.
///
/// The scan may have missed any part of what was renamed while it ran, and the event of a
/// rename does not tell what had changed in it before. A path where nothing is any more is
/// left to the event that tells why.
pub async fn compare_renamed(
    renamed: &BTreeSet<PathBuf>,
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    ignore_patterns: &[String],
    symlinks: SymlinkPolicy,
) -> Result<usize> {
    let ignore = crate::watch::build_ignore_matcher(ignore_patterns)?;
    let mut found = Listing::default();
    let mut visited = HashSet::new();
    let mut tops = HashSet::new();
    for path in renamed {
        let rel = relative_path(local_root, path)?;
        if is_at_or_below(&rel, &tops)
            || std::fs::symlink_metadata(path).is_err()
            || links::is_below(local_root, &rel, symlinks)
        {
            continue;
        }
        collect_entry(local_root, path, symlinks, &mut visited, &mut found)?;
        // The scan may have queued them, as it missed the link that replaced them. One queued
        // for what was really deleted before the link came is no different.
        for item in renames::with_queued_deletion(db.connection(), mapping_id, &rel).await? {
            if links::find(local_root, &item.relative_path, symlinks).is_some() {
                ops::cancel_remote_delete(db.connection(), &item).await?;
            }
        }
        tops.insert(rel);
    }
    let entries = found.readable()?.sorted().entries;
    compare(
        &entries,
        Some(&tops),
        db,
        mapping_id,
        local_root,
        &ignore,
        symlinks,
    )
    .await
}

/// Replay the differences between `entries` and the rows, those at or below `tops` only if any.
async fn compare(
    entries: &[LocalEntry],
    tops: Option<&HashSet<String>>,
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    ignore: &GlobSet,
    symlinks: SymlinkPolicy,
) -> Result<usize> {
    let mut replayed = 0;
    let local_file_paths: HashSet<&str> = entries
        .iter()
        .filter(|e| !e.is_dir)
        .map(|e| e.relative_path.as_str())
        .collect();

    // New or modified local entries → Created / Modified events.
    for entry in entries {
        if !entry.is_dir && is_ignored(ignore, &entry.relative_path) {
            continuous::keep_on_drive(db, mapping_id, &entry.relative_path).await?;
            continue;
        }
        if scan_entry(entry, db, mapping_id, local_root, ignore, symlinks).await? {
            replayed += 1;
        }
    }

    // A link that is not followed is no deletion of what it took the place of.
    let is_replaced = |path: &str| links::find(local_root, path, symlinks).is_some();
    let is_compared = |path: &str| tops.is_none_or(|tops| is_at_or_below(path, tops));
    let is_to_come = |item: &SyncItem| {
        let path = &item.relative_path;
        is_compared(path)
            && is_replaced(path)
            && (item.kind == ItemKind::Dir || !is_ignored(ignore, path))
    };
    links::download_again(db, mapping_id, is_to_come).await?;

    // Files we had synced that vanished locally while down → Deleted events.
    for item in items::list_for_mapping(db.connection(), mapping_id).await? {
        if !is_compared(&item.relative_path) {
            continue;
        }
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
            || is_replaced(&item.relative_path)
            || !deletion_is_to_queue(conn, &item, ignore).await?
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
            ignore,
            symlinks,
        )
        .await?;
        replayed += 1;
    }

    Ok(replayed)
}

/// Replay the change made to a listed entry, if any. Returns whether there was one.
async fn scan_entry(
    entry: &LocalEntry,
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    ignore: &GlobSet,
    symlinks: SymlinkPolicy,
) -> Result<bool> {
    let conn = db.connection();
    let abs = local_root.join(&entry.relative_path);
    let existing = items::get_by_relative_path(conn, mapping_id, &entry.relative_path).await?;
    let event = match existing {
        // A known dir needs nothing, unless its deletion is still queued.
        Some(item) if entry.is_dir => {
            if item.kind == ItemKind::Dir {
                ops::cancel_remote_delete(conn, &item).await?;
            }
            return Ok(false);
        }
        // Shortcut pointer for a native Google Doc — never re-upload it.
        Some(item) if item.state == ItemState::Skipped => {
            if shortcut::is_back(&item, &abs).await {
                ops::cancel_remote_delete(conn, &item).await?;
            }
            return Ok(false);
        }
        // Tracked file: replay only if its content actually drifted from the
        // last-synced fingerprint.
        Some(item) if item.trashed_at.is_none() => {
            let Some((size, md5)) = fingerprint_if_there(&abs).await? else {
                return Ok(false);
            };
            let changed_locally =
                item.md5.as_deref() != Some(md5.as_str()) || item.size != Some(size);
            if !changed_locally || ops::is_queued(conn, item.id, Operation::Upload).await? {
                if item.kind == ItemKind::File {
                    // It can be back while its deletion is still queued.
                    ops::cancel_remote_delete(conn, &item).await?;
                }
                return Ok(false);
            }
            WatchEvent::Modified(abs)
        }
        // New here, an empty dir included, or a file recreated at a tombstoned path: its
        // remote is in the trash, so there is nothing to compare against.
        _ => WatchEvent::Created(abs),
    };
    continuous::apply_local(event, db, mapping_id, local_root, ignore, symlinks).await?;
    Ok(true)
}

fn is_at_or_below(path: &str, tops: &HashSet<String>) -> bool {
    let above = path.match_indices('/').map(|(at, _)| &path[..at]);
    above.chain([path]).any(|path| tops.contains(path))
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
/// queued on neither side. Empty as soon as one of them is found. One below a symlink that is
/// not followed, which took the place of its folder, is not expected. The local version of a
/// file in conflict, set aside, stands for it. The rows can still be at their former path when a
/// rename was queued by an earlier version (see [`resume_local_renames`]), or was interrupted (see
/// [`ops::record_begun`]): the new one is looked at too.
///
/// The rows of folders and of native Google Docs do not tell, as they stay when those are
/// deleted while the daemon is stopped.
pub async fn missing_files(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    ignore_patterns: &[String],
    symlinks: SymlinkPolicy,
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
    let mut renamed = renames::queued_with_a_path(conn, mapping_id).await?;
    for (op, payload) in ops::begun_renames(conn, mapping_id).await? {
        let path = clashes::path_on_disk(conn, payload).await?;
        renamed.push((op.id, op.sync_item_id, path));
    }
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
        match look_for(local_root, &paths) {
            Look::Found => return Ok(Vec::new()),
            Look::Absent if links::is_below(local_root, &item.relative_path, symlinks) => {}
            _ => missing.append(&mut paths),
        }
    }
    Ok(missing)
}

/// The paths each row can be at on disk, given the renames that the rows have still to follow:
/// each one or not, in their order.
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

/// What [`walk_local`] found.
#[derive(Default)]
struct Listing {
    entries: Vec<LocalEntry>,
    /// The folders, among the entries, that were gone before their content was read.
    unlisted: Vec<String>,
    /// The folders, among the entries, that could not be read, with why.
    unreadable: Vec<(String, std::io::Error)>,
}

impl Listing {
    fn sorted(mut self) -> Self {
        self.entries
            .sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
        self
    }

    /// An error when a folder could not be read: what it holds would be taken for deleted.
    fn readable(self) -> Result<Self> {
        match self.unreadable.into_iter().next() {
            None => Ok(Self {
                unreadable: Vec::new(),
                ..self
            }),
            Some((_, e)) => Err(e.into()),
        }
    }

    /// The entries, or an error when a folder could not be listed.
    fn into_complete(self) -> Result<Vec<LocalEntry>> {
        match self.unlisted.first() {
            None => Ok(self.entries),
            Some(dir) => Err(Error::Mapping(format!(
                "`{dir}` disappeared while the synced folder was listed"
            ))),
        }
    }
}

/// Walk the local tree, returning every file and directory beneath `root` (excluding
/// the root itself, any `.air-drive-partial/` staging artefacts and a desktop trash). `policy`
/// decides how symlinks are treated ([`classify_local`]).
fn walk_local(root: &Path, policy: SymlinkPolicy) -> Result<Listing> {
    walk_what_is_readable(root, policy)?.readable()
}

/// [`walk_local`], for the caller to do without the folders that cannot be read.
fn walk_what_is_readable(root: &Path, policy: SymlinkPolicy) -> Result<Listing> {
    let mut found = Listing::default();
    let mut visited = HashSet::new();
    for child in std::fs::read_dir(root)? {
        collect_entry(root, &child?.path(), policy, &mut visited, &mut found)?;
    }
    Ok(found.sorted())
}

/// List what is at `path`, and below.
fn collect_entry(
    root: &Path,
    path: &Path,
    policy: SymlinkPolicy,
    visited: &mut HashSet<PathBuf>,
    found: &mut Listing,
) -> Result<()> {
    let is_staging = path.file_name() == Some(crate::engine::staging::PARTIAL_DIR.as_ref());
    if is_staging || crate::trash::is_in_trash(path, root) {
        return Ok(());
    }
    let relative_path = relative_path(root, path)?;
    match classify_local(path, root, policy) {
        Some(LocalKind::Dir) => {
            found.entries.push(LocalEntry {
                relative_path: relative_path.clone(),
                is_dir: true,
            });
            // Loop guard: when following symlinks, a directory link can point
            // back into the tree and cycle. Descend into each canonical dir
            // at most once. In `Skip` mode no link is followed, so there is
            // no cycle and we descend unconditionally (no canonicalize cost).
            let descend = match policy {
                SymlinkPolicy::Follow => match std::fs::canonicalize(path) {
                    Ok(canon) => visited.insert(canon),
                    Err(_) => false,
                },
                SymlinkPolicy::Skip => true,
            };
            if descend {
                collect_folder(root, relative_path, policy, visited, found)?;
            }
        }
        Some(LocalKind::File) => found.entries.push(LocalEntry {
            relative_path,
            is_dir: false,
        }),
        // Symlink under Skip, escaping/broken link under Follow, or a special
        // file — skipped.
        None => {}
    }
    Ok(())
}

fn collect_folder(
    root: &Path,
    relative_path: String,
    policy: SymlinkPolicy,
    visited: &mut HashSet<PathBuf>,
    found: &mut Listing,
) -> Result<()> {
    match std::fs::read_dir(root.join(&relative_path)) {
        Ok(children) => {
            for child in children {
                match child {
                    Ok(child) => collect_entry(root, &child.path(), policy, visited, found)?,
                    Err(e) => found.unreadable.push((relative_path.clone(), e)),
                }
            }
        }
        Err(e) if is_gone(e.kind()) => found.unlisted.push(relative_path),
        Err(e) => found.unreadable.push((relative_path, e)),
    }
    Ok(())
}

fn relative_path(root: &Path, path: &Path) -> Result<String> {
    let relative = path.strip_prefix(root);
    let relative = relative.map_err(|e| Error::Mapping(format!("strip_prefix: {e}")))?;
    Ok(relative
        .to_string_lossy()
        .replace(std::path::MAIN_SEPARATOR, "/"))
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

/// Set aside the local file that has the path of `folder`, a Drive folder, and give its new path
/// to its entry.
///
/// When an interrupted pass had synced it, its Drive file is renamed with it, which is queued:
/// the entry of that file gets the new path too. Otherwise it is a new file, whatever row is at
/// its former path.
async fn give_name_to_folder(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    folder: &RemoteEntry,
    (local_entries, remote_entries): (&mut Vec<LocalEntry>, &mut [RemoteEntry]),
) -> Result<()> {
    let conn = db.connection();
    let path = &folder.relative_path;
    let row = items::get_by_relative_path(conn, mapping_id, path).await?;
    let synced = row.as_ref().filter(|row| is_synced_file(row));
    let keeper = match (&row, synced) {
        (_, Some(_)) => None,
        (row, None) => {
            if let Some(row) = row
                && row.kind != ItemKind::Dir
            {
                items::delete(conn, row.id).await?;
            }
            record_synced_dir(db, mapping_id, path, &folder.id).await?;
            let row = items::get_by_relative_path(conn, mapping_id, path).await?;
            row.map(|row| row.id)
        }
    };
    let local = local_root.join(path);
    let aside = conflict::move_aside(db, mapping_id, local_root, &local, keeper).await?;
    if let Some(id) = synced.and_then(|row| row.remote_id.as_ref()) {
        for entry in remote_entries.iter_mut().filter(|e| e.id == *id) {
            entry.relative_path.clone_from(&aside);
        }
    }
    local_entries.retain(|e| e.relative_path != *path);
    local_entries.push(LocalEntry {
        relative_path: aside,
        is_dir: false,
    });
    Ok(())
}

fn is_synced_file(row: &SyncItem) -> bool {
    row.kind == ItemKind::File
        && row.state != ItemState::Skipped
        && row.remote_id.is_some()
        && row.trashed_at.is_none()
        && !row.is_import_pending()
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
    // An interrupted initial pass may have recorded the row with a former version.
    let conn = db.connection();
    if let Some(row) = items::get_by_relative_path(conn, mapping_id, relative_path).await? {
        if row.remote_id == remote_id {
            let (size, md5) = (Some(size), Some(md5.as_str()));
            items::update_fingerprint(conn, row.id, size, md5, unix_now()).await?;
            items::mark_synced_if_pending(conn, row.id).await?;
        }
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
/// A file that the pass set aside, and that Drive still has at its former path as its rename is
/// queued, is taken there to be at the new one, as long as it is among `local_entries`: once it
/// is deleted here, nothing has to be renamed on Drive.
///
/// A file that the pass uploaded is linked to its row, if it is not yet. `remote_entries` can be
/// late to tell of it: it is then asked for by its id, and added to them.
async fn forget_what_moved(
    http: &DriveHttp,
    db: &Db,
    mapping_id: MappingId,
    remote_root_id: &str,
    local_entries: &[LocalEntry],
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
    let local_paths: HashSet<_> = local_entries.iter().map(|e| &e.relative_path).collect();
    let set_aside: HashSet<(String, String)> = conflicts::list_unresolved(conn)
        .await?
        .into_iter()
        .filter(|c| local_paths.contains(&c.conflict_relative_path))
        .map(|c| (c.original_relative_path, c.conflict_relative_path))
        .collect();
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
                    let there = listed.iter().find(|(path, _)| {
                        let paths = (path.clone(), row.relative_path.clone());
                        paths.0 == paths.1 || is_synced_file(&row) && set_aside.contains(&paths)
                    });
                    for entry in remote_entries.iter_mut().filter(|e| e.id == *id) {
                        if there.is_some_and(|(path, _)| *path != row.relative_path) {
                            entry.relative_path.clone_from(&row.relative_path);
                        }
                    }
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
        let drive = wiremock::MockServer::builder().start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .respond_with(is_file)
            .mount(&drive)
            .await;
        let token = Arc::new(crate::drive::auth::StaticToken::new("t"));
        let http = DriveHttp::with_bases(token, drive.uri(), drive.uri()).unwrap();
        let mut entries = on_drive.to_vec();
        forget_what_moved(&http, &db, mapping_id, "rid", &[], &mut entries)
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

    #[tokio::test]
    async fn a_file_that_both_sides_have_is_on_the_disk_before_it_is_recorded() {
        let tmp = tempfile::tempdir().unwrap();
        let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
        let conn = db.connection();
        let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
        let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1)
            .await
            .unwrap();
        let root = tmp.path().join("root");
        std::fs::create_dir_all(root.join("d")).unwrap();
        let names: Vec<_> = (0..40).map(|i| format!("{i:02}.txt")).collect();
        for name in &names {
            std::fs::write(root.join("d").join(name), "same").unwrap();
        }
        let (size, md5) = fingerprint::compute_local(&root.join("d/00.txt"))
            .await
            .unwrap();
        let drive = wiremock::MockServer::builder().start().await;
        let answer = move |request: &wiremock::Request| {
            let query = request.url.query_pairs().find(|(k, _)| k == "q");
            let query = query.map(|(_, q)| q.into_owned()).unwrap_or_default();
            let files = if query.contains("'rid'") {
                serde_json::json!([{ "id": "d", "name": "d",
                    "mimeType": "application/vnd.google-apps.folder" }])
            } else {
                let file = |name| {
                    serde_json::json!({ "id": name, "name": name, "mimeType": "text/plain",
                        "size": size.to_string(), "md5Checksum": md5 })
                };
                names.iter().map(file).collect()
            };
            wiremock::ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "startPageToken": "1", "files": files }))
        };
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .respond_with(answer)
            .mount(&drive)
            .await;
        let token = Arc::new(crate::drive::auth::StaticToken::new("t"));
        let http = DriveHttp::with_bases(token, drive.uri(), drive.uri()).unwrap();
        let delete_mode = crate::config::RemoteDeleteMode::Trash;
        let engine = Arc::new(crate::engine::http::HttpEngine::new(
            http.clone(),
            delete_mode,
        ));
        let stop = "CREATE TRIGGER stop BEFORE INSERT ON sync_item WHEN NEW.kind = 'file'
                    BEGIN SELECT RAISE(ABORT, 'stopped'); END";
        conn.call(move |c| Ok(c.execute_batch(stop)?))
            .await
            .unwrap();
        let skip = SymlinkPolicy::Skip;
        let error = initial(&http, engine, &db, mapping_id, &root, "rid", &[], skip)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("stopped"), "{error}");
        let mut synced = staging::tests::synced_in(&root);
        let folders = synced.split_off(40);
        synced.sort();
        let expected: Vec<_> = (0..40).map(|i| format!("d/{i:02}.txt")).collect();
        assert_eq!(synced, expected);
        assert_eq!(folders, ["", "d"]);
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

    #[test]
    fn a_folder_gone_before_it_is_listed_does_not_stop_the_listing() {
        let tmp = tempfile::tempdir().unwrap();
        let mut listing = Listing::default();
        let (mut visited, skip) = (HashSet::new(), SymlinkPolicy::Skip);
        collect_folder(tmp.path(), "d".into(), skip, &mut visited, &mut listing).unwrap();
        assert_eq!(listing.unlisted, ["d"]);
        assert!(listing.into_complete().is_err());
    }

    #[tokio::test]
    async fn only_what_was_renamed_is_compared() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        std::fs::create_dir_all(root.join("d/sub")).unwrap();
        let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
        let conn = db.connection();
        let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
        let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1)
            .await
            .unwrap();
        let synced = [
            "d/same",
            "d/edited",
            "d/gone",
            "d/sub/gone",
            "d.gone",
            "gone/a",
            "file",
            "other",
        ];
        for path in ["d", "d/sub"] {
            record_synced_dir(&db, mapping_id, path, path)
                .await
                .unwrap();
        }
        std::fs::write(tmp.path().join("v0"), "v0").unwrap();
        let md5 = fingerprint_if_there(&tmp.path().join("v0"))
            .await
            .unwrap()
            .unwrap()
            .1;
        for path in synced {
            record_synced_item(&db, mapping_id, path, Some(path.to_owned()), 2, md5.clone())
                .await
                .unwrap();
        }
        for (path, content) in [
            ("d/same", "v0"),
            ("d/edited", "v1"),
            ("d/sub/new", "v0"),
            ("d/.x.swp", "v0"),
            ("file", "v1"),
            ("other", "v1"),
        ] {
            std::fs::write(root.join(path), content).unwrap();
        }
        let renamed = ["d", "d/sub", "gone", "file"]
            .map(|path| root.join(path))
            .into();
        let ignored = ["*.swp".to_owned()];
        let skip = SymlinkPolicy::Skip;
        compare_renamed(&renamed, &db, mapping_id, &root, &ignored, skip)
            .await
            .unwrap();
        let mut queued = Vec::new();
        for op in ops::all(conn).await.unwrap() {
            let item = items::get_by_id(conn, op.sync_item_id).await.unwrap();
            queued.push((item.unwrap().relative_path, op.op));
        }
        queued.sort_by(|a, b| a.0.cmp(&b.0));
        let expected = [
            ("d/edited", Operation::Upload),
            ("d/gone", Operation::DeleteRemote),
            ("d/sub/gone", Operation::DeleteRemote),
            ("d/sub/new", Operation::Upload),
            ("file", Operation::Upload),
        ];
        assert_eq!(queued, expected.map(|(path, op)| (path.to_owned(), op)));
    }

    #[test]
    fn a_synced_folder_that_is_gone_is_not_an_empty_one() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(walk_local(&tmp.path().join("root"), SymlinkPolicy::Skip).is_err());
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
                let missing =
                    missing_files(&db, mapping_id, tmp.path(), &ignored, SymlinkPolicy::Skip).await;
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
                let missing =
                    missing_files(&db, mapping_id, tmp.path(), &[], SymlinkPolicy::Skip).await;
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
        let missing = async || {
            missing_files(&db, mapping_id, &root, &[], SymlinkPolicy::Skip)
                .await
                .unwrap()
        };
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
            missing_files(&db, mapping_id, tmp.path(), &[], SymlinkPolicy::Skip)
                .await
                .unwrap()
        };
        assert!(missing().await.is_empty(), "never sent");

        let creation = ops::Creation {
            id: "new".to_owned(),
            path: "a.txt".to_owned(),
        };
        ops::record_creation(conn, op, &creation, "md5")
            .await
            .unwrap();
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
            let missing = missing_files(&db, mapping_id, &root, &[], SymlinkPolicy::Skip)
                .await
                .unwrap();
            assert_eq!(missing.is_empty(), found, "{}", on_disk.display());
        }
    }

    #[tokio::test]
    async fn the_files_of_a_folder_whose_rename_was_interrupted_are_not_missing() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        std::fs::create_dir_all(root.join("e")).unwrap();
        std::fs::write(root.join("e/a.txt"), "v").unwrap();
        let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
        let conn = db.connection();
        let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
        let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1)
            .await
            .unwrap();
        record_synced_dir(&db, mapping_id, "d", "d").await.unwrap();
        record_synced_item(&db, mapping_id, "d/a.txt", Some("a".into()), 1, "m".into())
            .await
            .unwrap();
        let folder = items::get_by_relative_path(conn, mapping_id, "d").await;
        let payload = ops::encode_payload(&ops::RenamePayload {
            new_relative_path: "e".to_owned(),
            folder_id: None,
            begun: false,
        });
        let (id, op) = (folder.unwrap().unwrap().id, Operation::RenameLocal);
        let op = ops::enqueue(conn, id, op, Some(&payload), 1).await.unwrap();
        let missing = async || {
            missing_files(&db, mapping_id, &root, &[], SymlinkPolicy::Skip)
                .await
                .unwrap()
        };
        assert_eq!(missing().await, ["d/a.txt"]);
        ops::record_begun(conn, op).await.unwrap();
        assert!(missing().await.is_empty());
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
        let entries = walk_local(tmp.path(), SymlinkPolicy::Skip).unwrap().entries;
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
        let entries = walk_local(tmp.path(), SymlinkPolicy::Skip).unwrap().entries;
        let names: Vec<&str> = entries.iter().map(|e| e.relative_path.as_str()).collect();
        assert_eq!(names, ["real.txt"]);
    }

    #[test]
    fn walk_local_lists_nested_paths_with_forward_slashes() {
        let tmp = tempfile::tempdir().unwrap();
        let nested = tmp.path().join("a/b/c");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(nested.join("leaf.txt"), b"L").unwrap();
        let entries = walk_local(tmp.path(), SymlinkPolicy::Skip).unwrap().entries;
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
