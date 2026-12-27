//! Pending-operation dispatcher.
//!
//! Pulls due operations from `pending_operation` and executes them via the
//! configured [`SyncEngine`]. On success the row is removed; on failure the
//! dispatcher applies exponential back-off with ±20 % jitter (1 s → 60 s, max
//! [`MAX_ATTEMPTS`] tries) and reschedules. After [`MAX_ATTEMPTS`] failures the
//! op is given up: parked far in the future ([`PARKED_FOREVER`]) with its `last_error`,
//! which `air-drive status` shows, until the next start tries it again.
//!
//! A failure to reach Drive is not the operation's own and is not counted. While Drive is
//! unreachable (the `transient` block), a single operation a minute tries it, the others
//! that need it wait; they are all due as soon as it answers.
//!
//! The dispatcher loop wakes every [`POLL_INTERVAL`] or whenever a new op is
//! enqueued via the wake channel (the reconciler signals on enqueue to skip
//! the polling delay for the common no-op-in-flight case).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use globset::GlobSet;
use rand::Rng;
use tokio::sync::{Mutex, Notify, broadcast};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::config::{LocalDeleteMode, SymlinkPolicy};
use crate::daemon::in_flight::InFlightOps;
use crate::daemon::moves;
use crate::daemon::pause::PauseState;
use crate::drive::changes::RemoteChange;
use crate::drive::http::DriveHttp;
use crate::drive::metadata::{self, DriveFileMeta};
use crate::drive::root::RemoteRoot;
use crate::engine::staging::{self, FileState, InPlace, Staged, is_there};
use crate::engine::{Deleted, RemoteFile, SyncEngine, Updated};
use crate::error::{Error, Result};
use crate::reconcile::{conflict, continuous, fingerprint, links};
use crate::state::Db;
use crate::state::clashes::{self, Settled};
use crate::state::items;
use crate::state::mapping::MappingId;
use crate::state::meta::{self, BlockedKind};
use crate::state::ops::{
    self, Creation, MAX_ATTEMPTS, OpId, Operation, PARKED_FOREVER, PendingOperation,
};
use crate::state::renames;
use crate::state::unix_now;
use crate::watch::{RENAME_CORRELATION_TTL, WatchEvent, debounce};

/// How often the dispatcher checks for due ops when idle.
pub const POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Initial backoff (after attempt 1).
const INITIAL_BACKOFF_SECS: i64 = 1;

/// How many attempts a `RenameLocal` waits for what is missing on disk to be explained by
/// a local event: about fifteen seconds.
const SETTLING_ATTEMPTS: i64 = 4;

/// Hard cap on a single backoff delay before jitter.
const MAX_BACKOFF_SECS: i64 = 60;

/// How long a local rename may take to reach the rows, with a wide margin.
const RENAME_SEEN_WITHIN: Duration = debounce::DEFAULT_WINDOW.saturating_mul(5);

/// How long a move out of the synced folder may take to be queued as a deletion.
const MOVE_OUT_SEEN_WITHIN: Duration = RENAME_CORRELATION_TTL.saturating_add(RENAME_SEEN_WITHIN);

/// How many times a file that changes while it is compared is looked at again at once.
const PLACING_TRIES: usize = 5;

/// Daemon dispatcher loop.
///
/// `wake` is signalled by the reconciler whenever it enqueues a new op so the
/// dispatcher doesn't wait the full `POLL_INTERVAL` to react.
#[allow(clippy::too_many_arguments)] // wiring collaborators by name is clearer than a struct
pub async fn run(
    db: Db,
    engine: Arc<dyn SyncEngine>,
    http: DriveHttp,
    local_root: PathBuf,
    remote_root: Arc<RemoteRoot>,
    wake: Arc<Notify>,
    cancel: CancellationToken,
    in_flight: InFlightOps,
    pause: PauseState,
    // Pulsed after a drain cycle that completed at least one op, so the shell
    // overlay can refresh emblems live (see `daemon::file_status`). Best-effort:
    // `send` errors (no subscribers) are ignored.
    activity: broadcast::Sender<()>,
    local_deletes: LocalDeleteMode,
    ignore: Arc<GlobSet>,
    symlinks: SymlinkPolicy,
    // Held by the reconciler while it applies a local event or a batch of remote
    // changes: the changes of a folder and of its children must all be queued before any
    // runs.
    batch_gate: Arc<Mutex<()>>,
) -> Result<()> {
    // Until then no operation tries Drive, unless it answers in the meantime.
    let mut drive_retry_at = 0;
    // How many times Drive was unavailable for an operation and yet answered.
    let mut refused: HashMap<OpId, i64> = HashMap::new();
    loop {
        // Block cooperatively while paused. `wait_for_resume` returns instantly
        // when running, so the running-path overhead is one atomic read.
        if pause.is_paused() {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                _ = pause.wait_for_resume() => {}
            }
        }
        // Pause only on a TERMINAL block (`auth` → re-link, `remote` → folder
        // gone, `mapping` → synced files missing, lifted by `start` before
        // the dispatcher runs): it can't make progress past them. A recoverable `transient`
        // block (Drive couldn't be reached) must NOT pause the dispatcher:
        // some ops don't need Drive, and one of the others finds out whether it
        // is back. Sleeping with a timeout keeps the cancel token responsive.
        if matches!(
            meta::get_blocked(db.connection()).await?,
            Some(b) if b.kind != BlockedKind::Transient
        ) {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                _ = tokio::time::sleep(Duration::from_secs(30)) => continue,
            }
        }
        // Drain everything that's due before sleeping.
        let mut did_work = false;
        loop {
            let no_batch = batch_gate.lock().await;
            let now = unix_now();
            let stalled: Vec<OpId> = refused
                .iter()
                .filter(|(_, times)| **times >= MAX_ATTEMPTS)
                .map(|(op, _)| *op)
                .collect();
            let Some(op) = next_op(&db, now, &stalled).await? else {
                break;
            };
            if op.op.needs_drive()
                && now < drive_retry_at
                && ops::hold_until(db.connection(), drive_retry_at).await? > 0
            {
                continue;
            }
            // Kept while a local copy is removed or renamed: a restore reported meanwhile
            // has to find either a deletion it can cancel or a tombstone, and a local
            // rename rows that match the disk.
            let _changing_the_disk =
                matches!(op.op, Operation::DeleteLocal | Operation::RenameLocal)
                    .then_some(no_batch);
            match execute(
                &db,
                &engine,
                &http,
                &local_root,
                &remote_root,
                &in_flight,
                local_deletes,
                &ignore,
                symlinks,
                &batch_gate,
                &op,
            )
            .await
            {
                Ok(()) => {
                    // A completed op changed a file's state (synced / gone /
                    // renamed) — flag the cycle so the overlay refreshes.
                    did_work = true;
                    refused.remove(&op.id);
                    // Bump the last_sync_at + items_uploaded / items_downloaded
                    // counters that `air-drive status` surfaces.
                    // Upload/RenameRemote count as uploaded; Download as
                    // downloaded; deletes don't increment anything (the
                    // conflict + status schema doesn't track them separately).
                    let (delta_up, delta_down) = match op.op {
                        Operation::Upload | Operation::RenameRemote => (1, 0),
                        Operation::Download => (0, 1),
                        _ => (0, 0),
                    };
                    if delta_up != 0 || delta_down != 0 {
                        if let Err(e) = meta::record_sync_cycle(
                            db.connection(),
                            unix_now(),
                            delta_up,
                            delta_down,
                        )
                        .await
                        {
                            tracing::warn!(op_id = op.id.0, error = %e, "failed to record sync cycle");
                        }
                    }
                    // If the delete fails the op stays `pending` and would
                    // re-execute (a duplicate upload/download/rename) — surface it.
                    if let Err(e) = ops::finish(db.connection(), &op).await {
                        tracing::warn!(op_id = op.id.0, error = %e, "failed to delete completed op — it may re-run");
                    }
                    // Not in itself a proof that Drive is back: the op may have had
                    // nothing to send.
                    if op.op.needs_drive()
                        && is_drive_unreachable(&db).await
                        && !drive_answers(&db, &http).await
                    {
                        drive_retry_at = unix_now() + drive_retry_delay();
                    }
                }
                Err(Error::Oauth(msg)) => {
                    // OAuth failure: refreshing the access token failed or
                    // the server responded 401. Persist the blocked state so
                    // `air-drive status` surfaces it, then put the op back
                    // without counting an attempt. The outer loop sees the blocked flag
                    // and sleeps — no point burning retries on auth.
                    tracing::error!(
                        op_id = op.id.0,
                        error = %msg,
                        "auth failure — daemon is now blocked"
                    );
                    if let Err(e) =
                        meta::set_blocked(db.connection(), BlockedKind::Auth, &msg, unix_now())
                            .await
                    {
                        tracing::warn!(op_id = op.id.0, error = %e, "failed to persist auth block");
                    }
                    let next = unix_now() + drive_retry_delay();
                    if let Err(e) = ops::put_back(db.connection(), op.id, &msg, next).await {
                        tracing::warn!(op_id = op.id.0, error = %e, "failed to reschedule blocked op");
                    }
                    break; // exit the drain loop; the outer loop catches blocked
                }
                Err(e) if e.is_transient() => {
                    let next = unix_now() + drive_retry_delay();
                    tracing::warn!(op_id = op.id.0, error = %e, "Drive unavailable; will retry");
                    if let Err(e) =
                        ops::put_back(db.connection(), op.id, &e.to_string(), next).await
                    {
                        tracing::warn!(op_id = op.id.0, error = %e, "failed to reschedule op");
                    }
                    // Drive can keep failing on a single item: only that one waits then.
                    if drive_answers(&db, &http).await {
                        *refused.entry(op.id).or_default() += 1;
                    } else {
                        drive_retry_at = next;
                    }
                }
                Err(e) => {
                    if let Err(e) = count_attempt(&db, &op, &e).await {
                        tracing::warn!(op_id = op.id.0, error = %e, "failed to reschedule failed op");
                    }
                }
            }
        }

        // Tell subscribers (the shell overlay) a file's state changed.
        if did_work {
            let _ = activity.send(());
        }

        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(()),
            _ = wake.notified() => {}
            _ = tokio::time::sleep(POLL_INTERVAL) => {}
        }
    }
}

/// Record a failure of the operation's own: it is tried again later, or given up.
async fn count_attempt(db: &Db, op: &PendingOperation, error: &Error) -> Result<()> {
    let attempts = op.attempts + 1;
    let next = if attempts >= MAX_ATTEMPTS {
        tracing::error!(op_id = op.id.0, attempts, error = %error, "op given up until the next start");
        PARKED_FOREVER
    } else {
        let delay = backoff_seconds(attempts);
        tracing::warn!(op_id = op.id.0, attempts, retry_in_s = delay, error = %error, "op failed; will retry");
        unix_now() + delay
    };
    ops::mark_attempt(db.connection(), op.id, Some(&error.to_string()), next).await
}

async fn is_drive_unreachable(db: &Db) -> bool {
    matches!(
        meta::get_blocked(db.connection()).await,
        Ok(Some(b)) if b.kind == BlockedKind::Transient
    )
}

/// Ask Drive whether it is reachable, and set or clear the `transient` block accordingly.
async fn drive_answers(db: &Db, http: &DriveHttp) -> bool {
    let conn = db.connection();
    match http.probe().await {
        Err(e) if e.is_transient() => {
            if let Err(e) = meta::set_transient(conn, &e.to_string(), unix_now()).await {
                tracing::warn!(error = %e, "failed to persist transient block");
            }
            false
        }
        // Any other error is an answer too.
        _ => {
            match meta::clear_if_transient(conn, unix_now()).await {
                Ok(true) => tracing::info!("Drive answers again — cleared transient block"),
                Ok(false) => {}
                Err(e) => tracing::warn!(error = %e, "failed to clear transient block"),
            }
            true
        }
    }
}

/// Fingerprint to record after an upload: what Drive reports it stored, since the
/// local file may have changed after it was hashed. Falls back to the local hash
/// when the engine reports no md5.
fn uploaded_fingerprint(remote: RemoteFile, (size, md5): (i64, &str)) -> (i64, String) {
    match remote.md5 {
        Some(remote_md5) => (remote.size, remote_md5),
        None => (size, md5.to_owned()),
    }
}

/// Record what Drive stored for `item`, sent from `local`. What was `hashed` is on the disk
/// already, but not an edit sent in its place.
async fn record_uploaded(
    db: &Db,
    local: &InPlace,
    item: items::ItemId,
    stored: RemoteFile,
    hashed: (i64, &str),
) -> Result<()> {
    let conn = db.connection();
    let (size, md5) = uploaded_fingerprint(stored, hashed);
    if md5 != hashed.1 {
        local.sync_edits().await;
    }
    items::update_fingerprint(conn, item, Some(size), Some(&md5), unix_now()).await?;
    items::mark_synced_if_pending(conn, item).await
}

/// The next operation to run. A folder deleted on either side leaves the other one in
/// one move, with everything in it. What was moved out of it is moved first, or it would
/// leave with the folder.
///
/// - Deleted on Drive: its deletion takes the place of the deletion of anything below
///   it, and waits for the moves of what is below, whatever the order of the changes.
/// - Deleted locally: its deletion waits for the renames queued before it, and for what was
///   moved into it on Drive to be moved there on disk, which cancels it.
///
/// An upload waits for the download of the same file: Drive has a version not seen here yet,
/// which the download compares with the local one (see [`place`]).
///
/// An item renamed on Drive waits for its new name to be free (see
/// [`clashes::to_run_before`]), without counting an attempt.
///
/// What was given up is not waited for, nor what is in `stalled`.
async fn next_op(db: &Db, now: i64, stalled: &[OpId]) -> Result<Option<PendingOperation>> {
    let conn = db.connection();
    while let Some(op) = next_candidate(db, now, stalled).await? {
        if op.op != Operation::RenameLocal {
            return Ok(Some(op));
        }
        let Some(other) = clashes::to_run_before(conn, &op, MAX_ATTEMPTS, stalled).await? else {
            return Ok(Some(op));
        };
        // The local event of what frees the name is looked up by that name: it has to be
        // handled before another item takes it.
        let seen_within = 1 + RENAME_SEEN_WITHIN.as_secs() as i64;
        let later = wait_for(&other, now).max(now) + seen_within;
        ops::postpone(conn, op.id, later).await?;
    }
    Ok(None)
}

/// When to look again at what waits for `other`. The cap lets it go soon after `other` is
/// cancelled.
fn wait_for(other: &PendingOperation, now: i64) -> i64 {
    other.next_attempt_at.min(now + MAX_BACKOFF_SECS)
}

/// [`next_op`], a rename made on Drive not having been checked for its new name.
async fn next_candidate(db: &Db, now: i64, stalled: &[OpId]) -> Result<Option<PendingOperation>> {
    let conn = db.connection();
    while let Some(op) = ops::next_due(conn, now).await? {
        let rename = match ops::remote_rename_before(conn, op.id, MAX_ATTEMPTS, stalled).await? {
            None => ops::local_rename_into(conn, op.id, MAX_ATTEMPTS).await?,
            some => some,
        };
        match rename {
            None => {}
            Some(rename) if rename.next_attempt_at <= now => return Ok(Some(rename)),
            Some(rename) => {
                ops::postpone(conn, op.id, wait_for(&rename, now)).await?;
                continue;
            }
        }
        if op.op == Operation::Upload
            && let Some(download) =
                ops::download_of(conn, op.sync_item_id, MAX_ATTEMPTS, stalled).await?
        {
            if download.next_attempt_at <= now {
                return Ok(Some(download));
            }
            ops::postpone(conn, op.id, wait_for(&download, now)).await?;
            continue;
        }
        if op.op != Operation::DeleteLocal {
            return Ok(Some(op));
        }
        let Some(item) = items::get_by_id(conn, op.sync_item_id).await? else {
            return Ok(Some(op));
        };
        let above =
            ops::local_delete_above(conn, item.mapping_id, &item.relative_path, MAX_ATTEMPTS)
                .await?;
        let (op, path) = match above {
            None => (op, item.relative_path),
            Some((folder, path)) if folder.next_attempt_at <= now => (folder, path),
            Some((folder, _)) => {
                ops::postpone(conn, op.id, wait_for(&folder, now)).await?;
                continue;
            }
        };
        match ops::local_rename_below(conn, item.mapping_id, &path, MAX_ATTEMPTS).await? {
            None => return Ok(Some(op)),
            Some(rename) if rename.next_attempt_at <= now => return Ok(Some(rename)),
            Some(rename) => ops::postpone(conn, op.id, wait_for(&rename, now)).await?,
        }
    }
    Ok(None)
}

/// Remove the local copy of an item deleted on Drive. One that is already gone is
/// a success.
async fn remove_local(path: PathBuf, kind: items::ItemKind, mode: LocalDeleteMode) -> Result<()> {
    let removed = match (mode, kind) {
        (LocalDeleteMode::Trash, _) => {
            let target = path.clone();
            tokio::task::spawn_blocking(move || crate::trash::move_to_trash(&target))
                .await
                .map_err(|e| Error::Mapping(format!("move_to_trash join: {e}")))?
        }
        (LocalDeleteMode::Permanent, items::ItemKind::Dir) => {
            tokio::fs::remove_dir_all(&path).await
        }
        (LocalDeleteMode::Permanent, items::ItemKind::File) => tokio::fs::remove_file(&path).await,
    };
    match removed {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) if mode == LocalDeleteMode::Trash => Err(Error::Trash { path, source }),
        Err(e) => Err(Error::Io(e)),
    }
}

/// Settle the rows of the files already erased from a folder whose removal failed
/// half way, so that they come back if the folder is restored before the next attempt.
async fn settle_erased_below(
    db: &Db,
    local_root: &Path,
    folder: &items::SyncItem,
    tombstone: bool,
) -> Result<()> {
    let below = format!("{}/", folder.relative_path);
    for item in items::list_for_mapping(db.connection(), folder.mapping_id).await? {
        let erased = item.kind == items::ItemKind::File
            && item.trashed_at.is_none()
            && item.relative_path.starts_with(&below)
            && std::fs::symlink_metadata(local_root.join(&item.relative_path)).is_err();
        if !erased {
            continue;
        }
        staging::sync_folders_above(&local_root.join(&item.relative_path), local_root).await;
        if tombstone && item.remote_id.is_some() {
            items::mark_trashed(db.connection(), item.id, unix_now()).await?;
        } else {
            items::delete(db.connection(), item.id).await?;
        }
    }
    Ok(())
}

/// Forget an item that has just left Drive with what it contained there (`left`, see
/// [`renames::on_drive_in`]), and queue as new what is on disk: the item itself when it
/// came back too late to cancel its deletion, and what was renamed out of it since.
async fn settle_remote_deletion(
    db: &Db,
    local_root: &Path,
    ignore: &GlobSet,
    symlinks: SymlinkPolicy,
    item: &items::SyncItem,
    left: Vec<items::ItemId>,
) -> Result<()> {
    let conn = db.connection();
    // It would be uploaded as a new one if it came back after a power loss.
    staging::sync_folders_above(&local_root.join(&item.relative_path), local_root).await;
    for path in renames::forget(conn, left).await? {
        // Nothing happens for a path that holds nothing.
        let created = WatchEvent::Created(local_root.join(&path));
        if let Err(e) =
            continuous::apply_local(created, db, item.mapping_id, local_root, ignore, symlinks)
                .await
        {
            tracing::warn!(
                relative_path = %path,
                error = %e,
                "back on disk after its deletion on Drive, but could not be queued — it is \
                 uploaded at the next start or change"
            );
        }
    }
    let on_disk = |rel: &str| std::fs::symlink_metadata(local_root.join(rel)).is_ok();
    for row in renames::never_sent_in(conn, item.mapping_id, &item.relative_path).await? {
        if !on_disk(&row.relative_path) {
            renames::drop_left_behind(conn, row, unix_now()).await?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn execute(
    db: &Db,
    engine: &Arc<dyn SyncEngine>,
    http: &DriveHttp,
    local_root: &Path,
    remote_root: &RemoteRoot,
    in_flight: &InFlightOps,
    local_deletes: LocalDeleteMode,
    ignore: &GlobSet,
    symlinks: SymlinkPolicy,
    batch_gate: &Mutex<()>,
    op: &PendingOperation,
) -> Result<()> {
    let mut item = item_of(db, op).await?;

    tracing::debug!(
        op_id = op.id.0,
        op = ?op.op,
        relative_path = %item.relative_path,
        remote_id = item.remote_id.as_deref().unwrap_or("-"),
        "execute op"
    );

    match op.op {
        Operation::Upload => {
            let local = local_root.join(&item.relative_path);
            if links::find(local_root, &item.relative_path, symlinks).is_some() {
                return settle_replaced(db, batch_gate, local_root, symlinks, op).await;
            }
            if !local.is_file() {
                if item.trashed_at.is_some() {
                    return Ok(());
                }
                // Its deletion or its rename is about to be reported. The first drops
                // this op with the row, the second gives the row its new path.
                return Err(Error::Mapping(format!("{} is gone", local.display())));
            }
            let (size, md5) = match fingerprint::compute_local(&local).await {
                Ok(v) => v,
                Err(Error::Io(io)) if io.kind() == std::io::ErrorKind::PermissionDenied => {
                    return Err(Error::Mapping(format!(
                        "permission denied on {}",
                        local.display()
                    )));
                }
                Err(e) => return Err(e),
            };
            let in_place = staging::sync_in_place(&local, local_root).await;

            // A file at a tombstoned path is a new file: updating the old id would
            // write into Drive's trash.
            if item.trashed_at.is_some() {
                items::detach_remote(db.connection(), item.id).await?;
                item.remote_id = None;
                item.size = None;
                item.md5 = None;
                item.trashed_at = None;
            }

            // Echo suppression: the reconciler enqueues an Upload for every local
            // Modified/Created event without computing the fingerprint first
            // (cf. `reconcile::continuous::apply_local`). If the file's current
            // hash matches what `sync_item` already records, the event was either
            // a no-op `mv`/`touch` or the watcher-echo of a Download we just
            // performed — skip the engine call entirely. Unless Drive may have got
            // something else since, from an upload whose answer was lost.
            let conn = db.connection();
            let maybe_sent = ops::maybe_sent(conn, item.id).await?;
            if item.md5.as_deref() == Some(&md5) && item.size == Some(size) && maybe_sent.is_empty()
            {
                if item.remote_id.is_some() {
                    items::mark_synced_if_pending(db.connection(), item.id).await?;
                }
                return Ok(());
            }

            if item.remote_id.is_none() {
                let (parent_rel, _) = split_parent(&item.relative_path);
                let parent_id = ensure_remote_folder(
                    engine,
                    http,
                    db,
                    item.mapping_id,
                    local_root,
                    remote_root,
                    parent_rel,
                )
                .await?;
                let new = NewFile {
                    db,
                    engine,
                    http,
                    local_root,
                    in_flight,
                    batch_gate,
                    item: &item,
                    parent_id: &parent_id,
                    size,
                    md5: &md5,
                    sent: &maybe_sent,
                    in_place: &in_place,
                };
                match new.upload(op).await? {
                    FirstUpload::Settled => return ops::settle_uploads(conn, op).await,
                    FirstUpload::Linked => item = item_of(db, op).await?,
                }
            }
            let Some(rid) = item.remote_id.as_deref() else {
                return Err(Error::Mapping(format!(
                    "{} is not on Drive",
                    item.relative_path
                )));
            };

            ops::record_sending(conn, op.id, &md5).await?;
            // A retry sends nothing when Drive has the content already, so that is
            // not a version to replace.
            let mut replaces = maybe_sent;
            replaces.extend(item.synced_md5().map(str::to_owned));
            replaces.retain(|version| *version != md5);
            // Mark the existing remote ID as in-flight so the poller's
            // `apply_remote` skips the change event Drive will emit for
            // this update. Guard drops at function return → set cleared
            // automatically, even on the error path.
            let guard = in_flight.mark(rid);
            let updated = engine.update(rid, &local, &replaces).await;
            if !matches!(updated, Ok(Updated::Sent(_))) {
                let _applying = batch_gate.lock().await;
                if let Some(change) = guard.into_skipped() {
                    apply_skipped(db, &item, local_root, in_flight, change).await;
                }
            }
            let on_drive = match updated? {
                Updated::OtherVersion(version) if version.md5.as_ref() != Some(&md5) => {
                    fetch_version(db, item.id, version).await?;
                    return ops::settle_uploads(conn, op).await;
                }
                Updated::Sent(file) | Updated::OtherVersion(file) => file,
            };
            record_uploaded(db, &in_place, item.id, on_drive, (size, &md5)).await?;
            ops::settle_uploads(conn, op).await?;
        }

        // The item was trashed on Drive meanwhile and its local copy is already
        // gone. A restore clears the tombstone before it queues anything.
        Operation::Download | Operation::WriteShortcut | Operation::DeleteLocal
            if item.trashed_at.is_some() => {}

        Operation::Download => {
            let dl: ops::DownloadPayload = ops::decode_payload(&op.payload)?;
            let version = engine.download(&dl.remote_id, local_root).await?;
            place(
                db,
                batch_gate,
                local_root,
                symlinks,
                op,
                &dl.remote_id,
                &version,
            )
            .await?;
        }

        Operation::DeleteRemote => {
            if item.kind == items::ItemKind::Dir
                && keep_for_downloads(db, batch_gate, local_root, op).await?
            {
                return Ok(());
            }
            // An upload without an answer may have created it.
            if let Some(creation) = ops::creation_of(db.connection(), item.id).await?
                && link_creation(db, http, batch_gate, item.id, &creation).await?
            {
                item = item_of(db, op).await?;
            }
            if let Some(rid) = &item.remote_id {
                // Mark in-flight so the poller's `removed`/`trashed` echo doesn't
                // re-enqueue a `DeleteLocal` for the item we're already
                // deleting end-to-end.
                let guard = in_flight.mark(rid);
                let left = renames::on_drive_in(db.connection(), item.id).await?;
                let res = match item.kind {
                    items::ItemKind::Dir => {
                        engine.remove_dir_remote(rid).await.map(|()| Deleted::Done)
                    }
                    items::ItemKind::File => {
                        let versions = deleted_versions(db, &item).await?;
                        engine.delete_remote(rid, versions.as_deref()).await
                    }
                };
                if !matches!(res, Ok(Deleted::Done)) {
                    let _applying = batch_gate.lock().await;
                    if let Some(change) = guard.into_skipped() {
                        apply_skipped(db, &item, local_root, in_flight, change).await;
                    }
                }
                match res {
                    Ok(Deleted::OtherVersion(version)) => {
                        fetch_version(db, item.id, version).await?;
                    }
                    Ok(Deleted::Done) => {
                        let _settling = batch_gate.lock().await;
                        settle_remote_deletion(db, local_root, ignore, symlinks, &item, left)
                            .await?;
                    }
                    // The user deleted locally a file they don't own, so Drive
                    // refuses to trash it. Fall back to "Remove from My Drive":
                    // unlink it from the user's folders so it disappears from
                    // their Drive too (the owner keeps their copy). If even that
                    // is refused, stop fighting — mark the item `skipped` so
                    // neither side re-syncs it. Either branch finishes the op (no
                    // retry on a permanent permission error).
                    Err(e) if e.is_insufficient_permissions() => {
                        match metadata::remove_from_my_drive(http, rid).await {
                            Ok(()) => {
                                tracing::info!(
                                    relative_path = %item.relative_path,
                                    "not the owner — removed file from My Drive instead of trashing it"
                                );
                                let _settling = batch_gate.lock().await;
                                settle_remote_deletion(
                                    db, local_root, ignore, symlinks, &item, left,
                                )
                                .await?;
                            }
                            Err(e2) if e2.is_access_failure() => return Err(e2),
                            Err(e2) => {
                                tracing::warn!(
                                    relative_path = %item.relative_path,
                                    error = %e2,
                                    "not the owner and cannot remove the file from My Drive — leaving \
                                     it on Drive and no longer syncing it; remove it via \
                                     drive.google.com if you want it gone"
                                );
                                items::set_state(
                                    db.connection(),
                                    item.id,
                                    items::ItemState::Skipped,
                                )
                                .await?;
                            }
                        }
                    }
                    Err(e) => return Err(e),
                }
            } else {
                // Not on Drive.
                let _settling = batch_gate.lock().await;
                let left = vec![item.id];
                settle_remote_deletion(db, local_root, ignore, symlinks, &item, left).await?;
            }
        }

        Operation::DeleteLocal => {
            // `tombstone` is set by the reconciler: true for a trash (keep the
            // file rows + remote_id so a restore re-links and re-downloads to the
            // original path, avoiding a duplicate — #8), false for a permanent
            // delete / loss of access (drop the rows). A directory's own row is
            // never a tombstone.
            let tombstone = ops::decode_payload::<ops::DeleteLocalPayload>(&op.payload)?.tombstone;
            let local = local_root.join(&item.relative_path);
            let is_linked = links::find(local_root, &item.relative_path, symlinks).is_some();
            if !is_linked && let Err(e) = remove_local(local, item.kind, local_deletes).await {
                if item.kind == items::ItemKind::Dir && local_deletes == LocalDeleteMode::Permanent
                {
                    settle_erased_below(db, local_root, &item, tombstone).await?;
                }
                return Err(e);
            }
            // One that comes back after a power loss would be uploaded as a new one.
            staging::sync_folders_above(&local_root.join(&item.relative_path), local_root).await;
            conflict::cleanup_on_local_delete(db, &item.relative_path).await?;
            match item.kind {
                items::ItemKind::Dir => {
                    items::settle_deleted_subtree(
                        db.connection(),
                        item.mapping_id,
                        &item.relative_path,
                        tombstone.then(unix_now),
                    )
                    .await?;
                }
                items::ItemKind::File if tombstone => {
                    items::mark_trashed(db.connection(), item.id, unix_now()).await?;
                }
                items::ItemKind::File => items::delete(db.connection(), item.id).await?,
            }
        }

        Operation::CreateDirRemote => {
            // Idempotent: `ensure_remote_folder` walks the chain, creates only
            // missing segments via the engine, and persists each (including this
            // folder) as a kind='dir' sync_item with its remote_id. Passing the
            // item's full relative path makes the folder itself the leaf segment.
            ensure_remote_folder(
                engine,
                http,
                db,
                item.mapping_id,
                local_root,
                remote_root,
                &item.relative_path,
            )
            .await?;
        }

        Operation::CreateDirLocal => {
            create_dir_local(db, batch_gate, local_root, symlinks, op).await?;
        }

        Operation::WriteShortcut => {
            // Native Google Doc → local pointer file (issue #3). The reconciler put
            // the rendered JSON body in the payload; we just write it where the
            // shortcut lives. The item keeps `state = skipped` so the local watcher
            // never tries to upload the pointer, and `status` surfaces it.
            let body = ops::decode_payload::<ops::ShortcutPayload>(&op.payload)?.content;
            write_shortcut(db, batch_gate, local_root, symlinks, op, &body).await?;
        }

        Operation::RenameRemote => {
            // Detached from Drive or trashed there since: there is nothing to rename.
            let Some(rid) = item
                .remote_id
                .as_ref()
                .filter(|_| item.trashed_at.is_none())
            else {
                return Ok(());
            };
            let (parent_rel, new_name) = split_parent(&item.relative_path);
            let stays = op.payload.is_some()
                && ops::decode_payload::<ops::RenameRemotePayload>(&op.payload)?.in_place;
            let current = match stays {
                true => metadata::parents_of(http, rid).await?,
                false => Vec::new(),
            };
            let new_parent_id = match current.into_iter().next() {
                Some(folder) => folder,
                None => {
                    ensure_remote_folder(
                        engine,
                        http,
                        db,
                        item.mapping_id,
                        local_root,
                        remote_root,
                        parent_rel,
                    )
                    .await?
                }
            };
            // Mark in-flight: Drive emits a change event for the renamed file,
            // and even though our md5 echo check would handle it, suppressing
            // the round-trip saves the poller a redundant `apply_remote` walk.
            let _guard = in_flight.mark(rid);
            engine.move_remote(rid, &new_parent_id, new_name).await?;
        }

        Operation::RenameLocal => {
            let payload: ops::RenamePayload = ops::decode_payload(&op.payload)?;
            if ops::is_superseded(db.connection(), op).await? {
                return Ok(());
            }
            ops::drop_older(db.connection(), op).await?;
            let is_settling = op.attempts < SETTLING_ATTEMPTS;
            rename_local(db, local_root, symlinks, op.id, payload, item, is_settling).await?;
        }

        // The remaining variant (MarkConflict) is not produced by the current
        // reconciler. We log + drop the op so a stale row from an earlier version
        // doesn't wedge the queue.
        other => {
            tracing::warn!(?other, op_id = op.id.0, "no dispatcher path for op");
        }
    }
    Ok(())
}

/// A local file that is not linked to a Drive one yet, about to be uploaded.
struct NewFile<'a> {
    db: &'a Db,
    engine: &'a Arc<dyn SyncEngine>,
    http: &'a DriveHttp,
    local_root: &'a Path,
    in_flight: &'a InFlightOps,
    batch_gate: &'a Mutex<()>,
    item: &'a items::SyncItem,
    /// The Drive folder it goes to.
    parent_id: &'a str,
    size: i64,
    md5: &'a str,
    /// The md5 of what earlier attempts tried to send.
    sent: &'a [String],
    in_place: &'a InPlace,
}

/// What the first upload of a file came to.
enum FirstUpload {
    /// It was created, set aside for another file to keep its name, or deleted before anything
    /// was sent.
    Settled,
    /// It is linked to a file that Drive had already, to be updated like any other.
    Linked,
}

impl NewFile<'_> {
    /// Create the file on Drive, unless an earlier attempt did, or its name was just taken
    /// there.
    ///
    /// What is created is recorded first, for it to be created once whatever happens to the
    /// answers.
    async fn upload(&self, op: &PendingOperation) -> Result<FirstUpload> {
        let conn = self.db.connection();
        let path = &self.item.relative_path;
        let earlier = ops::creation_of(conn, self.item.id).await?;
        if let Some(creation) = &earlier {
            let linking = self.link(creation);
            if self.while_marked(&creation.id, linking).await? {
                return Ok(FirstUpload::Linked);
            }
        }
        for file in self.namesakes().await? {
            let taking = self.take(&file.id);
            if let Some(taken) = self.while_marked(&file.id, taking).await? {
                return Ok(taken);
            }
        }

        let id = match earlier {
            Some(creation) => creation.id,
            None => metadata::generate_id(self.http).await?,
        };
        let path = path.clone();
        let creation = Creation { id, path };
        if !ops::record_creation(conn, op.id, &creation, self.md5).await? {
            return Ok(FirstUpload::Settled);
        }
        self.while_marked(&creation.id, self.create(&creation))
            .await
    }

    /// Run `work` about a Drive file, then apply the change of it that was read meanwhile.
    async fn while_marked<T>(
        &self,
        remote_id: &str,
        work: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let guard = self.in_flight.mark(remote_id);
        let done = work.await;
        let _applying = self.batch_gate.lock().await;
        if let Some(change) = guard.into_skipped() {
            apply_skipped(self.db, self.item, self.local_root, self.in_flight, change).await;
        }
        done
    }

    async fn link(&self, creation: &Creation) -> Result<bool> {
        link_creation(self.db, self.http, self.batch_gate, self.item.id, creation).await
    }

    async fn create(&self, creation: &Creation) -> Result<FirstUpload> {
        let (conn, item) = (self.db.connection(), self.item.id);
        let (_, name) = split_parent(&creation.path);
        let local = self.local_root.join(&creation.path);
        let uploading = self
            .engine
            .upload(&local, self.parent_id, name, &creation.id);
        let file = match uploading.await {
            Err(e) if e.is_id_taken() => {
                if self.link(creation).await? {
                    return Ok(FirstUpload::Linked);
                }
                ops::forget_creation(conn, item).await?;
                return Err(e);
            }
            uploaded => uploaded?,
        };
        // With its Drive id but not marked as sent yet, the row is that of a file to download.
        let _linking = self.batch_gate.lock().await;
        renames::link_remote(conn, item, &file.id, &creation.path, unix_now()).await?;
        let hashed = (self.size, self.md5);
        record_uploaded(self.db, self.in_place, item, file, hashed).await?;
        Ok(FirstUpload::Settled)
    }

    /// The Drive files of this name that no item is about, those with a content of ours first.
    /// The others are waiting to be renamed or deleted there.
    async fn namesakes(&self) -> Result<Vec<DriveFileMeta>> {
        let conn = self.db.connection();
        let (_, name) = split_parent(&self.item.relative_path);
        let mut found = Vec::new();
        for file in metadata::children_named(self.http, self.parent_id, name).await? {
            if file.md5.is_some()
                && items::get_by_remote_id(conn, &file.id).await?.is_none()
                && ops::created_by(conn, &file.id).await?.is_none()
            {
                found.push(file);
            }
        }
        found.sort_by_key(|file| !self.is_ours(file.md5.as_deref()));
        Ok(found)
    }

    /// Settle the item with a file that has its name on Drive: they are the same one when the
    /// content is ours, else that file keeps the name. `None` when it is not there any more,
    /// which a listing can be late to tell.
    async fn take(&self, remote_id: &str) -> Result<Option<FirstUpload>> {
        let path = &self.item.relative_path;
        let there = metadata::find_live(self.http, remote_id).await?;
        let Some(there) = there.filter(|f| f.is_at(self.parent_id, split_parent(path).1)) else {
            return Ok(None);
        };
        let (file, id) = (RemoteFile::from(there.meta), self.item.id);
        let _taking = self.batch_gate.lock().await;
        let Some(md5) = file.md5.as_deref().filter(|md5| self.is_ours(Some(md5))) else {
            conflict::give_name_to(self.db, self.local_root, self.item, &file).await?;
            return Ok(Some(FirstUpload::Settled));
        };
        if !renames::link_found(self.db.connection(), id, &file.id, path).await? {
            return Err(Error::Mapping(format!("{path} has just changed")));
        }
        self.record(file.size, md5).await?;
        Ok(Some(FirstUpload::Linked))
    }

    fn is_ours(&self, md5: Option<&str>) -> bool {
        md5.is_some_and(|md5| md5 == self.md5 || self.sent.iter().any(|sent| sent == md5))
    }

    async fn record(&self, size: i64, md5: &str) -> Result<()> {
        let (conn, id) = (self.db.connection(), self.item.id);
        items::update_fingerprint(conn, id, Some(size), Some(md5), unix_now()).await?;
        items::mark_synced_if_pending(conn, id).await
    }
}

/// Link an item to the file that an upload without an answer created. `false` when none did, or
/// when it was deleted since.
async fn link_creation(
    db: &Db,
    http: &DriveHttp,
    batch_gate: &Mutex<()>,
    item: items::ItemId,
    creation: &Creation,
) -> Result<bool> {
    let Some(there) = metadata::find_live(http, &creation.id).await? else {
        return Ok(false);
    };
    let (size, md5) = (
        Some(there.meta.size.unwrap_or(0)),
        there.meta.md5.as_deref(),
    );
    let _linking = batch_gate.lock().await;
    renames::link_creation(db.connection(), item, creation, size, md5, unix_now()).await?;
    Ok(true)
}

/// The md5 of the versions of a file that its deletion is about. `None` stands for any: the
/// file was replaced or trashed, or is not synced.
async fn deleted_versions(db: &Db, item: &items::SyncItem) -> Result<Option<Vec<String>>> {
    if item.trashed_at.is_some() || item.state == items::ItemState::Skipped {
        return Ok(None);
    }
    let mut versions = ops::maybe_sent(db.connection(), item.id).await?;
    versions.extend(item.synced_md5().map(str::to_owned));
    Ok(Some(versions))
}

/// Whether a folder deleted locally stays on Drive, for the files below it whose download
/// waits. What else it contained is deleted by itself instead.
async fn keep_for_downloads(
    db: &Db,
    batch_gate: &Mutex<()>,
    local_root: &Path,
    op: &PendingOperation,
) -> Result<bool> {
    let conn = db.connection();
    let _settling = batch_gate.lock().await;
    let folder = item_of(db, op).await?;
    let (mapping_id, path) = (folder.mapping_id, &folder.relative_path);
    let Some(file) = renames::download_below(conn, mapping_id, path).await? else {
        return Ok(false);
    };
    bring_back(db, local_root, mapping_id, &file).await?;
    ops::retry_downloads_below(conn, mapping_id, path, unix_now()).await?;
    Ok(true)
}

/// [`renames::bring_back`], for something about to be written at `path`.
async fn bring_back(db: &Db, local_root: &Path, mapping_id: MappingId, path: &str) -> Result<bool> {
    let on_disk = on_disk_in(local_root);
    renames::bring_back(db.connection(), mapping_id, path, on_disk, unix_now()).await
}

/// Tells whether there is something at a relative path.
fn on_disk_in(local_root: &Path) -> impl Fn(&str) -> bool + Send + 'static {
    let root = local_root.to_owned();
    move |path| is_there(&root.join(path))
}

/// Queue the download of a version found on Drive instead of the one a file was edited or
/// deleted from: [`place`] keeps it along with the edit.
async fn fetch_version(db: &Db, item: items::ItemId, version: RemoteFile) -> Result<()> {
    let conn = db.connection();
    if ops::download_of(conn, item, MAX_ATTEMPTS, &[])
        .await?
        .is_some()
    {
        return Ok(());
    }
    ops::drop_given_up(conn, item, Operation::Download).await?;
    let payload = ops::encode_payload(&ops::DownloadPayload {
        remote_id: version.id,
        size: version.size,
        md5: version.md5.unwrap_or_default(),
    });
    ops::enqueue(conn, item, Operation::Download, Some(&payload), unix_now()).await?;
    Ok(())
}

/// Apply a change of `item` that was taken for the echo of an update or a deletion that
/// changed nothing on Drive.
async fn apply_skipped(
    db: &Db,
    item: &items::SyncItem,
    local_root: &Path,
    in_flight: &InFlightOps,
    change: RemoteChange,
) {
    let applied = continuous::apply_remote(change, db, item.mapping_id, local_root, in_flight);
    if let Err(e) = applied.await {
        tracing::warn!(
            relative_path = %item.relative_path,
            error = %e,
            "a change made on Drive could not be applied"
        );
    }
}

/// Create a new folder from Drive on disk.
async fn create_dir_local(
    db: &Db,
    batch_gate: &Mutex<()>,
    local_root: &Path,
    symlinks: SymlinkPolicy,
    op: &PendingOperation,
) -> Result<()> {
    once_rename_is_seen(db, local_root, item_of(db, op).await?).await?;
    let _creating = batch_gate.lock().await;
    let item = item_of(db, op).await?;
    if item.trashed_at.is_some() {
        return Ok(());
    }
    let (mapping_id, path) = (item.mapping_id, &item.relative_path);
    bring_back(db, local_root, mapping_id, path).await?;
    links::move_aside(db, mapping_id, local_root, path, symlinks).await?;
    let local = local_root.join(path);
    staging::create_folders(&local).await?;
    items::set_state(db.connection(), item.id, items::ItemState::Synced).await
}

/// Settle the upload of a file that a link replaced: it is gone. Drive keeps the version it has,
/// and a row that it has nothing for is dropped. If Drive got the file without telling, the poll
/// that reports it finds a new one.
async fn settle_replaced(
    db: &Db,
    batch_gate: &Mutex<()>,
    local_root: &Path,
    symlinks: SymlinkPolicy,
    op: &PendingOperation,
) -> Result<()> {
    let _settling = batch_gate.lock().await;
    let item = item_of(db, op).await?;
    if links::find(local_root, &item.relative_path, symlinks).is_none() {
        let path = item.relative_path;
        return Err(Error::Mapping(format!("{path} was just renamed")));
    }
    if item.remote_id.is_some() {
        return Ok(());
    }
    let conn = db.connection();
    if ops::is_queued(conn, item.id, Operation::DeleteRemote).await? {
        // It needs the row, and the id that this upload may have created the file with.
        let path = item.relative_path;
        return Err(Error::Mapping(format!("{path} is to be deleted")));
    }
    items::delete(conn, item.id).await
}

/// Write the shortcut of a native Google Doc where its row is.
async fn write_shortcut(
    db: &Db,
    batch_gate: &Mutex<()>,
    local_root: &Path,
    symlinks: SymlinkPolicy,
    op: &PendingOperation,
    body: &str,
) -> Result<()> {
    let _writing = batch_gate.lock().await;
    let item = item_of(db, op).await?;
    if item.trashed_at.is_some() {
        return Ok(());
    }
    let (mapping_id, path) = (item.mapping_id, &item.relative_path);
    bring_back(db, local_root, mapping_id, path).await?;
    links::move_aside(db, mapping_id, local_root, path, symlinks).await?;
    crate::reconcile::shortcut::write(&local_root.join(path), body).await
}

/// Put the content just received from Drive for the file of `op` where its row is, unless
/// the local file has it already or was the only one edited.
///
/// What is on disk is looked at now, not when the download was queued, and is compared with
/// the last version synced and with the content received, not with the one announced then.
/// An edit made on both sides is a conflict. Whatever changes meanwhile, in the rows or on
/// disk, has everything looked at again.
async fn place(
    db: &Db,
    batch_gate: &Mutex<()>,
    local_root: &Path,
    symlinks: SymlinkPolicy,
    op: &PendingOperation,
    remote_id: &str,
    version: &Staged,
) -> Result<()> {
    let conn = db.connection();
    for _ in 0..PLACING_TRIES {
        let item = item_of(db, op).await?;
        let item = once_rename_is_seen(db, local_root, item).await?;
        if item.trashed_at.is_some() {
            return Ok(());
        }
        make_way(db, batch_gate, local_root, symlinks, op, &item).await?;
        let local = local_root.join(&item.relative_path);
        let is_gone = is_missing(db, local_root, &item).await?;
        let state = FileState::read(&local);
        let found = if local.is_file() {
            match fingerprint::compute_local(&local).await {
                Ok((_, md5)) => Some(md5),
                Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            }
        } else {
            None
        };

        if found.as_ref() == Some(&version.md5) {
            staging::sync_in_place(&local, local_root).await;
        }

        // The rows stay still from here on.
        let _placing = batch_gate.lock().await;
        if item_of(db, op).await? != item
            || is_missing(db, local_root, &item).await? != is_gone
            || FileState::read(&local) != state
        {
            continue;
        }
        // It is on disk from here on, and neither it nor its folders are to leave Drive.
        bring_back(db, local_root, item.mapping_id, &item.relative_path).await?;
        conflict::drop_unmade(db, local_root, &item).await?;
        let synced = item.synced_md5();
        let is_edited = found.is_some() && found.as_deref() != synced;
        if found.as_ref() == Some(&version.md5) {
            // Nothing to write.
        } else if is_edited && synced == Some(version.md5.as_str()) {
            // The upload of the edit is gone when it is what queued this download.
            ops::enqueue(conn, item.id, Operation::Upload, None, unix_now()).await?;
        } else {
            let mut replaces = state;
            if is_edited {
                conflict::open_conflict(db, &item, local_root, unix_now()).await?;
                replaces = None;
            }
            if let Some(parent) = local.parent() {
                staging::create_folders(parent).await?;
            }
            version.promote(&local, replaces).await?;
        }

        let (size, md5) = (Some(version.size), Some(version.md5.as_str()));
        items::update_fingerprint(conn, item.id, size, md5, unix_now()).await?;
        // Make sure the sync_item knows the remote_id, in case this was a
        // brand-new remote create.
        if item.remote_id.as_deref() != Some(remote_id) {
            items::set_remote_id(conn, item.id, remote_id).await?;
        }
        items::mark_synced_if_pending(conn, item.id).await?;
        return ops::drop_older(conn, op).await;
    }
    Err(Error::Mapping(format!(
        "the file of sync_item {} keeps changing",
        op.sync_item_id.0
    )))
}

/// Have a link that is not followed give its name to `item`, about to be written: what it leads
/// to is not compared with the version of Drive.
async fn make_way(
    db: &Db,
    batch_gate: &Mutex<()>,
    local_root: &Path,
    symlinks: SymlinkPolicy,
    op: &PendingOperation,
    item: &items::SyncItem,
) -> Result<()> {
    let (mapping_id, path) = (item.mapping_id, &item.relative_path);
    if links::find(local_root, path, symlinks).is_none() {
        return Ok(());
    }
    let _moving = batch_gate.lock().await;
    if item_of(db, op).await? != *item {
        return Ok(());
    }
    bring_back(db, local_root, mapping_id, path).await?;
    links::move_aside(db, mapping_id, local_root, path, symlinks).await
}

async fn item_of(db: &Db, op: &PendingOperation) -> Result<items::SyncItem> {
    items::get_by_id(db.connection(), op.sync_item_id)
        .await?
        .ok_or_else(|| Error::Mapping(format!("sync_item {} vanished", op.sync_item_id.0)))
}

/// The row of an item about to be written, matching the disk. When the item, or a folder
/// above it, is not where its row says, it may just have been renamed: the row is about to
/// follow. It stays where it is when the item was deleted: a folder moved out of the synced
/// folder has its deletion queued by then, but other deletions may not be reported.
async fn once_rename_is_seen(
    db: &Db,
    local_root: &Path,
    mut item: items::SyncItem,
) -> Result<items::SyncItem> {
    let start = Instant::now();
    while item.trashed_at.is_none()
        && is_missing(db, local_root, &item).await?
        && start.elapsed() < seen_within(db, local_root, &item).await?
    {
        tokio::time::sleep(RENAME_SEEN_WITHIN / 20).await;
        item = items::get_by_id(db.connection(), item.id)
            .await?
            .ok_or_else(|| Error::Mapping(format!("{} is gone", item.relative_path)))?;
    }
    Ok(item)
}

/// How long what explains that `item` is missing may take to reach the rows. Writing a file
/// again before its own deletion is reported costs nothing, but a folder that comes back
/// hides what else was deleted with it.
async fn seen_within(db: &Db, local_root: &Path, item: &items::SyncItem) -> Result<Duration> {
    let path = &item.relative_path;
    Ok(
        match is_folder_missing(db, local_root, item.mapping_id, path).await? {
            true => MOVE_OUT_SEEN_WITHIN,
            false => RENAME_SEEN_WITHIN,
        },
    )
}

/// Whether an item, or a folder above it, should be on disk by its row and is not.
async fn is_missing(db: &Db, local_root: &Path, item: &items::SyncItem) -> Result<bool> {
    let path = &item.relative_path;
    if is_there(&local_root.join(path)) {
        return Ok(false);
    }
    if !item.is_import_pending() {
        return Ok(true);
    }
    is_folder_missing(db, local_root, item.mapping_id, path).await
}

/// Whether a folder above `path` should be on disk by its row and is not.
async fn is_folder_missing(
    db: &Db,
    local_root: &Path,
    mapping_id: MappingId,
    path: &str,
) -> Result<bool> {
    for (end, _) in path.match_indices('/') {
        let folder = &path[..end];
        if !is_there(&local_root.join(folder))
            && items::get_by_relative_path(db.connection(), mapping_id, folder)
                .await?
                .is_some_and(|row| !row.is_import_pending())
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Have the rows follow the renames made on Drive that were interrupted, by the end of the daemon
/// or a power loss. Must run before the start-up scan, which would take what is renamed on the disk
/// and not in the rows for deleted and created, and have it trashed on Drive.
///
/// The disk is left as it is: the operations stay queued, and do the rest in their turn.
pub(super) async fn follow_interrupted_renames(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    symlinks: SymlinkPolicy,
) -> Result<()> {
    let conn = db.connection();
    for (op, payload) in ops::begun_renames(conn, mapping_id).await? {
        let Some(item) = items::get_by_id(conn, op.sync_item_id).await? else {
            continue;
        };
        let new_rel = clashes::path_on_disk(conn, payload).await?;
        follow_on_disk(db, local_root, symlinks, &item, &new_rel).await?;
    }
    Ok(())
}

/// Move the rows of what the disk already has at `new_rel`, where `item` is being renamed: all of
/// it, or a part of a folder merged into another one. What another item has the path of is left.
async fn follow_on_disk(
    db: &Db,
    local_root: &Path,
    symlinks: SymlinkPolicy,
    item: &items::SyncItem,
    new_rel: &str,
) -> Result<()> {
    let conn = db.connection();
    let old_rel = &item.relative_path;
    let new_path = |path: &str| {
        let below = path.strip_prefix(old_rel.as_str())?;
        (below.is_empty() || below.starts_with('/')).then(|| format!("{new_rel}{below}"))
    };
    let mut rows = items::list_for_mapping(conn, item.mapping_id).await?;
    rows.retain(|row| new_path(&row.relative_path).is_some() && row.trashed_at.is_none());
    rows.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    for row in rows {
        // It may have followed its folder.
        let Some(row) = items::get_by_id(conn, row.id).await? else {
            continue;
        };
        let from = &row.relative_path;
        let Some(to) = new_path(from) else {
            continue;
        };
        let (old_local, new_local) = (local_root.join(from), local_root.join(&to));
        let is_moved = !is_there(&old_local)
            && links::find(local_root, &to, symlinks).is_none()
            && std::fs::metadata(&new_local)
                .is_ok_and(|there| there.is_dir() == (row.kind == items::ItemKind::Dir));
        if !is_moved {
            continue;
        }
        for path in [&new_local, &old_local] {
            staging::sync_folders_above(path, local_root).await;
        }
        match items::rename_subtree(conn, item.mapping_id, from, &to).await {
            Ok(()) => tracing::info!(%from, %to, "followed an interrupted rename"),
            Err(Error::Mapping(e)) => {
                tracing::debug!(%from, %to, error = %e, "not the one renamed there");
            }
            // The scan must not run on rows that did not follow.
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Give `item` the path it has on Drive, on the disk then in the rows. Each side is synced before
/// the next one: the state tells that the rename has begun before the disk can have it, and the
/// disk has it before the rows do.
async fn rename_local(
    db: &Db,
    local_root: &Path,
    symlinks: SymlinkPolicy,
    op: OpId,
    payload: ops::RenamePayload,
    item: items::SyncItem,
    is_settling: bool,
) -> Result<()> {
    let conn = db.connection();
    let is_begun = payload.begun;
    let new_rel = clashes::path_on_disk(conn, payload).await?;
    if renames::stays_out(conn, &item, &new_rel, unix_now()).await?
        || clashes::stays_aside(conn, &item, &new_rel).await?
    {
        return Ok(());
    }
    if !is_begun {
        ops::record_begun(conn, op).await?;
    }
    rename_on_disk(db, local_root, symlinks, &item, &new_rel, is_settling).await?;
    for path in [&new_rel, &item.relative_path] {
        staging::sync_folders_above(&local_root.join(path), local_root).await;
    }
    items::rename_subtree(conn, item.mapping_id, &item.relative_path, &new_rel).await
}

/// Rename `item`, with everything in it, to `new_rel` on disk.
///
/// The disk can be ahead of the rows: with `is_settling`, a file or a folder that is not
/// where its row tells is an error, for the rename or the deletion that explains it to be
/// reported before the next attempt. Otherwise the rows alone are left to move.
///
/// A folder deleted locally comes back for what was moved into it on Drive. What is already
/// at `new_rel` is kept (see [`moves`]).
///
/// A link that is not followed at the path of the item, or above it, is not the item: it stays,
/// and the item is downloaded where it goes.
async fn rename_on_disk(
    db: &Db,
    local_root: &Path,
    symlinks: SymlinkPolicy,
    item: &items::SyncItem,
    new_rel: &str,
    is_settling: bool,
) -> Result<()> {
    let old_local = local_root.join(&item.relative_path);
    let new_local = local_root.join(new_rel);
    let conn = db.connection();

    if links::is_below(local_root, new_rel, symlinks) {
        links::move_aside(db, item.mapping_id, local_root, new_rel, symlinks).await?;
    }
    let clash = clashes::settle_clashes(
        conn,
        item,
        new_rel,
        is_settling,
        on_disk_in(local_root),
        unix_now(),
    );
    match clash.await? {
        Settled::Waits(path) => {
            return Err(Error::Mapping(format!(
                "what was at {path} is still to be settled"
            )));
        }
        Settled::Free(in_the_way) => {
            for (keeper, path) in in_the_way {
                let path = local_root.join(path);
                conflict::move_aside(db, item.mapping_id, local_root, &path, Some(keeper)).await?;
            }
        }
    }
    if links::find(local_root, &item.relative_path, symlinks).is_some() {
        let below = format!("{}/", item.relative_path);
        let is_replaced =
            |row: &items::SyncItem| row.id == item.id || row.relative_path.starts_with(&below);
        return links::download_again(db, item.mapping_id, is_replaced).await;
    }
    let rename = || {
        moves::rename(
            db,
            item.mapping_id,
            local_root,
            &old_local,
            &new_local,
            symlinks,
        )
    };
    let mut renamed = rename().await;
    if is_not_found(&renamed) && is_there(&old_local) {
        let was_deleted = bring_back(db, local_root, item.mapping_id, new_rel).await?;
        if is_settling
            && !was_deleted
            && is_folder_missing(db, local_root, item.mapping_id, new_rel).await?
        {
            return Err(Error::Mapping(format!(
                "the folder of {} is gone",
                new_local.display()
            )));
        }
        if let Some(folder) = new_local.parent() {
            staging::create_folders(folder).await?;
        }
        renamed = rename().await;
    }
    if !is_not_found(&renamed) {
        return renamed;
    }
    // Already moved, by an attempt that was interrupted or by the user.
    if is_settling && !is_there(&new_local) {
        return Err(Error::Mapping(format!("{} is gone", old_local.display())));
    }
    Ok(())
}

fn is_not_found(result: &Result<()>) -> bool {
    matches!(result, Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound)
}

/// Walk `parent_rel` segment by segment under `root`, creating missing Drive
/// folders via the engine and persisting each as a `kind='dir'` `sync_item`.
///
/// This is the single, idempotent folder-creation path: an existing segment is
/// reused (no duplicate on Drive), a missing one is created through
/// `engine.create_dir_remote`, and every segment is recorded in `sync_item` so a
/// later rename/move (#7) or delete has a row to anchor to.
///
/// Drive may still have a folder under a name it lost locally (see [`renames`]): such a
/// folder is taken by the Drive id of its row, and never found by that name. A folder that
/// is not on disk is not created: it was just renamed, and `parent_rel` with it.
///
/// For the MVP we re-walk the chain every time; the test set is small. Caching is a
/// follow-up.
async fn ensure_remote_folder(
    engine: &Arc<dyn SyncEngine>,
    http: &DriveHttp,
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    root: &RemoteRoot,
    parent_rel: &str,
) -> Result<String> {
    let mut current = root.id(http, db).await?.to_owned();
    let mut cumulative = String::new();
    for seg in parent_rel.split('/').filter(|s| !s.is_empty()) {
        cumulative = if cumulative.is_empty() {
            seg.to_owned()
        } else {
            format!("{cumulative}/{seg}")
        };
        let row = items::get_by_relative_path(db.connection(), mapping_id, &cumulative).await?;
        let children = metadata::list_children(http, &current).await?;
        let misnamed = renames::misnamed_on_drive(db.connection(), mapping_id).await?;
        if let Some(id) = row.as_ref().and_then(|r| r.remote_id.as_ref())
            && misnamed.contains(id)
        {
            current = id.clone();
            continue;
        }
        // Two folders on Drive can have the same name: the one of the row is the right one.
        let linked = row.as_ref().and_then(|r| r.remote_id.as_ref());
        let existing = children
            .into_iter()
            .filter(|c| c.is_folder() && c.name == seg && !misnamed.contains(&c.id))
            .min_by_key(|c| linked != Some(&c.id));
        current = match existing {
            Some(f) => f.id,
            None if !local_root.join(&cumulative).is_dir() => {
                return Err(Error::Mapping(format!("folder {cumulative} is gone")));
            }
            None => engine.create_dir_remote(&current, seg).await?.id,
        };
        persist_dir(db, mapping_id, &cumulative, row, &current).await?;
    }
    Ok(current)
}

/// Record a folder as a `kind='dir'` `sync_item` (insert if absent, otherwise
/// ensure its `remote_id` is set and promote a `pending_*` row to `synced`: the
/// folder now exists on Drive). `row` is the one found at `rel` before the folder was
/// looked up on Drive: it may have been renamed since. Otherwise keyed by
/// `(mapping_id, relative_path)`, whose UNIQUE index makes a racing insert from the
/// poller's `apply_remote` fail rather than create a duplicate.
async fn persist_dir(
    db: &Db,
    mapping_id: MappingId,
    rel: &str,
    row: Option<items::SyncItem>,
    remote_id: &str,
) -> Result<()> {
    let row = match row {
        Some(row) => Some(row),
        None => items::get_by_relative_path(db.connection(), mapping_id, rel).await?,
    };
    match row {
        Some(existing) => {
            if existing.remote_id.as_deref() != Some(remote_id) {
                renames::link_remote(db.connection(), existing.id, remote_id, rel, unix_now())
                    .await?;
            }
            items::mark_synced_if_pending(db.connection(), existing.id).await?;
            ops::drop_given_up(db.connection(), existing.id, Operation::CreateDirRemote).await?;
        }
        None => {
            items::insert(
                db.connection(),
                &items::NewSyncItem {
                    mapping_id,
                    relative_path: rel.to_owned(),
                    kind: items::ItemKind::Dir,
                    remote_id: Some(remote_id.to_owned()),
                    size: None,
                    md5: None,
                    local_inode: None,
                    last_synced_at: unix_now(),
                    state: items::ItemState::Synced,
                },
            )
            .await?;
        }
    }
    Ok(())
}

fn split_parent(rel: &str) -> (&str, &str) {
    match rel.rsplit_once('/') {
        Some((parent, name)) => (parent, name),
        None => ("", rel),
    }
}

/// How long to wait before trying Drive again when it could not be reached: a minute at
/// most.
fn drive_retry_delay() -> i64 {
    backoff_seconds(i64::MAX).min(MAX_BACKOFF_SECS)
}

/// Exponential backoff with jitter. `attempt` is 1-indexed: 1, 2, 4, 8, ... s.
fn backoff_seconds(attempt: i64) -> i64 {
    let base = INITIAL_BACKOFF_SECS << ((attempt - 1).clamp(0, 6) as u32);
    let capped = base.min(MAX_BACKOFF_SECS);
    let jitter_range = (capped / 5).max(1);
    let mut rng = rand::thread_rng();
    let delta: i64 = rng.gen_range(-jitter_range..=jitter_range);
    (capped + delta).max(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::staging::tests::{fail_to_sync, synced_in, with_filesystem};
    use crate::state::conflicts;

    #[test]
    fn backoff_climbs_then_caps() {
        // Attempt 1 lands somewhere around 1 s.
        let a1 = backoff_seconds(1);
        assert!((1..=2).contains(&a1), "got {a1}");
        // Attempt 7+ caps at ~60 s ± jitter.
        for n in 7..=10 {
            let b = backoff_seconds(n);
            assert!((48..=72).contains(&b), "attempt {n}: {b}");
        }
    }

    struct Queue {
        _tmp: tempfile::TempDir,
        db: Db,
        mapping_id: MappingId,
    }

    impl Queue {
        async fn new() -> Self {
            let tmp = tempfile::tempdir().unwrap();
            let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
            let account = crate::state::accounts::upsert(db.connection(), "a@example.com", 1)
                .await
                .unwrap();
            let mapping_id = crate::state::mapping::upsert(
                db.connection(),
                account,
                "/home/alice",
                "rid",
                None,
                None,
                1,
            )
            .await
            .unwrap();
            Self {
                _tmp: tmp,
                db,
                mapping_id,
            }
        }

        /// Queue `op` for a new item, due at `at`. A path ending with `/` is a folder.
        async fn push(&self, path: &str, op: Operation, at: i64) -> ops::OpId {
            let kind = if path.ends_with('/') {
                items::ItemKind::Dir
            } else {
                items::ItemKind::File
            };
            let path = path.trim_end_matches('/');
            let id = items::insert(
                self.db.connection(),
                &items::NewSyncItem {
                    mapping_id: self.mapping_id,
                    relative_path: path.to_owned(),
                    kind,
                    remote_id: Some(path.to_owned()),
                    size: None,
                    md5: None,
                    local_inode: None,
                    last_synced_at: 0,
                    state: items::ItemState::Synced,
                },
            )
            .await
            .unwrap();
            ops::enqueue(self.db.connection(), id, op, None, at)
                .await
                .unwrap()
        }

        async fn next(&self, now: i64) -> Option<ops::OpId> {
            self.next_without(&[], now).await
        }

        async fn next_without(&self, stalled: &[OpId], now: i64) -> Option<OpId> {
            let next = next_op(&self.db, now, stalled).await.unwrap();
            next.map(|op| op.id)
        }
    }

    /// An engine that carries out nothing, and answers as told.
    struct StubEngine<F>(F, std::sync::atomic::AtomicUsize);

    impl<F: Fn(&str) -> Result<()>> StubEngine<F> {
        fn answer(&self, target: &str) -> Result<RemoteFile> {
            self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            (self.0)(target)?;
            Ok(RemoteFile {
                id: format!("id of {target}"),
                mime: String::new(),
                size: 0,
                md5: None,
            })
        }

        fn calls(&self) -> usize {
            self.1.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    #[async_trait::async_trait]
    impl<F: Fn(&str) -> Result<()> + Send + Sync + 'static> SyncEngine for StubEngine<F> {
        async fn upload(&self, _: &Path, _: &str, name: &str, _: &str) -> Result<RemoteFile> {
            self.answer(name)
        }
        async fn update(&self, id: &str, _: &Path, _: &[String]) -> Result<Updated> {
            self.answer(id).map(Updated::Sent)
        }
        async fn download(&self, id: &str, local_root: &Path) -> Result<Staged> {
            self.answer(id)?;
            let path = staging::stage_path(local_root, id)?;
            std::fs::write(&path, b"downloaded")?;
            Staged::new(path).await
        }
        async fn move_remote(&self, id: &str, _: &str, _: &str) -> Result<()> {
            self.answer(id).map(drop)
        }
        /// Drive has another version of any file whose version matters.
        async fn delete_remote(&self, id: &str, of: Option<&[String]>) -> Result<Deleted> {
            self.answer(id).map(|file| match of {
                Some([_, ..]) => Deleted::OtherVersion(file),
                _ => Deleted::Done,
            })
        }
        async fn create_dir_remote(&self, _: &str, name: &str) -> Result<RemoteFile> {
            self.answer(name)
        }
        async fn remove_dir_remote(&self, id: &str) -> Result<()> {
            self.answer(id).map(drop)
        }
        async fn bulk_download(
            &self,
            _: &[crate::engine::BulkDownload],
            _: &str,
            _: &Path,
        ) -> Result<()> {
            Ok(())
        }
    }

    /// A dispatcher over a [`Queue`] and a Drive that answers every request with `status`.
    struct Dispatch<F> {
        q: Queue,
        engine: Arc<StubEngine<F>>,
        drive: wiremock::MockServer,
        root: tempfile::TempDir,
        in_flight: InFlightOps,
        batch_gate: Arc<Mutex<()>>,
    }

    impl<F: Fn(&str) -> Result<()> + Send + Sync + 'static> Dispatch<F> {
        async fn new(status: u16, answer: F) -> Self {
            let dispatch = Self {
                q: Queue::new().await,
                engine: Arc::new(StubEngine(answer, Default::default())),
                drive: wiremock::MockServer::builder().start().await,
                root: tempfile::tempdir().unwrap(),
                in_flight: InFlightOps::new(),
                batch_gate: Arc::default(),
            };
            dispatch.drive_answers(status).await;
            dispatch
        }

        async fn drive_answers(&self, status: u16) {
            self.drive.reset().await;
            wiremock::Mock::given(wiremock::matchers::any())
                .respond_with(
                    wiremock::ResponseTemplate::new(status)
                        .set_body_json(serde_json::json!({ "files": [], "ids": ["new"] })),
                )
                .mount(&self.drive)
                .await;
        }

        /// Queue `op` for a new item that is on disk, due at once.
        async fn push(&self, path: &str, op: Operation) -> ops::OpId {
            match path.strip_suffix('/') {
                Some(dir) => std::fs::create_dir(self.root.path().join(dir)).unwrap(),
                None => std::fs::write(self.root.path().join(path), b"content").unwrap(),
            }
            let id = self.q.push(path, op, 1).await;
            if op == Operation::Download {
                let payload = ops::encode_payload(&ops::DownloadPayload {
                    remote_id: path.to_owned(),
                    size: 0,
                    md5: String::new(),
                });
                self.set("payload", payload).await;
            }
            id
        }

        /// Set a column of every queued operation.
        async fn set<V: rusqlite::ToSql + Send + 'static>(&self, column: &str, value: V) {
            let sql = format!("UPDATE pending_operation SET {column} = ?1");
            let conn = self.q.db.connection();
            conn.call(move |c| Ok(c.execute(&sql, [value])?))
                .await
                .unwrap();
        }

        /// An operation that fails from now on, unless given up, is not tried again before the
        /// test makes it due, however long the dispatcher runs.
        async fn hold_retries(&self) {
            let sql = format!(
                "CREATE TRIGGER hold_retries AFTER UPDATE OF next_attempt_at ON pending_operation
                 WHEN NEW.next_attempt_at NOT IN (1, {PARKED_FOREVER})
                 BEGIN
                     UPDATE pending_operation SET next_attempt_at = unixepoch() + 3600
                     WHERE id = NEW.id;
                 END"
            );
            let conn = self.q.db.connection();
            conn.call(move |c| Ok(c.execute_batch(&sql)?))
                .await
                .unwrap();
        }

        async fn queued(&self) -> Vec<PendingOperation> {
            ops::all(self.q.db.connection()).await.unwrap()
        }

        async fn blocked(&self) -> Option<BlockedKind> {
            let blocked = meta::get_blocked(self.q.db.connection()).await.unwrap();
            blocked.map(|b| b.kind)
        }

        /// Run the dispatcher until `done`, then a little longer.
        async fn run_until(&self, done: impl AsyncFn() -> bool) {
            let cancel = CancellationToken::new();
            let http = DriveHttp::with_bases(
                Arc::new(crate::drive::auth::StaticToken::new("t")),
                self.drive.uri(),
                self.drive.uri(),
            )
            .unwrap();
            let task = tokio::spawn(run(
                self.q.db.clone(),
                self.engine.clone(),
                http,
                self.root.path().to_owned(),
                Arc::new(RemoteRoot::new("root-id".to_owned())),
                Arc::new(Notify::new()),
                cancel.clone(),
                self.in_flight.clone(),
                PauseState::new(),
                broadcast::channel(1).0,
                LocalDeleteMode::Permanent,
                Arc::default(),
                SymlinkPolicy::Skip,
                self.batch_gate.clone(),
            ));
            let deadline = Instant::now() + Duration::from_secs(20);
            while !done().await {
                assert!(Instant::now() < deadline, "{:?}", self.queued().await);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            cancel.cancel();
            task.await.unwrap().unwrap();
        }

        async fn nothing_is_due(&self) -> bool {
            let now = unix_now();
            self.queued()
                .await
                .iter()
                .all(|op| op.next_attempt_at > now)
        }
    }

    /// The deletion runs before the upload queued since.
    #[tokio::test]
    async fn a_file_that_was_never_created_is_sent_when_it_is_back_before_its_deletion_runs() {
        let d = Dispatch::new(200, |_| Ok(())).await;
        d.push("a", Operation::DeleteRemote).await;
        let conn = d.q.db.connection();
        let row = async || items::get_by_relative_path(conn, d.q.mapping_id, "a").await;
        let id = row().await.unwrap().unwrap().id;
        items::detach_remote(conn, id).await.unwrap();
        ops::enqueue(conn, id, Operation::Upload, None, 2)
            .await
            .unwrap();
        d.run_until(async || d.queued().await.is_empty()).await;
        let sent = row().await.unwrap().map(|row| row.remote_id);
        assert_eq!(sent, Some(Some("id of a".to_owned())));
    }

    /// A deletion applied in between would take it for a file to download.
    #[tokio::test]
    async fn a_created_file_is_linked_while_no_event_is_applied() {
        let gate: Arc<Mutex<()>> = Arc::default();
        let applying = Arc::new(std::sync::Mutex::new(None));
        let mut d = Dispatch::new(200, {
            let (gate, applying) = (gate.clone(), applying.clone());
            move |_: &str| {
                *applying.lock().unwrap() = gate.clone().try_lock_owned().ok();
                Ok(())
            }
        })
        .await;
        d.batch_gate = gate;
        d.push("a", Operation::Upload).await;
        let conn = d.q.db.connection();
        let row = async || {
            let row = items::get_by_relative_path(conn, d.q.mapping_id, "a").await;
            row.unwrap().unwrap()
        };
        items::detach_remote(conn, row().await.id).await.unwrap();
        let created = async {
            while d.engine.calls() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(row().await.remote_id, None);
            assert!(applying.lock().unwrap().take().is_some());
        };
        let linked = d.run_until(async || row().await.remote_id.is_some());
        tokio::join!(created, linked);
        assert_eq!(row().await.state, items::ItemState::Synced);
    }

    fn unreachable(_: &str) -> Result<()> {
        Err(Error::Network("no route to host".into()))
    }

    #[tokio::test]
    async fn no_operation_is_given_up_while_drive_is_unreachable() {
        for (path, op) in [
            ("a.txt", Operation::Upload),
            ("a.txt", Operation::Download),
            ("a.txt", Operation::DeleteRemote),
            ("d/", Operation::DeleteRemote),
            ("a.txt", Operation::RenameRemote),
        ] {
            let up = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let is_up = up.clone();
            let d = Dispatch::new(503, move |target| {
                match is_up.load(std::sync::atomic::Ordering::Relaxed) {
                    true => Ok(()),
                    false => unreachable(target),
                }
            })
            .await;
            d.push(path, op).await;
            for tried in 1..=MAX_ATTEMPTS as usize + 2 {
                d.set("next_attempt_at", 1).await;
                d.run_until(async || d.engine.calls() == tried && d.nothing_is_due().await)
                    .await;
            }
            let [waiting] = &d.queued().await[..] else {
                panic!("{op:?} should be queued");
            };
            assert_eq!(waiting.attempts, 0, "{op:?}");
            assert!(waiting.next_attempt_at <= unix_now() + MAX_BACKOFF_SECS);
            let error = waiting.last_error.as_deref();
            assert_eq!(error, Some("network error: no route to host"));
            assert_eq!(d.blocked().await, Some(BlockedKind::Transient));

            up.store(true, std::sync::atomic::Ordering::Relaxed);
            d.drive_answers(200).await;
            meta::clear_if_transient(d.q.db.connection(), unix_now())
                .await
                .unwrap();
            d.run_until(async || d.queued().await.is_empty()).await;
        }
    }

    #[tokio::test]
    async fn a_single_operation_tries_drive_while_it_is_unreachable() {
        let d = Dispatch::new(503, unreachable).await;
        d.push("a.txt", Operation::RenameRemote).await;
        d.push("b.txt", Operation::DeleteRemote).await;
        d.push("c.txt", Operation::Upload).await;
        d.push("d/", Operation::CreateDirLocal).await;
        let later = async || {
            if d.nothing_is_due().await && d.queued().await.len() == 3 {
                d.push("later.txt", Operation::Upload).await;
            }
            d.queued().await.len() == 4 && d.nothing_is_due().await
        };
        d.run_until(later).await;
        assert_eq!(d.engine.calls(), 1);
        assert!(d.queued().await.iter().all(|op| op.attempts == 0));

        // The one that is due then finds Drive back, for all of them.
        d.set("next_attempt_at", unix_now() + 50).await;
        let d = Dispatch {
            engine: Arc::new(StubEngine(|_: &str| Ok(()), Default::default())),
            q: d.q,
            drive: d.drive,
            root: d.root,
            in_flight: d.in_flight,
            batch_gate: Arc::default(),
        };
        d.drive_answers(200).await;
        d.push("due.txt", Operation::RenameRemote).await;
        d.run_until(async || d.queued().await.is_empty()).await;
        assert_eq!(d.blocked().await, None);
    }

    #[tokio::test]
    async fn an_item_drive_keeps_failing_on_holds_no_other() {
        let d = Dispatch::new(200, |target: &str| match target {
            "bad.txt" => Err(Error::DriveHttp {
                status: 500,
                body: "backend error".into(),
            }),
            _ => Ok(()),
        })
        .await;
        let bad = d.push("bad.txt", Operation::RenameRemote).await;
        d.push("a.txt", Operation::RenameRemote).await;
        d.run_until(async || d.queued().await.len() == 1).await;
        let left = &d.queued().await[0];
        assert_eq!((left.id, left.attempts), (bad, 0));
        assert_eq!(d.blocked().await, None);
    }

    #[tokio::test]
    async fn a_rename_drive_keeps_failing_on_does_not_hold_the_deletion_of_a_folder_forever() {
        let d = Dispatch::new(200, |target: &str| match target {
            "bad.txt" => Err(Error::DriveHttp {
                status: 500,
                body: "backend error".into(),
            }),
            _ => Ok(()),
        })
        .await;
        let bad = d.push("bad.txt", Operation::RenameRemote).await;
        let deletion = d.push("d/", Operation::DeleteRemote).await;
        std::fs::remove_dir(d.root.path().join("d")).unwrap();
        d.run_until(async || {
            let deleted = d.queued().await.iter().all(|op| op.id != deletion);
            if !deleted {
                d.set("next_attempt_at", 1).await;
            }
            deleted
        })
        .await;
        assert!(d.engine.calls() > MAX_ATTEMPTS as usize);
        let left = &d.queued().await[0];
        assert_eq!((left.id, left.attempts), (bad, 0));
    }

    #[tokio::test]
    async fn an_edit_is_sent_although_drive_keeps_failing_on_the_download_of_the_file() {
        let d = Dispatch::new(200, |target: &str| match target {
            "content" => Err(Error::DriveHttp {
                status: 500,
                body: "backend error".into(),
            }),
            _ => Ok(()),
        })
        .await;
        let download = d.push("a.txt", Operation::Download).await;
        let payload = ops::encode_payload(&ops::DownloadPayload {
            remote_id: "content".to_owned(),
            size: 0,
            md5: String::new(),
        });
        d.set("payload", payload).await;
        let item = d.queued().await[0].sync_item_id;
        let conn = d.q.db.connection();
        let upload = ops::enqueue(conn, item, Operation::Upload, None, 1)
            .await
            .unwrap();
        d.run_until(async || {
            let sent = d.queued().await.iter().all(|op| op.id != upload);
            if !sent {
                d.set("next_attempt_at", 1).await;
            }
            sent
        })
        .await;
        assert!(d.engine.calls() > MAX_ATTEMPTS as usize);
        let left = &d.queued().await[0];
        assert_eq!((left.id, left.attempts), (download, 0));
    }

    #[tokio::test]
    async fn an_operation_with_nothing_to_send_does_not_tell_that_drive_is_back() {
        let d = Dispatch::new(503, unreachable).await;
        let conn = d.q.db.connection();
        d.push("a.txt", Operation::Upload).await;
        let row = items::get_by_relative_path(conn, d.q.mapping_id, "a.txt")
            .await
            .unwrap()
            .unwrap();
        let (size, md5) = fingerprint::compute_local(&d.root.path().join("a.txt"))
            .await
            .unwrap();
        items::update_fingerprint(conn, row.id, Some(size), Some(&md5), 1)
            .await
            .unwrap();
        meta::set_transient(conn, "down", 1).await.unwrap();
        d.run_until(async || d.queued().await.is_empty()).await;
        assert_eq!(d.engine.calls(), 0);
        assert_eq!(d.blocked().await, Some(BlockedKind::Transient));
    }

    /// Nothing changed there, Drive will not report the file again.
    #[tokio::test]
    async fn a_change_read_while_an_update_or_a_deletion_is_refused_is_applied() {
        for (op, error) in [
            (Operation::Upload, Some("in the trash")),
            (Operation::DeleteRemote, None),
            (Operation::DeleteRemote, Some("not found")),
        ] {
            let in_flight = InFlightOps::new();
            let polled = in_flight.clone();
            let mut d = Dispatch::new(200, move |target: &str| {
                let file = crate::drive::changes::FileSnapshot {
                    id: target.to_owned(),
                    name: target.to_owned(),
                    mime_type: "text/plain".into(),
                    size: Some(1),
                    md5: Some("md5".into()),
                    parents: vec!["root".into()],
                    trashed: true,
                };
                let is_removed = error == Some("not found");
                assert!(polled.skips(&RemoteChange {
                    file_id: target.to_owned(),
                    removed: is_removed,
                    file: (!is_removed).then_some(file),
                    relative_path: Some(target.to_owned()),
                    folders: Vec::new(),
                }));
                error.map_or(Ok(()), |error| Err(Error::Drive(error.into())))
            })
            .await;
            d.in_flight = in_flight;
            d.push("a.txt", op).await;
            let item = d.queued().await[0].sync_item_id;
            items::update_fingerprint(d.q.db.connection(), item, Some(1), Some("v0"), 1)
                .await
                .unwrap();
            d.run_until(async || d.queued().await.is_empty()).await;
            assert_eq!(d.engine.calls(), 1, "{op:?} {error:?}");
            assert!(!d.root.path().join("a.txt").exists(), "{op:?} {error:?}");
        }
    }

    /// What it leaves to do on Drive waits, and holds nothing else.
    #[tokio::test]
    async fn a_rename_made_on_drive_keeps_every_file_while_drive_is_unreachable() {
        for (mine, left_to_do) in [
            ("content", vec![Operation::DeleteRemote]),
            ("mine", vec![Operation::RenameRemote, Operation::Upload]),
        ] {
            let d = Dispatch::new(503, unreachable).await;
            let conn = d.q.db.connection();
            let first = d.push("first", Operation::Upload).await;
            for (path, to) in [("a", "b"), ("b", ""), ("c", "e")] {
                let id = d.push(path, Operation::Upload).await;
                ops::delete(conn, id).await.unwrap();
                if !to.is_empty() {
                    let payload = format!(r#"{{"new_relative_path": "{to}"}}"#);
                    let item = items::get_by_relative_path(conn, d.q.mapping_id, path);
                    let id = item.await.unwrap().unwrap().id;
                    ops::enqueue(conn, id, Operation::RenameLocal, Some(&payload), 1)
                        .await
                        .unwrap();
                }
            }
            std::fs::write(d.root.path().join("b"), mine).unwrap();

            let is_renamed = |path: &str| d.root.path().join(path).exists();
            d.run_until(async || is_renamed("e") && d.nothing_is_due().await)
                .await;
            assert!(!is_renamed("a") && !is_renamed("c"));
            let mut contents: Vec<_> = std::fs::read_dir(d.root.path())
                .unwrap()
                .map(|file| std::fs::read_to_string(file.unwrap().path()).unwrap())
                .collect();
            contents.sort();
            let copies: &[&str] = if mine == "mine" { &[mine] } else { &[] };
            assert_eq!(contents, [&["content"; 3], copies].concat());
            let mut queued = d.queued().await;
            queued.retain(|op| op.id != first);
            let kinds: Vec<_> = queued.iter().map(|op| op.op).collect();
            assert_eq!(kinds, left_to_do);
            assert!(queued.iter().all(|op| op.attempts == 0));
        }
    }

    #[tokio::test]
    async fn a_refused_account_counts_no_attempt() {
        let d = Dispatch::new(200, |_: &str| Err(Error::Oauth("revoked".into()))).await;
        d.push("a.txt", Operation::RenameRemote).await;
        d.run_until(async || d.nothing_is_due().await).await;
        let waiting = &d.queued().await[0];
        assert_eq!(waiting.attempts, 0);
        assert_eq!(waiting.last_error.as_deref(), Some("revoked"));
        assert_eq!(d.blocked().await, Some(BlockedKind::Auth));
    }

    #[tokio::test]
    async fn a_shared_file_is_only_skipped_when_drive_refuses_to_remove_it() {
        for (status, skipped) in [(401, false), (403, true)] {
            let d = Dispatch::new(status, |_: &str| {
                Err(Error::DriveHttp {
                    status: 403,
                    body: "insufficientFilePermissions".into(),
                })
            })
            .await;
            d.push("a.txt", Operation::DeleteRemote).await;
            d.run_until(async || d.nothing_is_due().await).await;
            let conn = d.q.db.connection();
            let row = items::get_by_relative_path(conn, d.q.mapping_id, "a.txt").await;
            let state = row.unwrap().unwrap().state;
            assert_eq!(state == items::ItemState::Skipped, skipped, "{status}");
            assert_eq!(d.queued().await.is_empty(), skipped, "{status}");
        }
    }

    #[tokio::test]
    async fn a_failure_of_its_own_gives_an_operation_up_with_its_error() {
        let d = Dispatch::new(200, |_: &str| {
            Err(Error::DriveHttp {
                status: 400,
                body: "bad name".into(),
            })
        })
        .await;
        d.push("a.txt", Operation::RenameRemote).await;
        d.hold_retries().await;
        for tried in 1..=MAX_ATTEMPTS as usize {
            assert!(ops::given_up(d.q.db.connection()).await.unwrap().is_empty());
            d.set("next_attempt_at", 1).await;
            d.run_until(async || d.engine.calls() == tried && d.nothing_is_due().await)
                .await;
        }
        let given_up = ops::given_up(d.q.db.connection()).await.unwrap();
        assert_eq!(
            given_up,
            [ops::GivenUp {
                op: Operation::RenameRemote,
                relative_path: "a.txt".into(),
                last_error: Some("drive API error: HTTP 400: bad name".into()),
            }]
        );
        assert_eq!(d.queued().await[0].next_attempt_at, PARKED_FOREVER);
        assert_eq!(d.blocked().await, None);
    }

    #[tokio::test]
    async fn a_folder_created_with_a_file_is_no_longer_given_up() {
        let d = Dispatch::new(200, |_: &str| Ok(())).await;
        d.push("d/", Operation::CreateDirRemote).await;
        d.set("attempts", MAX_ATTEMPTS).await;
        d.set("next_attempt_at", PARKED_FOREVER).await;
        d.push("d/a.txt", Operation::Upload).await;
        let conn = d.q.db.connection();
        for row in items::list_for_mapping(conn, d.q.mapping_id).await.unwrap() {
            items::detach_remote(conn, row.id).await.unwrap();
        }
        d.run_until(async || d.queued().await.is_empty()).await;
    }

    #[tokio::test]
    async fn a_file_is_only_created_on_drive_once_its_id_is_kept() {
        let d = Dispatch::new(200, |_| Ok(())).await;
        d.push("a.txt", Operation::Upload).await;
        d.hold_retries().await;
        let conn = d.q.db.connection();
        let [op] = d.queued().await.try_into().unwrap();
        items::detach_remote(conn, op.sync_item_id).await.unwrap();
        let stop = "CREATE TRIGGER stop BEFORE UPDATE OF payload ON pending_operation
                    BEGIN SELECT RAISE(ABORT, 'stopped'); END";
        conn.call(move |c| Ok(c.execute_batch(stop)?))
            .await
            .unwrap();
        d.run_until(async || d.nothing_is_due().await).await;
        assert_eq!(d.engine.calls(), 0);
        let [op] = d.queued().await.try_into().unwrap();
        assert!(op.last_error.unwrap().contains("stopped"));

        conn.call(|c| Ok(c.execute_batch("DROP TRIGGER stop")?))
            .await
            .unwrap();
        d.set("next_attempt_at", 1).await;
        d.run_until(async || d.queued().await.is_empty()).await;
        assert_eq!(d.engine.calls(), 1);
    }

    #[tokio::test]
    async fn waiting_for_a_name_to_be_free_is_no_attempt() {
        let q = Queue::new().await;
        let deletion = q.push("b", Operation::DeleteLocal, 9).await;
        q.push("a", Operation::Upload, 99).await;
        let conn = q.db.connection();
        let item = items::get_by_relative_path(conn, q.mapping_id, "a");
        let id = item.await.unwrap().unwrap().id;
        let payload = r#"{"new_relative_path": "b"}"#;
        let rename = ops::enqueue(conn, id, Operation::RenameLocal, Some(payload), 1);
        let rename = rename.await.unwrap();

        assert_eq!(q.next(1).await, None);
        assert_eq!(q.next(9).await, Some(deletion));
        ops::delete(conn, deletion).await.unwrap();
        // The local event of the deletion has the time to be handled.
        assert_eq!(q.next(10).await, None);
        let due = next_op(&q.db, 11, &[]).await.unwrap().unwrap();
        assert_eq!((due.id, due.attempts), (rename, 0));
    }

    #[tokio::test]
    async fn a_folder_is_deleted_before_what_it_contains() {
        let q = Queue::new().await;
        q.push("d/sub/a.txt", Operation::DeleteLocal, 1).await;
        q.push("d/sub", Operation::DeleteLocal, 1).await;
        let top = q.push("d", Operation::DeleteLocal, 1).await;
        assert_eq!(q.next(1).await, Some(top));
    }

    #[tokio::test]
    async fn only_deletions_below_the_folder_wait_for_it() {
        let q = Queue::new().await;
        let upload = q.push("d/a.txt", Operation::Upload, 1).await;
        q.push("d", Operation::DeleteLocal, 1).await;
        assert_eq!(q.next(1).await, Some(upload));

        let q = Queue::new().await;
        let sibling = q.push("d2/a.txt", Operation::DeleteLocal, 1).await;
        q.push("d", Operation::DeleteLocal, 1).await;
        assert_eq!(q.next(1).await, Some(sibling));
    }

    #[tokio::test]
    async fn a_move_out_of_a_folder_goes_before_its_deletion() {
        // The deletion of a sibling brings the folder's deletion forward.
        let q = Queue::new().await;
        q.push("d/x.txt", Operation::DeleteLocal, 1).await;
        let rename = q.push("d/a.txt", Operation::RenameLocal, 1).await;
        q.push("d", Operation::DeleteLocal, 1).await;
        assert_eq!(q.next(1).await, Some(rename));

        // Reported after the folder, and being retried.
        let q = Queue::new().await;
        let folder = q.push("d", Operation::DeleteLocal, 1).await;
        let rename = q.push("d/sub/a.txt", Operation::RenameLocal, 5).await;
        assert_eq!(q.next(1).await, None);
        assert_eq!(q.next(5).await, Some(rename));
        ops::delete(q.db.connection(), rename).await.unwrap();
        assert_eq!(q.next(5).await, Some(folder));
    }

    #[tokio::test]
    async fn the_moves_queued_before_go_before_the_deletion_of_a_folder_on_drive() {
        let q = Queue::new().await;
        // Being retried, and not below the folder.
        let retried = q.push("a.txt", Operation::RenameRemote, 5).await;
        let due = q.push("d/b.txt", Operation::RenameRemote, 2).await;
        let folder = q.push("d/", Operation::DeleteRemote, 1).await;
        let later = q.push("c.txt", Operation::RenameRemote, 9).await;
        assert_eq!(q.next(1).await, None);
        assert_eq!(q.next(2).await, Some(due));
        ops::delete(q.db.connection(), due).await.unwrap();
        assert_eq!(q.next(4).await, None);
        assert_eq!(q.next(5).await, Some(retried));
        ops::delete(q.db.connection(), retried).await.unwrap();
        assert_eq!(q.next(5).await, Some(folder));
        ops::delete(q.db.connection(), folder).await.unwrap();
        assert_eq!(q.next(9).await, Some(later));
    }

    #[tokio::test]
    async fn only_a_stalled_rename_does_not_hold_the_deletion_of_a_folder_on_drive() {
        let q = Queue::new().await;
        let stalled = q.push("a.txt", Operation::RenameRemote, 5).await;
        let folder = q.push("d/", Operation::DeleteRemote, 1).await;
        assert_eq!(q.next(1).await, None);
        ops::postpone(q.db.connection(), folder, 1).await.unwrap();
        assert_eq!(q.next_without(&[stalled], 1).await, Some(folder));
        ops::delete(q.db.connection(), folder).await.unwrap();

        let other = q.push("b.txt", Operation::RenameRemote, 3).await;
        let folder = q.push("e/", Operation::DeleteRemote, 1).await;
        ops::postpone(q.db.connection(), folder, 0).await.unwrap();
        assert_eq!(q.next_without(&[stalled], 0).await, None);
        assert_eq!(q.next_without(&[stalled], 3).await, Some(other));
    }

    #[tokio::test]
    async fn the_deletion_of_a_file_on_drive_waits_for_nothing() {
        let q = Queue::new().await;
        q.push("a.txt", Operation::RenameRemote, 5).await;
        let file = q.push("b.txt", Operation::DeleteRemote, 1).await;
        assert_eq!(q.next(1).await, Some(file));
    }

    #[tokio::test]
    async fn the_deletion_of_a_folder_on_drive_does_not_wait_for_its_own_rename() {
        let q = Queue::new().await;
        q.push("d/", Operation::RenameRemote, 5).await;
        let conn = q.db.connection();
        let folder = items::get_by_relative_path(conn, q.mapping_id, "d")
            .await
            .unwrap()
            .unwrap();
        let deletion = ops::enqueue(conn, folder.id, Operation::DeleteRemote, None, 1)
            .await
            .unwrap();
        assert_eq!(q.next(1).await, Some(deletion));
    }

    #[tokio::test]
    async fn the_deletion_of_a_folder_on_drive_holds_nothing() {
        for (path, op) in [
            ("r/", Operation::RenameRemote),
            ("d/new.txt", Operation::Upload),
            ("d/new/", Operation::CreateDirRemote),
            ("b.txt", Operation::DeleteRemote),
        ] {
            let q = Queue::new().await;
            q.push("d/", Operation::DeleteRemote, 5).await;
            let later = q.push(path, op, 1).await;
            assert_eq!(q.next(1).await, Some(later), "{op:?}");
        }
    }

    #[tokio::test]
    async fn an_abandoned_move_does_not_hold_the_folder() {
        for (rename, delete) in [
            (Operation::RenameLocal, Operation::DeleteLocal),
            (Operation::RenameRemote, Operation::DeleteRemote),
        ] {
            let q = Queue::new().await;
            let rename = q.push("d/a.txt", rename, 1).await;
            for _ in 0..MAX_ATTEMPTS {
                ops::mark_attempt(q.db.connection(), rename, None, PARKED_FOREVER)
                    .await
                    .unwrap();
            }
            let folder = q.push("d/", delete, 1).await;
            assert_eq!(q.next(1).await, Some(folder));
        }
    }

    #[tokio::test]
    async fn a_child_waits_while_its_folder_is_retried() {
        let q = Queue::new().await;
        let child = q.push("d/a.txt", Operation::DeleteLocal, 1).await;
        let folder = q.push("d", Operation::DeleteLocal, 20).await;
        assert_eq!(q.next(1).await, None);
        assert_eq!(q.next(20).await, Some(folder));

        ops::delete(q.db.connection(), folder).await.unwrap();
        assert_eq!(q.next(20).await, Some(child));
    }

    #[tokio::test]
    async fn a_child_does_not_wait_for_a_folder_given_up() {
        let q = Queue::new().await;
        let conn = q.db.connection();
        let child = q.push("d/a.txt", Operation::DeleteLocal, 1).await;
        let folder = q.push("d", Operation::DeleteLocal, 1).await;
        for _ in 0..MAX_ATTEMPTS {
            assert_eq!(q.next(1).await, Some(folder));
            ops::mark_attempt(conn, folder, None, 1).await.unwrap();
        }
        ops::postpone(conn, folder, PARKED_FOREVER).await.unwrap();
        assert_eq!(q.next(1).await, Some(child));
        // What the child's deletion reports is still an echo.
        for path in ["d", "d/a.txt"] {
            let pending = ops::is_local_delete_pending(conn, q.mapping_id, path).await;
            assert!(pending.unwrap(), "{path}");
        }
    }

    #[tokio::test]
    async fn the_deletion_of_a_folder_waits_for_what_moves_into_it_from_elsewhere() {
        for (moved, waits) in [("x.txt", true), ("g/y.txt", false)] {
            let q = Queue::new().await;
            let deletion = q.push("g/", Operation::DeleteRemote, 1).await;
            q.push("g/h/", Operation::DeleteRemote, 100).await;
            let rename = q.push(moved, Operation::RenameLocal, 5).await;
            let payload = ops::encode_payload(&ops::RenamePayload {
                new_relative_path: "g/h/z.txt".to_owned(),
                folder_id: Some("g/h".to_owned()),
                begun: false,
            });
            q.db.connection()
                .call(move |c| {
                    c.execute(
                        "UPDATE pending_operation SET payload = ?1 WHERE id = ?2",
                        rusqlite::params![payload, rename.0],
                    )?;
                    Ok(())
                })
                .await
                .unwrap();
            let first = (!waits).then_some(deletion);
            assert_eq!(q.next(1).await, first, "{moved}");
            if waits {
                assert_eq!(q.next(5).await, Some(rename));
            }
        }
    }

    #[tokio::test]
    async fn an_upload_waits_for_the_download_of_the_same_file() {
        let q = Queue::new().await;
        let upload = q.push("a.txt", Operation::Upload, 1).await;
        let other = q.push("b.txt", Operation::Upload, 2).await;
        let conn = q.db.connection();
        let item = items::get_by_relative_path(conn, q.mapping_id, "a.txt")
            .await
            .unwrap()
            .unwrap();
        let download = ops::enqueue(conn, item.id, Operation::Download, None, 5)
            .await
            .unwrap();
        assert_eq!(q.next(1).await, None);
        assert_eq!(q.next(2).await, Some(other));
        ops::delete(conn, other).await.unwrap();
        assert_eq!(q.next(5).await, Some(download));

        ops::postpone(conn, download, 9).await.unwrap();
        ops::postpone(conn, upload, 5).await.unwrap();
        assert_eq!(q.next_without(&[other], 5).await, None);
        ops::postpone(conn, upload, 5).await.unwrap();
        assert_eq!(q.next_without(&[download], 5).await, Some(upload));

        for _ in 0..MAX_ATTEMPTS {
            ops::mark_attempt(conn, download, None, PARKED_FOREVER)
                .await
                .unwrap();
        }
        assert_eq!(q.next(5).await, Some(upload));
    }

    /// `a.txt`, last synced as `synced`, for which `theirs` was just received from Drive.
    struct Received {
        q: Queue,
        root: tempfile::TempDir,
        item: items::ItemId,
        gate: Mutex<()>,
    }

    impl Received {
        async fn new(on_disk: Option<&str>, synced: Option<&str>) -> Self {
            let q = Queue::new().await;
            let conn = q.db.connection();
            q.push("a.txt", Operation::Download, 2).await;
            let row = items::get_by_relative_path(conn, q.mapping_id, "a.txt");
            let item = row.await.unwrap().unwrap().id;
            let md5 = synced.map(md5_of);
            items::update_fingerprint(conn, item, Some(2), md5.as_deref(), 1)
                .await
                .unwrap();
            let root = tempfile::tempdir().unwrap();
            if let Some(content) = on_disk {
                std::fs::write(root.path().join("a.txt"), content).unwrap();
            }
            Self {
                q,
                root,
                item,
                gate: Mutex::new(()),
            }
        }

        async fn place(&self) {
            self.try_place().await.unwrap();
            let conn = self.q.db.connection();
            let item = items::get_by_id(conn, self.item).await.unwrap().unwrap();
            assert_eq!(item.md5, Some(md5_of("theirs")));
            assert_eq!(item.state, items::ItemState::Synced);
        }

        async fn try_place(&self) -> Result<()> {
            let conn = self.q.db.connection();
            let op = ops::next_due(conn, 2).await.unwrap().unwrap();
            let path = staging::stage_path(self.root.path(), "op").unwrap();
            std::fs::write(&path, b"theirs").unwrap();
            let version = Staged::new(path).await.unwrap();
            place(
                &self.q.db,
                &self.gate,
                self.root.path(),
                SymlinkPolicy::Skip,
                &op,
                "a.txt",
                &version,
            )
            .await
        }

        async fn sql(&self, sql: String) {
            let conn = self.q.db.connection();
            conn.call(move |c| Ok(c.execute_batch(&sql)?))
                .await
                .unwrap();
        }

        /// Record a conflict of the file with `copy`, without renaming anything.
        async fn record_conflict(&self, copy: &str) {
            conflicts::insert(self.q.db.connection(), self.item, "a.txt", copy, 1)
                .await
                .unwrap();
        }

        /// The copies of the open conflicts of the file.
        async fn copies(&self) -> Vec<String> {
            conflicts::list_unresolved(self.q.db.connection())
                .await
                .unwrap()
                .into_iter()
                .map(|c| {
                    assert_eq!(c.original_relative_path, "a.txt");
                    c.conflict_relative_path
                })
                .collect()
        }

        /// The files, those of a conflict under the name `<stem>.conflict`.
        fn files(&self) -> Vec<(String, String)> {
            let mut files: Vec<_> = std::fs::read_dir(self.root.path())
                .unwrap()
                .flatten()
                .filter(|e| e.path().is_file())
                .map(|e| {
                    let name = e.file_name().into_string().unwrap();
                    let name = match name.split_once("-20") {
                        Some((copy, _)) => copy.to_owned(),
                        None => name,
                    };
                    (name, std::fs::read_to_string(e.path()).unwrap())
                })
                .collect();
            files.sort();
            files
        }

        async fn is_queued(&self, op: Operation) -> bool {
            let conn = self.q.db.connection();
            ops::is_queued(conn, self.item, op).await.unwrap()
        }
    }

    fn md5_of(content: &str) -> String {
        use md5::Digest;
        hex::encode(md5::Md5::digest(content))
    }

    fn named(files: &[(&str, &str)]) -> Vec<(String, String)> {
        files
            .iter()
            .map(|(name, content)| ((*name).to_owned(), (*content).to_owned()))
            .collect()
    }

    const THEIRS: &[(&str, &str)] = &[("a.txt", "theirs")];
    const BOTH: &[(&str, &str)] = &[("a.conflict", "mine"), ("a.txt", "theirs")];

    #[tokio::test]
    async fn what_is_received_is_compared_with_the_file_and_the_last_version_synced() {
        for (on_disk, synced, files) in [
            (None, Some("v0"), THEIRS),
            (Some("v0"), Some("v0"), THEIRS),
            (Some("theirs"), Some("v0"), THEIRS),
            (Some("mine"), Some("v0"), BOTH),
            (Some("mine"), None, BOTH),
        ] {
            let r = Received::new(on_disk, synced).await;
            r.place().await;
            assert_eq!(r.files(), named(files), "{on_disk:?} {synced:?}");
            assert!(!r.is_queued(Operation::Upload).await);
        }
    }

    impl Received {
        /// Read from Drive the change to `theirs`.
        async fn read_change(&self) -> Result<()> {
            let change = RemoteChange {
                file_id: "a.txt".into(),
                removed: false,
                file: Some(crate::drive::changes::FileSnapshot {
                    id: "a.txt".into(),
                    name: "a.txt".into(),
                    mime_type: "text/plain".into(),
                    size: Some(6),
                    md5: Some(md5_of("theirs")),
                    parents: vec!["root".into()],
                    trashed: false,
                }),
                relative_path: Some("a.txt".into()),
                folders: Vec::new(),
            };
            let (db, root, in_flight) = (&self.q.db, self.root.path(), InFlightOps::new());
            continuous::apply_remote(change, db, self.q.mapping_id, root, &in_flight).await
        }

        /// What a start does before anything runs, the change being read again.
        async fn restart(&self) {
            let (db, root) = (&self.q.db, self.root.path());
            let policy = SymlinkPolicy::Skip;
            crate::reconcile::startup_local_scan(db, self.q.mapping_id, root, &[], policy)
                .await
                .unwrap();
            self.read_change().await.unwrap();
        }

        /// Have only the downloads be due.
        async fn hold_the_rest(&self) {
            self.sql(
                "UPDATE pending_operation SET next_attempt_at = 9 * (op != 'download')".into(),
            )
            .await;
        }

        /// Run the downloads queued, until there is none.
        async fn place_all(&self) {
            while self.is_queued(Operation::Download).await {
                self.hold_the_rest().await;
                let op = ops::next_due(self.q.db.connection(), 2).await.unwrap();
                self.place().await;
                let id = op.unwrap().id.0;
                self.sql(format!("DELETE FROM pending_operation WHERE id = {id}"))
                    .await;
            }
        }

        async fn assert_one_conflict(&self, step: &str) {
            assert_eq!(self.files(), named(BOTH), "{step}");
            let copies = self.copies().await;
            let [copy] = copies.as_slice() else {
                panic!("{step}: {copies:?}");
            };
            assert!(self.root.path().join(copy).exists(), "{step}");
            assert!(!self.is_queued(Operation::DeleteRemote).await, "{step}");
        }
    }

    /// The conflict is opened when the change is read, or, for a later edit, by the download.
    #[tokio::test]
    async fn a_conflict_is_open_once_whatever_step_of_its_opening_failed() {
        for is_read in [true, false] {
            for step in [
                "INSERT ON pending_operation",
                "INSERT ON conflict_record",
                "UPDATE OF md5 ON sync_item",
                "UPDATE OF state ON sync_item",
            ] {
                let r = Received::new(Some("mine"), Some("v0")).await;
                items::set_state(r.q.db.connection(), r.item, items::ItemState::PendingRemote)
                    .await
                    .unwrap();
                if is_read {
                    r.sql("DELETE FROM pending_operation".into()).await;
                }
                r.sql(format!(
                    "CREATE TRIGGER stop BEFORE {step} BEGIN SELECT RAISE(ABORT, 'stopped'); END"
                ))
                .await;
                let mut has_failed = is_read && r.read_change().await.is_err();
                if r.is_queued(Operation::Download).await {
                    r.hold_the_rest().await;
                    has_failed |= r.try_place().await.is_err();
                }
                r.sql("DROP TRIGGER stop".into()).await;
                assert!(has_failed || !is_read && step.ends_with("pending_operation"));
                r.restart().await;
                r.place_all().await;
                r.assert_one_conflict(step).await;
            }
        }
    }

    /// As when the daemon is killed right after each step, before the download runs.
    #[tokio::test]
    async fn a_change_read_again_after_a_stop_opens_one_conflict() {
        for step in ["queued", "recorded", "renamed"] {
            let r = Received::new(Some("mine"), Some("v0")).await;
            if step != "queued" {
                r.record_conflict(COPY).await;
            }
            if step == "renamed" {
                let path = |name: &str| r.root.path().join(name);
                std::fs::rename(path("a.txt"), path(COPY)).unwrap();
            }
            r.restart().await;
            assert_eq!(r.copies().await.len(), 1, "{step}");
            r.place_all().await;
            r.assert_one_conflict(step).await;
        }
    }

    const COPY: &str = "a.conflict-20260101T000000Z.txt";

    /// As when the daemon is killed between the two.
    #[tokio::test]
    async fn a_conflict_recorded_without_the_rename_of_the_file_is_replaced_or_dropped() {
        for (on_disk, synced, files) in [
            (Some("mine"), "v0", BOTH),
            (Some("v0"), "v0", THEIRS),
            (Some("theirs"), "v0", THEIRS),
            (Some("mine"), "theirs", &[("a.txt", "mine")]),
            (None, "v0", THEIRS),
        ] {
            let r = Received::new(on_disk, Some(synced)).await;
            r.record_conflict(COPY).await;
            r.place().await;
            assert_eq!(r.files(), named(files), "{on_disk:?} {synced}");
            let copies = r.copies().await;
            assert_eq!(copies.len(), files.len() - 1, "{on_disk:?} {synced}");
            assert!(!copies.contains(&COPY.to_owned()));
        }
    }

    /// The rename of the second copy is not seen yet.
    #[tokio::test]
    async fn the_conflicts_whose_copy_was_made_stay_open() {
        let r = Received::new(Some("mine"), Some("v0")).await;
        r.record_conflict(COPY).await;
        std::fs::write(r.root.path().join(COPY), "mine first").unwrap();
        r.record_conflict("renamed.txt").await;
        r.q.push("renamed.txt", Operation::Upload, 9).await;
        r.place().await;
        let copies = r.copies().await;
        assert_eq!(copies.len(), 3);
        assert_eq!(copies[..2], [COPY, "renamed.txt"]);
    }

    #[tokio::test]
    async fn a_file_is_not_taken_for_the_folder_to_create_at_its_path() {
        let r = Received::new(None, None).await;
        let new = new_folder(&r, "d").await;
        std::fs::write(r.root.path().join("d"), "mine").unwrap();
        create_dir_local(&r.q.db, &r.gate, r.root.path(), SymlinkPolicy::Skip, &new)
            .await
            .unwrap_err();
        let item = items::get_by_id(r.q.db.connection(), new.sync_item_id).await;
        assert_ne!(item.unwrap().unwrap().state, items::ItemState::Synced);
    }

    /// Without its content or its name on the disk, a file recorded as synced would pass for an
    /// edit or a deletion after a power loss.
    #[tokio::test]
    async fn what_is_received_is_on_the_disk_before_it_is_recorded() {
        for (path, folders) in [("a.txt", vec![""]), ("d/a.txt", vec!["", "d"])] {
            let r = Received::new(None, None).await;
            r.sql(format!("UPDATE sync_item SET relative_path = '{path}'"))
                .await;
            r.sql(
                "CREATE TRIGGER stop BEFORE UPDATE ON sync_item
                 BEGIN SELECT RAISE(ABORT, 'stopped'); END"
                    .to_owned(),
            )
            .await;
            let error = r.try_place().await.unwrap_err().to_string();
            assert!(error.contains("stopped"), "{error}");
            let mut expected = vec![".air-drive-partial/op"];
            expected.extend(folders);
            assert_eq!(synced_in(r.root.path()), expected);
        }
    }

    /// Neither what was sent nor what was recorded is then replaced by what is left of the file
    /// after a power loss.
    #[tokio::test]
    async fn a_file_is_on_the_disk_before_it_is_sent() {
        for is_new in [false, true] {
            let d = Dispatch::new(200, |_| Err(Error::Mapping("not sent".into()))).await;
            std::fs::create_dir(d.root.path().join("d")).unwrap();
            d.push("d/a.txt", Operation::Upload).await;
            if is_new {
                let [op] = d.queued().await.try_into().unwrap();
                d.q.push("d/", Operation::Upload, PARKED_FOREVER).await;
                let conn = d.q.db.connection();
                items::detach_remote(conn, op.sync_item_id).await.unwrap();
            }
            d.hold_retries().await;
            d.run_until(async || d.nothing_is_due().await).await;
            assert_eq!(d.engine.calls(), 1);
            assert_eq!(synced_in(d.root.path()), ["d/a.txt", "d", ""], "{is_new}");
        }
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_synced_to_the_disk_is_sent() {
        let d = Dispatch::new(200, |_| Ok(())).await;
        d.push("a.txt", Operation::Upload).await;
        fail_to_sync(&d.root.path().join("a.txt"));
        d.run_until(async || d.queued().await.is_empty()).await;
        assert_eq!(d.engine.calls(), 1);
        let row = items::get_by_relative_path(d.q.db.connection(), d.q.mapping_id, "a.txt");
        assert_eq!(row.await.unwrap().unwrap().md5, Some(md5_of("content")));
    }

    #[tokio::test]
    async fn an_edit_sent_in_place_of_what_was_hashed_is_synced_before_it_is_recorded() {
        for (stored, synced) in [
            (None, vec![]),
            (Some("mine"), vec![]),
            (Some("edit"), vec!["a.txt", "", "a.txt and its filesystem"]),
        ] {
            let r = Received::new(None, None).await;
            r.sql(
                "CREATE TRIGGER stop BEFORE UPDATE ON sync_item
                 BEGIN SELECT RAISE(ABORT, 'stopped'); END"
                    .to_owned(),
            )
            .await;
            let on_drive = RemoteFile {
                id: "a".into(),
                mime: String::new(),
                size: 4,
                md5: stored.map(md5_of),
            };
            let (root, mine) = (r.root.path(), md5_of("mine"));
            std::fs::write(root.join("a.txt"), "mine").unwrap();
            let local = staging::sync_in_place(&root.join("a.txt"), root).await;
            let recorded = record_uploaded(&r.q.db, &local, r.item, on_drive, (4, &mine));
            recorded.await.unwrap_err();
            assert_eq!(synced_in(root)[2..], synced);
        }
    }

    #[tokio::test]
    async fn an_edit_that_cannot_be_synced_or_is_deleted_is_recorded() {
        for is_deleted in [false, true] {
            let r = Received::new(Some("mine"), None).await;
            let local = r.root.path().join("a.txt");
            let in_place = staging::sync_in_place(&local, r.root.path()).await;
            if is_deleted {
                std::fs::remove_file(&local).unwrap();
            } else {
                fail_to_sync(&with_filesystem(&local));
            }
            let on_drive = RemoteFile {
                id: "a".into(),
                mime: String::new(),
                size: 4,
                md5: Some(md5_of("edit")),
            };
            let mine = md5_of("mine");
            record_uploaded(&r.q.db, &in_place, r.item, on_drive, (4, &mine))
                .await
                .unwrap();
            let row = items::get_by_id(r.q.db.connection(), r.item).await;
            assert_eq!(row.unwrap().unwrap().md5, Some(md5_of("edit")));
        }
    }

    #[tokio::test]
    async fn a_file_that_has_the_content_received_is_on_the_disk_before_it_is_recorded() {
        let r = Received::new(Some("theirs"), Some("v0")).await;
        r.sql(
            "CREATE TRIGGER stop BEFORE UPDATE ON sync_item
             BEGIN SELECT RAISE(ABORT, 'stopped'); END"
                .to_owned(),
        )
        .await;
        let expected = [".air-drive-partial/op", "a.txt", ""];
        let busy = r.gate.lock().await;
        let placing = tokio::time::timeout(Duration::from_secs(1), r.try_place());
        placing.await.unwrap_err();
        assert_eq!(synced_in(r.root.path()), expected);
        drop(busy);
        r.try_place().await.unwrap_err();
        assert_eq!(synced_in(r.root.path()), [expected, expected].concat());
    }

    /// It would otherwise come back after a power loss, and be uploaded as a new one.
    #[tokio::test]
    async fn what_is_deleted_is_off_the_disk_before_its_row_is_settled() {
        // The folder of the last one is gone too.
        for (path, synced) in [
            ("a.txt", vec![""]),
            ("d/", vec![""]),
            ("gone/a.txt", vec!["gone", ""]),
        ] {
            for tombstone in [false, true] {
                let d = Dispatch::new(200, |_| Ok(())).await;
                if path.starts_with("gone/") {
                    d.q.push(path, Operation::DeleteLocal, 1).await;
                } else {
                    d.push(path, Operation::DeleteLocal).await;
                }
                let payload = ops::encode_payload(&ops::DeleteLocalPayload { tombstone });
                d.set("payload", payload).await;
                let stop = "CREATE TRIGGER no_deletion BEFORE DELETE ON sync_item
                            BEGIN SELECT RAISE(ABORT, 'stopped'); END;
                            CREATE TRIGGER no_update BEFORE UPDATE ON sync_item
                            BEGIN SELECT RAISE(ABORT, 'stopped'); END;";
                let conn = d.q.db.connection();
                conn.call(move |c| Ok(c.execute_batch(stop)?))
                    .await
                    .unwrap();
                d.hold_retries().await;
                d.run_until(async || d.nothing_is_due().await).await;
                let [op] = d.queued().await.try_into().unwrap();
                assert!(op.last_error.unwrap().contains("stopped"));
                assert_eq!(synced_in(d.root.path()), synced, "{path} {tombstone}");
            }
        }
    }

    #[tokio::test]
    async fn what_the_user_deleted_is_off_the_disk_before_its_row_is_dropped() {
        for is_on_drive in [true, false] {
            let d = Dispatch::new(200, |_| Ok(())).await;
            std::fs::create_dir(d.root.path().join("d")).unwrap();
            d.q.push("d/a.txt", Operation::DeleteRemote, 1).await;
            let conn = d.q.db.connection();
            if !is_on_drive {
                let [op] = d.queued().await.try_into().unwrap();
                items::detach_remote(conn, op.sync_item_id).await.unwrap();
            }
            let stop = "CREATE TRIGGER stop BEFORE DELETE ON sync_item
                        BEGIN SELECT RAISE(ABORT, 'stopped'); END";
            conn.call(move |c| Ok(c.execute_batch(stop)?))
                .await
                .unwrap();
            d.hold_retries().await;
            d.run_until(async || d.nothing_is_due().await).await;
            let [op] = d.queued().await.try_into().unwrap();
            assert!(op.last_error.unwrap().contains("stopped"));
            assert_eq!(synced_in(d.root.path()), ["d", ""], "{is_on_drive}");
        }
    }

    #[tokio::test]
    async fn what_was_erased_from_a_folder_is_off_the_disk_before_it_is_settled() {
        let r = Received::new(None, None).await;
        r.sql("UPDATE sync_item SET relative_path = 'd/e/a.txt'".to_owned())
            .await;
        r.q.push("d/", Operation::DeleteLocal, 9).await;
        std::fs::create_dir_all(r.root.path().join("d/e")).unwrap();
        let conn = r.q.db.connection();
        let folder = items::get_by_relative_path(conn, r.q.mapping_id, "d").await;
        settle_erased_below(&r.q.db, r.root.path(), &folder.unwrap().unwrap(), true)
            .await
            .unwrap();
        let erased = items::get_by_id(conn, r.item).await.unwrap().unwrap();
        assert!(erased.trashed_at.is_some());
        assert_eq!(synced_in(r.root.path()), ["d/e", "d", ""]);
    }

    #[tokio::test]
    async fn a_download_that_cannot_be_on_the_disk_is_tried_again() {
        let d = Dispatch::new(200, |_| Ok(())).await;
        d.push("a.txt", Operation::Download).await;
        d.hold_retries().await;
        let staged = staging::stage_path(d.root.path(), "a.txt").unwrap();
        fail_to_sync(&staged);
        d.run_until(async || d.nothing_is_due().await).await;
        let [op] = d.queued().await.try_into().unwrap();
        assert!(op.last_error.unwrap().contains("not synced"));
        assert!(!staged.exists());
        let local = std::fs::read(d.root.path().join("a.txt")).unwrap();
        assert_eq!(local, b"content");
    }

    #[tokio::test]
    async fn a_new_folder_is_on_the_disk_before_it_is_recorded() {
        let r = Received::new(None, None).await;
        let new = new_folder(&r, "d/e").await;
        r.sql(
            "CREATE TRIGGER stop BEFORE UPDATE OF state ON sync_item
             BEGIN SELECT RAISE(ABORT, 'stopped'); END"
                .to_owned(),
        )
        .await;
        let root = r.root.path();
        create_dir_local(&r.q.db, &r.gate, root, SymlinkPolicy::Skip, &new)
            .await
            .unwrap_err();
        assert_eq!(synced_in(root), ["", "d"]);
    }

    /// The download was queued for a version that Drive does not have any more.
    #[tokio::test]
    async fn an_edit_of_the_version_received_is_not_a_conflict() {
        let r = Received::new(Some("mine"), Some("theirs")).await;
        r.place().await;
        assert_eq!(r.files(), named(&[("a.txt", "mine")]));
        assert!(r.is_queued(Operation::Upload).await);
    }

    #[tokio::test]
    async fn a_file_created_where_a_new_drive_file_goes_is_not_an_edit_of_it() {
        let r = Received::new(Some("mine"), Some("theirs")).await;
        items::set_state(r.q.db.connection(), r.item, items::ItemState::PendingLocal)
            .await
            .unwrap();
        r.place().await;
        assert_eq!(r.files(), named(BOTH));
    }

    #[tokio::test]
    async fn a_download_drops_the_older_ones_of_the_same_file() {
        let r = Received::new(Some("v0"), Some("v0")).await;
        let conn = r.q.db.connection();
        let older = ops::next_due(conn, 2).await.unwrap().unwrap().id;
        for at in [1, 3] {
            ops::enqueue(conn, r.item, Operation::Download, None, at)
                .await
                .unwrap();
        }
        r.place().await;
        assert!(!ops::exists(conn, older).await.unwrap());
        assert!(ops::next_due(conn, 3).await.unwrap().is_some());
    }

    /// Place what was received, `change` being made once the file was compared.
    async fn place_while(r: &Received, change: impl AsyncFnOnce()) {
        let held = r.gate.lock().await;
        let change = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            change().await;
            drop(held);
        };
        tokio::join!(r.place(), change);
    }

    /// As a program does that hides its writes to an encrypted container.
    #[tokio::test]
    async fn an_edit_that_keeps_the_size_and_the_date_of_the_file_is_seen() {
        let r = Received::new(Some("v0"), Some("v0")).await;
        place_while(&r, async || {
            let path = r.root.path().join("a.txt");
            let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
            let mut file = std::fs::File::options().write(true).open(&path).unwrap();
            std::io::Write::write_all(&mut file, b"v9").unwrap();
            file.set_modified(modified).unwrap();
        })
        .await;
        let files = [("a.conflict", "v9"), ("a.txt", "theirs")];
        assert_eq!(r.files(), named(&files));
    }

    #[tokio::test]
    async fn another_file_that_took_the_name_meanwhile_is_left_alone() {
        let r = Received::new(Some("mine"), Some("v0")).await;
        place_while(&r, async || {
            let path = |name: &str| r.root.path().join(name);
            std::fs::rename(path("a.txt"), path("b.txt")).unwrap();
            renames::follow_local(r.q.db.connection(), r.item, "b.txt", 2)
                .await
                .unwrap();
            std::fs::write(path("a.txt"), "other").unwrap();
        })
        .await;
        let files = [
            ("a.txt", "other"),
            ("b.conflict", "mine"),
            ("b.txt", "theirs"),
        ];
        assert_eq!(r.files(), named(&files));
    }

    /// The rows follow the rename before or after the file is looked at again.
    #[tokio::test]
    async fn a_folder_renamed_meanwhile_is_not_created_again_for_a_new_file() {
        for is_seen_first in [true, false] {
            let r = Received::new(None, None).await;
            let conn = r.q.db.connection();
            r.q.push("d/", Operation::Upload, 9).await;
            items::set_relative_path(conn, r.item, "d/a.txt")
                .await
                .unwrap();
            items::set_state(conn, r.item, items::ItemState::PendingLocal)
                .await
                .unwrap();
            let path = |name: &str| r.root.path().join(name);
            std::fs::create_dir(path("d")).unwrap();
            let held = r.gate.lock().await;
            let rename = async {
                let wait = || tokio::time::sleep(Duration::from_millis(300));
                wait().await;
                std::fs::rename(path("d"), path("e")).unwrap();
                let held = is_seen_first.then_some(held);
                if held.is_none() {
                    wait().await;
                }
                let folder = items::get_by_relative_path(conn, r.q.mapping_id, "d");
                let folder = folder.await.unwrap().unwrap();
                renames::follow_local(conn, folder.id, "e", 2)
                    .await
                    .unwrap();
                drop(held);
            };
            tokio::join!(r.place(), rename);
            assert_eq!(std::fs::read(path("e/a.txt")).unwrap(), b"theirs");
            assert!(!path("d").exists());
        }
    }

    #[tokio::test]
    async fn only_a_missing_folder_is_given_the_time_of_a_move_out() {
        let q = Queue::new().await;
        for path in ["d/", "d/a.txt", "k/", "k/b.txt"] {
            q.push(path, Operation::Upload, 9).await;
        }
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("k")).unwrap();
        for (path, expected) in [
            ("d/a.txt", MOVE_OUT_SEEN_WITHIN),
            ("k/b.txt", RENAME_SEEN_WITHIN),
        ] {
            let item = items::get_by_relative_path(q.db.connection(), q.mapping_id, path);
            let item = item.await.unwrap().unwrap();
            let within = seen_within(&q.db, root.path(), &item).await.unwrap();
            assert_eq!(within, expected, "{path}");
        }
    }

    /// `d`, with `a.txt` and `b.txt`, moved out of the synced folder. It takes more than a
    /// second to be reported.
    async fn moved_out(r: &Received) -> items::ItemId {
        let conn = r.q.db.connection();
        for path in ["d/", "d/b.txt"] {
            let op = r.q.push(path, Operation::Upload, 9).await;
            ops::delete(conn, op).await.unwrap();
        }
        items::set_relative_path(conn, r.item, "d/a.txt")
            .await
            .unwrap();
        item_at(r, "d").await.id
    }

    async fn item_at(r: &Received, path: &str) -> items::SyncItem {
        let item = items::get_by_relative_path(r.q.db.connection(), r.q.mapping_id, path);
        item.await.unwrap().unwrap()
    }

    async fn report_the_move_out(r: &Received, folder: items::ItemId) {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let conn = r.q.db.connection();
        ops::enqueue(conn, folder, Operation::DeleteRemote, None, 9)
            .await
            .unwrap();
    }

    /// The folder comes back with what is written only.
    async fn assert_rest_is_deleted(r: &Received, folder: items::ItemId) {
        let conn = r.q.db.connection();
        let is_deleted = async |id| ops::is_queued(conn, id, Operation::DeleteRemote).await;
        assert!(!is_deleted(folder).await.unwrap());
        assert!(is_deleted(item_at(r, "d/b.txt").await.id).await.unwrap());
    }

    #[tokio::test]
    async fn a_file_waits_for_the_move_out_of_its_folder_to_be_reported() {
        let r = Received::new(None, Some("v0")).await;
        let folder = moved_out(&r).await;
        tokio::join!(r.place(), report_the_move_out(&r, folder));
        assert!(r.root.path().join("d/a.txt").exists());
        assert_rest_is_deleted(&r, folder).await;
    }

    #[tokio::test]
    async fn a_new_folder_waits_for_the_move_out_of_the_one_above_to_be_reported() {
        let r = Received::new(None, Some("v0")).await;
        let folder = moved_out(&r).await;
        let new = new_folder(&r, "d/more").await;
        tokio::join!(
            async {
                create_dir_local(&r.q.db, &r.gate, r.root.path(), SymlinkPolicy::Skip, &new)
                    .await
                    .unwrap();
            },
            report_the_move_out(&r, folder)
        );
        assert!(r.root.path().join("d/more").exists());
        assert_rest_is_deleted(&r, folder).await;
    }

    /// The rows follow a rename while an operation waits for the gate.
    #[tokio::test]
    async fn the_folder_of_an_operation_is_looked_up_once_the_rows_are_still() {
        let r = Received::new(None, Some("v0")).await;
        let (db, root) = (&r.q.db, r.root.path());
        let folder = moved_out(&r).await;
        std::fs::create_dir(root.join("d")).unwrap();
        let new = new_folder(&r, "d/more").await;
        let deletion = PendingOperation {
            sync_item_id: folder,
            ..new.clone()
        };
        let held = r.gate.lock().await;
        let rename = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            std::fs::rename(root.join("d"), root.join("e")).unwrap();
            renames::follow_local(db.connection(), folder, "e", 2)
                .await
                .unwrap();
            drop(held);
        };
        let (created, kept, ()) = tokio::join!(
            create_dir_local(db, &r.gate, root, SymlinkPolicy::Skip, &new),
            keep_for_downloads(db, &r.gate, root, &deletion),
            rename
        );
        created.unwrap();
        assert!(kept.unwrap());
        assert!(root.join("e/more").exists());
        assert!(!root.join("d").exists());
    }

    async fn new_folder(r: &Received, path: &str) -> PendingOperation {
        let op =
            r.q.push(&format!("{path}/"), Operation::CreateDirLocal, 9)
                .await;
        let conn = r.q.db.connection();
        let id = item_at(r, path).await.id;
        items::set_state(conn, id, items::ItemState::PendingLocal)
            .await
            .unwrap();
        let queued = ops::all(conn).await.unwrap();
        queued.into_iter().find(|queued| queued.id == op).unwrap()
    }

    #[tokio::test]
    async fn a_file_that_changes_while_it_is_compared_is_compared_again() {
        for (on_disk, change, files) in [
            (Some("v0"), Some("mine"), BOTH),
            (None, Some("mine"), BOTH),
            (Some("mine"), None, THEIRS),
        ] {
            let r = Received::new(on_disk, Some("v0")).await;
            place_while(&r, async || {
                let path = r.root.path().join("a.txt");
                match change {
                    Some(content) => std::fs::write(path, content).unwrap(),
                    None => std::fs::remove_file(path).unwrap(),
                }
            })
            .await;
            assert_eq!(r.files(), named(files), "{on_disk:?} {change:?}");
        }
    }

    #[tokio::test]
    async fn an_item_renamed_on_drive_goes_into_its_folder_wherever_it_is() {
        let q = Queue::new().await;
        q.push("d/", Operation::Upload, 1).await;
        let conn = q.db.connection();
        items::rename_subtree(conn, q.mapping_id, "d", "k/e")
            .await
            .unwrap();
        for (folder_id, expected) in [
            (Some("d"), "k/e/a.txt"),
            (Some("not known yet"), "d/a.txt"),
            (None, "d/a.txt"),
        ] {
            let payload = ops::RenamePayload {
                new_relative_path: "d/a.txt".to_owned(),
                folder_id: folder_id.map(str::to_owned),
                begun: false,
            };
            assert_eq!(
                clashes::path_on_disk(q.db.connection(), payload)
                    .await
                    .unwrap(),
                expected
            );
        }
    }

    /// The doc is renamed on Drive to the name of a link while its shortcut waits for the rows.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_shortcut_is_not_written_through_a_link_when_its_row_changes_meanwhile() {
        let r = Received::new(None, None).await;
        let (conn, root) = (r.q.db.connection(), r.root.path());
        r.q.push("a.gdoc", Operation::WriteShortcut, 1).await;
        let op = ops::next_due(conn, 1).await.unwrap().unwrap();
        std::fs::write(root.join("target"), "private").unwrap();
        std::os::unix::fs::symlink(root.join("target"), root.join("b.gdoc")).unwrap();
        let rows = r.gate.lock().await;
        let write = write_shortcut(&r.q.db, &r.gate, root, SymlinkPolicy::Skip, &op, "doc");
        let rename = async {
            tokio::task::yield_now().await;
            items::set_relative_path(conn, op.sync_item_id, "b.gdoc")
                .await
                .unwrap();
            drop(rows);
        };
        let (written, ()) = tokio::join!(write, rename);
        written.unwrap();
        let read = |path: &str| std::fs::read_to_string(root.join(path)).unwrap();
        assert!(!root.join("b.gdoc").is_symlink());
        assert_eq!(read("b.gdoc"), "doc");
        assert_eq!(read("target"), "private");
        assert!(!root.join("a.gdoc").exists());
    }

    /// Rename `d/a.txt` to `f/b.txt`, both folders being known, with only `on_disk` there.
    async fn rename_with_on_disk(on_disk: &[&str], is_settling: bool) -> (bool, Vec<String>) {
        let q = Queue::new().await;
        for path in ["d/", "d/a.txt", "f/"] {
            q.push(path, Operation::Upload, 1).await;
        }
        let root = tempfile::tempdir().unwrap();
        for path in on_disk {
            let path = root.path().join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, b"").unwrap();
        }
        let item = items::get_by_relative_path(q.db.connection(), q.mapping_id, "d/a.txt")
            .await
            .unwrap()
            .unwrap();
        let renamed = rename_on_disk(
            &q.db,
            root.path(),
            SymlinkPolicy::Skip,
            &item,
            "f/b.txt",
            is_settling,
        )
        .await;
        let mut left = Vec::new();
        for folder in std::fs::read_dir(root.path()).unwrap() {
            for file in std::fs::read_dir(folder.unwrap().path()).unwrap() {
                let path = file.unwrap().path();
                left.push(
                    path.strip_prefix(root.path())
                        .unwrap()
                        .display()
                        .to_string(),
                );
            }
        }
        left.sort();
        (renamed.is_ok(), left)
    }

    #[tokio::test]
    async fn a_local_rename_waits_for_a_folder_that_was_just_renamed() {
        for (on_disk, is_settling, expected) in [
            (["d/a.txt", "f/x"], true, (true, ["f/b.txt", "f/x"])),
            (["e/a.txt", "f/x"], true, (false, ["e/a.txt", "f/x"])),
            (["e/a.txt", "f/x"], false, (true, ["e/a.txt", "f/x"])),
            (["d/a.txt", "g/x"], true, (false, ["d/a.txt", "g/x"])),
            (["d/a.txt", "g/x"], false, (true, ["f/b.txt", "g/x"])),
            (["f/b.txt", "f/x"], true, (true, ["f/b.txt", "f/x"])),
        ] {
            let (done, left) = rename_with_on_disk(&on_disk, is_settling).await;
            assert_eq!(
                (done, left),
                (expected.0, expected.1.map(str::to_owned).to_vec())
            );
        }
    }

    /// The state tells that the rename has begun, then the disk has it, then the rows.
    #[tokio::test]
    async fn each_side_of_a_rename_made_on_drive_is_on_the_disk_before_the_next_one() {
        for (stop, is_renamed) in [
            ("BEFORE UPDATE OF payload ON pending_operation", false),
            ("BEFORE UPDATE OF relative_path ON sync_item", true),
        ] {
            let d = Dispatch::new(200, |_| Ok(())).await;
            let (conn, root) = (d.q.db.connection(), d.root.path());
            for path in ["d", "d/sub", "f"] {
                std::fs::create_dir(root.join(path)).unwrap();
            }
            d.push("d/sub/a.txt", Operation::RenameLocal).await;
            let payload = ops::encode_payload(&ops::RenamePayload {
                new_relative_path: "f/b.txt".to_owned(),
                folder_id: None,
                begun: false,
            });
            d.set("payload", payload).await;
            let sql =
                format!("CREATE TRIGGER stop {stop} BEGIN SELECT RAISE(ABORT, 'stopped'); END");
            conn.call(move |c| Ok(c.execute_batch(&sql)?))
                .await
                .unwrap();
            d.hold_retries().await;
            d.run_until(async || d.nothing_is_due().await).await;
            let [op] = d.queued().await.try_into().unwrap();
            assert!(op.last_error.unwrap().contains("stopped"), "{stop}");
            assert_eq!(root.join("f/b.txt").exists(), is_renamed);
            let begun = ops::begun_renames(conn, d.q.mapping_id).await.unwrap();
            assert_eq!(begun.len(), usize::from(is_renamed));
            let synced = ["f", "", "d/sub", "d", ""];
            assert_eq!(synced_in(root), synced[..if is_renamed { 5 } else { 0 }]);
        }
    }

    /// `d` was synced with `d/b.txt`, then moved out and linked. What the link leads to is not
    /// in the way of a file that comes from elsewhere.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_is_not_moved_through_a_link() {
        for name in ["a.txt", "b.txt"] {
            let q = Queue::new().await;
            for path in ["d/", "d/b.txt", "a.txt"] {
                q.push(path, Operation::Upload, 1).await;
            }
            let (root, outside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let (root, outside) = (root.path(), outside.path());
            std::fs::write(outside.join("b.txt"), "private").unwrap();
            std::fs::write(root.join("a.txt"), "mine").unwrap();
            std::os::unix::fs::symlink(outside, root.join("d")).unwrap();
            let conn = q.db.connection();
            let row = async |path| items::get_by_relative_path(conn, q.mapping_id, path).await;
            let synced = row("d/b.txt").await.unwrap().unwrap().id;
            items::update_fingerprint(conn, synced, Some(7), Some("synced"), 1)
                .await
                .unwrap();
            let item = row("a.txt").await.unwrap().unwrap();
            let new_rel = format!("d/{name}");
            rename_on_disk(&q.db, root, SymlinkPolicy::Skip, &item, &new_rel, true)
                .await
                .unwrap();
            assert!(!root.join("d").is_symlink());
            let read = |path: &Path| std::fs::read_to_string(path).unwrap();
            assert_eq!(read(&root.join(new_rel)), "mine");
            assert_eq!(std::fs::read_dir(root.join("d")).unwrap().count(), 1);
            assert_eq!(read(&outside.join("b.txt")), "private");
            assert_eq!(std::fs::read_dir(outside).unwrap().count(), 1);
        }
    }

    /// A link took the place of `d/a.txt`, renamed on Drive, or of `to/a.txt`, whose folder gets the
    /// content of `d`.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_link_is_neither_renamed_nor_replaced_as_the_item_it_replaced() {
        for (link, renamed, new_rel, expected) in [
            ("d/a.txt", "d/a.txt", "b.txt", "d/a.txt"),
            ("to/a.txt", "d", "to", "to/a.conflict"),
        ] {
            let q = Queue::new().await;
            let conn = q.db.connection();
            let root = tempfile::tempdir().unwrap();
            let root = root.path();
            for path in ["d", "to"] {
                q.push(&format!("{path}/"), Operation::Upload, 1).await;
                std::fs::create_dir(root.join(path)).unwrap();
                let file = format!("{path}/a.txt");
                q.push(&file, Operation::Upload, 1).await;
                std::fs::write(root.join(&file), path).unwrap();
                let row = items::get_by_relative_path(conn, q.mapping_id, &file).await;
                let id = row.unwrap().unwrap().id;
                items::update_fingerprint(conn, id, Some(1), Some(&md5_of(path)), 1)
                    .await
                    .unwrap();
            }
            let at = root.join(link);
            std::fs::remove_file(&at).unwrap();
            std::os::unix::fs::symlink("gone", &at).unwrap();
            let item = items::get_by_relative_path(conn, q.mapping_id, renamed).await;
            let item = item.unwrap().unwrap();
            rename_on_disk(&q.db, root, SymlinkPolicy::Skip, &item, new_rel, true)
                .await
                .unwrap();

            let mut links = Vec::new();
            for folder in ["", "d", "to"] {
                for entry in std::fs::read_dir(root.join(folder))
                    .into_iter()
                    .flatten()
                    .flatten()
                {
                    if entry.path().is_symlink() {
                        let path = entry.path();
                        let path = path.strip_prefix(root).unwrap().to_str().unwrap();
                        links.push(path.split("-20").next().unwrap().to_owned());
                    }
                }
            }
            assert_eq!(links, [expected]);
            let queued = ops::all(conn).await.unwrap();
            assert!(queued.iter().all(|op| op.op != Operation::RenameRemote));
        }
    }

    /// The local file is known, or the daemon has not seen it yet.
    #[tokio::test]
    async fn a_file_that_cannot_be_downloaded_does_not_hold_its_folder() {
        for is_known in [true, false] {
            let r = Received::new(None, Some("theirs")).await;
            let (q, conn, root) = (&r.q, r.q.db.connection(), r.root.path());
            items::set_state(conn, r.item, items::ItemState::PendingLocal)
                .await
                .unwrap();
            for folder in ["d", "e"] {
                q.push(&format!("{folder}/"), Operation::CreateDirLocal, 9)
                    .await;
                std::fs::create_dir(root.join(folder)).unwrap();
            }
            items::set_relative_path(conn, r.item, "d/a.txt")
                .await
                .unwrap();
            std::fs::write(root.join("e/a.txt"), "mine").unwrap();
            if is_known {
                q.push("e/a.txt", Operation::Upload, 9).await;
            }

            let folder = items::get_by_relative_path(conn, q.mapping_id, "d").await;
            let folder = folder.unwrap().unwrap();
            rename_on_disk(&q.db, root, SymlinkPolicy::Skip, &folder, "e", true)
                .await
                .unwrap();
            items::rename_subtree(conn, q.mapping_id, "d", "e")
                .await
                .unwrap();
            assert!(!root.join("d").exists());
            assert_eq!(root.join("e/a.txt").exists(), !is_known);

            r.place().await;
            let open = conflicts::list_unresolved(conn).await.unwrap();
            let [conflict] = &open[..] else {
                panic!("{open:?}");
            };
            assert_eq!(conflict.original_relative_path, "e/a.txt");
            let read = |path: &str| std::fs::read_to_string(root.join(path)).unwrap();
            assert_eq!(read("e/a.txt"), "theirs");
            assert_eq!(read(&conflict.conflict_relative_path), "mine");
        }
    }

    #[test]
    fn split_parent_works() {
        assert_eq!(split_parent("a.txt"), ("", "a.txt"));
        assert_eq!(split_parent("dir/a.txt"), ("dir", "a.txt"));
        assert_eq!(split_parent("a/b/c.txt"), ("a/b", "c.txt"));
    }
}
