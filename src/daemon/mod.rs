//! Daemon orchestration: event loop, single-instance lock, control socket, shutdown.
//!
//! The [`run`] entry point ties together the watcher, the change poller,
//! the reconciler, and the op dispatcher behind a single
//! [`tokio_util::sync::CancellationToken`]. SIGTERM / SIGINT both flip the
//! token, the loops drain whatever's in flight, and the function returns
//! cleanly. Tests use this to validate the continuous-sync user story.

pub mod file_status;
pub mod in_flight;
pub mod lock;
mod moves;
pub mod pause;
mod rescan;
pub mod runtime;

use std::collections::BTreeSet;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use globset::GlobSet;
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::daemon::in_flight::InFlightOps;
use crate::daemon::pause::{PauseState, run_control_server};
use crate::drive::changes::{self, RemoteBatch};
use crate::drive::http::DriveHttp;
use crate::drive::root::RemoteRoot;
use crate::engine::SyncEngine;
use crate::engine::staging;
use crate::error::Result;
use crate::reconcile::continuous;
use crate::state::Db;
use crate::state::mapping::MappingId;
use crate::watch::{self, WatchEvent, debounce};

/// Inputs the daemon needs to start.
pub struct DaemonContext {
    /// State DB handle.
    pub db: Db,
    /// Sync engine (rclone or HTTP, picked at the CLI boundary).
    pub engine: Arc<dyn SyncEngine>,
    /// Drive REST client (shared by reconciler + dispatcher).
    pub http: DriveHttp,
    /// ID of the mapping row in `folder_mapping`.
    pub mapping_id: MappingId,
    /// Absolute local watched folder.
    pub local_root: PathBuf,
    /// Drive folder that maps to `local_root`.
    pub remote_root: Arc<RemoteRoot>,
    /// Poll interval for `changes.list`, clamped to `[10, 60]` upstream.
    pub remote_poll_interval: Duration,
    /// XDG runtime dir — where the control socket (`control.sock`) lives.
    pub runtime_dir: PathBuf,
    /// File-name glob patterns the watcher ignores (from `[watch].ignore_patterns`).
    pub watch_ignore_patterns: Vec<String>,
    /// How symlinks under the watched root are handled (from `[watch].symlinks`).
    pub symlinks: crate::config::SymlinkPolicy,
    /// What happens to the local copy of something deleted on Drive (from
    /// `[sync].local_deletes`).
    pub local_deletes: crate::config::LocalDeleteMode,
}

/// How long a tombstone — a trashed file's row kept so a restore re-links instead
/// of duplicating (#8) — is retained before the start-up GC reclaims it (30 days).
const TOMBSTONE_RETENTION_SECS: i64 = 30 * 24 * 3600;

/// Run the daemon's continuous sync loop until `cancel` fires (SIGTERM/SIGINT or
/// an external trigger). Returns once every spawned task has drained.
pub async fn run(ctx: DaemonContext, cancel: CancellationToken) -> Result<()> {
    // Pre-flight: clear any stale partial downloads from a previous crash.
    staging::cleanup_orphans(&ctx.local_root)?;

    // Pre-flight: reclaim tombstones older than the retention window so the
    // sync_item table doesn't grow unbounded with long-trashed files (#8).
    let cutoff = crate::state::unix_now() - TOMBSTONE_RETENTION_SECS;
    match crate::state::items::gc_tombstones(ctx.db.connection(), cutoff).await {
        Ok(n) if n > 0 => tracing::info!(reclaimed = n, "garbage-collected expired tombstones"),
        Ok(_) => {}
        Err(e) => tracing::warn!(error = %e, "tombstone GC failed; continuing"),
    }

    // Notifier the reconciler signals on every enqueue so the dispatcher
    // wakes immediately instead of waiting POLL_INTERVAL.
    let wake = Arc::new(Notify::new());

    // Shared "operations in progress" registry. The dispatcher marks a
    // Drive file id in-flight around every engine.upload/update call; the
    // remote-side reconciler short-circuits change events for ids in the
    // registry so we never enqueue a Download for the echo of our own write.
    let in_flight = InFlightOps::new();

    // Shared pause flag, manipulated by the control-socket server, read by
    // the dispatcher loop (which sleeps cooperatively on it).
    let pause_state = PauseState::new();

    // Sync-activity signal: pulsed whenever a file's state changes (a local or
    // remote event reconciled, or an op completed). The control socket's
    // `subscribe` command forwards it so the desktop overlay refreshes emblems
    // live. Bounded; a lagging subscriber just gets a coalesced refresh.
    let (activity_tx, _) = tokio::sync::broadcast::channel::<()>(64);

    // Held while a local event or a batch of remote changes is applied, so that the
    // dispatcher sees all the operations of a batch or none, and does not settle the
    // deletion of a folder halfway through the queuing of what is back in it.
    let batch_gate = Arc::new(tokio::sync::Mutex::new(()));

    // Signalled once the events that came before a loss are applied.
    let lost = Arc::new(Notify::new());

    // The folders whose rename is applied.
    let (renamed_tx, renamed_rx) = mpsc::unbounded_channel::<PathBuf>();

    // Signalled once the events that came before a checkpoint are applied.
    let checkpoint = Arc::new(Notify::new());

    let (raw_tx, raw_rx) = mpsc::channel::<WatchEvent>(1024);
    let (debounced_tx, mut debounced_rx) = mpsc::channel::<WatchEvent>(1024);
    let (remote_tx, mut remote_rx) = mpsc::channel::<RemoteBatch>(1024);

    let disk = crate::reconcile::identity_of(&ctx.local_root)?;

    // 1. Local watcher (notify) → raw events channel.
    let ignore_matcher = Arc::new(watch::build_ignore_matcher(&ctx.watch_ignore_patterns)?);
    let (watcher, mut watcher_rx) =
        watch::Watcher::start(&ctx.local_root, ignore_matcher.clone(), ctx.symlinks)?;

    let retried =
        crate::state::ops::retry_given_up(ctx.db.connection(), crate::state::unix_now()).await?;
    if retried > 0 {
        tracing::info!(retried, "trying again the operations that were given up");
    }

    // 1b. Startup catch-up: replay any local change made while the daemon was
    //     stopped, or during the first sync (inotify wasn't running then). The
    //     watcher is already live, so no concurrent change is lost; remote-side
    //     changes are recovered separately by the change poller from the
    //     persisted cursor.
    crate::reconcile::resume_local_renames(&ctx.db, ctx.mapping_id, &ctx.local_root).await?;
    runtime::follow_interrupted_renames(&ctx.db, ctx.mapping_id, &ctx.local_root, ctx.symlinks)
        .await?;
    match crate::reconcile::startup_local_scan(
        &ctx.db,
        ctx.mapping_id,
        &ctx.local_root,
        &ctx.watch_ignore_patterns,
        ctx.symlinks,
    )
    .await
    {
        Ok(0) => {}
        Ok(n) => tracing::info!(replayed = n, "startup scan: replayed local changes"),
        Err(e) => tracing::warn!(error = %e, "startup local scan failed; continuing"),
    }
    // Before any operation runs: the scan takes what was renamed meanwhile for deleted and
    // created, until its event tells.
    catch_up(
        &ctx,
        &ignore_matcher,
        &mut watcher_rx,
        CATCH_UP_LIMIT,
        &lost,
        &cancel,
    )
    .await;

    // 2. Debounce.
    let raw_forwarder = forward_channel(watcher_rx, raw_tx, cancel.clone());
    let debounce_task = tokio::spawn(debounce::run(
        raw_rx,
        debounced_tx,
        debounce::DEFAULT_WINDOW,
    ));

    // 3. Reconcile local events.
    let reconcile_local_task = {
        let db = ctx.db.clone();
        let local_root = ctx.local_root.clone();
        let mapping_id = ctx.mapping_id;
        let ignore = ignore_matcher.clone();
        let symlinks = ctx.symlinks;
        let wake_local = wake.clone();
        let cancel_local = cancel.clone();
        let activity_local = activity_tx.clone();
        let batch_gate_local = batch_gate.clone();
        let lost_local = lost.clone();
        let checkpoint_local = checkpoint.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = cancel_local.cancelled() => return,
                    maybe = debounced_rx.recv() => {
                        let Some(ev) = maybe else { return; };
                        match ev {
                            WatchEvent::Lost(_) => {
                                lost_local.notify_one();
                                continue;
                            }
                            WatchEvent::Checkpoint(_) => {
                                checkpoint_local.notify_one();
                                continue;
                            }
                            _ => {}
                        }
                        let renamed = match &ev {
                            WatchEvent::Renamed { to, .. } if to.is_dir() => Some(to.clone()),
                            _ => None,
                        };
                        let applying = batch_gate_local.lock().await;
                        let applied = continuous::apply_local(ev, &db, mapping_id, &local_root, &ignore, symlinks).await;
                        drop(applying);
                        if let Err(e) = applied {
                            tracing::warn!(error = %e, "apply_local failed");
                        } else {
                            wake_local.notify_one();
                            // A local change set an item pending → refresh emblems.
                            let _ = activity_local.send(());
                            if let Some(folder) = renamed {
                                // Refused only once the daemon stops.
                                let _ = renamed_tx.send(folder);
                            }
                        }
                    }
                }
            }
        })
    };

    // 3b. Look for what changed when events were lost, and in the folders just renamed.
    let rescan_task = {
        let rescan = rescan::Rescan {
            db: ctx.db.clone(),
            mapping_id: ctx.mapping_id,
            local_root: ctx.local_root.clone(),
            disk,
            is_loss_pending: false,
            ignore_patterns: ctx.watch_ignore_patterns.clone(),
            symlinks: ctx.symlinks,
            watcher,
            checkpoint,
            batch_gate: batch_gate.clone(),
            wake: wake.clone(),
        };
        let cancel_rescan = cancel.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = cancel_rescan.cancelled() => {}
                () = rescan.run(lost, renamed_rx) => {}
            }
        })
    };

    // 4. Drive change poller.
    let poller_task = {
        let http = ctx.http.clone();
        let db = ctx.db.clone();
        let tx = remote_tx.clone();
        let cancel_poll = cancel.clone();
        let mapping_id = ctx.mapping_id;
        let root = ctx.remote_root.clone();
        let interval = ctx.remote_poll_interval;
        tokio::spawn(async move {
            if let Err(e) =
                changes::run(http, db, mapping_id, root, tx, interval, cancel_poll).await
            {
                tracing::error!(error = %e, "change poller exited with error");
            }
        })
    };

    // 5. Reconcile remote events.
    let reconcile_remote_task = {
        let db = ctx.db.clone();
        let local_root = ctx.local_root.clone();
        let mapping_id = ctx.mapping_id;
        let wake_remote = wake.clone();
        let cancel_remote = cancel.clone();
        let in_flight_remote = in_flight.clone();
        let activity_remote = activity_tx.clone();
        let batch_gate_remote = batch_gate.clone();
        tokio::spawn(async move {
            let mut applied = continuous::Applied::default();
            loop {
                tokio::select! {
                    biased;
                    _ = cancel_remote.cancelled() => return,
                    maybe = remote_rx.recv() => {
                        let Some(batch) = maybe else { return; };
                        let applying = batch_gate_remote.lock().await;
                        let any_applied = continuous::apply_batch(batch, &mut applied, &db, mapping_id, &local_root, &in_flight_remote).await;
                        drop(applying);
                        if any_applied {
                            wake_remote.notify_one();
                            // Remote changes touched item states → refresh emblems.
                            let _ = activity_remote.send(());
                        }
                    }
                }
            }
        })
    };

    // 6. Op dispatcher.
    let dispatcher_task = {
        let db = ctx.db.clone();
        let engine = ctx.engine.clone();
        let http = ctx.http.clone();
        let local_root = ctx.local_root.clone();
        let remote_root = ctx.remote_root.clone();
        let wake_dispatch = wake.clone();
        let cancel_dispatch = cancel.clone();
        let in_flight_dispatch = in_flight.clone();
        let pause_dispatch = pause_state.clone();
        let activity_dispatch = activity_tx.clone();
        let local_deletes = ctx.local_deletes;
        let symlinks = ctx.symlinks;
        let batch_gate_dispatch = batch_gate.clone();
        tokio::spawn(async move {
            if let Err(e) = runtime::run(
                db,
                engine,
                http,
                local_root,
                remote_root,
                wake_dispatch,
                cancel_dispatch,
                in_flight_dispatch,
                pause_dispatch,
                activity_dispatch,
                local_deletes,
                ignore_matcher,
                symlinks,
                batch_gate_dispatch,
            )
            .await
            {
                tracing::error!(error = %e, "dispatcher exited with error");
            }
        })
    };

    // 6b. Control-socket server (pause / resume / status-snapshot / status-path).
    let control_task = {
        let cancel_ctl = cancel.clone();
        let state = pause_state.clone();
        let runtime_dir = ctx.runtime_dir.clone();
        let db = ctx.db.clone();
        let mapping_id = ctx.mapping_id;
        let local_root = ctx.local_root.clone();
        let activity_ctl = activity_tx.clone();
        tokio::spawn(async move {
            if let Err(e) = run_control_server(
                runtime_dir,
                state,
                db,
                mapping_id,
                local_root,
                activity_ctl,
                cancel_ctl,
            )
            .await
            {
                tracing::error!(error = %e, "control socket server exited with error");
            }
        })
    };

    // 7. Signal handler. SIGTERM and SIGINT flip the cancellation token.
    let signal_task = {
        let cancel_signal = cancel.clone();
        tokio::spawn(async move {
            wait_for_shutdown_signal().await;
            tracing::info!("shutdown signal received");
            cancel_signal.cancel();
        })
    };

    cancel.cancelled().await;
    signal_task.abort();

    // Every loop is cancel-guarded and normally returns promptly, but a task can
    // still be parked on an in-flight call (an rclone transfer, a Drive request).
    // Bound the drain so shutdown always finishes well inside systemd's stop
    // timeout. Aborting the dispatcher drops its future, which kills the rclone
    // child (`kill_on_drop`); the op stays `pending` and re-runs (idempotently)
    // next start.
    let deadline = tokio::time::Instant::now() + SHUTDOWN_GRACE;
    join_until_deadline("raw-forwarder", raw_forwarder, deadline).await;
    join_until_deadline("debouncer", debounce_task, deadline).await;
    join_until_deadline("local-reconciler", reconcile_local_task, deadline).await;
    join_until_deadline("rescan", rescan_task, deadline).await;
    join_until_deadline("change-poller", poller_task, deadline).await;
    join_until_deadline("remote-reconciler", reconcile_remote_task, deadline).await;
    join_until_deadline("dispatcher", dispatcher_task, deadline).await;
    join_until_deadline("control-socket", control_task, deadline).await;
    Ok(())
}

/// How long shutdown waits, in total, for the daemon's tasks to drain after the
/// cancellation token fires before aborting the stragglers.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(20);

async fn join_until_deadline<T>(
    name: &str,
    mut task: tokio::task::JoinHandle<T>,
    deadline: tokio::time::Instant,
) {
    if tokio::time::timeout_at(deadline, &mut task).await.is_err() {
        tracing::warn!(
            task = name,
            "task still running at shutdown deadline — aborting"
        );
        task.abort();
    }
}

/// How long the events of the start-up scan are waited for, in all, when they keep coming.
const CATCH_UP_LIMIT: Duration = Duration::from_secs(5);

/// Apply what happened during the start-up scan, up to a pause as long as the window of the
/// debouncer, then compare what was renamed, where it is now.
///
/// What is renamed again during that comparison escapes it in the same way: this goes on until
/// nothing was. `patience` only bounds the waits, as operations that run on what such a
/// comparison concluded would delete files on Drive. A loss of events is signalled to `lost`.
async fn catch_up(
    ctx: &DaemonContext,
    ignore: &GlobSet,
    rx: &mut mpsc::UnboundedReceiver<WatchEvent>,
    mut patience: Duration,
    lost: &Notify,
    cancel: &CancellationToken,
) {
    let mut compared = BTreeSet::from([ctx.local_root.clone()]);
    while !compared.is_empty() {
        let events = received(rx, &mut patience).await;
        let renamed = renamed_among(compared, &events);
        for ev in debounce::coalesce(events) {
            if cancel.is_cancelled() {
                return;
            }
            if matches!(ev, WatchEvent::Lost(_)) {
                lost.notify_one();
                continue;
            }
            let applied = continuous::apply_local(
                ev,
                &ctx.db,
                ctx.mapping_id,
                &ctx.local_root,
                ignore,
                ctx.symlinks,
            );
            if let Err(e) = applied.await {
                tracing::warn!(error = %e, "apply_local failed");
            }
        }
        let comparison = crate::reconcile::compare_renamed(
            &renamed,
            &ctx.db,
            ctx.mapping_id,
            &ctx.local_root,
            &ctx.watch_ignore_patterns,
            ctx.symlinks,
        );
        if let Err(e) = comparison.await {
            tracing::warn!(error = %e, "what was renamed during the startup scan is not compared");
        }
        compared = renamed;
    }
}

/// The events that came, and those that come before a pause, waited for no longer than
/// `patience`, which decreases by as much. The time of one pause is always given, for the events
/// of what was just done.
async fn received(
    rx: &mut mpsc::UnboundedReceiver<WatchEvent>,
    patience: &mut Duration,
) -> Vec<WatchEvent> {
    let mut events = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        events.push(ev);
    }
    let start = tokio::time::Instant::now();
    let limit = start + (*patience).max(debounce::DEFAULT_WINDOW);
    while tokio::time::Instant::now() < limit
        && let Ok(Some(ev)) = tokio::time::timeout(debounce::DEFAULT_WINDOW, rx.recv()).await
    {
        events.push(ev);
    }
    *patience = patience.saturating_sub(start.elapsed());
    events
}

/// Where `events` took what they renamed, among what is at the paths of `compared` and below.
fn renamed_among(mut compared: BTreeSet<PathBuf>, events: &[WatchEvent]) -> BTreeSet<PathBuf> {
    let mut renamed = BTreeSet::new();
    for ev in events {
        let WatchEvent::Renamed { from, to } = ev else {
            continue;
        };
        let mut above = from.ancestors().skip(1);
        let is_below = above.any(|path| compared.contains(path) || renamed.contains(path));
        let mut moved = take_renamed(&mut compared, from, to);
        moved.append(&mut take_renamed(&mut renamed, from, to));
        renamed.append(&mut moved);
        if is_below {
            renamed.insert(to.clone());
        }
    }
    renamed
}

/// Take the paths at or below `from` out, with their place at or below `to`.
fn take_renamed(paths: &mut BTreeSet<PathBuf>, from: &Path, to: &Path) -> BTreeSet<PathBuf> {
    let below = paths.range::<Path, _>((Bound::Included(from), Bound::Unbounded));
    let taken: Vec<PathBuf> = below
        .take_while(|path| path.starts_with(from))
        .cloned()
        .collect();
    let mut renamed = BTreeSet::new();
    for path in taken {
        paths.remove(&path);
        if let Ok(rest) = path.strip_prefix(from) {
            // Joining an empty path would add a separator.
            renamed.insert(to.join(rest).components().collect());
        }
    }
    renamed
}

/// Spawn a small task that pumps events from the unbounded channel of the watcher into the
/// bounded one of the debouncer, waiting for room there.
fn forward_channel(
    mut rx: mpsc::UnboundedReceiver<WatchEvent>,
    tx: mpsc::Sender<WatchEvent>,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                maybe = rx.recv() => {
                    let Some(ev) = maybe else { return; };
                    if tx.send(ev).await.is_err() {
                        return;
                    }
                }
            }
        }
    })
}

/// Wait for either `SIGTERM` or `SIGINT`. Returns as soon as one fires.
async fn wait_for_shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};

    let mut sigterm = match signal(SignalKind::terminate()) {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(error = %e, "could not install SIGTERM handler");
            return;
        }
    };
    let mut sigint = match signal(SignalKind::interrupt()) {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(error = %e, "could not install SIGINT handler");
            return;
        }
    };
    tokio::select! {
        _ = sigterm.recv() => {}
        _ = sigint.recv() => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::items::{self, ItemKind, ItemState, NewSyncItem};
    use crate::state::ops::Operation;

    #[test]
    fn what_is_renamed_among_what_was_compared_is_found_where_it_is() {
        let paths = |paths: &[&str]| -> BTreeSet<PathBuf> {
            let paths = paths.iter().map(|path| Path::new("/r").join(path));
            paths.map(|path| path.components().collect()).collect()
        };
        let among = |compared: &[&str], renames: &[(&str, &str)]| {
            let renames = renames.iter().map(|(from, to)| WatchEvent::Renamed {
                from: Path::new("/r").join(from),
                to: Path::new("/r").join(to),
            });
            renamed_among(paths(compared), &renames.collect::<Vec<_>>())
        };
        for (compared, renames, expected) in [
            (&[""][..], &[("d", "e"), ("a/b", "c")][..], &["e", "c"][..]),
            (
                &[""],
                &[("d", "e"), ("e", "f/e"), ("f", "g")],
                &["g", "g/e"],
            ),
            (&["d"], &[("d", "e")], &["e"]),
            (&["d"], &[("d/a", "a"), ("a", "b")], &["b"]),
            (&["d/a", "d.txt"], &[("d", "e")], &["e/a"]),
            (&["d"], &[("d", "e"), ("e/a", "b")], &["e", "b"]),
            (&["f"], &[("f.tmp", "f"), ("dir", "f.d")], &[]),
        ] {
            let renamed = among(compared, renames);
            assert_eq!(renamed, paths(expected), "{compared:?} {renames:?}");
            assert!(
                renamed
                    .iter()
                    .all(|path| !path.to_str().unwrap().ends_with('/'))
            );
        }
    }

    pub(super) async fn context(tmp: &Path) -> DaemonContext {
        use crate::state::{accounts, mapping};
        let local_root = tmp.join("root");
        std::fs::create_dir(&local_root).unwrap();
        let db = Db::open(&tmp.join("state.db")).await.unwrap();
        let conn = db.connection();
        let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
        let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1)
            .await
            .unwrap();
        let token = Arc::new(crate::drive::auth::StaticToken::new("t"));
        let nowhere = "http://127.0.0.1:9".to_owned();
        let http = DriveHttp::with_bases(token, nowhere.clone(), nowhere).unwrap();
        let deletes = crate::config::RemoteDeleteMode::Trash;
        DaemonContext {
            db,
            engine: Arc::new(crate::engine::http::HttpEngine::new(http.clone(), deletes)),
            http,
            mapping_id,
            local_root,
            remote_root: Arc::new(RemoteRoot::new("rid".to_owned())),
            remote_poll_interval: Duration::from_secs(10),
            runtime_dir: tmp.join("runtime"),
            watch_ignore_patterns: Vec::new(),
            symlinks: crate::config::SymlinkPolicy::Skip,
            local_deletes: crate::config::LocalDeleteMode::Trash,
        }
    }

    async fn insert_synced(ctx: &DaemonContext, path: &str, kind: ItemKind) {
        let row = NewSyncItem {
            mapping_id: ctx.mapping_id,
            relative_path: path.to_owned(),
            kind,
            remote_id: Some(path.to_owned()),
            size: Some(2),
            md5: Some("v0".to_owned()),
            local_inode: None,
            last_synced_at: 1,
            state: ItemState::Synced,
        };
        items::insert(ctx.db.connection(), &row).await.unwrap();
    }

    pub(super) async fn queued(ctx: &DaemonContext) -> Vec<(String, Operation)> {
        let conn = ctx.db.connection();
        let mut queued = Vec::new();
        for op in crate::state::ops::all(conn).await.unwrap() {
            let item = items::get_by_id(conn, op.sync_item_id).await.unwrap();
            queued.push((item.unwrap().relative_path, op.op));
        }
        queued.sort_by(|a, b| a.0.cmp(&b.0));
        queued
    }

    fn renamed(ctx: &DaemonContext, from: &str, to: &str) -> WatchEvent {
        WatchEvent::Renamed {
            from: ctx.local_root.join(from),
            to: ctx.local_root.join(to),
        }
    }

    /// What a power loss, or the end of the daemon, can leave of renames made on Drive. Each row
    /// has its former path as Drive id. The disk stays as it is: its events would be taken for
    /// renames made here.
    #[tokio::test]
    async fn the_rows_follow_an_interrupted_rename_before_the_scan() {
        type Case<'a> = (
            &'a [&'a str],
            &'a [(&'a str, &'a str)],
            &'a [&'a str],
            &'a [(&'a str, &'a str)],
        );
        let cases: [Case<'_>; 10] = [
            // Nothing, then all of the rename of a file.
            (&["x"], &[("x", "y")], &["x"], &[("x", "x")]),
            (&["x"], &[("x", "y")], &["y"], &[("y", "x")]),
            // The new name is that of another item, which has not moved away.
            (
                &["x", "y"],
                &[("x", "y")],
                &["x", "y"],
                &[("x", "x"), ("y", "y")],
            ),
            // Nothing, a part, then all of the rename of a folder.
            (
                &["d/", "d/a", "d/b"],
                &[("d", "e")],
                &["d/a", "d/b"],
                &[("d", "d"), ("d/a", "d/a"), ("d/b", "d/b")],
            ),
            (
                &["d/", "d/a", "d/b", "e/", "e/c"],
                &[("d", "e")],
                &["d/a", "e/b", "e/c"],
                &[
                    ("d", "d"),
                    ("d/a", "d/a"),
                    ("e", "e"),
                    ("e/b", "d/b"),
                    ("e/c", "e/c"),
                ],
            ),
            (
                &["d/", "d/a", "d/b"],
                &[("d", "e")],
                &["e/a", "e/b"],
                &[("e", "d"), ("e/a", "d/a"), ("e/b", "d/b")],
            ),
            // What is there is another item, and what was renamed is gone.
            (
                &["d/", "d/a", "e/", "e/a"],
                &[("d", "e")],
                &["e/a"],
                &[("d", "d"), ("d/a", "d/a"), ("e", "e"), ("e/a", "e/a")],
            ),
            // One is to take the name that the other one leaves.
            (
                &["x", "z"],
                &[("x", "y"), ("z", "x")],
                &["x", "z"],
                &[("x", "x"), ("z", "z")],
            ),
            // The row of a folder goes as another one takes its name.
            (
                &["d/", "d/a", "e/"],
                &[("d", "e"), ("e", "f")],
                &["e/a"],
                &[("e", "d"), ("e/a", "d/a")],
            ),
            // Replaced by the user, so that it is no longer what was renamed.
            (&["x"], &[("x", "y")], &["y/a"], &[("x", "x")]),
        ];
        for (rows, renames, on_disk, expected) in cases {
            let tmp = tempfile::tempdir().unwrap();
            let ctx = context(tmp.path()).await;
            let (conn, root) = (ctx.db.connection(), &ctx.local_root);
            for path in rows {
                match path.strip_suffix('/') {
                    Some(folder) => insert_synced(&ctx, folder, ItemKind::Dir).await,
                    None => insert_synced(&ctx, path, ItemKind::File).await,
                }
            }
            for path in on_disk {
                std::fs::create_dir_all(root.join(path).parent().unwrap()).unwrap();
                std::fs::write(root.join(path), "v0").unwrap();
            }
            let mut begun = Vec::new();
            for (from, to) in renames {
                let op = queue_rename(&ctx, from, to).await;
                crate::state::ops::record_begun(conn, op).await.unwrap();
                begun.push(op);
            }
            runtime::follow_interrupted_renames(&ctx.db, ctx.mapping_id, root, ctx.symlinks)
                .await
                .unwrap();
            let left = items::list_for_mapping(conn, ctx.mapping_id).await.unwrap();
            let mut left: Vec<_> = left
                .iter()
                .map(|row| {
                    (
                        row.relative_path.as_str(),
                        row.remote_id.as_deref().unwrap(),
                    )
                })
                .collect();
            left.sort();
            assert_eq!(left, expected, "{on_disk:?}");
            for path in on_disk {
                assert!(root.join(path).is_file(), "{path}");
            }
            // The rest is done by the operations, but that of an item that is gone.
            for op in crate::state::ops::all(conn).await.unwrap() {
                assert_eq!(op.op, Operation::RenameLocal);
                begun.retain(|id| *id != op.id);
            }
            assert_eq!(begun.len(), usize::from(renames.contains(&("e", "f"))));
        }
    }

    /// The scan would have what the rows did not follow trashed on Drive.
    #[tokio::test]
    async fn the_start_stops_when_the_rows_cannot_follow_an_interrupted_rename() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        let conn = ctx.db.connection();
        insert_synced(&ctx, "x", ItemKind::File).await;
        std::fs::write(ctx.local_root.join("y"), "v0").unwrap();
        let op = queue_rename(&ctx, "x", "y").await;
        crate::state::ops::record_begun(conn, op).await.unwrap();
        let sql = "CREATE TRIGGER stop BEFORE UPDATE OF relative_path ON sync_item
                   BEGIN SELECT RAISE(ABORT, 'stopped'); END";
        conn.call(|c| Ok(c.execute_batch(sql)?)).await.unwrap();
        let stopped = run(ctx, CancellationToken::new()).await;
        assert!(stopped.unwrap_err().to_string().contains("stopped"));
    }

    pub(super) async fn queue_rename(
        ctx: &DaemonContext,
        from: &str,
        to: &str,
    ) -> crate::state::ops::OpId {
        use crate::state::ops;
        let conn = ctx.db.connection();
        let item = items::get_by_relative_path(conn, ctx.mapping_id, from).await;
        let payload = ops::encode_payload(&ops::RenamePayload {
            new_relative_path: to.to_owned(),
            folder_id: None,
            begun: false,
        });
        let (id, op) = (item.unwrap().unwrap().id, Operation::RenameLocal);
        ops::enqueue(conn, id, op, Some(&payload), 1).await.unwrap()
    }

    /// The scan sees the folder at neither of its paths, and its event comes late.
    #[tokio::test]
    async fn a_folder_renamed_as_the_scan_lists_the_tree_is_compared() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        insert_synced(&ctx, "d", ItemKind::Dir).await;
        for path in ["d/edited", "d/gone"] {
            insert_synced(&ctx, path, ItemKind::File).await;
        }
        let hidden = tmp.path().join("hidden");
        std::fs::create_dir(&hidden).unwrap();
        for name in ["edited", "new"] {
            std::fs::write(hidden.join(name), "v1").unwrap();
        }
        let (root, skip) = (&ctx.local_root, ctx.symlinks);
        crate::reconcile::startup_local_scan(&ctx.db, ctx.mapping_id, root, &[], skip)
            .await
            .unwrap();
        std::fs::rename(&hidden, root.join("last")).unwrap();

        let (tx, mut rx) = mpsc::unbounded_channel();
        let late = async {
            tokio::time::sleep(debounce::DEFAULT_WINDOW / 4).await;
            tx.send(renamed(&ctx, "d", "e")).unwrap();
            tx.send(renamed(&ctx, "e", "last")).unwrap();
        };
        let cancel = CancellationToken::new();
        let lost = Notify::new();
        let ignore = GlobSet::empty();
        tokio::join!(
            catch_up(&ctx, &ignore, &mut rx, CATCH_UP_LIMIT, &lost, &cancel),
            late
        );

        let expected = [
            ("last", Operation::RenameRemote),
            ("last/edited", Operation::Upload),
            ("last/gone", Operation::DeleteRemote),
            ("last/new", Operation::Upload),
        ];
        let expected = expected.map(|(path, op)| (path.to_owned(), op));
        assert_eq!(queued(&ctx).await, expected);
    }

    #[tokio::test]
    async fn a_folder_renamed_again_during_its_comparison_is_compared_again() {
        const COUNT: usize = 50;
        for patience in [CATCH_UP_LIMIT, Duration::ZERO] {
            let tmp = tempfile::tempdir().unwrap();
            let ctx = context(tmp.path()).await;
            insert_synced(&ctx, "d", ItemKind::Dir).await;
            std::fs::create_dir(ctx.local_root.join("e")).unwrap();
            for n in 0..COUNT {
                let name = format!("{n:02}");
                insert_synced(&ctx, &format!("d/{name}"), ItemKind::File).await;
                std::fs::write(ctx.local_root.join("e").join(name), "v1").unwrap();
            }
            let (tx, mut rx) = mpsc::unbounded_channel();
            tx.send(renamed(&ctx, "d", "e")).unwrap();
            let again = async {
                let is_upload = |(_, op): &(_, Operation)| *op == Operation::Upload;
                let compared = loop {
                    let compared = queued(&ctx).await.iter().filter(|op| is_upload(op)).count();
                    if compared > 0 {
                        break compared;
                    }
                };
                let from = ctx.local_root.join("e");
                std::fs::rename(from, ctx.local_root.join("f")).unwrap();
                tx.send(renamed(&ctx, "e", "f")).unwrap();
                assert!(compared < COUNT, "the comparison is over");
            };
            let cancel = CancellationToken::new();
            let lost = Notify::new();
            let ignore = GlobSet::empty();
            let both = async {
                tokio::join!(
                    catch_up(&ctx, &ignore, &mut rx, patience, &lost, &cancel),
                    again
                )
            };
            let in_time = tokio::time::timeout(Duration::from_secs(60), both).await;
            assert!(in_time.is_ok(), "never compared");

            let uploads = (0..COUNT).map(|n| (format!("f/{n:02}"), Operation::Upload));
            let mut expected = vec![("f".to_owned(), Operation::RenameRemote); 2];
            expected.extend(uploads);
            assert_eq!(queued(&ctx).await, expected, "{patience:?}");
        }
    }

    #[tokio::test]
    async fn a_loss_during_the_startup_scan_is_signalled() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        let (tx, mut rx) = mpsc::unbounded_channel();
        tx.send(WatchEvent::Lost(ctx.local_root.clone())).unwrap();
        let (lost, cancel) = (Notify::new(), CancellationToken::new());
        let ignore = GlobSet::empty();
        catch_up(&ctx, &ignore, &mut rx, CATCH_UP_LIMIT, &lost, &cancel).await;
        let signalled = tokio::time::timeout(Duration::ZERO, lost.notified()).await;
        assert!(signalled.is_ok());
    }

    #[tokio::test]
    async fn a_pause_is_waited_for_once_there_is_no_patience_left() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let late = async {
            tokio::time::sleep(debounce::DEFAULT_WINDOW / 4).await;
            tx.send(WatchEvent::Created("/r/a".into())).unwrap();
        };
        let mut patience = Duration::ZERO;
        let (events, ()) = tokio::join!(received(&mut rx, &mut patience), late);
        assert_eq!(events.len(), 1);
    }

    #[tokio::test]
    async fn events_that_keep_coming_are_waited_for_up_to_the_limit() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sender = tokio::spawn(async move {
            while tx.send(WatchEvent::Created("/r/a".into())).is_ok() {
                tokio::time::sleep(debounce::DEFAULT_WINDOW / 20).await;
            }
        });
        let mut patience = 2 * debounce::DEFAULT_WINDOW;
        assert!(!received(&mut rx, &mut patience).await.is_empty());
        assert!(patience.is_zero());
        drop(rx);
        sender.await.unwrap();
    }
}
