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
pub mod runtime;

use std::collections::BTreeSet;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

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

    let (raw_tx, raw_rx) = mpsc::channel::<WatchEvent>(1024);
    let (debounced_tx, mut debounced_rx) = mpsc::channel::<WatchEvent>(1024);
    let (remote_tx, mut remote_rx) = mpsc::channel::<RemoteBatch>(1024);

    // 1. Local watcher (notify) → raw events channel.
    let ignore_matcher = Arc::new(watch::build_ignore_matcher(&ctx.watch_ignore_patterns)?);
    let (_watcher_keepalive, mut watcher_rx) =
        watch::Watcher::start(&ctx.local_root, ignore_matcher, ctx.symlinks)?;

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
    let gone = match crate::reconcile::startup_local_scan(
        &ctx.db,
        ctx.mapping_id,
        &ctx.local_root,
        &ctx.watch_ignore_patterns,
        ctx.symlinks,
    )
    .await
    {
        Ok(scanned) => {
            if scanned.replayed > 0 {
                tracing::info!(
                    replayed = scanned.replayed,
                    "startup scan: replayed local changes"
                );
            }
            scanned.gone
        }
        Err(e) => {
            tracing::warn!(error = %e, "startup local scan failed; continuing");
            BTreeSet::new()
        }
    };
    // Before any operation runs: the scan takes what was renamed meanwhile for deleted and
    // created, until its event tells.
    catch_up(&ctx, &mut watcher_rx, gone, &cancel).await;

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
        let symlinks = ctx.symlinks;
        let wake_local = wake.clone();
        let cancel_local = cancel.clone();
        let activity_local = activity_tx.clone();
        let batch_gate_local = batch_gate.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = cancel_local.cancelled() => return,
                    maybe = debounced_rx.recv() => {
                        let Some(ev) = maybe else { return; };
                        let applying = batch_gate_local.lock().await;
                        let applied = continuous::apply_local(ev, &db, mapping_id, &local_root, symlinks).await;
                        drop(applying);
                        if let Err(e) = applied {
                            tracing::warn!(error = %e, "apply_local failed");
                        } else {
                            wake_local.notify_one();
                            // A local change set an item pending → refresh emblems.
                            let _ = activity_local.send(());
                        }
                    }
                }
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

/// How long the events of the start-up scan are waited for when they keep coming.
const CATCH_UP_LIMIT: Duration = Duration::from_secs(5);

/// Apply what happened during the start-up scan, up to the first pause as long as the window
/// of the debouncer. `gone` is what the scan could not compare ([`Scanned::gone`]): it is
/// looked for where the renames took it.
///
/// [`Scanned::gone`]: crate::reconcile::Scanned::gone
async fn catch_up(
    ctx: &DaemonContext,
    rx: &mut mpsc::UnboundedReceiver<WatchEvent>,
    mut gone: BTreeSet<PathBuf>,
    cancel: &CancellationToken,
) {
    if rx.is_empty() && gone.is_empty() {
        return;
    }
    let mut events = Vec::new();
    rx.recv_many(&mut events, rx.len()).await;
    let limit = tokio::time::Instant::now() + CATCH_UP_LIMIT;
    while tokio::time::Instant::now() < limit
        && let Ok(Some(ev)) = tokio::time::timeout(debounce::DEFAULT_WINDOW, rx.recv()).await
    {
        events.push(ev);
    }
    for ev in &events {
        if let WatchEvent::Renamed { from, to } = ev {
            follow_rename(&mut gone, from, to);
        }
    }
    let found = gone.into_iter().map(WatchEvent::Created);
    for ev in debounce::coalesce(events).into_iter().chain(found) {
        if cancel.is_cancelled() {
            return;
        }
        let applied =
            continuous::apply_local(ev, &ctx.db, ctx.mapping_id, &ctx.local_root, ctx.symlinks);
        if let Err(e) = applied.await {
            tracing::warn!(error = %e, "apply_local failed");
        }
    }
}

/// Give the paths at or below `from` their place at or below `to`.
fn follow_rename(paths: &mut BTreeSet<PathBuf>, from: &Path, to: &Path) {
    let below = paths.range::<Path, _>((Bound::Included(from), Bound::Unbounded));
    let moved: Vec<PathBuf> = below
        .take_while(|path| path.starts_with(from))
        .cloned()
        .collect();
    for path in moved {
        paths.remove(&path);
        if let Ok(rest) = path.strip_prefix(from) {
            // Joining an empty path would add a separator.
            paths.insert(to.join(rest).components().collect());
        }
    }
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

    #[test]
    fn paths_follow_the_renames_of_what_is_above_them() {
        let paths = |paths: &[&str]| -> BTreeSet<PathBuf> {
            paths
                .iter()
                .map(|path| Path::new("/r").join(path))
                .collect()
        };
        let mut gone = paths(&["d", "d/a", "d/sub/b", "d.txt", "e/a"]);
        follow_rename(&mut gone, Path::new("/r/d"), Path::new("/r/k/m"));
        assert_eq!(gone, paths(&["k/m", "k/m/a", "k/m/sub/b", "d.txt", "e/a"]));
        follow_rename(&mut gone, Path::new("/r/k"), Path::new("/r/d"));
        assert_eq!(gone, paths(&["d/m", "d/m/a", "d/m/sub/b", "d.txt", "e/a"]));
        assert!(
            gone.iter()
                .all(|path| !path.to_str().unwrap().ends_with('/'))
        );
    }
}
