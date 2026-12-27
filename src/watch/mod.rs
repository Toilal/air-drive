//! Local filesystem watcher built on the `notify` crate.
//!
//! [`Watcher`] wraps `notify::RecommendedWatcher` (inotify on Linux), maps raw
//! `notify::Event`s into the daemon-internal [`WatchEvent`] enum, applies the
//! `[watch].symlinks` policy ([`classify_local`]) and drops special files, and
//! forwards everything to an unbounded tokio mpsc channel that the debouncer
//! (`super::debounce`) consumes.
//!
//! The watcher holds the inotify file descriptor for the entire lifetime of the
//! returned struct — dropping it cancels the subscription.

pub mod debounce;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use globset::{Glob, GlobSet, GlobSetBuilder};
use notify::event::{ModifyKind, RenameMode};
use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher as NotifyWatcher};
use tokio::sync::mpsc;

use crate::config::SymlinkPolicy;
use crate::engine::staging::is_partial;
use crate::error::{Error, Result};
use crate::reconcile::conflict;

/// How long a buffered rename `From` half-event waits for its matching `To`
/// before being treated as a move *out* of the watched tree. Linux inotify
/// delivers `From`, `To` and `Both` for a within-tree rename in the same read
/// batch, so the match is effectively instant (sub-millisecond); a `From` that
/// lingers past this TTL had no `To` follow it, i.e. the file was moved out of
/// the tree (most commonly into the desktop trash), or was renamed to an ignored
/// name — equivalent to a deletion, so it is emitted as [`WatchEvent::Deleted`]
/// rather than silently dropped.
///
/// This value is also the latency floor for detecting such a move, so it is kept
/// short. 1 s is a ~100–1000× margin over the real correlation gap while making
/// "send to trash" feel near-instant; too short risks a within-tree rename whose
/// `To` is delayed under load being mis-emitted as a delete-then-create.
pub(crate) const RENAME_CORRELATION_TTL: Duration = Duration::from_secs(1);

/// How often the rename reaper task scans for `From` halves that have outlived
/// [`RENAME_CORRELATION_TTL`]. Bounds how late a move-out-of-tree deletion is
/// emitted on an otherwise quiet tree (worst case TTL + this interval).
const RENAME_REAP_INTERVAL: Duration = Duration::from_millis(250);

/// A buffered rename `From` half.
#[derive(Debug)]
struct RenameSource {
    path: PathBuf,
    seen: Instant,
    /// Where it was renamed, when it was gone from there too soon to tell whether it is
    /// a folder.
    renamed_to: Option<PathBuf>,
}

impl RenameSource {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            seen: Instant::now(),
            renamed_to: None,
        }
    }
}

/// Rename `From` halves by tracker (cookie).
type PendingRenames = HashMap<usize, RenameSource>;

/// The [`PendingRenames`], shared between the notify
/// callback (which inserts/correlates) and the reaper task (which times out
/// uncorrelated halves into deletions). A plain `std::sync::Mutex` is enough:
/// every critical section is a quick map operation with no `.await` inside.
type SharedRenames = Arc<Mutex<PendingRenames>>;

/// Compile a list of glob patterns into a matcher. Each pattern is matched
/// against the **file name** (not the full path) at runtime — see
/// [`config::default_ignore_patterns`](crate::config::default_ignore_patterns)
/// for the seeded defaults.
///
/// Returns [`Error::Config`] on the first invalid pattern with a message
/// identifying it, so a typo in `config.toml` surfaces at daemon startup
/// rather than as a silent miss at runtime.
pub fn build_ignore_matcher(patterns: &[String]) -> Result<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for p in patterns {
        let glob = Glob::new(p)
            .map_err(|e| Error::Config(format!("invalid ignore pattern '{p}': {e}")))?;
        builder.add(glob);
    }
    builder
        .build()
        .map_err(|e| Error::Config(format!("ignore pattern set build: {e}")))
}

/// Daemon-level filesystem event. `notify::Event` is collapsed into one of these
/// variants before reaching the debouncer / reconciler, so downstream code never
/// has to deal with the platform-specific `notify::EventKind` flags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchEvent {
    /// New regular file or directory.
    Created(PathBuf),
    /// Content modified (write closed).
    Modified(PathBuf),
    /// File or directory removed.
    Deleted(PathBuf),
    /// Something whose name is ignored was removed. The patterns apply to files only,
    /// so this is the deletion of the folder synced at this path, if there is one.
    DeletedIfDir(PathBuf),
    /// Rename / move within the watched tree.
    Renamed {
        /// Source path (no longer exists after the event).
        from: PathBuf,
        /// Destination path.
        to: PathBuf,
    },
    /// The system dropped events: anything may have changed below this folder, the synced
    /// one, and the folders created there may not be watched.
    Lost(PathBuf),
    /// Tells the daemon that all that was reported before is applied. The path is one that no
    /// other event has: that of the [staging folder](crate::engine::staging::PARTIAL_DIR).
    Checkpoint(PathBuf),
}

impl WatchEvent {
    /// Primary path the event refers to. For `Renamed`, the **destination**.
    pub fn path(&self) -> &Path {
        match self {
            WatchEvent::Created(p)
            | WatchEvent::Modified(p)
            | WatchEvent::Deleted(p)
            | WatchEvent::DeletedIfDir(p)
            | WatchEvent::Lost(p)
            | WatchEvent::Checkpoint(p) => p,
            WatchEvent::Renamed { to, .. } => to,
        }
    }
}

/// Owns the `notify` watcher handle. Dropping it stops the inotify subscription
/// and aborts the rename reaper task.
pub struct Watcher {
    /// `None` when [`Self::watch_again`] could not open one.
    inner: Arc<Mutex<Option<RecommendedWatcher>>>,
    source: Source,
    reaper: tokio::task::JoinHandle<()>,
}

impl Drop for Watcher {
    fn drop(&mut self) {
        self.reaper.abort();
    }
}

impl Watcher {
    /// Start watching `local_root` recursively. Events arrive on the returned
    /// channel; the daemon's debouncer reads from it. `ignore` matches against
    /// the **file name** of every event path; matching files are dropped before
    /// reaching the channel, folders are not.
    ///
    /// The channel has no limit, as nothing reads it during the start-up scan, which can
    /// last for minutes: a lost event is a change that stays off Drive, and a blocked
    /// inotify thread has the kernel drop them instead.
    pub fn start(
        local_root: &Path,
        ignore: Arc<GlobSet>,
        symlinks: SymlinkPolicy,
    ) -> Result<(Self, mpsc::UnboundedReceiver<WatchEvent>)> {
        let (tx, rx) = mpsc::unbounded_channel::<WatchEvent>();
        let source = Source {
            root: Arc::new(local_root.to_path_buf()),
            ignore: ignore.clone(),
            symlinks,
            pending_renames: Arc::new(Mutex::new(HashMap::new())),
            events: tx.clone(),
            opened: Arc::default(),
            #[cfg(test)]
            is_full: Arc::default(),
        };
        let mut inner = source
            .open()
            .map_err(|e| Error::Config(format!("notify init: {e}")))?;
        inner
            .watch(local_root, RecursiveMode::Recursive)
            .map_err(|e| Error::Config(format!("notify watch({}): {e}", local_root.display())))?;

        // Reaper: times out uncorrelated `From` halves into `Deleted` events.
        let reaper = tokio::spawn(reap_renames(
            source.pending_renames.clone(),
            ignore,
            tx,
            RENAME_CORRELATION_TTL,
            RENAME_REAP_INTERVAL,
        ));
        Ok((
            Self {
                inner: Arc::new(Mutex::new(Some(inner))),
                source,
                reaper,
            },
            rx,
        ))
    }

    /// Watch the synced folder anew, for the folders whose creation or rename was
    /// [lost](WatchEvent::Lost).
    ///
    /// `notify` still has the former path of a folder whose rename was lost, and would stop
    /// watching it once something else at that path goes: a new watcher takes its place. What
    /// happens in between has no event.
    pub async fn watch_again(&self) -> Result<()> {
        // What the former one has not read yet is lost with it.
        if let Err(e) = self.flush().await {
            tracing::debug!(error = %e, "the former watcher does not answer");
        }
        self.with_inner(|inner| *inner = None).await?;
        self.watch_the_rest().await
    }

    /// Watch the folders that [`Self::watch_again`] could not, with no loss since: what is watched
    /// stays so.
    pub async fn watch_the_rest(&self) -> Result<()> {
        let source = self.source.clone();
        self.with_inner(move |inner| {
            let watcher = match inner {
                Some(watcher) => watcher,
                None => inner.insert(source.open()?),
            };
            #[cfg(test)]
            if source.is_full.load(Ordering::Relaxed) {
                return Err(notify::Error::new(notify::ErrorKind::MaxFilesWatch));
            }
            watch_tree(watcher, &source.root)
        })
        .await?
        .map_err(|e| Error::Config(format!("notify watch: {e}")))
    }

    /// Have all the calls that watch folders fail, as when the system allows no more of them.
    #[cfg(test)]
    pub fn set_full(&self, is_full: bool) {
        self.source.is_full.store(is_full, Ordering::Relaxed);
    }

    /// Wait until what the system reported so far is in the channel, ahead of what
    /// [`Self::report`] adds.
    pub async fn catch_up(&self) -> Result<()> {
        // A change can be seen just before the system reports it.
        tokio::time::sleep(debounce::DEFAULT_WINDOW).await;
        self.flush().await
    }

    /// Wait until the events read so far are handled, which includes watching again what they
    /// renamed.
    pub async fn flush(&self) -> Result<()> {
        // The thread of `notify` answers between two reads of all there is. The events there were
        // may be read just after the first answer, never after the second one.
        for _ in 0..2 {
            self.with_inner(|inner| match inner {
                Some(inner) => inner.configure(notify::Config::default()).map(|_| ()),
                None => Err(notify::Error::generic("nothing is watched")),
            })
            .await?
            .map_err(|e| Error::Config(format!("notify configure: {e}")))?;
        }
        Ok(())
    }

    /// Add an event that the system did not report.
    pub fn report(&self, event: WatchEvent) {
        // Refused only once the receiver is gone, when the daemon stops.
        let _ = self.source.events.send(event);
    }

    /// Every call waits for the thread of `notify`, which may be going through all the folders.
    async fn with_inner<T: Send + 'static>(
        &self,
        call: impl FnOnce(&mut Option<RecommendedWatcher>) -> T + Send + 'static,
    ) -> Result<T> {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || {
            let mut inner = match inner.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            call(&mut inner)
        })
        .await
        .map_err(|e| Error::Config(format!("the watcher does not answer: {e}")))
    }
}

/// Watch `folder` and all those below, but the ones that cannot be read or that go meanwhile:
/// `notify` stops at the first of them.
fn watch_tree(watcher: &mut RecommendedWatcher, folder: &Path) -> notify::Result<()> {
    use std::io::ErrorKind::{NotFound, PermissionDenied};
    let Err(error) = watcher.watch(folder, RecursiveMode::Recursive) else {
        return Ok(());
    };
    let is_skipped = match &error.kind {
        notify::ErrorKind::PathNotFound => true,
        notify::ErrorKind::Io(e) => matches!(e.kind(), NotFound | PermissionDenied),
        _ => false,
    };
    if !is_skipped {
        return Err(error);
    }
    let children = match std::fs::read_dir(folder) {
        Ok(children) => children,
        Err(e) => {
            if e.kind() != NotFound {
                tracing::warn!(path = %folder.display(), error = %e, "this folder is not watched");
            }
            return Ok(());
        }
    };
    for child in children.flatten() {
        // Nothing is looked for behind a link: it can lead back above.
        if child.file_type().is_ok_and(|kind| kind.is_dir()) {
            watch_tree(watcher, &child.path())?;
        }
    }
    Ok(())
}

/// What the events of the system are made into, and where they go.
#[derive(Clone)]
struct Source {
    root: Arc<PathBuf>,
    ignore: Arc<GlobSet>,
    symlinks: SymlinkPolicy,
    /// Correlates the inotify rename half-events by tracker (cookie), shared with the reaper
    /// task so that a `From` with no `To` (a move out of the tree) is timed out into a deletion
    /// even on an otherwise quiet tree.
    pending_renames: SharedRenames,
    events: mpsc::UnboundedSender<WatchEvent>,
    /// How many watchers were opened: only the last one is listened to.
    opened: Arc<AtomicUsize>,
    #[cfg(test)]
    is_full: Arc<std::sync::atomic::AtomicBool>,
}

impl Source {
    /// A watcher that watches nothing yet.
    fn open(&self) -> notify::Result<RecommendedWatcher> {
        let source = self.clone();
        let rank = self.opened.fetch_add(1, Ordering::Relaxed) + 1;
        let handler = move |res: notify::Result<notify::Event>| {
            if source.opened.load(Ordering::Relaxed) == rank {
                source.handle(res);
            }
        };
        RecommendedWatcher::new(handler, notify::Config::default())
    }

    fn handle(&self, res: notify::Result<notify::Event>) {
        let ev = match res {
            Ok(e) => e,
            Err(e) => {
                tracing::warn!(error = %e, "notify error");
                return;
            }
        };
        // Hold the lock only for the conversion; send outside it.
        let converted = {
            let mut pending = match self.pending_renames.lock() {
                Ok(g) => g,
                Err(poisoned) => poisoned.into_inner(),
            };
            convert_event(&ev, &self.root, &self.ignore, self.symlinks, &mut pending)
        };
        for ev in converted {
            // Refused only once the receiver is gone, when the daemon stops.
            let _ = self.events.send(ev);
        }
    }
}

/// Convert a `notify::Event` to zero or more [`WatchEvent`]s. Filters out:
///
/// - paths rejected by the `symlinks` policy / special files ([`classify_local`])
/// - files whose name is ignored (never folders: they are synced whatever their name)
/// - paths in a `.air-drive-partial` folder — those are our own staging artefacts
/// - paths in a desktop trash that sits inside the root ([`crate::trash::is_in_trash`])
///
/// Events that the system dropped come out as a [`WatchEvent::Lost`].
///
/// ## Rename correlation
///
/// Linux inotify reports a within-tree rename as **three** events sharing one
/// tracker (cookie): `Modify(Name(From))`, `Modify(Name(To))`, then
/// `Modify(Name(Both))`. A move *across* the watch boundary is a single lone half:
/// `From` only (moved out) or `To` only (moved in). To tell these apart we buffer
/// each `From` by its tracker in `pending_renames`; the matching `To` resolves the
/// pair into a single [`WatchEvent::Renamed`]:
///
/// - `From` (tracker T) → buffer T, emit nothing.
/// - `To` (tracker T) → if T was buffered, emit `Renamed{from, to}`; else it is a
///   move into the tree, emit `Created(to)`. When `to` is in a desktop trash inside
///   the root, the item left the synced tree: emit `Deleted(from)`. Ignored names are
///   settled by [`resolve_rename`].
/// - `Both` → on Linux the `To` already emitted the rename and cleared T, so this
///   is dropped; if T is still buffered (a backend that skips the separate `To`, or
///   an ignored `to`), resolve it here.
/// - a lone `From` (move out of the tree) is buffered until [`RENAME_CORRELATION_TTL`]
///   passes with no matching `To`, then emitted as [`WatchEvent::Deleted`] — by the
///   next event's sweep, or the [`reap_renames`] task on a quiet tree. Moving a file
///   to the desktop trash is exactly this case, so such deletes propagate promptly
///   rather than waiting for the safety-net reconcile.
fn convert_event(
    ev: &notify::Event,
    root: &Path,
    ignore: &GlobSet,
    symlinks: SymlinkPolicy,
    pending_renames: &mut PendingRenames,
) -> Vec<WatchEvent> {
    if ev.need_rescan() {
        tracing::warn!(
            "the system dropped file events: comparing the whole synced folder with what was synced"
        );
        return vec![WatchEvent::Lost(root.to_path_buf())];
    }
    let mut out = Vec::new();

    let paths: Vec<&PathBuf> = ev
        .paths
        .iter()
        .filter(|p| !is_partial(p, root) && !crate::trash::is_in_trash(p, root))
        .collect();
    let accepted = |p: &PathBuf| accept_local_file(p, ignore, root, symlinks);
    let tracker = ev.attrs.tracker();

    match ev.kind {
        EventKind::Create(_) => {
            for p in paths.into_iter().filter(|p| accepted(p)) {
                out.push(WatchEvent::Created(p.clone()));
            }
        }
        EventKind::Modify(ModifyKind::Name(RenameMode::From)) => {
            // Any `From` that has outlived the TTL was a move out of the tree:
            // surface it as a deletion before buffering the new one.
            for p in drain_stale_renames(pending_renames, Instant::now(), RENAME_CORRELATION_TTL) {
                out.push(deletion(p, ignore));
            }
            // Buffer the source; the matching `To` (same tracker) resolves it. An
            // ignored name is buffered too: only the destination tells a folder.
            if let (Some(t), Some(p)) = (tracker, paths.first())
                && (has_ignored_name(p, ignore) || accepted(p))
            {
                pending_renames.insert(t, RenameSource::new((*p).clone()));
            }
        }
        EventKind::Modify(ModifyKind::Name(RenameMode::To)) => {
            // Sweep stale `From` halves here too, not only when a fresh `From`
            // arrives — surfacing each as a deletion.
            for p in drain_stale_renames(pending_renames, Instant::now(), RENAME_CORRELATION_TTL) {
                out.push(deletion(p, ignore));
            }
            if let Some(to) = ev.paths.first() {
                out.extend(resolve_rename(
                    to,
                    tracker,
                    root,
                    ignore,
                    symlinks,
                    pending_renames,
                ));
            }
        }
        EventKind::Modify(ModifyKind::Name(RenameMode::Both)) if ev.paths.len() == 2 => {
            // Linux emits `Both` *after* `From`+`To`, so the `To` arm has usually
            // emitted the event and cleared the tracker already.
            if tracker.is_some_and(|t| pending_renames.contains_key(&t)) {
                out.extend(resolve_rename(
                    &ev.paths[1],
                    tracker,
                    root,
                    ignore,
                    symlinks,
                    pending_renames,
                ));
            }
        }
        EventKind::Modify(_) => {
            for p in paths.into_iter().filter(|p| accepted(p)) {
                out.push(WatchEvent::Modified(p.clone()));
            }
        }
        // The kind of removal does not tell a folder: a followed symlink to one is
        // removed as a file.
        EventKind::Remove(_) => {
            for p in paths {
                if has_ignored_name(p, ignore) || accepted(p) {
                    out.push(deletion(p.clone(), ignore));
                }
            }
        }
        // Access / Any / Other events are ignored.
        _ => {}
    }
    out
}

/// Settle a rename whose destination is `to`, taking its source out of
/// `pending_renames`; without a source, it is a move into the tree.
///
/// Two cases emit nothing and leave the source there, to expire into a deletion:
///
/// - a file renamed to an ignored name. Some editors save by renaming the file to a
///   backup name before writing the new one: a deletion sent at once would trash the
///   file on Drive.
/// - a source with an ignored name whose destination is gone already: nothing tells
///   whether it was a folder.
fn resolve_rename(
    to: &Path,
    tracker: Option<usize>,
    root: &Path,
    ignore: &GlobSet,
    symlinks: SymlinkPolicy,
    pending_renames: &mut PendingRenames,
) -> Option<WatchEvent> {
    let source_ignored = tracker
        .and_then(|t| pending_renames.get(&t))
        .is_some_and(|source| has_ignored_name(&source.path, ignore));
    let take_source = |pending: &mut PendingRenames| {
        tracker
            .and_then(|t| pending.remove(&t))
            .map(|source| source.path)
    };

    if crate::trash::is_in_trash(to, root) {
        return take_source(pending_renames).map(|from| deletion(from, ignore));
    }
    // In this order, a destination vanishing in between is seen as gone.
    let kind = classify_local(to, root, symlinks);
    let is_gone = std::fs::symlink_metadata(to).is_err();
    let is_folder = kind == Some(LocalKind::Dir);
    if !is_folder && (has_ignored_name(to, ignore) || (is_gone && source_ignored)) {
        if is_gone && let Some(source) = tracker.and_then(|t| pending_renames.get_mut(&t)) {
            source.renamed_to = Some(to.to_path_buf());
        }
        return None;
    }

    let mut source = take_source(pending_renames);
    if is_folder {
        source = source.map(|from| first_source(from, pending_renames));
    }
    if is_partial(to, root) || (kind.is_none() && !is_gone) {
        return None;
    }
    Some(match source {
        Some(from) if is_folder || !source_ignored => WatchEvent::Renamed {
            from,
            to: to.to_path_buf(),
        },
        _ => WatchEvent::Created(to.to_path_buf()),
    })
}

/// Where a folder last seen at `path` was before the renames whose destination was gone
/// already, taking these out of `pending_renames`. A path that exists again is not
/// followed.
fn first_source(mut path: PathBuf, pending_renames: &mut PendingRenames) -> PathBuf {
    while let Some(tracker) = pending_renames
        .iter()
        .find(|(_, source)| {
            source.renamed_to.as_ref() == Some(&path)
                && std::fs::symlink_metadata(&source.path).is_err()
        })
        .map(|(tracker, _)| *tracker)
        && let Some(source) = pending_renames.remove(&tracker)
    {
        path = source.path;
    }
    path
}

/// The event for a path that left the tree.
fn deletion(path: PathBuf, ignore: &GlobSet) -> WatchEvent {
    if has_ignored_name(&path, ignore) {
        WatchEvent::DeletedIfDir(path)
    } else {
        WatchEvent::Deleted(path)
    }
}

/// Does the name of `path` match one of the `watch.ignore_patterns` globs? They
/// apply to files only: a folder is synced whatever its name.
///
/// The local version of a conflict is ignored as its original is: `Thumbs.db` can match a
/// pattern that `Thumbs.conflict-….db` does not.
pub(crate) fn has_ignored_name(path: &Path, ignore: &GlobSet) -> bool {
    path.file_name().is_some_and(|name| {
        let original = name.to_str().and_then(conflict::original_name);
        ignore.is_match(Path::new(name)) || original.is_some_and(|name| ignore.is_match(name))
    })
}

/// Remove and return the source paths of buffered rename `From` halves older
/// than `ttl`. A `From` with no following `To` within the TTL was a move out of
/// the watched tree (commonly into the desktop trash); each returned path is a
/// deletion the caller must propagate. Pure and time-injectable for testing.
fn drain_stale_renames(pending: &mut PendingRenames, now: Instant, ttl: Duration) -> Vec<PathBuf> {
    let stale: Vec<usize> = pending
        .iter()
        .filter(|(_, source)| now.duration_since(source.seen) >= ttl)
        .map(|(t, _)| *t)
        .collect();
    stale
        .into_iter()
        .filter_map(|t| pending.remove(&t).map(|source| source.path))
        .collect()
}

/// Long-lived task that times out uncorrelated rename `From` halves into
/// [`WatchEvent::Deleted`] events. Without it, a file moved out of the watched
/// tree on an otherwise quiet tree (no later fs event to trigger a sweep) would
/// linger buffered until the next event — its deletion reaching Drive only via
/// the slow safety-net reconcile. Exits once the receiver is gone.
async fn reap_renames(
    pending: SharedRenames,
    ignore: Arc<GlobSet>,
    tx: mpsc::UnboundedSender<WatchEvent>,
    ttl: Duration,
    interval: Duration,
) {
    loop {
        tokio::time::sleep(interval).await;
        if tx.is_closed() {
            return;
        }
        let drained = {
            let mut guard = match pending.lock() {
                Ok(g) => g,
                Err(poisoned) => poisoned.into_inner(),
            };
            drain_stale_renames(&mut guard, Instant::now(), ttl)
        };
        for path in drained {
            if tx.send(deletion(path, &ignore)).is_err() {
                return;
            }
        }
    }
}

/// What a local path resolves to for sync purposes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalKind {
    /// A regular file (or, under [`SymlinkPolicy::Follow`], a symlink to one).
    File,
    /// A directory (or, under [`SymlinkPolicy::Follow`], a symlink to one).
    Dir,
}

/// Classify `path` (an entry under `root`) per the symlink `policy`, returning
/// the effective kind to sync, or `None` to skip.
///
/// Non-symlinks map straight through: a regular file → [`LocalKind::File`], a
/// directory → [`LocalKind::Dir`], anything else (FIFO, socket, device) →
/// `None`. A symlink is skipped under [`SymlinkPolicy::Skip`]; under
/// [`SymlinkPolicy::Follow`] it is resolved to its target via `canonicalize`
/// (which chases the whole chain and fails on broken / cyclic `ELOOP` links —
/// both correctly skipped) and then skipped if the target is a special file or
/// resolves **outside** `root` (an escape guard so a stray link can't pull in
/// unrelated files). This is the single source of truth shared by the live
/// watcher filter and the tree walkers in `reconcile`.
pub fn classify_local(path: &Path, root: &Path, policy: SymlinkPolicy) -> Option<LocalKind> {
    let lmeta = std::fs::symlink_metadata(path).ok()?;
    if lmeta.file_type().is_symlink() {
        if policy == SymlinkPolicy::Skip {
            return None;
        }
        let target = std::fs::canonicalize(path).ok()?;
        let canon_root = std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
        if !target.starts_with(&canon_root) {
            tracing::info!(
                path = %path.display(),
                "skipping symlink whose target resolves outside the watched root"
            );
            return None;
        }
        let tmeta = std::fs::metadata(&target).ok()?;
        if tmeta.is_dir() {
            return Some(LocalKind::Dir);
        }
        if tmeta.is_file() {
            return Some(LocalKind::File);
        }
        return None;
    }
    if lmeta.is_dir() {
        Some(LocalKind::Dir)
    } else if lmeta.is_file() {
        Some(LocalKind::File)
    } else {
        None
    }
}

/// Returns `true` if the watcher should forward an event for `path`. A path that
/// no longer exists (a Delete event) is accepted — the reconciler decides what
/// to do. Otherwise the path must classify to a syncable file/dir under the
/// `symlinks` policy ([`classify_local`]). Files whose name matches one of the
/// user-configurable `watch.ignore_patterns` globs are rejected first — these
/// are typically editor / OS scratch files (`.foo.swp`, `.DS_Store`, …). A path
/// with such a name that no longer exists counts as a file.
fn accept_local_file(path: &Path, ignore: &GlobSet, root: &Path, policy: SymlinkPolicy) -> bool {
    if has_ignored_name(path, ignore) && classify_local(path, root, policy) != Some(LocalKind::Dir)
    {
        tracing::debug!(
            path = %path.display(),
            "ignoring file (matches watch.ignore_patterns)"
        );
        return false;
    }
    // Path gone (likely a Delete) — don't filter it out; the reconciler handles
    // a Deleted on a path that no longer exists.
    if std::fs::symlink_metadata(path).is_err() {
        return true;
    }
    if classify_local(path, root, policy).is_some() {
        return true;
    }
    tracing::debug!(
        path = %path.display(),
        "ignoring path (symlink policy or non-regular file)"
    );
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn default_matcher() -> Arc<GlobSet> {
        let patterns: Vec<String> = crate::config::default_ignore_patterns()
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        Arc::new(build_ignore_matcher(&patterns).expect("default patterns compile"))
    }

    fn matches(name: &str) -> bool {
        let m = default_matcher();
        m.is_match(Path::new(name))
    }

    // --- classify_local: symlink policy (Skip vs Follow) + guards ------------

    #[test]
    fn classify_plain_file_and_dir_regardless_of_policy() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::write(root.join("f.txt"), b"x").unwrap();
        std::fs::create_dir(root.join("d")).unwrap();
        for policy in [SymlinkPolicy::Skip, SymlinkPolicy::Follow] {
            assert_eq!(
                classify_local(&root.join("f.txt"), root, policy),
                Some(LocalKind::File)
            );
            assert_eq!(
                classify_local(&root.join("d"), root, policy),
                Some(LocalKind::Dir)
            );
        }
    }

    #[test]
    fn classify_symlink_to_file_follows_or_skips() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::write(root.join("target.txt"), b"payload").unwrap();
        let link = root.join("link.txt");
        std::os::unix::fs::symlink(root.join("target.txt"), &link).unwrap();

        assert_eq!(classify_local(&link, root, SymlinkPolicy::Skip), None);
        assert_eq!(
            classify_local(&link, root, SymlinkPolicy::Follow),
            Some(LocalKind::File)
        );
    }

    #[test]
    fn classify_symlink_to_dir_follows_or_skips() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::create_dir(root.join("realdir")).unwrap();
        let link = root.join("linkdir");
        std::os::unix::fs::symlink(root.join("realdir"), &link).unwrap();

        assert_eq!(classify_local(&link, root, SymlinkPolicy::Skip), None);
        assert_eq!(
            classify_local(&link, root, SymlinkPolicy::Follow),
            Some(LocalKind::Dir)
        );
    }

    #[test]
    fn classify_skips_symlink_escaping_the_root_even_when_following() {
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("secret.txt"), b"nope").unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let link = root.join("escape.txt");
        std::os::unix::fs::symlink(outside.path().join("secret.txt"), &link).unwrap();

        // Follow must NOT pull in a target that resolves outside the watched root.
        assert_eq!(classify_local(&link, root, SymlinkPolicy::Follow), None);
    }

    #[test]
    fn classify_skips_broken_symlink_when_following() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let link = root.join("dangling.txt");
        std::os::unix::fs::symlink(root.join("does-not-exist"), &link).unwrap();
        assert_eq!(classify_local(&link, root, SymlinkPolicy::Follow), None);
    }

    #[test]
    fn default_patterns_match_known_temps() {
        // Regular files MUST NOT match.
        assert!(!matches("foo.txt"));
        assert!(!matches("foo.md"));
        assert!(!matches(".hidden"));

        // vim swap files + atomic-save sentinel.
        assert!(matches(".foo.txt.swp"));
        assert!(matches(".foo.txt.swo"));
        assert!(matches(".bar.swx"));
        assert!(matches(".bar.swn"));
        assert!(matches("4913"));

        // emacs.
        assert!(matches("#foo.txt#"));
        assert!(matches(".#foo.txt"));
        assert!(matches("foo.txt~"));

        // gedit / nautilus.
        assert!(matches(".goutputstream-AB12CD"));

        // LibreOffice.
        assert!(matches(".~lock.report.odt#"));

        // MS Office.
        assert!(matches("~$report.docx"));

        // macOS / Windows.
        assert!(matches(".DS_Store"));
        assert!(matches("._appledouble"));
        assert!(matches("Thumbs.db"));
        assert!(matches("desktop.ini"));

        // JetBrains.
        assert!(matches("foo.___jb_tmp___"));
        assert!(matches("foo.___jb_old___"));
    }

    #[test]
    fn invalid_pattern_surfaces_as_config_error() {
        let bad = vec!["[unclosed".to_string()];
        let err = build_ignore_matcher(&bad).unwrap_err();
        assert!(
            matches!(err, Error::Config(msg) if msg.contains("invalid ignore pattern")),
            "expected Config error"
        );
    }

    #[tokio::test]
    async fn watcher_emits_created_for_new_file() {
        let tmp = tempfile::tempdir().unwrap();
        let (_w, mut rx) =
            Watcher::start(tmp.path(), default_matcher(), SymlinkPolicy::Skip).unwrap();
        // Slight pause so the watcher's setup completes.
        tokio::time::sleep(Duration::from_millis(100)).await;
        std::fs::write(tmp.path().join("a.txt"), b"hi").unwrap();
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("event arrives")
            .expect("channel open");
        match ev {
            WatchEvent::Created(p) | WatchEvent::Modified(p) => {
                assert!(p.ends_with("a.txt"), "got {p:?}");
            }
            other => panic!("expected Created/Modified, got {other:?}"),
        }
    }

    /// Until something comes for `path`, or nothing for a second.
    async fn is_reported(rx: &mut mpsc::UnboundedReceiver<WatchEvent>, path: &Path) -> bool {
        while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await {
            if ev.path() == path {
                return true;
            }
        }
        false
    }

    #[tokio::test]
    async fn a_folder_that_was_missed_is_watched_again() {
        let tmp = tempfile::tempdir().unwrap();
        let folder = tmp.path().join("missed");
        std::fs::create_dir(&folder).unwrap();
        let (watcher, mut rx) =
            Watcher::start(tmp.path(), default_matcher(), SymlinkPolicy::Skip).unwrap();
        let missed = folder.clone();
        let unwatched = watcher.with_inner(move |inner| inner.as_mut().unwrap().unwatch(&missed));
        unwatched.await.unwrap().unwrap();
        std::fs::write(folder.join("a"), "a").unwrap();
        assert!(!is_reported(&mut rx, &folder.join("a")).await);
        watcher.watch_again().await.unwrap();
        std::fs::write(folder.join("b"), "b").unwrap();
        assert!(is_reported(&mut rx, &folder.join("b")).await);
    }

    #[tokio::test]
    async fn a_folder_that_cannot_be_read_leaves_the_others_watched() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let (watcher, mut rx) =
            Watcher::start(tmp.path(), default_matcher(), SymlinkPolicy::Skip).unwrap();
        let folders = ["1", "2", "3"].map(|name| tmp.path().join(name).join("below"));
        for folder in &folders {
            std::fs::create_dir_all(folder).unwrap();
            let closed = folder.with_file_name("closed");
            std::fs::create_dir(&closed).unwrap();
            std::fs::set_permissions(&closed, PermissionsExt::from_mode(0o0)).unwrap();
        }
        watcher.watch_again().await.unwrap();
        for folder in &folders {
            let path = folder.join("a");
            std::fs::write(&path, "a").unwrap();
            assert!(is_reported(&mut rx, &path).await, "{}", path.display());
        }
    }

    /// Each link takes long to resolve: the events are still being read well after the pause.
    #[tokio::test]
    async fn what_happened_before_comes_before_what_is_reported() {
        use std::os::unix::fs::symlink;
        const COUNT: usize = 4_000;
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("0"), "x").unwrap();
        for n in 1..30 {
            symlink((n - 1).to_string(), tmp.path().join(n.to_string())).unwrap();
        }
        let (watcher, mut rx) =
            Watcher::start(tmp.path(), default_matcher(), SymlinkPolicy::Follow).unwrap();
        for n in 0..COUNT {
            symlink("29", tmp.path().join(format!("link {n}"))).unwrap();
        }
        watcher.catch_up().await.unwrap();
        watcher.report(WatchEvent::Lost(tmp.path().to_path_buf()));
        let mut created = 0;
        while let Some(ev) = rx.recv().await {
            match ev {
                WatchEvent::Created(_) => created += 1,
                WatchEvent::Lost(_) => break,
                _ => {}
            }
        }
        assert_eq!(created, COUNT);
    }

    #[test]
    fn dropped_events_come_out_as_a_loss() {
        let root = Path::new("/x");
        let ev = notify::Event::new(EventKind::Other).set_flag(notify::event::Flag::Rescan);
        let (ignore, skip) = (default_matcher(), SymlinkPolicy::Skip);
        let out = convert_event(&ev, root, &ignore, skip, &mut HashMap::new());
        assert_eq!(out, [WatchEvent::Lost(root.to_path_buf())]);
    }

    // --- convert_event: simulate the exact inotify sequences (see the probe in
    // the commit message) without touching the filesystem or a real watcher. ---

    fn name_event(kind: EventKind, tracker: Option<usize>, paths: &[&Path]) -> notify::Event {
        let mut ev = notify::Event::new(kind);
        for p in paths {
            ev = ev.add_path(p.to_path_buf());
        }
        if let Some(t) = tracker {
            ev = ev.set_tracker(t);
        }
        ev
    }

    /// Within-tree rename: Linux emits From, To, then Both (same tracker). Exactly
    /// one `Renamed` must come out — not the `Modified`/`Created` that the old
    /// catch-all produced (which made the reconciler delete+recreate the folder).
    #[test]
    fn convert_within_tree_rename_emits_single_renamed() {
        let m = default_matcher();
        let root = Path::new("/x");
        let from = root.join("a.txt");
        let to = root.join("b.txt");
        let mut pending = HashMap::new();

        let e_from = name_event(
            EventKind::Modify(ModifyKind::Name(RenameMode::From)),
            Some(7),
            &[&from],
        );
        let e_to = name_event(
            EventKind::Modify(ModifyKind::Name(RenameMode::To)),
            Some(7),
            &[&to],
        );
        let e_both = name_event(
            EventKind::Modify(ModifyKind::Name(RenameMode::Both)),
            Some(7),
            &[&from, &to],
        );

        assert_eq!(
            convert_event(&e_from, root, &m, SymlinkPolicy::Skip, &mut pending),
            vec![]
        );
        assert_eq!(
            convert_event(&e_to, root, &m, SymlinkPolicy::Skip, &mut pending),
            vec![WatchEvent::Renamed {
                from: from.clone(),
                to: to.clone()
            }]
        );
        assert_eq!(
            convert_event(&e_both, root, &m, SymlinkPolicy::Skip, &mut pending),
            vec![]
        );
        assert!(pending.is_empty(), "the tracker buffer must be drained");
    }

    /// A move *into* the tree is a lone `To` (no buffered `From`) → a fresh create.
    #[test]
    fn convert_move_into_tree_emits_created() {
        let m = default_matcher();
        let root = Path::new("/x");
        let to = root.join("incoming.txt");
        let mut pending = HashMap::new();
        let e_to = name_event(
            EventKind::Modify(ModifyKind::Name(RenameMode::To)),
            Some(11),
            &[&to],
        );
        assert_eq!(
            convert_event(&e_to, root, &m, SymlinkPolicy::Skip, &mut pending),
            vec![WatchEvent::Created(to)]
        );
    }

    /// A move *out* of the tree is a lone `From`: buffered, no event emitted
    /// immediately (it still awaits a possible `To`), and TTL-draining later.
    #[test]
    fn convert_move_out_of_tree_buffers_from_silently() {
        let m = default_matcher();
        let root = Path::new("/x");
        let from = root.join("leaving.txt");
        let mut pending = HashMap::new();
        let e_from = name_event(
            EventKind::Modify(ModifyKind::Name(RenameMode::From)),
            Some(13),
            &[&from],
        );
        assert_eq!(
            convert_event(&e_from, root, &m, SymlinkPolicy::Skip, &mut pending),
            vec![]
        );
        assert_eq!(pending.len(), 1, "the From half is buffered");
    }

    /// `drain_stale_renames` returns only the `From` halves older than the TTL
    /// and removes them, leaving fresh ones buffered.
    #[test]
    fn drain_stale_renames_returns_only_expired() {
        let mut pending: PendingRenames = HashMap::new();
        let now = Instant::now();
        let old = PathBuf::from("/x/old.txt");
        let fresh = PathBuf::from("/x/fresh.txt");
        pending.insert(1, RenameSource::new(old.clone()));
        pending.insert(2, RenameSource::new(fresh.clone()));
        pending.get_mut(&1).unwrap().seen = now - Duration::from_secs(10);

        let drained = drain_stale_renames(&mut pending, now, RENAME_CORRELATION_TTL);

        assert_eq!(drained, vec![old]);
        assert_eq!(pending.len(), 1, "fresh From stays buffered");
        assert!(pending.contains_key(&2));
    }

    /// A stale, never-correlated `From` (a move out of the tree) is surfaced as a
    /// `Deleted` when the next rename event triggers a sweep.
    #[test]
    fn convert_sweeps_expired_from_into_deleted() {
        let m = default_matcher();
        let root = Path::new("/x");
        let mut pending: PendingRenames = HashMap::new();
        let gone = root.join("gone.txt");
        // A From from 10s ago that never got a To (moved to trash).
        pending.insert(99, RenameSource::new(gone.clone()));
        pending.get_mut(&99).unwrap().seen -= Duration::from_secs(10);

        // An unrelated fresh `From` arrives and triggers the sweep.
        let other = root.join("other.txt");
        let e_from = name_event(
            EventKind::Modify(ModifyKind::Name(RenameMode::From)),
            Some(1),
            &[&other],
        );
        let out = convert_event(&e_from, root, &m, SymlinkPolicy::Skip, &mut pending);

        assert_eq!(out, vec![WatchEvent::Deleted(gone)]);
        assert!(pending.contains_key(&1), "the fresh From is now buffered");
        assert!(!pending.contains_key(&99), "the expired From was drained");
    }

    #[test]
    fn convert_move_into_a_trash_inside_the_root_is_a_deletion() {
        let m = default_matcher();
        let root = Path::new("/x");
        let file = root.join("a.txt");
        let trashed = root.join(".Trash-1000/files/a.txt");
        let rename = |mode, tracker, paths: &[&Path]| {
            name_event(
                EventKind::Modify(ModifyKind::Name(mode)),
                Some(tracker),
                paths,
            )
        };
        let mut pending = HashMap::new();
        let mut convert =
            |ev: &notify::Event| convert_event(ev, root, &m, SymlinkPolicy::Skip, &mut pending);

        assert_eq!(convert(&rename(RenameMode::From, 1, &[&file])), vec![]);
        assert_eq!(
            convert(&rename(RenameMode::To, 1, &[&trashed])),
            vec![WatchEvent::Deleted(file.clone())]
        );
        assert_eq!(
            convert(&rename(RenameMode::Both, 1, &[&file, &trashed])),
            vec![]
        );

        // Restored from there: a plain creation.
        assert_eq!(convert(&rename(RenameMode::From, 2, &[&trashed])), vec![]);
        assert_eq!(
            convert(&rename(RenameMode::To, 2, &[&file])),
            vec![WatchEvent::Created(file)]
        );
    }

    /// On a quiet tree (no further fs events), the reaper task times an
    /// uncorrelated `From` out into a `Deleted` on its own.
    #[tokio::test]
    async fn reaper_times_out_uncorrelated_from_into_deleted() {
        let pending: SharedRenames = Arc::new(Mutex::new(HashMap::new()));
        let gone = PathBuf::from("/x/gone.txt");
        pending
            .lock()
            .unwrap()
            .insert(7, RenameSource::new(gone.clone()));

        let (tx, mut rx) = mpsc::unbounded_channel::<WatchEvent>();
        // ttl = 0 → the entry is stale on the first tick.
        let task = tokio::spawn(reap_renames(
            pending.clone(),
            default_matcher(),
            tx,
            Duration::ZERO,
            Duration::from_millis(10),
        ));

        let ev = tokio::time::timeout(Duration::from_millis(500), rx.recv())
            .await
            .expect("reaper should emit within the timeout")
            .expect("channel open");
        assert_eq!(ev, WatchEvent::Deleted(gone));
        assert!(
            pending.lock().unwrap().is_empty(),
            "the drained entry is removed from the buffer"
        );
        task.abort();
    }

    /// Defensive: a backend that emits `From` + `Both` without a separate `To`
    /// still resolves to a single `Renamed` via the `Both` arm.
    #[test]
    fn convert_from_then_both_without_to_resolves_via_both() {
        let m = default_matcher();
        let root = Path::new("/x");
        let from = root.join("a.txt");
        let to = root.join("b.txt");
        let mut pending = HashMap::new();
        let e_from = name_event(
            EventKind::Modify(ModifyKind::Name(RenameMode::From)),
            Some(21),
            &[&from],
        );
        let e_both = name_event(
            EventKind::Modify(ModifyKind::Name(RenameMode::Both)),
            Some(21),
            &[&from, &to],
        );
        assert_eq!(
            convert_event(&e_from, root, &m, SymlinkPolicy::Skip, &mut pending),
            vec![]
        );
        assert_eq!(
            convert_event(&e_both, root, &m, SymlinkPolicy::Skip, &mut pending),
            vec![WatchEvent::Renamed { from, to }]
        );
    }

    fn rename(mode: RenameMode, tracker: usize, paths: &[&Path]) -> notify::Event {
        name_event(
            EventKind::Modify(ModifyKind::Name(mode)),
            Some(tracker),
            paths,
        )
    }

    /// What inotify reports for `from` renamed to `to`, the disk being as it is now.
    fn convert_rename(
        root: &Path,
        tracker: usize,
        from: &Path,
        to: &Path,
        pending: &mut PendingRenames,
    ) -> Vec<WatchEvent> {
        let m = default_matcher();
        [
            rename(RenameMode::From, tracker, &[from]),
            rename(RenameMode::To, tracker, &[to]),
            rename(RenameMode::Both, tracker, &[from, to]),
        ]
        .iter()
        .flat_map(|ev| convert_event(ev, root, &m, SymlinkPolicy::Skip, pending))
        .collect()
    }

    /// The events the buffered sources expire into.
    fn expired(mut pending: PendingRenames) -> Vec<WatchEvent> {
        drain_stale_renames(&mut pending, Instant::now(), Duration::ZERO)
            .into_iter()
            .map(|p| deletion(p, &default_matcher()))
            .collect()
    }

    #[test]
    fn a_file_renamed_to_an_ignored_name_is_a_late_deletion() {
        let tmp = tempfile::tempdir().unwrap();
        let (from, to) = (tmp.path().join("a.txt"), tmp.path().join("a.txt~"));
        // Whether the backup is still there or not.
        for exists in [true, false] {
            if exists {
                std::fs::write(&to, b"x").unwrap();
            } else {
                std::fs::remove_file(&to).unwrap();
            }
            let mut pending = HashMap::new();
            assert_eq!(
                convert_rename(tmp.path(), 1, &from, &to, &mut pending),
                vec![]
            );
            assert_eq!(expired(pending), vec![WatchEvent::Deleted(from.clone())]);
        }
    }

    #[test]
    fn a_file_leaving_its_ignored_name_is_a_creation() {
        let tmp = tempfile::tempdir().unwrap();
        let (from, to) = (tmp.path().join("a.txt~"), tmp.path().join("a.txt"));
        std::fs::write(&to, b"x").unwrap();
        let mut pending = HashMap::new();
        assert_eq!(
            convert_rename(tmp.path(), 1, &from, &to, &mut pending),
            vec![WatchEvent::Created(to)]
        );
        assert!(pending.is_empty());
    }

    #[test]
    fn a_folder_is_renamed_whatever_its_names() {
        for (from, to) in [("d", "d~"), ("d~", "d"), ("d~", "e~")] {
            let tmp = tempfile::tempdir().unwrap();
            let (from, to) = (tmp.path().join(from), tmp.path().join(to));
            std::fs::create_dir(&to).unwrap();
            let mut pending = HashMap::new();
            assert_eq!(
                convert_rename(tmp.path(), 1, &from, &to, &mut pending),
                vec![WatchEvent::Renamed { from, to }]
            );
            assert!(pending.is_empty());
        }
    }

    /// Each rename is seen once the next ones are done.
    #[test]
    fn renames_of_a_folder_through_ignored_names_are_followed() {
        for (steps, first_exists) in [
            (["d", "d~", "e~", "f"], false),
            (["d~", "d", "e~", "f"], false),
            (["d", "d~", "e~", "f"], true),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let [first, second, _, last] = steps.map(|s| tmp.path().join(s));
            std::fs::create_dir(&last).unwrap();
            if first_exists {
                std::fs::create_dir(&first).unwrap();
            }
            let mut pending = HashMap::new();
            let mut events = Vec::new();
            for (tracker, step) in steps.windows(2).enumerate() {
                let (from, to) = (tmp.path().join(step[0]), tmp.path().join(step[1]));
                events.extend(convert_rename(
                    tmp.path(),
                    tracker,
                    &from,
                    &to,
                    &mut pending,
                ));
            }
            // Something new at the first path does not leave with the folder.
            let (from, left) = if first_exists {
                (second, vec![WatchEvent::Deleted(first)])
            } else {
                (first, vec![])
            };
            assert_eq!(events, vec![WatchEvent::Renamed { from, to: last }]);
            assert_eq!(expired(pending), left);
        }
    }

    #[test]
    fn a_source_with_an_ignored_name_can_only_be_the_deletion_of_a_folder() {
        let root = Path::new("/x");
        let from = root.join("d~");
        let gone = vec![WatchEvent::DeletedIfDir(from.clone())];

        let mut pending = HashMap::new();
        let next = root.join("already-renamed-again");
        assert_eq!(convert_rename(root, 1, &from, &next, &mut pending), vec![]);
        assert_eq!(expired(pending), gone);

        let trashed = root.join(".Trash-1000/files/d~");
        let mut pending = HashMap::new();
        assert_eq!(convert_rename(root, 1, &from, &trashed, &mut pending), gone);
        assert!(pending.is_empty());
    }

    #[test]
    fn what_is_staged_in_any_folder_is_no_event() {
        use notify::event::CreateKind;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let staging = root.join("disk/.air-drive-partial");
        std::fs::create_dir_all(&staging).unwrap();
        let (staged, placed) = (staging.join("a.txt"), root.join("disk/a.txt"));
        for path in [&staged, &placed] {
            std::fs::write(path, b"content").unwrap();
        }
        let mut pending = HashMap::new();
        let none = build_ignore_matcher(&[]).unwrap();
        for (path, events) in [
            (&staging, vec![]),
            (&staged, vec![]),
            (&placed, vec![WatchEvent::Created(placed.clone())]),
        ] {
            let created =
                notify::Event::new(EventKind::Create(CreateKind::Any)).add_path(path.clone());
            let skip = SymlinkPolicy::Skip;
            assert_eq!(
                convert_event(&created, root, &none, skip, &mut pending),
                events
            );
        }
    }

    #[test]
    fn a_folder_with_an_ignored_name_is_created_and_deleted() {
        use notify::event::{CreateKind, RemoveKind};
        let tmp = tempfile::tempdir().unwrap();
        let (dir, file) = (tmp.path().join("d~"), tmp.path().join("a.txt~"));
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(&file, b"x").unwrap();
        let m = default_matcher();
        let convert = |kind, path: &Path| {
            convert_event(
                &name_event(kind, None, &[path]),
                tmp.path(),
                &m,
                SymlinkPolicy::Skip,
                &mut HashMap::new(),
            )
        };

        assert_eq!(
            convert(EventKind::Create(CreateKind::Folder), &dir),
            vec![WatchEvent::Created(dir.clone())]
        );
        assert_eq!(convert(EventKind::Create(CreateKind::File), &file), vec![]);

        std::fs::remove_dir(&dir).unwrap();
        std::fs::remove_file(&file).unwrap();
        for (kind, path) in [(RemoveKind::Folder, dir), (RemoveKind::File, file)] {
            assert_eq!(
                convert(EventKind::Remove(kind), &path),
                vec![WatchEvent::DeletedIfDir(path)]
            );
        }
    }

    /// Plain create / modify / delete still map straight through.
    #[test]
    fn convert_create_modify_delete_pass_through() {
        use notify::event::{DataChange, ModifyKind};
        let m = default_matcher();
        let root = Path::new("/x");
        let p = root.join("f.txt");
        let mut pending = HashMap::new();

        let create = name_event(
            EventKind::Create(notify::event::CreateKind::File),
            None,
            &[&p],
        );
        assert_eq!(
            convert_event(&create, root, &m, SymlinkPolicy::Skip, &mut pending),
            vec![WatchEvent::Created(p.clone())]
        );
        let modify = name_event(
            EventKind::Modify(ModifyKind::Data(DataChange::Any)),
            None,
            &[&p],
        );
        assert_eq!(
            convert_event(&modify, root, &m, SymlinkPolicy::Skip, &mut pending),
            vec![WatchEvent::Modified(p.clone())]
        );
        let remove = name_event(
            EventKind::Remove(notify::event::RemoveKind::File),
            None,
            &[&p],
        );
        assert_eq!(
            convert_event(&remove, root, &m, SymlinkPolicy::Skip, &mut pending),
            vec![WatchEvent::Deleted(p)]
        );
    }

    /// End-to-end against the real inotify backend: a within-tree rename must
    /// surface as `Renamed`, not `Created`/`Modified`. This is the regression
    /// guard for the folder-rename bug the e2e suite caught (#7).
    #[tokio::test]
    async fn watcher_emits_renamed_for_within_tree_rename() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("a.txt"), b"hi").unwrap();
        let (_w, mut rx) =
            Watcher::start(tmp.path(), default_matcher(), SymlinkPolicy::Skip).unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        std::fs::rename(tmp.path().join("a.txt"), tmp.path().join("b.txt")).unwrap();

        let verdict = async {
            loop {
                match rx.recv().await {
                    Some(WatchEvent::Renamed { from, to })
                        if from.ends_with("a.txt") && to.ends_with("b.txt") =>
                    {
                        return true;
                    }
                    // The bug manifested as a spurious Created/Modified on the
                    // destination instead of a Renamed.
                    Some(WatchEvent::Created(p)) | Some(WatchEvent::Modified(p))
                        if p.ends_with("b.txt") =>
                    {
                        return false;
                    }
                    Some(_) => continue,
                    None => return false,
                }
            }
        };
        let ok = tokio::time::timeout(Duration::from_secs(2), verdict)
            .await
            .unwrap_or(false);
        assert!(
            ok,
            "within-tree rename must surface as Renamed, not Created/Modified"
        );
    }

    #[tokio::test]
    async fn watcher_emits_deleted_when_file_removed() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("b.txt"), b"hi").unwrap();
        let (_w, mut rx) =
            Watcher::start(tmp.path(), default_matcher(), SymlinkPolicy::Skip).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        std::fs::remove_file(tmp.path().join("b.txt")).unwrap();
        // Drain until we see Deleted (the platform may emit Modified first).
        let saw_delete = async {
            loop {
                match rx.recv().await {
                    Some(WatchEvent::Deleted(p)) if p.ends_with("b.txt") => return true,
                    Some(_) => continue,
                    None => return false,
                }
            }
        };
        let ok = tokio::time::timeout(Duration::from_secs(2), saw_delete)
            .await
            .unwrap_or(false);
        assert!(ok, "expected Deleted event for b.txt");
    }

    #[tokio::test]
    async fn watcher_skips_symlinks() {
        let tmp = tempfile::tempdir().unwrap();
        let target = tmp.path().join("target.txt");
        std::fs::write(&target, b"t").unwrap();
        let link = tmp.path().join("link.txt");

        let (_w, mut rx) =
            Watcher::start(tmp.path(), default_matcher(), SymlinkPolicy::Skip).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Create a symlink — the create event should be filtered out.
        std::os::unix::fs::symlink(&target, &link).unwrap();

        // Anything we receive within 500 ms MUST be for `target.txt` (created
        // before the watcher started) or unrelated. The symlink path itself
        // must NOT appear.
        let result = tokio::time::timeout(Duration::from_millis(500), async {
            loop {
                match rx.recv().await {
                    Some(ev) => {
                        if ev.path().ends_with("link.txt") {
                            return Some(ev);
                        }
                    }
                    None => return None,
                }
            }
        })
        .await;
        assert!(
            result.is_err() || result.unwrap().is_none(),
            "symlink event should be filtered out"
        );
    }
}
