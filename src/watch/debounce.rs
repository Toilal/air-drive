//! 200 ms event debounce per logical path.
//!
//! Why: editor saves are a typical source of bursts. `vim` for instance writes
//! through a tempfile + rename, producing `Create` + `Remove` + `Create` on the
//! same logical path within a few ms. Re-uploading three times would be wasteful
//! and would briefly leave the daemon's view of the file out of sync. The
//! debouncer waits 200 ms after the *last* event for a path before forwarding
//! its final state.
//!
//! Algorithm: a single tokio task owns the pending events, by path, each with a deadline.
//! On each incoming event, the entry's deadline is bumped to `now + window`.
//! A `sleep_until` of the earliest deadline wakes the task to drain ready
//! entries, in the order they happened. The deletion of a folder waits for the renames
//! out of it, which stay open to a further one: the files are no longer in the folder.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::watch::WatchEvent;

/// Default coalesce window — matches the spec's promise to react within 200 ms
/// of the last event in a burst.
pub const DEFAULT_WINDOW: Duration = Duration::from_millis(200);

/// Long-lived debounce task. Returns when the input channel closes (watcher
/// dropped). Drops the rest of any unflushed entries on close.
pub async fn run(
    mut rx: mpsc::Receiver<WatchEvent>,
    tx: mpsc::Sender<WatchEvent>,
    window: Duration,
) {
    let mut pending = Pending::default();
    // No later than the earliest deadline, which is only looked for on waking up: thousands of
    // entries can be pending when the start-up scan ends.
    let mut wake_at: Option<Instant> = None;
    loop {
        let sleep_target = wake_at.unwrap_or_else(|| Instant::now() + Duration::from_secs(60));

        tokio::select! {
            biased;
            maybe_event = rx.recv() => {
                match maybe_event {
                    Some(ev) => {
                        let deadline = Instant::now() + window;
                        take_in(ev, &mut pending, deadline);
                        wake_at.get_or_insert(deadline);
                    }
                    None => break,
                }
            }
            _ = tokio::time::sleep_until(sleep_target) => {
                for ev in pending.take_due(Some(Instant::now())) {
                    if tx.send(ev).await.is_err() {
                        return;
                    }
                }
                wake_at = pending.next_deadline();
            }
        }
    }
}

/// What [`run`] makes of these events when they come within the same window.
pub fn coalesce(events: Vec<WatchEvent>) -> Vec<WatchEvent> {
    let mut pending = Pending::default();
    let start = Instant::now();
    for (rank, ev) in (0..).zip(events) {
        take_in(ev, &mut pending, start + Duration::from_millis(rank));
    }
    pending.take_due(None)
}

/// The events held back, by path (see [`key_of`]), with their deadlines.
#[derive(Default)]
struct Pending {
    events: BTreeMap<PathBuf, (WatchEvent, Instant)>,
    /// The source of each rename, with its key in `events`.
    sources: BTreeSet<(PathBuf, PathBuf)>,
}

impl Pending {
    fn get(&self, path: &Path) -> Option<&WatchEvent> {
        self.events.get(path).map(|(ev, _)| ev)
    }

    fn insert(&mut self, ev: WatchEvent, deadline: Instant) {
        let key = key_of(&ev);
        self.remove(&key);
        if let WatchEvent::Renamed { from, .. } = &ev {
            self.sources.insert((from.clone(), key.clone()));
        }
        self.events.insert(key, (ev, deadline));
    }

    /// Report the deletion of `path`, unless something else is to be told about it.
    fn insert_deletion(&mut self, path: PathBuf, deadline: Instant) {
        if self.get(&path).is_none() {
            self.insert(WatchEvent::Deleted(path), deadline);
        }
    }

    fn remove(&mut self, path: &Path) -> Option<(WatchEvent, Instant)> {
        let (key, (ev, deadline)) = self.events.remove_entry(path)?;
        if let WatchEvent::Renamed { from, .. } = &ev {
            self.sources.remove(&(from.clone(), key));
        }
        Some((ev, deadline))
    }

    /// The keys of what happened below `folder`, renames out of it included. Paths sort by
    /// component: those below a folder follow it.
    fn keys_below(&self, folder: &Path) -> BTreeSet<PathBuf> {
        let after = (Bound::Excluded(folder), Bound::Unbounded);
        let at = self.events.range::<Path, _>(after).map(|(key, _)| key);
        let at = at.take_while(|key| key.starts_with(folder));
        let from = self.sources.range((folder.to_path_buf(), PathBuf::new())..);
        let from = from
            .take_while(|(source, _)| source.starts_with(folder))
            .filter(|(source, _)| source != folder)
            .map(|(_, key)| key);
        at.chain(from).cloned().collect()
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.events.values().map(|(_, deadline)| *deadline).min()
    }

    /// Take the events due at `now` out, or all of them, in the order they happened.
    fn take_due(&mut self, now: Option<Instant>) -> Vec<WatchEvent> {
        let mut due: Vec<(Instant, bool, PathBuf)> = self
            .events
            .iter()
            .filter(|(_, (_, deadline))| now.is_none_or(|now| *deadline <= now))
            .map(|(key, (ev, deadline))| (*deadline, is_deletion(ev), key.clone()))
            .collect();
        due.sort();
        due.into_iter()
            .filter_map(|(.., key)| self.remove(&key))
            .map(|(ev, _)| ev)
            .collect()
    }
}

fn take_in(ev: WatchEvent, pending: &mut Pending, deadline: Instant) {
    if let Some(ev) = combine(ev, pending, deadline) {
        if let WatchEvent::Renamed { from, .. } = &ev {
            hold_deletion_above(from, deadline, pending);
        }
        pending.insert(ev, deadline);
    }
}

/// Combine `ev` with the renames still in `pending`, which must all reach the reconciler:
/// they are what tells which item is at a new path. `None` when `ev` adds nothing.
fn combine(ev: WatchEvent, pending: &mut Pending, deadline: Instant) -> Option<WatchEvent> {
    // What happens to the synced folder itself is not to hide that events were lost in it.
    if let Some(WatchEvent::Lost(_)) = pending.get(ev.path())
        && !matches!(ev, WatchEvent::Lost(_))
    {
        return None;
    }
    let source = match pending.get(ev.path()) {
        Some(WatchEvent::Renamed { from, .. }) => Some(from.clone()),
        _ => None,
    };
    match (&ev, source) {
        (WatchEvent::Renamed { from, to }, source) => {
            carry_along(from, to, pending, deadline);
            // Something else was renamed there just before, and is gone.
            if let Some(replaced) = source {
                pending.insert_deletion(replaced, deadline);
            }
            Some(follow_rename(ev, pending))
        }
        (_, None) => Some(ev),
        // The reconciler checks the content of a renamed file.
        (WatchEvent::Created(_) | WatchEvent::Modified(_), Some(_)) => None,
        // Both are gone: what was renamed, and what it may have replaced. An event at the
        // source is about what took its place, and wins.
        (WatchEvent::Deleted(_) | WatchEvent::DeletedIfDir(_), Some(source)) => {
            pending.insert_deletion(source, deadline);
            Some(ev)
        }
        (WatchEvent::Lost(_) | WatchEvent::Checkpoint(_), Some(_)) => Some(ev),
    }
}

fn is_deletion(ev: &WatchEvent) -> bool {
    matches!(ev, WatchEvent::Deleted(_) | WatchEvent::DeletedIfDir(_))
}

/// Make the pending deletion of a folder above `path`, if any, wait until `deadline`.
fn hold_deletion_above(path: &Path, deadline: Instant, pending: &mut Pending) {
    for folder in path.ancestors().skip(1) {
        if let Some((ev, due)) = pending.events.get_mut(folder)
            && is_deletion(ev)
        {
            *due = deadline;
        }
    }
}

/// Give what just happened in a folder its paths in the renamed one, to be reported after
/// the rename.
fn carry_along(from: &Path, to: &Path, pending: &mut Pending, deadline: Instant) {
    let moved = |path: PathBuf| match path.strip_prefix(from) {
        Ok(rest) if !rest.as_os_str().is_empty() => to.join(rest),
        _ => path,
    };
    let keys = pending.keys_below(from);
    let mut inside: Vec<_> = keys.iter().filter_map(|key| pending.remove(key)).collect();
    inside.sort_by_key(|(_, deadline)| *deadline);
    let mut deadline = deadline;
    for (ev, _) in inside {
        let ev = match ev {
            WatchEvent::Created(path) => WatchEvent::Created(moved(path)),
            WatchEvent::Modified(path) => WatchEvent::Modified(moved(path)),
            WatchEvent::Deleted(path) => WatchEvent::Deleted(moved(path)),
            WatchEvent::DeletedIfDir(path) => WatchEvent::DeletedIfDir(moved(path)),
            WatchEvent::Lost(path) => WatchEvent::Lost(moved(path)),
            WatchEvent::Checkpoint(path) => WatchEvent::Checkpoint(moved(path)),
            WatchEvent::Renamed { from, to } => WatchEvent::Renamed {
                from: moved(from),
                to: moved(to),
            },
        };
        deadline += Duration::from_nanos(1);
        if let WatchEvent::Renamed { from, .. } = &ev {
            hold_deletion_above(from, deadline, pending);
        }
        pending.insert(ev, deadline);
    }
}

/// Make a single event of two renames in a row, `a` to `b` then `b` to `c`: the second
/// one would be looked up at a path that nothing recorded yet. They stay apart when
/// something else happened at `a` since.
fn follow_rename(ev: WatchEvent, pending: &mut Pending) -> WatchEvent {
    let WatchEvent::Renamed { from: middle, to } = &ev else {
        return ev;
    };
    let Some(WatchEvent::Renamed { from, .. }) = pending.get(middle) else {
        return ev;
    };
    if pending.get(from).is_some() {
        return ev;
    }
    let (from, to) = (from.clone(), to.clone());
    pending.remove(middle);
    if from == to {
        WatchEvent::Modified(to)
    } else {
        WatchEvent::Renamed { from, to }
    }
}

/// Choose the key under which to store a debounced event.
///
/// For rename events we key on the **destination** path. Successive events on
/// the same path (e.g. `Created` then a quick `Modified`) coalesce because they
/// share the key.
fn key_of(ev: &WatchEvent) -> PathBuf {
    match ev {
        WatchEvent::Created(p)
        | WatchEvent::Modified(p)
        | WatchEvent::Deleted(p)
        | WatchEvent::DeletedIfDir(p)
        | WatchEvent::Lost(p)
        | WatchEvent::Checkpoint(p) => p.clone(),
        WatchEvent::Renamed { to, .. } => to.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn coalesces_three_burst_events_to_one() {
        let (raw_tx, raw_rx) = mpsc::channel::<WatchEvent>(32);
        let (out_tx, mut out_rx) = mpsc::channel::<WatchEvent>(32);
        let task = tokio::spawn(run(raw_rx, out_tx, Duration::from_millis(50)));

        let p = PathBuf::from("/tmp/burst.txt");
        raw_tx.send(WatchEvent::Created(p.clone())).await.unwrap();
        raw_tx.send(WatchEvent::Deleted(p.clone())).await.unwrap();
        raw_tx.send(WatchEvent::Created(p.clone())).await.unwrap();

        let ev = tokio::time::timeout(Duration::from_millis(300), out_rx.recv())
            .await
            .expect("timeout")
            .expect("channel open");
        assert_eq!(ev, WatchEvent::Created(p.clone()));

        // No second event should arrive in the next 50 ms (only one final state).
        let extra = tokio::time::timeout(Duration::from_millis(100), out_rx.recv()).await;
        assert!(extra.is_err(), "got unexpected second event: {extra:?}");

        drop(raw_tx);
        let _ = task.await;
    }

    /// The scan it starts then finds the rows as the events before left them.
    #[test]
    fn a_loss_comes_out_once_after_what_came_before() {
        let root = PathBuf::from("/r");
        let lost = || WatchEvent::Lost(root.clone());
        let of = |name: &str| root.join(name);
        let events = vec![
            WatchEvent::Modified(root.clone()),
            WatchEvent::Created(of("a")),
            lost(),
            WatchEvent::Modified(root.clone()),
            WatchEvent::Renamed {
                from: of("d"),
                to: of("e"),
            },
            lost(),
            WatchEvent::Deleted(root.clone()),
        ];
        let expected = [
            WatchEvent::Created(of("a")),
            WatchEvent::Renamed {
                from: of("d"),
                to: of("e"),
            },
            lost(),
        ];
        assert_eq!(coalesce(events), expected);
    }

    /// Going through all of them for each one would take minutes.
    #[tokio::test]
    async fn tens_of_thousands_of_renames_come_out_in_seconds() {
        const COUNT: usize = 30_000;
        let (raw_tx, raw_rx) = mpsc::channel::<WatchEvent>(COUNT);
        let (out_tx, mut out_rx) = mpsc::channel::<WatchEvent>(COUNT);
        for n in 0..COUNT {
            let ev = renamed(&format!("folder/a{n}"), &format!("folder/b{n}"));
            raw_tx.send(ev).await.unwrap();
        }
        let task = tokio::spawn(run(raw_rx, out_tx, DEFAULT_WINDOW));
        let all_out = async {
            for _ in 0..COUNT {
                out_rx.recv().await.unwrap();
            }
        };
        let in_time = tokio::time::timeout(Duration::from_secs(30), all_out).await;
        task.abort();
        assert_eq!(in_time, Ok(()));
    }

    #[tokio::test]
    async fn an_event_still_pending_when_another_comes_out_follows_after_its_own_window() {
        let (raw_tx, raw_rx) = mpsc::channel::<WatchEvent>(32);
        let (out_tx, mut out_rx) = mpsc::channel::<WatchEvent>(32);
        let task = tokio::spawn(run(raw_rx, out_tx, Duration::from_millis(200)));
        for path in ["a", "b"] {
            raw_tx.send(WatchEvent::Created(path.into())).await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        for path in ["a", "b"] {
            let ev = tokio::time::timeout(Duration::from_secs(5), out_rx.recv()).await;
            assert_eq!(ev, Ok(Some(WatchEvent::Created(path.into()))));
        }
        task.abort();
    }

    /// What comes out for these events in a burst, in order.
    async fn debounced(events: &[WatchEvent]) -> Vec<WatchEvent> {
        let (raw_tx, raw_rx) = mpsc::channel::<WatchEvent>(32);
        let (out_tx, mut out_rx) = mpsc::channel::<WatchEvent>(32);
        for ev in events {
            raw_tx.send(ev.clone()).await.unwrap();
        }
        let task = tokio::spawn(run(raw_rx, out_tx, Duration::from_millis(50)));
        let mut out = Vec::new();
        while let Ok(Some(ev)) =
            tokio::time::timeout(Duration::from_millis(500), out_rx.recv()).await
        {
            out.push(ev);
        }
        drop(raw_tx);
        let _ = task.await;
        assert_eq!(coalesce(events.to_vec()), out);
        out
    }

    fn renamed(from: &str, to: &str) -> WatchEvent {
        WatchEvent::Renamed {
            from: from.into(),
            to: to.into(),
        }
    }

    #[tokio::test]
    async fn a_rename_is_not_lost_to_what_happens_next_at_its_destination() {
        use WatchEvent::{Created, Deleted, Modified};
        let edited = [renamed("a", "b"), Modified("b".into())];
        assert_eq!(debounced(&edited).await, [renamed("a", "b")]);
        let deleted = [renamed("a", "b"), Deleted("b".into())];
        assert_eq!(
            debounced(&deleted).await,
            [Deleted("a".into()), Deleted("b".into())]
        );
        let replaced = [renamed("a", "c"), renamed("b", "c")];
        assert_eq!(
            debounced(&replaced).await,
            [renamed("b", "c"), Deleted("a".into())]
        );
        let recreated = [renamed("a", "b"), Created("a".into()), Deleted("b".into())];
        assert_eq!(
            debounced(&recreated).await,
            [Created("a".into()), Deleted("b".into())]
        );
    }

    #[tokio::test]
    async fn what_happened_in_a_folder_is_reported_after_its_rename() {
        use WatchEvent::{Created, Deleted, Modified};
        let burst = [
            Modified("d/a".into()),
            Deleted("d/b".into()),
            renamed("d/c", "d/sub/c"),
            renamed("d/out", "out"),
            Created("d2".into()),
            renamed("d", "e"),
            Created("e/new".into()),
        ];
        assert_eq!(
            debounced(&burst).await,
            [
                Created("d2".into()),
                renamed("d", "e"),
                Modified("e/a".into()),
                Deleted("e/b".into()),
                renamed("e/c", "e/sub/c"),
                renamed("e/out", "out"),
                Created("e/new".into()),
            ]
        );
    }

    #[tokio::test]
    async fn a_file_that_leaves_a_deleted_folder_for_a_renamed_one_comes_out_before() {
        use WatchEvent::Deleted;
        for from in ["p/x", "p/sub/x"] {
            let burst = [
                renamed(from, "d/x"),
                Deleted("p".into()),
                Deleted("other".into()),
                renamed("d", "e"),
            ];
            assert_eq!(
                debounced(&burst).await,
                [
                    Deleted("other".into()),
                    renamed("d", "e"),
                    renamed(from, "e/x"),
                    Deleted("p".into()),
                ]
            );
        }
    }

    #[tokio::test]
    async fn renames_in_a_row_are_one() {
        let chain = [renamed("a", "b"), renamed("b", "c"), renamed("c", "d")];
        assert_eq!(debounced(&chain).await, [renamed("a", "d")]);
        let undone = [renamed("a", "b"), renamed("b", "a")];
        assert_eq!(debounced(&undone).await, [WatchEvent::Modified("a".into())]);
        let unrelated = [renamed("a", "b"), renamed("c", "d")];
        assert_eq!(debounced(&unrelated).await, unrelated);

        let created = WatchEvent::Created("a".into());
        let replaced = [renamed("a", "b"), created.clone(), renamed("b", "c")];
        assert_eq!(
            debounced(&replaced).await,
            [renamed("a", "b"), created, renamed("b", "c")]
        );
    }

    /// All due at once.
    #[tokio::test]
    async fn events_come_out_in_the_order_they_happened() {
        let (raw_tx, raw_rx) = mpsc::channel::<WatchEvent>(32);
        let (out_tx, mut out_rx) = mpsc::channel::<WatchEvent>(32);
        let events: Vec<_> = (0..20)
            .map(|i| WatchEvent::Deleted(format!("/tmp/{i}").into()))
            .collect();
        for ev in &events {
            raw_tx.send(ev.clone()).await.unwrap();
        }
        let task = tokio::spawn(run(raw_rx, out_tx, Duration::from_millis(50)));
        let mut out = Vec::new();
        while out.len() < events.len() {
            out.push(out_rx.recv().await.unwrap());
        }
        assert_eq!(out, events);
        drop(raw_tx);
        let _ = task.await;
    }

    #[tokio::test]
    async fn a_file_renamed_again_after_its_folder_is_deleted_comes_out_before() {
        let (raw_tx, raw_rx) = mpsc::channel::<WatchEvent>(32);
        let (out_tx, mut out_rx) = mpsc::channel::<WatchEvent>(32);
        let task = tokio::spawn(run(raw_rx, out_tx, Duration::from_millis(400)));
        let renamed = |from: &str, to: &str| WatchEvent::Renamed {
            from: from.into(),
            to: to.into(),
        };
        let deleted = |path: &str| WatchEvent::Deleted(path.into());
        for ev in [renamed("d/sub/a", "tmp"), deleted("d"), deleted("x")] {
            raw_tx.send(ev).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        // The folder where the file ends up is there first.
        raw_tx.send(renamed("r", "e")).await.unwrap();
        raw_tx.send(renamed("tmp", "e/a")).await.unwrap();
        for expected in [
            deleted("x"),
            renamed("r", "e"),
            renamed("d/sub/a", "e/a"),
            deleted("d"),
        ] {
            assert_eq!(out_rx.recv().await, Some(expected));
        }
        drop(raw_tx);
        let _ = task.await;
    }

    #[tokio::test]
    async fn distinct_paths_each_get_one_event() {
        let (raw_tx, raw_rx) = mpsc::channel::<WatchEvent>(32);
        let (out_tx, mut out_rx) = mpsc::channel::<WatchEvent>(32);
        let task = tokio::spawn(run(raw_rx, out_tx, Duration::from_millis(50)));

        let a = PathBuf::from("/tmp/a.txt");
        let b = PathBuf::from("/tmp/b.txt");
        raw_tx.send(WatchEvent::Created(a.clone())).await.unwrap();
        raw_tx.send(WatchEvent::Created(b.clone())).await.unwrap();

        let mut seen = Vec::new();
        for _ in 0..2 {
            seen.push(
                tokio::time::timeout(Duration::from_millis(300), out_rx.recv())
                    .await
                    .expect("timeout")
                    .expect("channel open"),
            );
        }
        assert!(seen.iter().any(|e| e.path() == a));
        assert!(seen.iter().any(|e| e.path() == b));

        drop(raw_tx);
        let _ = task.await;
    }
}
