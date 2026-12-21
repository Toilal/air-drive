//! 200 ms event debounce per logical path.
//!
//! Why: editor saves are a typical source of bursts. `vim` for instance writes
//! through a tempfile + rename, producing `Create` + `Remove` + `Create` on the
//! same logical path within a few ms. Re-uploading three times would be wasteful
//! and would briefly leave the daemon's view of the file out of sync. The
//! debouncer waits 200 ms after the *last* event for a path before forwarding
//! its final state.
//!
//! Algorithm: a single tokio task owns a `HashMap<PathBuf, Pending>`.
//! On each incoming event, the entry's deadline is bumped to `now + window`.
//! A `sleep_until` of the earliest deadline wakes the task to drain ready
//! entries, in the order they happened.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::watch::WatchEvent;

/// Default coalesce window — matches the spec's promise to react within 200 ms
/// of the last event in a burst.
pub const DEFAULT_WINDOW: Duration = Duration::from_millis(200);

struct Pending {
    event: WatchEvent,
    /// When it happened: for renames in a row, the first one.
    at: Instant,
    deadline: Instant,
}

/// Long-lived debounce task. Returns when the input channel closes (watcher
/// dropped). Drops the rest of any unflushed entries on close.
pub async fn run(
    mut rx: mpsc::Receiver<WatchEvent>,
    tx: mpsc::Sender<WatchEvent>,
    window: Duration,
) {
    let mut pending: HashMap<PathBuf, Pending> = HashMap::new();
    loop {
        let next_deadline = pending.values().map(|p| p.deadline).min();
        let sleep_target =
            next_deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(60));

        tokio::select! {
            biased;
            maybe_event = rx.recv() => {
                match maybe_event {
                    Some(ev) => {
                        let now = Instant::now();
                        let (event, at) = follow_rename(ev, now, &mut pending);
                        let deadline = now + window;
                        pending.insert(key_of(&event), Pending { event, at, deadline });
                    }
                    None => break,
                }
            }
            _ = tokio::time::sleep_until(sleep_target) => {
                let now = Instant::now();
                for event in take_due(&mut pending, now) {
                    if tx.send(event).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

/// What is due, in the order it happened. A file moved out of a folder must be reported
/// before the deletion of the folder: a rename comes out with it, due or not.
fn take_due(pending: &mut HashMap<PathBuf, Pending>, now: Instant) -> Vec<WatchEvent> {
    let deleted: Vec<PathBuf> = pending
        .values()
        .filter(|p| p.deadline <= now)
        .filter_map(|p| match &p.event {
            WatchEvent::Deleted(path) | WatchEvent::DeletedIfDir(path) => Some(path.clone()),
            _ => None,
        })
        .collect();
    let left_deleted = |event: &WatchEvent| match event {
        WatchEvent::Renamed { from, .. } => deleted.iter().any(|folder| from.starts_with(folder)),
        _ => false,
    };
    let mut due: Vec<(Instant, PathBuf)> = pending
        .iter()
        .filter(|(_, p)| p.deadline <= now || left_deleted(&p.event))
        .map(|(key, p)| (p.at, key.clone()))
        .collect();
    due.sort();
    due.iter()
        .filter_map(|(_, key)| pending.remove(key))
        .map(|p| p.event)
        .collect()
}

/// Make a single event of two renames in a row, `a` to `b` then `b` to `c`: the second
/// one would be looked up at a path that nothing recorded yet. They stay apart when
/// something else happened at `a` since. Returned with the time it happened.
fn follow_rename(
    ev: WatchEvent,
    now: Instant,
    pending: &mut HashMap<PathBuf, Pending>,
) -> (WatchEvent, Instant) {
    let WatchEvent::Renamed { from: middle, to } = &ev else {
        return (ev, now);
    };
    let Some(Pending {
        event: WatchEvent::Renamed { from, .. },
        at,
        ..
    }) = pending.get(middle)
    else {
        return (ev, now);
    };
    if pending.contains_key(from) {
        return (ev, now);
    }
    let (from, to, at) = (from.clone(), to.clone(), *at);
    pending.remove(middle);
    if from == to {
        (WatchEvent::Modified(to), at)
    } else {
        (WatchEvent::Renamed { from, to }, at)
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
        | WatchEvent::DeletedIfDir(p) => p.clone(),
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

    /// What comes out for these events in a burst, in any order.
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
        out.sort_by(|a, b| a.path().cmp(b.path()));
        out
    }

    #[tokio::test]
    async fn renames_in_a_row_are_one() {
        let renamed = |from: &str, to: &str| WatchEvent::Renamed {
            from: from.into(),
            to: to.into(),
        };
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
            [created, renamed("a", "b"), renamed("b", "c")]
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
        let deleted = WatchEvent::Deleted("d".into());
        for ev in [
            renamed("d/a", "tmp"),
            renamed("d2/a", "tmp2"),
            deleted.clone(),
        ] {
            raw_tx.send(ev).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        raw_tx.send(renamed("tmp", "b")).await.unwrap();
        raw_tx.send(renamed("tmp2", "b2")).await.unwrap();
        for expected in [renamed("d/a", "b"), deleted] {
            assert_eq!(out_rx.recv().await, Some(expected));
        }
        // Not concerned by the deletion: still open to a third rename.
        assert!(out_rx.try_recv().is_err());
        raw_tx.send(renamed("b2", "c2")).await.unwrap();
        assert_eq!(out_rx.recv().await, Some(renamed("d2/a", "c2")));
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
