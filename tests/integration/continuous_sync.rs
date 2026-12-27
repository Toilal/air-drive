//! Integration tests for continuous bidirectional sync.
//!
//! These tests exercise the `air-drive` binary's `start` command (without
//! `--initial-sync` because the cursor is pre-seeded) and assert that on-going
//! edits flow through both directions within the latency targets.
//!
//! Convention: every test stages the daemon-runs-against-already-converged state by
//! seeding `account`, `folder_mapping`, `drive_change_cursor`, and `sync_item` rows
//! before spawning the daemon. The daemon then enters the continuous loop (no
//! initial reconciliation needed).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;

use air_drive::engine::RemoteFile;
use air_drive::reconcile::conflict;
use air_drive::state::Db;
use air_drive::state::items::{self, SyncItem};
use air_drive::state::mapping::MappingId;
use common::{
    ChangeEntry, DaemonProcess, DriveMock, FsFixture, fs_fixture, wait_until, with_state_db,
};

const T_LOCAL_TO_REMOTE: Duration = Duration::from_secs(15);
const T_REMOTE_TO_LOCAL: Duration = Duration::from_secs(60);
const T_RECOVERY: Duration = Duration::from_secs(60);
/// The retries of the start, then those of the first poll.
const T_OFFLINE_START: Duration = Duration::from_secs(120);

/// Well over what the daemon can take to ask Drive again once it is back: up to 20 s between two
/// tries of a request, and a minute for an operation put back just before.
const T_DRIVE_BACK: Duration = Duration::from_secs(120);

/// Longer than a deletion reported late (1 s) takes to be debounced and executed.
const SETTLE: Duration = Duration::from_secs(3);

// ---------------------------------------------------------------------------
// local create propagates to Drive
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_1_local_create_propagates() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(&fx, &mock, &root_id, &[]);

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Create a brand-new local file. The daemon's watcher should pick it up,
    // debounce, and enqueue an upload.
    std::fs::write(fx.local_dir.join("hello.txt"), b"hello continuous").unwrap();

    let converged = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = mock.state.lock().unwrap();
        st.descendants(&root_id)
            .iter()
            .any(|(p, f)| p == "hello.txt" && f.content == b"hello continuous")
    })
    .await;
    assert!(
        converged,
        "hello.txt should have reached Drive within {T_LOCAL_TO_REMOTE:?}; alive? {:?}",
        daemon.poll_alive()
    );
    let settled = wait_until(T_LOCAL_TO_REMOTE, || async {
        item_state(&fx, "hello.txt").as_deref() == Some("synced")
    })
    .await;
    assert!(
        settled,
        "uploaded hello.txt must be marked synced, got {:?}",
        item_state(&fx, "hello.txt")
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// local modify propagates (md5 changes on Drive)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_1_local_modify_propagates() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let original = b"v1 -- original";
    let remote_id = mock.insert_file(Some(&root_id), "report.txt", original);

    let fx = fs_fixture();
    fx.populate_local(&[("report.txt", original)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(
        &fx,
        &mock,
        &root_id,
        &[SyncedItem {
            relative_path: "report.txt",
            remote_id: &remote_id,
            content: original,
        }],
    );

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    let new_content = b"v2 -- edited locally";
    std::fs::write(fx.local_dir.join("report.txt"), new_content).unwrap();

    let new_md5 = common::hex_md5(new_content);
    let converged = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = mock.state.lock().unwrap();
        st.files
            .get(&remote_id)
            .map(|f| f.md5 == new_md5)
            .unwrap_or(false)
    })
    .await;
    assert!(
        converged,
        "Drive should see the new md5 within {T_LOCAL_TO_REMOTE:?}; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// local delete propagates
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_1_local_delete_propagates() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let content = b"about to disappear";
    let remote_id = mock.insert_file(Some(&root_id), "ephemeral.txt", content);

    let fx = fs_fixture();
    fx.populate_local(&[("ephemeral.txt", content)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(
        &fx,
        &mock,
        &root_id,
        &[SyncedItem {
            relative_path: "ephemeral.txt",
            remote_id: &remote_id,
            content,
        }],
    );

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    std::fs::remove_file(fx.local_dir.join("ephemeral.txt")).unwrap();

    let trashed = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = mock.state.lock().unwrap();
        // Default policy is recoverable: the remote file stays in `files` but is
        // flagged trashed, rather than being permanently removed.
        st.files.get(&remote_id).is_some_and(|f| f.trashed)
    })
    .await;
    assert!(
        trashed,
        "remote file should be trashed within {T_LOCAL_TO_REMOTE:?}; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// local delete of a file the user does NOT own → remove from My Drive
// ---------------------------------------------------------------------------

/// Deleting locally a file the user doesn't own can't trash it on Drive (403).
/// The daemon falls back to "Remove from My Drive": the file loses its parent
/// and leaves the synced folder, but is NOT trashed — the owner keeps it.
#[tokio::test]
async fn us2_1b_local_delete_of_non_owned_file_removes_from_my_drive() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let content = b"shared with me";
    let remote_id = mock.insert_file(Some(&root_id), "shared.txt", content);
    // Shared with the user, not owned: a trash is forbidden, but the user can
    // still unlink it from their own Drive.
    mock.set_unowned(&remote_id, true);

    let fx = fs_fixture();
    fx.populate_local(&[("shared.txt", content)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(
        &fx,
        &mock,
        &root_id,
        &[SyncedItem {
            relative_path: "shared.txt",
            remote_id: &remote_id,
            content,
        }],
    );

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;
    std::fs::remove_file(fx.local_dir.join("shared.txt")).unwrap();

    let unlinked = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = mock.state.lock().unwrap();
        st.files
            .get(&remote_id)
            .is_some_and(|f| f.parent_id.is_none() && !f.trashed)
    })
    .await;
    assert!(
        unlinked,
        "non-owned file should be removed from My Drive (parent cleared), not trashed; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;

    // No longer in our tree → no sync_item row.
    with_state_db(&fx, |conn| {
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sync_item WHERE remote_id = ?1",
                rusqlite::params![remote_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 0, "the unlinked file should no longer be tracked");
    });
}

/// When the user owns neither the file nor its containing folder, even "Remove
/// from My Drive" is refused. The daemon must not loop forever: it marks the
/// item `skipped` and leaves the file untouched on Drive.
#[tokio::test]
async fn us2_1c_local_delete_of_unremovable_non_owned_file_is_skipped() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let content = b"in a shared folder";
    let remote_id = mock.insert_file(Some(&root_id), "locked.txt", content);
    // Not owned AND not removable: both trash and removeParents are refused.
    mock.set_unowned(&remote_id, false);

    let fx = fs_fixture();
    fx.populate_local(&[("locked.txt", content)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(
        &fx,
        &mock,
        &root_id,
        &[SyncedItem {
            relative_path: "locked.txt",
            remote_id: &remote_id,
            content,
        }],
    );

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;
    std::fs::remove_file(fx.local_dir.join("locked.txt")).unwrap();

    let skipped = wait_until(T_LOCAL_TO_REMOTE, || async {
        with_state_db(&fx, |conn| {
            conn.query_row(
                "SELECT state FROM sync_item WHERE remote_id = ?1",
                rusqlite::params![remote_id],
                |r| r.get::<_, String>(0),
            )
            .ok()
        }) == Some("skipped".to_string())
    })
    .await;
    assert!(
        skipped,
        "an unremovable non-owned file should be marked skipped; alive? {:?}",
        daemon.poll_alive()
    );

    // The file is untouched on Drive: still parented, not trashed.
    {
        let st = mock.state.lock().unwrap();
        let f = st.files.get(&remote_id).expect("file still on Drive");
        assert_eq!(
            f.parent_id.as_deref(),
            Some(root_id.as_str()),
            "parent must be intact"
        );
        assert!(!f.trashed, "file must not be trashed");
    }
    // And the delete op was consumed, not left retrying forever.
    let consumed = wait_until(T_LOCAL_TO_REMOTE, || async {
        with_state_db(&fx, |conn| {
            conn.query_row("SELECT COUNT(*) FROM pending_operation", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
                == 0
        })
    })
    .await;
    assert!(
        consumed,
        "the delete op must be consumed, not retried forever"
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// local rename propagates via `moveto`, NOT a re-upload
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_3_local_rename_uses_moveto_not_reupload() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let content = b"renaming test payload";
    let remote_id = mock.insert_file(Some(&root_id), "old-name.txt", content);

    let fx = fs_fixture();
    fx.populate_local(&[("old-name.txt", content)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(
        &fx,
        &mock,
        &root_id,
        &[SyncedItem {
            relative_path: "old-name.txt",
            remote_id: &remote_id,
            content,
        }],
    );

    let uploads_before = mock.upload_count().await;
    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    std::fs::rename(
        fx.local_dir.join("old-name.txt"),
        fx.local_dir.join("new-name.txt"),
    )
    .unwrap();

    let renamed = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = mock.state.lock().unwrap();
        st.files
            .get(&remote_id)
            .map(|f| f.name == "new-name.txt")
            .unwrap_or(false)
    })
    .await;
    assert!(
        renamed,
        "rename should reach Drive within {T_LOCAL_TO_REMOTE:?}; alive? {:?}",
        daemon.poll_alive()
    );

    let uploads_after = mock.upload_count().await;
    assert_eq!(
        uploads_after, uploads_before,
        "a rename MUST NOT trigger files.create — that would re-upload the bytes. \
         before={uploads_before}, after={uploads_after}"
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// moving a file across subfolders propagates
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_4_subfolder_move_propagates() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let dir_a = mock.insert_folder(Some(&root_id), "A");
    let dir_b = mock.insert_folder(Some(&root_id), "B");
    let content = b"moving payload";
    let remote_id = mock.insert_file(Some(&dir_a), "movable.txt", content);

    let fx = fs_fixture();
    fx.populate_local(&[("A/movable.txt", content)]);
    std::fs::create_dir_all(fx.local_dir.join("B")).unwrap();
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state_with_dirs(
        &fx,
        &mock,
        &root_id,
        &[("A", dir_a.as_str()), ("B", dir_b.as_str())],
        &[SyncedItem {
            relative_path: "A/movable.txt",
            remote_id: &remote_id,
            content,
        }],
    );

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    std::fs::rename(
        fx.local_dir.join("A/movable.txt"),
        fx.local_dir.join("B/movable.txt"),
    )
    .unwrap();

    let moved = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = mock.state.lock().unwrap();
        st.files
            .get(&remote_id)
            .map(|f| f.parent_id.as_deref() == Some(dir_b.as_str()))
            .unwrap_or(false)
    })
    .await;
    assert!(
        moved,
        "subfolder move should reach Drive within {T_LOCAL_TO_REMOTE:?}; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// remote create propagates locally
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_2_remote_create_propagates_locally() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(&fx, &mock, &root_id, &[]);

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    let payload = b"appeared on Drive while daemon was running";
    mock.insert_file(Some(&root_id), "remote-create.txt", payload);

    let appeared = wait_until(T_REMOTE_TO_LOCAL, || async {
        std::fs::read(fx.local_dir.join("remote-create.txt"))
            .map(|got| got == payload)
            .unwrap_or(false)
    })
    .await;
    assert!(
        appeared,
        "remote create should land locally within {T_REMOTE_TO_LOCAL:?}; alive? {:?}",
        daemon.poll_alive()
    );
    let settled = wait_until(T_REMOTE_TO_LOCAL, || async {
        item_state(&fx, "remote-create.txt").as_deref() == Some("synced")
    })
    .await;
    assert!(
        settled,
        "downloaded remote-create.txt must be marked synced, got {:?}",
        item_state(&fx, "remote-create.txt")
    );
    daemon.shutdown().await;
}

/// 255 bytes is the longest name that file systems take, whatever a download is staged under.
#[tokio::test]
async fn us2_2_remote_file_with_the_longest_name_is_downloaded() {
    let name = format!("{}.txt", "a".repeat(251));
    let s = Synced::start(&[]).await;
    s.mock.insert_file(Some(&s.root_id), &name, b"v0");
    s.converges(&[(&name, "new", V0)]).await;
}

// ---------------------------------------------------------------------------
// nested remote create propagates to the matching local subfolder
// (regression: the poller used to flatten the path to `<file_name>` instead
// of walking the parent chain back to the watched root)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_2_nested_remote_create_propagates_with_full_path() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let docs = mock.insert_folder(Some(&root_id), "docs");
    let notes = mock.insert_folder(Some(&docs), "notes");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(&fx, &mock, &root_id, &[]);

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Create a file two levels deep on Drive. It must land at
    // `<local_dir>/docs/notes/alpha.md`, NOT `<local_dir>/alpha.md`.
    let payload = b"deep payload";
    mock.insert_file(Some(&notes), "alpha.md", payload);

    let landed = wait_until(T_REMOTE_TO_LOCAL, || async {
        std::fs::read(fx.local_dir.join("docs/notes/alpha.md"))
            .map(|got| got == payload)
            .unwrap_or(false)
    })
    .await;
    assert!(
        landed,
        "nested remote create should land at docs/notes/alpha.md within {T_REMOTE_TO_LOCAL:?}; alive? {:?}",
        daemon.poll_alive()
    );

    // And NOT at the flattened path.
    assert!(
        !fx.local_dir.join("alpha.md").exists(),
        "regression: file ended up flattened at the root instead of under docs/notes/"
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// remote modify propagates locally
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_2_remote_modify_propagates_locally() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let original = b"v1";
    let remote_id = mock.insert_file(Some(&root_id), "doc.txt", original);

    let fx = fs_fixture();
    fx.populate_local(&[("doc.txt", original)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(
        &fx,
        &mock,
        &root_id,
        &[SyncedItem {
            relative_path: "doc.txt",
            remote_id: &remote_id,
            content: original,
        }],
    );

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Edit the file on the mock — simulates a Drive web-UI edit.
    let new_payload = b"v2 -- modified on Drive";
    {
        let mut st = mock.state.lock().unwrap();
        let f = st.files.get_mut(&remote_id).unwrap();
        f.content = new_payload.to_vec();
        f.md5 = common::hex_md5(new_payload);
        let id = f.id.clone();
        st.change_log.push(common::ChangeEntry {
            file_id: id,
            removed: false,
        });
    }

    let updated = wait_until(T_REMOTE_TO_LOCAL, || async {
        std::fs::read(fx.local_dir.join("doc.txt"))
            .map(|got| got == new_payload)
            .unwrap_or(false)
    })
    .await;
    assert!(
        updated,
        "local file should reflect Drive edit within {T_REMOTE_TO_LOCAL:?}; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// A re-delivered remote modify (the change feed hands us the same change again
// after we already applied it, before the sync_item fingerprint was persisted)
// must NOT open a spurious conflict: on disk the file already equals the remote.
// Regression for the false-positive conflict the combined startup matrix flaked
// on.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us3_3_redelivered_remote_modify_does_not_conflict() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");

    // Remote AND local already hold the NEW bytes ("v2"), but the sync_item still
    // remembers the OLD fingerprint ("v1") — exactly the window between a
    // Download landing on disk and the dispatcher persisting the new md5.
    let new_bytes = b"v2 -- already applied on disk";
    let remote_id = mock.insert_file(Some(&root_id), "doc.txt", new_bytes);

    let fx = fs_fixture();
    fx.populate_local(&[("doc.txt", new_bytes)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(
        &fx,
        &mock,
        &root_id,
        &[SyncedItem {
            relative_path: "doc.txt",
            remote_id: &remote_id,
            content: b"v1 -- stale fingerprint",
        }],
    );

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Re-deliver the doc.txt change, plus a sentinel create. Once the sentinel
    // lands locally we know the poller processed the whole batch (incl. doc.txt).
    let sentinel_id = mock.insert_file(Some(&root_id), "sentinel.txt", b"sentinel");
    {
        let mut st = mock.state.lock().unwrap();
        st.change_log.push(common::ChangeEntry {
            file_id: remote_id.clone(),
            removed: false,
        });
        st.change_log.push(common::ChangeEntry {
            file_id: sentinel_id,
            removed: false,
        });
    }

    let processed = wait_until(T_REMOTE_TO_LOCAL, || async {
        fx.local_dir.join("sentinel.txt").exists()
    })
    .await;
    assert!(
        processed,
        "the poller should process the batch (sentinel arrives); alive? {:?}",
        daemon.poll_alive()
    );

    // No conflict sibling was created for doc.txt, and its bytes are untouched.
    let conflict = std::fs::read_dir(&fx.local_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .any(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            n.starts_with("doc.") && n.contains(".conflict-")
        });
    assert!(
        !conflict,
        "a re-delivered remote modify whose bytes already match local must not open a conflict"
    );
    assert_eq!(
        std::fs::read(fx.local_dir.join("doc.txt")).unwrap(),
        new_bytes,
        "doc.txt content should be untouched"
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// remote delete propagates locally
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_2_remote_delete_propagates_locally() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let content = b"existed once";
    let remote_id = mock.insert_file(Some(&root_id), "doomed.txt", content);

    let fx = fs_fixture();
    fx.populate_local(&[("doomed.txt", content)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(
        &fx,
        &mock,
        &root_id,
        &[SyncedItem {
            relative_path: "doomed.txt",
            remote_id: &remote_id,
            content,
        }],
    );

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Delete on Drive directly — simulates "trashed in web UI".
    {
        let mut st = mock.state.lock().unwrap();
        st.files.remove(&remote_id);
        st.change_log.push(common::ChangeEntry {
            file_id: remote_id.clone(),
            removed: true,
        });
    }

    let gone = wait_until(T_REMOTE_TO_LOCAL, || async {
        !fx.local_dir.join("doomed.txt").exists()
    })
    .await;
    assert!(
        gone,
        "local file should be removed within {T_REMOTE_TO_LOCAL:?}; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// network drop, events queue, queue drains on recovery
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_5_drop_and_recover_drains_queue() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(&fx, &mock, &root_id, &[]);

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Inject ~30 s worth of failures (5 requests with the HTTP layer's 1 → 16 s
    // exponential backoff sums to ~31 s): the spec's drop-and-recover target.
    mock.fail_next_n(5);

    std::fs::write(fx.local_dir.join("queued-a.txt"), b"A").unwrap();
    std::fs::write(fx.local_dir.join("queued-b.txt"), b"B").unwrap();

    // While failures last we must see no file uploaded yet (or at most the bytes
    // that snuck through before the budget kicked in — we don't assert on this).

    // Wait a bit, then check that the queue has accumulated. We don't have a
    // clean way to inspect `pending_operation` from the test side without
    // re-implementing the rusqlite path, but the assertion below covers
    // convergence, which implicitly proves the queue drained.

    // After the budget exhausts, ops should retry and succeed. We allow ample
    // time because exponential backoff (1 → 16 s with jitter) means even a
    // moderate failure run takes a while.
    let drained = wait_until(T_DRIVE_BACK, || async {
        let st = mock.state.lock().unwrap();
        let names: Vec<String> = st
            .descendants(&root_id)
            .into_iter()
            .map(|(p, _)| p)
            .collect();
        names.iter().any(|n| n == "queued-a.txt") && names.iter().any(|n| n == "queued-b.txt")
    })
    .await;
    assert!(
        drained,
        "both queued files should converge once the mock is healthy; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// empty directory create propagates to Drive (folders as persistent items)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_6_local_empty_dir_create_propagates() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(&fx, &mock, &root_id, &[]);

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // An *empty* directory — no file inside to drag it along.
    std::fs::create_dir(fx.local_dir.join("newdir")).unwrap();

    let created = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = mock.state.lock().unwrap();
        st.files.values().any(|f| {
            f.is_folder() && f.name == "newdir" && f.parent_id.as_deref() == Some(root_id.as_str())
        })
    })
    .await;
    assert!(
        created,
        "empty dir should appear on Drive within {T_LOCAL_TO_REMOTE:?}; alive? {:?}",
        daemon.poll_alive()
    );
    let settled = wait_until(T_LOCAL_TO_REMOTE, || async {
        item_state(&fx, "newdir").as_deref() == Some("synced")
    })
    .await;
    assert!(
        settled,
        "newdir created on Drive must be marked synced, got {:?}",
        item_state(&fx, "newdir")
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// empty directory created on Drive propagates to a local mkdir
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_6_remote_empty_dir_create_propagates_locally() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(&fx, &mock, &root_id, &[]);

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    mock.insert_folder(Some(&root_id), "remotedir");

    let appeared = wait_until(T_REMOTE_TO_LOCAL, || async {
        fx.local_dir.join("remotedir").is_dir()
    })
    .await;
    assert!(
        appeared,
        "remote empty dir should land locally within {T_REMOTE_TO_LOCAL:?}; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// deleting a synced (empty) directory locally trashes the Drive folder
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_6_local_dir_delete_propagates() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(&fx, &mock, &root_id, &[]);

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Create the dir and let it converge to Drive (so it gets a persisted
    // sync_item with a remote_id to anchor the delete to).
    std::fs::create_dir(fx.local_dir.join("doomeddir")).unwrap();
    let created = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = mock.state.lock().unwrap();
        st.files
            .values()
            .any(|f| f.is_folder() && f.name == "doomeddir")
    })
    .await;
    assert!(
        created,
        "precondition: dir reached Drive; alive? {:?}",
        daemon.poll_alive()
    );

    // Now remove it locally — the delete must propagate to Drive.
    std::fs::remove_dir(fx.local_dir.join("doomeddir")).unwrap();
    let trashed = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = mock.state.lock().unwrap();
        // Recoverable default: the folder stays in `files`, flagged trashed.
        st.files
            .values()
            .any(|f| f.is_folder() && f.name == "doomeddir" && f.trashed)
    })
    .await;
    assert!(
        trashed,
        "remote folder should be trashed within {T_LOCAL_TO_REMOTE:?}; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// a folder trashed on Drive is removed locally
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_6_remote_dir_delete_propagates_locally() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(&fx, &mock, &root_id, &[]);

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Create a remote folder; let the daemon mirror it locally.
    let dir_id = mock.insert_folder(Some(&root_id), "remotedir");
    let appeared = wait_until(T_REMOTE_TO_LOCAL, || async {
        fx.local_dir.join("remotedir").is_dir()
    })
    .await;
    assert!(
        appeared,
        "precondition: remote dir mirrored locally; alive? {:?}",
        daemon.poll_alive()
    );

    // Trash it on Drive — the local directory must be removed.
    {
        let mut st = mock.state.lock().unwrap();
        st.files.remove(&dir_id);
        st.change_log.push(common::ChangeEntry {
            file_id: dir_id.clone(),
            removed: true,
        });
    }

    let gone = wait_until(T_REMOTE_TO_LOCAL, || async {
        !fx.local_dir.join("remotedir").exists()
    })
    .await;
    assert!(
        gone,
        "local dir should be removed within {T_REMOTE_TO_LOCAL:?}; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// trashing a NON-EMPTY folder on Drive removes the whole subtree locally
// (exercises the dispatcher's recursive remove_dir_all on DeleteLocal/dir)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_6_remote_nonempty_dir_delete_removes_subtree_locally() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(&fx, &mock, &root_id, &[]);

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // A folder with a file inside, both created on Drive and mirrored locally.
    let dir_id = mock.insert_folder(Some(&root_id), "box");
    mock.insert_file(Some(&dir_id), "inside.txt", b"contents");

    let mirrored = wait_until(T_REMOTE_TO_LOCAL, || async {
        fx.local_dir.join("box/inside.txt").is_file()
    })
    .await;
    assert!(
        mirrored,
        "precondition: box/inside.txt mirrored locally; alive? {:?}",
        daemon.poll_alive()
    );

    // Trash only the FOLDER on Drive (not the child) — the local side must remove
    // the whole subtree, child included, via remove_dir_all.
    {
        let mut st = mock.state.lock().unwrap();
        st.files.remove(&dir_id);
        st.change_log.push(common::ChangeEntry {
            file_id: dir_id.clone(),
            removed: true,
        });
    }

    let gone = wait_until(T_REMOTE_TO_LOCAL, || async {
        !fx.local_dir.join("box").exists()
    })
    .await;
    assert!(
        gone,
        "the non-empty local dir (and its child) should be removed within {T_REMOTE_TO_LOCAL:?}; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// renaming a folder locally moves it on Drive (no re-upload) and rewrites the
// descendant paths in the DB (folder rename/move, #7)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_7_local_dir_rename_propagates_without_reupload() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let docs_id = mock.insert_folder(Some(&root_id), "docs");
    let content = b"spec payload";
    let spec_id = mock.insert_file(Some(&docs_id), "spec.txt", content);

    let fx = fs_fixture();
    fx.populate_local(&[("docs/spec.txt", content)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state_with_dirs(
        &fx,
        &mock,
        &root_id,
        &[("docs", docs_id.as_str())],
        &[SyncedItem {
            relative_path: "docs/spec.txt",
            remote_id: &spec_id,
            content,
        }],
    );

    let uploads_before = mock.upload_count().await;
    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Rename the directory locally — filesystems emit a single rename event on the
    // folder, none on its descendants.
    std::fs::rename(fx.local_dir.join("docs"), fx.local_dir.join("documents")).unwrap();

    let renamed = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = mock.state.lock().unwrap();
        st.files
            .get(&docs_id)
            .map(|f| f.name == "documents")
            .unwrap_or(false)
    })
    .await;
    assert!(
        renamed,
        "folder rename should reach Drive within {T_LOCAL_TO_REMOTE:?}; alive? {:?}",
        daemon.poll_alive()
    );

    {
        let st = mock.state.lock().unwrap();
        // The child kept its id and its parent (the folder), i.e. it moved with the
        // folder rather than being re-created.
        let spec = st
            .files
            .get(&spec_id)
            .expect("spec.txt still exists on Drive");
        assert_eq!(spec.parent_id.as_deref(), Some(docs_id.as_str()));
    }
    // No re-upload: the rename is a metadata move, not a files.create.
    assert_eq!(
        mock.upload_count().await,
        uploads_before,
        "folder rename MUST NOT re-upload the child file"
    );
    daemon.shutdown().await;

    // Descendant paths were rewritten under the new prefix.
    with_state_db(&fx, |conn| {
        let dir_kind: String = conn
            .query_row(
                "SELECT kind FROM sync_item WHERE relative_path = 'documents'",
                [],
                |r| r.get(0),
            )
            .expect("renamed dir row 'documents' should exist");
        assert_eq!(dir_kind, "dir");
        let child_remote: Option<String> = conn
            .query_row(
                "SELECT remote_id FROM sync_item WHERE relative_path = 'documents/spec.txt'",
                [],
                |r| r.get(0),
            )
            .expect("descendant row should be rewritten to documents/spec.txt");
        assert_eq!(
            child_remote.as_deref(),
            Some(spec_id.as_str()),
            "descendant kept its remote_id (no re-upload)"
        );
        let old_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sync_item WHERE relative_path = 'docs' \
                 OR relative_path LIKE 'docs/%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            old_count, 0,
            "no rows should remain under the old 'docs' prefix"
        );
    });
}

// ---------------------------------------------------------------------------
// renaming a folder on Drive renames it locally and rewrites descendant paths
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_7_remote_dir_rename_propagates_locally() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let docs_id = mock.insert_folder(Some(&root_id), "docs");
    let content = b"spec payload";
    let spec_id = mock.insert_file(Some(&docs_id), "spec.txt", content);

    let fx = fs_fixture();
    fx.populate_local(&[("docs/spec.txt", content)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state_with_dirs(
        &fx,
        &mock,
        &root_id,
        &[("docs", docs_id.as_str())],
        &[SyncedItem {
            relative_path: "docs/spec.txt",
            remote_id: &spec_id,
            content,
        }],
    );

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Rename the folder on Drive (web-UI style): change its name + log the change.
    {
        let mut st = mock.state.lock().unwrap();
        st.files.get_mut(&docs_id).unwrap().name = "documents".to_string();
        st.change_log.push(common::ChangeEntry {
            file_id: docs_id.clone(),
            removed: false,
        });
    }

    let renamed = wait_until(T_REMOTE_TO_LOCAL, || async {
        fx.local_dir.join("documents/spec.txt").is_file() && !fx.local_dir.join("docs").exists()
    })
    .await;
    assert!(
        renamed,
        "folder rename should land locally within {T_REMOTE_TO_LOCAL:?}; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;

    // Child kept its content, and the DB rows were rewritten under the new prefix.
    assert_eq!(
        std::fs::read(fx.local_dir.join("documents/spec.txt")).unwrap(),
        content
    );
    with_state_db(&fx, |conn| {
        let child_remote: Option<String> = conn
            .query_row(
                "SELECT remote_id FROM sync_item WHERE relative_path = 'documents/spec.txt'",
                [],
                |r| r.get(0),
            )
            .expect("descendant row rewritten to documents/spec.txt");
        assert_eq!(child_remote.as_deref(), Some(spec_id.as_str()));
        let old_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sync_item WHERE relative_path = 'docs' \
                 OR relative_path LIKE 'docs/%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            old_count, 0,
            "no rows should remain under the old 'docs' prefix"
        );
    });
}

// ---------------------------------------------------------------------------
// `Docs` and `docs` are two folders on Linux: renaming one leaves the other
// alone, in the database as on Drive once the daemon has restarted
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
mod case_twin {
    use super::common::ChangeEntry;
    use super::*;

    enum RenamedFrom {
        Local,
        Drive,
    }

    /// `(relative_path, remote_id)` of every row, sorted by path.
    fn linked_rows(fx: &FsFixture) -> Vec<(String, String)> {
        with_state_db(fx, |conn| {
            conn.prepare("SELECT relative_path, remote_id FROM sync_item ORDER BY relative_path")
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .map(Result::unwrap)
                .collect()
        })
    }

    fn has_pending_operations(fx: &FsFixture) -> bool {
        with_state_db(fx, |conn| {
            conn.query_row("SELECT EXISTS (SELECT 1 FROM pending_operation)", [], |r| {
                r.get(0)
            })
            .unwrap()
        })
    }

    async fn renaming_a_folder_leaves_its_case_twin_alone(from: RenamedFrom) {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let upper = mock.insert_folder(Some(&root_id), "Docs");
        let upper_a = mock.insert_file(Some(&upper), "a.txt", b"upper a");
        let lower = mock.insert_folder(Some(&root_id), "docs");
        let lower_a = mock.insert_file(Some(&lower), "a.txt", b"lower a");
        let lower_b = mock.insert_file(Some(&lower), "b.txt", b"lower b");

        let fx = fs_fixture();
        fx.populate_local(&[
            ("Docs/a.txt", b"upper a" as &[u8]),
            ("docs/a.txt", b"lower a"),
            ("docs/b.txt", b"lower b"),
        ]);
        fx.write_default_config();
        fx.write_token_file();
        seed_synced_state_with_dirs(
            &fx,
            &mock,
            &root_id,
            &[("Docs", upper.as_str()), ("docs", lower.as_str())],
            &[
                SyncedItem {
                    relative_path: "Docs/a.txt",
                    remote_id: &upper_a,
                    content: b"upper a",
                },
                SyncedItem {
                    relative_path: "docs/a.txt",
                    remote_id: &lower_a,
                    content: b"lower a",
                },
                SyncedItem {
                    relative_path: "docs/b.txt",
                    remote_id: &lower_b,
                    content: b"lower b",
                },
            ],
        );
        let expected: Vec<(String, String)> = [
            ("Archive", &upper),
            ("Archive/a.txt", &upper_a),
            ("docs", &lower),
            ("docs/a.txt", &lower_a),
            ("docs/b.txt", &lower_b),
        ]
        .map(|(path, id)| (path.to_owned(), id.clone()))
        .to_vec();

        let daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;
        match from {
            RenamedFrom::Local => {
                std::fs::rename(fx.local_dir.join("Docs"), fx.local_dir.join("Archive")).unwrap();
            }
            RenamedFrom::Drive => {
                let mut st = mock.state.lock().unwrap();
                st.files.get_mut(&upper).unwrap().name = "Archive".to_owned();
                st.change_log.push(ChangeEntry {
                    file_id: upper.clone(),
                    removed: false,
                });
            }
        }
        let renamed = wait_until(T_REMOTE_TO_LOCAL, || async {
            linked_rows(&fx).iter().any(|(path, _)| path == "Archive")
        })
        .await;
        assert!(renamed, "the folder should be renamed in the database");
        daemon.shutdown().await;
        assert_eq!(linked_rows(&fx), expected);

        let daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;
        // The start-up scan is over and has queued everything it found to replay.
        let drained = wait_until(T_RECOVERY, || async { !has_pending_operations(&fx) }).await;
        assert!(drained, "the queue should be empty after the restart");
        daemon.shutdown().await;

        assert_eq!(mock.upload_count().await, 0, "nothing is uploaded again");
        {
            let st = mock.state.lock().unwrap();
            assert!(st.files.values().all(|f| !f.trashed), "nothing is trashed");
            assert_eq!(
                st.files.len(),
                expected.len() + 1,
                "the root and what it held"
            );
            let files: Vec<(String, String)> = st
                .descendants(&root_id)
                .into_iter()
                .map(|(path, file)| (path, file.id))
                .collect();
            let expected_files: Vec<_> = expected
                .iter()
                .filter(|(path, _)| path.ends_with(".txt"))
                .cloned()
                .collect();
            assert_eq!(files, expected_files);
        }
        assert_eq!(linked_rows(&fx), expected);
    }

    #[tokio::test]
    async fn us2_7_local_dir_rename_leaves_its_case_twin_alone() {
        renaming_a_folder_leaves_its_case_twin_alone(RenamedFrom::Local).await;
    }

    #[tokio::test]
    async fn us2_7_remote_dir_rename_leaves_its_case_twin_alone() {
        renaming_a_folder_leaves_its_case_twin_alone(RenamedFrom::Drive).await;
    }
}

// ---------------------------------------------------------------------------
// A remote folder rename can surface ONLY as a descendant path-change (Drive
// delays or omits the folder's own change). The child's parent id is unchanged,
// so the daemon must recognise the *folder* was renamed and move the whole
// subtree — not move the child alone (which would strand the empty old dir and
// re-upload it as a duplicate folder). Regression for the e8/#19 flake.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_7_remote_folder_rename_seen_via_child_change_only() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let docs_id = mock.insert_folder(Some(&root_id), "docs");
    let content = b"spec payload";
    let spec_id = mock.insert_file(Some(&docs_id), "spec.txt", content);

    let fx = fs_fixture();
    fx.populate_local(&[("docs/spec.txt", content)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state_with_dirs(
        &fx,
        &mock,
        &root_id,
        &[("docs", docs_id.as_str())],
        &[SyncedItem {
            relative_path: "docs/spec.txt",
            remote_id: &spec_id,
            content,
        }],
    );

    let uploads_before = mock.upload_count().await;
    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Rename the folder on Drive, then surface ONLY the child's change — drop the
    // setup change-log so the poller can't also see the folder's own change.
    {
        let mut st = mock.state.lock().unwrap();
        st.files.get_mut(&docs_id).unwrap().name = "documents".to_string();
        st.change_log.clear();
        st.change_log.push(common::ChangeEntry {
            file_id: spec_id.clone(),
            removed: false,
        });
    }

    let renamed = wait_until(T_REMOTE_TO_LOCAL, || async {
        fx.local_dir.join("documents/spec.txt").is_file() && !fx.local_dir.join("docs").exists()
    })
    .await;
    assert!(
        renamed,
        "a folder rename seen only via the child must move the whole dir and drop \
         the old path within {T_REMOTE_TO_LOCAL:?}; alive? {:?}",
        daemon.poll_alive()
    );

    let uploads_after = mock.upload_count().await;
    daemon.shutdown().await;
    // The subtree move must NOT re-upload anything — that would duplicate the
    // already-renamed folder on Drive.
    assert_eq!(
        uploads_after, uploads_before,
        "moving the subtree must not trigger an upload (no duplicate folder on Drive)"
    );
    assert_eq!(
        std::fs::read(fx.local_dir.join("documents/spec.txt")).unwrap(),
        content
    );
}

// ---------------------------------------------------------------------------
// trashing a file then restoring it from Drive's trash re-links to the same row
// (no duplicate sync_item) and brings the file back at its original path (#8)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_8_trash_then_restore_no_duplicate() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let content = b"restore me";
    let remote_id = mock.insert_file(Some(&root_id), "doc.txt", content);

    let fx = fs_fixture();
    fx.populate_local(&[("doc.txt", content)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(
        &fx,
        &mock,
        &root_id,
        &[SyncedItem {
            relative_path: "doc.txt",
            remote_id: &remote_id,
            content,
        }],
    );

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Trash on Drive — a real trash keeps the file (reversible) but flips
    // `trashed`; the change surfaces with removed=false + file.trashed=true.
    {
        let mut st = mock.state.lock().unwrap();
        st.files.get_mut(&remote_id).unwrap().trashed = true;
        st.change_log.push(common::ChangeEntry {
            file_id: remote_id.clone(),
            removed: false,
        });
    }
    let gone = wait_until(T_REMOTE_TO_LOCAL, || async {
        !fx.local_dir.join("doc.txt").exists()
    })
    .await;
    assert!(
        gone,
        "trash should remove local doc.txt; alive? {:?}",
        daemon.poll_alive()
    );

    // Restore from trash: clear `trashed` + log the change (untrash).
    {
        let mut st = mock.state.lock().unwrap();
        st.files.get_mut(&remote_id).unwrap().trashed = false;
        st.change_log.push(common::ChangeEntry {
            file_id: remote_id.clone(),
            removed: false,
        });
    }
    let restored = wait_until(T_REMOTE_TO_LOCAL, || async {
        std::fs::read(fx.local_dir.join("doc.txt"))
            .map(|b| b == content)
            .unwrap_or(false)
    })
    .await;
    assert!(
        restored,
        "restore should bring doc.txt back; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;

    // Exactly one row for this Drive id, at the original path, tombstone cleared.
    with_state_db(&fx, |conn| {
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sync_item WHERE remote_id = ?1",
                rusqlite::params![remote_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 1, "restore must not duplicate the sync_item row");
        let (path, trashed): (String, Option<i64>) = conn
            .query_row(
                "SELECT relative_path, trashed_at FROM sync_item WHERE remote_id = ?1",
                rusqlite::params![remote_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(path, "doc.txt");
        assert!(
            trashed.is_none(),
            "tombstone should be cleared after restore"
        );
    });
}

/// A file recreated at a path whose remote was trashed is a new file: it must be
/// uploaded under a new id, not written into the trashed one.
#[tokio::test]
async fn us2_8b_recreating_a_trashed_file_uploads_a_new_one() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let content = b"same bytes as before";
    let remote_id = mock.insert_file(Some(&root_id), "doc.txt", content);

    let fx = fs_fixture();
    fx.populate_local(&[("doc.txt", content)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(
        &fx,
        &mock,
        &root_id,
        &[SyncedItem {
            relative_path: "doc.txt",
            remote_id: &remote_id,
            content,
        }],
    );

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;
    {
        let mut st = mock.state.lock().unwrap();
        st.files.get_mut(&remote_id).unwrap().trashed = true;
        st.change_log.push(common::ChangeEntry {
            file_id: remote_id.clone(),
            removed: false,
        });
    }
    let gone = wait_until(T_REMOTE_TO_LOCAL, || async {
        !fx.local_dir.join("doc.txt").exists()
    })
    .await;
    assert!(gone, "trash should remove local doc.txt");

    // Let the watcher deliver the removal's own event before recreating the file.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    std::fs::write(fx.local_dir.join("doc.txt"), content).unwrap();

    let uploaded = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = mock.state.lock().unwrap();
        st.files
            .iter()
            .any(|(id, f)| *id != remote_id && f.name == "doc.txt" && f.content == content)
    })
    .await;
    assert!(
        uploaded,
        "the recreated file should be uploaded as a new one; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;

    assert!(mock.state.lock().unwrap().files[&remote_id].trashed);
    with_state_db(&fx, |conn| {
        let (linked, trashed): (String, Option<i64>) = conn
            .query_row(
                "SELECT remote_id, trashed_at FROM sync_item WHERE relative_path = 'doc.txt'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_ne!(linked, remote_id);
        assert!(trashed.is_none());
    });
}

// ---------------------------------------------------------------------------
// a PERMANENT delete (removed=true, loss of access) removes the local file and
// drops the row entirely — no tombstone, since there is nothing to restore (#8)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_9_permanent_delete_drops_row_without_tombstone() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let content = b"gone for good";
    let remote_id = mock.insert_file(Some(&root_id), "doomed.txt", content);

    let fx = fs_fixture();
    fx.populate_local(&[("doomed.txt", content)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(
        &fx,
        &mock,
        &root_id,
        &[SyncedItem {
            relative_path: "doomed.txt",
            remote_id: &remote_id,
            content,
        }],
    );

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Permanent delete / loss of access: file gone, change carries removed=true.
    {
        let mut st = mock.state.lock().unwrap();
        st.files.remove(&remote_id);
        st.change_log.push(common::ChangeEntry {
            file_id: remote_id.clone(),
            removed: true,
        });
    }
    let gone = wait_until(T_REMOTE_TO_LOCAL, || async {
        !fx.local_dir.join("doomed.txt").exists()
    })
    .await;
    assert!(
        gone,
        "permanent delete should remove local file; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;

    // No tombstone: the row is gone entirely (a permanent delete isn't restorable).
    with_state_db(&fx, |conn| {
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sync_item WHERE remote_id = ?1",
                rusqlite::params![remote_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            count, 0,
            "permanent delete must drop the row, not tombstone it"
        );
    });
}

// ---------------------------------------------------------------------------
// Startup scan replays local changes made while the daemon was DOWN — a modify,
// a create, and a delete that inotify never saw (it wasn't running). On start
// the scan diffs the local tree against sync_item and feeds the differences
// through the same pipeline, so all three reach Drive.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_10_startup_scan_replays_offline_local_changes() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");

    // Two files already converged on both sides.
    let keep_id = mock.insert_file(Some(&root_id), "keep.txt", b"v0");
    let gone_id = mock.insert_file(Some(&root_id), "gone.txt", b"g0");

    let fx = fs_fixture();
    fx.populate_local(&[("keep.txt", b"v0" as &[u8]), ("gone.txt", b"g0")]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(
        &fx,
        &mock,
        &root_id,
        &[
            SyncedItem {
                relative_path: "keep.txt",
                remote_id: &keep_id,
                content: b"v0",
            },
            SyncedItem {
                relative_path: "gone.txt",
                remote_id: &gone_id,
                content: b"g0",
            },
        ],
    );

    // Changes made WHILE THE DAEMON IS DOWN (no inotify): modify, create, delete.
    std::fs::write(fx.local_dir.join("keep.txt"), b"v1-edited-offline").unwrap();
    std::fs::write(fx.local_dir.join("fresh.txt"), b"new-offline").unwrap();
    std::fs::remove_file(fx.local_dir.join("gone.txt")).unwrap();

    // Start: the startup scan must replay all three to Drive.
    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    let converged = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = mock.state.lock().unwrap();
        let d = st.descendants(&root_id);
        let modified = d
            .iter()
            .any(|(p, f)| p == "keep.txt" && f.content == b"v1-edited-offline");
        let created = d
            .iter()
            .any(|(p, f)| p == "fresh.txt" && f.content == b"new-offline");
        // Recoverable default: the offline-deleted file is trashed, not purged.
        let deleted = st.files.get(&gone_id).is_some_and(|f| f.trashed);
        modified && created && deleted
    })
    .await;
    assert!(
        converged,
        "startup scan should replay offline modify+create+delete within {T_LOCAL_TO_REMOTE:?}; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// A file created inside a BRAND-NEW local directory propagates, even though the
// recursive inotify watch on the new dir may not be registered before the file
// lands (its own event can be lost). The Created(dir) handler rescans the dir
// and enqueues what's already inside.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_11_local_new_dir_with_nested_file_propagates() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(&fx, &mock, &root_id, &[]);

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Create the directory and the file inside it back-to-back, racing the
    // recursive-watch registration.
    std::fs::create_dir(fx.local_dir.join("newdir")).unwrap();
    std::fs::write(fx.local_dir.join("newdir/note.txt"), b"nested-while-live").unwrap();

    let converged = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = mock.state.lock().unwrap();
        st.descendants(&root_id)
            .iter()
            .any(|(p, f)| p == "newdir/note.txt" && f.content == b"nested-while-live")
    })
    .await;
    assert!(
        converged,
        "newdir/note.txt should reach Drive within {T_LOCAL_TO_REMOTE:?}; alive? {:?}",
        daemon.poll_alive()
    );
    let settled = wait_until(T_LOCAL_TO_REMOTE, || async {
        item_state(&fx, "newdir").as_deref() == Some("synced")
            && item_state(&fx, "newdir/note.txt").as_deref() == Some("synced")
    })
    .await;
    assert!(
        settled,
        "newdir and its file must be marked synced, got {:?} / {:?}",
        item_state(&fx, "newdir"),
        item_state(&fx, "newdir/note.txt")
    );
    daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// A file renamed on Drive (name change, same content) is renamed locally — the
// row keeps its remote id and the bytes are moved, not re-downloaded. (Before
// this, a same-md5 remote change was swallowed as an echo and the rename lost.)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us2_12_remote_file_rename_propagates_locally() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let content = b"file-rename payload";
    let file_id = mock.insert_file(Some(&root_id), "old.txt", content);

    let fx = fs_fixture();
    fx.populate_local(&[("old.txt", content)]);
    fx.write_default_config();
    fx.write_token_file();
    seed_synced_state(
        &fx,
        &mock,
        &root_id,
        &[SyncedItem {
            relative_path: "old.txt",
            remote_id: &file_id,
            content,
        }],
    );

    let mut daemon = DaemonProcess::spawn(&fx, &mock, &["--remote-poll-interval", "10"]).await;

    // Rename the file on Drive (name change, same bytes) + log the change.
    {
        let mut st = mock.state.lock().unwrap();
        st.files.get_mut(&file_id).unwrap().name = "new.txt".to_string();
        st.change_log.push(common::ChangeEntry {
            file_id: file_id.clone(),
            removed: false,
        });
    }

    let renamed = wait_until(T_REMOTE_TO_LOCAL, || async {
        fx.local_dir.join("new.txt").is_file() && !fx.local_dir.join("old.txt").exists()
    })
    .await;
    assert!(
        renamed,
        "remote file rename should land locally within {T_REMOTE_TO_LOCAL:?}; alive? {:?}",
        daemon.poll_alive()
    );
    daemon.shutdown().await;

    // The bytes were moved (not re-downloaded), and the row kept its remote id
    // under the new path.
    assert_eq!(
        std::fs::read(fx.local_dir.join("new.txt")).unwrap(),
        content
    );
    with_state_db(&fx, |conn| {
        let remote: Option<String> = conn
            .query_row(
                "SELECT remote_id FROM sync_item WHERE relative_path = 'new.txt'",
                [],
                |r| r.get(0),
            )
            .expect("row rewritten to new.txt");
        assert_eq!(remote.as_deref(), Some(file_id.as_str()));
    });
}

// ---------------------------------------------------------------------------
// names matching `watch.ignore_patterns` (`*~` is one of the defaults): they apply
// to files only
// ---------------------------------------------------------------------------

/// Everything on Drive, as `(id, path, trashed)` sorted by path.
type Remote = Vec<(String, String, bool)>;

/// A daemon running on a tree already in sync. Paths ending with `/` are folders,
/// listed before what they contain; every file holds `v0`.
struct Synced {
    mock: DriveMock,
    fx: FsFixture,
    root_id: String,
    ids: std::collections::HashMap<String, String>,
    uploads: usize,
    daemon: Option<DaemonProcess>,
}

impl Synced {
    async fn start(paths: &[&str]) -> Self {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let fx = fs_fixture();
        fx.write_default_config();
        fx.write_token_file();
        let mut ids = std::collections::HashMap::new();
        for path in paths {
            let rel = path.trim_end_matches('/');
            let (parent, name) = rel.rsplit_once('/').unwrap_or(("", rel));
            let parent_id = ids.get(parent).unwrap_or(&root_id);
            let id = if path.ends_with('/') {
                std::fs::create_dir(fx.local_dir.join(rel)).unwrap();
                mock.insert_folder(Some(parent_id), name)
            } else {
                fx.populate_local(&[(rel, b"v0")]);
                mock.insert_file(Some(parent_id), name, b"v0")
            };
            ids.insert(rel.to_owned(), id);
        }
        let (dirs, files): (Vec<&str>, Vec<&str>) = paths.iter().partition(|p| p.ends_with('/'));
        let dirs: Vec<_> = dirs
            .iter()
            .map(|p| p.trim_end_matches('/'))
            .map(|p| (p, ids[p].as_str()))
            .collect();
        let files: Vec<_> = files
            .iter()
            .map(|p| SyncedItem {
                relative_path: p,
                remote_id: &ids[*p],
                content: b"v0",
            })
            .collect();
        seed_synced_state_with_dirs(&fx, &mock, &root_id, &dirs, &files);
        let uploads = mock.upload_count().await;
        let mut synced = Self {
            mock,
            fx,
            root_id,
            ids,
            uploads,
            daemon: None,
        };
        synced.run().await;
        synced
    }

    async fn run(&mut self) {
        let args = ["--remote-poll-interval", "10"];
        self.daemon = Some(DaemonProcess::spawn(&self.fx, &self.mock, &args).await);
    }

    fn cli(&self, command: &str) {
        let out = common::air_drive_cmd(&self.fx, &self.mock)
            .arg(command)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
    }

    async fn wait_queued(&self, op: &str, count: i64) {
        let reached = wait_until(T_REMOTE_TO_LOCAL, || async {
            with_state_db(&self.fx, |c| {
                c.query_row(
                    "SELECT COUNT(*) FROM pending_operation WHERE op = ?1",
                    [op],
                    |r| r.get::<_, i64>(0),
                )
            })
            .unwrap()
                == count
        });
        assert!(reached.await, "{count} {op} should be queued");
    }

    /// `usual`, or longer once Drive was out of reach.
    fn limit(&self, usual: Duration) -> Duration {
        match self.mock.was_unreachable.load(Ordering::Relaxed) {
            true => usual.max(T_DRIVE_BACK),
            false => usual,
        }
    }

    async fn stop(&mut self) {
        self.daemon.take().unwrap().shutdown().await;
    }

    fn local(&self, rel: &str) -> PathBuf {
        self.fx.local_dir.join(rel)
    }

    fn rename(&self, from: &str, to: &str) {
        std::fs::rename(self.local(from), self.local(to)).unwrap();
    }

    fn write(&self, rel: &str, content: &[u8]) {
        std::fs::write(self.local(rel), content).unwrap();
    }

    /// Move a folder in at once, with files to ignore in it and in one below.
    fn bring(&self, name: &str) {
        let outside = self.fx.config_dir.join(name);
        std::fs::create_dir_all(outside.join("sub~")).unwrap();
        for file in [".DS_Store", "b.txt", "sub~/b.txt~", "sub~/c.txt"] {
            std::fs::write(outside.join(file), name).unwrap();
        }
        std::fs::rename(&outside, self.local(name)).unwrap();
    }

    fn remote(&self) -> Remote {
        let st = self.mock.state.lock().unwrap();
        let mut out: Remote = st
            .files
            .values()
            .filter(|f| f.id != self.root_id)
            .map(|f| {
                let mut path = f.name.clone();
                let mut parent = f.parent_id.clone();
                while let Some(id) = parent.filter(|id| *id != self.root_id) {
                    path = format!("{}/{path}", st.files[&id].name);
                    parent = st.files[&id].parent_id.clone();
                }
                (f.id.clone(), path, f.trashed)
            })
            .collect();
        out.sort_by(|a, b| (&a.1, &a.0).cmp(&(&b.1, &b.0)));
        out
    }

    /// `(path at the start, path now, trashed)`, given in the order of the path now.
    fn expect(&self, items: &[(&str, &str, bool)]) -> Remote {
        items
            .iter()
            .map(|(was, now, trashed)| (self.ids[*was].clone(), (*now).to_owned(), *trashed))
            .collect()
    }

    /// Wait until Drive holds exactly these, the local database following.
    async fn wait_remote(&self, items: &[(&str, &str, bool)]) {
        let expected = self.expect(items);
        let reached = wait_until(self.limit(T_LOCAL_TO_REMOTE), || async {
            self.remote() == expected
                && items.iter().all(|(_, now, trashed)| {
                    item_state(&self.fx, now).as_deref() == (!trashed).then_some("synced")
                })
        });
        assert!(reached.await, "{:?} != {expected:?}", self.remote());
    }

    /// Wait until Drive also holds exactly these paths as new items, out of the trash,
    /// the local database following.
    async fn wait_uploaded_again<P>(&self, paths: &[P])
    where
        P: AsRef<str> + std::fmt::Debug,
        String: PartialEq<P>,
    {
        let new_items = || -> Vec<String> {
            self.remote()
                .into_iter()
                .filter(|(id, _, trashed)| !trashed && !self.ids.values().any(|i| i == id))
                .map(|(_, path, _)| path)
                .collect()
        };
        let reached = wait_until(self.limit(T_LOCAL_TO_REMOTE), || async {
            new_items() == paths
                && paths
                    .iter()
                    .all(|p| item_state(&self.fx, p.as_ref()).as_deref() == Some("synced"))
        });
        assert!(reached.await, "{:?} != {paths:?}", self.remote());
    }

    /// Have Drive report every item of the start again, and wait until it is applied.
    async fn report_again(&self) {
        let reported = {
            let mut st = self.mock.state.lock().unwrap();
            for id in self.ids.values() {
                st.change_log.push(ChangeEntry {
                    file_id: id.clone(),
                    removed: false,
                });
            }
            st.change_log.len()
        };
        let applied = wait_until(T_REMOTE_TO_LOCAL, || async {
            with_state_db(&self.fx, |c| {
                c.query_row(
                    "SELECT CAST(page_token AS INTEGER) FROM drive_change_cursor",
                    [],
                    |r| r.get::<_, usize>(0),
                )
            })
            .unwrap()
                >= reported
        });
        assert!(applied.await, "the changes should be applied");
    }

    async fn wait_content(&self, was: &str, content: &[u8]) {
        let id = &self.ids[was];
        let reached = wait_until(self.limit(T_LOCAL_TO_REMOTE), || async {
            self.mock.state.lock().unwrap().files[id].content == content
        });
        assert!(reached.await, "{was} should hold the new content on Drive");
    }

    /// Leave time for something unwanted to be sent, then check that Drive still holds
    /// exactly these and got no new file.
    async fn settle(mut self, items: &[(&str, &str, bool)]) {
        tokio::time::sleep(SETTLE).await;
        assert_eq!(self.remote(), self.expect(items));
        assert_eq!(self.mock.upload_count().await, self.uploads);
        self.stop().await;
    }
}

#[tokio::test]
async fn us2_13_file_renamed_to_an_ignored_name_is_deleted_on_drive() {
    let s = Synced::start(&["a.txt"]).await;
    s.rename("a.txt", "a.txt~");
    s.wait_remote(&[("a.txt", "a.txt", true)]).await;
    s.settle(&[("a.txt", "a.txt", true)]).await;
}

#[tokio::test]
async fn us2_13_saving_through_an_ignored_backup_name_updates_the_same_file() {
    let s = Synced::start(&["a.txt"]).await;
    s.rename("a.txt", "a.txt~");
    tokio::time::sleep(Duration::from_millis(500)).await;
    s.write("a.txt", b"v1");
    s.wait_content("a.txt", b"v1").await;
    s.settle(&[("a.txt", "a.txt", false)]).await;
}

#[tokio::test]
async fn us2_13_ignored_file_renamed_onto_a_synced_one_updates_it() {
    let s = Synced::start(&["a.txt"]).await;
    s.write("a.txt~", b"v1");
    s.rename("a.txt~", "a.txt");
    s.wait_content("a.txt", b"v1").await;
    s.settle(&[("a.txt", "a.txt", false)]).await;
}

/// `known~` was synced before its name was ignored.
#[tokio::test]
async fn us2_13_files_that_stay_ignored_send_nothing() {
    let s = Synced::start(&["known~", "moved-out~"]).await;
    s.write("new~", b"v0");
    s.rename("new~", "other~");
    s.rename("known~", "known2~");
    std::fs::rename(s.local("moved-out~"), s.fx.config_dir.join("moved-out")).unwrap();
    s.settle(&[
        ("known~", "known~", false),
        ("moved-out~", "moved-out~", false),
    ])
    .await;
}

#[tokio::test]
async fn us2_13_folder_with_an_ignored_name_is_renamed_on_drive() {
    let s = Synced::start(&["d/", "d/x.txt"]).await;
    for (from, to) in [("d", "d~"), ("d~", "e~"), ("e~", "f")] {
        s.rename(from, to);
        let child = format!("{to}/x.txt");
        s.wait_remote(&[("d", to, false), ("d/x.txt", &child, false)])
            .await;
        // The rows follow: the next change of the file reaches the same Drive file.
        s.write(&child, to.as_bytes());
        s.wait_content("d/x.txt", to.as_bytes()).await;
    }
    s.settle(&[("d", "f", false), ("d/x.txt", "f/x.txt", false)])
        .await;
}

#[tokio::test]
async fn us2_13_folder_renamed_twice_in_a_row_keeps_its_drive_ids() {
    let s = Synced::start(&["d/", "d/x.txt"]).await;
    s.rename("d", "d~");
    s.rename("d~", "e");
    let renamed = [("d", "e", false), ("d/x.txt", "e/x.txt", false)];
    s.wait_remote(&renamed).await;
    s.settle(&renamed).await;
}

#[tokio::test]
async fn us2_13_folder_with_an_ignored_name_is_deleted_on_drive() {
    let s = Synced::start(&["moved~/", "removed~/", "removed~/x.txt"]).await;
    std::fs::rename(s.local("moved~"), s.fx.config_dir.join("moved")).unwrap();
    std::fs::remove_dir_all(s.local("removed~")).unwrap();
    let gone = [
        ("moved~", "moved~", true),
        ("removed~", "removed~", true),
        ("removed~/x.txt", "removed~/x.txt", true),
    ];
    s.wait_remote(&gone).await;
    s.settle(&gone).await;
}

/// The file is back while the sync is still paused, the daemon having been restarted
/// meanwhile or not.
#[tokio::test]
async fn us2_13_renaming_back_before_the_deletion_ran_keeps_the_drive_file() {
    for restart in [false, true] {
        let mut s = Synced::start(&["a.txt", "d~/", "d~/x.txt"]).await;
        s.cli("pause");
        s.rename("a.txt", "a.txt~");
        std::fs::rename(s.local("d~"), s.fx.config_dir.join("moved")).unwrap();
        s.wait_queued("delete_remote", 2).await;

        if restart {
            s.stop().await;
        }
        s.rename("a.txt~", "a.txt");
        std::fs::rename(s.fx.config_dir.join("moved"), s.local("d~")).unwrap();
        if restart {
            s.run().await;
        } else {
            s.wait_queued("delete_remote", 0).await;
            s.cli("resume");
        }
        s.settle(&[
            ("a.txt", "a.txt", false),
            ("d~", "d~", false),
            ("d~/x.txt", "d~/x.txt", false),
        ])
        .await;
    }
}

/// Drive cannot be reached and the deletion is being retried: it still goes through.
#[tokio::test]
async fn us2_13_renaming_back_while_the_deletion_runs_uploads_the_file_again() {
    let mut s = Synced::start(&["a.txt"]).await;
    s.mock.fail_next_n(usize::MAX);
    s.rename("a.txt", "a.txt~");
    s.wait_queued("delete_remote", 1).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    s.rename("a.txt~", "a.txt");
    s.wait_queued("delete_remote", 0).await;
    s.mock.lift_failures();

    let uploaded_again = wait_until(s.limit(T_LOCAL_TO_REMOTE), || async {
        let st = s.mock.state.lock().unwrap();
        st.files[&s.ids["a.txt"]].trashed
            && st
                .files
                .values()
                .any(|f| f.name == "a.txt" && !f.trashed && f.content == b"v0")
    });
    assert!(uploaded_again.await, "{:?}", s.remote());
    s.wait_queued("upload", 0).await;
    s.stop().await;
    assert!(s.local("a.txt").exists());
}

#[tokio::test]
async fn us2_13_startup_scan_ignores_files_by_name_but_not_folders() {
    let mut s = Synced::start(&[]).await;
    s.stop().await;
    std::fs::create_dir(s.fx.local_dir.join("new~")).unwrap();
    std::fs::write(s.fx.local_dir.join("a.txt~"), b"v0").unwrap();

    s.run().await;
    let created = wait_until(T_LOCAL_TO_REMOTE, || async {
        item_state(&s.fx, "new~").as_deref() == Some("synced")
    });
    assert!(created.await);
    tokio::time::sleep(SETTLE).await;
    s.stop().await;
    let st = s.mock.state.lock().unwrap();
    let names: Vec<_> = st
        .children_of(&s.root_id)
        .iter()
        .map(|f| f.name.clone())
        .collect();
    assert_eq!(names, ["new~"]);
}

#[tokio::test]
async fn us2_13_ignored_files_do_not_come_with_their_folder() {
    let mut s = Synced::start(&["d/", "d/a.txt"]).await;
    let brought =
        |name: &str| ["", "/b.txt", "/sub~", "/sub~/c.txt"].map(|below| format!("{name}{below}"));

    s.bring("live");
    s.write("d/.DS_Store", b"v0");
    std::fs::set_permissions(s.local("d"), PermissionsExt::from_mode(0o700)).unwrap();
    let mut expected = brought("live").to_vec();
    s.wait_uploaded_again(&expected).await;

    s.stop().await;
    s.bring("offline");
    s.run().await;
    expected.extend(brought("offline"));
    s.wait_uploaded_again(&expected).await;
    tokio::time::sleep(SETTLE).await;
    s.wait_uploaded_again(&expected).await;
    s.stop().await;
}

/// What is at the path of an item deleted on Drive is then sent as a new one.
#[tokio::test]
async fn us2_13_ignored_file_in_the_place_of_a_folder_is_not_sent() {
    let s = Synced::start(&["d~/"]).await;
    std::fs::remove_dir(s.local("d~")).unwrap();
    s.write("d~", b"v0");
    s.wait_remote(&[("d~", "d~", true)]).await;
    s.settle(&[("d~", "d~", true)]).await;
}

// ---------------------------------------------------------------------------
// a folder deleted on Drive takes what it contains along
// ---------------------------------------------------------------------------

const TREE: [&str; 5] = ["d/", "d/a.txt", "d/empty/", "d/sub/", "d/sub/b.txt"];
const TREE_PATHS: [&str; 5] = ["d", "d/a.txt", "d/empty", "d/sub", "d/sub/b.txt"];

impl Synced {
    fn move_out(&self, rel: &str) {
        std::fs::rename(self.local(rel), self.fx.config_dir.join("moved")).unwrap();
    }

    fn move_back(&self, rel: &str) {
        std::fs::rename(self.fx.config_dir.join("moved"), self.local(rel)).unwrap();
    }

    /// The operations of this kind failed once, and are tried again in a few seconds.
    fn retry_later(&self, op: &str) {
        with_state_db(&self.fx, |c| {
            c.execute(
                "UPDATE pending_operation SET attempts = 1, next_attempt_at = next_attempt_at + 5
                 WHERE op = ?1",
                [op],
            )
        })
        .unwrap();
    }

    /// Leave time for something unwanted to happen, then check that what is in `d` is
    /// all there, on disk and as new items on Drive, and nothing in the desktop trash.
    async fn settle_uploaded_again(mut self) {
        tokio::time::sleep(SETTLE).await;
        self.wait_uploaded_again(&TREE_PATHS).await;
        assert_eq!(self.mock.upload_count().await, self.uploads + 2);
        for path in TREE_PATHS {
            assert!(self.local(path).exists(), "{path} should be on disk");
        }
        assert!(!self.fx.data_home.join("Trash").exists());
        self.stop().await;
    }
}

/// The daemon having been stopped meanwhile or not.
#[tokio::test]
async fn us2_14_folder_moved_out_then_back_is_uploaded_again() {
    for restart in [false, true] {
        let mut s = Synced::start(&TREE).await;
        s.move_out("d");
        s.wait_remote(&TREE_PATHS.map(|p| (p, p, true))).await;

        if restart {
            s.stop().await;
        }
        s.move_back("d");
        if restart {
            s.run().await;
        }
        s.wait_uploaded_again(&TREE_PATHS).await;
        s.report_again().await;
        s.settle_uploaded_again().await;
    }
}

/// Erased for good there, the change not being read yet.
#[tokio::test]
async fn us2_14_deletion_of_items_already_gone_from_drive_ends_at_once() {
    for mode in ["trash", "permanent"] {
        let mut s = Synced::start(&[&TREE[..], &["x.txt"]].concat()).await;
        s.stop().await;
        let config = s.fx.config_dir.join("config.toml");
        let toml = std::fs::read_to_string(&config).unwrap();
        let (default, wanted) = (
            "remote_deletes = \"trash\"",
            format!("remote_deletes = \"{mode}\""),
        );
        assert!(toml.contains(default));
        std::fs::write(&config, toml.replace(default, &wanted)).unwrap();
        s.run().await;

        s.mock
            .state
            .lock()
            .unwrap()
            .files
            .retain(|id, _| *id == s.root_id);
        s.move_out("d");
        std::fs::remove_file(s.local("x.txt")).unwrap();
        let forgotten = wait_until(T_LOCAL_TO_REMOTE, || async {
            with_state_db(&s.fx, |c| {
                c.query_row(
                    "SELECT (SELECT COUNT(*) FROM sync_item)
                          + (SELECT COUNT(*) FROM pending_operation)",
                    [],
                    |r| r.get::<_, i64>(0),
                )
            })
            .unwrap()
                == 0
        });
        let left = || -> Vec<String> {
            with_state_db(&s.fx, |c| {
                let sql = "SELECT i.relative_path || ' ' || i.state || ' ' || IFNULL(o.op, '-')
                                  || ' ' || IFNULL(o.last_error, '-')
                           FROM sync_item i LEFT JOIN pending_operation o ON o.sync_item_id = i.id";
                let mut rows = c.prepare(sql)?;
                let rows = rows.query_map([], |r| r.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
        };
        assert!(forgotten.await, "{mode} {:?}", left());

        s.move_back("d");
        s.wait_uploaded_again(&TREE_PATHS).await;
        s.stop().await;
    }
}

/// Drive cannot be reached and the deletion is being retried: it still goes through.
#[tokio::test]
async fn us2_14_folder_back_while_its_deletion_runs_is_uploaded_again() {
    let s = Synced::start(&TREE).await;
    s.mock.fail_next_n(usize::MAX);
    s.move_out("d");
    s.wait_queued("delete_remote", 1).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    s.move_back("d");
    s.wait_queued("delete_remote", 0).await;
    s.mock.lift_failures();

    s.wait_uploaded_again(&TREE_PATHS).await;
    assert!(s.mock.state.lock().unwrap().files[&s.ids["d"]].trashed);
    s.settle_uploaded_again().await;
}

/// They were moved back while the deletion was running on Drive.
#[tokio::test]
async fn us2_14_items_renamed_once_back_are_uploaded_again() {
    let mut s = Synced::start(&["a.txt", "d/", "d/b.txt", "d/sub/", "d/sub/c.txt"]).await;
    s.mock.fail_next_n(usize::MAX);
    s.move_out("d");
    s.wait_queued("delete_remote", 1).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    s.move_back("d");
    s.wait_queued("delete_remote", 0).await;
    s.rename("d/b.txt", "b2.txt");
    s.rename("d/sub", "sub2");
    s.wait_queued("rename_remote", 2).await;
    s.rename("d", "d2");
    s.wait_queued("rename_remote", 3).await;
    s.mock.lift_failures();
    s.wait_uploaded_again(&["b2.txt", "d2", "sub2", "sub2/c.txt"])
        .await;

    s.mock.fail_next_n(usize::MAX);
    s.move_out("a.txt");
    s.wait_queued("delete_remote", 1).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    s.move_back("a.txt");
    s.wait_queued("delete_remote", 0).await;
    s.rename("a.txt", "a2.txt");
    s.wait_queued("rename_remote", 1).await;
    s.mock.lift_failures();
    s.wait_uploaded_again(&["a2.txt", "b2.txt", "d2", "sub2", "sub2/c.txt"])
        .await;
    s.stop().await;
}

/// An earlier rename being retried meanwhile or not.
#[tokio::test]
async fn us2_14_folder_that_takes_the_place_of_a_deleted_one_is_synced() {
    for retried in [false, true] {
        let mut s = Synced::start(&["a.txt", "d/", "d/x.txt", "r/", "r/x.txt"]).await;
        s.cli("pause");
        s.rename("a.txt", "a2.txt");
        s.wait_queued("rename_remote", 1).await;
        s.move_out("d");
        s.wait_queued("delete_remote", 1).await;
        if retried {
            s.retry_later("rename_remote");
        }
        s.rename("r", "d");
        s.wait_queued("rename_remote", 2).await;
        s.write("d/new.txt", b"new");
        s.wait_queued("upload", 1).await;
        s.cli("resume");

        s.wait_uploaded_again(&["d/new.txt"]).await;
        s.write("d/x.txt", b"v1");
        s.wait_content("r/x.txt", b"v1").await;
        s.wait_uploaded_again(&["d/new.txt"]).await;
        let kept = s.expect(&[
            ("a.txt", "a2.txt", false),
            ("d", "d", true),
            ("r", "d", false),
            ("d/x.txt", "d/x.txt", true),
            ("r/x.txt", "d/x.txt", false),
        ]);
        let reached = wait_until(T_LOCAL_TO_REMOTE, || async {
            let remote = s.remote();
            kept.iter().all(|i| remote.contains(i))
        });
        assert!(reached.await, "{:?}", s.remote());
        s.stop().await;
    }
}

#[tokio::test]
async fn us2_14_folder_removed_from_my_drive_then_back_is_uploaded_again() {
    let s = Synced::start(&TREE).await;
    s.mock.set_unowned(&s.ids["d"], true);
    s.move_out("d");
    let forgotten = wait_until(T_LOCAL_TO_REMOTE, || async {
        TREE_PATHS.iter().all(|p| item_state(&s.fx, p).is_none())
    });
    assert!(forgotten.await);

    s.move_back("d");
    s.wait_uploaded_again(&TREE_PATHS).await;
    s.settle_uploaded_again().await;
}

#[tokio::test]
async fn us2_14_file_moved_out_of_a_deleted_folder_keeps_its_drive_id() {
    for retried in [false, true] {
        let s = Synced::start(&["d/", "d/a.txt", "d/b.txt"]).await;
        s.cli("pause");
        s.rename("d/a.txt", "a.txt");
        s.wait_queued("rename_remote", 1).await;
        s.move_out("d");
        s.wait_queued("delete_remote", 1).await;
        if retried {
            s.retry_later("rename_remote");
        }
        s.cli("resume");
        let kept = [
            ("d/a.txt", "a.txt", false),
            ("d", "d", true),
            ("d/b.txt", "d/b.txt", true),
        ];
        s.wait_remote(&kept).await;
        s.settle(&kept).await;
    }
}

// ---------------------------------------------------------------------------
// what happens before a local rename has reached Drive
// ---------------------------------------------------------------------------

/// Why a local rename has not reached Drive yet.
#[derive(Debug, Clone, Copy)]
enum Held {
    Paused,
    Unreachable,
    /// Paused, then retried after everything else.
    Late,
}

const HELD: [Held; 3] = [Held::Paused, Held::Unreachable, Held::Late];

/// What a file is on Drive: its path, the path it had at the start (`"new"` if it was not
/// there) and its content, `None` for a folder.
type Live<'a> = (&'a str, &'a str, Option<&'a [u8]>);

const FOLDER: Option<&[u8]> = None;
const V0: Option<&[u8]> = Some(b"v0");
const V1: Option<&[u8]> = Some(b"v1");

impl Synced {
    async fn start_held(paths: &[&str], held: Held) -> Self {
        let s = Self::start(paths).await;
        match held {
            Held::Paused | Held::Late => s.cli("pause"),
            Held::Unreachable => s.mock.fail_next_n(usize::MAX),
        }
        s
    }

    fn release(&self, held: Held) {
        match held {
            Held::Paused => self.cli("resume"),
            Held::Unreachable => self.mock.lift_failures(),
            Held::Late => {
                self.retry_later("rename_remote");
                self.cli("resume");
            }
        }
    }

    /// Rename, and wait until the daemon has seen it.
    async fn rename_seen(&self, from: &str, to: &str) {
        self.rename(from, to);
        let seen = wait_until(T_LOCAL_TO_REMOTE, || async {
            item_state(&self.fx, to).is_some()
        });
        assert!(seen.await, "{from} -> {to} should be seen");
    }

    async fn wait_row(&self, path: &str) {
        let there = wait_until(T_REMOTE_TO_LOCAL, || async {
            item_state(&self.fx, path).is_some()
        });
        assert!(there.await, "{path} should be known");
    }

    fn live(&self) -> Vec<(String, String, Option<Vec<u8>>)> {
        let remote = self.remote();
        let st = self.mock.state.lock().unwrap();
        remote
            .into_iter()
            .filter(|(_, _, trashed)| !trashed)
            .map(|(id, path, _)| {
                let was = self.ids.iter().find(|(_, known)| **known == id);
                let was = was.map_or("new", |(was, _)| was.as_str());
                let file = &st.files[&id];
                let content = (!file.is_folder()).then(|| file.content.clone());
                (path, was.to_owned(), content)
            })
            .collect()
    }

    /// Wait until nothing is queued, nor known without being on Drive.
    async fn nothing_waits(&self) {
        let done = wait_until(self.limit(T_LOCAL_TO_REMOTE), || async {
            let left: i64 = with_state_db(&self.fx, |c| {
                c.query_row(
                    "SELECT (SELECT COUNT(*) FROM pending_operation)
                          + (SELECT COUNT(*) FROM sync_item WHERE remote_id IS NULL)",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
            left == 0
        });
        assert!(done.await);
    }

    /// Wait until both sides hold exactly these, and check that they stay so and that
    /// nothing else was uploaded. What is not there any more is in Drive's trash.
    async fn converges(mut self, expected: &[Live<'_>]) {
        let expected: Vec<_> = expected
            .iter()
            .map(|(path, was, content)| {
                let content = content.map(<[u8]>::to_vec);
                ((*path).to_owned(), (*was).to_owned(), content)
            })
            .collect();
        let on_disk: Vec<_> = expected
            .iter()
            .filter_map(|(path, _, content)| Some((path.clone(), content.clone()?)))
            .collect();
        let settled = || self.live() == expected && self.fx.walk_local() == on_disk;
        let reached = wait_until(self.limit(T_REMOTE_TO_LOCAL), || async { settled() }).await;
        assert!(reached, "{:?} != {expected:?}", self.live());
        tokio::time::sleep(SETTLE).await;
        assert!(settled(), "{:?} != {expected:?}", self.live());

        let new_files = expected
            .iter()
            .filter(|(_, was, content)| was == "new" && content.is_some());
        let uploads = self.mock.upload_count().await - self.uploads;
        assert!(uploads <= new_files.count(), "{uploads} uploads");
        for folder in expected.iter().filter(|(_, _, content)| content.is_none()) {
            assert!(self.local(&folder.0).is_dir(), "{} is gone", folder.0);
        }
        let folders = std::fs::read_dir(&self.fx.local_dir)
            .unwrap()
            .flatten()
            .filter(|e| e.path().is_dir() && e.file_name() != ".air-drive-partial")
            .count();
        let expected_folders = expected
            .iter()
            .filter(|(path, _, content)| content.is_none() && !path.contains('/'));
        assert_eq!(folders, expected_folders.count(), "folders on disk");
        self.stop().await;
    }
}

#[tokio::test]
async fn us2_15_changes_in_a_folder_waiting_to_be_renamed_reach_the_same_folder() {
    for held in HELD {
        let s = Synced::start_held(&["d/", "d/a.txt"], held).await;
        s.rename_seen("d", "e").await;
        s.write("e/a.txt", b"v1");
        s.write("e/new.txt", b"v0");
        s.wait_row("e/new.txt").await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        s.release(held);
        s.converges(&[
            ("e", "d", FOLDER),
            ("e/a.txt", "d/a.txt", V1),
            ("e/new.txt", "new", V0),
        ])
        .await;
    }
}

#[tokio::test]
async fn us2_15_change_of_a_file_waiting_to_be_renamed_updates_it() {
    for held in HELD {
        let s = Synced::start_held(&["a.txt"], held).await;
        s.rename_seen("a.txt", "b.txt").await;
        s.write("b.txt", b"v1");
        tokio::time::sleep(Duration::from_millis(500)).await;
        s.release(held);
        s.converges(&[("b.txt", "a.txt", V1)]).await;
    }
}

/// Everything happens within the window of the debouncer.
#[tokio::test]
async fn us2_15_changes_right_after_a_rename_are_not_lost() {
    let s = Synced::start(&[
        "a.txt",
        "d/",
        "d/gone.txt",
        "d/x.txt",
        "gone.txt",
        "k/",
        "m.txt",
    ])
    .await;
    s.rename("a.txt", "b.txt");
    s.write("b.txt", b"v1");
    s.rename("m.txt", "k/m.txt");
    s.write("k/m.txt", b"v1");
    s.rename("d", "e");
    s.write("e/x.txt", b"v1");
    s.write("e/new.txt", b"v0");
    std::fs::remove_file(s.local("e/gone.txt")).unwrap();
    std::fs::create_dir(s.local("d")).unwrap();
    s.write("d/new.txt", b"v0");
    s.rename("gone.txt", "gone2.txt");
    std::fs::remove_file(s.local("gone2.txt")).unwrap();
    s.converges(&[
        ("b.txt", "a.txt", V1),
        ("d", "new", FOLDER),
        ("d/new.txt", "new", V0),
        ("e", "d", FOLDER),
        ("e/new.txt", "new", V0),
        ("e/x.txt", "d/x.txt", V1),
        ("k", "k", FOLDER),
        ("k/m.txt", "m.txt", V1),
    ])
    .await;
}

#[tokio::test]
async fn us2_15_folder_renamed_alone_sends_none_of_its_files() {
    let s = Synced::start(&["d/", "d/a.txt", "d/sub/", "d/sub/b.txt"]).await;
    s.cli("pause");
    s.rename_seen("d", "e").await;
    // The time to look at what is in the folder.
    tokio::time::sleep(Duration::from_secs(1)).await;
    s.wait_queued("rename_remote", 1).await;
    s.wait_queued("upload", 0).await;
    s.cli("resume");
    s.converges(&[
        ("e", "d", FOLDER),
        ("e/a.txt", "d/a.txt", V0),
        ("e/sub", "d/sub", FOLDER),
        ("e/sub/b.txt", "d/sub/b.txt", V0),
    ])
    .await;
}

#[tokio::test]
async fn us2_15_change_right_before_a_rename_is_not_lost() {
    let s = Synced::start(&["a.txt", "d/", "d/x.txt"]).await;
    s.write("a.txt", b"v1");
    s.rename("a.txt", "b.txt");
    s.write("d/x.txt", b"v1");
    s.write("d/new.txt", b"v0");
    s.rename("d", "e");
    s.converges(&[
        ("b.txt", "a.txt", V1),
        ("e", "d", FOLDER),
        ("e/new.txt", "new", V0),
        ("e/x.txt", "d/x.txt", V1),
    ])
    .await;
}

/// The upload runs once the folder is renamed on disk, and before the daemon sees it.
#[tokio::test]
async fn us2_15_upload_queued_before_the_rename_of_its_folder_is_not_lost() {
    let s = Synced::start_held(&["d/", "d/a.txt"], Held::Paused).await;
    s.write("d/a.txt", b"v1");
    s.wait_queued("upload", 1).await;
    s.rename("d", "e");
    s.release(Held::Paused);
    s.converges(&[("e", "d", FOLDER), ("e/a.txt", "d/a.txt", V1)])
        .await;
}

#[tokio::test]
async fn us2_15_restart_keeps_what_waits_to_be_renamed() {
    for held in HELD {
        let mut s = Synced::start_held(&["d/", "d/a.txt", "x.txt"], held).await;
        s.rename_seen("d", "e").await;
        s.rename_seen("x.txt", "y.txt").await;
        s.stop().await;
        match held {
            Held::Paused => {}
            Held::Unreachable => s.mock.lift_failures(),
            Held::Late => s.retry_later("rename_remote"),
        }
        s.run().await;
        s.converges(&[
            ("e", "d", FOLDER),
            ("e/a.txt", "d/a.txt", V0),
            ("y.txt", "x.txt", V0),
        ])
        .await;
    }
}

#[tokio::test]
async fn us2_15_new_folder_under_the_former_name_of_one_waiting_to_be_renamed() {
    for held in HELD {
        let s = Synced::start_held(&["d/", "d/a.txt"], held).await;
        s.rename_seen("d", "e").await;
        std::fs::create_dir(s.local("d")).unwrap();
        s.write("d/new.txt", b"v0");
        s.wait_row("d/new.txt").await;
        s.release(held);
        s.converges(&[
            ("d", "new", FOLDER),
            ("d/new.txt", "new", V0),
            ("e", "d", FOLDER),
            ("e/a.txt", "d/a.txt", V0),
        ])
        .await;
    }
}

#[tokio::test]
async fn us2_15_item_deleted_while_it_waits_to_be_renamed_is_trashed() {
    for held in HELD {
        let mut s = Synced::start_held(&["d/", "d/a.txt", "x.txt"], held).await;
        s.rename_seen("d", "e").await;
        s.rename_seen("x.txt", "y.txt").await;
        std::fs::remove_dir_all(s.local("e")).unwrap();
        std::fs::remove_file(s.local("y.txt")).unwrap();
        s.wait_queued("delete_remote", 3).await;
        s.release(held);
        let trashed = wait_until(s.limit(T_LOCAL_TO_REMOTE), || async {
            s.remote().len() == 3 && s.remote().iter().all(|(_, _, trashed)| *trashed)
        });
        assert!(trashed.await, "{:?}", s.remote());
        tokio::time::sleep(SETTLE).await;
        assert!(s.live().is_empty());
        s.stop().await;
    }
}

#[tokio::test]
async fn us2_15_new_folder_renamed_before_it_is_created_on_drive() {
    for held in HELD {
        let s = Synced::start_held(&["a.txt", "gone.txt"], held).await;
        std::fs::create_dir(s.local("d")).unwrap();
        s.write("d/new.txt", b"v0");
        s.wait_row("d/new.txt").await;
        s.rename_seen("d", "e").await;
        s.rename_seen("a.txt", "e/a.txt").await;
        std::fs::create_dir(s.local("x")).unwrap();
        s.wait_row("x").await;
        s.rename_seen("gone.txt", "x/gone.txt").await;
        s.move_out("x");
        s.wait_queued("delete_remote", 1).await;
        s.release(held);
        s.converges(&[
            ("e", "new", FOLDER),
            ("e/a.txt", "a.txt", V0),
            ("e/new.txt", "new", V0),
        ])
        .await;
    }
}

/// `x.txt` was in both folders.
#[tokio::test]
async fn us2_15_folder_renamed_to_the_name_of_a_deleted_one() {
    for held in HELD {
        let s = Synced::start_held(&["d/", "d/x.txt", "d/y.txt", "r/", "r/x.txt"], held).await;
        s.move_out("d");
        s.wait_queued("delete_remote", 1).await;
        s.rename("r", "d");
        s.wait_queued("rename_remote", 1).await;
        s.write("d/x.txt", b"v1");
        s.write("d/y.txt", b"v0");
        s.wait_row("d/y.txt").await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        s.release(held);
        s.converges(&[
            ("d", "r", FOLDER),
            ("d/x.txt", "r/x.txt", V1),
            ("d/y.txt", "new", V0),
        ])
        .await;
    }
}

/// The rename queued last must not change the order.
#[tokio::test]
async fn us2_15_file_renamed_twice_out_of_a_deleted_folder_is_kept() {
    for held in HELD {
        let s = Synced::start_held(&["d/", "d/a.txt"], held).await;
        s.rename_seen("d/a.txt", "a.txt").await;
        s.move_out("d");
        s.wait_queued("delete_remote", 1).await;
        s.rename_seen("a.txt", "b.txt").await;
        s.release(held);
        s.converges(&[("b.txt", "d/a.txt", V0)]).await;
    }
}

#[tokio::test]
async fn us2_15_former_name_given_back_before_the_rename_reaches_drive() {
    for held in HELD {
        let s = Synced::start_held(&["a.txt"], held).await;
        s.rename_seen("a.txt", "b.txt").await;
        s.rename_seen("b.txt", "a.txt").await;
        s.release(held);
        s.converges(&[("a.txt", "a.txt", V0)]).await;
    }
}

#[tokio::test]
async fn us2_15_file_and_its_folder_renamed_before_drive_is_reached() {
    for held in HELD {
        let s = Synced::start_held(&["d/", "d/a.txt"], held).await;
        s.rename_seen("d/a.txt", "d/b.txt").await;
        s.rename_seen("d", "e").await;
        s.wait_row("e/b.txt").await;
        s.release(held);
        s.converges(&[("e", "d", FOLDER), ("e/b.txt", "d/a.txt", V0)])
            .await;
    }
}

impl Synced {
    /// Give a Drive file a new content, as another client would.
    fn edit_on_drive(&self, was: &str, content: &[u8]) {
        let mut st = self.mock.state.lock().unwrap();
        let file = st.files.get_mut(&self.ids[was]).unwrap();
        file.content = content.to_vec();
        file.md5 = common::hex_md5(content);
        self.report(&mut st, &self.ids[was]);
    }

    /// [`Self::edit_on_drive`], for a daemon that has not read the change yet.
    fn edit_on_drive_unread(&self, was: &str, content: &[u8]) {
        self.edit_on_drive(was, content);
        self.mock.state.lock().unwrap().change_log.pop();
    }

    /// Have `changes.list` report the file again, last.
    fn report(&self, st: &mut common::DriveState, id: &str) {
        st.change_log.push(ChangeEntry {
            file_id: id.to_owned(),
            removed: false,
        });
    }
}

/// Drive reports the file created in a new folder before the folder itself.
#[tokio::test]
async fn us2_15_changes_on_drive_go_to_the_folder_waiting_to_be_renamed() {
    let s = Synced::start_held(&["d/", "d/sub/", "d/a.txt", "d/sub/b.txt"], Held::Paused).await;
    s.rename_seen("d", "e").await;
    s.edit_on_drive("d/a.txt", b"v1");
    s.edit_on_drive("d/sub/b.txt", b"v1");
    s.mock.insert_file(Some(&s.ids["d"]), "new.txt", b"v0");
    {
        let mut st = s.mock.state.lock().unwrap();
        let folder = st.insert_folder(Some(&s.ids["d"]), "more");
        st.change_log.pop();
        st.insert_file(Some(&folder), "c.txt", b"v0".to_vec());
        s.report(&mut st, &folder);
    }
    s.wait_row("e/more/c.txt").await;
    let imported = |path: &str| {
        with_state_db(&s.fx, |c| {
            c.query_row(
                "SELECT id || ' ' || remote_id FROM sync_item WHERE relative_path = ?1",
                [path],
                |r| r.get::<_, String>(0),
            )
        })
        .unwrap()
    };
    let before = imported("e/new.txt");
    s.release(Held::Paused);
    s.wait_queued("rename_remote", 0).await;
    assert_eq!(imported("e/new.txt"), before);
    s.converges(&[
        ("e", "d", FOLDER),
        ("e/a.txt", "d/a.txt", V1),
        ("e/more", "new", FOLDER),
        ("e/more/c.txt", "new", V0),
        ("e/new.txt", "new", V0),
        ("e/sub", "d/sub", FOLDER),
        ("e/sub/b.txt", "d/sub/b.txt", V1),
    ])
    .await;
}

#[tokio::test]
async fn us2_15_folder_moved_on_drive_into_the_one_waiting_to_be_renamed() {
    let s = Synced::start_held(&["d/", "f/", "f/a.txt"], Held::Paused).await;
    s.rename_seen("d", "e").await;
    {
        let mut st = s.mock.state.lock().unwrap();
        st.files.get_mut(&s.ids["f"]).unwrap().parent_id = Some(s.ids["d"].clone());
        s.report(&mut st, &s.ids["f"]);
    }
    s.mock.insert_file(Some(&s.ids["f"]), "new.txt", b"v0");
    s.wait_queued("download", 1).await;
    s.release(Held::Paused);
    s.converges(&[
        ("e", "d", FOLDER),
        ("e/f", "f", FOLDER),
        ("e/f/a.txt", "f/a.txt", V0),
        ("e/f/new.txt", "new", V0),
    ])
    .await;
}

/// The poller already knows the folder under its former name, and Drive reports the file
/// before the folder.
#[tokio::test]
async fn us2_15_change_on_drive_reported_with_the_rename_of_its_folder() {
    let s = Synced::start(&["d/", "d/a.txt"]).await;
    s.wait_first_poll().await;
    s.edit_on_drive("d/a.txt", b"v1");
    s.rename("d", "e");
    s.converges(&[("e", "d", FOLDER), ("e/a.txt", "d/a.txt", V1)])
        .await;
}

#[tokio::test]
async fn us2_15_file_renamed_over_a_synced_one_replaces_it_on_drive() {
    for held in [None].into_iter().chain(HELD.map(Some)) {
        let paths = ["a.txt", "b.txt"];
        let s = match held {
            None => Synced::start(&paths).await,
            Some(held) => Synced::start_held(&paths, held).await,
        };
        let replaced = s.ids["b.txt"].clone();
        s.write("a.txt", b"v1");
        tokio::time::sleep(Duration::from_millis(500)).await;
        s.rename("a.txt", "b.txt");
        if let Some(held) = held {
            s.wait_queued("delete_remote", 1).await;
            s.release(held);
        }
        let state = s.mock.state.clone();
        s.converges(&[("b.txt", "a.txt", V1)]).await;
        assert!(state.lock().unwrap().files[&replaced].trashed);
    }
}

#[tokio::test]
async fn us2_15_file_saved_through_a_new_one_keeps_its_drive_id() {
    let s = Synced::start_held(&["a.txt"], Held::Paused).await;
    s.write("new.tmpfile", b"v1");
    s.wait_row("new.tmpfile").await;
    s.rename("new.tmpfile", "a.txt");
    s.wait_queued("upload", 1).await;
    s.release(Held::Paused);
    s.converges(&[("a.txt", "a.txt", V1)]).await;
}

#[tokio::test]
async fn us2_15_sub_folder_that_takes_the_place_of_its_folder_is_kept() {
    for held in HELD {
        let s = Synced::start_held(&["d/", "d/a.txt", "d/sub/", "d/sub/b.txt"], held).await;
        s.rename("d/sub", "tmp");
        std::fs::remove_dir_all(s.local("d")).unwrap();
        s.rename("tmp", "d");
        s.wait_queued("rename_remote", 1).await;
        s.release(held);
        s.converges(&[("d", "d/sub", FOLDER), ("d/b.txt", "d/sub/b.txt", V0)])
            .await;
    }
}

#[tokio::test]
async fn us2_15_new_drive_file_in_a_replaced_folder_is_kept() {
    let s = Synced::start_held(&["d/", "d/a.txt", "e/"], Held::Paused).await;
    s.mock.insert_file(Some(&s.ids["e"]), "new.txt", b"v0");
    s.wait_row("e/new.txt").await;
    s.rename("d", "e");
    s.wait_queued("delete_remote", 1).await;
    s.release(Held::Paused);
    s.converges(&[
        ("e", "d", FOLDER),
        ("e/a.txt", "d/a.txt", V0),
        ("e/new.txt", "new", V0),
    ])
    .await;
}

#[tokio::test]
async fn us2_15_change_on_drive_of_a_replaced_item_is_ignored() {
    let paths = ["a.txt", "b.txt", "d/", "e/", "k/"];
    let s = Synced::start_held(&paths, Held::Paused).await;
    s.rename("a.txt", "b.txt");
    s.rename("d", "e");
    s.wait_queued("delete_remote", 2).await;
    // Its former path is free again.
    s.rename_seen("b.txt", "c.txt").await;
    s.edit_on_drive("b.txt", b"v1");
    s.mock.insert_file(Some(&s.ids["e"]), "late.txt", b"v0");
    s.mock.insert_file(Some(&s.ids["k"]), "seen.txt", b"v0");
    s.wait_row("k/seen.txt").await;
    assert!(item_state(&s.fx, "b.txt").is_none(), "b.txt is back");
    s.release(Held::Paused);
    s.converges(&[
        ("c.txt", "a.txt", V0),
        ("e", "d", FOLDER),
        ("k", "k", FOLDER),
        ("k/seen.txt", "new", V0),
    ])
    .await;
}

#[tokio::test]
async fn us2_15_new_file_that_leaves_with_its_folder_is_forgotten() {
    let s = Synced::start_held(&["a.txt", "d/"], Held::Paused).await;
    s.write("d/new.txt", b"v0");
    s.wait_row("d/new.txt").await;
    s.move_out("d");
    s.wait_queued("delete_remote", 1).await;
    s.release(Held::Paused);
    s.nothing_waits().await;
    s.converges(&[("a.txt", "a.txt", V0)]).await;
}

#[tokio::test]
async fn us2_15_new_items_deleted_while_the_daemon_is_stopped_are_forgotten() {
    let mut s = Synced::start_held(&["a.txt"], Held::Paused).await;
    std::fs::create_dir(s.local("d")).unwrap();
    s.write("d/new.txt", b"v0");
    s.wait_row("d/new.txt").await;
    s.stop().await;
    std::fs::remove_dir_all(s.local("d")).unwrap();
    s.run().await;
    s.nothing_waits().await;
    s.converges(&[("a.txt", "a.txt", V0)]).await;
}

/// The queue as an earlier version left it: the row at its former path, and the new one
/// in the operation.
#[tokio::test]
async fn us2_15_renames_queued_by_an_earlier_version_are_carried_out() {
    let mut s = Synced::start(&["d/", "d/a.txt", "x.txt", "undone.txt"]).await;
    s.stop().await;
    s.rename("d", "e");
    s.write("e/a.txt", b"v1");
    s.rename("x.txt", "y.txt");
    with_state_db(&s.fx, |c| {
        c.execute_batch(
            "INSERT INTO sync_item
                (mapping_id, relative_path, kind, last_synced_at, state)
             VALUES (1, 'e/a.txt', 'file', 0, 'pending_local');
             INSERT INTO pending_operation
                (sync_item_id, op, payload, next_attempt_at, enqueued_at)
             SELECT id, 'upload', NULL, 0, 0 FROM sync_item WHERE relative_path = 'e/a.txt'
             UNION ALL
             SELECT i.id, 'rename_remote', json_object('new_relative_path', r.column2), 0, 0
             FROM (VALUES ('d', 'e'), ('x.txt', 'y.txt'), ('undone.txt', 'no.txt')) r
             JOIN sync_item i ON i.relative_path = r.column1;",
        )
    })
    .unwrap();
    s.run().await;
    s.converges(&[
        ("e", "d", FOLDER),
        ("e/a.txt", "d/a.txt", V1),
        ("undone.txt", "undone.txt", V0),
        ("y.txt", "x.txt", V0),
    ])
    .await;
}

/// The daemon ended, or the power was lost, between the rename on the disk and that of the rows.
#[tokio::test]
async fn us2_15_rename_made_on_drive_and_interrupted_keeps_the_drive_items() {
    let mut s = Synced::start(&[
        "d/", "d/a.txt", "x.txt", "kept.txt", "m/", "m/a.txt", "m/b.txt",
    ])
    .await;
    s.stop().await;
    s.move_on_drive("d", "", "e");
    s.move_on_drive("x.txt", "", "y.txt");
    s.move_on_drive("m", "", "n");
    s.rename("d", "e");
    std::fs::create_dir(s.local("n")).unwrap();
    s.rename("m/a.txt", "n/a.txt");
    s.rename("x.txt", "y.txt");
    with_state_db(&s.fx, |c| {
        c.execute_batch(
            "INSERT INTO pending_operation (sync_item_id, op, payload, next_attempt_at, enqueued_at)
             SELECT i.id, 'rename_local',
                    json_object('new_relative_path', r.column2, 'begun', json('true')), 0, 0
             FROM (VALUES ('d', 'e'), ('x.txt', 'y.txt'), ('m', 'n')) r
             JOIN sync_item i ON i.relative_path = r.column1;",
        )
    })
    .unwrap();
    s.run().await;
    s.converges(&[
        ("e", "d", FOLDER),
        ("e/a.txt", "d/a.txt", V0),
        ("kept.txt", "kept.txt", V0),
        ("n", "m", FOLDER),
        ("n/a.txt", "m/a.txt", V0),
        ("n/b.txt", "m/b.txt", V0),
        ("y.txt", "x.txt", V0),
    ])
    .await;
}

/// The operation reads its path just before the folder is renamed again, or deleted.
#[tokio::test]
async fn us2_15_rename_into_a_folder_gone_since_does_not_create_it() {
    let mut s = Synced::start_held(&["a.txt", "kept.txt"], Held::Paused).await;
    s.stop().await;
    std::fs::remove_file(s.local("a.txt")).unwrap();
    with_state_db(&s.fx, |c| {
        c.execute_batch(
            "UPDATE sync_item SET relative_path = 'gone/a.txt' WHERE relative_path = 'a.txt';
             INSERT INTO pending_operation (sync_item_id, op, next_attempt_at, enqueued_at)
             SELECT id, 'rename_remote', 0, 0 FROM sync_item WHERE relative_path = 'gone/a.txt';",
        )
    })
    .unwrap();
    s.run().await;
    let trashed = wait_until(T_LOCAL_TO_REMOTE, || async {
        s.remote() == s.expect(&[("a.txt", "a.txt", true), ("kept.txt", "kept.txt", false)])
    });
    assert!(trashed.await, "{:?}", s.remote());
    s.stop().await;
}

#[tokio::test]
async fn us2_15_rename_given_up_is_tried_again_at_start_up() {
    let mut s = Synced::start_held(&["a.txt", "b.txt", "c.txt"], Held::Paused).await;
    s.rename_seen("a.txt", "z.txt").await;
    s.rename("b.txt", "c.txt");
    s.wait_queued("delete_remote", 1).await;
    s.stop().await;
    with_state_db(&s.fx, |c| {
        c.execute(
            "UPDATE pending_operation SET attempts = 11, next_attempt_at = 32503680000",
            [],
        )
    })
    .unwrap();
    s.run().await;
    s.converges(&[("c.txt", "b.txt", V0), ("z.txt", "a.txt", V0)])
        .await;
}

// ---------------------------------------------------------------------------
// what waits while Drive is unreachable, and what is given up
// ---------------------------------------------------------------------------

impl Synced {
    /// Every queued operation is due, after failing as often as it may but once.
    fn one_attempt_left(&self) {
        with_state_db(&self.fx, |c| {
            c.execute(
                "UPDATE pending_operation SET attempts = 9, next_attempt_at = 0",
                [],
            )
        })
        .unwrap();
    }

    /// Wait until an operation has failed because Drive cannot be reached.
    async fn wait_unreachable(&self) {
        let waiting = wait_until(T_REMOTE_TO_LOCAL, || async {
            with_state_db(&self.fx, |c| {
                c.query_row(
                    "SELECT COUNT(*) FROM pending_operation
                     WHERE last_error LIKE '%503%' AND next_attempt_at > unixepoch()",
                    [],
                    |r| r.get::<_, i64>(0),
                )
            })
            .unwrap()
                > 0
        });
        assert!(waiting.await, "Drive should be found unreachable");
    }

    fn status(&self) -> serde_json::Value {
        let out = common::air_drive_cmd(&self.fx, &self.mock)
            .args(["status", "--json"])
            .output()
            .unwrap();
        serde_json::from_slice(&out.stdout).unwrap()
    }
}

#[tokio::test]
async fn us2_19_changes_wait_as_long_as_drive_is_unreachable() {
    let s = Synced::start(&["changed.txt", "d/", "gone.txt", "old.txt", "remote.txt"]).await;
    s.wait_first_poll().await;
    s.downloads(|d| d.failing = true);
    s.edit_on_drive("remote.txt", b"v1");
    s.wait_downloads(1, 1).await;

    s.mock.fail_next_n(usize::MAX);
    s.downloads(|d| d.failing = false);
    s.write("changed.txt", b"v1");
    s.write("created.txt", b"v1");
    s.write("d/created.txt", b"v1");
    std::fs::remove_file(s.local("gone.txt")).unwrap();
    s.rename("old.txt", "renamed.txt");
    s.wait_queued("delete_remote", 1).await;
    s.wait_queued("rename_remote", 1).await;
    s.wait_queued("upload", 4).await;
    s.one_attempt_left();

    s.wait_unreachable().await;
    let status = s.status();
    assert_eq!(status["last_error"]["kind"], "transient", "{status:#}");
    assert_eq!(status["failed"]["count"], 0, "{status:#}");
    assert_eq!(status["pending"]["downloads"], 1, "{status:#}");

    s.mock.lift_failures();
    let recovered = wait_until(T_DRIVE_BACK, || async {
        let status = s.status();
        status["last_error"].is_null() && status["state"] == "idle"
    });
    assert!(recovered.await, "{:#}", s.status());
    s.converges(&[
        ("changed.txt", "changed.txt", V1),
        ("created.txt", "new", V1),
        ("d", "d", FOLDER),
        ("d/created.txt", "new", V1),
        ("remote.txt", "remote.txt", V1),
        ("renamed.txt", "old.txt", V0),
    ])
    .await;
}

#[tokio::test]
async fn us2_19_what_fails_on_its_own_is_given_up_until_the_next_start() {
    use std::os::unix::fs::PermissionsExt;
    let set_mode = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    let mut s = Synced::start(&["remote.txt"]).await;
    s.wait_first_poll().await;
    s.downloads(|d| d.failing = true);
    s.edit_on_drive("remote.txt", b"v1");
    s.wait_downloads(1, 1).await;
    s.cli("pause");
    s.write("private.txt", b"v1");
    set_mode(&s.local("private.txt"), 0o000);
    s.wait_queued("upload", 1).await;
    s.one_attempt_left();
    s.cli("resume");

    let given_up = wait_until(T_LOCAL_TO_REMOTE, || async {
        s.status()["failed"]["count"] == 2
    });
    assert!(given_up.await, "{:#}", s.status());
    let status = s.status();
    assert_eq!(status["state"], "idle");
    assert_eq!(status["pending"]["uploads"], 0);
    assert_eq!(status["pending"]["downloads"], 0);
    for (path, error) in [
        ("private.txt", "permission denied"),
        ("remote.txt", "HTTP 400"),
    ] {
        let listed = status["failed"]["operations"].as_array().unwrap();
        assert!(
            listed
                .iter()
                .any(|f| f["path"] == path && f["error"].as_str().unwrap().contains(error)),
            "{status:#}"
        );
    }

    s.stop().await;
    s.downloads(|d| d.failing = false);
    set_mode(&s.local("private.txt"), 0o644);
    s.run().await;
    s.converges(&[("private.txt", "new", V1), ("remote.txt", "remote.txt", V1)])
        .await;
}

#[tokio::test]
async fn us2_19_edit_of_a_file_whose_download_waits_for_drive_to_be_reachable_is_kept() {
    let s = Synced::start(&["a.txt"]).await;
    s.wait_first_poll().await;
    s.downloads(|d| d.failing = true);
    s.edit_on_drive("a.txt", b"theirs");
    s.wait_downloads(1, 1).await;
    s.mock.fail_next_n(usize::MAX);
    s.downloads(|d| d.failing = false);
    s.write("a.txt", b"mine");
    s.wait_queued("upload", 1).await;
    s.one_attempt_left();
    s.wait_unreachable().await;
    s.mock.lift_failures();
    s.keeps_both_edits("a.txt").await;
}

#[tokio::test]
async fn us2_19_edit_made_while_stopped_of_a_file_whose_download_was_given_up_is_kept() {
    let mut s = Synced::start(&["a.txt"]).await;
    s.wait_first_poll().await;
    s.downloads(|d| d.failing = true);
    s.edit_on_drive("a.txt", b"theirs");
    s.wait_downloads(1, 1).await;
    s.one_attempt_left();
    let given_up = wait_until(T_LOCAL_TO_REMOTE, || async {
        s.status()["failed"]["count"] == 1
    });
    assert!(given_up.await, "{:#}", s.status());
    s.stop().await;
    s.downloads(|d| d.failing = false);
    s.write("a.txt", b"mine");
    s.run().await;
    s.keeps_both_edits("a.txt").await;
}

// ---------------------------------------------------------------------------
// an edit is sent over the version it was made on only
// ---------------------------------------------------------------------------

impl Synced {
    fn updates(&self, set: impl FnOnce(&mut common::Updates)) {
        set(&mut self.mock.state.lock().unwrap().updates);
    }

    fn updates_received(&self) -> usize {
        self.mock.state.lock().unwrap().updates.received
    }

    fn content_on_drive(&self, was: &str) -> Vec<u8> {
        self.mock.state.lock().unwrap().files[&self.ids[was]]
            .content
            .clone()
    }

    /// An operation that fails from now on is not tried again before
    /// [`release_retries`](Self::release_retries), however long the test takes to pause the sync.
    fn hold_retries(&self) {
        with_state_db(&self.fx, |c| {
            c.execute_batch(
                "CREATE TRIGGER hold_retries AFTER UPDATE OF next_attempt_at ON pending_operation
                 BEGIN
                     UPDATE pending_operation SET next_attempt_at = unixepoch() + 3600
                     WHERE id = NEW.id;
                 END",
            )
        })
        .unwrap();
    }

    fn release_retries(&self) {
        with_state_db(&self.fx, |c| {
            c.execute_batch(
                "DROP TRIGGER hold_retries;
                 UPDATE pending_operation SET next_attempt_at = unixepoch()",
            )
        })
        .unwrap();
    }

    /// Wait until an operation of this kind has failed with such an error.
    async fn wait_failed(&self, op: &str, error: &str) {
        let failed = wait_until(T_LOCAL_TO_REMOTE, || async {
            with_state_db(&self.fx, |c| {
                c.query_row(
                    "SELECT EXISTS (SELECT 1 FROM pending_operation
                                    WHERE op = ?1 AND instr(last_error, ?2))",
                    [op, error],
                    |r| r.get::<_, bool>(0),
                )
            })
            .unwrap()
        });
        assert!(failed.await, "{op} should fail with {error}");
    }
}

#[tokio::test]
async fn us2_20_edit_sent_before_a_change_on_drive_is_read_keeps_both() {
    let s = Synced::start(&["a.txt"]).await;
    s.wait_first_poll().await;
    s.edit_on_drive_unread("a.txt", b"theirs");
    s.write("a.txt", b"mine");
    let opened = wait_until(T_LOCAL_TO_REMOTE, || async { !s.conflicts().is_empty() });
    assert!(opened.await, "a conflict should be open: {:?}", s.live());
    s.report_again().await;
    assert_eq!(s.updates_received(), 0);
    s.keeps_both_edits("a.txt").await;
}

#[tokio::test]
async fn us2_20_file_saved_through_a_new_one_after_an_unread_change_keeps_both() {
    let s = Synced::start(&["a.txt"]).await;
    s.wait_first_poll().await;
    s.edit_on_drive_unread("a.txt", b"theirs");
    s.write("a.txt.new", b"mine");
    s.rename("a.txt.new", "a.txt");
    s.keeps_both_edits("a.txt").await;
}

#[tokio::test]
async fn us2_20_edits_made_on_one_side_only_are_all_sent() {
    let s = Synced::start(&["a.txt"]).await;
    s.wait_first_poll().await;
    for (sent, content) in [b"v1", b"v2", b"v3"].iter().enumerate() {
        s.write("a.txt", *content);
        s.wait_content("a.txt", *content).await;
        assert_eq!(s.updates_received(), sent + 1);
    }
    for content in [b"w1", b"w2", b"w3"] {
        s.write("a.txt", content);
    }
    s.wait_content("a.txt", b"w3").await;
    s.report_again().await;
    s.nothing_waits().await;
    assert_eq!(s.conflicts(), []);
    s.converges(&[("a.txt", "a.txt", Some(b"w3"))]).await;
}

#[tokio::test]
async fn us2_20_same_change_made_on_both_sides_sends_nothing() {
    let s = Synced::start(&["a.txt"]).await;
    s.wait_first_poll().await;
    s.edit_on_drive_unread("a.txt", b"same");
    s.write("a.txt", b"same");
    let recorded = wait_until(T_LOCAL_TO_REMOTE, || async {
        let md5: String = with_state_db(&s.fx, |c| {
            c.query_row("SELECT md5 FROM sync_item", [], |r| r.get(0))
        })
        .unwrap();
        md5 == common::hex_md5(b"same")
    });
    assert!(recorded.await);
    s.report_again().await;
    s.nothing_waits().await;
    assert_eq!(s.updates_received(), 0);
    assert_eq!(s.conflicts(), []);
    s.converges(&[("a.txt", "a.txt", Some(b"same"))]).await;
}

#[tokio::test]
async fn us2_20_edit_of_a_file_whose_download_was_given_up_leaves_the_drive_version() {
    let mut s = Synced::start(&["a.txt"]).await;
    s.wait_first_poll().await;
    s.downloads(|d| d.failing = true);
    s.edit_on_drive("a.txt", b"theirs");
    s.wait_downloads(1, 1).await;
    let given_up = async |s: &Synced| {
        s.one_attempt_left();
        let given_up = wait_until(T_LOCAL_TO_REMOTE, || async {
            s.status()["failed"]["count"] == 1
        });
        assert!(given_up.await, "{:#}", s.status());
    };
    given_up(&s).await;

    s.write("a.txt", b"mine");
    let edit_seen = wait_until(T_LOCAL_TO_REMOTE, || async {
        s.status()["pending"]["downloads"] == 1
    });
    assert!(edit_seen.await, "{:#}", s.status());
    s.wait_queued("upload", 0).await;
    given_up(&s).await;
    assert_eq!(s.content_on_drive("a.txt"), b"theirs");
    assert_eq!(s.updates_received(), 0);
    assert_eq!(s.fx.walk_local(), [("a.txt".to_owned(), b"mine".to_vec())]);

    s.stop().await;
    s.downloads(|d| d.failing = false);
    s.run().await;
    s.keeps_both_edits("a.txt").await;
}

/// The poller reports the daemon's own version before the upload is tried again, which sends
/// nothing when the file is as it was then.
#[tokio::test]
async fn us2_20_edit_made_after_an_upload_whose_answer_was_lost_is_sent() {
    for (last, updates) in [(b"v2", 2), (b"v0", 2), (b"v1", 1)] {
        let s = Synced::start(&["a.txt"]).await;
        s.wait_first_poll().await;
        s.updates(|u| u.answer_lost = true);
        s.hold_retries();
        s.write("a.txt", b"v1");
        s.wait_failed("upload", "HTTP 400").await;
        assert_eq!(s.content_on_drive("a.txt"), b"v1");
        s.cli("pause");
        s.release_retries();
        s.updates(|u| u.answer_lost = false);
        s.write("a.txt", last);
        s.wait_queued("upload", 2).await;
        s.report_again().await;
        assert_eq!(s.conflicts(), []);
        s.cli("resume");
        s.wait_content("a.txt", last).await;
        s.nothing_waits().await;
        assert_eq!(s.updates_received(), updates);
        assert_eq!(s.conflicts(), []);
        s.converges(&[("a.txt", "a.txt", Some(last))]).await;
    }
}

impl Synced {
    /// `a.txt` in sync, the daemon killed while `v1` was being sent: Drive has it.
    async fn killed_during_an_upload() -> Self {
        let mut s = Self::start(&["a.txt", "kept.txt"]).await;
        s.wait_first_poll().await;
        s.updates(|u| u.delay = Duration::from_secs(60));
        s.write("a.txt", b"v1");
        s.wait_content("a.txt", b"v1").await;
        s.daemon.take().unwrap().kill().await;
        s.updates(|u| u.delay = Duration::ZERO);
        s
    }
}

#[tokio::test]
async fn us2_20_file_deleted_after_the_daemon_was_killed_during_an_upload_is_deleted_on_drive() {
    let mut s = Synced::killed_during_an_upload().await;
    std::fs::remove_file(s.local("a.txt")).unwrap();
    s.run().await;
    s.wait_remote(&[("a.txt", "a.txt", true), ("kept.txt", "kept.txt", false)])
        .await;
    s.nothing_waits().await;
    s.converges(&[("kept.txt", "kept.txt", V0)]).await;
}

#[tokio::test]
async fn us2_20_file_deleted_while_stopped_comes_back_with_a_change_made_on_drive() {
    let mut s = Synced::killed_during_an_upload().await;
    std::fs::remove_file(s.local("a.txt")).unwrap();
    s.edit_on_drive("a.txt", b"theirs");
    s.run().await;
    s.takes_the_version_from_drive().await;
}

#[tokio::test]
async fn us2_20_edit_made_after_the_daemon_was_killed_during_an_upload_is_sent() {
    let mut s = Synced::killed_during_an_upload().await;
    s.write("a.txt", b"v2");
    s.run().await;
    s.wait_content("a.txt", b"v2").await;
    s.nothing_waits().await;
    assert_eq!(s.conflicts(), []);
    s.converges(&[
        ("a.txt", "a.txt", Some(b"v2")),
        ("kept.txt", "kept.txt", V0),
    ])
    .await;
}

#[tokio::test]
async fn us2_20_edit_of_a_file_changed_and_trashed_on_drive_goes_to_the_desktop_trash() {
    let mut s = Synced::start(&["a.txt"]).await;
    s.wait_first_poll().await;
    s.edit_on_drive_unread("a.txt", b"theirs");
    let set_trashed = |s: &Synced| {
        let mut st = s.mock.state.lock().unwrap();
        st.files.get_mut(&s.ids["a.txt"]).unwrap().trashed = true;
    };
    set_trashed(&s);
    s.write("a.txt", b"mine");
    s.wait_failed("upload", "in the trash").await;
    s.report(&mut s.mock.state.lock().unwrap(), &s.ids["a.txt"]);
    let gone = wait_until(T_REMOTE_TO_LOCAL, || async { !s.local("a.txt").exists() });
    assert!(gone.await);
    s.nothing_waits().await;
    let in_trash = s.fx.data_home.join("Trash/files/a.txt");
    assert_eq!(std::fs::read(in_trash).unwrap(), b"mine");
    assert_eq!(s.content_on_drive("a.txt"), b"theirs");
    assert_eq!(s.updates_received(), 0);
    s.stop().await;
}

#[tokio::test]
async fn us2_20_edit_is_sent_although_the_version_of_drive_cannot_be_downloaded() {
    let mut s = Synced::start_held(&["a.txt"], Held::Paused).await;
    s.downloads(|d| d.failing = true);
    let copy = s.open_conflict("a.txt").await;
    s.release(Held::Paused);
    let sent = (copy.clone(), "new".to_owned(), Some(b"mine".to_vec()));
    let is_sent = wait_until(T_LOCAL_TO_REMOTE, || async { s.live().contains(&sent) });
    assert!(is_sent.await, "{:?}", s.live());
    s.wait_downloads(1, 1).await;
    assert_eq!(s.conflicts(), [("a.txt".to_owned(), copy)]);
    s.stop().await;
}

/// The change is read, but its download did not go through.
#[tokio::test]
async fn us2_20_edit_of_a_file_changed_then_deleted_on_drive_stays_on_disk() {
    for is_removed in [false, true] {
        let mut s = Synced::start_held(&["a.txt"], Held::Paused).await;
        s.write("a.txt", b"mine");
        s.edit_on_drive("a.txt", b"theirs");
        s.wait_downloads(1, 0).await;
        s.downloads(|d| d.failing = true);
        {
            let mut st = s.mock.state.lock().unwrap();
            let id = s.ids["a.txt"].clone();
            if is_removed {
                st.files.remove(&id);
            } else {
                st.files.get_mut(&id).unwrap().trashed = true;
            }
            st.change_log.push(ChangeEntry {
                file_id: id,
                removed: is_removed,
            });
        }
        s.wait_queued("delete_local", 1).await;
        assert_eq!(s.conflicts().len(), 1, "removed: {is_removed}");
        s.release(Held::Paused);
        s.nothing_waits().await;
        assert_eq!(s.conflicts(), [], "removed: {is_removed}");
        let left = s.fx.walk_local();
        let [(name, content)] = left.as_slice() else {
            panic!("removed: {is_removed}, {left:?}");
        };
        assert!(name.starts_with("a.conflict-"), "{name}");
        assert_eq!(content, b"mine");
        let sent = (name.clone(), "new".to_owned(), Some(b"mine".to_vec()));
        assert_eq!(s.live(), [sent], "removed: {is_removed}");
        s.stop().await;
    }
}

#[tokio::test]
async fn us2_20_conflict_is_closed_with_its_folder_trashed_on_drive_not_with_another_file() {
    let mut s = Synced::start_held(&["d/", "d/a.txt", "d/b.txt"], Held::Paused).await;
    s.downloads(|d| d.failing = true);
    let copy = s.open_conflict("d/a.txt").await;
    let trash = |was: &str| {
        let mut st = s.mock.state.lock().unwrap();
        st.files.get_mut(&s.ids[was]).unwrap().trashed = true;
        st.trash_below(&s.ids[was]);
        s.report(&mut st, &s.ids[was]);
    };
    trash("d/b.txt");
    s.wait_queued("delete_local", 1).await;
    s.release(Held::Paused);
    s.wait_queued("delete_local", 0).await;
    assert!(!s.local("d/b.txt").exists());
    assert_eq!(s.conflicts(), [("d/a.txt".to_owned(), format!("d/{copy}"))]);
    trash("d");
    s.wait_conflicts(&[]).await;
    assert!(!s.local("d").exists());
    s.stop().await;
}

// ---------------------------------------------------------------------------
// a new file, and what Drive may already have for it
// ---------------------------------------------------------------------------

impl Synced {
    fn creations(&self, set: impl FnOnce(&mut common::Creations)) {
        set(&mut self.mock.state.lock().unwrap().creations);
    }

    /// Create a file on Drive that the daemon has not read yet.
    fn create_on_drive_unread(&mut self, path: &str, content: &[u8]) {
        let (folder, name) = path.rsplit_once('/').unwrap_or(("", path));
        let folder = self.ids.get(folder).unwrap_or(&self.root_id);
        let id = self.mock.insert_file(Some(folder), name, content);
        self.mock.state.lock().unwrap().change_log.pop();
        self.ids.insert(path.to_owned(), id);
    }

    /// A daemon that got no answer to the creation of `a.txt`, now paused.
    async fn paused_after_a_creation_without_an_answer() -> Self {
        Self::paused_after_a_creation_without_an_answer_beside(&[]).await
    }

    async fn paused_after_a_creation_without_an_answer_beside(synced: &[&str]) -> Self {
        let s = Self::start(synced).await;
        s.wait_first_poll().await;
        s.creations(|c| c.answer_lost = true);
        s.hold_retries();
        s.write("a.txt", b"v0");
        s.wait_failed("upload", "HTTP 400").await;
        s.cli("pause");
        s.release_retries();
        s.creations(|c| c.answer_lost = false);
        s
    }
}

#[tokio::test]
async fn us2_23_new_file_whose_name_was_just_taken_on_drive_is_a_conflict_copy() {
    let mut s = Synced::start(&[]).await;
    s.wait_first_poll().await;
    s.create_on_drive_unread("a.txt", b"theirs");
    s.write("a.txt", b"mine");
    let opened = wait_until(T_LOCAL_TO_REMOTE, || async { !s.conflicts().is_empty() });
    assert!(opened.await, "a conflict should be open: {:?}", s.live());
    s.report_again().await;
    s.keeps_both_edits("a.txt").await;
}

#[tokio::test]
async fn us2_23_new_file_with_the_name_and_the_content_of_one_just_created_on_drive_is_it() {
    let mut s = Synced::start(&["d/"]).await;
    s.wait_first_poll().await;
    s.create_on_drive_unread("d/it's.txt", b"v0");
    s.write("d/it's.txt", b"v0");
    s.wait_remote(&[("d", "d", false), ("d/it's.txt", "d/it's.txt", false)])
        .await;
    s.report_again().await;
    s.nothing_waits().await;
    assert_eq!(s.conflicts(), []);
    s.converges(&[("d", "d", FOLDER), ("d/it's.txt", "d/it's.txt", V0)])
        .await;
}

impl Synced {
    /// `a.txt` is a file of Drive that cannot be downloaded, and the new local one of that name
    /// a conflict copy, whose path is returned.
    async fn start_with_a_name_taken() -> (Self, String) {
        let mut s = Self::start(&[]).await;
        s.wait_first_poll().await;
        s.downloads(|d| d.failing = true);
        s.create_on_drive_unread("a.txt", b"theirs");
        s.write("a.txt", b"mine");
        s.wait_downloads(1, 1).await;
        let copy = s.conflicts().remove(0).1;
        // For the rename made by the daemon to be reported before any other one.
        tokio::time::sleep(SETTLE).await;
        (s, copy)
    }

    /// Know the file created on Drive for `a.txt` by that name.
    fn know_the_created_file(&mut self) {
        let id = self.remote().remove(0).0;
        self.ids.insert("a.txt".to_owned(), id);
        self.uploads += 1;
    }
}

#[tokio::test]
async fn us2_23_file_whose_name_was_taken_stays_when_the_other_one_leaves_drive() {
    let (s, copy) = Synced::start_with_a_name_taken().await;
    {
        let mut st = s.mock.state.lock().unwrap();
        st.files.get_mut(&s.ids["a.txt"]).unwrap().trashed = true;
        s.report(&mut st, &s.ids["a.txt"]);
    }
    s.wait_queued("delete_local", 0).await;
    s.converges(&[(&copy, "new", Some(b"mine"))]).await;
}

#[tokio::test]
async fn us2_23_file_whose_name_was_taken_is_renamed_without_the_other_one() {
    let (s, copy) = Synced::start_with_a_name_taken().await;
    s.rename_seen(&copy, "b.txt").await;
    s.downloads(|d| d.failing = false);
    s.converges(&[
        ("a.txt", "a.txt", Some(b"theirs")),
        ("b.txt", "new", Some(b"mine")),
    ])
    .await;
}

#[tokio::test]
async fn us2_23_file_put_back_while_drive_still_lists_the_deleted_one_is_a_new_one() {
    for content in [V0, V1] {
        let s = Synced::start(&["a.txt"]).await;
        s.mock.state.lock().unwrap().listed_late = vec![s.ids["a.txt"].clone()];
        std::fs::remove_file(s.local("a.txt")).unwrap();
        let deleted = wait_until(T_LOCAL_TO_REMOTE, || async {
            s.live().is_empty() && item_state(&s.fx, "a.txt").is_none()
        });
        assert!(deleted.await);
        s.write("a.txt", content.unwrap());
        s.converges(&[("a.txt", "new", content)]).await;
    }
}

/// Reported before the upload is tried again, or after.
#[tokio::test]
async fn us2_23_change_made_on_drive_to_a_file_whose_creation_got_no_answer_is_applied() {
    for is_read_first in [true, false] {
        for (name, content) in [("report.txt", V0), ("a.txt", V1), ("report.txt", V1)] {
            let mut s = Synced::paused_after_a_creation_without_an_answer().await;
            s.know_the_created_file();
            s.move_on_drive("a.txt", "", name);
            s.edit_on_drive("a.txt", content.unwrap());
            if is_read_first {
                s.report_again().await;
            }
            s.cli("resume");
            s.converges(&[(name, "a.txt", content)]).await;
        }
    }
}

/// Drive tells the content from before the change when the upload is tried again.
#[tokio::test]
async fn us2_23_change_read_while_a_created_file_is_looked_for_is_applied() {
    let mut s = Synced::paused_after_a_creation_without_an_answer().await;
    s.know_the_created_file();
    let delay = |delay: Duration| {
        let mut st = s.mock.state.lock().unwrap();
        st.metadata_delays.insert(s.ids["a.txt"].clone(), delay);
    };
    delay(Duration::from_secs(15));
    let asked = s.requests_about(&["a.txt"]).await.len();
    s.cli("resume");
    let is_asked = wait_until(T_LOCAL_TO_REMOTE, || async {
        s.requests_about(&["a.txt"]).await.len() > asked
    });
    assert!(is_asked.await);
    s.edit_on_drive("a.txt", b"v1");
    s.report_again().await;
    delay(Duration::ZERO);
    s.converges(&[("a.txt", "a.txt", V1)]).await;
}

/// The change that tells of the creation is read before the deletion, after it, or never as
/// nothing was created.
#[tokio::test]
async fn us2_23_file_deleted_after_a_creation_without_an_answer_leaves_drive() {
    for (is_created, is_read_first) in [(true, true), (true, false), (false, false)] {
        let mut s = Synced::paused_after_a_creation_without_an_answer().await;
        s.know_the_created_file();
        if is_read_first {
            s.report_again().await;
        }
        std::fs::remove_file(s.local("a.txt")).unwrap();
        s.wait_queued("delete_remote", 1).await;
        if !is_created {
            let mut st = s.mock.state.lock().unwrap();
            st.files.remove(&s.ids["a.txt"]);
        }
        s.cli("resume");
        s.nothing_waits().await;
        s.converges(&[]).await;
    }
}

#[tokio::test]
async fn us2_23_file_deleted_while_stopped_after_a_creation_without_an_answer_leaves_drive() {
    let mut s = Synced::paused_after_a_creation_without_an_answer_beside(&["kept.txt"]).await;
    s.stop().await;
    std::fs::remove_file(s.local("a.txt")).unwrap();
    s.uploads += 1;
    s.run().await;
    s.cli("resume");
    s.nothing_waits().await;
    s.converges(&[("kept.txt", "kept.txt", V0)]).await;
}

/// How a new file leaves the synced folder.
#[derive(Clone, Copy, PartialEq)]
enum Leaves {
    Deleted,
    Ignored,
    WithItsFolder,
}

/// A new file leaves the synced folder while its first upload is prepared, or while Drive
/// creates it.
async fn leaves_during_its_first_upload(leaves: Leaves) {
    let first_upload = async |is_prepared: bool| {
        let mut s = Synced::start(&["d/"]).await;
        s.wait_first_poll().await;
        let slow = Duration::from_secs(3);
        s.creations(|c| {
            *(if is_prepared {
                &mut c.ids_delay
            } else {
                &mut c.delay
            }) = slow
        });
        s.write("d/a.txt", b"v0");
        let started = wait_until(T_LOCAL_TO_REMOTE, || async {
            if is_prepared {
                s.mock.state.lock().unwrap().creations.ids_asked > 0
            } else {
                s.live().len() > 1
            }
        });
        assert!(started.await);
        match leaves {
            Leaves::Deleted => std::fs::remove_file(s.local("d/a.txt")).unwrap(),
            Leaves::Ignored => s.rename("d/a.txt", "d/a.txt~"),
            Leaves::WithItsFolder => s.move_out("d"),
        }
        tokio::time::sleep(slow + Duration::from_secs(1)).await;
        s.nothing_waits().await;
        if leaves == Leaves::Ignored {
            assert_eq!(std::fs::read(s.local("d/a.txt~")).unwrap(), b"v0");
            std::fs::remove_file(s.local("d/a.txt~")).unwrap();
        }
        s.uploads += usize::from(!is_prepared);
        let left = [("d", "d", FOLDER)];
        let left = &left[usize::from(leaves == Leaves::WithItsFolder)..];
        s.converges(left).await;
    };
    tokio::join!(first_upload(true), first_upload(false));
}

#[tokio::test]
async fn us2_23_file_deleted_during_its_first_upload_leaves_drive() {
    leaves_during_its_first_upload(Leaves::Deleted).await;
}

#[tokio::test]
async fn us2_23_file_given_an_ignored_name_during_its_first_upload_leaves_drive() {
    leaves_during_its_first_upload(Leaves::Ignored).await;
}

#[tokio::test]
async fn us2_23_file_moved_out_with_its_folder_during_its_first_upload_leaves_drive() {
    leaves_during_its_first_upload(Leaves::WithItsFolder).await;
}

#[tokio::test]
async fn us2_23_file_replaced_by_a_synced_one_before_its_creation_is_not_sent() {
    let s = Synced::start(&["b.txt"]).await;
    s.wait_first_poll().await;
    s.creations(|c| c.ids_delay = Duration::from_secs(4));
    s.write("a.txt", b"v1");
    let prepared = wait_until(T_LOCAL_TO_REMOTE, || async {
        s.mock.state.lock().unwrap().creations.ids_asked > 0
    });
    assert!(prepared.await);
    s.rename("b.txt", "a.txt");
    tokio::time::sleep(Duration::from_secs(5)).await;
    s.nothing_waits().await;
    s.converges(&[("a.txt", "b.txt", V0)]).await;
}

#[tokio::test]
async fn us2_23_file_deleted_before_its_first_upload_is_not_sent() {
    let s = Synced::start(&[]).await;
    s.wait_first_poll().await;
    s.cli("pause");
    s.write("a.txt", b"v0");
    s.wait_queued("upload", 1).await;
    std::fs::remove_file(s.local("a.txt")).unwrap();
    s.nothing_waits().await;
    s.cli("resume");
    s.converges(&[]).await;
}

/// The folder is on Drive already, or not yet.
#[tokio::test]
async fn us2_23_file_whose_creation_got_no_answer_leaves_drive_with_the_folder_it_was_moved_to() {
    let leaves = async |folder: &[&str]| {
        let mut s = Synced::paused_after_a_creation_without_an_answer_beside(folder).await;
        s.know_the_created_file();
        if folder.is_empty() {
            std::fs::create_dir(s.local("d")).unwrap();
            s.wait_row("d").await;
        }
        s.rename_seen("a.txt", "d/a.txt").await;
        s.move_out("d");
        s.wait_queued("delete_remote", 1).await;
        s.cli("resume");
        s.nothing_waits().await;
        s.converges(&[]).await;
    };
    tokio::join!(leaves(&["d/"]), leaves(&[]));
}

#[tokio::test]
async fn us2_23_save_by_a_rename_over_a_file_whose_creation_got_no_answer_updates_it() {
    let s = Synced::paused_after_a_creation_without_an_answer().await;
    s.write("draft", b"v1");
    s.wait_row("draft").await;
    s.rename("draft", "a.txt");
    let saved = wait_until(T_LOCAL_TO_REMOTE, || async {
        item_state(&s.fx, "draft").is_none()
    });
    assert!(saved.await);
    s.cli("resume");
    s.nothing_waits().await;
    assert_eq!(s.conflicts(), []);
    s.converges(&[("a.txt", "new", V1)]).await;
}

/// The poller reports the file before the upload is tried again.
#[tokio::test]
async fn us2_23_creation_whose_answer_was_lost_leaves_a_single_file() {
    for (path, content) in [("a.txt", V0), ("a.txt", V1), ("b.txt", V0), ("b.txt", V1)] {
        let s = Synced::paused_after_a_creation_without_an_answer().await;
        if path != "a.txt" {
            s.rename_seen("a.txt", path).await;
        }
        s.write(path, content.unwrap());
        s.report_again().await;
        s.cli("resume");
        s.nothing_waits().await;
        assert_eq!(s.conflicts(), []);
        s.converges(&[(path, "new", content)]).await;
    }
}

#[tokio::test]
async fn us2_23_daemon_killed_during_a_creation_leaves_a_single_file() {
    let mut s = Synced::start(&[]).await;
    s.wait_first_poll().await;
    s.creations(|c| c.delay = Duration::from_secs(60));
    s.write("a.txt", b"v0");
    let created = wait_until(T_LOCAL_TO_REMOTE, || async { !s.live().is_empty() });
    assert!(created.await);
    s.daemon.take().unwrap().kill().await;
    s.creations(|c| c.delay = Duration::ZERO);
    s.run().await;
    s.nothing_waits().await;
    assert_eq!(s.conflicts(), []);
    s.converges(&[("a.txt", "new", V0)]).await;
}

/// The Drive file is still named after the first one when the second one is sent.
#[tokio::test]
async fn us2_23_new_file_under_the_former_name_of_one_whose_creation_got_no_answer() {
    let s = Synced::paused_after_a_creation_without_an_answer().await;
    s.rename_seen("a.txt", "b.txt").await;
    s.write("a.txt", b"v1");
    s.wait_queued("upload", 2).await;
    with_state_db(&s.fx, |c| {
        c.execute(
            "UPDATE pending_operation SET next_attempt_at = unixepoch() + 5
             WHERE op = 'upload' AND sync_item_id =
                   (SELECT id FROM sync_item WHERE relative_path = 'b.txt')",
            [],
        )
    })
    .unwrap();
    s.cli("resume");
    s.nothing_waits().await;
    assert_eq!(s.conflicts(), []);
    s.converges(&[("a.txt", "new", V1), ("b.txt", "new", V0)])
        .await;
}

#[tokio::test]
async fn us2_23_file_trashed_on_drive_before_its_creation_is_known_is_created_again() {
    let mut s = Synced::paused_after_a_creation_without_an_answer().await;
    let trashed = s.live().remove(0);
    let id = {
        let mut st = s.mock.state.lock().unwrap();
        let file = st.files.values_mut().find(|f| f.name == trashed.0).unwrap();
        file.trashed = true;
        file.id.clone()
    };
    s.ids.insert("trashed".to_owned(), id);
    s.report_again().await;
    s.cli("resume");
    s.nothing_waits().await;
    assert_eq!(
        s.live(),
        [("a.txt".to_owned(), "new".to_owned(), Some(b"v0".to_vec()))]
    );
    assert_eq!(s.fx.walk_local(), [("a.txt".to_owned(), b"v0".to_vec())]);
    s.stop().await;
}

#[tokio::test]
async fn us2_23_new_file_under_the_former_name_of_one_waiting_to_be_renamed_is_another_one() {
    for held in HELD {
        let s = Synced::start_held(&["a.txt"], held).await;
        s.rename_seen("a.txt", "b.txt").await;
        s.write("a.txt", b"v1");
        s.wait_row("a.txt").await;
        s.release(held);
        s.nothing_waits().await;
        assert_eq!(s.updates_received(), 0);
        assert_eq!(s.conflicts(), []);
        s.converges(&[("a.txt", "new", V1), ("b.txt", "a.txt", V0)])
            .await;
    }
}

// ---------------------------------------------------------------------------
// a folder that Drive does not answer for
// ---------------------------------------------------------------------------

impl Synced {
    /// A daemon that has not met the folder `d` yet, in which a file was just created on
    /// Drive, along with another one out of it. Drive answers `status` for `d`.
    async fn with_a_folder_answering(status: u16) -> Self {
        let mut s = Self::start(&["d/"]).await;
        s.wait_first_poll().await;
        s.stop().await;
        s.mock.insert_file(Some(&s.ids["d"]), "a.txt", b"v0");
        s.mock.insert_file(Some(&s.root_id), "b.txt", b"v0");
        let id = s.ids["d"].clone();
        s.mock.set_metadata_error(id, status);
        s.run().await;
        s
    }

    /// Wait until two more polls started: the first one is over.
    async fn wait_two_polls(&self) {
        let polls = || self.mock.state.lock().unwrap().polls;
        let before = polls();
        let polled = wait_until(T_REMOTE_TO_LOCAL, || async { polls() >= before + 2 });
        assert!(polled.await, "Drive should be polled");
    }

    async fn applies_all_once_the_folder_answers(self) {
        self.mock.state.lock().unwrap().metadata_errors.clear();
        self.converges(&[
            ("b.txt", "new", V0),
            ("d", "d", FOLDER),
            ("d/a.txt", "new", V0),
        ])
        .await;
    }
}

#[tokio::test]
async fn us2_21_change_in_a_folder_drive_fails_on_is_applied_once_it_answers() {
    let s = Synced::with_a_folder_answering(503).await;
    let token = s.page_token();
    s.wait_two_polls().await;
    assert_eq!(s.page_token(), token);
    assert!(s.status()["last_error"].is_null(), "{:#}", s.status());
    s.applies_all_once_the_folder_answers().await;
}

#[tokio::test]
async fn us2_21_change_read_while_the_account_is_refused_is_applied_once_it_is_linked() {
    let s = Synced::with_a_folder_answering(401).await;
    let token = s.page_token();
    s.wait_two_polls().await;
    assert_eq!(s.page_token(), token);
    assert_eq!(s.status()["last_error"]["kind"], "auth", "{:#}", s.status());
    // `air-drive link` clears it.
    with_state_db(&s.fx, |c| {
        c.execute("UPDATE state_meta SET blocked_kind = NULL", [])
    })
    .unwrap();
    s.applies_all_once_the_folder_answers().await;
}

/// One file is in the folder Drive fails on, the other one is held along with it.
#[tokio::test]
async fn us2_21_edit_of_a_file_whose_change_on_drive_is_held_keeps_both() {
    let mut s = Synced::start(&["a.txt", "d/", "d/b.txt"]).await;
    s.wait_first_poll().await;
    s.stop().await;
    s.mock.set_metadata_error(s.ids["d"].clone(), 503);
    s.run().await;
    let token = s.page_token();
    for path in ["a.txt", "d/b.txt"] {
        s.edit_on_drive(path, b"theirs");
    }
    s.wait_two_polls().await;
    for path in ["a.txt", "d/b.txt"] {
        s.write(path, b"mine");
    }
    let opened = wait_until(T_LOCAL_TO_REMOTE, || async { s.conflicts().len() == 2 });
    assert!(opened.await, "both should be in conflict: {:?}", s.live());
    assert_eq!(s.page_token(), token);
    assert_eq!(s.updates_received(), 0);

    s.mock.state.lock().unwrap().metadata_errors.clear();
    let mut conflicts = s.conflicts();
    conflicts.sort();
    let [(_, a), (_, b)] = conflicts.as_slice() else {
        panic!("two conflicts should be open: {conflicts:?}");
    };
    let theirs: Option<&[u8]> = Some(b"theirs");
    s.converges(&[
        (a, "new", MINE),
        ("a.txt", "a.txt", theirs),
        ("d", "d", FOLDER),
        (b, "new", MINE),
        ("d/b.txt", "d/b.txt", theirs),
    ])
    .await;
}

#[tokio::test]
async fn us2_21_change_in_a_folder_that_is_not_accessible_is_skipped() {
    for status in [404, 403] {
        let mut s = Synced::with_a_folder_answering(status).await;
        let downloaded = wait_until(T_REMOTE_TO_LOCAL, || async {
            item_state(&s.fx, "b.txt").as_deref() == Some("synced")
        });
        assert!(downloaded.await, "{status}");
        let reported = s.mock.state.lock().unwrap().change_log.len();
        assert_eq!(s.page_token(), reported.to_string(), "{status}");
        assert_eq!(item_state(&s.fx, "d/a.txt"), None, "{status}");
        s.stop().await;
    }
}

// ---------------------------------------------------------------------------
// what is downloaded goes where the file is
// ---------------------------------------------------------------------------

impl Synced {
    fn downloads(&self, set: impl FnOnce(&mut common::Downloads)) {
        set(&mut self.mock.state.lock().unwrap().downloads);
    }

    /// Wait until the downloads of `files` files are queued and were tried `attempts` times.
    async fn wait_downloads(&self, files: usize, attempts: i64) {
        let tried = wait_until(T_REMOTE_TO_LOCAL, || async {
            with_state_db(&self.fx, |c| {
                c.query_row(
                    "SELECT COUNT(DISTINCT sync_item_id) FROM pending_operation
                     WHERE op = 'download' AND attempts >= ?1",
                    [attempts],
                    |r| r.get::<_, usize>(0),
                )
            })
            .unwrap()
                == files
        });
        assert!(
            tried.await,
            "the downloads of {files} files should be queued"
        );
    }

    /// Once it is applied, a change on Drive is reported once.
    async fn wait_first_poll(&self) {
        let first_poll = wait_until(T_REMOTE_TO_LOCAL, || async {
            with_state_db(&self.fx, |c| {
                c.query_row(
                    "SELECT page_token != '0' FROM drive_change_cursor",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap()
        });
        assert!(first_poll.await);
    }

    async fn wait_download_started(&self) {
        let started = wait_until(T_REMOTE_TO_LOCAL, || async {
            self.mock.state.lock().unwrap().downloads.started > 0
        });
        assert!(started.await);
    }
}

#[tokio::test]
async fn us2_16_download_tried_again_goes_where_the_file_was_renamed() {
    let mut s = Synced::start(&["d/", "d/a.txt", "x.txt"]).await;
    s.downloads(|d| d.failing = true);
    s.edit_on_drive("d/a.txt", b"v1");
    s.edit_on_drive("x.txt", b"v1");
    s.wait_downloads(2, 1).await;
    s.rename_seen("d", "e").await;
    s.rename_seen("x.txt", "y.txt").await;
    s.downloads(|d| d.failing = false);
    s.nothing_waits().await;
    let v1 = |path: &str| (path.to_owned(), b"v1".to_vec());
    assert_eq!(s.fx.walk_local(), [v1("e/a.txt"), v1("y.txt")]);

    s.stop().await;
    s.run().await;
    s.converges(&[
        ("e", "d", FOLDER),
        ("e/a.txt", "d/a.txt", V1),
        ("y.txt", "x.txt", V1),
    ])
    .await;
}

/// The download runs once the folder is renamed on disk, and before the daemon sees it.
#[tokio::test]
async fn us2_16_download_right_after_a_rename_goes_to_the_new_path() {
    let s = Synced::start_held(&["d/", "d/a.txt", "f/", "x.txt"], Held::Paused).await;
    s.edit_on_drive("d/a.txt", b"v1");
    s.edit_on_drive("x.txt", b"v1");
    s.mock.insert_file(Some(&s.ids["f"]), "new.txt", b"v0");
    s.wait_downloads(3, 0).await;
    s.rename("d", "e");
    s.rename("f", "g");
    s.rename("x.txt", "y.txt");
    s.release(Held::Paused);
    s.converges(&[
        ("e", "d", FOLDER),
        ("e/a.txt", "d/a.txt", V1),
        ("g", "f", FOLDER),
        ("g/new.txt", "new", V0),
        ("y.txt", "x.txt", V1),
    ])
    .await;
}

#[tokio::test]
async fn us2_16_file_renamed_and_changed_on_drive_is_at_its_new_path_only() {
    for download_first in [false, true] {
        let s = Synced::start_held(&["a.txt", "k/"], Held::Paused).await;
        {
            let mut st = s.mock.state.lock().unwrap();
            let file = st.files.get_mut(&s.ids["a.txt"]).unwrap();
            file.name = "b.txt".to_owned();
            file.parent_id = Some(s.ids["k"].clone());
        }
        s.edit_on_drive("a.txt", b"v1");
        s.wait_downloads(1, 0).await;
        if download_first {
            s.retry_later("rename_local");
        }
        s.release(Held::Paused);
        s.converges(&[("k", "k", FOLDER), ("k/b.txt", "a.txt", V1)])
            .await;
    }
}

#[tokio::test]
async fn us2_16_file_renamed_while_it_is_downloaded_is_at_its_new_path_only() {
    for (from, to) in [("d", "e"), ("d/a.txt", "d/b.txt")] {
        let s = Synced::start(&["d/", "d/a.txt"]).await;
        s.wait_first_poll().await;
        s.downloads(|d| d.delay = Duration::from_secs(2));
        s.edit_on_drive("d/a.txt", b"v1");
        s.wait_download_started().await;
        s.rename(from, to);
        s.downloads(|d| d.delay = Duration::ZERO);
        let (folder, file) = if from == "d" {
            ("e", "e/a.txt")
        } else {
            ("d", "d/b.txt")
        };
        s.converges(&[(folder, "d", FOLDER), (file, "d/a.txt", V1)])
            .await;
    }
}

#[tokio::test]
async fn us2_16_folder_renamed_while_a_new_file_is_downloaded_is_not_created_again() {
    let s = Synced::start(&["d/"]).await;
    s.downloads(|d| d.delay = Duration::from_secs(2));
    s.mock.insert_file(Some(&s.ids["d"]), "new.txt", b"v0");
    s.wait_download_started().await;
    s.rename("d", "e");
    s.downloads(|d| d.delay = Duration::ZERO);
    s.converges(&[("e", "d", FOLDER), ("e/new.txt", "new", V0)])
        .await;
}

/// The deletion was of the former version. The new one stays on both sides.
#[tokio::test]
async fn us2_16_file_deleted_while_its_new_version_is_downloaded_comes_back() {
    let s = Synced::start(&["a.txt"]).await;
    s.wait_first_poll().await;
    s.downloads(|d| d.delay = Duration::from_secs(2));
    s.edit_on_drive("a.txt", b"v1");
    s.wait_download_started().await;
    std::fs::remove_file(s.local("a.txt")).unwrap();
    s.downloads(|d| d.delay = Duration::ZERO);
    s.converges(&[("a.txt", "a.txt", V1)]).await;
}

/// The watcher tells nothing about a file with an ignored name.
#[tokio::test]
async fn us2_16_file_removed_unseen_is_written_again_when_it_changes_on_drive() {
    let s = Synced::start(&["a.txt~"]).await;
    std::fs::remove_file(s.local("a.txt~")).unwrap();
    s.edit_on_drive("a.txt~", b"v1");
    s.converges(&[("a.txt~", "a.txt~", V1)]).await;
}

/// The daemon stops before a file restored on Drive is back on disk.
#[tokio::test]
async fn us2_16_file_being_restored_when_the_daemon_stops_is_not_deleted_on_drive() {
    let mut s = Synced::start(&["a.txt"]).await;
    let trash = |trashed: bool| {
        let mut st = s.mock.state.lock().unwrap();
        st.files.get_mut(&s.ids["a.txt"]).unwrap().trashed = trashed;
        s.report(&mut st, &s.ids["a.txt"]);
    };
    trash(true);
    let gone = wait_until(T_REMOTE_TO_LOCAL, || async { !s.local("a.txt").exists() });
    assert!(gone.await);
    s.cli("pause");
    trash(false);
    s.wait_queued("download", 1).await;
    s.stop().await;
    s.run().await;
    s.converges(&[("a.txt", "a.txt", V0)]).await;
}

/// The path in the operation is the one an earlier version gave it.
#[tokio::test]
async fn us2_16_download_queued_by_an_earlier_version_is_carried_out() {
    let mut s = Synced::start(&["d/", "d/a.txt"]).await;
    s.rename_seen("d", "e").await;
    s.nothing_waits().await;
    s.stop().await;
    {
        let mut st = s.mock.state.lock().unwrap();
        let file = st.files.get_mut(&s.ids["d/a.txt"]).unwrap();
        file.content = b"v1".to_vec();
        file.md5 = common::hex_md5(b"v1");
    }
    with_state_db(&s.fx, |c| {
        c.execute(
            "INSERT INTO pending_operation
                (sync_item_id, op, payload, attempts, next_attempt_at, enqueued_at)
             SELECT id, 'download', json_object(
                    'remote_id', remote_id, 'size', 2, 'md5', ?1, 'relative_path', 'd/a.txt'),
                 1, 0, 0
             FROM sync_item WHERE relative_path = 'e/a.txt'",
            [common::hex_md5(b"v1")],
        )
    })
    .unwrap();
    s.run().await;
    s.converges(&[("e", "d", FOLDER), ("e/a.txt", "d/a.txt", V1)])
        .await;
}

// ---------------------------------------------------------------------------
// what is deleted locally while Drive has a new version of it
// ---------------------------------------------------------------------------

/// How something leaves the synced folder.
#[derive(Clone, Copy)]
enum Gone {
    /// To the desktop trash, for instance: a single event.
    MovedOut,
    /// Each item is reported.
    Erased,
}

const GONE: [Gone; 2] = [Gone::MovedOut, Gone::Erased];

impl Synced {
    fn remove(&self, rel: &str, gone: Gone) {
        let path = self.local(rel);
        match gone {
            Gone::MovedOut => self.move_out(rel),
            Gone::Erased if path.is_dir() => std::fs::remove_dir_all(path).unwrap(),
            Gone::Erased => std::fs::remove_file(path).unwrap(),
        }
    }

    async fn wait_deletion_of(&self, rel: &str) {
        let queued = wait_until(T_LOCAL_TO_REMOTE, || async {
            with_state_db(&self.fx, |c| {
                c.query_row(
                    "SELECT EXISTS (SELECT 1 FROM pending_operation o
                                    JOIN sync_item i ON i.id = o.sync_item_id
                                    WHERE o.op = 'delete_remote' AND i.relative_path = ?1)",
                    [rel],
                    |r| r.get::<_, bool>(0),
                )
            })
            .unwrap()
        });
        assert!(queued.await, "the deletion of {rel} should be queued");
    }

    /// Remove something and have its deletion run, the downloads still failing.
    async fn remove_while_downloads_fail(&self, rel: &str, gone: Gone) {
        self.cli("pause");
        self.remove(rel, gone);
        self.wait_deletion_of(rel).await;
        self.cli("resume");
        self.wait_queued("delete_remote", 0).await;
    }

    async fn wait_given_up(&self, count: usize) {
        self.one_attempt_left();
        let given_up = wait_until(T_LOCAL_TO_REMOTE, || async {
            self.status()["failed"]["count"] == count
        });
        assert!(given_up.await, "{:#}", self.status());
    }

    /// The requests about files, out of the changes, as `METHOD id`.
    async fn requests_about(&self, ids: &[&str]) -> Vec<String> {
        let requests = self.mock.server.received_requests().await.unwrap();
        requests
            .iter()
            .filter_map(|r| {
                let id = r.url.path().strip_prefix("/drive/v3/files/")?;
                let was = ids.iter().find(|was| self.ids[**was] == id)?;
                Some(format!("{} {was}", r.method))
            })
            .collect()
    }
}

#[tokio::test]
async fn us2_21_file_deleted_while_the_download_of_its_new_version_waits_comes_back() {
    for given_up in [false, true] {
        let s = Synced::start(&["a.txt"]).await;
        s.wait_first_poll().await;
        s.downloads(|d| d.failing = true);
        s.edit_on_drive("a.txt", b"v1");
        s.wait_downloads(1, 1).await;
        if given_up {
            s.wait_given_up(1).await;
        }
        s.remove_while_downloads_fail("a.txt", Gone::Erased).await;
        s.downloads(|d| d.failing = false);
        s.converges(&[("a.txt", "a.txt", V1)]).await;
    }
}

#[tokio::test]
async fn us2_21_file_deleted_before_its_change_on_drive_is_read_comes_back() {
    for gone in GONE {
        let s = Synced::start(&["a.txt"]).await;
        s.wait_first_poll().await;
        s.edit_on_drive_unread("a.txt", b"v1");
        s.remove("a.txt", gone);
        let back = wait_until(T_LOCAL_TO_REMOTE, || async { s.local("a.txt").exists() });
        assert!(back.await, "{:?}", s.remote());
        s.report_again().await;
        s.converges(&[("a.txt", "a.txt", V1)]).await;
    }
}

#[tokio::test]
async fn us2_21_file_changed_on_drive_and_deleted_while_paused_comes_back() {
    for deleted_first in [false, true] {
        let s = Synced::start(&["a.txt"]).await;
        s.wait_first_poll().await;
        s.cli("pause");
        if deleted_first {
            s.remove("a.txt", Gone::Erased);
            s.wait_deletion_of("a.txt").await;
        }
        s.edit_on_drive("a.txt", b"v1");
        s.wait_downloads(1, 0).await;
        if !deleted_first {
            s.remove("a.txt", Gone::Erased);
            s.wait_deletion_of("a.txt").await;
        }
        s.cli("resume");
        s.converges(&[("a.txt", "a.txt", V1)]).await;
    }
}

const NESTED: [&str; 8] = [
    "d/",
    "d/a.txt",
    "d/b.txt",
    "d/k/",
    "d/k/c.txt",
    "d/sub/",
    "d/sub/e.txt",
    "d/sub/f.txt",
];

/// What a folder is left with, once deleted while the downloads of files in it waited.
const LEFT: [&[Live<'static>]; 3] = [
    &[("d", "d", FOLDER), ("d/a.txt", "d/a.txt", V1)],
    &[
        ("d", "d", FOLDER),
        ("d/k", "d/k", FOLDER),
        ("d/k/c.txt", "d/k/c.txt", V1),
        ("d/sub", "d/sub", FOLDER),
        ("d/sub/e.txt", "d/sub/e.txt", V1),
    ],
    &[
        ("d", "d", FOLDER),
        ("d/sub", "d/sub", FOLDER),
        ("d/sub/new.txt", "new", V1),
    ],
];

impl Synced {
    /// Have Drive hold `left`, and wait until the downloads are queued.
    async fn change_on_drive(&self, left: &[Live<'_>], attempts: i64) {
        let files: Vec<_> = left
            .iter()
            .filter(|(_, _, content)| content.is_some())
            .collect();
        for (path, was, _) in &files {
            match *was {
                "new" => {
                    let (folder, name) = path.rsplit_once('/').unwrap();
                    self.mock.insert_file(Some(&self.ids[folder]), name, b"v1");
                }
                was => self.edit_on_drive(was, b"v1"),
            }
        }
        self.wait_downloads(files.len(), attempts).await;
    }
}

#[tokio::test]
async fn us2_21_folder_deleted_while_downloads_in_it_wait_comes_back_with_these_files_only() {
    for (left, gone, given_up) in [
        (LEFT[0], Gone::MovedOut, false),
        (LEFT[1], Gone::Erased, false),
        (LEFT[2], Gone::MovedOut, false),
        (LEFT[1], Gone::MovedOut, true),
        (LEFT[2], Gone::Erased, true),
    ] {
        let s = Synced::start(&NESTED).await;
        s.wait_first_poll().await;
        s.downloads(|d| d.failing = true);
        s.change_on_drive(left, 1).await;
        if given_up {
            let files = left.iter().filter(|(_, _, content)| content.is_some());
            s.wait_given_up(files.count()).await;
        }
        s.remove_while_downloads_fail("d", gone).await;
        s.downloads(|d| d.failing = false);
        s.converges(left).await;
    }
}

#[tokio::test]
async fn us2_21_folder_deleted_after_a_change_read_while_paused_comes_back_with_these_files_only() {
    for (left, gone) in [
        (LEFT[0], Gone::MovedOut),
        (LEFT[1], Gone::Erased),
        (LEFT[2], Gone::MovedOut),
    ] {
        let s = Synced::start(&NESTED).await;
        s.wait_first_poll().await;
        s.cli("pause");
        s.change_on_drive(left, 0).await;
        s.remove("d", gone);
        s.wait_deletion_of("d").await;
        s.cli("resume");
        s.converges(left).await;
    }
}

#[tokio::test]
async fn us2_21_folder_deleted_before_a_change_read_while_paused_comes_back_with_these_files_only()
{
    for (left, gone) in [
        (LEFT[0], Gone::Erased),
        (LEFT[1], Gone::MovedOut),
        (LEFT[2], Gone::Erased),
    ] {
        let s = Synced::start(&NESTED).await;
        s.wait_first_poll().await;
        s.cli("pause");
        s.remove("d", gone);
        s.wait_deletion_of("d").await;
        s.change_on_drive(left, 0).await;
        s.cli("resume");
        s.converges(left).await;
    }
}

/// The new folder is created on disk while the deletion waits for a retry.
#[tokio::test]
async fn us2_21_new_folder_in_a_deleted_one_brings_back_nothing_else() {
    let s = Synced::start(&["d/", "d/a.txt"]).await;
    s.wait_first_poll().await;
    s.cli("pause");
    s.downloads(|d| d.failing = true);
    let more = s.mock.insert_folder(Some(&s.ids["d"]), "more");
    s.mock.insert_file(Some(&more), "new.txt", b"v0");
    s.wait_downloads(1, 0).await;
    s.move_out("d");
    s.wait_deletion_of("d").await;
    s.retry_later("delete_remote");
    s.cli("resume");
    s.wait_downloads(1, 2).await;
    s.downloads(|d| d.failing = false);
    s.converges(&[
        ("d", "d", FOLDER),
        ("d/more", "new", FOLDER),
        ("d/more/new.txt", "new", V0),
    ])
    .await;
}

#[tokio::test]
async fn us2_21_what_has_no_newer_version_on_drive_is_deleted_there() {
    let mut s = Synced::start(&["a.txt", "b.txt", "d/", "d/c.txt", "d/sub/", "d/sub/e.txt"]).await;
    s.wait_first_poll().await;
    s.updates(|u| u.answer_lost = true);
    s.write("b.txt", b"v1");
    s.wait_failed("upload", "HTTP 400").await;
    let before = s.requests_about(&["a.txt"]).await;
    for path in ["a.txt", "b.txt"] {
        s.remove(path, Gone::Erased);
    }
    s.move_out("d");
    let all = ["a.txt", "b.txt", "d", "d/c.txt", "d/sub", "d/sub/e.txt"];
    s.wait_remote(&all.map(|path| (path, path, true))).await;
    s.nothing_waits().await;
    assert_eq!(before, [""; 0]);
    assert_eq!(
        s.requests_about(&["a.txt"]).await,
        ["GET a.txt", "PATCH a.txt"]
    );
    let folder = ["d", "d/c.txt", "d/sub", "d/sub/e.txt"];
    assert_eq!(s.requests_about(&folder).await, ["PATCH d"]);
    assert_eq!(s.fx.walk_local(), []);
    s.stop().await;
}

// ---------------------------------------------------------------------------
// a file edited on both sides while its download waits
// ---------------------------------------------------------------------------

impl Synced {
    /// Wait until the version from Drive is at `a.txt` and the local edit in the copy of a
    /// conflict, on both sides. `was` is `"new"` for a file that was not there at the start.
    async fn keeps_both_edits(self, was: &str) {
        let opened = wait_until(self.limit(T_REMOTE_TO_LOCAL), || async {
            !self.conflicts().is_empty()
        });
        assert!(opened.await, "a conflict should be open: {:?}", self.live());
        let conflicts = self.conflicts();
        let [(original, copy)] = conflicts.as_slice() else {
            panic!("one conflict should be open: {conflicts:?}");
        };
        assert_eq!(original, "a.txt");
        self.converges(&[
            (copy, "new", Some(b"mine")),
            ("a.txt", was, Some(b"theirs")),
        ])
        .await;
    }

    /// Wait until the version from Drive is at `a.txt`, without a conflict nor an upload.
    async fn takes_the_version_from_drive(self) {
        self.nothing_waits().await;
        assert_eq!(self.conflicts(), []);
        let mut expected: Vec<Live<'_>> = vec![("a.txt", "a.txt", Some(b"theirs"))];
        if self.ids.contains_key("kept.txt") {
            expected.push(("kept.txt", "kept.txt", V0));
        }
        self.converges(&expected).await;
    }

    fn touch(&self, rel: &str) {
        let file = std::fs::File::options().append(true).open(self.local(rel));
        file.unwrap()
            .set_modified(std::time::SystemTime::now())
            .unwrap();
    }
}

#[tokio::test]
async fn us2_18_edit_while_the_download_is_queued_is_kept() {
    let s = Synced::start_held(&["a.txt"], Held::Paused).await;
    s.edit_on_drive("a.txt", b"theirs");
    s.wait_downloads(1, 0).await;
    s.write("a.txt", b"mine");
    s.wait_queued("upload", 1).await;
    s.release(Held::Paused);
    s.keeps_both_edits("a.txt").await;
}

#[tokio::test]
async fn us2_18_edit_while_the_bytes_arrive_is_kept() {
    let s = Synced::start(&["a.txt"]).await;
    s.wait_first_poll().await;
    s.downloads(|d| d.delay = Duration::from_secs(2));
    s.edit_on_drive("a.txt", b"theirs");
    s.wait_download_started().await;
    s.write("a.txt", b"mine");
    s.downloads(|d| d.delay = Duration::ZERO);
    s.keeps_both_edits("a.txt").await;
}

#[tokio::test]
async fn us2_18_edit_while_the_download_waits_for_a_retry_is_not_sent_over_the_drive_version() {
    let s = Synced::start(&["a.txt"]).await;
    s.wait_first_poll().await;
    s.downloads(|d| d.failing = true);
    s.edit_on_drive("a.txt", b"theirs");
    s.wait_downloads(1, 2).await;
    s.write("a.txt", b"mine");
    s.wait_queued("upload", 1).await;
    s.wait_downloads(1, 3).await;
    assert_eq!(
        s.conflicts(),
        [],
        "the edit keeps its name until the bytes are there"
    );
    assert_eq!(s.fx.walk_local(), [("a.txt".to_owned(), b"mine".to_vec())]);
    s.downloads(|d| d.failing = false);
    s.keeps_both_edits("a.txt").await;
}

#[tokio::test]
async fn us2_18_edit_made_while_the_daemon_is_stopped_with_a_download_queued_is_kept() {
    let mut s = Synced::start_held(&["a.txt"], Held::Paused).await;
    s.edit_on_drive("a.txt", b"theirs");
    s.wait_downloads(1, 0).await;
    s.stop().await;
    s.write("a.txt", b"mine");
    s.run().await;
    s.keeps_both_edits("a.txt").await;
}

#[tokio::test]
async fn us2_18_file_only_touched_while_its_download_waits_is_replaced() {
    let s = Synced::start_held(&["a.txt"], Held::Paused).await;
    s.edit_on_drive("a.txt", b"theirs");
    s.wait_downloads(1, 0).await;
    s.touch("a.txt");
    s.wait_queued("upload", 1).await;
    s.release(Held::Paused);
    s.takes_the_version_from_drive().await;
}

#[tokio::test]
async fn us2_18_file_only_touched_while_the_bytes_arrive_is_replaced() {
    let s = Synced::start(&["a.txt"]).await;
    s.wait_first_poll().await;
    s.downloads(|d| d.delay = Duration::from_secs(2));
    s.edit_on_drive("a.txt", b"theirs");
    s.wait_download_started().await;
    s.touch("a.txt");
    s.downloads(|d| d.delay = Duration::ZERO);
    s.takes_the_version_from_drive().await;
}

#[tokio::test]
async fn us2_18_same_edit_on_both_sides_while_the_download_is_queued_is_not_a_conflict() {
    let s = Synced::start_held(&["a.txt"], Held::Paused).await;
    s.edit_on_drive("a.txt", b"theirs");
    s.wait_downloads(1, 0).await;
    s.write("a.txt", b"theirs");
    s.wait_queued("upload", 1).await;
    s.release(Held::Paused);
    s.takes_the_version_from_drive().await;
}

/// Drive is back to the version last synced, and the queued download is of the other one.
#[tokio::test]
async fn us2_18_edit_while_the_download_of_a_version_gone_since_is_queued_is_sent() {
    let s = Synced::start_held(&["a.txt"], Held::Paused).await;
    s.edit_on_drive("a.txt", b"v1");
    s.wait_downloads(1, 0).await;
    s.edit_on_drive("a.txt", b"v0");
    s.write("a.txt", b"v1");
    s.wait_queued("upload", 1).await;
    s.release(Held::Paused);
    s.nothing_waits().await;
    assert_eq!(s.conflicts(), []);
    assert_eq!(
        s.live(),
        [("a.txt".to_owned(), "a.txt".to_owned(), Some(b"v1".to_vec()))]
    );
}

#[tokio::test]
async fn us2_18_file_created_where_a_new_drive_file_is_about_to_be_written_is_kept() {
    let s = Synced::start_held(&[], Held::Paused).await;
    s.mock.insert_file(Some(&s.root_id), "a.txt", b"theirs");
    s.wait_downloads(1, 0).await;
    s.write("a.txt", b"mine");
    s.wait_queued("upload", 1).await;
    s.release(Held::Paused);
    s.keeps_both_edits("new").await;
}

#[tokio::test]
async fn us2_18_file_created_while_the_download_of_a_new_drive_file_is_retried_is_kept() {
    let s = Synced::start(&[]).await;
    s.downloads(|d| d.failing = true);
    s.mock.insert_file(Some(&s.root_id), "a.txt", b"theirs");
    s.wait_downloads(1, 2).await;
    s.write("a.txt", b"mine");
    s.wait_queued("upload", 1).await;
    s.wait_downloads(1, 3).await;
    assert_eq!(
        s.conflicts(),
        [],
        "the edit keeps its name until the bytes are there"
    );
    assert_eq!(s.fx.walk_local(), [("a.txt".to_owned(), b"mine".to_vec())]);
    s.downloads(|d| d.failing = false);
    s.keeps_both_edits("new").await;
}

// ---------------------------------------------------------------------------
// what a renamed folder contained: open conflicts, renames made on Drive
// ---------------------------------------------------------------------------

/// Where a folder is renamed.
#[derive(Debug, Clone, Copy)]
enum Side {
    Local,
    Drive,
}

impl Synced {
    /// Have another client move a Drive item into `folder` (`""` for the root) as `name`.
    fn move_on_drive(&self, was: &str, folder: &str, name: &str) {
        let mut st = self.mock.state.lock().unwrap();
        let parent = self.ids.get(folder).unwrap_or(&self.root_id).clone();
        let file = st.files.get_mut(&self.ids[was]).unwrap();
        file.name = name.to_owned();
        file.parent_id = Some(parent);
        self.report(&mut st, &self.ids[was]);
    }

    /// The next attempt of the renames made on Drive that are queued.
    fn run_renames_made_on_drive_at(&self, at: i64) {
        with_state_db(&self.fx, |c| {
            c.execute(
                "UPDATE pending_operation SET next_attempt_at = ?1 WHERE op = 'rename_local'",
                [at],
            )
        })
        .unwrap();
    }

    fn page_token(&self) -> String {
        with_state_db(&self.fx, |c| {
            c.query_row("SELECT page_token FROM drive_change_cursor", [], |r| {
                r.get(0)
            })
        })
        .unwrap()
    }

    /// The open conflicts `air-drive status` shows, as `(original, copy)`.
    fn conflicts(&self) -> Vec<(String, String)> {
        let out = common::air_drive_cmd(&self.fx, &self.mock)
            .args(["status", "--json"])
            .output()
            .unwrap();
        let status: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        let path = |c: &serde_json::Value, key: &str| c[key].as_str().unwrap().to_owned();
        status["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| (path(c, "original_path"), path(c, "conflict_path")))
            .collect()
    }

    async fn wait_conflicts(&self, expected: &[(&str, &str)]) {
        let expected: Vec<_> = expected
            .iter()
            .map(|(original, copy)| ((*original).to_owned(), (*copy).to_owned()))
            .collect();
        let reached = wait_until(T_REMOTE_TO_LOCAL, || async { self.conflicts() == expected });
        assert!(reached.await, "{:?} != {expected:?}", self.conflicts());
    }

    /// Edit a file on both sides while the sync is paused. Returns the name of the copy,
    /// once the daemon knows it.
    async fn open_conflict(&self, path: &str) -> String {
        self.write(path, b"mine");
        self.edit_on_drive(path, b"theirs");
        let opened = wait_until(T_REMOTE_TO_LOCAL, || async { !self.conflicts().is_empty() });
        assert!(opened.await, "a conflict should be open");
        let (original, copy) = self.conflicts().remove(0);
        assert_eq!(original, path);
        self.wait_row(&copy).await;
        copy.rsplit('/').next().unwrap().to_owned()
    }
}

async fn conflict_follows_its_folder(renamed: Side, deleted: impl Fn(&str) -> String) {
    let mut s = Synced::start_held(&["d/", "d/a.txt"], Held::Paused).await;
    let copy = s.open_conflict("d/a.txt").await;
    s.release(Held::Paused);
    s.nothing_waits().await;
    match renamed {
        Side::Local => s.rename("d", "e"),
        Side::Drive => s.move_on_drive("d", "", "e"),
    }
    s.wait_conflicts(&[("e/a.txt", &format!("e/{copy}"))]).await;
    s.nothing_waits().await;
    std::fs::remove_file(s.local(&deleted(&copy))).unwrap();
    s.wait_conflicts(&[]).await;
    s.stop().await;
}

#[tokio::test]
async fn us2_17_conflict_follows_its_folder_renamed_locally() {
    conflict_follows_its_folder(Side::Local, |copy| format!("e/{copy}")).await;
}

#[tokio::test]
async fn us2_17_conflict_follows_its_folder_renamed_on_drive() {
    conflict_follows_its_folder(Side::Drive, |_| "e/a.txt".to_owned()).await;
}

#[tokio::test]
async fn us2_17_conflict_follows_each_of_its_files() {
    let mut s = Synced::start_held(&["a.txt", "k/"], Held::Paused).await;
    let copy = s.open_conflict("a.txt").await;
    s.release(Held::Paused);
    s.nothing_waits().await;
    s.rename("a.txt", "b.txt");
    s.wait_conflicts(&[("b.txt", &copy)]).await;
    s.rename(&copy, "k/mine.txt");
    s.wait_conflicts(&[("b.txt", "k/mine.txt")]).await;
    std::fs::remove_file(s.local("k/mine.txt")).unwrap();
    s.wait_conflicts(&[]).await;
    s.stop().await;
}

/// The user settles the conflict by putting their version back.
#[tokio::test]
async fn us2_17_conflict_is_closed_when_one_of_its_files_replaces_the_other() {
    for original_over_copy in [false, true] {
        let mut s = Synced::start_held(&["a.txt"], Held::Paused).await;
        let copy = s.open_conflict("a.txt").await;
        s.release(Held::Paused);
        s.nothing_waits().await;
        let (from, to, content) = if original_over_copy {
            ("a.txt", copy.as_str(), b"theirs".to_vec())
        } else {
            (copy.as_str(), "a.txt", b"mine".to_vec())
        };
        s.rename(from, to);
        s.wait_conflicts(&[]).await;
        s.nothing_waits().await;
        assert_eq!(s.fx.walk_local(), [(to.to_owned(), content)]);
        let on_drive: Vec<_> = s.live().into_iter().map(|(path, ..)| path).collect();
        assert_eq!(on_drive, [to]);
        s.stop().await;
    }
}

#[tokio::test]
async fn us2_17_file_renamed_on_drive_follows_its_folder() {
    for renamed in [Side::Local, Side::Drive] {
        let s = Synced::start_held(&["d/", "d/a.txt"], Held::Paused).await;
        s.wait_first_poll().await;
        s.move_on_drive("d/a.txt", "d", "b.txt");
        s.wait_queued("rename_local", 1).await;
        match renamed {
            Side::Local => s.rename_seen("d", "e").await,
            Side::Drive => {
                s.retry_later("rename_local");
                s.move_on_drive("d", "", "e");
                s.wait_queued("rename_local", 2).await;
            }
        }
        s.release(Held::Paused);
        s.converges(&[("e", "d", FOLDER), ("e/b.txt", "d/a.txt", V0)])
            .await;
    }
}

/// What else is done on Drive to a file whose folder is renamed there, by the letter of the
/// folder: whether the file is reported first, its name and its content.
const DONE_WITH_THE_RENAME: [(char, bool, &str, &[u8]); 8] = [
    ('a', false, "1.txt", b"v0"),
    ('b', true, "1.txt", b"v0"),
    ('c', false, "1.txt", b"v1"),
    ('d', true, "1.txt", b"v1"),
    ('e', false, "2.txt", b"v0"),
    ('f', true, "2.txt", b"v0"),
    ('g', false, "2.txt", b"v1"),
    ('h', true, "2.txt", b"v1"),
];

impl Synced {
    /// Have another client rename a folder and give a file of it a name and a content, in a
    /// single poll. Each is given as `(path at the start, new name)`.
    fn rename_on_drive_with(
        &self,
        st: &mut common::DriveState,
        folder: (&str, &str),
        file: (&str, &str),
        content: &[u8],
        file_first: bool,
    ) {
        let (folder_id, file_id) = (&self.ids[folder.0], &self.ids[file.0]);
        st.files.get_mut(folder_id).unwrap().name = folder.1.to_owned();
        let changed = st.files.get_mut(file_id).unwrap();
        changed.name = file.1.to_owned();
        changed.content = content.to_vec();
        changed.md5 = common::hex_md5(content);
        let mut reported = [folder_id, file_id];
        if file_first {
            reported.reverse();
        }
        for id in reported {
            self.report(st, id);
        }
    }
}

async fn files_follow_what_is_done_with_the_rename_of_their_folder(paused: bool) {
    let paths = DONE_WITH_THE_RENAME.map(|(c, ..)| [format!("{c}/"), format!("{c}/1.txt")]);
    let paths: Vec<_> = paths.iter().flatten().map(String::as_str).collect();
    let s = Synced::start(&paths).await;
    s.wait_first_poll().await;
    if paused {
        s.cli("pause");
    }
    let before = s.page_token();
    {
        let mut st = s.mock.state.lock().unwrap();
        for (c, file_first, name, content) in DONE_WITH_THE_RENAME {
            let (folder, renamed) = (c.to_string(), format!("{c}-new"));
            let file = format!("{c}/1.txt");
            let (folder, file) = ((&*folder, &*renamed), (&*file, name));
            s.rename_on_drive_with(&mut st, folder, file, content, file_first);
        }
    }
    if paused {
        let read = wait_until(T_REMOTE_TO_LOCAL, || async { s.page_token() != before });
        assert!(read.await);
        s.cli("resume");
    }

    let expected = DONE_WITH_THE_RENAME.map(|(c, _, name, content)| {
        let file = (format!("{c}-new/{name}"), format!("{c}/1.txt"));
        (format!("{c}-new"), c.to_string(), file, content)
    });
    let expected: Vec<Live<'_>> = expected
        .iter()
        .flat_map(|(folder, was, file, content)| {
            let folder = (folder.as_str(), was.as_str(), FOLDER);
            [folder, (file.0.as_str(), file.1.as_str(), Some(*content))]
        })
        .collect();
    let drive = s.mock.state.clone();
    s.converges(&expected).await;
    let changed = DONE_WITH_THE_RENAME.iter().filter(|c| c.3 != b"v0");
    assert_eq!(drive.lock().unwrap().downloads.started, changed.count());
}

#[tokio::test]
async fn us2_17_file_changed_or_renamed_on_drive_with_its_folder_follows() {
    files_follow_what_is_done_with_the_rename_of_their_folder(false).await;
}

#[tokio::test]
async fn us2_17_file_changed_or_renamed_on_drive_with_its_folder_while_paused_follows() {
    files_follow_what_is_done_with_the_rename_of_their_folder(true).await;
}

#[tokio::test]
async fn us2_17_file_renamed_on_drive_with_its_folder_then_back_keeps_its_name() {
    let s = Synced::start_held(&["d/", "d/a.txt"], Held::Paused).await;
    s.wait_first_poll().await;
    let renamed = s.page_token();
    {
        let mut st = s.mock.state.lock().unwrap();
        s.rename_on_drive_with(&mut st, ("d", "e"), ("d/a.txt", "b.txt"), b"v0", false);
    }
    let read = wait_until(T_REMOTE_TO_LOCAL, || async { s.page_token() != renamed });
    assert!(read.await);
    let undone = s.page_token();
    s.move_on_drive("d/a.txt", "d", "a.txt");
    let read = wait_until(T_REMOTE_TO_LOCAL, || async { s.page_token() != undone });
    assert!(read.await);
    s.release(Held::Paused);
    s.nothing_waits().await;
    s.converges(&[("e", "d", FOLDER), ("e/a.txt", "d/a.txt", V0)])
        .await;
}

#[tokio::test]
async fn us2_17_file_changed_on_drive_with_its_folder_keeps_a_local_edit() {
    let s = Synced::start_held(&["d/", "d/a.txt"], Held::Paused).await;
    s.wait_first_poll().await;
    s.write("d/a.txt", b"mine");
    s.wait_queued("upload", 1).await;
    {
        let mut st = s.mock.state.lock().unwrap();
        s.rename_on_drive_with(&mut st, ("d", "e"), ("d/a.txt", "a.txt"), b"theirs", true);
    }
    s.wait_downloads(1, 0).await;
    s.release(Held::Paused);
    let copy = s.wait_copy("e/a.txt").await;
    s.converges(&[
        ("e", "d", FOLDER),
        (&copy, "new", MINE),
        ("e/a.txt", "d/a.txt", Some(b"theirs")),
    ])
    .await;
}

/// The operations run once the folders are renamed on disk, and before the daemon sees it.
#[tokio::test]
async fn us2_17_rename_made_on_drive_runs_just_after_that_of_its_folder() {
    let paths = ["d/", "d/a.txt", "f/", "x.txt"];
    let s = Synced::start_held(&paths, Held::Paused).await;
    s.wait_first_poll().await;
    s.move_on_drive("d/a.txt", "d", "b.txt");
    s.move_on_drive("x.txt", "f", "x.txt");
    s.wait_queued("rename_local", 2).await;
    s.rename("d", "e");
    s.rename("f", "g");
    s.release(Held::Paused);
    s.converges(&[
        ("e", "d", FOLDER),
        ("e/b.txt", "d/a.txt", V0),
        ("g", "f", FOLDER),
        ("g/x.txt", "x.txt", V0),
    ])
    .await;
}

#[tokio::test]
async fn us2_17_file_renamed_on_drive_in_folders_renamed_on_each_side() {
    let s = Synced::start_held(&["p/", "p/d/", "p/d/a.txt"], Held::Paused).await;
    s.wait_first_poll().await;
    s.move_on_drive("p/d/a.txt", "p/d", "b.txt");
    s.wait_queued("rename_local", 1).await;
    s.move_on_drive("p", "", "q");
    s.wait_queued("rename_local", 2).await;
    s.rename_seen("p/d", "p/e").await;
    s.release(Held::Paused);
    s.converges(&[
        ("q", "p", FOLDER),
        ("q/e", "p/d", FOLDER),
        ("q/e/b.txt", "p/d/a.txt", V0),
    ])
    .await;
}

#[tokio::test]
async fn us2_17_folder_renamed_on_drive_then_locally_keeps_the_local_name() {
    let s = Synced::start_held(&["d/", "d/a.txt"], Held::Paused).await;
    s.wait_first_poll().await;
    s.move_on_drive("d", "", "drive");
    s.wait_queued("rename_local", 1).await;
    s.rename_seen("d", "local").await;
    s.release(Held::Paused);
    s.converges(&[("local", "d", FOLDER), ("local/a.txt", "d/a.txt", V0)])
        .await;
}

/// The rename made on Drive is tried again once the local one is on Drive and known there.
#[tokio::test]
async fn us2_17_rename_made_on_drive_does_not_undo_a_later_local_one() {
    let s = Synced::start_held(&["a.txt"], Held::Paused).await;
    s.wait_first_poll().await;
    s.move_on_drive("a.txt", "", "drive.txt");
    s.wait_queued("rename_local", 1).await;
    s.run_renames_made_on_drive_at(i64::MAX);
    s.rename_seen("a.txt", "local.txt").await;
    let polled = s.page_token();
    s.release(Held::Paused);
    let polled = wait_until(T_REMOTE_TO_LOCAL, || async { s.page_token() != polled });
    assert!(polled.await);
    s.run_renames_made_on_drive_at(0);
    s.converges(&[("local.txt", "a.txt", V0)]).await;
}

#[tokio::test]
async fn us2_17_last_of_the_renames_made_on_drive_wins() {
    for first_waits in [false, true] {
        let s = Synced::start_held(&["a.txt"], Held::Paused).await;
        s.wait_first_poll().await;
        s.move_on_drive("a.txt", "", "b.txt");
        s.wait_queued("rename_local", 1).await;
        if first_waits {
            s.run_renames_made_on_drive_at(i64::MAX);
        }
        s.move_on_drive("a.txt", "", "c.txt");
        s.wait_queued("rename_local", 2).await;
        s.release(Held::Paused);
        let renamed = wait_until(T_REMOTE_TO_LOCAL, || async { s.local("c.txt").exists() });
        assert!(renamed.await);
        s.run_renames_made_on_drive_at(0);
        s.converges(&[("c.txt", "a.txt", V0)]).await;
    }
}

#[tokio::test]
async fn us2_17_folder_moved_on_drive_into_what_is_moved_into_it_locally_stays_out() {
    for first in [Side::Local, Side::Drive] {
        let paths = ["a/", "a/1.txt", "b/", "b/2.txt"];
        let s = Synced::start_held(&paths, Held::Paused).await;
        s.wait_first_poll().await;
        match first {
            Side::Local => {
                s.rename_seen("b", "a/b").await;
                let polled = s.page_token();
                s.move_on_drive("a", "b", "a");
                let polled = wait_until(T_REMOTE_TO_LOCAL, || async { s.page_token() != polled });
                assert!(polled.await);
            }
            Side::Drive => {
                s.move_on_drive("a", "b", "a");
                s.wait_queued("rename_local", 1).await;
                s.rename_seen("b", "a/b").await;
            }
        }
        s.release(Held::Paused);
        s.converges(&[
            ("a", "a", FOLDER),
            ("a/1.txt", "a/1.txt", V0),
            ("a/b", "b", FOLDER),
            ("a/b/2.txt", "b/2.txt", V0),
        ])
        .await;
    }
}

#[tokio::test]
async fn us2_17_folder_moved_on_drive_into_one_that_was_in_it_goes_there() {
    let paths = ["p/", "p/a/", "p/a/1.txt", "p/a/b/", "p/a/b/2.txt"];
    let s = Synced::start_held(&paths, Held::Paused).await;
    s.wait_first_poll().await;
    s.rename_seen("p", "q").await;
    s.move_on_drive("p/a/b", "p", "b");
    s.move_on_drive("p/a", "p/a/b", "a");
    s.wait_queued("rename_local", 2).await;
    s.release(Held::Paused);
    s.converges(&[
        ("q", "p", FOLDER),
        ("q/b", "p/a/b", FOLDER),
        ("q/b/2.txt", "p/a/b/2.txt", V0),
        ("q/b/a", "p/a", FOLDER),
        ("q/b/a/1.txt", "p/a/1.txt", V0),
    ])
    .await;
}

/// When the folder a file is moved into on Drive is deleted locally.
#[derive(Debug, Clone, Copy)]
enum Deleted {
    Before,
    After,
    /// So late that the move runs before the daemon sees it.
    JustBeforeTheMoveRuns,
}

#[tokio::test]
async fn us2_17_file_moved_on_drive_into_a_folder_deleted_locally_is_kept() {
    for deleted in [
        Deleted::Before,
        Deleted::After,
        Deleted::JustBeforeTheMoveRuns,
    ] {
        let s = Synced::start_held(&["g/", "g/h/", "g/y.txt", "x.txt"], Held::Paused).await;
        s.wait_first_poll().await;
        let delete = || std::fs::remove_dir_all(s.local("g")).unwrap();
        if matches!(deleted, Deleted::Before) {
            delete();
            s.wait_queued("delete_remote", 3).await;
        }
        s.move_on_drive("x.txt", "g/h", "x.txt");
        s.wait_queued("rename_local", 1).await;
        if !matches!(deleted, Deleted::Before) {
            delete();
        }
        if matches!(deleted, Deleted::After) {
            s.wait_queued("delete_remote", 3).await;
        }
        s.release(Held::Paused);
        s.converges(&[
            ("g", "g", FOLDER),
            ("g/h", "g/h", FOLDER),
            ("g/h/x.txt", "x.txt", V0),
        ])
        .await;
    }
}

/// A folder moved out of the synced one is reported alone, not what it contained.
#[tokio::test]
async fn us2_17_folder_brought_back_does_not_bring_what_it_contained() {
    for seen in [false, true] {
        let paths = ["g/", "g/h/", "g/h/z.txt", "g/k/", "g/y.txt", "x.txt"];
        let s = Synced::start_held(&paths, Held::Paused).await;
        s.wait_first_poll().await;
        s.move_on_drive("x.txt", "g/h", "x.txt");
        s.wait_queued("rename_local", 1).await;
        std::fs::rename(s.local("g"), s.fx.config_dir.join("moved")).unwrap();
        if seen {
            s.wait_queued("delete_remote", 1).await;
        }
        s.release(Held::Paused);
        s.converges(&[
            ("g", "g", FOLDER),
            ("g/h", "g/h", FOLDER),
            ("g/h/x.txt", "x.txt", V0),
        ])
        .await;
    }
}

#[tokio::test]
async fn us2_17_rename_into_a_new_folder_under_a_former_name_is_not_redirected() {
    for renamed in [Side::Local, Side::Drive] {
        let mut s = Synced::start_held(&["d/", "d/a.txt", "x.txt"], Held::Paused).await;
        s.wait_first_poll().await;
        let new_folder = match renamed {
            Side::Local => {
                s.rename_seen("d", "e").await;
                std::fs::create_dir(s.local("d")).unwrap();
                s.wait_row("d").await;
                s.release(Held::Paused);
                s.nothing_waits().await;
                s.cli("pause");
                let remote = s.remote();
                remote
                    .into_iter()
                    .find(|(_, path, _)| path == "d")
                    .unwrap()
                    .0
            }
            Side::Drive => {
                s.move_on_drive("d", "", "e");
                s.mock.insert_folder(Some(&s.root_id), "d")
            }
        };
        s.ids.insert("new d".to_owned(), new_folder);
        s.move_on_drive("x.txt", "new d", "y.txt");
        let count = if matches!(renamed, Side::Local) { 1 } else { 2 };
        s.wait_queued("rename_local", count).await;
        s.release(Held::Paused);
        s.converges(&[
            ("d", "new d", FOLDER),
            ("d/y.txt", "x.txt", V0),
            ("e", "d", FOLDER),
            ("e/a.txt", "d/a.txt", V0),
        ])
        .await;
    }
}

// ---------------------------------------------------------------------------
// a rename made on Drive to a name that is taken locally
// ---------------------------------------------------------------------------

const MINE: Option<&[u8]> = Some(b"mine");

impl Synced {
    /// The local version of the only open conflict, about `original`.
    async fn wait_copy(&self, original: &str) -> String {
        let mut conflicts = Vec::new();
        let opened = wait_until(T_REMOTE_TO_LOCAL, || {
            conflicts = self.conflicts();
            let is_open = matches!(conflicts.as_slice(), [(path, _)] if path == original);
            async move { is_open }
        });
        let is_open = opened.await;
        assert!(
            is_open,
            "{original} alone should be in conflict: {conflicts:?}"
        );
        conflicts.remove(0).1
    }

    /// Give a local file a content of its own, and wait until it is on Drive.
    async fn write_sent(&mut self, path: &str, content: &[u8]) {
        self.write(path, content);
        self.wait_content(path, content).await;
        self.nothing_waits().await;
        self.uploads = self.mock.upload_count().await;
    }

    fn is_trashed(&self, was: &str) -> bool {
        self.mock.state.lock().unwrap().files[&self.ids[was]].trashed
    }
}

/// When the local file is created: before Drive reports the rename, after, or so late that
/// the rename runs before the daemon sees the file.
#[derive(Debug, Clone, Copy)]
enum Created {
    Before,
    After,
    JustBeforeTheRenameRuns,
}

const CREATED: [Created; 3] = [
    Created::Before,
    Created::After,
    Created::JustBeforeTheRenameRuns,
];

/// `d/a.txt` renamed to `d/b.txt` on Drive, where a new local file holds `content`.
async fn renamed_onto_a_new_file(created: Created, content: &[u8]) -> Synced {
    let s = Synced::start_held(&["d/", "d/a.txt"], Held::Paused).await;
    s.wait_first_poll().await;
    if matches!(created, Created::Before) {
        s.write("d/b.txt", content);
        s.wait_queued("upload", 1).await;
    }
    s.move_on_drive("d/a.txt", "d", "b.txt");
    s.wait_queued("rename_local", 1).await;
    if !matches!(created, Created::Before) {
        s.write("d/b.txt", content);
    }
    if matches!(created, Created::After) {
        s.wait_queued("upload", 1).await;
    }
    s.release(Held::Paused);
    s
}

#[tokio::test]
async fn us2_18_rename_on_drive_keeps_a_local_file_not_sent_yet() {
    for created in CREATED {
        let s = renamed_onto_a_new_file(created, b"mine").await;
        let copy = s.wait_copy("d/b.txt").await;
        s.converges(&[
            ("d", "d", FOLDER),
            (&copy, "new", MINE),
            ("d/b.txt", "d/a.txt", V0),
        ])
        .await;
    }
}

#[tokio::test]
async fn us2_18_rename_on_drive_keeps_a_local_file_already_sent() {
    let mut s = Synced::start(&["d/", "d/a.txt", "d/b.txt"]).await;
    s.write_sent("d/b.txt", b"v1").await;
    s.move_on_drive("d/a.txt", "d", "b.txt");
    let copy = s.wait_copy("d/b.txt").await;
    s.converges(&[
        ("d", "d", FOLDER),
        (&copy, "d/b.txt", V1),
        ("d/b.txt", "d/a.txt", V0),
    ])
    .await;
}

#[tokio::test]
async fn us2_18_rename_on_drive_onto_the_same_content_leaves_one_file() {
    for created in CREATED {
        let mut s = renamed_onto_a_new_file(created, b"v0").await;
        s.nothing_waits().await;
        if matches!(created, Created::Before) {
            // It was sent first, as it was queued first.
            s.uploads = s.mock.upload_count().await;
        }
        assert_eq!(s.conflicts(), []);
        s.converges(&[("d", "d", FOLDER), ("d/b.txt", "d/a.txt", V0)])
            .await;
    }

    let s = Synced::start(&["d/", "d/a.txt", "d/b.txt"]).await;
    s.move_on_drive("d/a.txt", "d", "b.txt");
    let trashed = wait_until(T_REMOTE_TO_LOCAL, || async { s.is_trashed("d/b.txt") });
    assert!(trashed.await);
    assert_eq!(s.conflicts(), []);
    s.converges(&[("d", "d", FOLDER), ("d/b.txt", "d/a.txt", V0)])
        .await;
}

/// A local file renamed to `report.txt`, a file of `content` just created on Drive that is not
/// downloaded yet.
async fn renamed_to_a_new_drive_file(from: &str, content: &[u8]) -> Synced {
    let mut s = Synced::start_held(&["d/", "d/draft.txt"], Held::Paused).await;
    s.wait_first_poll().await;
    if from != "d/draft.txt" {
        s.write(from, b"v0");
        s.wait_queued("upload", 1).await;
    }
    let new = s.mock.insert_file(Some(&s.root_id), "report.txt", content);
    s.ids.insert("report.txt".to_owned(), new);
    s.wait_downloads(1, 0).await;
    s.rename(from, "report.txt");
    s
}

#[tokio::test]
async fn us2_18_local_rename_to_the_name_of_a_new_drive_file_keeps_both() {
    let s = renamed_to_a_new_drive_file("d/draft.txt", b"mine").await;
    let copy = s.wait_copy("report.txt").await;
    s.release(Held::Paused);
    s.converges(&[
        ("d", "d", FOLDER),
        (&copy, "d/draft.txt", V0),
        ("report.txt", "report.txt", MINE),
    ])
    .await;

    let s = renamed_to_a_new_drive_file("not_sent.txt", b"mine").await;
    let copy = s.wait_copy("report.txt").await;
    s.release(Held::Paused);
    s.converges(&[
        ("d", "d", FOLDER),
        ("d/draft.txt", "d/draft.txt", V0),
        (&copy, "new", V0),
        ("report.txt", "report.txt", MINE),
    ])
    .await;
}

#[tokio::test]
async fn us2_18_local_rename_to_the_name_of_the_same_new_drive_file_leaves_one_file() {
    let s = renamed_to_a_new_drive_file("d/draft.txt", b"v0").await;
    s.wait_queued("delete_remote", 1).await;
    s.release(Held::Paused);
    s.nothing_waits().await;
    assert_eq!(s.conflicts(), []);
    assert!(s.is_trashed("d/draft.txt"));
    s.converges(&[("d", "d", FOLDER), ("report.txt", "report.txt", V0)])
        .await;
}

/// The local file has the content the renamed one is about to lose.
#[tokio::test]
async fn us2_18_file_changed_and_renamed_on_drive_keeps_a_local_file() {
    let s = Synced::start_held(&["a.txt"], Held::Paused).await;
    s.wait_first_poll().await;
    s.write("b.txt", b"v0");
    s.wait_queued("upload", 1).await;
    s.edit_on_drive("a.txt", b"v1");
    s.move_on_drive("a.txt", "", "b.txt");
    s.wait_downloads(1, 0).await;
    s.release(Held::Paused);
    let copy = s.wait_copy("b.txt").await;
    s.converges(&[(&copy, "new", V0), ("b.txt", "a.txt", V1)])
        .await;
}

#[tokio::test]
async fn us2_18_rename_on_drive_run_at_start_up_keeps_a_file_created_meanwhile() {
    for queued_before in [false, true] {
        let mut s = Synced::start_held(&["d/", "d/a.txt"], Held::Paused).await;
        s.wait_first_poll().await;
        if queued_before {
            s.move_on_drive("d/a.txt", "d", "b.txt");
            s.wait_queued("rename_local", 1).await;
        }
        s.stop().await;
        if !queued_before {
            s.move_on_drive("d/a.txt", "d", "b.txt");
        }
        s.write("d/b.txt", b"mine");
        s.run().await;
        let copy = s.wait_copy("d/b.txt").await;
        s.converges(&[
            ("d", "d", FOLDER),
            (&copy, "new", MINE),
            ("d/b.txt", "d/a.txt", V0),
        ])
        .await;
    }
}

#[tokio::test]
async fn us2_18_file_renamed_on_drive_onto_a_local_one_is_still_synced() {
    for content in [b"mine", b"v0  "] {
        let content = content.trim_ascii_end();
        let s = renamed_onto_a_new_file(Created::After, content).await;
        s.nothing_waits().await;
        s.edit_on_drive("d/a.txt", b"later");
        let reached = wait_until(T_REMOTE_TO_LOCAL, || async {
            std::fs::read(s.local("d/b.txt")).unwrap() == b"later"
        });
        assert!(reached.await);
        s.nothing_waits().await;
        s.write("d/b.txt", b"local");
        s.wait_content("d/a.txt", b"local").await;
        let mut s = s;
        s.stop().await;
    }
}

/// What is on Drive under each path, by content.
fn files_on_drive(s: &Synced) -> Vec<(String, Vec<u8>)> {
    s.live()
        .into_iter()
        .filter_map(|(path, _, content)| Some((path, content?)))
        .collect()
}

async fn folder_renamed_onto_a_local_one(is_sent: bool) {
    let paths = ["d/", "d/a.txt", "d/k/", "d/k/a.txt", "d/k/one.txt"];
    let sent = ["e/", "e/a.txt", "e/k/", "e/k/a.txt", "e/k/two.txt"];
    let mut s = if is_sent {
        let mut s = Synced::start(&[&paths[..], &sent[..]].concat()).await;
        s.write_sent("e/k/a.txt", b"mine").await;
        s.move_on_drive("d", "", "e");
        s
    } else {
        let s = Synced::start_held(&paths, Held::Paused).await;
        s.wait_first_poll().await;
        s.move_on_drive("d", "", "e");
        s.wait_queued("rename_local", 1).await;
        std::fs::create_dir_all(s.local("e/k")).unwrap();
        s.write("e/a.txt", b"v0");
        s.write("e/k/two.txt", b"v0");
        s.write("e/k/a.txt", b"mine");
        for path in ["e/a.txt", "e/k/two.txt", "e/k/a.txt"] {
            s.wait_row(path).await;
        }
        s.release(Held::Paused);
        s
    };
    let copy = s.wait_copy("e/k/a.txt").await;
    assert!(copy.starts_with("e/k/a.conflict-"));
    let v0 = |path: &str| (path.to_owned(), b"v0".to_vec());
    let expected = [
        v0("e/a.txt"),
        (copy, b"mine".to_vec()),
        v0("e/k/a.txt"),
        v0("e/k/one.txt"),
        v0("e/k/two.txt"),
    ];
    s.nothing_waits().await;
    let settled = || files_on_drive(&s) == expected && s.fx.walk_local() == expected;
    let reached = wait_until(T_REMOTE_TO_LOCAL, || async { settled() }).await;
    assert!(reached, "{:?} {:?}", files_on_drive(&s), s.fx.walk_local());
    tokio::time::sleep(SETTLE).await;
    assert!(
        settled(),
        "{:?} {:?}",
        files_on_drive(&s),
        s.fx.walk_local()
    );
    let renamed = s.live().into_iter().find(|(_, was, _)| was == "d/k/a.txt");
    assert_eq!(renamed.unwrap().0, "e/k/a.txt");
    if is_sent {
        assert_eq!(s.mock.upload_count().await, s.uploads);
        assert!(s.is_trashed("e/a.txt"));
        let st = s.mock.state.lock().unwrap();
        let folder = st.files[&s.ids["e/k/a.txt"]].parent_id.as_ref();
        assert_eq!(folder, Some(&s.ids["e/k"]), "it may be shared");
    }
    assert!(!s.local("d").exists());

    s.write("e/new.txt", b"new");
    let is_in_the_renamed_folder = wait_until(T_LOCAL_TO_REMOTE, || async {
        let st = s.mock.state.lock().unwrap();
        let sent = st.files.values().find(|f| f.name == "new.txt");
        sent.is_some_and(|f| f.parent_id.as_ref() == Some(&s.ids["d"]))
    });
    assert!(is_in_the_renamed_folder.await);
    s.stop().await;
}

#[tokio::test]
async fn us2_18_folder_renamed_on_drive_onto_a_new_local_one_keeps_every_file() {
    folder_renamed_onto_a_local_one(false).await;
}

#[tokio::test]
async fn us2_18_folder_renamed_on_drive_onto_a_synced_one_keeps_every_file() {
    folder_renamed_onto_a_local_one(true).await;
}

/// The local file that had the name was deleted, or renamed: there is no clash.
#[tokio::test]
async fn us2_18_rename_on_drive_to_a_name_just_given_up_locally() {
    for (is_deleted, is_seen) in [(true, true), (true, false), (false, false)] {
        let s = Synced::start_held(&["a.txt", "b.txt"], Held::Paused).await;
        s.wait_first_poll().await;
        s.move_on_drive("a.txt", "", "b.txt");
        s.wait_queued("rename_local", 1).await;
        if is_deleted {
            std::fs::remove_file(s.local("b.txt")).unwrap();
        } else {
            s.rename("b.txt", "c.txt");
        }
        if is_seen {
            s.wait_queued("delete_remote", 1).await;
        }
        s.release(Held::Paused);
        let expected: &[Live<'_>] = if is_deleted {
            &[("b.txt", "a.txt", V0)]
        } else {
            &[("b.txt", "a.txt", V0), ("c.txt", "b.txt", V0)]
        };
        s.converges(expected).await;
    }
}

#[tokio::test]
async fn us2_18_name_taken_on_drive_then_left_is_no_clash() {
    let mut s = Synced::start(&["a.txt", "b.txt"]).await;
    s.write_sent("b.txt", b"v1").await;
    s.wait_first_poll().await;
    s.cli("pause");
    s.move_on_drive("a.txt", "", "b.txt");
    s.wait_queued("rename_local", 1).await;
    s.move_on_drive("a.txt", "", "c.txt");
    s.wait_queued("rename_local", 2).await;
    s.release(Held::Paused);
    s.converges(&[("b.txt", "b.txt", V1), ("c.txt", "a.txt", V0)])
        .await;
}

#[tokio::test]
async fn us2_18_ignored_files_of_a_folder_renamed_onto_a_local_one_are_kept_here() {
    let s = Synced::start(&["d/", "d/a.txt", "e/", "e/b.txt"]).await;
    s.wait_first_poll().await;
    s.write("d/Thumbs.db", b"of d");
    s.write("e/Thumbs.db", b"of e");
    s.move_on_drive("d", "", "e");
    let is_merged = wait_until(T_REMOTE_TO_LOCAL, || async { !s.local("d").exists() });
    assert!(is_merged.await);
    s.nothing_waits().await;
    let mut contents: Vec<_> = s.fx.walk_local().into_iter().map(|(_, c)| c).collect();
    contents.sort();
    let expected: [&[u8]; 4] = [b"of d", b"of e", b"v0", b"v0"];
    assert_eq!(contents, expected);
    let on_drive = [
        ("d", "e", false),
        ("e", "e", false),
        ("d/a.txt", "e/a.txt", false),
        ("e/b.txt", "e/b.txt", false),
    ];
    s.settle(&on_drive).await;
}

#[tokio::test]
async fn us2_18_rename_undone_on_drive_before_it_ran_changes_nothing() {
    let paths = ["a.txt", "d/", "d/b.txt", "edited.txt"];
    let s = Synced::start(&paths).await;
    s.wait_first_poll().await;
    s.cli("pause");
    let renames = [("a.txt", "b.txt"), ("d", "e"), ("edited.txt", "c.txt")];
    for (was, name) in renames {
        s.move_on_drive(was, "", name);
    }
    s.wait_queued("rename_local", 3).await;
    for (was, _) in renames {
        s.move_on_drive(was, "", was);
    }
    s.edit_on_drive("edited.txt", b"v1");
    s.wait_queued("rename_local", 0).await;
    s.cli("resume");
    s.converges(&[
        ("a.txt", "a.txt", V0),
        ("d", "d", FOLDER),
        ("d/b.txt", "d/b.txt", V0),
        ("edited.txt", "edited.txt", Some(b"v1")),
    ])
    .await;
}

#[tokio::test]
async fn us2_18_google_doc_whose_shortcut_is_back_before_its_deletion_ran_is_kept() {
    for restart in [false, true] {
        let mut s = Synced::start(&[]).await;
        s.wait_first_poll().await;
        for name in ["Gone", "Notes"] {
            let id = s.mock.insert_file(Some(&s.root_id), name, b"");
            s.mock.state.lock().unwrap().change(&id, |file| {
                file.mime_type = "application/vnd.google-apps.document".into();
            });
            s.ids.insert(name.to_owned(), id);
        }
        let written = wait_until(T_REMOTE_TO_LOCAL, || async {
            s.local("Gone.gdoc").exists() && s.local("Notes.gdoc").exists()
        });
        assert!(written.await);
        s.nothing_waits().await;

        s.cli("pause");
        let outside = s.fx.config_dir.join("Notes.gdoc");
        std::fs::rename(s.local("Notes.gdoc"), &outside).unwrap();
        std::fs::remove_file(s.local("Gone.gdoc")).unwrap();
        s.wait_queued("delete_remote", 2).await;
        if restart {
            s.stop().await;
        }
        std::fs::rename(&outside, s.local("Notes.gdoc")).unwrap();
        if restart {
            s.run().await;
        } else {
            s.wait_queued("delete_remote", 1).await;
            s.cli("resume");
        }
        s.wait_queued("delete_remote", 0).await;
        let uploads = s.mock.upload_count().await;
        tokio::time::sleep(SETTLE).await;
        let on_drive = s.expect(&[("Gone", "Gone", true), ("Notes", "Notes", false)]);
        assert_eq!(s.remote(), on_drive, "{restart}");
        assert_eq!(s.mock.upload_count().await, uploads);
        assert!(s.local("Notes.gdoc").exists());
        s.stop().await;
    }
}

/// The names of the documents on Drive stay what they are there.
#[tokio::test]
async fn us2_18_google_doc_renamed_on_drive_to_the_name_of_another_one() {
    let mut s = Synced::start(&[]).await;
    s.wait_first_poll().await;
    for name in ["Draft", "Notes"] {
        let id = s.mock.insert_file(Some(&s.root_id), name, b"");
        let mut st = s.mock.state.lock().unwrap();
        st.files.get_mut(&id).unwrap().mime_type = "application/vnd.google-apps.document".into();
        s.report(&mut st, &id);
        drop(st);
        s.ids.insert(name.to_owned(), id);
    }
    let doc_at = |path: &str| {
        let shortcut = std::fs::read(s.local(path)).unwrap_or_default();
        let shortcut: serde_json::Value = serde_json::from_slice(&shortcut).unwrap_or_default();
        shortcut["doc_id"].as_str().map(str::to_owned)
    };
    for name in ["Draft", "Notes"] {
        let path = format!("{name}.gdoc");
        let written = wait_until(T_REMOTE_TO_LOCAL, || async {
            doc_at(&path).as_ref() == Some(&s.ids[name])
        });
        assert!(written.await, "{path}");
    }
    s.nothing_waits().await;
    s.move_on_drive("Draft", "", "Notes");
    let copy = s.wait_copy("Notes.gdoc").await;
    s.report_again().await;
    s.nothing_waits().await;
    tokio::time::sleep(SETTLE).await;
    assert_eq!(doc_at("Notes.gdoc").as_ref(), Some(&s.ids["Draft"]));
    assert_eq!(doc_at(&copy).as_ref(), Some(&s.ids["Notes"]));
    assert_eq!(s.fx.walk_local().len(), 2);
    let names: Vec<_> = s.remote().into_iter().map(|(_, path, _)| path).collect();
    assert_eq!(names, ["Notes", "Notes"]);
    s.stop().await;
}

/// Drive reports the new one before the one whose name it takes.
#[tokio::test]
async fn us2_18_google_doc_created_with_the_name_of_one_renamed_or_trashed_since() {
    for is_trashed in [false, true] {
        let mut s = Synced::start(&[]).await;
        s.wait_first_poll().await;
        let create = |s: &Synced| {
            let id = s.mock.insert_file(Some(&s.root_id), "Notes", b"");
            let mut st = s.mock.state.lock().unwrap();
            st.change(&id, |file| {
                file.mime_type = "application/vnd.google-apps.document".into();
            });
            id
        };
        let doc_at = |s: &Synced, path: &str| {
            let shortcut = std::fs::read(s.local(path)).unwrap_or_default();
            let shortcut: serde_json::Value = serde_json::from_slice(&shortcut).unwrap_or_default();
            shortcut["doc_id"].as_str().map(str::to_owned)
        };
        let old = create(&s);
        let written = wait_until(T_REMOTE_TO_LOCAL, || async {
            doc_at(&s, "Notes.gdoc").as_ref() == Some(&old)
        });
        assert!(written.await);
        s.nothing_waits().await;

        let new = create(&s);
        s.mock.state.lock().unwrap().change(&old, |file| {
            if is_trashed {
                file.trashed = true;
            } else {
                file.name = "Archive".into();
            }
        });
        let expected = if is_trashed { 1 } else { 2 };
        let settled = wait_until(T_REMOTE_TO_LOCAL, || async {
            doc_at(&s, "Notes.gdoc").as_ref() == Some(&new) && s.fx.walk_local().len() == expected
        });
        assert!(settled.await, "{is_trashed} {:?}", s.fx.walk_local());
        s.stop().await;
    }
}

#[tokio::test]
async fn us2_18_folder_that_takes_the_place_of_its_trashed_parent() {
    let paths = ["d/", "d/old.txt", "d/k/", "d/k/a.txt", "d/a.txt"];
    let s = Synced::start(&paths).await;
    s.wait_first_poll().await;
    s.cli("pause");
    s.move_on_drive("d/k", "", "d");
    {
        let mut st = s.mock.state.lock().unwrap();
        st.files.get_mut(&s.ids["d"]).unwrap().trashed = true;
        st.trash_below(&s.ids["d"]);
        s.report(&mut st, &s.ids["d"]);
    }
    s.wait_queued("delete_local", 1).await;
    s.release(Held::Paused);
    s.converges(&[("d", "d/k", FOLDER), ("d/a.txt", "d/k/a.txt", V0)])
        .await;
}

#[tokio::test]
async fn us2_18_folder_renamed_on_drive_to_the_name_of_one_deleted_while_stopped() {
    let mut s = Synced::start(&["d/", "d/a.txt", "e/"]).await;
    s.wait_first_poll().await;
    s.stop().await;
    std::fs::remove_dir(s.local("e")).unwrap();
    s.move_on_drive("d", "", "e");
    s.run().await;
    let is_renamed = wait_until(T_REMOTE_TO_LOCAL, || async {
        s.fx.walk_local() == [("e/a.txt".to_owned(), b"v0".to_vec())]
    });
    assert!(is_renamed.await);
    s.nothing_waits().await;
    s.stop().await;
}

/// Drive reports first the file that takes the name, then the one that gave it up.
#[tokio::test]
async fn us2_18_rename_on_drive_to_a_name_just_given_up_there() {
    for (is_trashed, is_folder) in [(false, false), (true, false), (false, true), (true, true)] {
        let (paths, new, old) = if is_folder {
            (vec!["d/", "d/a.txt", "e/", "e/a.txt"], "d", "e")
        } else {
            (vec!["a.txt", "b.txt"], "a.txt", "b.txt")
        };
        let mut s = Synced::start(&paths).await;
        let edited = if is_folder { "e/a.txt" } else { "b.txt" };
        s.write_sent(edited, b"v1").await;
        s.wait_first_poll().await;
        s.cli("pause");
        s.move_on_drive(new, "", old);
        if is_trashed {
            let mut st = s.mock.state.lock().unwrap();
            st.files.get_mut(&s.ids[old]).unwrap().trashed = true;
            st.trash_below(&s.ids[old]);
            s.report(&mut st, &s.ids[old]);
        } else {
            s.move_on_drive(old, "", "z");
            s.wait_queued("rename_local", 2).await;
        }
        s.wait_queued("delete_local", i64::from(is_trashed)).await;
        s.release(Held::Paused);
        let mut expected: Vec<Live<'_>> = match is_folder {
            true => vec![("e", "d", FOLDER), ("e/a.txt", "d/a.txt", V0)],
            false => vec![("b.txt", "a.txt", V0)],
        };
        match (is_trashed, is_folder) {
            (true, _) => {}
            (false, true) => expected.extend([("z", "e", FOLDER), ("z/a.txt", "e/a.txt", V1)]),
            (false, false) => expected.push(("z", "b.txt", V1)),
        }
        s.converges(&expected).await;
    }
}

/// Each takes the name of the other one.
#[tokio::test]
async fn us2_18_files_that_swap_their_names_on_drive_are_both_kept() {
    for content in [b"v0", b"v1"] {
        let mut s = Synced::start(&["a.txt", "b.txt"]).await;
        if content != b"v0" {
            s.write_sent("b.txt", content).await;
        }
        s.wait_first_poll().await;
        s.cli("pause");
        s.move_on_drive("a.txt", "", "b.txt");
        s.move_on_drive("b.txt", "", "a.txt");
        s.wait_queued("rename_local", 2).await;
        s.release(Held::Paused);
        s.wait_queued("rename_local", 0).await;
        s.nothing_waits().await;
        tokio::time::sleep(SETTLE).await;
        let mut contents: Vec<_> = s
            .live()
            .into_iter()
            .map(|(path, was, content)| (was, std::fs::read(s.local(&path)).ok(), content))
            .collect();
        contents.sort();
        let of = |was: &str, content: &[u8]| {
            (
                was.to_owned(),
                Some(content.to_vec()),
                Some(content.to_vec()),
            )
        };
        assert_eq!(contents, [of("a.txt", b"v0"), of("b.txt", content)]);
        s.stop().await;
    }
}

// ---------------------------------------------------------------------------
// "My Drive" itself is synced: Drive has an alias for its id, `root`
// ---------------------------------------------------------------------------

impl Synced {
    /// `(remote_folder_id, blocked_kind)`.
    fn stored_root_and_block(&self) -> (String, Option<String>) {
        with_state_db(&self.fx, |c| {
            c.query_row(
                "SELECT remote_folder_id, blocked_kind FROM folder_mapping, state_meta",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap()
    }

    fn map_by_alias(&self) {
        with_state_db(&self.fx, |c| {
            c.execute("UPDATE folder_mapping SET remote_folder_id = 'root'", [])
        })
        .unwrap();
    }

    /// Start again with Drive unreachable, until the daemon has found out.
    async fn run_unreachable(&mut self) {
        self.mock.fail_next_n(usize::MAX);
        self.run().await;
        let is_unreachable = wait_until(T_OFFLINE_START, || async {
            self.stored_root_and_block().1.as_deref() == Some("transient")
        });
        assert!(is_unreachable.await);
    }

    /// Start again with Drive unreachable. Once Drive is back, changes go both ways.
    async fn syncs_after_an_offline_start(mut self) {
        self.run_unreachable().await;
        self.rename("b.txt", "c.txt");
        self.mock.lift_failures();
        self.edit_on_drive("a.txt", b"v1");
        let is_downloaded = wait_until(T_DRIVE_BACK, || async {
            std::fs::read(self.local("a.txt")).unwrap() == b"v1"
        });
        assert!(is_downloaded.await, "a.txt should be downloaded");
        assert_eq!(self.stored_root_and_block().0, self.root_id);
        let is_renamed = wait_until(T_DRIVE_BACK, || async {
            self.remote() == self.expect(&[("a.txt", "a.txt", false), ("b.txt", "c.txt", false)])
        });
        assert!(is_renamed.await, "{:?}", self.remote());
        let requests = self.mock.server.received_requests().await.unwrap();
        let moved = |r: &wiremock::Request| r.url.query().unwrap_or_default().contains("Parents=");
        assert!(!requests.iter().any(moved), "c.txt stays in its folder");
        self.stop().await;
    }
}

async fn synced_my_drive_stopped() -> Synced {
    let mut s = Synced::start(&["a.txt", "b.txt"]).await;
    s.mock.state.lock().unwrap().my_drive = Some(s.root_id.clone());
    s.wait_first_poll().await;
    s.stop().await;
    s
}

#[tokio::test]
async fn us2_20_my_drive_is_synced_after_an_offline_start() {
    let s = synced_my_drive_stopped().await;
    let out = common::air_drive_cmd(&s.fx, &s.mock)
        .arg("map")
        .arg(&s.fx.local_dir)
        .arg("path:My Drive")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(s.stored_root_and_block().0, s.root_id);
    s.syncs_after_an_offline_start().await;
}

#[tokio::test]
async fn us2_20_my_drive_mapped_by_its_alias_is_synced_after_an_offline_start() {
    let s = synced_my_drive_stopped().await;
    s.map_by_alias();
    s.syncs_after_an_offline_start().await;
}

#[tokio::test]
async fn us2_20_a_start_replaces_the_alias_of_my_drive() {
    let mut s = synced_my_drive_stopped().await;
    s.map_by_alias();
    s.run().await;
    assert_eq!(s.stored_root_and_block().0, s.root_id);
    s.stop().await;
}

// ---------------------------------------------------------------------------
// changes made while the daemon is stopped, which it then starts with or without network
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum Start {
    Online,
    /// Drive is unreachable for more than a minute.
    Offline,
}

const STARTS: [Start; 2] = [Start::Online, Start::Offline];

impl Synced {
    async fn stopped(paths: &[&str]) -> Self {
        let mut s = Self::start(paths).await;
        s.wait_first_poll().await;
        s.stop().await;
        s
    }

    async fn run_as(&mut self, start: Start) {
        match start {
            Start::Online => self.run().await,
            Start::Offline => {
                let over_a_minute = tokio::time::Instant::now() + Duration::from_secs(61);
                self.run_unreachable().await;
                tokio::time::sleep_until(over_a_minute).await;
                self.mock.lift_failures();
            }
        }
    }
}

#[tokio::test]
async fn us2_22_changes_made_while_stopped_are_sent() {
    for start in STARTS {
        let mut s = Synced::stopped(&["changed.txt", "gone.txt"]).await;
        s.write("changed.txt", b"v1");
        s.write("created.txt", b"v1");
        std::fs::remove_file(s.local("gone.txt")).unwrap();
        s.run_as(start).await;
        s.converges(&[
            ("changed.txt", "changed.txt", V1),
            ("created.txt", "new", V1),
        ])
        .await;
    }
}

#[tokio::test]
async fn us2_22_file_edited_on_both_sides_while_stopped_keeps_both() {
    for start in STARTS {
        let mut s = Synced::stopped(&["a.txt"]).await;
        s.write("a.txt", b"mine");
        s.edit_on_drive("a.txt", b"theirs");
        s.run_as(start).await;
        s.keeps_both_edits("a.txt").await;
    }
}

#[tokio::test]
async fn us2_22_file_deleted_while_stopped_comes_back_with_a_change_made_on_drive() {
    for start in STARTS {
        let mut s = Synced::stopped(&["a.txt", "kept.txt"]).await;
        std::fs::remove_file(s.local("a.txt")).unwrap();
        s.edit_on_drive("a.txt", b"theirs");
        s.run_as(start).await;
        s.takes_the_version_from_drive().await;
    }
}

#[tokio::test]
async fn us2_22_file_deleted_while_stopped_with_its_download_queued_comes_back() {
    let mut s = Synced::start_held(&["a.txt", "kept.txt"], Held::Paused).await;
    s.edit_on_drive("a.txt", b"theirs");
    s.wait_downloads(1, 0).await;
    s.stop().await;
    std::fs::remove_file(s.local("a.txt")).unwrap();
    s.run().await;
    s.takes_the_version_from_drive().await;
}

/// Only the file that waits: the rest of its folder is deleted.
#[tokio::test]
async fn us2_22_folder_deleted_while_stopped_with_a_download_queued_keeps_that_file() {
    let paths = ["d/", "d/a.txt", "d/b.txt", "kept.txt"];
    let mut s = Synced::start_held(&paths, Held::Paused).await;
    s.edit_on_drive("d/a.txt", b"theirs");
    s.wait_downloads(1, 0).await;
    s.stop().await;
    std::fs::remove_dir_all(s.local("d")).unwrap();
    s.run().await;
    s.converges(&[
        ("d", "d", FOLDER),
        ("d/a.txt", "d/a.txt", Some(b"theirs")),
        ("kept.txt", "kept.txt", V0),
    ])
    .await;
}

/// A file edited on both sides, as left by a daemon killed while it opens the conflict, after
/// this number of steps: the download is queued, the conflict recorded, the file renamed. The
/// change is still to be read again.
async fn killed_while_a_conflict_opens(steps: usize) -> Synced {
    let s = Synced::stopped(&["a.txt"]).await;
    s.write("a.txt", b"mine");
    s.edit_on_drive("a.txt", b"theirs");
    let payload = serde_json::json!({
        "remote_id": s.ids["a.txt"],
        "size": 6,
        "md5": common::hex_md5(b"theirs"),
    });
    let copy = "a.conflict-20260101T000000Z.txt";
    with_state_db(&s.fx, |c| {
        c.execute(
            "INSERT INTO pending_operation (sync_item_id, op, payload, next_attempt_at, enqueued_at)
             SELECT id, 'download', ?1, 0, 0 FROM sync_item",
            [payload.to_string()],
        )
        .unwrap();
        if steps > 1 {
            c.execute(
                "INSERT INTO conflict_record
                    (sync_item_id, original_relative_path, conflict_relative_path, detected_at)
                 SELECT id, relative_path, ?1, 0 FROM sync_item",
                [copy],
            )
            .unwrap();
        }
    });
    if steps > 2 {
        s.rename("a.txt", copy);
    }
    s
}

#[tokio::test]
async fn us2_22_conflict_whose_opening_was_interrupted_is_open_once() {
    for steps in 1..=3 {
        let mut s = killed_while_a_conflict_opens(steps).await;
        s.run().await;
        s.nothing_waits().await;
        s.keeps_both_edits("a.txt").await;
    }
}

#[tokio::test]
async fn us2_22_conflict_whose_opening_was_interrupted_is_closed_when_the_edit_is_undone() {
    let mut s = killed_while_a_conflict_opens(2).await;
    s.write("a.txt", b"v0");
    s.run().await;
    s.takes_the_version_from_drive().await;
}

/// Where a daemon that sets a local file aside is killed.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Killed {
    BeforeTheRename,
    BeforeTheRecord,
    AfterTheRecord,
}

const KILLED: [Killed; 3] = [
    Killed::BeforeTheRename,
    Killed::BeforeTheRecord,
    Killed::AfterTheRecord,
];

/// The name that a file is given before the record.
const RENAMED: &str = "a.conflict-20260101T000000Z.txt";

impl Synced {
    /// Set `a.txt` aside as a daemon killed there does, `record` being all that it does up to the
    /// record included.
    async fn killed_while_setting_aside(
        &self,
        killed: Killed,
        record: impl AsyncFnOnce(&Db, SyncItem),
    ) {
        if killed == Killed::AfterTheRecord {
            let db = Db::open(&self.fx.state_db_path()).await.unwrap();
            let item = items::get_by_relative_path(db.connection(), MappingId(1), "a.txt").await;
            record(&db, item.unwrap().unwrap()).await;
            return;
        }
        self.fx.note_rename("a.txt", RENAMED).await;
        if killed == Killed::BeforeTheRecord {
            self.rename("a.txt", RENAMED);
        }
    }

    /// `a.txt` is new here and its `upload` queued, the daemon being stopped.
    async fn stopped_before_an_upload() -> Self {
        let mut s = Self::start_held(&[], Held::Paused).await;
        s.wait_first_poll().await;
        s.write("a.txt", b"mine");
        s.wait_queued("upload", 1).await;
        s.stop().await;
        s
    }
}

#[tokio::test]
async fn us2_22_synced_file_set_aside_for_a_rename_on_drive_before_a_stop_is_in_conflict() {
    for killed in KILLED {
        let mut s = Synced::start(&["a.txt", "b.txt"]).await;
        s.wait_first_poll().await;
        s.write_sent("a.txt", b"v1").await;
        s.cli("pause");
        s.move_on_drive("b.txt", "", "a.txt");
        s.wait_queued("rename_local", 1).await;
        s.stop().await;
        let root = s.fx.local_dir.clone();
        s.killed_while_setting_aside(killed, async |db, item| {
            let keeper = items::get_by_relative_path(db.connection(), item.mapping_id, "b.txt");
            let keeper = keeper.await.unwrap().map(|keeper| keeper.id);
            conflict::move_aside(db, item.mapping_id, &root, &root.join("a.txt"), keeper)
                .await
                .unwrap();
        })
        .await;

        s.run().await;
        s.nothing_waits().await;
        let copy = s.wait_copy("a.txt").await;
        assert!(!s.is_trashed("a.txt"), "{killed:?}");
        s.converges(&[(&copy, "a.txt", V1), ("a.txt", "b.txt", V0)])
            .await;
    }
}

#[tokio::test]
async fn us2_22_new_file_set_aside_for_one_of_drive_before_a_stop_is_in_conflict() {
    for killed in KILLED {
        let mut s = Synced::stopped_before_an_upload().await;
        s.create_on_drive_unread("a.txt", b"theirs");
        let root = s.fx.local_dir.clone();
        let file = RemoteFile {
            id: s.ids["a.txt"].clone(),
            mime: "text/plain".to_owned(),
            size: 6,
            md5: Some(common::hex_md5(b"theirs")),
        };
        s.killed_while_setting_aside(killed, async |db, item| {
            conflict::give_name_to(db, &root, &item, &file)
                .await
                .unwrap();
        })
        .await;

        s.run().await;
        s.nothing_waits().await;
        s.report_again().await;
        s.keeps_both_edits("a.txt").await;
    }
}

#[tokio::test]
async fn us2_22_file_put_in_the_place_of_one_set_aside_before_a_stop_stays_there() {
    let mut s = Synced::stopped_before_an_upload().await;
    s.killed_while_setting_aside(Killed::BeforeTheRecord, async |_, _| {})
        .await;
    s.write("a.txt", b"other");
    s.run().await;
    s.nothing_waits().await;
    assert_eq!(s.conflicts(), []);
    s.converges(&[
        (RENAMED, "new", Some(b"mine")),
        ("a.txt", "new", Some(b"other")),
    ])
    .await;
}

/// The local version is in the copy, and the one from Drive is not there yet.
#[tokio::test]
async fn us2_22_conflict_opened_before_a_stop_is_still_open() {
    let mut s = Synced::start_held(&["a.txt"], Held::Paused).await;
    let copy = s.open_conflict("a.txt").await;
    s.stop().await;
    s.run().await;
    s.nothing_waits().await;
    assert_eq!(s.conflicts(), [("a.txt".to_owned(), copy)]);
    s.keeps_both_edits("a.txt").await;
}

#[tokio::test]
async fn us2_22_conflict_is_closed_when_one_of_its_files_is_deleted_while_stopped() {
    for original in [false, true] {
        let mut s = Synced::start_held(&["a.txt"], Held::Paused).await;
        let copy = s.open_conflict("a.txt").await;
        s.release(Held::Paused);
        s.nothing_waits().await;
        s.uploads = s.mock.upload_count().await;
        s.stop().await;
        let deleted = if original { "a.txt" } else { &copy };
        std::fs::remove_file(s.local(deleted)).unwrap();
        s.run().await;
        s.wait_conflicts(&[]).await;
        s.converges(&[if original {
            (&copy, "new", Some(b"mine"))
        } else {
            ("a.txt", "a.txt", Some(b"theirs"))
        }])
        .await;
    }
}

#[tokio::test]
async fn us2_22_files_deleted_for_good_on_drive_and_changed_here_while_stopped_are_gone() {
    let mut s = Synced::stopped(&["changed.txt", "gone.txt", "kept.txt"]).await;
    s.write("changed.txt", b"mine");
    std::fs::remove_file(s.local("gone.txt")).unwrap();
    {
        let mut st = s.mock.state.lock().unwrap();
        for file in ["changed.txt", "gone.txt"] {
            let file_id = s.ids[file].clone();
            st.files.remove(&file_id);
            st.change_log.push(ChangeEntry {
                file_id,
                removed: true,
            });
        }
    }
    s.run().await;
    let is_forgotten = wait_until(T_REMOTE_TO_LOCAL, || async {
        ["changed.txt", "gone.txt"]
            .iter()
            .all(|file| item_state(&s.fx, file).is_none())
    });
    assert!(is_forgotten.await);
    s.nothing_waits().await;
    let in_trash = s.fx.data_home.join("Trash/files/changed.txt");
    assert_eq!(std::fs::read(in_trash).unwrap(), b"mine");
    s.converges(&[("kept.txt", "kept.txt", V0)]).await;
}

/// Each file is only asked about by the operation that changes it.
#[tokio::test]
async fn us2_22_startup_scan_asks_drive_nothing() {
    let mut s = Synced::stopped(&["changed.txt", "gone.txt", "kept.txt"]).await;
    let files = ["changed.txt", "gone.txt", "kept.txt"];
    let before = s.requests_about(&files).await.len();
    s.write("changed.txt", b"v1");
    std::fs::remove_file(s.local("gone.txt")).unwrap();
    s.run().await;
    s.wait_content("changed.txt", b"v1").await;
    s.wait_remote(&[
        ("changed.txt", "changed.txt", false),
        ("gone.txt", "gone.txt", true),
        ("kept.txt", "kept.txt", false),
    ])
    .await;
    s.stop().await;
    assert_eq!(
        s.requests_about(&files).await[before..],
        ["GET changed.txt", "GET gone.txt", "PATCH gone.txt"]
    );
}

// ---------------------------------------------------------------------------
// Seeding helpers — applied via sync rusqlite using the production schema.
// ---------------------------------------------------------------------------

struct SyncedItem<'a> {
    relative_path: &'a str,
    remote_id: &'a str,
    content: &'a [u8],
}

/// Seed account + mapping + drive_change_cursor (so the daemon skips initial-sync)
/// + sync_item rows for any files that should already be "synced".
fn item_state(fx: &FsFixture, relative_path: &str) -> Option<String> {
    with_state_db(fx, |conn| {
        conn.query_row(
            "SELECT state FROM sync_item WHERE relative_path = ?1",
            rusqlite::params![relative_path],
            |r| r.get(0),
        )
        .ok()
    })
}

fn seed_synced_state(fx: &FsFixture, mock: &DriveMock, root_id: &str, items: &[SyncedItem<'_>]) {
    seed_synced_state_with_dirs(fx, mock, root_id, &[], items);
}

/// Same as [`seed_synced_state`] but also registers known subdirectory mappings so
/// the reconciler's "remote folder id by relative path" cache starts populated.
fn seed_synced_state_with_dirs(
    fx: &FsFixture,
    _mock: &DriveMock,
    root_id: &str,
    known_dirs: &[(&str, &str)],
    items: &[SyncedItem<'_>],
) {
    let path = fx.state_db_path();
    let conn = rusqlite::Connection::open(&path).expect("open state.db");
    // Bootstrap + apply migrations via the production constants.
    conn.execute_batch(air_drive::state::schema::BOOTSTRAP)
        .expect("bootstrap schema_version");
    let current: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(version), 0) FROM schema_version",
            [],
            |r| r.get(0),
        )
        .unwrap();
    for (idx, sql) in air_drive::state::schema::MIGRATIONS.iter().enumerate() {
        let target = (idx + 1) as i64;
        if target <= current {
            continue;
        }
        conn.execute_batch(sql).unwrap();
        conn.execute(
            "INSERT INTO schema_version (version, applied_at) VALUES (?1, ?2)",
            rusqlite::params![target, 0i64],
        )
        .unwrap();
    }

    conn.execute(
        "INSERT OR REPLACE INTO account (id, email, created_at, linked_at) \
         VALUES (1, 'cs@example.com', 0, 0)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT OR REPLACE INTO folder_mapping \
            (id, account_id, local_path, remote_folder_id, remote_folder_name, created_at) \
         VALUES (1, 1, ?1, ?2, NULL, 0)",
        rusqlite::params![fx.local_dir.to_string_lossy(), root_id],
    )
    .unwrap();
    // Seeding the cursor with the placeholder "0" tells the daemon "initial sync
    // is already done"; the change poller will fetch newer changes from there.
    conn.execute(
        "INSERT OR REPLACE INTO drive_change_cursor \
            (mapping_id, page_token, updated_at) VALUES (1, '0', 0)",
        [],
    )
    .unwrap();

    for item in items {
        let (size, md5) = (item.content.len() as i64, common::hex_md5(item.content));
        conn.execute(
            "INSERT INTO sync_item (mapping_id, relative_path, kind, remote_id, size, md5, \
                                    local_inode, last_synced_at, state) \
             VALUES (1, ?1, 'file', ?2, ?3, ?4, NULL, 0, 'synced')",
            rusqlite::params![item.relative_path, item.remote_id, size, md5],
        )
        .unwrap();
    }

    // Seed known subdirectories as persisted kind='dir' rows with their Drive id,
    // mirroring what the daemon records for folders (needed to anchor a folder
    // rename/move — issue #7).
    for (rel, remote_id) in known_dirs {
        conn.execute(
            "INSERT INTO sync_item (mapping_id, relative_path, kind, remote_id, size, md5, \
                                    local_inode, last_synced_at, state) \
             VALUES (1, ?1, 'dir', ?2, NULL, NULL, NULL, 0, 'synced')",
            rusqlite::params![rel, remote_id],
        )
        .unwrap();
    }
    let _ = fx.local_dir.as_path() as &Path;
}
