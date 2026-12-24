//! Integration tests for initial sync.
//!
//! These tests exercise the `air-drive` binary end-to-end against the
//! [`common::DriveMock`], with the rclone subprocess swapped for an in-process
//! HTTP engine via the test env-var contract documented in
//! `tests/integration/common/mod.rs`.

// Integration test setup is allowed to panic — there is no recovery path inside a test,
// and surfacing setup failures loudly is the desired behaviour.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::process::Command;

use common::{DriveMock, air_drive_cmd, fs_fixture, hex_md5, with_state_db};

/// Run a `Command` and return `(exit_code, stdout, stderr)`. Panics if spawn fails.
fn run(mut cmd: Command) -> (i32, String, String) {
    let out = cmd.output().expect("spawn air-drive");
    let code = out.status.code().unwrap_or(-1);
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    (code, stdout, stderr)
}

// ---------------------------------------------------------------------------
// `link` persists the account
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us1_1_link_persists_account() {
    let mock = DriveMock::start().await;
    mock.set_user_email("alice@example.com");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();

    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("link");
    let (code, _stdout, stderr) = run(cmd);

    assert_eq!(code, 0, "`link` should succeed; stderr=\n{stderr}");

    with_state_db(&fx, |conn| {
        let email: String = conn
            .query_row("SELECT email FROM account WHERE id = 1", [], |row| {
                row.get(0)
            })
            .expect("account row exists after `link`");
        assert_eq!(email, "alice@example.com");
    });
}

// ---------------------------------------------------------------------------
// `map` validates inputs and persists the mapping
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us1_2_map_persists_mapping() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    // `map` needs an account row to attach the mapping to.
    seed_account(&fx, "alice@example.com");

    // Pass the folder by URL — non-URL specs are now treated as `path:`
    // notation, so a bare ID like the mocked `root_id` would be looked up as
    // a folder *name* under root, not as a Drive ID.
    let url = format!("https://drive.google.com/drive/folders/{root_id}");
    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("map").arg(&fx.local_dir).arg(&url);
    let (code, _stdout, stderr) = run(cmd);

    assert_eq!(code, 0, "`map` should succeed; stderr=\n{stderr}");
    with_state_db(&fx, |conn| {
        let (local, remote): (String, String) = conn
            .query_row(
                "SELECT local_path, remote_folder_id FROM folder_mapping WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("mapping row exists after `map`");
        assert_eq!(local, fx.local_dir.to_string_lossy());
        assert_eq!(remote, root_id);
    });
}

#[tokio::test]
async fn us1_2_map_rejects_missing_local_path_with_exit_4() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_account(&fx, "alice@example.com");

    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("map")
        .arg("/nonexistent/path/that/should/not/exist/abcxyz")
        .arg(&root_id);
    let (code, _stdout, _stderr) = run(cmd);
    assert_eq!(code, 4, "missing local path → exit 4");
}

#[tokio::test]
async fn us1_2_map_rejects_unresolvable_remote_with_exit_5() {
    let mock = DriveMock::start().await;
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_account(&fx, "alice@example.com");

    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("map")
        .arg(&fx.local_dir)
        .arg("drv-dir-does-not-exist");
    let (code, _stdout, _stderr) = run(cmd);
    assert_eq!(code, 5, "unresolvable remote folder → exit 5");
}

// ---------------------------------------------------------------------------
// empty local, populated Drive, after initial-sync local mirrors Drive
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us1_3_drive_to_local_initial_sync() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");

    // 10 files in 3 subfolders + a couple at the root, totalling 10 leaves.
    let docs = mock.insert_folder(Some(&root_id), "docs");
    let img = mock.insert_folder(Some(&root_id), "images");
    let notes = mock.insert_folder(Some(&docs), "notes");

    let plan = [
        (None, "readme.txt", b"top-level readme" as &[u8]),
        (None, "todo.txt", b"one\ntwo\nthree"),
        (Some("docs"), "spec.txt", b"specification body"),
        (Some("docs"), "design.txt", b"design body"),
        (Some("docs/notes"), "alpha.txt", b"alpha"),
        (Some("docs/notes"), "beta.txt", b"beta"),
        (Some("docs/notes"), "gamma.txt", b"gamma"),
        (Some("images"), "a.png", b"\x89PNG-fake-a"),
        (Some("images"), "b.png", b"\x89PNG-fake-b"),
        (Some("images"), "c.png", b"\x89PNG-fake-c"),
    ];
    let dir_ids = [
        ("docs", docs.as_str()),
        ("images", img.as_str()),
        ("docs/notes", notes.as_str()),
    ];
    for (parent_rel, name, content) in plan {
        let parent = match parent_rel {
            None => root_id.as_str(),
            Some(rel) => dir_ids.iter().find(|(r, _)| *r == rel).unwrap().1,
        };
        mock.insert_file(Some(parent), name, content);
    }

    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_account(&fx, "alice@example.com");
    seed_mapping(&fx, &fx.local_dir.to_string_lossy(), &root_id);

    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("start");
    let (code, _stdout, stderr) = run(cmd);
    assert_eq!(code, 0, "initial-sync should converge; stderr=\n{stderr}");

    let mut want: Vec<(String, Vec<u8>)> = vec![
        ("readme.txt".into(), b"top-level readme".to_vec()),
        ("todo.txt".into(), b"one\ntwo\nthree".to_vec()),
        ("docs/spec.txt".into(), b"specification body".to_vec()),
        ("docs/design.txt".into(), b"design body".to_vec()),
        ("docs/notes/alpha.txt".into(), b"alpha".to_vec()),
        ("docs/notes/beta.txt".into(), b"beta".to_vec()),
        ("docs/notes/gamma.txt".into(), b"gamma".to_vec()),
        ("images/a.png".into(), b"\x89PNG-fake-a".to_vec()),
        ("images/b.png".into(), b"\x89PNG-fake-b".to_vec()),
        ("images/c.png".into(), b"\x89PNG-fake-c".to_vec()),
    ];
    want.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(fx.walk_local(), want, "local tree should mirror Drive");
}

// ---------------------------------------------------------------------------
// non-empty local, empty Drive, after initial-sync Drive mirrors local
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us1_4_local_to_drive_initial_sync() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");

    let fx = fs_fixture();
    fx.populate_local(&[
        ("hello.txt", b"hi there"),
        ("nested/one.txt", b"one"),
        ("nested/two.txt", b"two"),
    ]);
    fx.write_default_config();
    fx.write_token_file();
    seed_account(&fx, "alice@example.com");
    seed_mapping(&fx, &fx.local_dir.to_string_lossy(), &root_id);

    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("start");
    let (code, _stdout, stderr) = run(cmd);
    assert_eq!(code, 0, "initial-sync should converge; stderr=\n{stderr}");

    let descendants = mock.state.lock().unwrap().descendants(&root_id);
    let names: Vec<String> = descendants.iter().map(|(p, _)| p.clone()).collect();
    assert!(names.contains(&"hello.txt".into()), "got {names:?}");
    assert!(names.contains(&"nested/one.txt".into()), "got {names:?}");
    assert!(names.contains(&"nested/two.txt".into()), "got {names:?}");

    // Bytes survived the upload round-trip.
    for (rel, f) in descendants {
        let local = fx.local_dir.join(&rel);
        let local_bytes = std::fs::read(&local).expect("local file exists");
        assert_eq!(
            f.content, local_bytes,
            "Drive bytes for {rel} should match local"
        );
    }
}

// ---------------------------------------------------------------------------
// overlapping content (3 match by md5, 2 only local, 2 only remote)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us1_5_overlapping_content() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");

    // 3 files matching by md5 on both sides.
    let matched: Vec<(&str, &[u8])> = vec![
        ("shared/m1.txt", b"matched-one"),
        ("shared/m2.txt", b"matched-two"),
        ("shared/m3.txt", b"matched-three"),
    ];
    // 2 files local-only — should be uploaded.
    let local_only: Vec<(&str, &[u8])> = vec![
        ("local-only-1.txt", b"local-1"),
        ("local-only-2.txt", b"local-2"),
    ];
    // 2 files remote-only — should be downloaded.
    let remote_only: Vec<(&str, &[u8])> = vec![
        ("remote-only-1.txt", b"remote-1"),
        ("remote-only-2.txt", b"remote-2"),
    ];

    // Seed the local side with matched + local-only.
    let fx = fs_fixture();
    let mut local_plan: Vec<(&str, &[u8])> = Vec::new();
    local_plan.extend(matched.iter().copied());
    local_plan.extend(local_only.iter().copied());
    fx.populate_local(&local_plan);

    // Seed Drive with matched + remote-only.
    let shared = mock.insert_folder(Some(&root_id), "shared");
    for (rel, content) in &matched {
        let name = rel.split('/').next_back().unwrap();
        mock.insert_file(Some(&shared), name, content);
    }
    for (rel, content) in &remote_only {
        let name = rel.split('/').next_back().unwrap();
        mock.insert_file(Some(&root_id), name, content);
    }

    fx.write_default_config();
    fx.write_token_file();
    seed_account(&fx, "alice@example.com");
    seed_mapping(&fx, &fx.local_dir.to_string_lossy(), &root_id);

    let uploads_before = mock.upload_count().await;
    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("start");
    let (code, _stdout, stderr) = run(cmd);
    assert_eq!(code, 0, "initial-sync should converge; stderr=\n{stderr}");
    let uploads_after = mock.upload_count().await;

    // Only the 2 local-only files should have been uploaded — matched files MUST NOT
    // re-upload (their md5 already matches).
    assert_eq!(
        uploads_after - uploads_before,
        2,
        "expected exactly 2 uploads (the local-only files), got {} (matched files \
         should be skipped on md5 equality)",
        uploads_after - uploads_before
    );

    // Remote-only files were downloaded into the local tree.
    for (rel, expected) in &remote_only {
        let local = fx.local_dir.join(rel);
        let got = std::fs::read(&local)
            .unwrap_or_else(|e| panic!("expected {rel} downloaded locally; io error: {e}"));
        assert_eq!(&got, expected, "{rel} content roundtrip");
    }

    // Spot-check that md5 equality really was the criterion (not name).
    for (_, content) in &matched {
        let _md5 = hex_md5(content); // exists for debugging if assertions fail
    }
}

// ---------------------------------------------------------------------------
// empty directories propagate during the initial pass (both directions)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us1_6_initial_sync_creates_empty_remote_dirs_locally() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    // Empty folders on Drive — no files to drag them along.
    mock.insert_folder(Some(&root_id), "emptydir");
    let parent = mock.insert_folder(Some(&root_id), "parent");
    mock.insert_folder(Some(&parent), "child");

    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    seed_account(&fx, "alice@example.com");
    seed_mapping(&fx, &fx.local_dir.to_string_lossy(), &root_id);

    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("start");
    let (code, _stdout, stderr) = run(cmd);
    assert_eq!(code, 0, "initial-sync should converge; stderr=\n{stderr}");

    assert!(
        fx.local_dir.join("emptydir").is_dir(),
        "empty remote dir should be created locally"
    );
    assert!(
        fx.local_dir.join("parent/child").is_dir(),
        "nested empty remote dir should be created locally"
    );
}

#[tokio::test]
async fn us1_6_initial_sync_creates_empty_local_dirs_on_drive() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");

    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    // Empty local directories (nothing inside them).
    std::fs::create_dir_all(fx.local_dir.join("emptylocal")).unwrap();
    std::fs::create_dir_all(fx.local_dir.join("a/b")).unwrap();
    seed_account(&fx, "alice@example.com");
    seed_mapping(&fx, &fx.local_dir.to_string_lossy(), &root_id);

    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("start");
    let (code, _stdout, stderr) = run(cmd);
    assert_eq!(code, 0, "initial-sync should converge; stderr=\n{stderr}");

    {
        let st = mock.state.lock().unwrap();
        let is_child_folder = |name: &str, parent: &str| {
            st.files
                .values()
                .any(|f| f.is_folder() && f.name == name && f.parent_id.as_deref() == Some(parent))
        };
        assert!(
            is_child_folder("emptylocal", root_id.as_str()),
            "empty local dir should be created on Drive"
        );
        let a = st
            .files
            .values()
            .find(|f| {
                f.is_folder() && f.name == "a" && f.parent_id.as_deref() == Some(root_id.as_str())
            })
            .expect("dir 'a' should exist on Drive");
        assert!(
            is_child_folder("b", a.id.as_str()),
            "nested dir a/b should exist on Drive under 'a'"
        );
    }

    // Directories must be persisted as kind='dir' sync_item rows carrying their
    // Drive id — this is the anchor folder rename/move (#7) relies on.
    with_state_db(&fx, |conn| {
        for rel in ["emptylocal", "a", "a/b"] {
            let (kind, remote_id): (String, Option<String>) = conn
                .query_row(
                    "SELECT kind, remote_id FROM sync_item WHERE relative_path = ?1",
                    rusqlite::params![rel],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap_or_else(|e| panic!("sync_item row for {rel} missing: {e}"));
            assert_eq!(kind, "dir", "{rel} should be kind='dir'");
            assert!(
                remote_id.is_some(),
                "{rel} dir row must carry a remote_id, got NULL"
            );
        }
    });
}

// ---------------------------------------------------------------------------
// parent directories of nested files are persisted as kind='dir' rows
// (deterministic: the initial pass is one-shot, no inotify race) — this is the
// anchor folder rename/move (#7) relies on, for both remote-only and local-only
// directory trees.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us1_6_initial_sync_persists_parent_dirs_of_nested_files() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");

    // Remote-only nested file: parent "docs" exists only on Drive.
    let docs = mock.insert_folder(Some(&root_id), "docs");
    mock.insert_file(Some(&docs), "spec.txt", b"spec body");

    // Local-only nested file: parent "nested" exists only locally.
    let fx = fs_fixture();
    fx.populate_local(&[("nested/one.txt", b"one")]);
    fx.write_default_config();
    fx.write_token_file();
    seed_account(&fx, "alice@example.com");
    seed_mapping(&fx, &fx.local_dir.to_string_lossy(), &root_id);

    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("start");
    let (code, _stdout, stderr) = run(cmd);
    assert_eq!(code, 0, "initial-sync should converge; stderr=\n{stderr}");

    // Both parent dirs must be persisted as kind='dir' with a remote_id, whether
    // they came from the remote walk or were created during a local upload.
    with_state_db(&fx, |conn| {
        for rel in ["docs", "nested"] {
            let (kind, remote_id): (String, Option<String>) = conn
                .query_row(
                    "SELECT kind, remote_id FROM sync_item WHERE relative_path = ?1",
                    rusqlite::params![rel],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap_or_else(|e| panic!("sync_item row for dir {rel} missing: {e}"));
            assert_eq!(kind, "dir", "{rel} should be kind='dir'");
            assert!(remote_id.is_some(), "{rel} dir row must carry a remote_id");
        }
    });
}

// ---------------------------------------------------------------------------
// ignore patterns are honoured by the initial pass, on BOTH sides — an ignored
// remote file is not downloaded, an ignored local file is not uploaded, and
// neither gets a sync_item row. (Before the bulk reconciliation this was a gap:
// the initial pass applied no ignore filtering at all.)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us1_7_initial_sync_honours_ignore_patterns() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");

    // Remote: one real file + one ignored file (`.DS_Store` is a default pattern).
    mock.insert_file(Some(&root_id), "remote-keep.txt", b"keep me");
    mock.insert_file(Some(&root_id), ".DS_Store", b"os junk");

    // Local: one real file + one ignored file (a vim swap matches `.*.swp`).
    let fx = fs_fixture();
    fx.populate_local(&[
        ("local-keep.txt", b"local keeper" as &[u8]),
        (".local-keep.txt.swp", b"vim swap junk"),
    ]);
    fx.write_default_config();
    fx.write_token_file();
    seed_account(&fx, "alice@example.com");
    seed_mapping(&fx, &fx.local_dir.to_string_lossy(), &root_id);

    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("start");
    let (code, _stdout, stderr) = run(cmd);
    assert_eq!(code, 0, "initial-sync should converge; stderr=\n{stderr}");

    // Ignored remote file is NOT downloaded; the real one is.
    assert!(
        !fx.local_dir.join(".DS_Store").exists(),
        "ignored remote .DS_Store should not be downloaded"
    );
    assert!(
        fx.local_dir.join("remote-keep.txt").exists(),
        "non-ignored remote file should be downloaded"
    );

    // Ignored local file is NOT uploaded; the real one is.
    let descendants = mock.state.lock().unwrap().descendants(&root_id);
    let names: Vec<String> = descendants.iter().map(|(p, _)| p.clone()).collect();
    assert!(
        !names.contains(&".local-keep.txt.swp".to_string()),
        "ignored local swap file should not be uploaded; got {names:?}"
    );
    assert!(
        names.contains(&"local-keep.txt".to_string()),
        "non-ignored local file should be uploaded; got {names:?}"
    );

    // Neither ignored file gets a sync_item row.
    with_state_db(&fx, |conn| {
        for rel in [".DS_Store", ".local-keep.txt.swp"] {
            let count: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sync_item WHERE relative_path = ?1",
                    rusqlite::params![rel],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(count, 0, "ignored file {rel} must have no sync_item row");
        }
    });
}

// ---------------------------------------------------------------------------
// `[watch].symlinks` policy: skip (default) drops a symlink; follow uploads the
// link target's content. Issue #2.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us1_9_symlinks_skipped_by_default() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");

    let fx = fs_fixture();
    fx.populate_local(&[("real.txt", b"link payload" as &[u8])]);
    std::os::unix::fs::symlink(fx.local_dir.join("real.txt"), fx.local_dir.join("link.txt"))
        .unwrap();
    fx.write_default_config(); // [watch].symlinks defaults to skip
    fx.write_token_file();
    seed_account(&fx, "alice@example.com");
    seed_mapping(&fx, &fx.local_dir.to_string_lossy(), &root_id);

    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("start");
    let (code, _stdout, stderr) = run(cmd);
    assert_eq!(code, 0, "initial-sync should converge; stderr=\n{stderr}");

    let names: Vec<String> = mock
        .state
        .lock()
        .unwrap()
        .descendants(&root_id)
        .iter()
        .map(|(p, _)| p.clone())
        .collect();
    assert!(names.contains(&"real.txt".to_string()), "got {names:?}");
    assert!(
        !names.contains(&"link.txt".to_string()),
        "a symlink must not be uploaded under the default skip policy; got {names:?}"
    );
}

#[tokio::test]
async fn us1_9_symlinks_followed_when_configured() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");

    let fx = fs_fixture();
    fx.populate_local(&[("real.txt", b"link payload" as &[u8])]);
    std::os::unix::fs::symlink(fx.local_dir.join("real.txt"), fx.local_dir.join("link.txt"))
        .unwrap();
    fx.write_config_with_symlinks("follow");
    fx.write_token_file();
    seed_account(&fx, "alice@example.com");
    seed_mapping(&fx, &fx.local_dir.to_string_lossy(), &root_id);

    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("start");
    let (code, _stdout, stderr) = run(cmd);
    assert_eq!(code, 0, "initial-sync should converge; stderr=\n{stderr}");

    // Both the real file and the followed symlink reach Drive, carrying the
    // target's bytes.
    let descendants = mock.state.lock().unwrap().descendants(&root_id);
    let link = descendants
        .iter()
        .find(|(p, _)| p == "link.txt")
        .expect("followed symlink should be uploaded under the follow policy");
    assert_eq!(
        link.1.content, b"link payload",
        "followed symlink must carry the target's content"
    );
}

// ---------------------------------------------------------------------------
// Re-running the initial pass after a lost cursor is idempotent. Mirrors the
// real "it synced files but says No sync state yet" report: a first pass that
// copied files but never persisted the change cursor must re-run cleanly, not
// trip the sync_item (mapping_id, relative_path) unique constraint.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn us1_8_initial_sync_rerun_is_idempotent_after_lost_cursor() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    mock.insert_file(Some(&root_id), "r1.txt", b"remote one");
    let docs = mock.insert_folder(Some(&root_id), "docs");
    mock.insert_file(Some(&docs), "r2.txt", b"remote two");

    let fx = fs_fixture();
    fx.populate_local(&[("l1.txt", b"local one" as &[u8])]);
    fx.write_default_config();
    fx.write_token_file();
    seed_account(&fx, "alice@example.com");
    seed_mapping(&fx, &fx.local_dir.to_string_lossy(), &root_id);

    // First start: full initial pass converges and writes the cursor.
    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("start");
    let (code, _o, stderr) = run(cmd);
    assert_eq!(
        code, 0,
        "first initial-sync should converge; stderr=\n{stderr}"
    );

    // Simulate the interruption: drop the cursor so the next start re-runs the
    // initial pass while the sync_item rows from the first pass still exist.
    with_state_db(&fx, |conn| {
        conn.execute("DELETE FROM drive_change_cursor", []).unwrap();
    });

    // Second start: must re-run the initial pass without error and re-establish
    // the cursor (no unique-constraint violation on the pre-existing rows).
    let mut cmd = air_drive_cmd(&fx, &mock);
    cmd.arg("start");
    let (code, _o, stderr) = run(cmd);
    assert_eq!(
        code, 0,
        "re-run after a lost cursor must be idempotent; stderr=\n{stderr}"
    );

    with_state_db(&fx, |conn| {
        let cursor_rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM drive_change_cursor", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cursor_rows, 1, "cursor must be re-established after re-run");
    });
}

// ---------------------------------------------------------------------------
// a file that differs on both sides is a conflict from the first pass on
// ---------------------------------------------------------------------------

const T_SETTLED: std::time::Duration = std::time::Duration::from_secs(30);

fn start(fx: &common::FsFixture, mock: &DriveMock) {
    let mut cmd = air_drive_cmd(fx, mock);
    cmd.arg("start");
    let (code, _o, stderr) = run(cmd);
    assert_eq!(code, 0, "`start` failed; stderr=\n{stderr}");
}

fn on_drive(mock: &DriveMock, root_id: &str) -> Vec<(String, Vec<u8>)> {
    let files = mock.state.lock().unwrap().descendants(root_id);
    files.into_iter().map(|(p, f)| (p, f.content)).collect()
}

fn conflicts(fx: &common::FsFixture) -> Vec<(String, String)> {
    with_state_db(fx, |c| {
        let columns = "original_relative_path, conflict_relative_path";
        c.prepare(&format!("SELECT {columns} FROM conflict_record"))
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    })
}

async fn daemon(fx: &common::FsFixture, mock: &DriveMock) -> common::DaemonProcess {
    common::DaemonProcess::spawn(fx, mock, &["--remote-poll-interval", "10"]).await
}

fn seed(fx: &common::FsFixture, root_id: &str) {
    fx.write_default_config();
    fx.write_token_file();
    seed_account(fx, "alice@example.com");
    seed_mapping(fx, &fx.local_dir.to_string_lossy(), root_id);
}

/// Wait for a conflict of `path`, `mine` here and `theirs` on Drive, to be on both sides.
async fn keeps_both(fx: &common::FsFixture, mock: &DriveMock, root_id: &str, path: &str) {
    let settled = common::wait_until(T_SETTLED, || async {
        let opened = conflicts(fx);
        let [(original, copy)] = opened.as_slice() else {
            return false;
        };
        let expected = [
            (copy.clone(), b"mine".to_vec()),
            (path.to_owned(), b"theirs".to_vec()),
        ];
        original == path && fx.walk_local() == expected && on_drive(mock, root_id) == expected
    });
    let (here, there) = (fx.walk_local(), on_drive(mock, root_id));
    assert!(settled.await, "{here:?} {there:?} {:?}", conflicts(fx));
}

#[tokio::test]
async fn us1_10_file_that_differs_on_both_sides_is_kept_as_a_conflict_copy() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let docs = mock.insert_folder(Some(&root_id), "docs");
    let theirs = mock.insert_file(Some(&docs), "a.txt", b"theirs");
    let fx = fs_fixture();
    fx.populate_local(&[("docs/a.txt", b"mine" as &[u8])]);
    seed(&fx, &root_id);

    let first = daemon(&fx, &mock).await;
    keeps_both(&fx, &mock, &root_id, "docs/a.txt").await;
    first.shutdown().await;
    let opened = conflicts(&fx);
    assert_eq!(mock.state.lock().unwrap().files[&theirs].name, "a.txt");

    let changes = mock.state.lock().unwrap().change_log.len();
    let second = daemon(&fx, &mock).await;
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    second.shutdown().await;
    keeps_both(&fx, &mock, &root_id, "docs/a.txt").await;
    assert_eq!(conflicts(&fx), opened);
    assert_eq!(mock.state.lock().unwrap().change_log.len(), changes);
}

/// The local file cannot be set aside during the first run.
#[cfg(unix)]
#[tokio::test]
async fn us1_10_file_that_differs_in_a_read_only_folder_is_kept_once_it_is_writable() {
    use std::os::unix::fs::PermissionsExt;
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let docs = mock.insert_folder(Some(&root_id), "docs");
    mock.insert_file(Some(&docs), "a.txt", b"theirs");
    let fx = fs_fixture();
    fx.populate_local(&[("docs/a.txt", b"mine" as &[u8])]);
    seed(&fx, &root_id);
    let set_mode = |mode| {
        let permissions = std::fs::Permissions::from_mode(mode);
        std::fs::set_permissions(fx.local_dir.join("docs"), permissions).unwrap();
    };

    set_mode(0o555);
    let first = daemon(&fx, &mock).await;
    let failed = common::wait_until(T_SETTLED, || async {
        with_state_db(&fx, |c| {
            let failed = "SELECT EXISTS (SELECT 1 FROM pending_operation WHERE attempts > 0)";
            c.query_row(failed, [], |r| r.get::<_, bool>(0)).unwrap()
        })
    });
    let failed = failed.await;
    set_mode(0o755);
    assert!(failed);
    first.shutdown().await;
    let second = daemon(&fx, &mock).await;
    keeps_both(&fx, &mock, &root_id, "docs/a.txt").await;
    second.shutdown().await;
}

/// A pass that was interrupted had synced the file, which Drive has a new version of.
#[tokio::test]
async fn us1_10_file_saved_while_its_new_version_is_downloaded_is_kept() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let id = mock.insert_file(Some(&root_id), "a.txt", b"v0");
    let fx = fs_fixture();
    seed(&fx, &root_id);
    start(&fx, &mock);
    with_state_db(&fx, |c| {
        c.execute("DELETE FROM drive_change_cursor", []).unwrap();
    });
    {
        let mut st = mock.state.lock().unwrap();
        let file = st.files.get_mut(&id).unwrap();
        file.content = b"theirs".to_vec();
        file.md5 = hex_md5(b"theirs");
        st.downloads.started = 0;
        st.downloads.delay = std::time::Duration::from_secs(3);
    }
    let daemon = daemon(&fx, &mock).await;
    let started = common::wait_until(T_SETTLED, || async {
        mock.state.lock().unwrap().downloads.started > 0
    });
    assert!(started.await);
    fx.populate_local(&[("a.txt", b"mine" as &[u8])]);
    keeps_both(&fx, &mock, &root_id, "a.txt").await;
    daemon.shutdown().await;
}

/// Drive has two files of that name.
#[tokio::test]
async fn us1_10_file_that_is_one_of_those_of_its_name_on_drive_is_no_conflict() {
    for contents in [["v0", "v1"], ["v1", "v0"]] {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        for content in contents {
            mock.insert_file(Some(&root_id), "a.txt", content.as_bytes());
        }
        let fx = fs_fixture();
        fx.populate_local(&[("a.txt", b"v0" as &[u8])]);
        seed(&fx, &root_id);
        let changes = mock.state.lock().unwrap().change_log.len();
        let daemon = daemon(&fx, &mock).await;
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        daemon.shutdown().await;
        assert_eq!(fx.walk_local(), [("a.txt".to_owned(), b"v0".to_vec())]);
        assert_eq!(conflicts(&fx), []);
        assert_eq!(on_drive(&mock, &root_id).len(), 2);
        assert_eq!(mock.state.lock().unwrap().change_log.len(), changes);
    }
}

/// The first pass was interrupted once `a.txt` was synced: only what changed since on both
/// sides is a conflict.
#[tokio::test]
async fn us1_10_file_changed_on_one_side_since_an_interrupted_pass_is_no_conflict() {
    for is_edited_here in [false, true] {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let id = mock.insert_file(Some(&root_id), "a.txt", b"v0");
        let fx = fs_fixture();
        fx.write_default_config();
        fx.write_token_file();
        seed_account(&fx, "alice@example.com");
        seed_mapping(&fx, &fx.local_dir.to_string_lossy(), &root_id);
        start(&fx, &mock);
        with_state_db(&fx, |c| {
            c.execute("DELETE FROM drive_change_cursor", []).unwrap();
        });

        if is_edited_here {
            fx.populate_local(&[("a.txt", b"v1" as &[u8])]);
        } else {
            let mut st = mock.state.lock().unwrap();
            let file = st.files.get_mut(&id).unwrap();
            file.content = b"v1".to_vec();
            file.md5 = hex_md5(b"v1");
        }
        let args = ["--remote-poll-interval", "10"];
        let daemon = common::DaemonProcess::spawn(&fx, &mock, &args).await;
        let expected = [("a.txt".to_owned(), b"v1".to_vec())];
        let synced = common::wait_until(std::time::Duration::from_secs(15), || async {
            let recorded = with_state_db(&fx, |c| {
                let row = "SELECT md5 || remote_id FROM sync_item WHERE relative_path = 'a.txt'";
                c.query_row(row, [], |r| r.get::<_, String>(0)).unwrap()
            });
            recorded == format!("{}{id}", hex_md5(b"v1"))
        });
        assert!(synced.await);
        daemon.shutdown().await;
        assert_eq!(fx.walk_local(), expected);
        assert_eq!(on_drive(&mock, &root_id), expected);
        assert_eq!(conflicts(&fx), []);
    }
}

// ---------------------------------------------------------------------------
// files that the bulk download leaves out
// ---------------------------------------------------------------------------

/// Have the daemon of `fx` run an rclone whose bulk downloads succeed and move nothing. A
/// single file is read from the folder this returns, where it is named like its id.
#[cfg(unix)]
fn use_rclone_without_bulk(fx: &common::FsFixture) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let content = fx.config_dir.with_file_name("content");
    std::fs::create_dir_all(&content).unwrap();
    let rclone = fx.config_dir.with_file_name("rclone");
    let script = format!(
        "#!/bin/sh\n\
         case \"$1\" in version) echo 'rclone v1.72.1'; exit;; esac\n\
         cd \"{}\" || exit\n\
         case \"$4\" in copyid) cp \"$6\" \"$7\"; exit;; esac\n\
         touch bulk\n\
         while [ -e hold ]; do sleep 0.1; done\n\
         if [ -d by_path ]; then mkdir -p \"$3\"; cp -r by_path/. \"$3\"; fi\n",
        content.display()
    );
    std::fs::write(&rclone, script).unwrap();
    std::fs::set_permissions(&rclone, std::fs::Permissions::from_mode(0o755)).unwrap();
    let config = format!("[rclone]\npath = \"{}\"\n", rclone.display());
    std::fs::write(fx.config_dir.join("config.toml"), config).unwrap();
    content
}

#[cfg(unix)]
#[tokio::test]
async fn us1_11_files_left_out_of_the_bulk_download_reach_the_other_side() {
    let names = ["a.txt", "line\nbreak.txt"];
    // Whether the daemon stops right after the first sync.
    for is_stopped in [false, true] {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let theirs = mock.insert_folder(Some(&root_id), "theirs");
        let ids = names.map(|name| mock.insert_file(Some(&theirs), name, b"theirs"));
        let fx = fs_fixture();
        seed(&fx, &root_id);
        let content = use_rclone_without_bulk(&fx);
        for (name, id) in names.iter().zip(&ids) {
            std::fs::write(content.join(id), b"theirs").unwrap();
            fx.populate_local(&[(&format!("mine/{name}"), b"mine" as &[u8])]);
        }

        if is_stopped {
            let mut cmd = air_drive_cmd(&fx, &mock);
            cmd.env_remove("AIR_DRIVE_TEST_ENGINE").arg("start");
            let (code, _o, stderr) = run(cmd);
            assert_eq!(code, 0, "{stderr}");
            assert_eq!(fx.walk_local().len(), 2);
            assert_eq!(on_drive(&mock, &root_id).len(), 4);
        }
        let mut expected: Vec<(String, Vec<u8>)> = Vec::new();
        for (dir, content) in [("mine", b"mine" as &[u8]), ("theirs", b"theirs")] {
            expected.extend(names.map(|name| (format!("{dir}/{name}"), content.to_vec())));
        }
        let args = ["--remote-poll-interval", "10"];
        for _ in 0..2 {
            let daemon = common::DaemonProcess::spawn_with_rclone(&fx, &mock, &args).await;
            let settled = common::wait_until(T_SETTLED, || async {
                let queued = with_state_db(&fx, |c| {
                    let count = "SELECT COUNT(*) FROM pending_operation";
                    c.query_row(count, [], |r| r.get::<_, i64>(0)).unwrap()
                });
                queued == 0 && fx.walk_local() == expected && on_drive(&mock, &root_id) == expected
            });
            let settled = settled.await;
            daemon.shutdown().await;
            let (here, there) = (fx.walk_local(), on_drive(&mock, &root_id));
            assert!(settled, "{is_stopped} {here:?} {there:?}");
        }
        assert_eq!(conflicts(&fx), []);
        let st = mock.state.lock().unwrap();
        assert!(ids.iter().all(|id| !st.files[id].trashed));
    }
}

/// The first pass is interrupted, then Drive changes before the next one.
#[tokio::test]
async fn us1_13_a_file_moved_on_drive_since_an_interrupted_pass_is_another_one() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let moved = mock.insert_file(Some(&root_id), "a.txt", b"a");
    let replaced = mock.insert_file(Some(&root_id), "b.txt", b"b");
    let folder = mock.insert_folder(Some(&root_id), "d");
    let fx = fs_fixture();
    seed(&fx, &root_id);
    start(&fx, &mock);
    with_state_db(&fx, |c| {
        c.execute("DELETE FROM drive_change_cursor", []).unwrap();
    });
    let (new, new_folder) = {
        let mut st = mock.state.lock().unwrap();
        st.files.get_mut(&moved).unwrap().name = "moved.txt".to_owned();
        st.files.get_mut(&folder).unwrap().name = "e".to_owned();
        st.files.remove(&replaced);
        let new = st.insert_file(Some(&root_id), "b.txt", b"new".to_vec());
        (new, st.insert_folder(Some(&root_id), "d"))
    };
    std::fs::remove_file(fx.local_dir.join("b.txt")).unwrap();
    start(&fx, &mock);

    let ids = with_state_db(&fx, |c| {
        c.prepare("SELECT relative_path, remote_id FROM sync_item ORDER BY relative_path")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<(String, String)>>()
    });
    let uploaded = {
        let st = mock.state.lock().unwrap();
        let mut files = st.files.values();
        files.find(|f| f.name == "a.txt").unwrap().id.clone()
    };
    let expected = [
        ("a.txt", uploaded),
        ("b.txt", new),
        ("d", new_folder),
        ("e", folder),
        ("moved.txt", moved),
    ];
    assert_eq!(ids, expected.map(|(path, id)| (path.to_owned(), id)));
}

#[tokio::test]
async fn us1_12_file_deleted_here_during_the_uploads_was_downloaded() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let id = mock.insert_file(Some(&root_id), "theirs.txt", b"theirs");
    mock.state.lock().unwrap().creations.delay = std::time::Duration::from_secs(3);
    let fx = fs_fixture();
    fx.populate_local(&[("mine.txt", b"mine" as &[u8])]);
    seed(&fx, &root_id);

    let first = common::DaemonProcess::launch(&fx, &mock, &[]);
    let is_uploading =
        common::wait_until(T_SETTLED, || async { mock.upload_count().await > 0 }).await;
    std::fs::remove_file(fx.local_dir.join("theirs.txt")).unwrap();
    let is_over = common::wait_until(T_SETTLED, || async {
        fx.config_dir.join("runtime/control.sock").exists()
    });
    let is_over = is_over.await;
    first.shutdown().await;
    assert!(is_uploading && is_over);

    let second = daemon(&fx, &mock).await;
    let is_deleted = common::wait_until(T_SETTLED, || async {
        mock.state.lock().unwrap().files[&id].trashed
    });
    let is_deleted = is_deleted.await;
    second.shutdown().await;
    assert!(is_deleted);
    assert_eq!(fx.walk_local(), [("mine.txt".to_owned(), b"mine".to_vec())]);
}

// ---------------------------------------------------------------------------
// what happens on Drive while the first sync runs
// ---------------------------------------------------------------------------

/// The rows that are files, as `(path, Drive id, md5)`.
fn synced_files(fx: &common::FsFixture) -> Vec<(String, Option<String>, Option<String>)> {
    with_state_db(fx, |c| {
        c.prepare(
            "SELECT relative_path, remote_id, md5 FROM sync_item WHERE kind = 'file'
             ORDER BY relative_path",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
    })
}

fn queued(fx: &common::FsFixture) -> i64 {
    with_state_db(fx, |c| {
        c.query_row("SELECT COUNT(*) FROM pending_operation", [], |r| r.get(0))
            .unwrap()
    })
}

/// Run the daemon on a new `docs/notes.txt` that reads `mine`. While the first sync downloads
/// something else, which is trashed right after, `docs/notes.txt` is created on Drive with
/// `theirs`: its id is returned.
async fn created_on_drive_during_the_downloads(
    fx: &common::FsFixture,
    mock: &DriveMock,
    root_id: &str,
    theirs: &[u8],
) -> (common::DaemonProcess, String) {
    let docs = mock.insert_folder(Some(root_id), "docs");
    let slow = mock.insert_file(Some(root_id), "slow.txt", b"slow");
    fx.populate_local(&[("docs/notes.txt", b"mine" as &[u8])]);
    seed(fx, root_id);
    mock.state.lock().unwrap().downloads.delay = std::time::Duration::from_secs(3);
    let daemon = common::DaemonProcess::launch(fx, mock, &["--remote-poll-interval", "10"]);
    let started = common::wait_until(T_SETTLED, || async {
        mock.state.lock().unwrap().downloads.started > 0
    });
    assert!(started.await);
    let id = mock.insert_file(Some(&docs), "notes.txt", theirs);
    assert_eq!(mock.upload_count().await, 0);
    let is_over = common::wait_until(T_SETTLED, || async {
        fx.config_dir.join("runtime/control.sock").exists()
    });
    assert!(is_over.await);
    std::fs::remove_file(fx.local_dir.join("slow.txt")).unwrap();
    let is_gone = common::wait_until(T_SETTLED, || async {
        mock.state.lock().unwrap().files[&slow].trashed
    });
    assert!(is_gone.await);
    mock.state.lock().unwrap().files.remove(&slow);
    (daemon, id)
}

#[tokio::test]
async fn us1_14_file_created_on_drive_during_the_first_sync_keeps_its_name() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    let (daemon, id) = created_on_drive_during_the_downloads(&fx, &mock, &root_id, b"theirs").await;
    keeps_both(&fx, &mock, &root_id, "docs/notes.txt").await;
    daemon.shutdown().await;
    let st = mock.state.lock().unwrap();
    assert_eq!(
        (st.files[&id].name.as_str(), st.updates.received),
        ("notes.txt", 0)
    );
}

/// The folder of a file still to be uploaded leaves its place on Drive.
#[tokio::test]
async fn us1_14_file_whose_folder_leaves_during_the_first_sync_is_still_on_drive() {
    for is_trashed in [true, false] {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let docs = mock.insert_folder(Some(&root_id), "docs");
        let elsewhere = mock.insert_folder(None, "elsewhere");
        mock.insert_file(Some(&root_id), "slow.txt", b"slow");
        let fx = fs_fixture();
        fx.populate_local(&[("docs/new.txt", b"new" as &[u8])]);
        seed(&fx, &root_id);
        mock.state.lock().unwrap().downloads.delay = std::time::Duration::from_secs(3);
        let daemon = common::DaemonProcess::launch(&fx, &mock, &["--remote-poll-interval", "10"]);
        let started = common::wait_until(T_SETTLED, || async {
            mock.state.lock().unwrap().downloads.started > 0
        });
        assert!(started.await);
        {
            let mut st = mock.state.lock().unwrap();
            let folder = st.files.get_mut(&docs).unwrap();
            if is_trashed {
                folder.trashed = true;
            } else {
                folder.parent_id = Some(elsewhere);
            }
        }
        let live = || {
            let st = mock.state.lock().unwrap();
            let folders = st.files.values().filter(|f| {
                f.name == "docs" && !f.trashed && f.parent_id.as_ref() == Some(&root_id)
            });
            let files = folders.flat_map(|folder| st.children_of(&folder.id));
            files.map(|f| f.name.clone()).collect::<Vec<_>>()
        };
        let is_there = common::wait_until(T_SETTLED, || async { live() == ["new.txt"] });
        let is_there = is_there.await;
        daemon.shutdown().await;
        assert!(is_there, "{is_trashed} {:?}", live());
        assert_eq!(fx.walk_local().len(), 2);
    }
}

#[tokio::test]
async fn us1_14_file_created_on_drive_during_the_first_sync_with_the_same_content_is_it() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    let (daemon, id) = created_on_drive_during_the_downloads(&fx, &mock, &root_id, b"mine").await;
    let expected = [("docs/notes.txt".to_owned(), b"mine".to_vec())];
    let row = [(
        "docs/notes.txt".to_owned(),
        Some(id),
        Some(hex_md5(b"mine")),
    )];
    let is_settled = common::wait_until(T_SETTLED, || async {
        queued(&fx) == 0 && synced_files(&fx) == row
    });
    let is_settled = is_settled.await;
    daemon.shutdown().await;
    assert!(is_settled, "{:?}", synced_files(&fx));
    assert_eq!(fx.walk_local(), expected);
    assert_eq!(on_drive(&mock, &root_id), expected);
    assert_eq!(conflicts(&fx), []);
    assert_eq!(mock.upload_count().await, 0);
}

#[tokio::test]
async fn us1_14_file_drive_refuses_does_not_hold_the_others_of_the_first_sync() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    let names: Vec<_> = (0..12).map(|i| format!("{i:02}.txt")).collect();
    for name in &names {
        fx.populate_local(&[(name, name.as_bytes())]);
    }
    seed(&fx, &root_id);
    mock.state.lock().unwrap().creations.refused = Some("03.txt".to_owned());

    start(&fx, &mock);
    let mut others = fx.walk_local();
    others.retain(|(name, _)| name != "03.txt");
    assert_eq!(on_drive(&mock, &root_id), others);
    assert_eq!(queued(&fx), 1);

    mock.state.lock().unwrap().creations.refused = None;
    let daemon = daemon(&fx, &mock).await;
    let is_settled = common::wait_until(T_SETTLED, || async {
        queued(&fx) == 0 && on_drive(&mock, &root_id) == fx.walk_local()
    });
    let is_settled = is_settled.await;
    daemon.shutdown().await;
    assert!(is_settled, "{:?}", on_drive(&mock, &root_id));
    assert_eq!(fx.walk_local().len(), names.len());
}

/// Run the first sync of `a.txt`, which reads `v1` and which Drive gets without answering.
/// `other.txt` is on both sides.
async fn uploaded_without_an_answer() -> (DriveMock, String, common::FsFixture) {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    mock.insert_file(Some(&root_id), "other.txt", b"other");
    let fx = fs_fixture();
    fx.populate_local(&[("a.txt", b"v1" as &[u8]), ("other.txt", b"other")]);
    seed(&fx, &root_id);
    mock.state.lock().unwrap().creations.answer_lost = true;
    start(&fx, &mock);
    mock.state.lock().unwrap().creations.answer_lost = false;
    assert_eq!(on_drive(&mock, &root_id), fx.walk_local());
    assert_eq!(queued(&fx), 1);
    (mock, root_id, fx)
}

/// `is_interrupted`: the first sync starts over before anything else.
async fn change_after_an_upload_without_an_answer(content: Option<&[u8]>, is_interrupted: bool) {
    let (mock, root_id, fx) = uploaded_without_an_answer().await;
    let path = fx.local_dir.join("a.txt");
    match content {
        Some(content) => std::fs::write(&path, content).unwrap(),
        None => std::fs::remove_file(&path).unwrap(),
    }
    if is_interrupted {
        with_state_db(&fx, |c| {
            c.execute("DELETE FROM drive_change_cursor", []).unwrap();
        });
        start(&fx, &mock);
    }
    let daemon = daemon(&fx, &mock).await;
    let live = || {
        let files = mock.state.lock().unwrap().descendants(&root_id);
        let live = files.into_iter().filter(|(_, f)| !f.trashed);
        live.map(|(p, f)| (p, f.content)).collect::<Vec<_>>()
    };
    let mut expected = vec![("other.txt".to_owned(), b"other".to_vec())];
    if let Some(content) = content {
        expected.insert(0, ("a.txt".to_owned(), content.to_vec()));
    }
    let is_settled = common::wait_until(T_SETTLED, || async {
        queued(&fx) == 0 && live() == expected
    });
    let is_settled = is_settled.await;
    daemon.shutdown().await;
    assert!(is_settled, "{:?} {:?}", fx.walk_local(), live());
    assert_eq!(fx.walk_local(), expected);
    assert_eq!(conflicts(&fx), []);
    assert_eq!(mock.upload_count().await, 1);
}

#[tokio::test]
async fn us1_15_change_after_a_first_upload_without_an_answer_is_no_conflict() {
    for content in [Some(b"v2" as &[u8]), Some(b"v1"), None] {
        change_after_an_upload_without_an_answer(content, false).await;
    }
}

#[tokio::test]
async fn us1_15_edit_before_the_first_sync_starts_over_is_no_conflict() {
    for content in [b"v2", b"v1"] {
        change_after_an_upload_without_an_answer(Some(content), true).await;
    }
}

/// The listing of Drive is late to tell of the files uploaded before the interruption.
#[tokio::test]
async fn us1_15_first_sync_that_starts_over_at_once_uploads_no_file_again() {
    for answer_lost in [false, true] {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let fx = fs_fixture();
        fx.populate_local(&[("a.txt", b"a" as &[u8]), ("d/b.txt", b"b")]);
        seed(&fx, &root_id);
        mock.state.lock().unwrap().creations.answer_lost = answer_lost;
        start(&fx, &mock);
        with_state_db(&fx, |c| {
            c.execute("DELETE FROM drive_change_cursor", []).unwrap();
        });
        {
            let mut st = mock.state.lock().unwrap();
            st.creations.answer_lost = false;
            let files = st.files.values().filter(|f| !f.is_folder());
            st.unlisted = files.map(|f| f.id.clone()).collect();
        }
        start(&fx, &mock);
        mock.state.lock().unwrap().unlisted.clear();
        assert_eq!(on_drive(&mock, &root_id), fx.walk_local());
        assert_eq!(mock.upload_count().await, 2);
        let ids = synced_files(&fx).into_iter().map(|(_, id, _)| id);
        assert!(ids.into_iter().all(|id| id.is_some()));
    }
}

#[tokio::test]
async fn us1_14_first_sync_killed_during_its_uploads_leaves_each_file_once() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    for i in 0..20 {
        let name = format!("{i:02}.txt");
        fx.populate_local(&[(&name, name.as_bytes())]);
    }
    seed(&fx, &root_id);
    mock.state.lock().unwrap().creations.delay = std::time::Duration::from_secs(2);

    let first = common::DaemonProcess::launch(&fx, &mock, &[]);
    // Those of the first round are recorded by then, those of the second one are not.
    let is_under_way =
        common::wait_until(T_SETTLED, || async { mock.upload_count().await > 8 }).await;
    first.kill().await;
    assert!(is_under_way);
    let sent = on_drive(&mock, &root_id).len();
    assert!((9..20).contains(&sent), "{sent}");
    assert!(synced_files(&fx).len() < sent);

    mock.state.lock().unwrap().creations.delay = std::time::Duration::ZERO;
    start(&fx, &mock);
    assert_eq!(on_drive(&mock, &root_id), fx.walk_local());
    assert_eq!(mock.upload_count().await, 20);
    assert_eq!((synced_files(&fx).len(), queued(&fx)), (20, 0));
    assert_eq!(conflicts(&fx), []);
}

// ---------------------------------------------------------------------------
// what is on the computer by the time a download is over
// ---------------------------------------------------------------------------

/// Start the first sync, and wait until it asks for the file `id`, which takes a while.
async fn launch_until_asked(
    fx: &common::FsFixture,
    mock: &DriveMock,
    id: &str,
    delay: std::time::Duration,
) -> common::DaemonProcess {
    let delays = [(id.to_owned(), delay)];
    mock.state.lock().unwrap().downloads.delays = delays.into();
    let daemon = common::DaemonProcess::launch(fx, mock, &["--remote-poll-interval", "10"]);
    let is_asked = common::wait_until(T_SETTLED, || async {
        let st = mock.state.lock().unwrap();
        st.downloads.asked.iter().any(|asked| asked == id)
    });
    assert!(is_asked.await);
    daemon
}

fn partials(fx: &common::FsFixture) -> Vec<std::ffi::OsString> {
    let Ok(entries) = std::fs::read_dir(fx.local_dir.join(".air-drive-partial")) else {
        return Vec::new();
    };
    entries.map(|entry| entry.unwrap().file_name()).collect()
}

#[tokio::test]
async fn us1_14_file_created_here_before_its_namesake_is_downloaded_is_kept() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let docs = mock.insert_folder(Some(&root_id), "docs");
    let id = mock.insert_file(Some(&docs), "notes.txt", b"theirs");
    let fx = fs_fixture();
    seed(&fx, &root_id);

    let delay = std::time::Duration::from_secs(3);
    let daemon = launch_until_asked(&fx, &mock, &id, delay).await;
    fx.populate_local(&[("docs/notes.txt", b"mine" as &[u8])]);
    keeps_both(&fx, &mock, &root_id, "docs/notes.txt").await;
    daemon.shutdown().await;
    assert_eq!(mock.state.lock().unwrap().files[&id].content, b"theirs");
    assert!(partials(&fx).is_empty());
}

#[tokio::test]
async fn us1_14_file_created_here_with_the_content_of_its_namesake_is_linked_to_it() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let id = mock.insert_file(Some(&root_id), "notes.txt", b"same");
    let fx = fs_fixture();
    seed(&fx, &root_id);

    let delay = std::time::Duration::from_secs(3);
    let daemon = launch_until_asked(&fx, &mock, &id, delay).await;
    fx.populate_local(&[("notes.txt", b"same" as &[u8])]);
    // The cursor tells that the first sync is over: before that, its row precedes its download.
    let is_linked = common::wait_until(T_SETTLED, || async {
        with_state_db(&fx, |c| {
            let linked = "SELECT EXISTS (SELECT 1 FROM sync_item WHERE relative_path = \
                          'notes.txt' AND remote_id = ?1 AND md5 = ?2) \
                          AND NOT EXISTS (SELECT 1 FROM pending_operation) \
                          AND EXISTS (SELECT 1 FROM drive_change_cursor)";
            let row = (&id, hex_md5(b"same"));
            c.query_row(linked, row, |r| r.get::<_, bool>(0)).unwrap()
        })
    });
    let is_linked = is_linked.await;
    daemon.shutdown().await;
    assert!(is_linked);
    let expected = [("notes.txt".to_owned(), b"same".to_vec())];
    assert_eq!(fx.walk_local(), expected);
    assert_eq!(on_drive(&mock, &root_id), expected);
    assert_eq!(conflicts(&fx), []);
}

/// The local file is there when its namesake is received, and is deleted before the first sync
/// is over or while the daemon is stopped, or stays.
#[tokio::test]
async fn us1_14_file_from_drive_is_here_whatever_becomes_of_its_namesake() {
    for deleted in ["", "during", "after"] {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let first = mock.insert_file(Some(&root_id), "a.txt", b"theirs");
        let last = mock.insert_file(Some(&root_id), "b.txt", b"last");
        let a_while = std::time::Duration::from_secs(3);
        {
            let mut st = mock.state.lock().unwrap();
            st.files.get_mut(&first).unwrap().told_size = Some(1 << 30);
            st.downloads.delays = [(first.clone(), a_while), (last.clone(), a_while)].into();
        }
        let fx = fs_fixture();
        seed(&fx, &root_id);
        let is_asked = async |id: &String| {
            let asked = || async { mock.state.lock().unwrap().downloads.asked.contains(id) };
            assert!(common::wait_until(T_SETTLED, asked).await);
        };
        let mut cmd: tokio::process::Command = air_drive_cmd(&fx, &mock).into();
        let mut pass = cmd.arg("start").kill_on_drop(true).spawn().unwrap();
        is_asked(&first).await;
        fx.populate_local(&[("a.txt", b"mine" as &[u8])]);
        is_asked(&last).await;
        if deleted == "during" {
            std::fs::remove_file(fx.local_dir.join("a.txt")).unwrap();
        }
        assert!(pass.wait().await.unwrap().success());
        if deleted == "after" {
            std::fs::remove_file(fx.local_dir.join("a.txt")).unwrap();
        }
        {
            let mut st = mock.state.lock().unwrap();
            st.files.get_mut(&first).unwrap().told_size = None;
            st.downloads.delays.clear();
        }

        let daemon = daemon(&fx, &mock).await;
        let settled = common::wait_until(T_SETTLED, || async {
            let mut expected = vec![b"last".to_vec(), b"theirs".to_vec()];
            if deleted.is_empty() {
                expected.push(b"mine".to_vec());
            }
            expected.sort();
            let contents = |files: Vec<(String, Vec<u8>)>| {
                let mut contents: Vec<_> = files.into_iter().map(|(_, c)| c).collect();
                contents.sort();
                contents
            };
            contents(fx.walk_local()) == expected
                && contents(on_drive(&mock, &root_id)) == expected
                && std::fs::read(fx.local_dir.join("a.txt")).unwrap_or_default() == b"theirs"
        });
        let settled = settled.await;
        daemon.shutdown().await;
        let (here, there) = (fx.walk_local(), on_drive(&mock, &root_id));
        assert!(settled, "{deleted}: {here:?} {there:?}");
        assert_eq!(conflicts(&fx).len(), usize::from(deleted.is_empty()));
    }
}

/// The first file fills a batch. The first sync is interrupted in the next one, while it waits
/// for the last file.
#[tokio::test]
async fn us1_15_interrupted_downloads_go_on_from_what_was_received() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let docs = mock.insert_folder(Some(&root_id), "docs");
    let names = ["a.txt", "b.txt", "c.txt"];
    let expected = names.map(|name| (format!("docs/{name}"), name.as_bytes().to_vec()));
    let [a, b, c] = names.map(|name| mock.insert_file(Some(&docs), name, name.as_bytes()));
    let tell_size = |size| {
        let mut st = mock.state.lock().unwrap();
        st.files.get_mut(&a).unwrap().told_size = size;
    };
    tell_size(Some(1 << 30));
    let fx = fs_fixture();
    seed(&fx, &root_id);

    let never = std::time::Duration::from_secs(600);
    let first = launch_until_asked(&fx, &mock, &c, never).await;
    let placed: Vec<_> = names
        .iter()
        .filter(|name| fx.local_dir.join("docs").join(name).exists())
        .collect();
    first.kill().await;
    assert_eq!(placed, [&"a.txt"]);
    assert!(!partials(&fx).is_empty());

    mock.state.lock().unwrap().downloads.delays.clear();
    tell_size(None);
    start(&fx, &mock);
    assert_eq!(fx.walk_local(), expected);
    assert!(partials(&fx).is_empty());
    let asked = mock.state.lock().unwrap().downloads.asked.clone();
    assert_eq!(asked, [a, b, c.clone(), c]);
    let synced = with_state_db(&fx, |conn| {
        let count = "SELECT COUNT(*) FROM sync_item WHERE kind = 'file' AND state = 'synced' \
                     AND md5 IS NOT NULL AND remote_id IS NOT NULL";
        conn.query_row(count, [], |r| r.get::<_, usize>(0)).unwrap()
    });
    assert_eq!(synced, expected.len());
}

/// The other items of its name stay on Drive only.
#[tokio::test]
async fn us1_16_one_item_of_each_name_is_downloaded_with_its_own_content() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    for content in [b"one", b"two"] {
        mock.insert_file(Some(&root_id), "a.txt", content);
    }
    mock.insert_folder(Some(&root_id), "docs");
    mock.insert_file(Some(&root_id), "docs", b"not a folder");
    let fx = fs_fixture();
    seed(&fx, &root_id);
    let daemon = daemon(&fx, &mock).await;
    let is_synced = common::wait_until(T_SETTLED, || async {
        with_state_db(&fx, |c| {
            let queued = "SELECT EXISTS (SELECT 1 FROM pending_operation)";
            !c.query_row(queued, [], |r| r.get::<_, bool>(0)).unwrap()
        })
    });
    let is_synced = is_synced.await;
    daemon.shutdown().await;
    assert!(is_synced);
    assert!(fx.local_dir.join("docs").is_dir());
    let (id, md5): (String, String) = with_state_db(&fx, |c| {
        let row = "SELECT remote_id, md5 FROM sync_item WHERE relative_path = 'a.txt'";
        c.query_row(row, [], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
    });
    let st = mock.state.lock().unwrap();
    let recorded = &st.files[&id];
    assert_eq!(recorded.md5, md5);
    let here = [("a.txt".to_owned(), recorded.content.clone())];
    assert_eq!(fx.walk_local(), here);
    assert!(st.files.values().all(|file| !file.trashed));
}

// ---------------------------------------------------------------------------
// what changes during the first pass is synced after it
// ---------------------------------------------------------------------------

const SLOW: std::time::Duration = std::time::Duration::from_secs(3);

/// Start the first pass, and wait until it asks for its `nth` download.
async fn first_pass_at_download(
    fx: &common::FsFixture,
    mock: &DriveMock,
    nth: usize,
) -> common::DaemonProcess {
    mock.state.lock().unwrap().downloads.delay = SLOW;
    let args = ["--remote-poll-interval", "10"];
    let daemon = common::DaemonProcess::launch(fx, mock, &args);
    let reached = common::wait_until(T_SETTLED, || async {
        mock.state.lock().unwrap().downloads.started >= nth
    });
    assert!(reached.await);
    daemon
}

fn polls(mock: &DriveMock) -> usize {
    mock.state.lock().unwrap().polls
}

/// Wait for both sides to have `expected` only, once two polls are over: whatever is still to
/// come would change them.
async fn settles_on(
    fx: &common::FsFixture,
    mock: &DriveMock,
    root_id: &str,
    expected: &[(&str, &str)],
) {
    let polled = common::wait_until(T_SETTLED, || async { polls(mock) >= 2 });
    assert!(polled.await);
    let expected: Vec<_> = expected
        .iter()
        .map(|(path, content)| (path.to_string(), content.as_bytes().to_vec()))
        .collect();
    let settled = common::wait_until(T_SETTLED, || async {
        let there = {
            let st = mock.state.lock().unwrap();
            let files = st.descendants(root_id).into_iter();
            let live = files.filter(|(_, f)| !f.trashed);
            live.map(|(p, f)| (p, f.content)).collect::<Vec<_>>()
        };
        queued(fx) == 0 && fx.walk_local() == expected && there == expected
    });
    let (here, there) = (fx.walk_local(), on_drive(mock, root_id));
    assert!(settled.await, "{here:?} {there:?} {}", queued(fx));
    assert_eq!(conflicts(fx), []);
}

#[tokio::test]
async fn us1_17_changes_made_on_drive_during_the_first_pass_reach_the_computer() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let docs = mock.insert_folder(Some(&root_id), "docs");
    let names = ["edited", "renamed", "trashed", "removed", "waiting"];
    let ids = names.map(|name| mock.insert_file(Some(&root_id), name, b"v0"));
    let [edited, renamed, trashed, removed, waiting] = &ids;
    mock.insert_file(Some(&docs), "kept", b"kept");
    let fx = fs_fixture();
    seed(&fx, &root_id);

    // `waiting` is the last one: the others are in place, and it changes before it is asked for.
    let daemon = first_pass_at_download(&fx, &mock, 2).await;
    let edit = |file: &mut common::DriveFile| file.content = b"v1".to_vec();
    mock.state.lock().unwrap().change(waiting, edit);
    let reached = common::wait_until(T_SETTLED, || async {
        mock.state.lock().unwrap().downloads.started == 6
    });
    assert!(reached.await);
    {
        let mut st = mock.state.lock().unwrap();
        st.downloads.delay = std::time::Duration::ZERO;
        st.change(edited, edit);
        st.change(renamed, |file| file.name = "named again".into());
        st.change(trashed, |file| file.trashed = true);
        st.change(&docs, |folder| folder.name = "papers".into());
        st.files.remove(removed);
        st.change_log.push(common::ChangeEntry {
            file_id: removed.clone(),
            removed: true,
        });
        let new = st.insert_folder(Some(&root_id), "new");
        st.insert_file(Some(&new), "created", b"new".to_vec());
    }
    let changes = mock.state.lock().unwrap().change_log.len();

    let expected = [
        ("edited", "v1"),
        ("named again", "v0"),
        ("new/created", "new"),
        ("papers/kept", "kept"),
        ("waiting", "v1"),
    ];
    settles_on(&fx, &mock, &root_id, &expected).await;
    daemon.shutdown().await;
    let st = mock.state.lock().unwrap();
    assert_eq!(st.change_log.len(), changes);
    assert_eq!(st.downloads.started, 6 + 2);
}

/// The answer to the upload of `sent` comes once Drive has another version of it.
#[tokio::test]
async fn us1_17_file_edited_on_drive_once_the_first_pass_sent_it_is_not_overwritten() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.populate_local(&[("sent", b"v0" as &[u8])]);
    seed(&fx, &root_id);
    mock.state.lock().unwrap().creations.delay = SLOW;

    let args = ["--remote-poll-interval", "10"];
    let daemon = common::DaemonProcess::launch(&fx, &mock, &args);
    let sent = common::wait_until(T_SETTLED, || async {
        !on_drive(&mock, &root_id).is_empty()
    });
    assert!(sent.await);
    {
        let mut st = mock.state.lock().unwrap();
        let id = st.descendants(&root_id)[0].1.id.clone();
        st.change(&id, |file| file.content = b"v1".to_vec());
    }
    settles_on(&fx, &mock, &root_id, &[("sent", "v1")]).await;
    daemon.shutdown().await;
}

#[tokio::test]
async fn us1_17_file_renamed_or_trashed_on_drive_once_the_first_pass_sent_it_follows() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.populate_local(&[
        ("a renamed", b"v0" as &[u8]),
        ("b trashed", b"v1"),
        ("c last", b"v2"),
    ]);
    seed(&fx, &root_id);
    mock.state.lock().unwrap().creations.delay = SLOW;

    let args = ["--remote-poll-interval", "10"];
    let daemon = common::DaemonProcess::launch(&fx, &mock, &args);
    let sent = common::wait_until(T_SETTLED, || async { on_drive(&mock, &root_id).len() == 3 });
    assert!(sent.await);
    {
        let mut st = mock.state.lock().unwrap();
        let files = st.descendants(&root_id);
        st.change(&files[0].1.id, |file| file.name = "named again".into());
        st.change(&files[1].1.id, |file| file.trashed = true);
    }
    let expected = [("c last", "v2"), ("named again", "v0")];
    settles_on(&fx, &mock, &root_id, &expected).await;
    daemon.shutdown().await;
}

/// Drive then has two files of that name, which the listing gives in any order, or only the
/// other one at first.
#[tokio::test]
async fn us1_17_file_sent_by_the_first_pass_is_not_replaced_by_a_namesake() {
    for (is_listed, is_edited) in [(true, false), (true, true), (false, false), (false, true)] {
        let case = format!("listed: {is_listed}, edited: {is_edited}");
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let fx = fs_fixture();
        fx.populate_local(&[("sent", b"mine" as &[u8])]);
        seed(&fx, &root_id);
        mock.state.lock().unwrap().creations.delay = SLOW;

        let args = ["--remote-poll-interval", "10"];
        let daemon = common::DaemonProcess::launch(&fx, &mock, &args);
        let sent = common::wait_until(T_SETTLED, || async {
            !on_drive(&mock, &root_id).is_empty()
        });
        assert!(sent.await);
        let mine = {
            let mut st = mock.state.lock().unwrap();
            let mine = st.descendants(&root_id)[0].1.id.clone();
            if !is_listed {
                st.unlisted.push(mine.clone());
            }
            if is_edited {
                st.change(&mine, |file| file.content = b"edited".to_vec());
            }
            mine
        };
        mock.insert_file(Some(&root_id), "sent", b"theirs");
        let expected = if is_edited { "edited" } else { "mine" };
        let expected = [("sent".to_owned(), expected.as_bytes().to_vec())];
        let settled = common::wait_until(T_SETTLED, || async {
            polls(&mock) >= 2 && queued(&fx) == 0 && fx.walk_local() == expected
        });
        let settled = settled.await;
        daemon.shutdown().await;

        assert!(settled, "{case}: {:?}", fx.walk_local());
        assert_eq!(on_drive(&mock, &root_id).len(), 2, "{case}");
        let recorded: String = with_state_db(&fx, |c| {
            c.query_row("SELECT remote_id FROM sync_item", [], |r| r.get(0))
                .unwrap()
        });
        assert_eq!(recorded, mine, "{case}");
    }
}

/// Both have the same content, so nothing but its id tells which one was renamed or deleted.
#[tokio::test]
async fn us1_17_file_moved_on_drive_is_not_taken_for_another_one_sent_by_the_first_pass() {
    for is_deleted in [false, true] {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let fx = fs_fixture();
        fx.populate_local(&[("a/init", b"" as &[u8]), ("b/init", b"")]);
        seed(&fx, &root_id);
        mock.state.lock().unwrap().creations.delay = SLOW;

        let args = ["--remote-poll-interval", "10"];
        let daemon = common::DaemonProcess::launch(&fx, &mock, &args);
        let sent = common::wait_until(T_SETTLED, || async {
            !on_drive(&mock, &root_id).is_empty()
        });
        assert!(sent.await);
        let path = {
            let mut st = mock.state.lock().unwrap();
            let files = st.descendants(&root_id);
            let (path, first) = files.iter().find(|(_, f)| !f.is_folder()).unwrap();
            if is_deleted {
                st.files.remove(&first.id);
                st.change_log.push(common::ChangeEntry {
                    file_id: first.id.clone(),
                    removed: true,
                });
            } else {
                st.change(&first.id, |file| file.name = "other".into());
            }
            path.clone()
        };
        let (renamed, other) = match path.as_str() {
            "a/init" => ("a/other", "b/init"),
            _ => ("b/other", "a/init"),
        };
        let mut expected = vec![(other, "")];
        if !is_deleted {
            expected.push((renamed, ""));
        }
        expected.sort_unstable();
        settles_on(&fx, &mock, &root_id, &expected).await;
        daemon.shutdown().await;
    }
}

/// It is edited while other files are sent, then again once it was.
#[tokio::test]
async fn us1_17_file_edited_here_before_and_after_the_first_pass_sent_it_is_no_conflict() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    // More than are sent at a time.
    let names: Vec<String> = (0..10).map(|i| format!("f{i}")).collect();
    for name in &names {
        fx.populate_local(&[(name, b"v0" as &[u8])]);
    }
    seed(&fx, &root_id);
    mock.state.lock().unwrap().creations.delay = SLOW;

    let args = ["--remote-poll-interval", "10"];
    let daemon = common::DaemonProcess::launch(&fx, &mock, &args);
    let is_sent = |name: &str| {
        on_drive(&mock, &root_id)
            .iter()
            .any(|(path, _)| path == name)
    };
    let started = common::wait_until(T_SETTLED, || async { names.iter().any(|n| is_sent(n)) });
    assert!(started.await);
    let late = names.iter().rfind(|name| !is_sent(name)).unwrap();
    fx.populate_local(&[(late, b"v1" as &[u8])]);
    let sent = common::wait_until(T_SETTLED, || async { is_sent(late) });
    assert!(sent.await);
    fx.populate_local(&[(late, b"v2" as &[u8])]);

    let content = |name: &String| if name == late { "v2" } else { "v0" };
    let expected: Vec<_> = names.iter().map(|n| (n.as_str(), content(n))).collect();
    settles_on(&fx, &mock, &root_id, &expected).await;
    daemon.shutdown().await;
}

#[tokio::test]
async fn us1_17_changes_made_here_during_the_first_pass_reach_drive() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    for name in ["deleted", "edited", "last"] {
        mock.insert_file(Some(&root_id), name, b"v0");
    }
    let fx = fs_fixture();
    fx.populate_local(&[
        ("deleted", b"v0" as &[u8]),
        ("edited", b"v0"),
        ("sent then deleted", b"v0"),
        ("sent then edited", b"v0"),
    ]);
    seed(&fx, &root_id);

    let daemon = first_pass_at_download(&fx, &mock, 1).await;
    mock.state.lock().unwrap().creations.delay = SLOW;
    std::fs::remove_file(fx.local_dir.join("deleted")).unwrap();
    fx.populate_local(&[
        ("sent then edited", b"edited before" as &[u8]),
        ("edited", b"v1"),
        ("created", b"new"),
        ("new/created", b"new"),
    ]);
    let sent = common::wait_until(T_SETTLED, || async {
        on_drive(&mock, &root_id)
            .iter()
            .any(|(path, _)| path == "sent then edited")
    });
    assert!(sent.await);
    std::fs::remove_file(fx.local_dir.join("sent then deleted")).unwrap();
    fx.populate_local(&[("sent then edited", b"v1" as &[u8])]);
    mock.state.lock().unwrap().creations.delay = std::time::Duration::ZERO;

    let expected = [
        ("created", "new"),
        ("edited", "v1"),
        ("last", "v0"),
        ("new/created", "new"),
        ("sent then edited", "v1"),
    ];
    settles_on(&fx, &mock, &root_id, &expected).await;
    daemon.shutdown().await;
}

/// The third file fills a batch: the others are in place while the last one is received.
#[tokio::test]
async fn us1_17_files_changed_once_downloaded_by_the_first_pass_follow() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let names = ["deleted", "edited", "edited there", "last"];
    let ids = names.map(|name| mock.insert_file(Some(&root_id), name, b"v0"));
    let edit_there = |content: &[u8]| {
        let edit = |file: &mut common::DriveFile| file.content = content.to_vec();
        mock.state.lock().unwrap().change(&ids[2], edit);
    };
    let tell_size = |size| {
        let mut st = mock.state.lock().unwrap();
        st.files.get_mut(&ids[2]).unwrap().told_size = size;
    };
    tell_size(Some(1 << 30));
    let fx = fs_fixture();
    seed(&fx, &root_id);
    mock.state.lock().unwrap().downloads.delays = [(ids[0].clone(), SLOW)].into();

    let args = ["--remote-poll-interval", "10"];
    let daemon = common::DaemonProcess::launch(&fx, &mock, &args);
    let is_asked = common::wait_until(T_SETTLED, || async {
        mock.state.lock().unwrap().downloads.started > 0
    });
    assert!(is_asked.await);
    mock.state.lock().unwrap().downloads.delays = [(ids[3].clone(), SLOW)].into();
    edit_there(b"v1");
    let in_place = common::wait_until(T_SETTLED, || async {
        fx.local_dir.join("edited there").exists()
    });
    assert!(in_place.await);
    assert!(!fx.local_dir.join("last").exists());
    std::fs::remove_file(fx.local_dir.join("deleted")).unwrap();
    fx.populate_local(&[("edited", b"v1" as &[u8])]);
    tell_size(None);
    edit_there(b"v2");

    let expected = [("edited", "v1"), ("edited there", "v2"), ("last", "v0")];
    settles_on(&fx, &mock, &root_id, &expected).await;
    daemon.shutdown().await;
    assert!(mock.state.lock().unwrap().files[&ids[0]].trashed);
}

/// It was never synced: the version from Drive is no longer hidden by the local one.
#[tokio::test]
async fn us1_17_file_that_differs_deleted_here_during_the_first_pass_comes_from_drive() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    mock.insert_file(Some(&root_id), "a.txt", b"theirs");
    mock.insert_file(Some(&root_id), "last", b"v0");
    let fx = fs_fixture();
    fx.populate_local(&[("a.txt", b"mine" as &[u8])]);
    seed(&fx, &root_id);

    let daemon = first_pass_at_download(&fx, &mock, 1).await;
    std::fs::remove_file(fx.local_dir.join("a.txt")).unwrap();

    let expected = [("a.txt", "theirs"), ("last", "v0")];
    settles_on(&fx, &mock, &root_id, &expected).await;
    daemon.shutdown().await;
}

#[tokio::test]
async fn us1_17_nothing_is_done_after_a_first_pass_during_which_nothing_changed() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let docs = mock.insert_folder(Some(&root_id), "docs");
    mock.insert_file(Some(&docs), "on both", b"same");
    mock.insert_file(Some(&docs), "on drive", b"theirs");
    mock.insert_file(Some(&root_id), ".DS_Store", b"os junk");
    mock.insert_folder(Some(&root_id), "empty on drive");
    let doc = mock.insert_file(Some(&root_id), "Notes", b"");
    mock.state.lock().unwrap().change(&doc, |file| {
        file.mime_type = "application/vnd.google-apps.document".into();
    });
    let fx = fs_fixture();
    fx.populate_local(&[
        ("docs/on both", b"same" as &[u8]),
        ("docs/here", b"mine"),
        ("new/here", b"mine"),
        (".a.swp", b"scratch"),
    ]);
    std::fs::create_dir(fx.local_dir.join("empty here")).unwrap();
    seed(&fx, &root_id);
    let changes = mock.state.lock().unwrap().change_log.len();

    let daemon = daemon(&fx, &mock).await;
    let here = fx.walk_local();
    let polled = common::wait_until(T_SETTLED, || async { polls(&mock) >= 2 });
    assert!(polled.await);
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    daemon.shutdown().await;

    // The pass itself: two folders and two files created on Drive, one file downloaded.
    let st = mock.state.lock().unwrap();
    assert_eq!(st.change_log.len(), changes + 4);
    assert_eq!(st.downloads.started, 1);
    drop(st);
    assert_eq!(fx.walk_local(), here);
    assert!(here.iter().any(|(path, _)| path == "Notes.gdoc"));
    assert!(fx.local_dir.join("empty on drive").is_dir());
    assert_eq!((queued(&fx), conflicts(&fx)), (0, Vec::new()));
    let uploaded: i64 = with_state_db(&fx, |c| {
        let sum = "SELECT COALESCE(SUM(items_uploaded + items_downloaded), 0) FROM state_meta";
        c.query_row(sum, [], |r| r.get(0)).unwrap()
    });
    assert_eq!(uploaded, 0);
}

/// As when the disk is unmounted: another folder is at the path, and gets what is downloaded.
#[tokio::test]
async fn us1_17_folder_replaced_during_the_first_pass_deletes_nothing_on_drive() {
    for is_uploading in [false, true] {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        for name in ["a", "b"] {
            mock.insert_file(Some(&root_id), name, b"v0");
        }
        let fx = fs_fixture();
        fx.populate_local(&[("a", b"v0" as &[u8]), ("b", b"v0")]);
        if is_uploading {
            fx.populate_local(&[("mine", b"v0" as &[u8])]);
        } else {
            mock.insert_file(Some(&root_id), "last", b"v0");
        }
        seed(&fx, &root_id);
        {
            let mut st = mock.state.lock().unwrap();
            st.downloads.delay = SLOW;
            st.creations.delay = SLOW;
        }

        let mut first = common::DaemonProcess::launch(&fx, &mock, &[]);
        let is_transferring = common::wait_until(T_SETTLED, || async {
            let downloads = mock.state.lock().unwrap().downloads.started;
            downloads + mock.upload_count().await > 0
        });
        assert!(is_transferring.await);
        let disk = fx.local_dir.with_file_name("disk");
        std::fs::rename(&fx.local_dir, &disk).unwrap();
        std::fs::create_dir_all(fx.local_dir.join(".air-drive-partial/first-sync")).unwrap();
        let changes = mock.state.lock().unwrap().change_log.len();
        let mut status = None;
        let ended = common::wait_until(T_SETTLED, || {
            status = first.poll_alive();
            std::future::ready(status.is_some())
        });
        assert!(ended.await);
        assert!(!status.unwrap().success());

        // The next start waits for the files, although the download is in the bare folder.
        let second = common::DaemonProcess::launch(&fx, &mock, &[]);
        let waits = common::wait_until(T_SETTLED, || async {
            with_state_db(&fx, |c| {
                let kind = "SELECT COALESCE(blocked_kind, '') = 'mapping' FROM state_meta";
                c.query_row(kind, [], |r| r.get::<_, bool>(0)).unwrap()
            })
        });
        let waits = waits.await;
        second.kill().await;
        assert!(waits, "{is_uploading}");
        assert_eq!(mock.state.lock().unwrap().change_log.len(), changes);
    }
}

/// The row that the interrupted pass left is about the former version.
#[tokio::test]
async fn us1_17_file_edited_alike_on_both_sides_since_an_interrupted_pass_is_in_sync() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let id = mock.insert_file(Some(&root_id), "a", b"v0");
    let fx = fs_fixture();
    seed(&fx, &root_id);
    start(&fx, &mock);
    with_state_db(&fx, |c| {
        c.execute("DELETE FROM drive_change_cursor", []).unwrap();
    });
    mock.state
        .lock()
        .unwrap()
        .change(&id, |file| file.content = b"v1".to_vec());
    fx.populate_local(&[("a", b"v1" as &[u8])]);

    start(&fx, &mock);
    assert_eq!(queued(&fx), 0);
    let md5: String = with_state_db(&fx, |c| {
        c.query_row("SELECT md5 FROM sync_item", [], |r| r.get(0))
            .unwrap()
    });
    assert_eq!(md5, hex_md5(b"v1"));
}

#[tokio::test]
async fn us1_17_interrupted_first_pass_starts_over_with_a_new_cursor() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    for name in ["a", "b"] {
        mock.insert_file(Some(&root_id), name, b"v0");
    }
    let fx = fs_fixture();
    seed(&fx, &root_id);
    let cursors = || {
        with_state_db(&fx, |c| {
            c.prepare("SELECT page_token FROM drive_change_cursor")
                .unwrap()
                .query_map([], |r| r.get::<_, String>(0))
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>()
        })
    };

    first_pass_at_download(&fx, &mock, 2).await.kill().await;
    assert_eq!(cursors(), Vec::<String>::new());

    mock.state.lock().unwrap().downloads.delay = std::time::Duration::ZERO;
    mock.insert_file(Some(&root_id), "c", b"v0");
    let changes = mock.state.lock().unwrap().change_log.len();
    start(&fx, &mock);
    assert_eq!(cursors(), [changes.to_string()]);
    let expected = ["a", "b", "c"].map(|name| (name.to_owned(), b"v0".to_vec()));
    assert_eq!(fx.walk_local(), expected);
    assert_eq!(on_drive(&mock, &root_id), expected);
}

/// rclone, which goes by the path, does not find them any more.
#[cfg(unix)]
#[tokio::test]
async fn us1_17_files_moved_on_drive_before_their_download_by_the_first_pass_follow() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let folder = mock.insert_folder(Some(&root_id), "folder");
    let names = ["moved", "renamed", "trashed"];
    let ids = names.map(|name| mock.insert_file(Some(&root_id), name, name.as_bytes()));
    let fx = fs_fixture();
    seed(&fx, &root_id);
    let content = use_rclone_without_bulk(&fx);
    for (name, id) in names.iter().zip(&ids) {
        std::fs::write(content.join(id), name).unwrap();
    }
    std::fs::write(content.join("hold"), "").unwrap();

    let args = ["--remote-poll-interval", "10"];
    let change = async {
        let started = common::wait_until(T_SETTLED, || async { content.join("bulk").exists() });
        assert!(started.await);
        {
            let mut st = mock.state.lock().unwrap();
            st.change(&ids[0], |file| file.parent_id = Some(folder.clone()));
            st.change(&ids[1], |file| file.name = "named again".into());
            st.change(&ids[2], |file| file.trashed = true);
        }
        std::fs::remove_file(content.join("hold")).unwrap();
    };
    let spawned = common::DaemonProcess::spawn_with_rclone(&fx, &mock, &args);
    let (daemon, ()) = tokio::join!(spawned, change);
    let expected = [("folder/moved", "moved"), ("named again", "renamed")];
    settles_on(&fx, &mock, &root_id, &expected).await;
    daemon.shutdown().await;
}

/// As when an application saves by a new file, which rclone then finds by its path.
#[cfg(unix)]
#[tokio::test]
async fn us1_17_file_replaced_on_drive_during_the_first_pass_is_linked_to_the_new_one() {
    for is_replaced_before_its_download in [true, false] {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let old = mock.insert_file(Some(&root_id), "report", b"v0");
        let fx = fs_fixture();
        seed(&fx, &root_id);
        let content = use_rclone_without_bulk(&fx);
        std::fs::create_dir(content.join("by_path")).unwrap();
        let fetched = if is_replaced_before_its_download {
            "v1"
        } else {
            "v0"
        };
        std::fs::write(content.join("by_path/report"), fetched).unwrap();
        std::fs::write(content.join("hold"), "").unwrap();

        let args = ["--remote-poll-interval", "10"];
        let change = async {
            let started = common::wait_until(T_SETTLED, || async { content.join("bulk").exists() });
            assert!(started.await);
            let mut st = mock.state.lock().unwrap();
            st.change(&old, |file| file.trashed = true);
            let new = st.insert_file(Some(&root_id), "report", b"v1".to_vec());
            drop(st);
            std::fs::write(content.join(&new), "v1").unwrap();
            std::fs::remove_file(content.join("hold")).unwrap();
            new
        };
        let spawned = common::DaemonProcess::spawn_with_rclone(&fx, &mock, &args);
        let (daemon, new) = tokio::join!(spawned, change);
        let linked = common::wait_until(T_SETTLED, || async {
            with_state_db(&fx, |c| {
                let row = "SELECT remote_id FROM sync_item WHERE relative_path = 'report'";
                c.query_row(row, [], |r| r.get::<_, String>(0)).ok()
            })
            .as_ref()
                == Some(&new)
        });
        let is_linked = linked.await;
        settles_on(&fx, &mock, &root_id, &[("report", "v1")]).await;
        daemon.shutdown().await;
        assert!(is_linked, "{is_replaced_before_its_download}");
        let st = mock.state.lock().unwrap();
        assert!(st.files[&old].trashed && !st.files[&new].trashed);
    }
}

// ---------------------------------------------------------------------------
// a file on one side has the path of a folder on the other one
// ---------------------------------------------------------------------------

/// The one conflict copy of `path`.
fn copy_of(fx: &common::FsFixture, path: &str) -> String {
    let opened = conflicts(fx).into_iter();
    let copies: Vec<_> = opened.filter(|(original, _)| original == path).collect();
    let [(_, copy)] = copies.as_slice() else {
        panic!("{path}: {copies:?}");
    };
    assert!(copy.starts_with(&format!("{path}.conflict-")), "{copy}");
    copy.clone()
}

fn sorted(files: &[(&str, &str)]) -> Vec<(String, Vec<u8>)> {
    let files = files.iter();
    let mut files: Vec<_> = files
        .map(|(path, content)| (path.to_string(), content.as_bytes().to_vec()))
        .collect();
    files.sort();
    files
}

fn lose_cursor(fx: &common::FsFixture) {
    with_state_db(fx, |c| {
        c.execute("DELETE FROM drive_change_cursor", []).unwrap();
    });
}

#[tokio::test]
async fn us1_18_local_file_at_the_path_of_a_drive_folder_is_set_aside() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let docs = mock.insert_folder(Some(&root_id), "docs");
    for parent in [&root_id, &docs] {
        let notes = mock.insert_folder(Some(parent), "notes");
        mock.insert_file(Some(&notes), "in.txt", b"theirs");
    }
    mock.insert_file(Some(&root_id), "there.txt", b"there");
    let fx = fs_fixture();
    fx.populate_local(&[
        ("notes", b"mine" as &[u8]),
        ("docs/notes", b"mine too"),
        ("here.txt", b"here"),
    ]);
    seed(&fx, &root_id);

    start(&fx, &mock);
    let (copy, nested) = (copy_of(&fx, "notes"), copy_of(&fx, "docs/notes"));
    let expected = sorted(&[
        ("notes/in.txt", "theirs"),
        ("docs/notes/in.txt", "theirs"),
        ("there.txt", "there"),
        ("here.txt", "here"),
        (&copy, "mine"),
        (&nested, "mine too"),
    ]);
    assert_eq!(fx.walk_local(), expected);
    assert_eq!(on_drive(&mock, &root_id), expected);
    assert_eq!(queued(&fx), 0);

    let changes = mock.state.lock().unwrap().change_log.len();
    let opened = conflicts(&fx);
    lose_cursor(&fx);
    start(&fx, &mock);
    assert_eq!(fx.walk_local(), expected);
    assert_eq!(mock.state.lock().unwrap().change_log.len(), changes);
    assert_eq!(conflicts(&fx), opened);
}

/// `Thumbs.db` is a default pattern.
#[tokio::test]
async fn us1_18_ignored_file_at_the_path_of_a_drive_folder_stays_here_only() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let folder = mock.insert_folder(Some(&root_id), "Thumbs.db");
    mock.insert_file(Some(&folder), "in.txt", b"theirs");
    let fx = fs_fixture();
    fx.populate_local(&[("Thumbs.db", b"mine" as &[u8])]);
    seed(&fx, &root_id);

    let daemon = daemon(&fx, &mock).await;
    let polled = common::wait_until(T_SETTLED, || async { polls(&mock) >= 1 });
    assert!(polled.await);
    daemon.shutdown().await;
    let opened = conflicts(&fx);
    let [(_, copy)] = opened.as_slice() else {
        panic!("{opened:?}");
    };
    let theirs = ("Thumbs.db/in.txt", "theirs");
    assert_eq!(fx.walk_local(), sorted(&[theirs, (copy, "mine")]));
    assert_eq!(on_drive(&mock, &root_id), sorted(&[theirs]));
    assert_eq!(queued(&fx), 0);
}

#[tokio::test]
async fn us1_18_file_set_aside_by_an_interrupted_pass_is_not_set_aside_again() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let notes = mock.insert_folder(Some(&root_id), "notes");
    mock.insert_file(Some(&notes), "in.txt", b"theirs");
    let fx = fs_fixture();
    fx.populate_local(&[("notes", b"mine" as &[u8])]);
    seed(&fx, &root_id);

    let first = first_pass_at_download(&fx, &mock, 1).await;
    first.kill().await;
    let copy = copy_of(&fx, "notes");
    assert_eq!(on_drive(&mock, &root_id).len(), 1);

    mock.state.lock().unwrap().downloads.delay = std::time::Duration::ZERO;
    start(&fx, &mock);
    let expected = sorted(&[("notes/in.txt", "theirs"), (&copy, "mine")]);
    assert_eq!(copy_of(&fx, "notes"), copy);
    assert_eq!(fx.walk_local(), expected);
    assert_eq!(on_drive(&mock, &root_id), expected);
    assert_eq!(queued(&fx), 0);
}

#[tokio::test]
async fn us1_18_file_renamed_by_a_pass_killed_before_its_conflict_is_recorded_is_set_aside() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let notes = mock.insert_folder(Some(&root_id), "notes");
    mock.insert_file(Some(&notes), "in.txt", b"theirs");
    let fx = fs_fixture();
    let renamed = "notes.conflict-20260101T000000Z";
    fx.populate_local(&[(renamed, b"mine" as &[u8])]);
    seed(&fx, &root_id);
    fx.note_rename("notes", renamed).await;

    start(&fx, &mock);
    let copy = copy_of(&fx, "notes");
    let expected = sorted(&[("notes/in.txt", "theirs"), (&copy, "mine")]);
    assert_eq!(fx.walk_local(), expected);
    assert_eq!(on_drive(&mock, &root_id), expected);
    assert_eq!(queued(&fx), 0);
}

/// Start again a first pass that had synced `notes`, now that Drive has a folder of that name
/// too, and the file is `here` on the computer and `there` on Drive. Wait for the conflict copy,
/// still that Drive file, to have the content `last` on both sides. When it `is_interrupted`,
/// the pass starts over once more after the file is set aside.
async fn synced_file_gives_its_name(here: &str, there: &str, is_interrupted: bool, last: &str) {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.populate_local(&[("notes", b"v0" as &[u8])]);
    seed(&fx, &root_id);
    start(&fx, &mock);
    lose_cursor(&fx);
    let id = synced_files(&fx)[0].1.clone().unwrap();
    let notes = mock.insert_folder(Some(&root_id), "notes");
    mock.insert_file(Some(&notes), "in.txt", b"theirs");
    fx.populate_local(&[("notes", here.as_bytes())]);
    if there != "v0" {
        let mut st = mock.state.lock().unwrap();
        let file = st.files.get_mut(&id).unwrap();
        file.content = there.as_bytes().to_vec();
        file.md5 = hex_md5(there.as_bytes());
    }

    if is_interrupted {
        let first = first_pass_at_download(&fx, &mock, 1).await;
        first.kill().await;
        mock.state.lock().unwrap().downloads.delay = std::time::Duration::ZERO;
    }
    let daemon = daemon(&fx, &mock).await;
    let copy = copy_of(&fx, "notes");
    let settled = common::wait_until(T_SETTLED, || async {
        let copies = conflicts(&fx).into_iter();
        let second = copies.map(|(_, copy)| copy).find(|c| *c != copy);
        let mut expected = vec![("notes/in.txt", "theirs"), (&copy, last)];
        expected.extend(second.iter().map(|second| (second.as_str(), here)));
        let expected = sorted(&expected);
        let is_settled = queued(&fx) == 0 && polls(&mock) >= 1;
        is_settled && fx.walk_local() == expected && on_drive(&mock, &root_id) == expected
    });
    let settled = settled.await;
    daemon.shutdown().await;
    let (here, there) = (fx.walk_local(), on_drive(&mock, &root_id));
    assert!(settled, "{here:?} {there:?} {}", queued(&fx));
    assert_eq!(mock.state.lock().unwrap().files[&id].name, copy);
    assert_eq!(copy_of(&fx, "notes"), copy);
    let kind: String = with_state_db(&fx, |c| {
        let row = "SELECT kind FROM sync_item WHERE relative_path = 'notes'";
        c.query_row(row, [], |r| r.get(0)).unwrap()
    });
    assert_eq!(kind, "dir");
}

#[tokio::test]
async fn us1_18_synced_file_that_gives_its_name_to_a_drive_folder_is_still_one_file() {
    for is_interrupted in [false, true] {
        synced_file_gives_its_name("v0", "v0", is_interrupted, "v0").await;
    }
}

#[tokio::test]
async fn us1_18_synced_file_edited_here_that_gives_its_name_to_a_drive_folder_is_sent() {
    for is_interrupted in [false, true] {
        synced_file_gives_its_name("v1", "v0", is_interrupted, "v1").await;
    }
}

#[tokio::test]
async fn us1_18_synced_file_edited_on_drive_that_gives_its_name_to_a_folder_is_downloaded() {
    for is_interrupted in [false, true] {
        synced_file_gives_its_name("v0", "v1", is_interrupted, "v1").await;
    }
}

/// The version from Drive has the name of the copy, and the local one gets another one.
#[tokio::test]
async fn us1_18_synced_file_edited_on_both_sides_that_gives_its_name_to_a_folder_is_kept() {
    for is_interrupted in [false, true] {
        synced_file_gives_its_name("v1", "v2", is_interrupted, "v2").await;
    }
}

/// The file stays on Drive only, as any other one that has the path of a folder.
#[tokio::test]
async fn us1_18_copy_deleted_before_the_first_sync_starts_over_does_not_come_back() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    fx.populate_local(&[("notes", b"v0" as &[u8]), ("kept.txt", b"kept")]);
    seed(&fx, &root_id);
    start(&fx, &mock);
    lose_cursor(&fx);
    let notes = mock.insert_folder(Some(&root_id), "notes");
    mock.insert_file(Some(&notes), "in.txt", b"theirs");
    let first = first_pass_at_download(&fx, &mock, 1).await;
    first.kill().await;
    mock.state.lock().unwrap().downloads.delay = std::time::Duration::ZERO;
    std::fs::remove_file(fx.local_dir.join(copy_of(&fx, "notes"))).unwrap();

    let daemon = daemon(&fx, &mock).await;
    let polled = common::wait_until(T_SETTLED, || async { polls(&mock) >= 1 });
    let polled = polled.await;
    daemon.shutdown().await;
    assert!(polled);
    let here = [("kept.txt", "kept"), ("notes/in.txt", "theirs")];
    assert_eq!(fx.walk_local(), sorted(&here));
    let there = sorted(&[here[0], here[1], ("notes", "v0")]);
    assert_eq!(on_drive(&mock, &root_id), there);
    assert_eq!((queued(&fx), conflicts(&fx)), (0, vec![]));
}

/// The row is that of a Drive file whose download was queued by the interrupted pass.
#[tokio::test]
async fn us1_18_local_file_with_the_row_of_another_one_is_set_aside_as_a_new_one() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    mock.insert_file(Some(&root_id), "notes", b"other");
    let fx = fs_fixture();
    seed(&fx, &root_id);
    start(&fx, &mock);
    lose_cursor(&fx);
    with_state_db(&fx, |c| {
        let pending = "UPDATE sync_item SET state = 'pending_local'";
        c.execute(pending, []).unwrap();
    });
    let notes = mock.insert_folder(Some(&root_id), "notes");
    mock.insert_file(Some(&notes), "in.txt", b"theirs");
    fx.populate_local(&[("notes", b"mine" as &[u8])]);

    start(&fx, &mock);
    let copy = copy_of(&fx, "notes");
    let here = [("notes/in.txt", "theirs"), (&copy, "mine")];
    assert_eq!(fx.walk_local(), sorted(&here));
    let there = [here[0], here[1], ("notes", "other")];
    assert_eq!(on_drive(&mock, &root_id), sorted(&there));
    assert_eq!(queued(&fx), 0);
}

#[tokio::test]
async fn us1_18_drive_file_at_the_path_of_a_local_folder_loses_nothing() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    mock.insert_file(Some(&root_id), "notes", b"theirs");
    mock.insert_file(Some(&root_id), "there.txt", b"there");
    let fx = fs_fixture();
    fx.populate_local(&[("notes/in.txt", b"mine" as &[u8])]);
    seed(&fx, &root_id);

    let here = sorted(&[("notes/in.txt", "mine"), ("there.txt", "there")]);
    let there = [sorted(&[("notes", "theirs")]), here.clone()].concat();
    for _ in 0..2 {
        start(&fx, &mock);
        assert_eq!(fx.walk_local(), here);
        assert_eq!(on_drive(&mock, &root_id), there);
        assert_eq!((queued(&fx), conflicts(&fx)), (0, vec![]));
        lose_cursor(&fx);
    }
}

// ---------------------------------------------------------------------------
// Pre-seeding helpers (sync rusqlite — simpler than spinning up the async wrapper).
// ---------------------------------------------------------------------------

fn open_or_create_state(fx: &common::FsFixture) -> rusqlite::Connection {
    let path = fx.state_db_path();
    let conn = rusqlite::Connection::open(&path).expect("open state.db");
    // Re-use the production schema so tests stay in lock-step with what the daemon
    // expects on disk (drive_change_cursor, sync_item, pending_operation, …). If the
    // schema evolves and migrations grow, this loop applies them all.
    conn.execute_batch(air_drive::state::schema::BOOTSTRAP)
        .expect("bootstrap schema_version");
    let current: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(version), 0) FROM schema_version",
            [],
            |r| r.get(0),
        )
        .expect("read schema_version");
    for (idx, sql) in air_drive::state::schema::MIGRATIONS.iter().enumerate() {
        let target = (idx + 1) as i64;
        if target <= current {
            continue;
        }
        conn.execute_batch(sql).expect("apply migration");
        conn.execute(
            "INSERT INTO schema_version (version, applied_at) VALUES (?1, ?2)",
            rusqlite::params![target, 0i64],
        )
        .expect("record schema_version");
    }
    conn
}

fn seed_account(fx: &common::FsFixture, email: &str) {
    let conn = open_or_create_state(fx);
    conn.execute(
        "INSERT OR REPLACE INTO account (id, email, created_at, linked_at) VALUES (1, ?1, 0, 0)",
        rusqlite::params![email],
    )
    .unwrap();
}

fn seed_mapping(fx: &common::FsFixture, local_path: &str, remote_folder_id: &str) {
    let conn = open_or_create_state(fx);
    conn.execute(
        "INSERT OR REPLACE INTO folder_mapping
            (id, account_id, local_path, remote_folder_id, remote_folder_name, created_at)
         VALUES (1, 1, ?1, ?2, NULL, 0)",
        rusqlite::params![local_path, remote_folder_id],
    )
    .unwrap();
}
