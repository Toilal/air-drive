//! Integration tests for what happens to the local copy of something deleted on
//! Drive: it goes to the desktop trash, and nothing about that move reaches Drive.
//!
//! Every test starts from an already converged state, seeded in `state.db`, and a
//! desktop trash of its own (`FsFixture::data_home`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::path::{Path, PathBuf};
use std::time::Duration;

use common::{
    ChangeEntry, DaemonProcess, DriveMock, FsFixture, air_drive_cmd, fs_fixture, hex_md5,
    wait_until, with_state_db,
};

const TIMEOUT: Duration = Duration::from_secs(30);

/// Longer than a move out of the tree takes to be reported (1 s), debounced and
/// executed.
const SETTLE: Duration = Duration::from_secs(3);

struct Env {
    mock: DriveMock,
    fx: FsFixture,
    root_id: String,
}

impl Env {
    async fn new() -> Self {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let fx = fs_fixture();
        fx.write_default_config();
        fx.write_token_file();
        air_drive::state::Db::open(&fx.state_db_path())
            .await
            .unwrap();
        let conn = rusqlite::Connection::open(fx.state_db_path()).unwrap();
        conn.execute_batch(
            "INSERT INTO account (id, email, created_at, linked_at)
             VALUES (1, 'alice@example.com', 0, 0);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO folder_mapping (id, account_id, local_path, remote_folder_id, created_at)
             VALUES (1, 1, ?1, ?2, 0)",
            rusqlite::params![fx.local_dir.to_string_lossy(), root_id],
        )
        .unwrap();
        conn.execute_batch(
            "INSERT INTO drive_change_cursor (mapping_id, page_token, updated_at)
             VALUES (1, '0', 0);",
        )
        .unwrap();
        Self { mock, fx, root_id }
    }

    /// A folder known on both sides, returning its Drive id.
    fn synced_dir(&self, parent: Option<&str>, rel: &str) -> String {
        let name = rel.rsplit('/').next().unwrap();
        let id = self
            .mock
            .insert_folder(Some(parent.unwrap_or(&self.root_id)), name);
        std::fs::create_dir_all(self.local(rel)).unwrap();
        self.insert_row(rel, "dir", &id, None);
        id
    }

    /// A file known on both sides, returning its Drive id.
    fn synced_file(&self, parent: Option<&str>, rel: &str, content: &[u8]) -> String {
        let name = rel.rsplit('/').next().unwrap();
        let id = self
            .mock
            .insert_file(Some(parent.unwrap_or(&self.root_id)), name, content);
        std::fs::write(self.local(rel), content).unwrap();
        self.insert_row(rel, "file", &id, Some(content));
        id
    }

    /// Both sides already agree on the item, so Drive has nothing to report on it.
    fn insert_row(&self, rel: &str, kind: &str, id: &str, content: Option<&[u8]>) {
        self.mock.state.lock().unwrap().change_log.clear();
        rusqlite::Connection::open(self.fx.state_db_path())
            .unwrap()
            .execute(
                "INSERT INTO sync_item
                    (mapping_id, relative_path, kind, remote_id, size, md5, last_synced_at, state)
                 VALUES (1, ?1, ?2, ?3, ?4, ?5, 1, 'synced')",
                rusqlite::params![
                    rel,
                    kind,
                    id,
                    content.map(|c| c.len() as i64),
                    content.map(hex_md5)
                ],
            )
            .unwrap();
    }

    fn local(&self, rel: &str) -> PathBuf {
        self.fx.local_dir.join(rel)
    }

    fn use_permanent_mode(&self) {
        let config = self.fx.config_dir.join("config.toml");
        let mut toml = std::fs::read_to_string(&config).unwrap();
        toml.push_str("\n[sync]\nlocal_deletes = \"permanent\"\n");
        std::fs::write(&config, toml).unwrap();
    }

    async fn start(&self) -> DaemonProcess {
        DaemonProcess::spawn(&self.fx, &self.mock, &["--remote-poll-interval", "10"]).await
    }

    /// Flag items as trashed on Drive (or restored), reported in this order.
    fn set_trashed(&self, ids: &[&str], trashed: bool) {
        let mut st = self.mock.state.lock().unwrap();
        for id in ids {
            st.files.get_mut(*id).unwrap().trashed = trashed;
            st.change_log.push(ChangeEntry {
                file_id: (*id).to_owned(),
                removed: false,
            });
        }
    }

    fn delete_for_good(&self, id: &str) {
        let mut st = self.mock.state.lock().unwrap();
        st.files.remove(id);
        st.change_log.push(ChangeEntry {
            file_id: id.to_owned(),
            removed: true,
        });
    }

    fn is_trashed_on_drive(&self, id: &str) -> bool {
        self.mock.state.lock().unwrap().files[id].trashed
    }

    /// `(name, trashed)` of everything on Drive but the root, sorted.
    fn drive(&self) -> Vec<(String, bool)> {
        let st = self.mock.state.lock().unwrap();
        let mut out: Vec<_> = st
            .files
            .iter()
            .filter(|(id, _)| **id != self.root_id)
            .map(|(_, f)| (f.name.clone(), f.trashed))
            .collect();
        out.sort();
        out
    }

    fn trash(&self) -> PathBuf {
        self.fx.data_home.join("Trash")
    }

    /// `(name in the trash, original path)` of every entry, sorted.
    fn trash_entries(&self) -> Vec<(String, PathBuf)> {
        let Ok(infos) = std::fs::read_dir(self.trash().join("info")) else {
            return Vec::new();
        };
        let mut out: Vec<_> = infos
            .map(|e| {
                let path = e.unwrap().path();
                let info = std::fs::read_to_string(&path).unwrap();
                let original = info.lines().find_map(|l| l.strip_prefix("Path=")).unwrap();
                let name = path.file_stem().unwrap().to_str().unwrap().to_owned();
                (name, PathBuf::from(original))
            })
            .collect();
        out.sort();
        out
    }

    fn in_trash(&self, rel: &str) -> PathBuf {
        self.trash().join("files").join(rel)
    }

    fn real(&self, rel: &str) -> PathBuf {
        std::fs::canonicalize(&self.fx.local_dir).unwrap().join(rel)
    }

    /// `relative_path` of every row, with whether it is a tombstone, sorted.
    fn rows(&self) -> Vec<(String, bool)> {
        with_state_db(&self.fx, |conn| {
            conn.prepare(
                "SELECT relative_path, trashed_at IS NOT NULL FROM sync_item
                 ORDER BY relative_path",
            )
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
        })
    }

    fn pending_deletes(&self) -> i64 {
        let out = air_drive_cmd(&self.fx, &self.mock)
            .args(["status", "--json"])
            .output()
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|e| panic!("{e}: {}", String::from_utf8_lossy(&out.stderr)));
        json["pending"]["deletes"].as_i64().unwrap()
    }
}

async fn wait_gone(path: &Path) {
    assert!(
        wait_until(TIMEOUT, || async { !path.exists() }).await,
        "{} should be gone",
        path.display()
    );
}

async fn wait_content(path: &Path, content: &[u8]) {
    assert!(
        wait_until(TIMEOUT, || async {
            std::fs::read(path).is_ok_and(|c| c == content)
        })
        .await,
        "{} should be there",
        path.display()
    );
}

#[tokio::test]
async fn trashed_file_goes_to_the_desktop_trash_and_comes_back_on_restore() {
    let env = Env::new().await;
    let id = env.synced_file(None, "doc.txt", b"content");
    let daemon = env.start().await;

    env.set_trashed(&[&id], true);
    wait_gone(&env.local("doc.txt")).await;
    tokio::time::sleep(SETTLE).await;
    assert_eq!(std::fs::read(env.in_trash("doc.txt")).unwrap(), b"content");
    assert_eq!(
        env.trash_entries(),
        [("doc.txt".to_owned(), env.real("doc.txt"))]
    );
    assert_eq!(env.rows(), [("doc.txt".to_owned(), true)]);

    env.set_trashed(&[&id], false);
    wait_content(&env.local("doc.txt"), b"content").await;
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    assert_eq!(env.drive(), [("doc.txt".to_owned(), false)]);
    assert_eq!(env.rows(), [("doc.txt".to_owned(), false)]);
}

#[tokio::test]
async fn permanently_deleted_file_goes_to_the_desktop_trash() {
    let env = Env::new().await;
    let id = env.synced_file(None, "doc.txt", b"content");
    let daemon = env.start().await;

    env.delete_for_good(&id);
    wait_gone(&env.local("doc.txt")).await;
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    assert_eq!(std::fs::read(env.in_trash("doc.txt")).unwrap(), b"content");
    assert!(env.rows().is_empty());
    assert!(env.drive().is_empty());
}

/// Both sides changed while the daemon was stopped, so the local edit is not
/// uploaded; then the file was trashed on Drive.
#[tokio::test]
async fn unsynced_edits_are_in_the_desktop_trash() {
    let env = Env::new().await;
    let id = env.synced_file(None, "doc.txt", b"synced");
    std::fs::write(env.local("doc.txt"), b"local edits").unwrap();
    {
        let mut st = env.mock.state.lock().unwrap();
        let remote = st.files.get_mut(&id).unwrap();
        remote.content = b"remote edits".to_vec();
        remote.md5 = hex_md5(&remote.content);
    }
    env.set_trashed(&[&id], true);

    let daemon = env.start().await;
    wait_gone(&env.local("doc.txt")).await;
    daemon.shutdown().await;
    assert_eq!(
        std::fs::read(env.in_trash("doc.txt")).unwrap(),
        b"local edits"
    );
    assert_eq!(
        env.mock.state.lock().unwrap().files[&id].content,
        b"remote edits"
    );
}

/// Drive reports the child before its folder. `unreported.txt` is a child Drive
/// says nothing about: were the daemon to send a deletion for it, it would show.
#[tokio::test]
async fn trashed_folder_is_one_entry_and_comes_back_on_restore() {
    let env = Env::new().await;
    let dir = env.synced_dir(None, "docs");
    let sub = env.synced_dir(Some(&dir), "docs/sub");
    let child = env.synced_file(Some(&sub), "docs/sub/a.txt", b"aaa");
    let unreported = env.synced_file(Some(&dir), "docs/unreported.txt", b"bbb");
    std::fs::write(env.local("docs/.DS_Store"), b"ignored").unwrap();
    let daemon = env.start().await;

    env.set_trashed(&[&child, &sub, &dir], true);
    wait_gone(&env.local("docs")).await;
    tokio::time::sleep(SETTLE).await;
    assert_eq!(env.trash_entries(), [("docs".to_owned(), env.real("docs"))]);
    assert_eq!(
        std::fs::read(env.in_trash("docs/sub/a.txt")).unwrap(),
        b"aaa"
    );
    assert_eq!(
        std::fs::read(env.in_trash("docs/.DS_Store")).unwrap(),
        b"ignored"
    );
    let tombstones = [
        ("docs/sub/a.txt".to_owned(), true),
        ("docs/unreported.txt".to_owned(), true),
    ];
    assert_eq!(env.rows(), tombstones);
    assert!(!env.is_trashed_on_drive(&unreported));
    daemon.shutdown().await;

    let daemon = env.start().await;
    tokio::time::sleep(SETTLE).await;
    assert!(!env.is_trashed_on_drive(&unreported), "after a restart");
    assert_eq!(env.rows(), tombstones);

    env.set_trashed(&[&dir, &sub, &child, &unreported], false);
    wait_content(&env.local("docs/sub/a.txt"), b"aaa").await;
    wait_content(&env.local("docs/unreported.txt"), b"bbb").await;
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    assert_eq!(
        env.drive(),
        ["a.txt", "docs", "sub", "unreported.txt"].map(|n| (n.to_owned(), false))
    );
    assert_eq!(
        env.rows(),
        ["docs", "docs/sub", "docs/sub/a.txt", "docs/unreported.txt"]
            .map(|p| (p.to_owned(), false))
    );
}

/// A tombstone holds a path for its own Drive file only.
#[tokio::test]
async fn a_new_folder_can_take_the_name_of_a_trashed_one() {
    let env = Env::new().await;
    let old = env.synced_dir(None, "docs");
    env.synced_file(Some(&old), "docs/a.txt", b"old");
    env.synced_file(Some(&old), "docs/b", b"a file, then a folder");
    let daemon = env.start().await;
    env.set_trashed(&[&old], true);
    wait_gone(&env.local("docs")).await;

    let new = env.mock.insert_folder(Some(&env.root_id), "docs");
    let new_a = env.mock.insert_file(Some(&new), "a.txt", b"new");
    env.mock.insert_folder(Some(&new), "b");
    wait_content(&env.local("docs/a.txt"), b"new").await;
    assert!(wait_until(TIMEOUT, || async { env.local("docs/b").is_dir() }).await);
    tokio::time::sleep(SETTLE).await;

    std::fs::write(env.local("docs/a.txt"), b"edited").unwrap();
    let reached = wait_until(TIMEOUT, || async {
        env.mock.state.lock().unwrap().files[&new_a].content == b"edited"
    });
    assert!(reached.await, "the row should be linked to the new file");
    daemon.shutdown().await;
}

#[tokio::test]
async fn a_folder_restored_under_another_name_comes_back_there() {
    let env = Env::new().await;
    let dir = env.synced_dir(None, "docs");
    let child = env.synced_file(Some(&dir), "docs/a.txt", b"aaa");
    let daemon = env.start().await;
    env.set_trashed(&[&dir, &child], true);
    wait_gone(&env.local("docs")).await;

    env.mock
        .state
        .lock()
        .unwrap()
        .files
        .get_mut(&dir)
        .unwrap()
        .name = "archive".to_owned();
    env.set_trashed(&[&dir, &child], false);
    wait_content(&env.local("archive/a.txt"), b"aaa").await;
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    assert!(!env.local("docs").exists());
    assert_eq!(
        env.drive(),
        ["a.txt", "archive"].map(|n| (n.to_owned(), false))
    );
    assert_eq!(
        env.rows(),
        ["archive", "archive/a.txt"].map(|p| (p.to_owned(), false))
    );
}

/// Its write was still being retried when the doc was trashed.
#[tokio::test]
async fn the_shortcut_of_a_trashed_doc_is_not_written_again() {
    let env = Env::new().await;
    env.insert_row("Notes.gdoc", "file", "doc", None);
    with_state_db(&env.fx, |conn| {
        conn.execute_batch(
            r#"UPDATE sync_item SET state = 'skipped', trashed_at = unixepoch();
             INSERT INTO pending_operation
                (sync_item_id, op, payload, attempts, next_attempt_at, enqueued_at)
             SELECT id, 'write_shortcut',
                '{"content": "{}"}',
                1, 0, 0 FROM sync_item;"#,
        )
        .unwrap();
    });
    let daemon = env.start().await;
    let done = wait_until(TIMEOUT, || async {
        with_state_db(&env.fx, |conn| {
            conn.query_row("SELECT COUNT(*) FROM pending_operation", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
                == 0
        })
    });
    assert!(done.await, "the write should be settled");
    daemon.shutdown().await;
    assert!(!env.local("Notes.gdoc").exists());
}

/// Within one poll, in both orders: what Drive moved out of the folder is kept.
#[tokio::test]
async fn a_file_moved_out_of_a_trashed_folder_stays() {
    let env = Env::new().await;
    let dir = env.synced_dir(None, "d");
    let deleted = env.synced_file(Some(&dir), "d/x.txt", b"x");
    let before = env.synced_file(Some(&dir), "d/before.txt", b"before");
    let after = env.synced_file(Some(&dir), "d/after.txt", b"after");
    let daemon = env.start().await;

    {
        let mut st = env.mock.state.lock().unwrap();
        for (id, trashed) in [
            (&deleted, true),
            (&before, false),
            (&dir, true),
            (&after, false),
        ] {
            let file = st.files.get_mut(id).unwrap();
            file.trashed = trashed;
            if !trashed {
                file.parent_id = Some(env.root_id.clone());
            }
            st.change_log.push(ChangeEntry {
                file_id: id.clone(),
                removed: false,
            });
        }
    }
    wait_gone(&env.local("d")).await;
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    for (name, content) in [("before.txt", "before"), ("after.txt", "after")] {
        let kept = std::fs::read(env.local(name)).unwrap_or_default();
        assert_eq!(kept, content.as_bytes(), "{name}");
    }
    assert_eq!(env.trash_entries(), [("d".to_owned(), env.real("d"))]);
    assert_eq!(
        env.rows(),
        [
            ("after.txt", false),
            ("before.txt", false),
            ("d/x.txt", true)
        ]
        .map(|(p, t)| (p.to_owned(), t))
    );
}

#[tokio::test]
async fn another_folder_can_be_renamed_to_the_name_of_a_trashed_one() {
    let env = Env::new().await;
    let old = env.synced_dir(None, "docs");
    let old_a = env.synced_file(Some(&old), "docs/a.txt", b"old");
    let new = env.synced_dir(None, "docs-new");
    let new_a = env.synced_file(Some(&new), "docs-new/a.txt", b"new");
    let daemon = env.start().await;
    env.set_trashed(&[&old_a, &old], true);
    wait_gone(&env.local("docs")).await;

    {
        let mut st = env.mock.state.lock().unwrap();
        st.files.get_mut(&new).unwrap().name = "docs".to_owned();
        st.change_log.push(ChangeEntry {
            file_id: new.clone(),
            removed: false,
        });
    }
    wait_content(&env.local("docs/a.txt"), b"new").await;
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    assert_eq!(
        env.drive(),
        [
            ("a.txt", false),
            ("a.txt", true),
            ("docs", false),
            ("docs", true)
        ]
        .map(|(n, t)| (n.to_owned(), t))
    );
    with_state_db(&env.fx, |conn| {
        let linked: String = conn
            .query_row(
                "SELECT remote_id FROM sync_item WHERE relative_path = 'docs/a.txt'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(linked, new_a);
    });
}

#[tokio::test]
async fn permanently_deleted_folder_leaves_no_row_behind() {
    let env = Env::new().await;
    let dir = env.synced_dir(None, "docs");
    let unreported = env.synced_file(Some(&dir), "docs/a.txt", b"aaa");
    let daemon = env.start().await;

    env.delete_for_good(&dir);
    wait_gone(&env.local("docs")).await;
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    assert_eq!(std::fs::read(env.in_trash("docs/a.txt")).unwrap(), b"aaa");
    assert!(env.rows().is_empty());

    let daemon = env.start().await;
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    assert!(!env.is_trashed_on_drive(&unreported));
}

#[tokio::test]
async fn file_restored_from_the_desktop_trash_is_uploaded_as_new() {
    let env = Env::new().await;
    let id = env.synced_file(None, "doc.txt", b"content");
    let daemon = env.start().await;
    env.set_trashed(&[&id], true);
    wait_gone(&env.local("doc.txt")).await;

    // At once: the event of the daemon's own move is still to come.
    std::fs::rename(env.in_trash("doc.txt"), env.local("doc.txt")).unwrap();

    let expected = [("doc.txt".to_owned(), false), ("doc.txt".to_owned(), true)];
    assert!(wait_until(TIMEOUT, || async { env.drive() == expected }).await);
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    assert_eq!(env.drive(), expected);
    assert!(env.is_trashed_on_drive(&id), "the old file stays trashed");
    assert_eq!(std::fs::read(env.local("doc.txt")).unwrap(), b"content");
}

#[tokio::test]
async fn same_name_in_two_folders_keeps_both() {
    let env = Env::new().await;
    let (a, b) = (env.synced_dir(None, "a"), env.synced_dir(None, "b"));
    let in_a = env.synced_file(Some(&a), "a/doc.txt", b"from a");
    let in_b = env.synced_file(Some(&b), "b/doc.txt", b"from b");
    let daemon = env.start().await;

    env.set_trashed(&[&in_a, &in_b], true);
    wait_gone(&env.local("a/doc.txt")).await;
    wait_gone(&env.local("b/doc.txt")).await;
    daemon.shutdown().await;

    let mut kept: Vec<_> = env
        .trash_entries()
        .into_iter()
        .map(|(name, original)| (original, std::fs::read(env.in_trash(&name)).unwrap()))
        .collect();
    kept.sort();
    assert_eq!(
        kept,
        [
            (env.real("a/doc.txt"), b"from a".to_vec()),
            (env.real("b/doc.txt"), b"from b".to_vec()),
        ]
    );
}

/// The file stays while the trash cannot be used, and a restore on Drive cancels
/// the deletion that was being retried.
#[tokio::test]
async fn unusable_trash_keeps_the_file_and_a_pending_deletion() {
    let env = Env::new().await;
    let id = env.synced_file(None, "doc.txt", b"content");
    std::fs::create_dir_all(&env.fx.data_home).unwrap();
    std::fs::write(env.trash(), b"not a directory").unwrap();
    let daemon = env.start().await;

    env.set_trashed(&[&id], true);
    let failed = wait_until(TIMEOUT, || async {
        with_state_db(&env.fx, |conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM pending_operation
                 WHERE attempts > 1 AND last_error LIKE '%desktop trash%'",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
                == 1
        })
    })
    .await;
    assert!(failed, "the move should have failed and been retried");
    assert_eq!(std::fs::read(env.local("doc.txt")).unwrap(), b"content");
    assert_eq!(env.pending_deletes(), 1);

    env.set_trashed(&[&id], false);
    assert!(wait_until(TIMEOUT, || async { env.pending_deletes() == 0 }).await);
    std::fs::remove_file(env.trash()).unwrap();
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    assert_eq!(std::fs::read(env.local("doc.txt")).unwrap(), b"content");
    assert_eq!(env.rows(), [("doc.txt".to_owned(), false)]);
}

#[tokio::test]
async fn permanent_mode_erases_without_using_the_trash() {
    let env = Env::new().await;
    env.use_permanent_mode();
    let file = env.synced_file(None, "doc.txt", b"content");
    let dir = env.synced_dir(None, "docs");
    let unreported = env.synced_file(Some(&dir), "docs/a.txt", b"aaa");
    let daemon = env.start().await;

    env.set_trashed(&[&file, &dir], true);
    wait_gone(&env.local("doc.txt")).await;
    wait_gone(&env.local("docs")).await;
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    assert!(!env.trash().exists());
    assert!(!env.is_trashed_on_drive(&unreported));
    assert_eq!(
        env.rows(),
        ["doc.txt", "docs/a.txt"].map(|p| (p.to_owned(), true))
    );
}

/// `docs/locked` cannot be emptied, so the removal erases a part of `docs` only.
#[tokio::test]
async fn a_folder_erased_half_way_comes_back_whole_on_restore() {
    use std::os::unix::fs::PermissionsExt;
    let env = Env::new().await;
    env.use_permanent_mode();
    let dir = env.synced_dir(None, "docs");
    let locked = env.synced_dir(Some(&dir), "docs/locked");
    let names = ["docs/a", "docs/b", "docs/c", "docs/d", "docs/e", "docs/z"];
    let mut ids: Vec<_> = names
        .iter()
        .map(|n| env.synced_file(Some(&dir), n, n.as_bytes()))
        .collect();
    ids.push(env.synced_file(Some(&locked), "docs/locked/f", b"f"));
    let set_mode = |mode| {
        let permissions = std::fs::Permissions::from_mode(mode);
        std::fs::set_permissions(env.local("docs/locked"), permissions).unwrap();
    };
    set_mode(0o555);
    let daemon = env.start().await;

    env.set_trashed(&[&dir], true);
    let tried = wait_until(TIMEOUT, || async {
        with_state_db(&env.fx, |conn| {
            conn.query_row("SELECT MAX(attempts) FROM pending_operation", [], |r| {
                r.get::<_, Option<i64>>(0)
            })
            .unwrap()
                > Some(0)
        })
    });
    assert!(tried.await, "the removal should have failed");
    let mut all: Vec<&str> = vec![&dir, &locked];
    all.extend(ids.iter().map(String::as_str));
    env.set_trashed(&all, false);
    for name in names {
        wait_content(&env.local(name), name.as_bytes()).await;
    }
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    set_mode(0o755);
    assert!(env.drive().iter().all(|(_, trashed)| !trashed));
    assert!(env.rows().iter().all(|(_, tombstone)| !tombstone));
}

/// The synced folder holds both the daemon's trash and the one a file manager uses
/// at the top of a filesystem.
#[tokio::test]
async fn a_trash_inside_the_synced_folder_is_not_synced() {
    let mut env = Env::new().await;
    env.fx.data_home = env.local(".local-data");
    let by_daemon = env.synced_file(None, "by-daemon.txt", b"one");
    let by_user = env.synced_file(None, "by-user.txt", b"two");
    let daemon = env.start().await;

    let volume_trash = env.local(".Trash-1000/files");
    std::fs::create_dir_all(&volume_trash).unwrap();
    std::fs::rename(env.local("by-user.txt"), volume_trash.join("by-user.txt")).unwrap();
    env.set_trashed(&[&by_daemon], true);
    wait_gone(&env.local("by-daemon.txt")).await;
    assert!(wait_until(TIMEOUT, || async { env.is_trashed_on_drive(&by_user) }).await);
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    assert_eq!(
        std::fs::read(env.in_trash("by-daemon.txt")).unwrap(),
        b"one"
    );

    // The start-up scan walks the tree: it must skip both as well.
    let daemon = env.start().await;
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;
    let mut names: Vec<_> = env.drive().into_iter().map(|(n, _)| n).collect();
    names.retain(|n| n != ".local-data");
    assert_eq!(names, ["by-daemon.txt", "by-user.txt"]);
}

/// Moved away and recreated at once, by whatever saves a file that way.
#[tokio::test]
async fn a_late_deletion_event_does_not_delete_a_recreated_file() {
    let env = Env::new().await;
    let id = env.synced_file(None, "doc.txt", b"old");
    let daemon = env.start().await;

    std::fs::rename(env.local("doc.txt"), env.fx.config_dir.join("moved")).unwrap();
    std::fs::write(env.local("doc.txt"), b"new").unwrap();
    tokio::time::sleep(SETTLE).await;
    daemon.shutdown().await;

    assert!(!env.is_trashed_on_drive(&id));
    assert_eq!(env.mock.state.lock().unwrap().files[&id].content, b"new");
    assert_eq!(env.rows(), [("doc.txt".to_owned(), false)]);
}
