//! `air-drive map` run again once a first mapping has been synced.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::time::Duration;

use common::{
    DaemonProcess, DriveMock, FsFixture, air_drive_cmd, fs_fixture, wait_until, with_state_db,
};

const CONVERGE: Duration = Duration::from_secs(20);

/// A folder in sync, with the daemon stopped.
struct Synced {
    mock: DriveMock,
    fx: FsFixture,
    root_id: String,
}

impl Synced {
    async fn new() -> Self {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        mock.insert_file(Some(&root_id), "a.txt", b"a");
        let docs = mock.insert_folder(Some(&root_id), "docs");
        mock.insert_file(Some(&docs), "b.txt", b"b");
        let fx = fs_fixture();
        fx.write_default_config();
        fx.write_token_file();
        let s = Self { mock, fx, root_id };
        s.succeeds(&["link"]);
        assert_eq!(s.map(&s.local(), &s.root_id), 0);
        s.succeeds(&["start"]);
        assert_eq!(s.local_files(), ["a.txt", "docs/b.txt"]);
        s
    }

    fn succeeds(&self, args: &[&str]) {
        let out = air_drive_cmd(&self.fx, &self.mock)
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "{args:?}: {out:?}");
    }

    fn map(&self, local: &str, remote_id: &str) -> i32 {
        let url = format!("https://drive.google.com/drive/folders/{remote_id}");
        self.map_spec(local, &url)
    }

    fn map_spec(&self, local: &str, spec: &str) -> i32 {
        let out = air_drive_cmd(&self.fx, &self.mock)
            .args(["map", local, spec])
            .output()
            .unwrap();
        out.status.code().unwrap()
    }

    fn local(&self) -> String {
        self.fx.local_dir.to_string_lossy().into_owned()
    }

    /// Another local folder, empty, which `local_files` reads from now on.
    fn move_to_another_local_folder(&mut self) -> String {
        self.fx.local_dir = self.fx._tmp.path().join("other");
        std::fs::create_dir(&self.fx.local_dir).unwrap();
        self.local()
    }

    async fn start(&self) -> DaemonProcess {
        DaemonProcess::spawn(&self.fx, &self.mock, &["--remote-poll-interval", "10"]).await
    }

    fn local_files(&self) -> Vec<String> {
        let files = self.fx.walk_local();
        files.into_iter().map(|(path, _)| path).collect()
    }

    async fn wait_local(&self, want: &[&str]) {
        let there = wait_until(CONVERGE, || async { self.local_files() == want }).await;
        assert!(there, "want {want:?}, got {:?}", self.local_files());
    }

    /// The files of a Drive folder that are not in the trash.
    fn drive_files(&self, folder_id: &str) -> Vec<String> {
        let st = self.mock.state.lock().unwrap();
        let mut files: Vec<String> = st
            .descendants(folder_id)
            .into_iter()
            .filter(|(_, f)| !f.trashed && !f.is_folder())
            .map(|(path, _)| path)
            .collect();
        files.sort();
        files
    }

    fn queue(&self, op: &str, path: &str) {
        with_state_db(&self.fx, |c| {
            let queued = c
                .execute(
                    "INSERT INTO pending_operation (sync_item_id, op, next_attempt_at, enqueued_at)
                     SELECT id, ?1, 0, 0 FROM sync_item WHERE relative_path = ?2",
                    [op, path],
                )
                .unwrap();
            assert_eq!(queued, 1);
        });
    }

    fn count(&self, table: &str) -> i64 {
        with_state_db(&self.fx, |c| {
            c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
                .unwrap()
        })
    }

    fn cursor(&self) -> String {
        with_state_db(&self.fx, |c| {
            c.query_row("SELECT page_token FROM drive_change_cursor", [], |r| {
                r.get(0)
            })
            .unwrap()
        })
    }

    /// The mapped folders, then how many change cursors, rows and operations there are.
    fn state(&self) -> (String, String, [i64; 3]) {
        let (local, remote) = with_state_db(&self.fx, |c| {
            c.query_row(
                "SELECT local_path, remote_folder_id FROM folder_mapping",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
        });
        let tables = ["drive_change_cursor", "sync_item", "pending_operation"];
        (local, remote, tables.map(|table| self.count(table)))
    }
}

#[tokio::test]
async fn another_local_folder_is_filled_and_nothing_is_deleted_on_drive() {
    let mut s = Synced::new().await;
    let other = s.move_to_another_local_folder();
    assert_eq!(s.map(&other, &s.root_id), 0);

    let daemon = s.start().await;
    s.wait_local(&["a.txt", "docs/b.txt"]).await;
    assert_eq!(s.count("pending_operation"), 0);
    daemon.shutdown().await;
    assert_eq!(s.drive_files(&s.root_id), ["a.txt", "docs/b.txt"]);
}

#[tokio::test]
async fn another_drive_folder_is_merged_and_nothing_is_deleted_on_either_side() {
    let s = Synced::new().await;
    let other = s.mock.insert_folder(None, "Other");
    s.mock.insert_file(Some(&other), "c.txt", b"c");
    assert_eq!(s.map(&s.local(), &other), 0);

    let daemon = s.start().await;
    let all = ["a.txt", "c.txt", "docs/b.txt"];
    s.wait_local(&all).await;
    assert_eq!(s.count("pending_operation"), 0);
    daemon.shutdown().await;
    assert_eq!(s.drive_files(&other), all);
    assert_eq!(s.drive_files(&s.root_id), ["a.txt", "docs/b.txt"]);
}

#[tokio::test]
async fn the_shortcuts_of_the_former_drive_folder_are_not_uploaded() {
    let s = Synced::new().await;
    let former = s.mock.insert_folder(None, "Former");
    let doc = s.mock.insert_file(Some(&former), "Notes", b"");
    {
        let mut st = s.mock.state.lock().unwrap();
        st.files.get_mut(&doc).unwrap().mime_type = "application/vnd.google-apps.document".into();
    }
    assert_eq!(s.map(&s.local(), &former), 0);
    s.succeeds(&["start"]);
    let local = ["Notes.gdoc", "a.txt", "docs/b.txt"];
    assert_eq!(s.local_files(), local);

    let other = s.mock.insert_folder(None, "Other");
    assert_eq!(s.map(&s.local(), &other), 0);
    s.succeeds(&["start"]);
    assert_eq!(s.drive_files(&other), ["a.txt", "docs/b.txt"]);

    // The start-up scan meets it too.
    s.start().await.shutdown().await;
    assert_eq!(s.count("pending_operation"), 0);
    assert_eq!(s.drive_files(&other), ["a.txt", "docs/b.txt"]);
    assert_eq!(s.local_files(), local);
}

#[tokio::test]
async fn the_same_folders_go_on_from_where_the_sync_was() {
    let s = Synced::new().await;
    std::fs::remove_file(s.fx.local_dir.join("a.txt")).unwrap();
    let before = (s.state(), s.cursor());
    assert_eq!(s.map(&s.local(), &s.root_id), 0);
    assert_eq!((s.state(), s.cursor()), before);

    // A first sync would download the file again.
    let daemon = s.start().await;
    let sent = wait_until(CONVERGE, || async {
        s.drive_files(&s.root_id) == ["docs/b.txt"] && s.count("pending_operation") == 0
    })
    .await;
    assert!(sent, "Drive has {:?}", s.drive_files(&s.root_id));

    let running = s.state();
    assert_eq!(s.map(&s.local(), &s.root_id), 0, "nothing changes");
    assert_eq!(s.state(), running);
    daemon.shutdown().await;
    assert_eq!(s.local_files(), ["docs/b.txt"]);
}

#[tokio::test]
async fn the_alias_of_my_drive_is_the_same_folder_as_its_real_id() {
    let s = Synced::new().await;
    s.mock.state.lock().unwrap().my_drive = Some(s.root_id.clone());
    let before = s.state();
    with_state_db(&s.fx, |c| {
        c.execute("UPDATE folder_mapping SET remote_folder_id = 'root'", [])
            .unwrap();
    });
    assert_eq!(s.map_spec(&s.local(), "path:My Drive"), 0);
    assert_eq!(s.state(), before);

    // Drive does not give the real id: whether the folder is another one is not known.
    let mut errors = s.mock.state.lock().unwrap();
    errors.metadata_errors.insert(s.root_id.clone(), 400);
    drop(errors);
    assert_ne!(s.map_spec(&s.local(), "path:My Drive"), 0);
    assert_eq!(s.state(), before);
    s.mock.state.lock().unwrap().metadata_errors.clear();

    let other = s.mock.insert_folder(None, "Other");
    with_state_db(&s.fx, |c| {
        c.execute("UPDATE folder_mapping SET remote_folder_id = 'root'", [])
            .unwrap();
    });
    assert_eq!(s.map(&s.local(), &other), 0);
    assert_eq!(s.state(), (s.local(), other, [0, 0, 0]));
}

#[tokio::test]
async fn another_account_starts_the_sync_over_with_the_same_folders() {
    let s = Synced::new().await;
    let before = s.state();
    s.succeeds(&["link"]);
    assert_eq!(s.map(&s.local(), &s.root_id), 0);
    assert_eq!(s.state(), before, "the same account was linked again");

    s.mock.set_user_email("bob@example.com");
    s.succeeds(&["link"]);
    assert_eq!(s.map(&s.local(), &s.root_id), 0);
    assert_eq!(s.state(), (before.0, before.1, [0, 0, 0]));

    s.succeeds(&["start"]);
    let started = s.state();
    assert_eq!(s.map(&s.local(), &s.root_id), 0);
    assert_eq!(s.state(), started);
}

#[tokio::test]
async fn a_change_is_refused_while_the_daemon_runs() {
    let mut s = Synced::new().await;
    let former = s.local();
    let other_drive = s.mock.insert_folder(None, "Other");
    let daemon = s.start().await;
    let before = s.state();

    assert_eq!(s.map(&former, &other_drive), 6);
    assert_eq!(s.state(), before);
    let other = s.move_to_another_local_folder();
    assert_eq!(s.map(&other, &s.root_id), 6);
    assert_eq!(s.state(), before);

    daemon.shutdown().await;
    assert_eq!(s.map(&other, &s.root_id), 0);
}

#[tokio::test]
async fn what_was_queued_for_the_former_folders_never_runs() {
    let mut s = Synced::new().await;
    s.queue("delete_remote", "a.txt");
    s.queue("delete_local", "docs/b.txt");
    let other = s.move_to_another_local_folder();
    assert_eq!(s.map(&other, &s.root_id), 0);
    assert_eq!(s.count("pending_operation"), 0);

    let daemon = s.start().await;
    s.wait_local(&["a.txt", "docs/b.txt"]).await;
    daemon.shutdown().await;
    assert_eq!(s.drive_files(&s.root_id), ["a.txt", "docs/b.txt"]);
    assert_eq!(s.local_files(), ["a.txt", "docs/b.txt"]);
}
