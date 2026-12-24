//! A synced folder that holds none of its files when the daemon starts, as when its disk is
//! not mounted.
//!
//! A mount is stood for by a folder renamed over the empty one: the path then leads to
//! another inode, all of its content at once.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::io::Write;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use air_drive::state::{Db, accounts, mapping};
use common::{
    DaemonProcess, DriveMock, FsFixture, air_drive_cmd, fs_fixture, wait_until, with_state_db,
};

/// Longer than the shortest poll interval of the daemon.
const SEVERAL_POLLS: Duration = Duration::from_secs(12);
/// Longer than the interval at which the files are looked for, the start included.
const LOOKED_AT_AGAIN: Duration = Duration::from_secs(35);
/// Longer than the interval at which the folder is looked at again.
const T_BACK: Duration = Duration::from_secs(45);
const T_SYNC: Duration = Duration::from_secs(30);

struct Synced {
    mock: DriveMock,
    fx: FsFixture,
    root_id: String,
    ids: Vec<String>,
}

impl Synced {
    /// Two files in sync, the daemon stopped.
    async fn new() -> Self {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let dir_id = mock.insert_folder(Some(&root_id), "d");
        let ids = vec![
            mock.insert_file(Some(&root_id), "a.txt", b"a"),
            mock.insert_file(Some(&dir_id), "b.txt", b"b"),
        ];
        let fx = fs_fixture();
        fx.write_default_config();
        fx.write_token_file();
        map(&fx, &root_id).await;
        let synced = Self {
            mock,
            fx,
            root_id,
            ids,
        };
        let out = synced.start_once(None);
        assert!(out.status.success(), "{out:?}");
        assert_eq!(synced.fx.walk_local().len(), 2);
        synced
    }

    fn start_once(&self, stdin: Option<Stdio>) -> std::process::Output {
        let mut cmd = air_drive_cmd(&self.fx, &self.mock);
        if let Some(stdin) = stdin {
            cmd.stdin(stdin);
        }
        cmd.arg("start").output().unwrap()
    }

    fn disk(&self) -> PathBuf {
        self.fx.local_dir.with_file_name("disk")
    }

    fn unmount(&self) {
        std::fs::rename(&self.fx.local_dir, self.disk()).unwrap();
        std::fs::create_dir(&self.fx.local_dir).unwrap();
    }

    fn mount(&self) {
        std::fs::rename(self.disk(), &self.fx.local_dir).unwrap();
    }

    fn launch(&self) -> DaemonProcess {
        DaemonProcess::launch(&self.fx, &self.mock, &["--remote-poll-interval", "10"])
    }

    fn status(&self) -> serde_json::Value {
        let mut cmd = air_drive_cmd(&self.fx, &self.mock);
        let out = cmd.args(["status", "--json"]).output().unwrap();
        serde_json::from_slice(&out.stdout).unwrap()
    }

    /// Reads the state itself: `status` takes the lock for a moment, which a daemon that
    /// starts then would find held.
    async fn is_blocked(&self) -> bool {
        wait_until(T_SYNC, || async {
            with_state_db(&self.fx, |c| {
                c.query_row("SELECT blocked_kind FROM state_meta", [], |r| {
                    r.get::<_, Option<String>>(0)
                })
                .unwrap()
            })
            .as_deref()
                == Some("mapping")
        })
        .await
    }

    async fn requests(&self) -> usize {
        self.mock.server.received_requests().await.unwrap().len()
    }

    fn on_drive(&self) -> usize {
        let state = self.mock.state.lock().unwrap();
        self.ids
            .iter()
            .filter(|id| state.files.get(*id).is_some_and(|f| !f.trashed))
            .count()
    }
}

async fn map(fx: &FsFixture, root_id: &str) {
    let db = Db::open(&fx.state_db_path()).await.unwrap();
    let conn = db.connection();
    let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
    let local = fx.local_dir.to_string_lossy();
    mapping::upsert(conn, account, &local, root_id, None, None, 1)
        .await
        .unwrap();
}

#[tokio::test]
async fn an_empty_folder_stops_everything_until_the_files_are_back() {
    let s = Synced::new().await;
    s.unmount();
    s.mock.insert_file(Some(&s.root_id), "new.txt", b"new");
    let requests = s.requests().await;

    let daemon = s.launch();
    assert!(s.is_blocked().await, "{}", s.status());
    tokio::time::sleep(SEVERAL_POLLS).await;
    let status = s.status();
    assert_eq!(status["state"], "blocked");
    assert_eq!(status["pid"], daemon.pid());
    let message = status["last_error"]["message"].as_str().unwrap();
    assert!(
        message.contains("holds none of the files synced"),
        "{message}"
    );
    assert!(message.contains("deleted or moved on purpose"), "{message}");
    assert_eq!(s.requests().await, requests);
    assert_eq!(std::fs::read_dir(&s.fx.local_dir).unwrap().count(), 0);
    assert_eq!(s.on_drive(), 2);

    s.mount();
    let resumed = wait_until(T_BACK, || async {
        s.fx.local_dir.join("new.txt").exists() && s.status()["last_error"].is_null()
    })
    .await;
    assert!(resumed, "{}", s.status());
    std::fs::write(s.fx.local_dir.join("a.txt"), b"edited").unwrap();
    let watched = wait_until(T_SYNC, || async {
        s.mock.state.lock().unwrap().files[&s.ids[0]].content == b"edited"
    })
    .await;
    assert!(watched, "a change made after the mount is not seen");
    assert_eq!(s.on_drive(), 2);
    assert!(daemon.shutdown().await.success());
}

/// The only file of the folder was set aside by a daemon killed before it recorded the conflict.
#[tokio::test]
async fn a_file_set_aside_before_a_stop_is_not_missing() {
    for is_mounted in [true, false] {
        let s = Synced::new().await;
        std::fs::remove_dir_all(s.fx.local_dir.join("d")).unwrap();
        with_state_db(&s.fx, |c| {
            c.execute("DELETE FROM sync_item WHERE relative_path != 'a.txt'", [])
                .unwrap()
        });
        let copy = "a.conflict-20260101T000000Z.txt";
        s.fx.note_rename("a.txt", copy).await;
        let path = |name: &str| s.fx.local_dir.join(name);
        std::fs::rename(path("a.txt"), path(copy)).unwrap();
        if !is_mounted {
            s.unmount();
        }

        let daemon = s.launch();
        if !is_mounted {
            assert!(s.is_blocked().await, "{}", s.status());
            s.mount();
        }
        let socket = s.fx.config_dir.join("runtime/control.sock");
        let is_started = wait_until(T_BACK, || async { socket.exists() }).await;
        assert!(is_started, "mounted: {is_mounted}, {}", s.status());
        assert!(s.status()["last_error"].is_null());
        assert_eq!(s.fx.walk_local(), [("a.txt".to_owned(), b"a".to_vec())]);
        assert!(daemon.shutdown().await.success());
        assert!(!s.mock.state.lock().unwrap().files[&s.ids[0]].trashed);
    }
}

/// Neither what is at the mount point at start, nor what appears there while the daemon is
/// blocked, stands for the synced files.
#[tokio::test]
async fn files_never_synced_do_not_stand_for_the_missing_ones() {
    let s = Synced::new().await;
    s.unmount();
    let strays = ["d/c.txt", "stray.txt"];
    s.fx.populate_local(&[(strays[0], b"stray"), (strays[1], b"stray")]);
    let requests = s.requests().await;

    let daemon = s.launch();
    assert!(s.is_blocked().await, "{}", s.status());
    s.fx.populate_local(&[("late.txt", b"late")]);
    tokio::time::sleep(LOOKED_AT_AGAIN).await;
    let status = s.status();
    assert_eq!(status["last_error"]["kind"], "mapping", "{status}");
    assert_eq!(status["pid"], daemon.pid());
    assert_eq!((s.requests().await, s.on_drive()), (requests, 2));
    daemon.shutdown().await;
}

#[tokio::test]
async fn a_blocked_daemon_stops_at_once_and_its_block_does_not_outlive_it() {
    let s = Synced::new().await;
    s.unmount();
    // As when the first sync was interrupted.
    with_state_db(&s.fx, |c| {
        c.execute("DELETE FROM drive_change_cursor", []).unwrap()
    });
    let daemon = s.launch();
    assert!(s.is_blocked().await, "{}", s.status());
    let status = s.status();
    let message = status["last_error"]["message"].as_str().unwrap();
    assert!(message.contains("download the files again"), "{message}");
    let mut pause = air_drive_cmd(&s.fx, &s.mock);
    let paused = pause.arg("pause").output().unwrap();
    assert_eq!(paused.status.code(), Some(7));
    let told = String::from_utf8_lossy(&paused.stderr).into_owned();
    assert!(told.contains("does not sync yet"), "{told}");
    let stopping = std::time::Instant::now();
    daemon.shutdown().await;
    assert!(stopping.elapsed() < Duration::from_secs(2));

    s.mount();
    let out = s.start_once(None);
    assert!(out.status.success(), "{out:?}");
    assert!(s.status()["last_error"].is_null());
    assert_eq!((s.on_drive(), s.fx.walk_local().len()), (2, 2));
}

#[tokio::test]
async fn in_a_terminal_the_user_tells_whether_the_files_were_deleted() {
    let s = Synced::new().await;
    s.unmount();
    let answer = |text: &str| {
        let pty = nix::pty::openpty(None, None).unwrap();
        let mut keyboard = std::fs::File::from(pty.master);
        keyboard.write_all(text.as_bytes()).unwrap();
        (keyboard, Stdio::from(pty.slave))
    };

    // Not asked when the disk does not tell: a link to itself fails with ELOOP.
    let unreadable = s.fx.local_dir.join("d");
    std::os::unix::fs::symlink("d", &unreadable).unwrap();
    let (_keyboard, terminal) = answer("y\n");
    let out = s.start_once(Some(terminal));
    assert!(!out.status.success(), "{out:?}");
    let told = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(told.contains("cannot look for the synced files"), "{told}");
    assert_eq!(s.on_drive(), 2);
    std::fs::remove_file(&unreadable).unwrap();

    let (_keyboard, terminal) = answer("n\n");
    let out = s.start_once(Some(terminal));
    assert!(out.status.success(), "{out:?}");
    let asked = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(asked.contains("deleted or moved on purpose"), "{asked}");
    assert!(s.status()["last_error"].is_null());
    assert_eq!(s.on_drive(), 2);

    let (_keyboard, terminal) = answer("y\n");
    let mut cmd = air_drive_cmd(&s.fx, &s.mock);
    cmd.env("AIR_DRIVE_TEST_EXIT_AFTER_INITIAL_SYNC", "0")
        .arg("start")
        .stdin(terminal);
    let mut cmd = tokio::process::Command::from(cmd);
    let mut daemon = cmd.kill_on_drop(true).spawn().unwrap();
    assert!(wait_until(T_SYNC, || async { s.on_drive() == 0 }).await);
    daemon.kill().await.unwrap();

    let daemon = s.launch();
    let socket = s.fx.config_dir.join("runtime/control.sock");
    assert!(
        wait_until(T_SYNC, || async { socket.exists() }).await,
        "asked again once the files are deleted: {}",
        s.status()
    );
    assert!(daemon.shutdown().await.success());
}

#[tokio::test]
async fn an_empty_folder_never_synced_gets_the_first_sync() {
    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    mock.insert_file(Some(&root_id), "a.txt", b"a");
    let fx = fs_fixture();
    fx.write_default_config();
    fx.write_token_file();
    map(&fx, &root_id).await;

    let out = air_drive_cmd(&fx, &mock).arg("start").output().unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(fx.walk_local(), [("a.txt".to_owned(), b"a".to_vec())]);
}
