//! What happens in the synced folder while the start-up scan reads it.
//!
//! The daemon runs in the test, on its only thread: as long as the test does not wait, the
//! scan stays where it is, and only the thread of the watcher goes on.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::collections::HashMap;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use air_drive::config::{LocalDeleteMode, RemoteDeleteMode, SymlinkPolicy};
use air_drive::daemon::{self, DaemonContext};
use air_drive::drive::auth::StaticToken;
use air_drive::drive::http::DriveHttp;
use air_drive::drive::root::RemoteRoot;
use air_drive::engine::http::HttpEngine;
use air_drive::state::meta::{self, BlockedKind};
use air_drive::state::{Db, accounts, cursor, mapping};
use common::{DriveMock, FsFixture, fs_fixture, wait_until, with_state_db};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// More than what the bounded channels between the watcher and the reconciler hold.
const MANY: usize = 5_000;
/// Few enough for Drive to get them all before the requests are paced.
const FEW: usize = 20;
/// How long nothing more is queued before the rest is taken for lost.
const T_STALLED: Duration = Duration::from_secs(60);
const T_ON_DRIVE: Duration = Duration::from_secs(60);

/// Read by the scan before and after the files of `d`, and not on Drive yet.
const FIRST: &str = "a.txt";
const LAST: &str = "z.txt";

struct Scan {
    mock: DriveMock,
    fx: FsFixture,
    root_id: String,
    cancel: CancellationToken,
    daemon: JoinHandle<air_drive::error::Result<()>>,
}

impl Scan {
    /// A daemon that starts on the files `d/<n>.txt`, in sync, and on a few new ones.
    async fn start(synced: usize, sending: Sending) -> Self {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let fx = fs_fixture();
        let db = Db::open(&fx.state_db_path()).await.unwrap();
        let conn = db.connection();
        let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
        let local = fx.local_dir.to_string_lossy().into_owned();
        let mapping_id = mapping::upsert(conn, account, &local, &root_id, None, None, 1)
            .await
            .unwrap();
        cursor::set(conn, mapping_id, "0", 1).await.unwrap();
        if sending == Sending::Held {
            meta::set_blocked(conn, BlockedKind::Auth, "held", 1)
                .await
                .unwrap();
        }

        std::fs::create_dir(fx.local_dir.join("d")).unwrap();
        let dir_id = mock.insert_folder(Some(&root_id), "d");
        let mut rows = vec![("d".to_owned(), "dir", dir_id.clone(), None)];
        for n in 0..synced {
            let (name, content) = (format!("{n}.txt"), format!("content {n}"));
            std::fs::write(fx.local_dir.join("d").join(&name), &content).unwrap();
            let id = mock.insert_file(Some(&dir_id), &name, content.as_bytes());
            rows.push((format!("d/{name}"), "file", id, Some(content)));
        }
        mock.state.lock().unwrap().change_log.clear();
        with_state_db(&fx, |conn| {
            let tx = conn.unchecked_transaction().unwrap();
            for (path, kind, id, content) in rows {
                let size = content.as_ref().map(|content| content.len() as i64);
                let md5 = content.map(|content| common::hex_md5(content.as_bytes()));
                tx.execute(
                    "INSERT INTO sync_item (mapping_id, relative_path, kind, remote_id, size, md5,
                                            last_synced_at, state)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, 'synced')",
                    rusqlite::params![mapping_id.0, path, kind, id, size, md5],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        });
        for name in [FIRST, LAST] {
            std::fs::write(fx.local_dir.join(name), name).unwrap();
        }
        for n in 0..FEW {
            std::fs::write(fx.local_dir.join(format!("e{n}.txt")), "between").unwrap();
        }

        let token = Arc::new(StaticToken::new("t"));
        let http =
            DriveHttp::with_bases(token, mock.drive_base_url(), mock.upload_base_url()).unwrap();
        let cancel = CancellationToken::new();
        let context = DaemonContext {
            db,
            engine: Arc::new(HttpEngine::new(http.clone(), RemoteDeleteMode::Trash)),
            http,
            mapping_id,
            local_root: fx.local_dir.clone(),
            remote_root: Arc::new(RemoteRoot::new(root_id.clone())),
            remote_poll_interval: Duration::from_secs(10),
            runtime_dir: fx.config_dir.join("runtime"),
            watch_ignore_patterns: Vec::new(),
            symlinks: SymlinkPolicy::Skip,
            local_deletes: LocalDeleteMode::Trash,
        };
        let daemon = tokio::spawn(daemon::run(context, cancel.clone()));
        Self {
            mock,
            fx,
            root_id,
            cancel,
            daemon,
        }
    }

    fn local(&self, path: &str) -> PathBuf {
        self.fx.local_dir.join(path)
    }

    /// Whether the folder is watched, by the inode of what the inotify instances of this
    /// process look at.
    fn is_watched(&self) -> bool {
        let inode = std::fs::metadata(&self.fx.local_dir).unwrap().ino();
        let watch = format!(" ino:{inode:x} ");
        std::fs::read_dir("/proc/self/fdinfo")
            .unwrap()
            .flatten()
            .filter_map(|fd| std::fs::read_to_string(fd.path()).ok())
            .any(|info| info.contains(&watch))
    }

    fn is_known(&self, path: &str) -> bool {
        with_state_db(&self.fx, |conn| {
            conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM sync_item WHERE relative_path = ?1)",
                [path],
                |row| row.get(0),
            )
            .unwrap()
        })
    }

    /// Let the daemon go up to a moment of its start.
    async fn hold(&self, moment: Moment) {
        let is_reached = || match moment {
            Moment::Watching => self.is_watched(),
            Moment::Listed => self.is_known(FIRST),
        };
        while !is_reached() {
            assert!(!self.daemon.is_finished(), "the daemon stopped");
            tokio::task::yield_now().await;
        }
        assert!(!self.is_known(LAST), "the scan is over");
        assert_eq!(self.is_known(FIRST), moment == Moment::Listed);
    }

    /// The paths of the synced folder.
    fn on_disk(&self) -> Vec<String> {
        let mut paths = Vec::new();
        let mut folders = vec![self.fx.local_dir.clone()];
        while let Some(folder) = folders.pop() {
            for entry in std::fs::read_dir(folder).unwrap() {
                let path = entry.unwrap().path();
                let relative = path.strip_prefix(&self.fx.local_dir).unwrap();
                paths.push(relative.to_string_lossy().into_owned());
                if path.is_dir() {
                    folders.push(path);
                }
            }
        }
        paths.sort();
        paths
    }

    /// The paths of what Drive has, by id.
    fn on_drive(&self) -> HashMap<String, String> {
        let st = self.mock.state.lock().unwrap();
        let mut paths = HashMap::new();
        let mut folders = vec![(self.root_id.clone(), String::new())];
        while let Some((id, prefix)) = folders.pop() {
            for file in st.children_of(&id).into_iter().filter(|f| !f.trashed) {
                let path = format!("{prefix}{}", file.name);
                if file.is_folder() {
                    folders.push((file.id.clone(), format!("{path}/")));
                }
                paths.insert(file.id.clone(), path);
            }
        }
        paths
    }

    /// The paths Drive will have once the queued operations ran.
    fn once_sent(&self) -> Vec<String> {
        let mut paths = self.on_drive();
        with_state_db(&self.fx, |conn| {
            let mut queued = conn
                .prepare(
                    "SELECT op, relative_path, remote_id FROM pending_operation
                     JOIN sync_item ON sync_item.id = sync_item_id ORDER BY pending_operation.id",
                )
                .unwrap();
            let mut queued = queued.query([]).unwrap();
            while let Some(row) = queued.next().unwrap() {
                let op: String = row.get(0).unwrap();
                let path: String = row.get(1).unwrap();
                let id: Option<String> = row.get(2).unwrap();
                match (op.as_str(), id) {
                    ("upload", None) => paths.insert(format!("new {path}"), path),
                    ("upload", Some(_)) => continue,
                    ("delete_remote", Some(id)) => paths.remove(&id),
                    ("rename_remote", Some(id)) => paths.insert(id, path),
                    (other, _) => panic!("{other} queued for {path}"),
                };
            }
        });
        sorted(paths)
    }

    async fn stop(self) {
        self.cancel.cancel();
        self.daemon.await.unwrap().unwrap();
    }

    /// Everything done here is queued for Drive.
    async fn queues_all(self) {
        let on_disk = self.on_disk();
        let mut sent = self.once_sent();
        let mut changed_at = Instant::now();
        while sent != on_disk {
            if changed_at.elapsed() > T_STALLED {
                let missing = on_disk.iter().filter(|p| !sent.contains(p)).count();
                let extra = sent.iter().filter(|p| !on_disk.contains(p)).count();
                panic!("{missing} not sent to Drive, {extra} left there");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            let now = self.once_sent();
            if now != sent {
                (sent, changed_at) = (now, Instant::now());
            }
        }
        self.stop().await;
    }

    /// Everything done here is on Drive.
    async fn sends_all(self) {
        let on_disk = self.on_disk();
        let is_sent = wait_until(T_ON_DRIVE, || async { sorted(self.on_drive()) == on_disk });
        let is_sent = is_sent.await;
        let on_drive = sorted(self.on_drive());
        assert!(is_sent, "{on_drive:?}, instead of {on_disk:?}");
        self.stop().await;
    }

    fn create(&self, count: usize) {
        for n in 0..count {
            std::fs::write(self.local(&format!("d/new-{n}.txt")), format!("new {n}")).unwrap();
        }
    }

    /// One synced file in five is renamed, the others are deleted.
    fn delete_and_rename(&self, count: usize) {
        for n in 0..count {
            let path = self.local(&format!("d/{n}.txt"));
            if n % 5 == 0 {
                std::fs::rename(path, self.local(&format!("d/renamed-{n}.txt"))).unwrap();
            } else {
                std::fs::remove_file(path).unwrap();
            }
        }
    }
}

fn sorted(paths: HashMap<String, String>) -> Vec<String> {
    let mut paths: Vec<_> = paths.into_values().collect();
    paths.sort();
    paths
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Sending {
    Live,
    /// The operations stay in the queue: at the 10 requests per second that Drive gets, thousands
    /// of them would take minutes.
    Held,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Moment {
    /// The watcher is live, and nothing was listed yet.
    Watching,
    /// All the folders are listed, and their files are being read.
    Listed,
}

const MOMENTS: [Moment; 2] = [Moment::Watching, Moment::Listed];

#[tokio::test]
async fn thousands_of_files_created_during_the_scan_are_all_queued() {
    let scan = Scan::start(0, Sending::Held).await;
    scan.hold(Moment::Listed).await;
    scan.create(MANY);
    scan.queues_all().await;
}

#[tokio::test]
async fn thousands_of_files_deleted_and_renamed_during_the_scan_are_all_queued() {
    let scan = Scan::start(MANY, Sending::Held).await;
    scan.hold(Moment::Listed).await;
    scan.delete_and_rename(MANY);
    scan.queues_all().await;
}

#[tokio::test]
async fn files_created_during_the_scan_reach_drive() {
    for moment in MOMENTS {
        let scan = Scan::start(0, Sending::Live).await;
        scan.hold(moment).await;
        scan.create(FEW);
        scan.sends_all().await;
    }
}

#[tokio::test]
async fn files_deleted_and_renamed_during_the_scan_are_so_on_drive() {
    for moment in MOMENTS {
        let scan = Scan::start(FEW, Sending::Live).await;
        scan.hold(moment).await;
        scan.delete_and_rename(FEW);
        scan.sends_all().await;
    }
}

#[tokio::test]
async fn a_folder_renamed_during_the_scan_is_so_on_drive() {
    for moment in MOMENTS {
        let scan = Scan::start(FEW, Sending::Live).await;
        scan.hold(moment).await;
        std::fs::rename(scan.local("d"), scan.local("moved")).unwrap();
        scan.sends_all().await;
    }
}
