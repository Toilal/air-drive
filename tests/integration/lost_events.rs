//! What changes in the synced folder while the system drops the file events.
//!
//! The thread of `notify` is held, as it logs the event of an ignored file, until the queue of
//! the kernel is full: the events that follow are really lost. A single test, as the logger that
//! holds the thread is that of the whole process.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use air_drive::config::{LocalDeleteMode, RemoteDeleteMode, SymlinkPolicy};
use air_drive::daemon::{self, DaemonContext};
use air_drive::drive::auth::StaticToken;
use air_drive::drive::http::DriveHttp;
use air_drive::drive::root::RemoteRoot;
use air_drive::engine::http::HttpEngine;
use air_drive::state::{Db, accounts, cursor, mapping};
use common::{DriveMock, FsFixture, fs_fixture, wait_until, with_state_db};
use tokio_util::sync::CancellationToken;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

/// The watcher is held at the first event of this file.
const HOLD: &str = "hold.ignored";
/// A folder, synced whatever its name. As a file of this name is ignored, the deletion of one is
/// taken for that of the folder, which goes from Drive: until then it stays there, empty.
const BEFORE: &str = "before.ignored";
const T_DONE: Duration = Duration::from_secs(60);
/// Longer than the daemon takes to look for what was lost.
const T_DOWNLOAD: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Hold {
    /// `None` until the watcher is held, which happens once.
    is_held: Mutex<Option<bool>>,
    released: Condvar,
    warnings: Mutex<Vec<String>>,
}

impl Hold {
    fn is_held(&self) -> bool {
        *self.is_held.lock().unwrap() == Some(true)
    }

    fn release(&self) {
        *self.is_held.lock().unwrap() = Some(false);
        self.released.notify_all();
    }
}

/// Lets the watcher go when the test fails, as the runtime waits for it.
struct Release(Arc<Hold>);

impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

struct Text(String);

impl Visit for Text {
    fn record_debug(&mut self, _field: &Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!("{value:?} "));
    }
}

struct Holding(Arc<Hold>);

impl<S: tracing::Subscriber> Layer<S> for Holding {
    fn enabled(&self, meta: &tracing::Metadata<'_>, _: Context<'_, S>) -> bool {
        meta.target().starts_with("air_drive")
    }

    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut text = Text(String::new());
        event.record(&mut text);
        if *event.metadata().level() == tracing::Level::WARN {
            self.0.warnings.lock().unwrap().push(text.0.clone());
        }
    }
}

/// What `notify` logs of each event, just after it is read.
impl log::Log for Holding {
    fn enabled(&self, meta: &log::Metadata<'_>) -> bool {
        meta.target().starts_with("notify")
    }

    fn log(&self, record: &log::Record<'_>) {
        if !log::Log::enabled(self, record.metadata()) || !record.args().to_string().contains(HOLD)
        {
            return;
        }
        let mut is_held = self.0.is_held.lock().unwrap();
        is_held.get_or_insert(true);
        while *is_held == Some(true) {
            is_held = self.0.released.wait(is_held).unwrap();
        }
    }

    fn flush(&self) {}
}

/// Paths, with the md5 of the files.
type Tree = Vec<(String, String)>;

fn on_disk(root: &Path) -> Tree {
    let mut tree = Tree::new();
    let mut folders = vec![root.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            let relative = path.strip_prefix(root).unwrap().to_string_lossy();
            let is_ignored = relative.ends_with(".ignored") && !path.is_dir();
            if path.is_symlink() || is_ignored || relative.starts_with(".air-drive-partial") {
                continue;
            }
            if path.is_dir() {
                tree.push((relative.into_owned(), String::new()));
                folders.push(path);
            } else {
                let md5 = common::hex_md5(&fs::read(&path).unwrap());
                tree.push((relative.into_owned(), md5));
            }
        }
    }
    tree.sort();
    tree
}

fn on_drive(mock: &DriveMock, root_id: &str) -> (Tree, BTreeSet<String>) {
    let st = mock.state.lock().unwrap();
    let mut tree = Tree::new();
    let mut ids = BTreeSet::new();
    let mut folders = vec![(root_id.to_owned(), String::new())];
    while let Some((id, prefix)) = folders.pop() {
        for file in st.children_of(&id).into_iter().filter(|f| !f.trashed) {
            let path = format!("{prefix}{}", file.name);
            if file.is_folder() {
                folders.push((file.id.clone(), format!("{path}/")));
            }
            ids.insert(file.id.clone());
            tree.push((path, file.md5.clone()));
        }
    }
    tree.sort();
    (tree, ids)
}

fn is_watched(root: &Path) -> bool {
    let watch = format!(" ino:{:x} ", fs::metadata(root).unwrap().ino());
    fs::read_dir("/proc/self/fdinfo")
        .unwrap()
        .flatten()
        .filter_map(|fd| fs::read_to_string(fd.path()).ok())
        .any(|info| info.contains(&watch))
}

/// More events than the kernel keeps, about files that are ignored. Two in a row about the same
/// file would count as one.
fn fill_the_queue(root: &Path) {
    let limit = fs::read_to_string("/proc/sys/fs/inotify/max_queued_events").unwrap();
    let limit: usize = limit.trim().parse().unwrap();
    let mut files = ["1.ignored", "2.ignored"].map(|name| File::create(root.join(name)).unwrap());
    for n in 0..limit + 100 {
        files[n % 2].write_all(b"x").unwrap();
    }
}

async fn start(
    fx: &FsFixture,
    mock: &DriveMock,
    root_id: &str,
    synced: &[&str],
    cancel: &CancellationToken,
) -> (
    Vec<String>,
    tokio::task::JoinHandle<air_drive::error::Result<()>>,
) {
    let db = Db::open(&fx.state_db_path()).await.unwrap();
    let conn = db.connection();
    let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
    let local = fx.local_dir.to_string_lossy().into_owned();
    let mapping_id = mapping::upsert(conn, account, &local, root_id, None, None, 1)
        .await
        .unwrap();
    cursor::set(conn, mapping_id, "0", 1).await.unwrap();
    let mut ids = Vec::new();
    for name in synced {
        fs::write(fx.local_dir.join(name), name).unwrap();
        let id = mock.insert_file(Some(root_id), name, name.as_bytes());
        with_state_db(fx, |conn| {
            conn.execute(
                "INSERT INTO sync_item (mapping_id, relative_path, kind, remote_id, size, md5,
                                        last_synced_at, state)
                 VALUES (?1, ?2, 'file', ?3, ?4, ?5, 1, 'synced')",
                rusqlite::params![
                    mapping_id.0,
                    name,
                    id,
                    name.len() as i64,
                    common::hex_md5(name.as_bytes())
                ],
            )
            .unwrap();
        });
        ids.push(id);
    }
    mock.state.lock().unwrap().change_log.clear();
    let token = Arc::new(StaticToken::new("t"));
    let http = DriveHttp::with_bases(token, mock.drive_base_url(), mock.upload_base_url()).unwrap();
    let context = DaemonContext {
        db,
        engine: Arc::new(HttpEngine::new(http.clone(), RemoteDeleteMode::Trash)),
        http,
        mapping_id,
        local_root: fx.local_dir.clone(),
        remote_root: Arc::new(RemoteRoot::new(root_id.to_owned())),
        remote_poll_interval: Duration::from_secs(1),
        runtime_dir: fx.config_dir.join("runtime"),
        watch_ignore_patterns: vec!["*.ignored".to_owned()],
        symlinks: SymlinkPolicy::Skip,
        local_deletes: LocalDeleteMode::Trash,
    };
    (ids, tokio::spawn(daemon::run(context, cancel.clone())))
}

#[tokio::test(flavor = "multi_thread")]
async fn what_changes_while_events_are_lost_reaches_drive() {
    let hold = Arc::new(Hold::default());
    let subscriber = tracing_subscriber::registry().with(Holding(hold.clone()));
    tracing::subscriber::set_global_default(subscriber).unwrap();
    log::set_boxed_logger(Box::new(Holding(hold.clone()))).unwrap();
    log::set_max_level(log::LevelFilter::Trace);
    let _release = Release(hold.clone());

    let mock = DriveMock::start().await;
    let root_id = mock.insert_folder(None, "Sync");
    let fx = fs_fixture();
    let root = fx.local_dir.clone();
    let cancel = CancellationToken::new();
    let synced = [
        "kept", "renamed", "edited", "deleted", "updated", "replaced", "linked",
    ];
    let (ids, daemon) = start(&fx, &mock, &root_id, &synced, &cancel).await;
    let polls = || mock.state.lock().unwrap().polls;
    assert!(wait_until(T_DONE, || async { is_watched(&root) && polls() > 1 }).await);

    fs::create_dir(root.join(BEFORE)).unwrap();
    fs::write(root.join(BEFORE).join("a"), "a").unwrap();
    let is_sent = || async { on_drive(&mock, &root_id).0 == on_disk(&root) };
    assert!(wait_until(T_DONE, is_sent).await);

    // Their downloads last until all the rest is found.
    let incoming = {
        let mut st = mock.state.lock().unwrap();
        st.downloads.delay = T_DOWNLOAD;
        let id = st.insert_file(Some(&root_id), "incoming", b"from Drive".to_vec());
        st.change(&ids[4], |file| {
            file.content = b"updated on Drive".to_vec();
            file.md5 = common::hex_md5(&file.content);
        });
        id
    };
    let started = || mock.state.lock().unwrap().downloads.started;
    assert!(wait_until(T_DONE, || async { started() > 0 }).await);

    // Its event is received, and applied or not when the others are lost.
    fs::rename(root.join("renamed"), root.join("renamed since")).unwrap();
    fs::write(root.join(HOLD), "").unwrap();
    assert!(wait_until(T_DONE, || async { hold.is_held() }).await);
    fill_the_queue(&root);
    fs::write(root.join("edited"), "edited since").unwrap();
    fs::remove_file(root.join("deleted")).unwrap();
    fs::remove_file(root.join("replaced")).unwrap();
    fs::remove_file(root.join("linked")).unwrap();
    std::os::unix::fs::symlink("nowhere", root.join("linked")).unwrap();
    fs::create_dir(root.join("replaced")).unwrap();
    fs::write(root.join("replaced/a"), "a").unwrap();
    fs::write(root.join("created"), "new").unwrap();
    fs::rename(root.join(BEFORE), root.join("after")).unwrap();
    fs::create_dir_all(root.join("folder/below")).unwrap();
    fs::write(root.join("folder/below/a"), "a").unwrap();
    hold.release();

    let is_same = || async {
        let (disk, (mut drive, _)) = (on_disk(&root), on_drive(&mock, &root_id));
        drive.retain(|(path, _)| path != BEFORE);
        disk == drive
    };
    let expected = 14;
    let is_all_there = || async { is_same().await && on_disk(&root).len() == expected };
    let is_done = wait_until(T_DONE, is_all_there).await;
    let trees = (on_disk(&root), on_drive(&mock, &root_id).0);
    assert!(is_done, "{trees:?}");

    // The folder whose creation was lost is watched since.
    fs::write(root.join("folder/below/later"), "later").unwrap();
    // One whose rename was lost stays so once another thing goes from its former path.
    fs::write(root.join(BEFORE), "another").unwrap();
    fs::remove_file(root.join(BEFORE)).unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    fs::write(root.join("after/later"), "later").unwrap();
    let is_sent = wait_until(T_DONE, || async {
        on_drive(&mock, &root_id).0.len() == expected + 2 && is_same().await
    });
    assert!(is_sent.await, "{:?}", on_drive(&mock, &root_id).0);

    let (_, left) = on_drive(&mock, &root_id);
    for (name, id) in synced.iter().zip(&ids).chain([(&"incoming", &incoming)]) {
        assert_eq!(
            left.contains(id),
            !["deleted", "replaced"].contains(name),
            "{name}"
        );
    }
    assert_eq!(fs::read(root.join("updated")).unwrap(), b"updated on Drive");
    {
        let st = mock.state.lock().unwrap();
        assert_eq!(st.updates.received, 1, "only `edited` is sent again");
    }
    let warnings = hold.warnings.lock().unwrap().clone();
    let is_lost = |text: &&String| text.contains("the system dropped file events");
    assert_eq!(
        warnings.iter().filter(is_lost).count(),
        1,
        "warnings: {warnings:?}"
    );

    cancel.cancel();
    daemon.await.unwrap().unwrap();
}
