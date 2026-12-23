//! Links that are not followed, where Drive has a file or a folder.

#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::path::{Path, PathBuf};
use std::time::Duration;

use air_drive::state::{Db, accounts, mapping};
use common::{DaemonProcess, DriveMock, FsFixture, fs_fixture, wait_until, with_state_db};

const T_SETTLED: Duration = Duration::from_secs(40);
/// Longer than a deletion found at start takes to reach Drive.
const SETTLE: Duration = Duration::from_secs(3);
const POLL: Duration = Duration::from_secs(10);
const POLICIES: [&str; 2] = ["skip", "follow"];

type Files = Vec<(String, String)>;

/// A synced folder, with another one beside it for the links to lead to.
struct Synced {
    mock: DriveMock,
    fx: FsFixture,
    root_id: String,
    daemon: Option<DaemonProcess>,
    poll: Duration,
}

impl Synced {
    async fn new(policy: &str) -> Self {
        let mock = DriveMock::start().await;
        let root_id = mock.insert_folder(None, "Sync");
        let fx = fs_fixture();
        fx.write_config_with_symlinks(policy);
        fx.write_token_file();
        let db = Db::open(&fx.state_db_path()).await.unwrap();
        let conn = db.connection();
        let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
        let local = fx.local_dir.to_string_lossy();
        mapping::upsert(conn, account, &local, &root_id, None, None, 1)
            .await
            .unwrap();
        let s = Self {
            mock,
            fx,
            root_id,
            daemon: None,
            poll: POLL,
        };
        std::fs::create_dir(s.outside("")).unwrap();
        s
    }

    fn outside(&self, rel: &str) -> PathBuf {
        self.fx.local_dir.with_file_name("outside").join(rel)
    }

    fn local(&self, rel: &str) -> PathBuf {
        self.fx.local_dir.join(rel)
    }

    /// Link `rel` to `target`, outside of the synced folder.
    fn link(&self, rel: &str, target: &str) {
        std::os::unix::fs::symlink(self.outside(target), self.local(rel)).unwrap();
    }

    /// Move `rel` out of the synced folder, and link it from where it was.
    fn replace_by_link(&self, rel: &str) {
        std::fs::rename(self.local(rel), self.outside(rel)).unwrap();
        self.link(rel, rel);
    }

    fn add_folder(&self, name: &str) -> String {
        self.mock.insert_folder(Some(&self.root_id), name)
    }

    fn add_file(&self, folder: &str, name: &str, content: &str) -> String {
        self.mock
            .insert_file(Some(folder), name, content.as_bytes())
    }

    fn add_doc(&self, name: &str) {
        let mut st = self.mock.state.lock().unwrap();
        let id = st.insert_file(Some(&self.root_id), name, Vec::new());
        let doc = st.files.get_mut(&id).unwrap();
        doc.mime_type = "application/vnd.google-apps.document".to_owned();
    }

    fn change(&self, id: &str, change: impl FnOnce(&mut common::DriveFile)) {
        self.mock.state.lock().unwrap().change(id, change);
    }

    async fn run(&mut self) {
        let interval = self.poll.as_secs().to_string();
        let args = ["--remote-poll-interval", &interval];
        self.daemon = Some(DaemonProcess::spawn(&self.fx, &self.mock, &args).await);
    }

    fn cli(&self, command: &str) {
        let mut cmd = common::air_drive_cmd(&self.fx, &self.mock);
        assert!(cmd.arg(command).status().unwrap().success());
    }

    async fn stop(&mut self) {
        self.daemon.take().unwrap().shutdown().await;
    }

    async fn restart(&mut self) {
        self.stop().await;
        self.run().await;
        tokio::time::sleep(SETTLE).await;
    }

    fn on_drive(&self) -> Files {
        let files = self.mock.state.lock().unwrap().descendants(&self.root_id);
        let live = files.into_iter().filter(|(_, file)| !file.trashed);
        live.map(|(path, file)| (path, String::from_utf8(file.content).unwrap()))
            .collect()
    }

    /// The names of what is in the trash of Drive.
    fn trashed(&self) -> Vec<String> {
        let st = self.mock.state.lock().unwrap();
        let trashed = st.files.values().filter(|file| file.trashed);
        trashed.map(|file| file.name.clone()).collect()
    }

    /// The regular files, and the links with the path of their target, those of a conflict
    /// under the name `<stem>.conflict`.
    fn here(&self) -> (Files, Files) {
        let (mut files, mut links) = (Vec::new(), Vec::new());
        self.list(&self.fx.local_dir, &mut files, &mut links);
        files.sort();
        links.sort();
        (files, links)
    }

    /// What the daemon moves meanwhile can be left out.
    fn list(&self, folder: &Path, files: &mut Files, links: &mut Files) {
        let entries = std::fs::read_dir(folder).into_iter().flatten().flatten();
        for entry in entries.filter(|entry| entry.file_name() != ".air-drive-partial") {
            let path = entry.path();
            let rel = path.strip_prefix(&self.fx.local_dir).unwrap();
            let rel = rel.to_str().unwrap().to_owned();
            let kind = entry.file_type().unwrap();
            if kind.is_symlink() {
                let Ok(target) = std::fs::read_link(&path) else {
                    continue;
                };
                let target = target.strip_prefix(self.outside("")).unwrap();
                let name = match rel.split_once(".conflict-") {
                    Some((stem, _)) => format!("{stem}.conflict"),
                    None => rel,
                };
                links.push((name, target.to_str().unwrap().to_owned()));
            } else if kind.is_dir() {
                self.list(&path, files, links);
            } else {
                files.push((rel, std::fs::read_to_string(&path).unwrap_or_default()));
            }
        }
    }

    fn queued(&self) -> i64 {
        with_state_db(&self.fx, |c| {
            c.query_row("SELECT COUNT(*) FROM pending_operation", [], |r| r.get(0))
                .unwrap()
        })
    }

    fn blocked(&self) -> Option<String> {
        with_state_db(&self.fx, |c| {
            c.query_row("SELECT blocked_kind FROM state_meta", [], |r| r.get(0))
                .unwrap()
        })
    }

    fn conflicts(&self) -> i64 {
        with_state_db(&self.fx, |c| {
            c.query_row("SELECT COUNT(*) FROM conflict_record", [], |r| r.get(0))
                .unwrap()
        })
    }

    /// Wait for both sides to hold `files`, with `links` here.
    async fn settles(&self, files: &[(&str, &str)], links: &[(&str, &str)]) {
        let (files, links) = (owned(files), owned(links));
        let settled = wait_until(T_SETTLED, || async {
            self.here() == (files.clone(), links.clone())
                && self.on_drive() == files
                && self.queued() == 0
        });
        let settled = settled.await;
        let (here, on_drive, queued) = (self.here(), self.on_drive(), self.queued());
        assert!(
            settled,
            "here: {here:?}, Drive: {on_drive:?}, {queued} left"
        );
    }
}

fn owned(pairs: &[(&str, &str)]) -> Files {
    let pairs = pairs.iter();
    pairs
        .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
        .collect()
}

#[tokio::test]
async fn a_link_found_by_the_first_sync_gives_its_name_to_the_file_of_drive() {
    for policy in POLICIES {
        let mut s = Synced::new(policy).await;
        for name in ["same.txt", "other.txt", "dangling.txt"] {
            s.add_file(&s.root_id, name, "theirs");
            s.link(name, name);
        }
        std::fs::write(s.outside("same.txt"), "theirs").unwrap();
        std::fs::write(s.outside("other.txt"), "mine").unwrap();
        let files = ["dangling.txt", "other.txt", "same.txt"].map(|name| (name, "theirs"));
        let links = [
            ("dangling.conflict", "dangling.txt"),
            ("other.conflict", "other.txt"),
            ("same.conflict", "same.txt"),
        ];

        s.run().await;
        s.settles(&files, &links).await;
        assert_eq!(s.conflicts(), 3);
        s.restart().await;
        s.settles(&files, &links).await;
        assert!(s.trashed().is_empty(), "{:?}", s.trashed());
        s.stop().await;
        let mine = std::fs::read_to_string(s.outside("other.txt")).unwrap();
        assert_eq!(mine, "mine");
        assert!(!s.outside("dangling.txt").exists());
    }
}

#[tokio::test]
async fn a_link_gives_its_name_to_a_file_downloaded_by_the_running_daemon() {
    for policy in POLICIES {
        let mut s = Synced::new(policy).await;
        s.run().await;
        std::fs::write(s.outside("same.txt"), "theirs").unwrap();
        for name in ["dangling.txt", "same.txt"] {
            s.link(name, name);
            s.add_file(&s.root_id, name, "theirs");
        }
        let files = [("dangling.txt", "theirs"), ("same.txt", "theirs")];
        let links = [
            ("dangling.conflict", "dangling.txt"),
            ("same.conflict", "same.txt"),
        ];
        s.settles(&files, &links).await;
        assert_eq!(s.conflicts(), 2);
        s.restart().await;
        s.settles(&files, &links).await;
        assert!(s.trashed().is_empty(), "{:?}", s.trashed());
        s.stop().await;
        assert!(!s.outside("dangling.txt").exists());
    }
}

/// The new version is the one the link leads to.
#[tokio::test]
async fn a_link_in_place_of_a_synced_file_gives_its_name_to_the_next_version() {
    let mut s = Synced::new("skip").await;
    let id = s.add_file(&s.root_id, "a.txt", "v0");
    s.run().await;
    s.settles(&[("a.txt", "v0")], &[]).await;
    s.stop().await;
    std::fs::remove_file(s.local("a.txt")).unwrap();
    std::fs::write(s.outside("a.txt"), "v1").unwrap();
    s.link("a.txt", "a.txt");
    s.run().await;
    s.change(&id, |file| file.content = b"v1".to_vec());
    s.settles(&[("a.txt", "v1")], &[("a.conflict", "a.txt")])
        .await;
    s.stop().await;
}

#[tokio::test]
async fn nothing_is_written_through_a_link_at_the_path_of_a_folder_of_drive() {
    for (policy, is_first_sync) in [("skip", true), ("follow", true), ("skip", false)] {
        let mut s = Synced::new(policy).await;
        if !is_first_sync {
            s.run().await;
        }
        std::fs::create_dir(s.outside("d")).unwrap();
        std::fs::write(s.outside("d/sub"), "mine").unwrap();
        s.link("d", "d");
        s.link("gone", "gone");
        let d = s.add_folder("d");
        s.add_file(&d, "a.txt", "theirs");
        let gone = s.add_folder("gone");
        s.add_file(&gone, "b.txt", "theirs");
        let sub = s.mock.insert_folder(Some(&d), "sub");
        s.add_file(&sub, "c.txt", "theirs");
        if is_first_sync {
            s.run().await;
        }
        let files = [
            ("d/a.txt", "theirs"),
            ("d/sub/c.txt", "theirs"),
            ("gone/b.txt", "theirs"),
        ];
        let links = [("d.conflict", "d"), ("gone.conflict", "gone")];
        s.settles(&files, &links).await;
        s.restart().await;
        s.settles(&files, &links).await;
        assert!(s.trashed().is_empty(), "{:?}", s.trashed());
        s.stop().await;
        assert_eq!(std::fs::read_dir(s.outside("d")).unwrap().count(), 1);
        assert_eq!(std::fs::read_to_string(s.outside("d/sub")).unwrap(), "mine");
        assert!(!s.outside("gone").exists());
    }
}

/// The shortcut of a Google Doc is written by the first sync, then by the daemon.
#[tokio::test]
async fn a_link_gives_its_name_to_the_shortcut_of_a_google_doc() {
    let mut s = Synced::new("skip").await;
    let is_written = async |s: &Synced, name: &str| {
        let path = s.local(name);
        wait_until(T_SETTLED, || async {
            path.is_file() && !path.is_symlink() && s.queued() == 0
        })
        .await
    };
    for name in ["first.gdoc", "later.gdoc"] {
        std::fs::write(s.outside(name), "mine").unwrap();
        s.link(name, name);
    }
    s.add_doc("first");
    s.run().await;
    assert!(is_written(&s, "first.gdoc").await, "{:?}", s.here());
    s.add_doc("later");
    assert!(is_written(&s, "later.gdoc").await, "{:?}", s.here());
    s.stop().await;
    let links = [
        ("first.conflict", "first.gdoc"),
        ("later.conflict", "later.gdoc"),
    ];
    assert_eq!(s.here().1, owned(&links));
    for name in ["first.gdoc", "later.gdoc"] {
        assert_eq!(std::fs::read_to_string(s.outside(name)).unwrap(), "mine");
    }
}

/// `a.txt`, `d/b.txt` and `d/sub/c.txt` were synced, then `a.txt` and `d` moved out of the
/// synced folder and replaced by links to them, with the daemon stopped. `gone.txt` was deleted.
async fn moved_out_and_linked(policy: &str) -> (Synced, [String; 5]) {
    let mut s = Synced::new(policy).await;
    let root_id = s.root_id.clone();
    let a = s.add_file(&root_id, "a.txt", "v0");
    let d = s.add_folder("d");
    let b = s.add_file(&d, "b.txt", "v0");
    let sub = s.mock.insert_folder(Some(&d), "sub");
    let c = s.add_file(&sub, "c.txt", "v0");
    s.add_file(&root_id, "gone.txt", "v0");
    let all = ["a.txt", "d/b.txt", "d/sub/c.txt", "gone.txt"].map(|path| (path, "v0"));
    s.run().await;
    s.settles(&all, &[]).await;
    s.stop().await;
    for path in ["a.txt", "d"] {
        s.replace_by_link(path);
    }
    std::fs::remove_file(s.local("gone.txt")).unwrap();
    (s, [a, d, b, sub, c])
}

const LINKS: [(&str, &str); 2] = [("a.conflict", "a.txt"), ("d.conflict", "d")];
const V0: [(&str, &str); 3] = [("a.txt", "v0"), ("d/b.txt", "v0"), ("d/sub/c.txt", "v0")];

#[tokio::test]
async fn links_that_replaced_synced_items_while_stopped_delete_nothing_on_drive() {
    for policy in POLICIES {
        let (mut s, _) = moved_out_and_linked(policy).await;
        s.run().await;
        s.settles(&V0, &LINKS).await;
        s.restart().await;
        s.settles(&V0, &LINKS).await;
        assert_eq!(s.trashed(), ["gone.txt"]);
        s.stop().await;
        for (path, content) in V0 {
            assert_eq!(std::fs::read_to_string(s.outside(path)).unwrap(), content);
        }
    }
}

/// `d/sub` was moved out, and its deletion is still to be sent when the link takes the place of `d`.
#[tokio::test]
async fn what_was_deleted_in_a_folder_replaced_by_a_link_does_not_come_back() {
    let mut s = Synced::new("skip").await;
    let d = s.add_folder("d");
    s.add_file(&d, "b.txt", "v0");
    let sub = s.mock.insert_folder(Some(&d), "sub");
    s.add_file(&sub, "c.txt", "v0");
    s.run().await;
    s.settles(&[("d/b.txt", "v0"), ("d/sub/c.txt", "v0")], &[])
        .await;
    s.cli("pause");
    std::fs::rename(s.local("d/sub"), s.outside("sub")).unwrap();
    let queued = wait_until(T_SETTLED, || async { s.queued() > 0 }).await;
    assert!(queued);
    tokio::time::sleep(SETTLE).await;
    s.stop().await;
    s.replace_by_link("d");
    s.run().await;
    s.settles(&[("d/b.txt", "v0")], &[("d.conflict", "d")])
        .await;
    s.stop().await;
    assert!(!s.local("d/sub").exists());
}

/// `new.txt` and `new` were still to be sent.
#[tokio::test]
async fn nothing_is_created_on_drive_for_links_that_replaced_new_items() {
    let mut s = Synced::new("skip").await;
    s.add_file(&s.root_id, "kept.txt", "v0");
    s.run().await;
    s.settles(&[("kept.txt", "v0")], &[]).await;
    s.cli("pause");
    std::fs::write(s.local("new.txt"), "mine").unwrap();
    std::fs::create_dir(s.local("new")).unwrap();
    std::fs::write(s.local("new/a.txt"), "mine").unwrap();
    let queued = wait_until(T_SETTLED, || async { s.queued() >= 3 }).await;
    assert!(queued, "{} queued", s.queued());
    s.stop().await;
    for path in ["new.txt", "new"] {
        s.replace_by_link(path);
    }
    s.run().await;
    let links = [("new", "new"), ("new.txt", "new.txt")];
    s.settles(&[("kept.txt", "v0")], &links).await;
    s.stop().await;
    let folders = s.mock.state.lock().unwrap();
    assert!(folders.files.values().all(|file| file.name != "new"));
}

/// The link takes the place of the file at once, which is reported as no deletion. A file that
/// Drive gets under its name later is another one.
#[tokio::test]
async fn a_new_file_replaced_by_a_link_leaves_its_name_to_a_file_of_drive() {
    let mut s = Synced::new("skip").await;
    s.run().await;
    s.cli("pause");
    std::fs::write(s.local("a.txt"), "mine").unwrap();
    let queued = wait_until(T_SETTLED, || async { s.queued() > 0 }).await;
    assert!(queued);
    s.link("link", "a.txt");
    std::fs::rename(s.local("link"), s.local("a.txt")).unwrap();
    tokio::time::sleep(SETTLE).await;
    s.cli("resume");
    s.settles(&[], &[("a.txt", "a.txt")]).await;
    s.add_file(&s.root_id, "a.txt", "theirs");
    let links = [("a.conflict", "a.txt")];
    s.settles(&[("a.txt", "theirs")], &links).await;
    s.stop().await;
}

/// Drive got the file, but its answer was lost, when the link takes its place. With the daemon
/// stopped, a poll has reported the file before.
#[tokio::test]
async fn a_file_that_drive_got_without_an_answer_comes_back_beside_the_link() {
    for is_stopped in [false, true] {
        let mut s = Synced::new("skip").await;
        s.run().await;
        s.mock.state.lock().unwrap().creations.answer_lost = true;
        std::fs::write(s.local("a.txt"), "mine").unwrap();
        let is_sent = wait_until(T_SETTLED, || async { !s.on_drive().is_empty() }).await;
        assert!(is_sent);
        s.cli("pause");
        if is_stopped {
            tokio::time::sleep(POLL + SETTLE).await;
            s.stop().await;
        }
        s.link("link", "a.txt");
        std::fs::rename(s.local("link"), s.local("a.txt")).unwrap();
        s.mock.state.lock().unwrap().creations.answer_lost = false;
        if is_stopped {
            s.run().await;
        } else {
            tokio::time::sleep(SETTLE).await;
            s.cli("resume");
        }
        s.settles(&[("a.txt", "mine")], &[("a.conflict", "a.txt")])
            .await;
        s.stop().await;
        assert!(s.trashed().is_empty(), "{:?}", s.trashed());
    }
}

/// Drive got the file, but its answer was lost, and no poll reports it.
#[tokio::test]
async fn a_file_deleted_before_a_link_takes_its_place_is_deleted_on_drive_without_its_answer() {
    let mut s = Synced::new("skip").await;
    s.poll = Duration::from_secs(600);
    s.run().await;
    s.mock.state.lock().unwrap().creations.answer_lost = true;
    std::fs::write(s.local("a.txt"), "mine").unwrap();
    let is_sent = wait_until(T_SETTLED, || async { !s.on_drive().is_empty() }).await;
    assert!(is_sent);
    s.cli("pause");
    // The upload is due again before the deletion is queued, so it goes first.
    tokio::time::sleep(SETTLE).await;
    std::fs::remove_file(s.local("a.txt")).unwrap();
    let is_deleted = wait_until(T_SETTLED, || async { s.queued() == 2 }).await;
    assert!(is_deleted, "{} queued", s.queued());
    s.link("a.txt", "a.txt");
    s.mock.state.lock().unwrap().creations.answer_lost = false;
    s.cli("resume");
    s.settles(&[], &[("a.txt", "a.txt")]).await;
    s.stop().await;
    assert_eq!(s.trashed(), ["a.txt"]);
}

/// The shortcut of a Google Doc is on this computer only.
#[tokio::test]
async fn the_shortcut_of_a_google_doc_replaced_by_a_link_is_written_again() {
    let mut s = Synced::new("skip").await;
    s.add_doc("doc");
    s.run().await;
    let is_written = async |s: &Synced| {
        let path = s.local("doc.gdoc");
        wait_until(T_SETTLED, || async {
            path.is_file() && !path.is_symlink() && s.queued() == 0
        })
        .await
    };
    assert!(is_written(&s).await);
    s.stop().await;
    let shortcut = std::fs::read_to_string(s.local("doc.gdoc")).unwrap();
    s.replace_by_link("doc.gdoc");
    s.run().await;
    assert!(is_written(&s).await, "{:?}", s.here());
    s.stop().await;
    let links = owned(&[("doc.conflict", "doc.gdoc")]);
    assert_eq!(s.here(), (vec![("doc.gdoc".to_owned(), shortcut)], links));
    assert!(s.trashed().is_empty(), "{:?}", s.trashed());
}

/// Another folder of Drive takes the name of the one replaced: neither is renamed there.
#[tokio::test]
async fn a_folder_renamed_as_one_replaced_by_a_link_leaves_it_on_drive() {
    let mut s = Synced::new("skip").await;
    let d = s.add_folder("d");
    s.add_file(&d, "a.txt", "v0");
    let other = s.add_folder("other");
    s.add_file(&other, "b.txt", "v0");
    s.run().await;
    s.settles(&[("d/a.txt", "v0"), ("other/b.txt", "v0")], &[])
        .await;
    s.stop().await;
    s.replace_by_link("d");
    s.change(&other, |folder| folder.name = "d".to_owned());
    s.run().await;
    let is_moved = wait_until(T_SETTLED, || async {
        s.queued() == 0 && !s.local("other").exists()
    });
    assert!(is_moved.await, "{:?} {} left", s.here(), s.queued());
    tokio::time::sleep(SETTLE).await;
    s.stop().await;
    assert_eq!(s.on_drive(), owned(&[("d/a.txt", "v0"), ("d/b.txt", "v0")]));
    assert_eq!(s.here().1, owned(&[("d.conflict", "d")]));
}

/// The new name is the one of a folder that is only here.
#[tokio::test]
async fn a_folder_replaced_by_a_link_is_renamed_on_drive_as_a_local_one() {
    let mut s = Synced::new("skip").await;
    let d = s.add_folder("d");
    s.add_file(&d, "a.txt", "v0");
    s.run().await;
    s.settles(&[("d/a.txt", "v0")], &[]).await;
    s.stop().await;
    s.replace_by_link("d");
    std::fs::create_dir(s.local("to")).unwrap();
    s.change(&d, |folder| folder.name = "to".to_owned());
    s.run().await;
    let is_renamed = wait_until(T_SETTLED, || async {
        s.here().0 == owned(&[("to/a.txt", "v0")]) && s.queued() == 0
    });
    assert!(is_renamed.await, "{:?} {} left", s.here(), s.queued());
    s.stop().await;
    assert!(s.trashed().is_empty(), "{:?}", s.trashed());
    let kept = std::fs::read_to_string(s.outside("d/a.txt")).unwrap();
    assert_eq!(kept, "v0");
}

/// No file is found, but none of them is expected either.
#[tokio::test]
async fn the_start_does_not_wait_for_the_files_of_a_folder_replaced_by_a_link() {
    let mut s = Synced::new("skip").await;
    let d = s.add_folder("d");
    s.add_file(&d, "a.txt", "v0");
    s.run().await;
    s.settles(&[("d/a.txt", "v0")], &[]).await;
    s.stop().await;
    std::fs::remove_dir_all(s.local("d")).unwrap();
    s.link("d", "gone");
    s.run().await;
    s.settles(&[("d/a.txt", "v0")], &[("d.conflict", "gone")])
        .await;
    s.stop().await;
    assert!(s.trashed().is_empty(), "{:?}", s.trashed());
}

/// The files of a folder replaced by a link that is followed are expected, as any other.
#[tokio::test]
async fn the_start_stops_when_no_file_is_found_through_a_link_that_is_followed() {
    let mut s = Synced::new("follow").await;
    let d = s.add_folder("d");
    s.add_file(&d, "a.txt", "v0");
    s.run().await;
    s.settles(&[("d/a.txt", "v0")], &[]).await;
    s.stop().await;
    std::fs::remove_dir_all(s.local("d")).unwrap();
    std::fs::create_dir(s.local("empty")).unwrap();
    std::os::unix::fs::symlink(s.local("empty"), s.local("d")).unwrap();
    let daemon = DaemonProcess::launch(&s.fx, &s.mock, &[]);
    let is_blocked = wait_until(T_SETTLED, || async {
        s.blocked().as_deref() == Some("mapping")
    });
    assert!(is_blocked.await, "{:?}", s.here());
    daemon.shutdown().await;
    assert!(s.trashed().is_empty(), "{:?}", s.trashed());
}

/// The row of the former file still has the path, for the file to come back there.
#[tokio::test]
async fn a_link_gives_its_name_to_a_new_file_named_as_one_trashed_on_drive() {
    let mut s = Synced::new("skip").await;
    let id = s.add_file(&s.root_id, "a.txt", "v0");
    s.add_file(&s.root_id, "kept.txt", "v0");
    s.run().await;
    s.settles(&[("a.txt", "v0"), ("kept.txt", "v0")], &[]).await;
    s.change(&id, |file| file.trashed = true);
    s.settles(&[("kept.txt", "v0")], &[]).await;
    s.link("a.txt", "a.txt");
    s.add_file(&s.root_id, "a.txt", "v1");
    let files = [("a.txt", "v1"), ("kept.txt", "v0")];
    s.settles(&files, &[("a.conflict", "a.txt")]).await;
    s.stop().await;
}

/// What a link leads to is not touched by what becomes, on Drive, of the items it replaced.
#[tokio::test]
async fn changes_made_on_drive_stop_at_a_link() {
    let (mut s, [a, _, b, _, c]) = moved_out_and_linked("skip").await;
    s.change(&a, |file| file.trashed = true);
    s.change(&b, |file| file.trashed = true);
    let root_id = s.root_id.clone();
    s.change(&c, |file| file.parent_id = Some(root_id));
    s.run().await;
    let files = owned(&[("c.txt", "v0")]);
    for is_restarted in [false, true] {
        if is_restarted {
            s.restart().await;
        }
        let settled = wait_until(T_SETTLED, || async {
            s.here().0 == files && s.queued() == 0
        });
        assert!(settled.await, "{:?} {} left", s.here(), s.queued());
        assert_eq!(s.on_drive(), files);
        let targets: Vec<_> = s.here().1.into_iter().map(|(_, target)| target).collect();
        assert_eq!(targets, ["a.txt", "d"]);
    }
    s.stop().await;
    for path in ["a.txt", "d/b.txt", "d/sub/c.txt"] {
        assert_eq!(std::fs::read_to_string(s.outside(path)).unwrap(), "v0");
    }
}

/// The edit was still to be sent when the link took the place of the file.
#[tokio::test]
async fn what_a_link_leads_to_is_not_sent_for_the_file_it_replaced() {
    let mut s = Synced::new("skip").await;
    let root_id = s.root_id.clone();
    s.add_file(&root_id, "a.txt", "v0");
    s.add_file(&root_id, "kept.txt", "v0");
    s.run().await;
    let files = [("a.txt", "v0"), ("kept.txt", "v0")];
    s.settles(&files, &[]).await;
    s.stop().await;
    with_state_db(&s.fx, |c| {
        c.execute(
            "INSERT INTO pending_operation
                (sync_item_id, op, payload, attempts, next_attempt_at, last_error, enqueued_at)
             SELECT id, 'upload', NULL, 0, 0, NULL, 0 FROM sync_item
             WHERE relative_path = 'a.txt'",
            [],
        )
        .unwrap()
    });
    std::fs::remove_file(s.local("a.txt")).unwrap();
    std::fs::write(s.outside("a.txt"), "private").unwrap();
    s.link("a.txt", "a.txt");
    s.run().await;
    let settled = wait_until(T_SETTLED, || async { s.queued() == 0 }).await;
    assert!(settled);
    s.stop().await;
    assert_eq!(s.on_drive(), owned(&files));
}

/// The file is deleted, then its link made, before Drive is told of the deletion.
#[tokio::test]
async fn what_a_link_leads_to_is_not_sent_once_the_file_it_replaced_is_deleted() {
    let mut s = Synced::new("skip").await;
    s.add_file(&s.root_id, "a.txt", "v0");
    s.run().await;
    s.settles(&[("a.txt", "v0")], &[]).await;
    std::fs::write(s.outside("a.txt"), "private").unwrap();
    s.cli("pause");
    std::fs::remove_file(s.local("a.txt")).unwrap();
    let queued = wait_until(T_SETTLED, || async { s.queued() > 0 }).await;
    assert!(queued);
    s.link("a.txt", "a.txt");
    s.cli("resume");
    s.settles(&[], &[("a.txt", "a.txt")]).await;
    std::fs::write(s.outside("a.txt"), "private again").unwrap();
    tokio::time::sleep(SETTLE).await;
    s.settles(&[], &[("a.txt", "a.txt")]).await;
    s.stop().await;
    assert_eq!(s.trashed(), ["a.txt"]);
}

/// The folder comes under the name that a link has, and another one under that of a link in a
/// folder it is merged into.
#[tokio::test]
async fn a_folder_renamed_on_drive_takes_the_name_of_a_link() {
    let mut s = Synced::new("skip").await;
    let from = s.add_folder("from");
    let sub = s.mock.insert_folder(Some(&from), "sub");
    s.add_file(&sub, "a.txt", "v0");
    let other = s.add_folder("other");
    s.add_file(&other, "b.txt", "v0");
    s.run().await;
    s.settles(&[("from/sub/a.txt", "v0"), ("other/b.txt", "v0")], &[])
        .await;
    for target in ["sub", "renamed"] {
        std::fs::create_dir(s.outside(target)).unwrap();
    }
    std::fs::create_dir(s.local("to")).unwrap();
    s.link("to/sub", "sub");
    s.link("renamed", "renamed");
    s.change(&from, |folder| folder.name = "to".to_owned());
    s.change(&other, |folder| folder.name = "renamed".to_owned());
    let links = [("renamed.conflict", "renamed"), ("to/sub.conflict", "sub")];
    let files = owned(&[("renamed/b.txt", "v0"), ("to/sub/a.txt", "v0")]);
    let settled = wait_until(T_SETTLED, || async {
        s.here() == (files.clone(), owned(&links)) && s.queued() == 0
    });
    assert!(settled.await, "{:?} {} left", s.here(), s.queued());
    s.stop().await;
    for target in ["sub", "renamed"] {
        assert_eq!(std::fs::read_dir(s.outside(target)).unwrap().count(), 0);
    }
}
