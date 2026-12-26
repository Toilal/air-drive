//! The downloads of the first sync.
//!
//! The engine writes to a folder of its own ([`staging::first_sync_dir`]), as the synced folder
//! can change at any time while it runs. Each file is then put in place here, over nothing.

use std::path::Path;

use crate::config::SymlinkPolicy;
use crate::engine::staging::{self, Staged};
use crate::engine::{BulkDownload, SyncEngine};
use crate::error::{Error, Result};
use crate::state::items;
use crate::state::mapping::MappingId;

use super::{Db, RemoteEntry, continuous, ensure_same_folder, links, record_synced_item};

/// A batch is over at that many files or bytes, whichever comes first.
const BATCH_FILES: usize = 1000;
const BATCH_BYTES: i64 = 1 << 30;

/// Where the downloads of a first sync go.
pub(super) struct Downloads<'a> {
    pub db: &'a Db,
    pub mapping_id: MappingId,
    pub local_root: &'a Path,
    /// The identity of `local_root` when the first sync started.
    pub folder: (u64, u64),
    pub symlinks: SymlinkPolicy,
}

impl Downloads<'_> {
    /// Download `files`, each of which is alone at its path on Drive, and put them in place batch
    /// after batch.
    pub async fn run(
        &self,
        engine: &dyn SyncEngine,
        remote_root_id: &str,
        files: Vec<&RemoteEntry>,
    ) -> Result<()> {
        let files = self.settle_leftovers(files).await?;
        for batch in batches(&files) {
            let items: Vec<_> = batch
                .iter()
                .map(|file| BulkDownload {
                    remote_id: file.id.clone(),
                    rel_path: file.relative_path.clone(),
                })
                .collect();
            let transfer = engine.bulk_download(&items, remote_root_id, self.local_root);
            match transfer.await {
                Err(error) if is_about_files(&error) => {
                    tracing::warn!(%error, "a part of a batch was not downloaded");
                }
                done => done?,
            }
            ensure_same_folder(self.local_root, self.folder)?;
            for file in batch {
                self.settle(file, self.received(file).await?).await?;
            }
            tracing::info!(files = batch.len(), "a batch of downloads is over");
        }
        staging::discard_first_sync(self.local_root)
    }

    /// Settle the files that an interrupted pass had received and that Drive still has as they
    /// are, and return the others.
    async fn settle_leftovers<'f>(
        &self,
        files: Vec<&'f RemoteEntry>,
    ) -> Result<Vec<&'f RemoteEntry>> {
        let mut left = Vec::new();
        for file in files {
            match self.received(file).await? {
                Some(received) if file.md5.as_ref() == Some(&received.md5) => {
                    self.settle(file, Some(received)).await?;
                }
                _ => left.push(file),
            }
        }
        staging::discard_first_sync(self.local_root)?;
        Ok(left)
    }

    /// The content received for `file`, if it can be read and synced to the disk. A full disk
    /// is about every file.
    async fn received(&self, file: &RemoteEntry) -> Result<Option<Staged>> {
        let path = staging::first_sync_dir(self.local_root).join(&file.relative_path);
        if !path.is_file() {
            return Ok(None);
        }
        match Staged::new(path).await {
            Err(Error::Io(e)) if e.kind() != std::io::ErrorKind::StorageFull => {
                tracing::warn!(relative_path = %file.relative_path, error = %e, "what was received is lost");
                Ok(None)
            }
            received => received.map(Some),
        }
    }

    /// Put a file in place and record it, with the content received. When it was not received, or
    /// cannot be put there, its download is queued: the daemon compares it with the local file
    /// that has its name by then, if any.
    async fn settle(&self, file: &RemoteEntry, received: Option<Staged>) -> Result<()> {
        let path = &file.relative_path;
        let Some(received) = received else {
            tracing::warn!(relative_path = %path, "not received in the bulk transfer, queued");
            return self.queue(file).await;
        };
        if !self.forget_former(file).await? {
            return Ok(());
        }
        if let Err(error) = self.place(&received, path).await {
            tracing::warn!(relative_path = %path, %error, "not put in place, queued");
            return self.queue(file).await;
        }
        let (id, md5) = (Some(file.id.clone()), received.md5.clone());
        record_synced_item(self.db, self.mapping_id, path, id, received.size, md5).await
    }

    /// Its folder can have been deleted, or replaced by a link, meanwhile.
    async fn place(&self, received: &Staged, path: &str) -> Result<()> {
        if let Some(link) = links::find(self.local_root, path, self.symlinks) {
            return Err(Error::Mapping(format!("{link} is a link")));
        }
        let local = self.local_root.join(path);
        if let Some(folder) = local.parent() {
            staging::create_folders(folder).await?;
        }
        received.promote(&local, None).await
    }

    /// Queue the download of a file, as for one that is new on Drive.
    pub async fn queue(&self, file: &RemoteEntry) -> Result<()> {
        let Some(md5) = &file.md5 else {
            return Ok(());
        };
        if !self.forget_former(file).await? {
            return Ok(());
        }
        let (path, id) = (&file.relative_path, &file.id);
        continuous::import_file(self.db, self.mapping_id, path, id, file.size, md5).await
    }

    /// Drop the row that an interrupted pass left for `file`. `false` when the row at its path
    /// is that of another item of the same name on Drive, which keeps the path.
    async fn forget_former(&self, file: &RemoteEntry) -> Result<bool> {
        let conn = self.db.connection();
        let row = items::get_by_relative_path(conn, self.mapping_id, &file.relative_path).await?;
        let Some(row) = row else {
            return Ok(true);
        };
        let is_same = row.remote_id.as_ref() == Some(&file.id);
        if is_same {
            items::delete(conn, row.id).await?;
        } else {
            let path = &file.relative_path;
            tracing::warn!(relative_path = %path, id = %file.id, "another item has this name, stays on Drive only");
        }
        Ok(is_same)
    }
}

/// Whether a transfer failed for some of its files only: the others are not to wait for them.
fn is_about_files(error: &Error) -> bool {
    use Error::{Drive, DriveHttp, Rclone};
    matches!(error, Drive(_) | DriveHttp { .. } | Rclone { .. }) && !error.is_access_failure()
}

fn batches<'a, 'f>(files: &'a [&'f RemoteEntry]) -> Vec<&'a [&'f RemoteEntry]> {
    let mut batches = Vec::new();
    let (mut start, mut bytes) = (0, 0i64);
    for (i, file) in files.iter().enumerate() {
        let is_full = i - start == BATCH_FILES || bytes.saturating_add(file.size) > BATCH_BYTES;
        if i > start && is_full {
            batches.push(&files[start..i]);
            (start, bytes) = (i, 0);
        }
        bytes = bytes.saturating_add(file.size);
    }
    if start < files.len() {
        batches.push(&files[start..]);
    }
    batches
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::staging::tests::{fail_to_sync, synced_in};
    use crate::state::items::{ItemState, SyncItem};
    use crate::state::ops::{self, Operation};
    use crate::state::{accounts, mapping};

    fn on_drive(path: &str, id: &str, content: &str) -> RemoteEntry {
        use md5::{Digest, Md5};
        RemoteEntry {
            relative_path: path.to_owned(),
            id: id.to_owned(),
            is_dir: false,
            size: content.len() as i64,
            md5: Some(hex::encode(Md5::digest(content))),
            mime_type: "text/plain".to_owned(),
        }
    }

    struct Fixture {
        db: Db,
        mapping_id: MappingId,
        tmp: tempfile::TempDir,
        root: std::path::PathBuf,
    }

    impl Fixture {
        async fn new() -> Self {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path().join("root");
            std::fs::create_dir(&root).unwrap();
            let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
            let conn = db.connection();
            let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
            let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1)
                .await
                .unwrap();
            Self {
                db,
                mapping_id,
                tmp,
                root,
            }
        }

        fn downloads(&self) -> Downloads<'_> {
            Downloads {
                db: &self.db,
                mapping_id: self.mapping_id,
                local_root: &self.root,
                folder: super::super::identity_of(&self.root).unwrap(),
                symlinks: SymlinkPolicy::Skip,
            }
        }

        fn receive(&self, path: &str, content: &str) {
            self.write(&format!(".air-drive-partial/first-sync/{path}"), content);
        }

        fn write(&self, path: &str, content: &str) {
            let path = self.root.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        }

        fn read(&self, path: &str) -> String {
            std::fs::read_to_string(self.root.join(path)).unwrap_or_default()
        }

        async fn synced(&self, path: &str, id: &str) {
            let (id, md5) = (Some(id.to_owned()), "v0".to_owned());
            record_synced_item(&self.db, self.mapping_id, path, id, 2, md5)
                .await
                .unwrap();
        }

        async fn row(&self, path: &str) -> SyncItem {
            let row = items::get_by_relative_path(self.db.connection(), self.mapping_id, path);
            row.await.unwrap().unwrap()
        }

        async fn queued(&self) -> Vec<(String, Operation)> {
            let conn = self.db.connection();
            let mut queued = Vec::new();
            for op in ops::all(conn).await.unwrap() {
                let row = items::get_by_id(conn, op.sync_item_id).await.unwrap();
                queued.push((row.unwrap().relative_path, op.op));
            }
            queued
        }

        async fn settle(&self, file: &RemoteEntry) {
            let downloads = self.downloads();
            let received = downloads.received(file).await.unwrap();
            downloads.settle(file, received).await.unwrap();
        }
    }

    #[test]
    fn a_batch_is_over_at_a_number_of_files_or_of_bytes() {
        let sizes_of = |sizes: &[i64]| {
            let files: Vec<_> = sizes
                .iter()
                .map(|size| RemoteEntry {
                    size: *size,
                    ..on_drive("a", "a", "")
                })
                .collect();
            let files: Vec<_> = files.iter().collect();
            let batches = batches(&files);
            batches.iter().map(|batch| batch.len()).collect::<Vec<_>>()
        };
        assert!(sizes_of(&[]).is_empty());
        assert_eq!(sizes_of(&[1; BATCH_FILES]), [BATCH_FILES]);
        assert_eq!(
            sizes_of(&[1; 2 * BATCH_FILES + 1]),
            [BATCH_FILES, BATCH_FILES, 1]
        );
        assert_eq!(sizes_of(&[BATCH_BYTES - 1, 1, 1]), [2, 1]);
        assert_eq!(sizes_of(&[1, 2 * BATCH_BYTES, 1, 1]), [1, 1, 2]);
        assert_eq!(sizes_of(&[2 * BATCH_BYTES, i64::MAX, 1]), [1, 1, 1]);
    }

    #[tokio::test]
    async fn a_file_is_put_in_place_and_recorded_as_it_was_received() {
        let fx = Fixture::new().await;
        fx.synced("again.txt", "again").await;
        for path in ["again.txt", "deleted/sub/a.txt"] {
            let id = path.split('.').next().unwrap();
            fx.receive(path, "edited since the listing");
            let staged = staging::first_sync_dir(&fx.root).join(path);
            let modified = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000_000);
            let file = std::fs::File::options().append(true).open(&staged);
            file.unwrap().set_modified(modified).unwrap();

            fx.settle(&on_drive(path, id, "listed")).await;

            assert!(!staged.exists());
            assert_eq!(fx.read(path), "edited since the listing");
            let placed = std::fs::metadata(fx.root.join(path)).unwrap();
            assert_eq!(placed.modified().unwrap(), modified);
            let received = on_drive(path, id, "edited since the listing");
            let row = fx.row(path).await;
            assert_eq!(row.state, ItemState::Synced);
            assert_eq!(row.remote_id.as_deref(), Some(id));
            assert_eq!((row.size, row.md5), (Some(received.size), received.md5));
        }
        assert_eq!(fx.queued().await, []);
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_put_in_place_is_queued_for_download() {
        let fx = Fixture::new().await;
        std::fs::create_dir(fx.root.join("a_folder.txt")).unwrap();
        fx.write("a_file", "mine");
        fx.write("mine.txt", "mine");
        fx.synced("again.txt", "again.txt").await;
        fx.write("again.txt", "mine");
        let outside = fx.tmp.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        std::os::unix::fs::symlink(fx.tmp.path().join("gone"), fx.root.join("a_link.txt")).unwrap();
        std::os::unix::fs::symlink(&outside, fx.root.join("a_link")).unwrap();
        let paths = [
            "a_folder.txt",
            "a_file/a.txt",
            "a_link.txt",
            "a_link/a.txt",
            "mine.txt",
            "again.txt",
        ];
        for path in paths {
            fx.receive(path, "theirs");
            fx.settle(&on_drive(path, path, "theirs")).await;
        }
        assert!(fx.root.join("a_folder.txt").is_dir());
        for path in ["a_file", "mine.txt", "again.txt"] {
            assert_eq!(fx.read(path), "mine");
        }
        assert!(fx.root.join("a_link.txt").is_symlink());
        assert_eq!(std::fs::read_dir(outside).unwrap().count(), 0);
        for path in paths {
            assert!(fx.row(path).await.is_import_pending());
        }
        let expected = paths.map(|p| (p.to_owned(), Operation::Download));
        assert_eq!(fx.queued().await, expected);
    }

    #[tokio::test]
    async fn a_file_is_on_the_disk_before_it_is_recorded() {
        let fx = Fixture::new().await;
        fx.receive("d/a.txt", "theirs");
        let stop = "CREATE TRIGGER stop BEFORE INSERT ON sync_item
                    BEGIN SELECT RAISE(ABORT, 'stopped'); END";
        let conn = fx.db.connection();
        conn.call(move |c| Ok(c.execute_batch(stop)?))
            .await
            .unwrap();
        let (downloads, file) = (fx.downloads(), on_drive("d/a.txt", "a", "theirs"));
        let received = downloads.received(&file).await.unwrap();
        downloads.settle(&file, received).await.unwrap_err();
        let expected = [".air-drive-partial/first-sync/d/a.txt", "", "d"];
        assert_eq!(synced_in(&fx.root), expected);
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_on_the_disk_is_queued_for_download() {
        let fx = Fixture::new().await;
        fx.receive("a.txt", "theirs");
        fail_to_sync(&staging::first_sync_dir(&fx.root).join("a.txt"));
        fx.settle(&on_drive("a.txt", "a", "theirs")).await;
        assert!(!fx.root.join("a.txt").exists());
        assert!(fx.row("a.txt").await.is_import_pending());
        let expected = [("a.txt".to_owned(), Operation::Download)];
        assert_eq!(fx.queued().await, expected);
    }

    /// A pass that runs again finds the rows of the one that was interrupted.
    #[tokio::test]
    async fn a_missing_download_is_queued_once_whatever_row_it_had() {
        let fx = Fixture::new().await;
        fx.synced("synced.txt", "f").await;
        fx.synced("namesake.txt", "other").await;

        for (path, id) in [("synced.txt", "f"), ("new.txt", "n"), ("namesake.txt", "s")] {
            for _ in 0..2 {
                fx.settle(&on_drive(path, id, "v1")).await;
            }
        }

        let expected = ["synced.txt", "new.txt"].map(|p| (p.to_owned(), Operation::Download));
        assert_eq!(fx.queued().await, expected);
        for (path, _) in expected {
            let row = fx.row(&path).await;
            assert!(row.is_import_pending() && row.md5 == on_drive("", "", "v1").md5);
        }
        fx.receive("namesake.txt", "v1");
        fx.settle(&on_drive("namesake.txt", "s", "v1")).await;
        let namesake = fx.row("namesake.txt").await;
        assert_eq!(namesake.remote_id.as_deref(), Some("other"));
        assert_eq!(namesake.state, ItemState::Synced);
        assert!(!fx.root.join("namesake.txt").exists());
    }

    #[test]
    fn an_outage_is_not_about_the_files() {
        let http = |status| DriveHttp {
            status,
            body: String::new(),
        };
        use Error::{Drive, DriveHttp, Io, Network, Oauth, Rclone};
        let stderr = String::new();
        for error in [
            http(403),
            http(404),
            Drive(String::new()),
            Rclone { stderr },
        ] {
            assert!(is_about_files(&error), "{error}");
        }
        let full = Io(std::io::ErrorKind::StorageFull.into());
        for error in [
            http(429),
            http(503),
            Network(String::new()),
            Oauth(String::new()),
            full,
        ] {
            assert!(!is_about_files(&error), "{error}");
        }
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_downloaded_holds_nothing_back_unlike_an_outage() {
        use crate::drive::auth::StaticToken;
        use crate::drive::http::DriveHttp;
        use crate::engine::http::HttpEngine;
        use wiremock::matchers::path;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        for (status, goes_on) in [(403, true), (404, true), (401, false)] {
            let fx = Fixture::new().await;
            let drive = MockServer::builder().start().await;
            for (id, status) in [("bad", status), ("a", 200), ("b", 200)] {
                Mock::given(path(format!("/files/{id}")))
                    .respond_with(ResponseTemplate::new(status).set_body_string(id))
                    .mount(&drive)
                    .await;
            }
            let token = std::sync::Arc::new(StaticToken::new("t"));
            let http = DriveHttp::with_bases(token, drive.uri(), drive.uri()).unwrap();
            let engine = HttpEngine::new(http, crate::config::RemoteDeleteMode::Trash);
            let mut files = ["a", "bad", "b"].map(|id| on_drive(id, id, id));
            files[1].size = BATCH_BYTES - 1;
            files[2].size = BATCH_BYTES;

            let downloads = fx.downloads();
            let done = downloads.run(&engine, "rid", files.iter().collect()).await;

            assert_eq!(done.is_ok(), goes_on, "{status}: {done:?}");
            if goes_on {
                assert_eq!((fx.read("a"), fx.read("b")), ("a".into(), "b".into()));
                assert_eq!(fx.queued().await, [("bad".into(), Operation::Download)]);
            } else {
                assert_eq!(fx.queued().await, []);
                assert_eq!(fx.read("b"), "");
            }
        }
    }

    #[tokio::test]
    async fn only_what_drive_still_has_is_taken_from_an_interrupted_batch() {
        let fx = Fixture::new().await;
        fx.receive("same.txt", "v0");
        fx.receive("changed.txt", "v0");
        fx.receive("deleted.txt", "v0");
        fx.receive("now_a_file/a.txt", "v0");
        fx.receive("now_a_folder", "v0");
        let files = [
            on_drive("same.txt", "same", "v0"),
            on_drive("changed.txt", "changed", "v1"),
            on_drive("now_a_file", "file", "v0"),
            on_drive("now_a_folder/a.txt", "a", "v0"),
        ];
        let downloads = fx.downloads();
        let left = downloads.settle_leftovers(files.iter().collect()).await;
        let left: Vec<_> = left.unwrap().iter().map(|f| f.id.as_str()).collect();
        assert_eq!(left, ["changed", "file", "a"]);
        assert!(!staging::first_sync_dir(&fx.root).exists());
        assert_eq!(fx.read("same.txt"), "v0");
        let rows = items::list_for_mapping(fx.db.connection(), fx.mapping_id).await;
        assert_eq!(rows.unwrap().len(), 1);
    }
}
