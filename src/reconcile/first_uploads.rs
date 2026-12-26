//! The uploads of the first sync: the files that Drive did not have when it was listed.
//!
//! The listing can be hours old by then, so each name is looked up again just before its file is
//! created. What cannot be settled here is queued for `upload`, which the dispatcher carries out
//! once the first sync is over.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior, interval_at};

use crate::config::SymlinkPolicy;
use crate::drive::http::DriveHttp;
use crate::drive::metadata;
use crate::engine::{RemoteFile, SyncEngine, staging};
use crate::error::{Error, Result};
use crate::reconcile::{continuous, fingerprint, links, record_synced_item, split_parent};
use crate::state::Db;
use crate::state::mapping::MappingId;
use crate::state::ops::{self, Creation, UploadPayload};

/// How many files are uploaded at the same time. Each one takes three requests or more, which
/// [`DriveHttp`] paces to stay within the quota: more of them would only wait.
const AT_A_TIME: usize = 8;

/// How many ids are asked for in one request, of the 1000 that Drive allows.
const IDS_PER_REQUEST: usize = 100;

const PROGRESS_INTERVAL: Duration = Duration::from_secs(10);

/// How long a folder that was found in its place on Drive is taken to be there.
const FOLDER_CHECK_INTERVAL: Duration = Duration::from_secs(10);

/// The folders looked up, by path: when, and their id if they are in their place.
type LookedUp = HashMap<String, (Instant, Option<String>)>;

/// Where the files come from, and go to.
pub(super) struct FirstUploads<'a> {
    pub http: &'a DriveHttp,
    pub engine: &'a Arc<dyn SyncEngine>,
    pub db: &'a Db,
    pub mapping_id: MappingId,
    pub local_root: &'a Path,
    pub symlinks: SymlinkPolicy,
    /// The ids of the folders of Drive when it was listed, by path. That of the synced folder
    /// is at `""`.
    pub folders: &'a HashMap<String, String>,
}

impl FirstUploads<'_> {
    /// Create the files at `paths` on Drive, and record each one as soon as it is there.
    ///
    /// A file is queued for `upload` instead when Drive has one of its name by now, when its
    /// folder is not in its place there any more, or when it fails for a reason of its own. When
    /// Drive cannot be used at all, the error is returned and the uploads under way are dropped.
    pub async fn run(&self, paths: Vec<String>) -> Result<()> {
        let total = paths.len();
        let mut waiting = paths.into_iter();
        let mut looked_up = LookedUp::new();
        let mut ids = Vec::new();
        let mut under_way = JoinSet::new();
        let (mut done, mut bytes) = (0usize, 0i64);
        let mut progress = interval_at(Instant::now() + PROGRESS_INTERVAL, PROGRESS_INTERVAL);
        progress.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            while under_way.len() < AT_A_TIME
                && let Some(path) = waiting.next()
            {
                if links::find(self.local_root, &path, self.symlinks).is_some() {
                    tracing::info!(relative_path = %path, "replaced by a link, not uploaded");
                    done += 1;
                    continue;
                }
                let (parent, _) = split_parent(&path);
                let Some(parent_id) = self.folder_in_place(parent, &mut looked_up).await? else {
                    tracing::info!(relative_path = %path, "its folder has left its place on Drive, queued");
                    self.queue(&path, None).await?;
                    done += 1;
                    continue;
                };
                if ids.is_empty() {
                    let count = IDS_PER_REQUEST.min(waiting.len() + 1);
                    ids = metadata::generate_ids(self.http, count).await?;
                }
                let Some(id) = ids.pop() else {
                    return Err(Error::Drive("files.generateIds gave no id".into()));
                };
                let (http, engine) = (self.http.clone(), self.engine.clone());
                let local_root = self.local_root.to_owned();
                under_way.spawn(async move {
                    let mut sent = None;
                    let (_, name) = split_parent(&path);
                    let target = (parent_id.as_str(), name, id.as_str());
                    let created = create(
                        &http,
                        engine.as_ref(),
                        (&local_root, &path),
                        target,
                        &mut sent,
                    )
                    .await;
                    let sent = sent.map(|md5| Sent { id, md5 });
                    (path, sent, created)
                });
            }
            tokio::select! {
                joined = under_way.join_next() => {
                    let Some(joined) = joined else { break };
                    let (path, sent, created) = joined.map_err(std::io::Error::from)?;
                    done += 1;
                    bytes += self.settle(&path, sent, created).await?;
                }
                _ = progress.tick() => {
                    tracing::info!(done, total, bytes, "initial reconciliation: uploading");
                }
            }
        }
        if total > 0 {
            tracing::info!(done, total, bytes, "initial reconciliation: uploads over");
        }
        Ok(())
    }

    /// The id of the folder at `path`, if it is still there on Drive: neither it nor a folder
    /// above it was renamed, moved or deleted since Drive was listed.
    async fn folder_in_place(&self, path: &str, known: &mut LookedUp) -> Result<Option<String>> {
        let ends = path.match_indices('/').map(|(at, _)| at);
        let ends = ends.chain((!path.is_empty()).then_some(path.len()));
        let mut above: Option<String> = None;
        for folder in std::iter::once("").chain(ends.map(|end| &path[..end])) {
            let id = match known.get(folder) {
                Some((at, id)) if at.elapsed() < FOLDER_CHECK_INTERVAL => id.clone(),
                _ => {
                    let id = self.look_up(folder, above.as_deref()).await?;
                    known.insert(folder.to_owned(), (Instant::now(), id.clone()));
                    id
                }
            };
            if id.is_none() {
                return Ok(None);
            }
            above = id;
        }
        Ok(above)
    }

    /// The id of `folder` if it is still in the one `above`.
    async fn look_up(&self, folder: &str, above: Option<&str>) -> Result<Option<String>> {
        let Some(id) = self.folders.get(folder) else {
            return Ok(None);
        };
        let found = match metadata::find_live(self.http, id).await {
            Ok(found) => found,
            Err(e) => {
                self.check_access(&e).await?;
                tracing::warn!(folder, error = %e, "folder not found on Drive");
                None
            }
        };
        let (_, name) = split_parent(folder);
        let in_place = found.filter(|found| above.is_none_or(|above| found.is_at(above, name)));
        Ok(in_place.map(|found| found.meta.id))
    }

    /// Record or queue the file at `path`, `created` being what became of it, and `sent` what
    /// Drive may have got. Returns how many bytes it got.
    async fn settle(
        &self,
        path: &str,
        sent: Option<Sent>,
        created: Result<Option<RemoteFile>>,
    ) -> Result<i64> {
        match created {
            Ok(Some(file)) => {
                let (id, size) = (Some(file.id), file.size);
                let md5 = file.md5.or(sent.map(|sent| sent.md5)).unwrap_or_default();
                record_synced_item(self.db, self.mapping_id, path, id, size, md5).await?;
                Ok(size)
            }
            Ok(None) => {
                tracing::info!(relative_path = %path, "its name was taken on Drive meanwhile, queued");
                self.queue(path, None).await?;
                Ok(0)
            }
            Err(e) => {
                self.check_access(&e).await?;
                tracing::warn!(relative_path = %path, error = %e, "not uploaded, queued");
                self.queue(path, sent).await?;
                Ok(0)
            }
        }
    }

    /// Fail when `error` is not about the file, but tells that Drive cannot be used. Drive can
    /// answer 5xx about one item only, so it is asked for something else.
    async fn check_access(&self, error: &Error) -> Result<()> {
        if let Error::Oauth(why) = error {
            return Err(Error::Oauth(why.clone()));
        }
        if error.is_transient()
            && let Err(e) = self.http.probe().await
            && e.is_access_failure()
        {
            return Err(e);
        }
        Ok(())
    }

    /// Queue the upload of the file at `path`, if it is still there. `sent` is what Drive may
    /// have got.
    async fn queue(&self, path: &str, sent: Option<Sent>) -> Result<()> {
        if !self.local_root.join(path).is_file()
            || links::find(self.local_root, path, self.symlinks).is_some()
        {
            return Ok(());
        }
        let payload = sent.map(|Sent { id, md5 }| {
            let path = path.to_owned();
            ops::encode_payload(&UploadPayload {
                creates: Some(Creation { id, path }),
                sent: vec![md5],
            })
        });
        continuous::queue_new_file(self.db, self.mapping_id, path, payload.as_deref()).await
    }
}

/// What Drive was given, whatever it answered.
struct Sent {
    id: String,
    md5: String,
}

/// Create the `(folder id, name, id)` given from the content at `local`. `None` when Drive has a
/// file of that name there already. `sent` gets the md5 of the content just before Drive is given it.
async fn create(
    http: &DriveHttp,
    engine: &dyn SyncEngine,
    (local_root, path): (&Path, &str),
    (parent_id, name, id): (&str, &str, &str),
    sent: &mut Option<String>,
) -> Result<Option<RemoteFile>> {
    let found = metadata::children_named(http, parent_id, name).await?;
    if found.iter().any(|namesake| namesake.md5.is_some()) {
        return Ok(None);
    }
    let local = local_root.join(path);
    let (_, md5) = fingerprint::compute_local(&local).await?;
    let in_place = staging::sync_in_place(&local, local_root).await;
    *sent = Some(md5.clone());
    let created = engine.upload(&local, parent_id, name, id).await?;
    if created.md5.as_ref().is_some_and(|stored| *stored != md5) {
        // It was edited meanwhile.
        in_place.sync_edits().await;
    }
    Ok(Some(created))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use tokio::sync::Barrier;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::drive::auth::StaticToken;
    use crate::engine::staging::Staged;
    use crate::engine::staging::tests::{fail_to_sync, synced_in};
    use crate::engine::{BulkDownload, Deleted, Updated};
    use crate::state::items::{self, ItemState};
    use crate::state::ops::Operation;
    use crate::state::{accounts, mapping};

    type Answer = fn(&str) -> Result<Option<&'static str>>;

    /// An engine that only uploads: Drive gets the md5 that `answer` tells for each name. With
    /// a `gate`, the uploads wait for each other there.
    struct Uploads {
        answer: Answer,
        gate: Option<Barrier>,
        /// How many there are now, and the most there were.
        under_way: Mutex<(usize, usize)>,
    }

    #[async_trait::async_trait]
    impl SyncEngine for Uploads {
        async fn upload(&self, _: &Path, _: &str, name: &str, id: &str) -> Result<RemoteFile> {
            {
                let mut under_way = self.under_way.lock().unwrap();
                under_way.0 += 1;
                under_way.1 = under_way.1.max(under_way.0);
            }
            if let Some(gate) = &self.gate {
                gate.wait().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            self.under_way.lock().unwrap().0 -= 1;
            Ok(RemoteFile {
                id: id.to_owned(),
                mime: String::new(),
                size: 7,
                md5: (self.answer)(name)?.map(str::to_owned),
            })
        }
        async fn update(&self, _: &str, _: &Path, _: &[String]) -> Result<Updated> {
            unimplemented!()
        }
        async fn download(&self, _: &str, _: &Path) -> Result<Staged> {
            unimplemented!()
        }
        async fn move_remote(&self, _: &str, _: &str, _: &str) -> Result<()> {
            unimplemented!()
        }
        async fn delete_remote(&self, _: &str, _: Option<&[String]>) -> Result<Deleted> {
            unimplemented!()
        }
        async fn create_dir_remote(&self, _: &str, _: &str) -> Result<RemoteFile> {
            unimplemented!()
        }
        async fn remove_dir_remote(&self, _: &str) -> Result<()> {
            unimplemented!()
        }
        async fn bulk_download(&self, _: &[BulkDownload], _: &str, _: &Path) -> Result<()> {
            unimplemented!()
        }
    }

    struct Fixture {
        drive: MockServer,
        dir: tempfile::TempDir,
        db: Db,
        mapping_id: MappingId,
        engine: Arc<Uploads>,
    }

    impl Fixture {
        /// Drive answers `about` to a probe, and has no file.
        async fn new(about: u16, answer: Answer) -> Self {
            Self::gated(about, answer, None).await
        }

        async fn gated(about: u16, answer: Answer, gate: Option<Barrier>) -> Self {
            let drive = MockServer::builder().start().await;
            let ids: Vec<_> = (0..IDS_PER_REQUEST).map(|i| format!("id-{i}")).collect();
            let folder = |id: &str, name: &str, parents: &[&str], trashed: bool| {
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "id": id, "name": name, "parents": parents, "trashed": trashed,
                }))
            };
            for (at, answer) in [
                ("/about", ResponseTemplate::new(about)),
                (
                    "/files/folder",
                    folder("folder", "Sync", &["my-drive"], false),
                ),
                ("/files/d", folder("d", "d", &["folder"], false)),
                ("/files/sub", folder("sub", "sub", &["d"], false)),
                (
                    "/files/trashed",
                    folder("trashed", "trashed", &["folder"], true),
                ),
                (
                    "/files/renamed",
                    folder("renamed", "other", &["folder"], false),
                ),
                (
                    "/files/moved",
                    folder("moved", "moved", &["elsewhere"], false),
                ),
                ("/files/below", folder("below", "below", &["moved"], false)),
                ("/files/gone", ResponseTemplate::new(404)),
                ("/files/failing", ResponseTemplate::new(400)),
                (
                    "/files",
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({ "files": [] })),
                ),
            ] {
                let mock = Mock::given(method("GET")).and(path(at));
                mock.respond_with(answer).mount(&drive).await;
            }
            Mock::given(path("/files/generateIds"))
                .respond_with(move |request: &wiremock::Request| {
                    let count = request.url.query_pairs().find(|(k, _)| k == "count");
                    let count: usize = count.unwrap().1.parse().unwrap();
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!({ "ids": ids[..count] }))
                })
                .mount(&drive)
                .await;
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("state.db")).await.unwrap();
            let conn = db.connection();
            let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
            let mapping_id = mapping::upsert(conn, account, "/home/alice", "rid", None, None, 1);
            let mapping_id = mapping_id.await.unwrap();
            let under_way = Mutex::default();
            let engine = Arc::new(Uploads {
                answer,
                gate,
                under_way,
            });
            Self {
                drive,
                dir,
                db,
                mapping_id,
                engine,
            }
        }

        /// Upload `names`, all of which are on the disk but `gone.txt`.
        async fn run(&self, names: &[&str]) -> Result<()> {
            for name in names.iter().filter(|name| **name != "gone.txt") {
                let local = self.dir.path().join(name);
                std::fs::create_dir_all(local.parent().unwrap()).unwrap();
                std::fs::write(local, "content").unwrap();
            }
            self.upload(names.iter().map(|name| (*name).to_owned()).collect())
                .await
        }

        async fn upload(&self, paths: Vec<String>) -> Result<()> {
            let folders = [
                ("", "folder"),
                ("d", "d"),
                ("d/sub", "sub"),
                ("trashed", "trashed"),
                ("renamed", "renamed"),
                ("moved", "moved"),
                ("moved/below", "below"),
                ("gone", "gone"),
                ("failing", "failing"),
            ];
            let folders = folders.map(|(path, id)| (path.to_owned(), id.to_owned()));
            let token = Arc::new(StaticToken::new("t"));
            let http = DriveHttp::with_bases(token, self.drive.uri(), self.drive.uri()).unwrap();
            let engine: Arc<dyn SyncEngine> = self.engine.clone();
            let uploads = FirstUploads {
                http: &http,
                engine: &engine,
                db: &self.db,
                mapping_id: self.mapping_id,
                local_root: self.dir.path(),
                symlinks: SymlinkPolicy::Skip,
                folders: &HashMap::from(folders),
            };
            uploads.run(paths).await
        }

        /// The paths queued for upload, each with the id it may have been created with.
        async fn queued(&self) -> Vec<(String, Option<String>)> {
            let conn = self.db.connection();
            let mut queued = Vec::new();
            for op in ops::all(conn).await.unwrap() {
                assert_eq!(op.op, Operation::Upload);
                let item = items::get_by_id(conn, op.sync_item_id).await.unwrap();
                let creation = ops::creation_of(conn, op.sync_item_id).await.unwrap();
                queued.push((item.unwrap().relative_path, creation.map(|c| c.id)));
            }
            queued
        }

        async fn row(&self, path: &str) -> Option<items::SyncItem> {
            let conn = self.db.connection();
            let row = items::get_by_relative_path(conn, self.mapping_id, path).await;
            row.unwrap()
        }
    }

    #[tokio::test]
    async fn a_file_is_on_the_disk_before_it_is_sent() {
        let once = ["d/a.txt", "d", ""];
        let f = Fixture::new(200, |_| Err(Error::Mapping("not sent".into()))).await;
        f.run(&["d/a.txt"]).await.unwrap();
        assert_eq!(synced_in(f.dir.path()), once);

        // Drive got an edit made after the file was hashed.
        let f = Fixture::new(200, |_| Ok(Some("edited"))).await;
        f.run(&["d/a.txt"]).await.unwrap();
        let edited = [&once[..], &once, &["d/a.txt and its filesystem"]].concat();
        assert_eq!(synced_in(f.dir.path()), edited);
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_synced_to_the_disk_is_sent() {
        let f = Fixture::new(200, |_| Ok(None)).await;
        fail_to_sync(&f.dir.path().join("a.txt"));
        f.run(&["a.txt"]).await.unwrap();
        assert!(f.queued().await.is_empty());
        assert!(f.row("a.txt").await.unwrap().remote_id.is_some());
    }

    #[tokio::test]
    async fn files_go_8_at_a_time_and_their_ids_are_asked_for_together() {
        let f = Fixture::gated(200, |_| Ok(Some("sent")), Some(Barrier::new(8))).await;
        let names: Vec<_> = (0..24).map(|i| format!("{i}.txt")).collect();
        let paths: Vec<_> = names.iter().map(String::as_str).collect();
        let done = tokio::time::timeout(Duration::from_secs(30), f.run(&paths));
        done.await.unwrap().unwrap();
        assert_eq!(f.engine.under_way.lock().unwrap().1, 8);
        assert!(f.queued().await.is_empty());
        for name in &names {
            assert!(f.row(name).await.unwrap().remote_id.is_some());
        }
        let requests = f.drive.received_requests().await.unwrap();
        let counts: Vec<_> = requests
            .iter()
            .filter(|r| r.url.path() == "/files/generateIds")
            .map(|r| r.url.query().unwrap().to_owned())
            .collect();
        assert_eq!(counts, ["count=24&fields=ids"]);
    }

    const CONTENT_MD5: &str = "9a0364b9e99bb480dd25e1f0284c8555";

    /// The content can be edited while it is sent.
    #[tokio::test]
    async fn a_row_tells_what_drive_got() {
        let f = Fixture::new(200, |name| Ok((name == "a.txt").then_some("sent"))).await;
        f.run(&["a.txt", "untold.txt"]).await.unwrap();
        for (name, md5) in [("a.txt", "sent"), ("untold.txt", CONTENT_MD5)] {
            let row = f.row(name).await.unwrap();
            assert_eq!((row.size, row.md5.as_deref()), (Some(7), Some(md5)));
            assert_eq!(row.state, ItemState::Synced);
        }
    }

    #[tokio::test]
    async fn a_file_that_fails_alone_is_queued_with_what_drive_may_have() {
        let f = Fixture::new(200, |name| match name {
            "refused.txt" => Err(Error::DriveHttp {
                status: 403,
                body: String::new(),
            }),
            "unavailable.txt" => Err(Error::Network("reset".into())),
            _ => Ok(Some("sent")),
        })
        .await;
        f.run(&["refused.txt", "unavailable.txt", "gone.txt", "a.txt"])
            .await
            .unwrap();
        let mut queued = f.queued().await;
        queued.sort();
        assert!(queued.iter().all(|(_, id)| id.is_some()), "{queued:?}");
        for (path, _) in &queued {
            let id = f.row(path).await.unwrap().id;
            let sent = ops::maybe_sent(f.db.connection(), id).await.unwrap();
            assert_eq!(sent, [CONTENT_MD5]);
        }
        let paths: Vec<_> = queued.iter().map(|(path, _)| path.as_str()).collect();
        assert_eq!(paths, ["refused.txt", "unavailable.txt"]);
        assert!(f.row("a.txt").await.unwrap().remote_id.is_some());
        assert!(f.row("gone.txt").await.is_none());
    }

    /// The links took the place of a file and of a folder once the files were listed.
    #[cfg(unix)]
    #[tokio::test]
    async fn what_a_link_leads_to_is_not_uploaded() {
        let f = Fixture::new(200, |_| Ok(Some("sent"))).await;
        let outside = tempfile::tempdir().unwrap();
        for (link, target) in [("a.txt", "private.txt"), ("gone", "")] {
            std::fs::write(outside.path().join("private.txt"), "private").unwrap();
            let target = outside.path().join(target);
            std::os::unix::fs::symlink(target, f.dir.path().join(link)).unwrap();
        }
        let paths = ["a.txt", "gone/private.txt"].map(str::to_owned).to_vec();
        f.upload(paths).await.unwrap();
        assert!(f.queued().await.is_empty());
        for path in ["a.txt", "gone/private.txt"] {
            assert!(f.row(path).await.is_none(), "{path}");
        }
    }

    #[tokio::test]
    async fn a_file_whose_folder_left_its_place_on_drive_is_queued() {
        let f = Fixture::new(200, |_| Ok(Some("sent"))).await;
        let created = ["a.txt", "d/a.txt", "d/b.txt", "d/sub/a.txt"];
        let queued = [
            "failing/a.txt",
            "gone/a.txt",
            "moved/a.txt",
            "moved/below/a.txt",
            "renamed/a.txt",
            "trashed/a.txt",
            "unknown/a.txt",
        ];
        f.run(&[&created[..], &queued].concat()).await.unwrap();
        assert_eq!(f.queued().await, queued.map(|path| (path.to_owned(), None)));
        for path in created {
            assert!(f.row(path).await.unwrap().remote_id.is_some());
        }
        let requests = f.drive.received_requests().await.unwrap();
        let of_d = requests.iter().filter(|r| r.url.path() == "/files/d");
        assert_eq!(of_d.count(), 1);
    }

    #[tokio::test]
    async fn a_file_that_fails_before_it_is_sent_is_queued_as_one_drive_never_got() {
        let f = Fixture::new(200, |_| Ok(Some("sent"))).await;
        Mock::given(method("GET"))
            .and(path("/files"))
            .respond_with(ResponseTemplate::new(400))
            .with_priority(1)
            .mount(&f.drive)
            .await;
        f.run(&["a.txt"]).await.unwrap();
        assert_eq!(f.queued().await, [("a.txt".to_owned(), None)]);
    }

    #[tokio::test]
    async fn the_uploads_stop_without_access_to_drive() {
        let network: Answer = |_| Err(Error::Network("no route to host".into()));
        let account: Answer = |_| Err(Error::Oauth("revoked".into()));
        for (about, answer) in [(503, network), (401, network), (200, account)] {
            let f = Fixture::new(about, answer).await;
            let error = f.run(&["a.txt"]).await.unwrap_err();
            assert!(error.is_access_failure(), "{error:?}");
            assert!(f.queued().await.is_empty());
        }
    }

    #[tokio::test]
    async fn a_file_whose_name_is_taken_on_drive_is_queued_as_it_is() {
        let f = Fixture::new(200, |_| Ok(Some("sent"))).await;
        let named =
            |name: &str| format!("'folder' in parents and trashed = false and name = '{name}'");
        let folder = "application/vnd.google-apps.folder";
        for (name, mime, md5) in [
            ("taken.txt", "text/plain", Some("theirs")),
            ("folder", folder, None),
        ] {
            let mut found = serde_json::json!({ "id": name, "name": name, "mimeType": mime });
            if let Some(md5) = md5 {
                found["md5Checksum"] = md5.into();
            }
            Mock::given(method("GET"))
                .and(query_param("q", named(name)))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!({ "files": [found] })),
                )
                .with_priority(1)
                .mount(&f.drive)
                .await;
        }
        f.run(&["taken.txt", "folder"]).await.unwrap();
        assert_eq!(f.queued().await, [("taken.txt".to_owned(), None)]);
        assert!(f.row("folder").await.unwrap().remote_id.is_some());
    }
}
