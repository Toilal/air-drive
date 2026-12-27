//! Pluggable sync engine: the [`SyncEngine`] trait and its initial implementation.
//!
//! The trait is the only door the reconciler walks through when it needs to talk to the
//! remote side. Its **steady-state** surface is deliberately **atomic and per-file**
//! (upload, download, move, delete): that granularity is what gives us the event-driven
//! loop required by constitution principle II and the freedom to swap the rclone-backed
//! implementation for a native Rust engine later (constitution principle IV). The
//! continuous-sync loop MUST only ever use these per-file operations.
//!
//! The single exception is **bootstrap**: [`SyncEngine::bulk_download`] moves a pre-computed
//! *set* of files in one batched transfer, used **only** by the one-shot initial
//! reconciliation ([`crate::reconcile::initial`]) where O(files) per-file process spawns are
//! the dominant cost. It is not a "bisync the tree" call — the reconciler still owns all
//! policy (what to sync, ignore patterns, conflicts, native-Doc shortcuts, state
//! population); the engine only moves the bytes for the exact relative paths it is
//! handed. `RcloneEngine` implements it as a single `rclone copy --files-from-raw`;
//! `HttpEngine` as a per-file loop over the same list. Uploads have no such call: the initial
//! reconciliation creates each file with [`SyncEngine::upload`], several at a time.
//!
//! Implementations: [`rclone::RcloneEngine`] (production) and [`http::HttpEngine`] (the
//! in-process engine the integration suite drives).

pub mod http;
pub mod rclone;
pub mod rclone_download;
pub mod rclone_path;
pub mod staging;

use std::path::Path;

use crate::drive::metadata::DriveFileMeta;
use crate::engine::staging::Staged;
use crate::error::Result;

/// Metadata returned by the remote side after a write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteFile {
    /// Drive file ID assigned by the remote.
    pub id: String,
    /// MIME type as reported by Drive. Set to a sentinel for non-Drive engines that
    /// don't know it.
    pub mime: String,
    /// Size in bytes.
    pub size: i64,
    /// Hex MD5 if the remote exposes it. Native Google Docs return `None` here, and
    /// are skipped before they ever reach the engine.
    pub md5: Option<String>,
}

impl From<DriveFileMeta> for RemoteFile {
    fn from(meta: DriveFileMeta) -> Self {
        Self {
            id: meta.id,
            mime: meta.mime_type,
            size: meta.size.unwrap_or(0),
            md5: meta.md5,
        }
    }
}

/// What became of the content given to [`SyncEngine::update`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Updated {
    /// It replaced the one Drive had.
    Sent(RemoteFile),
    /// Nothing was sent: Drive has this version, which it was not meant to replace.
    OtherVersion(RemoteFile),
}

/// What became of the file given to [`SyncEngine::delete_remote`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Deleted {
    /// It is deleted.
    Done,
    /// Nothing was deleted: Drive has this version, which was not meant to be.
    OtherVersion(RemoteFile),
}

/// One file to fetch in a bootstrap [`SyncEngine::bulk_download`]. Carries both
/// the Drive id (so an id-addressed engine like [`http::HttpEngine`] can fetch
/// directly) and the path relative to the remote root (so a path-addressed
/// engine like [`rclone::RcloneEngine`] can list it in a `--files-from-raw`); each
/// engine uses whichever field fits. Resolved by the reconciler from its remote
/// walk, so no engine has to re-walk the tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BulkDownload {
    /// Drive file ID.
    pub remote_id: String,
    /// Path relative to the local root and to the remote root, which mirror each other.
    pub rel_path: String,
}

/// The pluggable sync engine. Implementations live under [`mod@self`].
#[async_trait::async_trait]
pub trait SyncEngine: Send + Sync + 'static {
    /// Create a file on Drive from a local one, with an `id` from
    /// [`crate::drive::metadata::generate_id`].
    ///
    /// The implementation MUST NOT replace anything: a file that has the name already is left
    /// alone, and when Drive has the id already, which tells that an earlier call went
    /// through, the error is one for which [`crate::error::Error::is_id_taken`] is true.
    async fn upload(
        &self,
        local: &Path,
        remote_parent_id: &str,
        name: &str,
        id: &str,
    ) -> Result<RemoteFile>;

    /// Replace the content of an existing remote file in place. Preserves the Drive
    /// `remote_id` (Drive comments, sharing settings, etc. survive). Used by the
    /// continuous reconciler when a local `Modified` event fires for a file the
    /// daemon already knows.
    ///
    /// `replaces` holds the md5 of the versions the content may replace. The implementation
    /// MUST compare them with the version Drive has just before it sends anything, and send
    /// nothing when Drive has another one, or has the file in its trash, which is an error.
    /// The content is sent when Drive does not tell the md5, or refuses to for a reason about
    /// the file.
    async fn update(&self, remote_id: &str, local: &Path, replaces: &[String]) -> Result<Updated>;

    /// Fetch the current content of a Drive file. The implementation MUST write the bytes
    /// to [`staging::stage_path`], under `<local_root>/.air-drive-partial/`, where the
    /// orphan-sweep finds them on the next start-up, and MUST touch nothing else: the
    /// caller compares them with the local file, then puts them in place with
    /// [`Staged::promote`]. `local_root` is the watched folder root.
    async fn download(&self, remote_id: &str, local_root: &Path) -> Result<Staged>;

    /// Move and/or rename a remote file (no re-upload on rename).
    async fn move_remote(&self, remote_id: &str, new_parent_id: &str, new_name: &str)
    -> Result<()>;

    /// Delete (trash) a remote file.
    ///
    /// `versions` holds the md5 of those that may be deleted, `None` meaning any. The
    /// implementation MUST compare them with the version Drive has just before it deletes the
    /// file, and delete nothing when Drive has another one. The file is deleted when it is in
    /// Drive's trash already, when Drive does not tell the md5, or refuses to for a reason
    /// about the file. One that no longer exists on Drive is [`Deleted::Done`].
    async fn delete_remote(&self, remote_id: &str, versions: Option<&[String]>) -> Result<Deleted>;

    /// Create an empty folder on Drive under `remote_parent_id` and return its
    /// metadata (the `size`/`md5` of the returned [`RemoteFile`] are not
    /// meaningful for a folder). Used to propagate empty directories and to
    /// anchor folder renames/moves.
    async fn create_dir_remote(&self, remote_parent_id: &str, name: &str) -> Result<RemoteFile>;

    /// Remove a remote folder (Drive trash) by id. Callers MUST delete a
    /// folder's children first; this only removes the (expected-empty) folder.
    /// One that no longer exists on Drive is a success.
    async fn remove_dir_remote(&self, remote_id: &str) -> Result<()>;

    /// **Bootstrap-only.** Download `items`, each at its `rel_path` below
    /// [`staging::first_sync_dir`], recreating intermediate directories as needed. A file MUST
    /// be there only once it is whole, and nothing else under `local_root` may change: the
    /// caller puts the files in place. `remote_root_id` scopes the remote for path-addressed
    /// engines. Native Google Docs are excluded by the caller and MUST NOT be fetched here. An
    /// empty `items` is a no-op.
    ///
    /// `Ok` does not tell that every file was received: the implementation may leave some out.
    /// An error does not tell that none was. It MUST be one for which
    /// [`crate::error::Error::is_access_failure`] is true when Drive could not be used at all.
    ///
    /// This is a batched accelerator for [`crate::reconcile::initial`], never
    /// used by the continuous loop. Implementations SHOULD move the whole set in
    /// as few round-trips as possible and report progress to the `rclone`/engine
    /// tracing target.
    async fn bulk_download(
        &self,
        items: &[BulkDownload],
        remote_root_id: &str,
        local_root: &Path,
    ) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::config::RemoteDeleteMode;
    use crate::drive::auth::StaticToken;
    use crate::drive::http::DriveHttp;

    fn engines(drive: &MockServer, root: &Path) -> [Box<dyn SyncEngine>; 2] {
        engines_with(drive, root, RemoteDeleteMode::Trash)
    }

    fn engines_with(
        drive: &MockServer,
        root: &Path,
        mode: RemoteDeleteMode,
    ) -> [Box<dyn SyncEngine>; 2] {
        let token = Arc::new(StaticToken::new("t"));
        let http = DriveHttp::with_bases(token.clone(), drive.uri(), drive.uri()).unwrap();
        let binary = rclone::RcloneBinary {
            path: "/nonexistent/rclone".into(),
            version: "1.65.0".into(),
            source: rclone::RcloneSource::Path,
        };
        let root = root.to_owned();
        [
            Box::new(http::HttpEngine::new(http.clone(), mode)),
            Box::new(rclone::RcloneEngine::new(
                binary, token, None, None, root, http, mode,
            )),
        ]
    }

    /// The outcome of an update that may replace `v1` and `v2`, `answer` being what Drive
    /// tells of the file, and whether something was sent.
    async fn update(engine: usize, answer: ResponseTemplate) -> (Result<Updated>, bool) {
        let drive = MockServer::builder().start().await;
        let session = format!("{}/session", drive.uri());
        let stored = serde_json::json!({ "id": "f", "md5Checksum": "mine", "size": "4" });
        let taken = ResponseTemplate::new(200)
            .insert_header("location", session)
            .set_body_json(stored);
        for (verb, answer) in [("GET", answer), ("PATCH", taken.clone()), ("PUT", taken)] {
            let mock = Mock::given(method(verb)).respond_with(answer);
            mock.mount(&drive).await;
        }
        let dir = tempfile::tempdir().unwrap();
        let local = dir.path().join("a.txt");
        std::fs::write(&local, b"mine").unwrap();
        let replaces = ["v1".to_owned(), "v2".to_owned()];
        let updated = engines(&drive, dir.path())[engine]
            .update("f", &local, &replaces)
            .await;
        let requests = drive.received_requests().await.unwrap();
        let sent = requests.iter().any(|r| r.method.as_str() != "GET");
        (updated, sent)
    }

    #[tokio::test]
    async fn an_update_replaces_the_versions_it_is_told_only() {
        let version = |fields: serde_json::Value| ResponseTemplate::new(200).set_body_json(fields);
        for engine in 0..2 {
            for expected in [
                version(serde_json::json!({ "id": "f", "md5Checksum": "v1", "trashed": false })),
                version(serde_json::json!({ "id": "f", "md5Checksum": "v2" })),
                version(serde_json::json!({ "id": "f" })),
                ResponseTemplate::new(403),
            ] {
                let (updated, sent) = update(engine, expected).await;
                let Updated::Sent(file) = updated.unwrap() else {
                    panic!("the content should be sent");
                };
                assert_eq!(file.md5.as_deref(), Some("mine"));
                assert!(sent);
            }

            let other = serde_json::json!({ "id": "f", "md5Checksum": "v3", "size": "7" });
            let (updated, sent) = update(engine, version(other)).await;
            let Updated::OtherVersion(file) = updated.unwrap() else {
                panic!("nothing should be sent");
            };
            assert_eq!((file.md5.as_deref(), file.size), (Some("v3"), 7));
            assert!(!sent);

            for md5 in ["v1", "v3"] {
                let trashed = serde_json::json!({ "id": "f", "md5Checksum": md5, "trashed": true });
                let (updated, sent) = update(engine, version(trashed)).await;
                assert!(!updated.unwrap_err().is_access_failure());
                assert!(!sent);
            }

            let (updated, sent) = update(engine, ResponseTemplate::new(401)).await;
            assert!(updated.unwrap_err().is_access_failure());
            assert!(!sent);

            let unreadable = ResponseTemplate::new(200).set_body_string("<html>");
            let (updated, sent) = update(engine, unreadable).await;
            updated.unwrap_err();
            assert!(!sent);
        }
    }

    /// The outcome of the creation of a file, to which Drive answers `status`, with its
    /// requests.
    async fn upload(engine: usize, status: u16) -> (Result<RemoteFile>, Vec<wiremock::Request>) {
        let drive = MockServer::builder().start().await;
        let stored = serde_json::json!({ "id": "new", "md5Checksum": "mine", "size": "4" });
        let session = format!("{}/session", drive.uri());
        let taken = ResponseTemplate::new(200).set_body_json(stored);
        let answer = match status {
            200 => taken.clone().insert_header("location", session),
            _ => ResponseTemplate::new(status),
        };
        for (verb, answer) in [("POST", answer), ("PUT", taken)] {
            let mock = Mock::given(method(verb)).respond_with(answer);
            mock.mount(&drive).await;
        }
        let dir = tempfile::tempdir().unwrap();
        let local = dir.path().join("local");
        std::fs::write(&local, b"mine").unwrap();
        let uploaded = engines(&drive, dir.path())[engine]
            .upload(&local, "folder", "a.txt", "new")
            .await;
        (uploaded, drive.received_requests().await.unwrap())
    }

    #[tokio::test]
    async fn an_upload_creates_the_file_with_the_id_it_is_given() {
        for (engine, methods) in [(0, vec!["POST"]), (1, vec!["POST", "PUT"])] {
            let (uploaded, requests) = upload(engine, 200).await;
            assert_eq!(uploaded.unwrap().md5.as_deref(), Some("mine"));
            let sent: Vec<_> = requests.iter().map(|r| r.method.as_str()).collect();
            assert_eq!(sent, methods);
            assert_eq!(requests[0].url.path(), "/files");
            let body = String::from_utf8_lossy(&requests[0].body);
            for field in [
                r#""id":"new""#,
                r#""name":"a.txt""#,
                r#""parents":["folder"]"#,
                r#""mimeType":"text/plain""#,
            ] {
                assert!(body.contains(field), "{body}");
            }
            let last = String::from_utf8_lossy(&requests[requests.len() - 1].body);
            assert!(last.contains("mine"), "{last}");

            let (uploaded, requests) = upload(engine, 409).await;
            assert!(uploaded.unwrap_err().is_id_taken());
            assert_eq!(requests.len(), 1);
        }
    }

    /// The outcome of the deletion of a file, `answer` being what Drive tells of it, and the
    /// methods of the requests received.
    async fn delete(
        engine: usize,
        answer: ResponseTemplate,
        versions: Option<&[String]>,
    ) -> (Result<Deleted>, String) {
        let drive = MockServer::builder().start().await;
        let done = ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": "f" }));
        for (verb, answer) in [("GET", answer), ("PATCH", done)] {
            let mock = Mock::given(method(verb)).respond_with(answer);
            mock.mount(&drive).await;
        }
        let dir = tempfile::tempdir().unwrap();
        let deleted = engines(&drive, dir.path())[engine]
            .delete_remote("f", versions)
            .await;
        let requests = drive.received_requests().await.unwrap();
        let methods: Vec<_> = requests.iter().map(|r| r.method.as_str()).collect();
        (deleted, methods.join(" "))
    }

    #[tokio::test]
    async fn a_deletion_is_of_the_versions_it_is_told_only() {
        let version = |fields: serde_json::Value| ResponseTemplate::new(200).set_body_json(fields);
        let known = ["v1".to_owned(), "v2".to_owned()];
        for engine in 0..2 {
            for expected in [
                version(serde_json::json!({ "id": "f", "md5Checksum": "v1", "trashed": false })),
                version(serde_json::json!({ "id": "f", "md5Checksum": "v2" })),
                version(serde_json::json!({ "id": "f" })),
                version(serde_json::json!({ "id": "f", "md5Checksum": "v3", "trashed": true })),
                ResponseTemplate::new(403),
            ] {
                let (deleted, methods) = delete(engine, expected, Some(&known)).await;
                assert_eq!(deleted.unwrap(), Deleted::Done);
                assert_eq!(methods, "GET PATCH");
            }

            let other = serde_json::json!({ "id": "f", "md5Checksum": "v3", "size": "7" });
            let (deleted, methods) = delete(engine, version(other.clone()), Some(&known)).await;
            let Deleted::OtherVersion(file) = deleted.unwrap() else {
                panic!("nothing should be deleted");
            };
            assert_eq!((file.md5.as_deref(), file.size), (Some("v3"), 7));
            assert_eq!(methods, "GET");

            let (deleted, methods) = delete(engine, version(other), None).await;
            assert_eq!(deleted.unwrap(), Deleted::Done);
            assert_eq!(methods, "PATCH");

            let refused = ResponseTemplate::new(401);
            let (deleted, methods) = delete(engine, refused, Some(&known)).await;
            assert!(deleted.unwrap_err().is_access_failure());
            assert_eq!(methods, "GET");

            let unreadable = ResponseTemplate::new(200).set_body_string("<html>");
            let (deleted, methods) = delete(engine, unreadable, Some(&known)).await;
            deleted.unwrap_err();
            assert_eq!(methods, "GET");
        }
    }

    #[tokio::test]
    async fn an_item_already_gone_from_drive_is_deleted() {
        for mode in [RemoteDeleteMode::Trash, RemoteDeleteMode::Permanent] {
            for (status, is_done) in [(404, true), (403, false), (400, false)] {
                let drive = MockServer::builder().start().await;
                let mock = Mock::given(wiremock::matchers::any());
                let mock = mock.respond_with(ResponseTemplate::new(status));
                mock.mount(&drive).await;
                let dir = tempfile::tempdir().unwrap();
                let versions = ["v1".to_owned()];
                for engine in engines_with(&drive, dir.path(), mode) {
                    for versions in [None, Some(&versions[..])] {
                        let deleted = engine.delete_remote("f", versions).await;
                        assert_eq!(deleted.is_ok(), is_done, "{mode:?} {status}");
                    }
                    let removed = engine.remove_dir_remote("d").await;
                    assert_eq!(removed.is_ok(), is_done, "{mode:?} {status}");
                }
            }
        }
    }
}
