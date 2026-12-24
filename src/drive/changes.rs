//! Drive `changes.list` poller.
//!
//! Long-lived task that wakes every `interval` seconds, drains the full delta
//! since the last cursor (following `nextPageToken` across pages), filters to
//! descendants of the watched root, and emits [`RemoteChange`] events on a tokio
//! mpsc channel. The `newStartPageToken` (emitted by Drive only on the final
//! page) is persisted to `drive_change_cursor` once the whole delta is drained,
//! so a crash mid-tick re-fetches from the old cursor rather than skipping
//! changes.
//!
//! Descendant filtering walks the file's `parents` chain until it either hits the
//! mapped root or exhausts the chain. The name and the parent of each folder come from
//! a small in-memory cache, kept up to date by the changes themselves, or from one
//! `files.get`. No change is read as long as the id of the mapped root is not known. While
//! Drive fails on a folder, the delta is read again at the next tick, and nothing of it is
//! emitted until [`MAX_FAILED_POLLS`].

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;

use crate::drive::http::DriveHttp;
use crate::drive::metadata;
use crate::drive::root::RemoteRoot;
use crate::error::{Error, Result};
use crate::state::Db;
use crate::state::cursor;
use crate::state::items::{self, ItemKind};
use crate::state::mapping::MappingId;
use crate::state::unix_now;

/// How many polls in a row Drive may fail on a folder before the changes that do not
/// depend on it are emitted without the others.
const MAX_FAILED_POLLS: u32 = 10;

/// One Drive change that reached the daemon — emitted by the poller, consumed
/// by `reconcile_remote`. `removed = true` means the file was **permanently
/// deleted or access was lost** (`file` is `None`). A *trash* is NOT a removal:
/// it surfaces as a normal change with `file` present and `file.trashed = true`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteChange {
    /// Drive file ID the change refers to.
    pub file_id: String,
    /// `true` for permanent delete / loss of access (NOT a trash — see
    /// [`FileSnapshot::trashed`]).
    pub removed: bool,
    /// Full file resource for non-removal events (id, name, mime, size, md5, parents).
    pub file: Option<FileSnapshot>,
    /// Path of the changed file under the mapped local root, computed by the
    /// poller from the file's parent chain. `None` when `removed` is true or
    /// when the file is outside the watched tree (the poller filters those out
    /// before forwarding; this field is only populated for in-scope creations
    /// and updates).
    pub relative_path: Option<String>,
    /// The folders `relative_path` goes through on Drive, outermost first.
    pub folders: Vec<FolderRef>,
}

/// A folder above a changed file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FolderRef {
    /// Drive folder ID.
    pub id: String,
    /// Its name on Drive.
    pub name: String,
}

/// What the poller remembers of a folder, by Drive id.
#[derive(Debug, Clone)]
struct CachedFolder {
    name: String,
    parent: Option<String>,
}

/// Where a changed file is.
enum Place {
    /// In the watched root, below these folders, outermost first.
    Inside(Vec<FolderRef>),
    Outside,
    /// Drive fails on a folder above it.
    Unknown,
    /// Drive refuses the account, for this reason.
    AccountRefused(String),
}

/// What the poller knows of the folders of the Drive.
#[derive(Default)]
struct Folders {
    cache: HashMap<String, CachedFolder>,
    /// Folders Drive failed on during the current poll.
    failed: HashSet<String>,
    /// Folders Drive failed on during the last poll, with the number of polls in a row.
    failing: HashMap<String, u32>,
}

/// One fully-drained poll delta: the in-scope changes plus the
/// `newStartPageToken` to persist *after* they are durably applied. The consumer
/// owns cursor advancement so a failed apply re-fetches the batch next tick
/// rather than losing the change (the cursor is never advanced past unapplied
/// work).
#[derive(Debug, Clone)]
pub struct RemoteBatch {
    /// In-scope changes for this tick, in feed order.
    pub changes: Vec<RemoteChange>,
    /// Cursor to persist once every change above has been applied. `None` when other
    /// changes are held back: the cursor stays, and these come again with the next batch.
    pub new_token: Option<String>,
}

/// Snapshot of a Drive file as returned by `changes.list`. Mirrors the relevant
/// subset of [`crate::drive::metadata::DriveFileMeta`] plus the parents list
/// (needed for descendant filtering).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileSnapshot {
    /// Drive file ID.
    pub id: String,
    /// Display name.
    pub name: String,
    /// MIME type, including the special `application/vnd.google-apps.*` family.
    pub mime_type: String,
    /// Size in bytes when reported.
    pub size: Option<i64>,
    /// Hex md5; `None` for folders + native Google Docs.
    pub md5: Option<String>,
    /// Parent folder IDs (may be empty after a parent-detach).
    pub parents: Vec<String>,
    /// `true` when the file is in Drive's trash. A *trash* surfaces as a normal
    /// change (`removed = false`) with the file still present — distinct from a
    /// permanent delete / loss of access, which surfaces as `removed = true` with
    /// no file. The reconciler treats a trash as a removal of the local copy.
    pub trashed: bool,
}

impl FileSnapshot {
    /// `true` for folders (`mime_type == application/vnd.google-apps.folder`).
    pub fn is_folder(&self) -> bool {
        self.mime_type == metadata::FOLDER_MIME
    }
}

/// Spawn the poller as a tokio task. Returns the JoinHandle so the daemon can
/// await it during shutdown. The poller stops cleanly when `cancel` fires.
pub async fn run(
    http: DriveHttp,
    db: Db,
    mapping_id: MappingId,
    root: Arc<RemoteRoot>,
    tx: mpsc::Sender<RemoteBatch>,
    interval: Duration,
    cancel: tokio_util::sync::CancellationToken,
) -> Result<()> {
    let mut known = Folders::default();

    'poll: loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(()),
            _ = tokio::time::sleep(interval) => {}
        }

        let Some(token) = cursor::get(db.connection(), mapping_id).await? else {
            // Initial sync hasn't run yet (or no mapping). Skip this round.
            continue;
        };

        // Drain every page of the delta in this tick. `newStartPageToken` only
        // appears on the LAST page; a multi-page burst that stopped after one
        // page would re-fetch the same first page forever and never advance.
        let polled = async {
            let root_id = root.id(&http, &db).await?;
            let (changes, new_token) = fetch_changes_since(&http, &token).await?;
            Ok((root_id, changes, new_token))
        };
        let (root_id, changes, new_token) = match polled.await {
            Ok(v) => v,
            Err(Error::Oauth(msg)) => {
                block_on_auth(&db, &msg).await;
                continue;
            }
            Err(e) => {
                // Transient failures are common (network, 503) and have already
                // survived the HTTP layer's own retry budget. Don't move the
                // cursor — we'll retry on the next tick — but surface the degraded
                // state as a *recoverable* `transient` block so `status` shows
                // "Drive unreachable" rather than a silent stall. The next
                // successful tick clears it.
                tracing::warn!(error = %e, "poll of Drive failed; marking transient block, will retry next tick");
                let _ =
                    crate::state::meta::set_transient(db.connection(), &e.to_string(), unix_now())
                        .await;
                continue;
            }
        };

        // The poll succeeded: Drive is reachable. If a prior tick left a
        // recoverable `transient` block, clear it now (terminal kinds stay): the
        // operations that waited for Drive are due at once.
        match crate::state::meta::clear_if_transient(db.connection(), unix_now()).await {
            Ok(true) => tracing::info!("changes.list succeeded — cleared transient block"),
            Ok(false) => {}
            Err(e) => tracing::warn!(error = %e, "failed to clear transient block"),
        }

        // Before any path is resolved: a file is often reported before the folder that
        // was renamed above it.
        for folder in changes
            .iter()
            .filter_map(|c| c.get("file").and_then(parse_snapshot))
            .filter(FileSnapshot::is_folder)
        {
            let parent = folder.parents.into_iter().next();
            known.cache.insert(
                folder.id,
                CachedFolder {
                    name: folder.name,
                    parent,
                },
            );
        }

        let mut batch: Vec<RemoteChange> = Vec::new();
        let mut held: Vec<String> = Vec::new();
        known.failed.clear();
        for c in changes {
            let file_id = c
                .get("fileId")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_owned();
            let removed = c.get("removed").and_then(|v| v.as_bool()).unwrap_or(false);
            let file = c.get("file").and_then(parse_snapshot);

            // The watched remote folder itself was deleted on Drive. The
            // daemon can't make further progress; flip to
            // `state_meta.blocked_kind = remote` and skip emitting this
            // change (no sync_item references the root).
            if removed && file_id == root_id {
                tracing::error!(
                    folder = %root_id,
                    "watched remote folder was trashed — daemon is now blocked"
                );
                let _ = crate::state::meta::set_blocked(
                    db.connection(),
                    crate::state::meta::BlockedKind::Remote,
                    "watched remote folder was removed from Drive",
                    unix_now(),
                )
                .await;
                continue;
            }

            let (relative_path, folders) = if removed {
                // Removed events have no file resource — we trust the daemon's
                // own state (sync_item) to know whether the id was relevant.
                // Always forward, the reconciler filters by sync_item lookup.
                (None, Vec::new())
            } else if let Some(f) = &file {
                let folders = match known.place(&http, f, root_id).await {
                    Place::Inside(folders) => folders,
                    Place::Outside => continue,
                    Place::Unknown => {
                        held.push(file_id);
                        continue;
                    }
                    Place::AccountRefused(msg) => {
                        block_on_auth(&db, &msg).await;
                        continue 'poll;
                    }
                };
                let Some(rel) = path_in(&folders, &f.name) else {
                    continue;
                };
                (Some(rel), folders)
            } else {
                continue;
            };

            batch.push(RemoteChange {
                file_id,
                removed,
                file,
                relative_path,
                folders,
            });
        }

        if !known.settle_failures() {
            continue;
        }
        let new_token = if held.is_empty() {
            Some(new_token)
        } else {
            if let Err(e) = hold_deletions_above(&db, &held, &mut batch).await {
                tracing::warn!(error = %e, "failed to look up the items held back, will retry next tick");
                continue;
            }
            None
        };

        // Hand the whole tick to the consumer, which advances the cursor only
        // after every change is applied. The cursor is NOT persisted here, so a
        // failed apply re-fetches this delta next tick instead of skipping it.
        if tx
            .send(RemoteBatch {
                changes: batch,
                new_token,
            })
            .await
            .is_err()
        {
            tracing::info!("changes consumer closed; poller exiting");
            return Ok(());
        }
    }
}

/// Fetch the full change delta since `start_token`, following `nextPageToken`
/// across pages. Returns the accumulated raw change entries plus the
/// `newStartPageToken` to persist — which Drive only emits on the final page, so
/// the caller must not advance the cursor until the whole delta is drained.
async fn fetch_changes_since(
    http: &DriveHttp,
    start_token: &str,
) -> Result<(Vec<serde_json::Value>, String)> {
    let mut page_token = start_token.to_owned();
    let mut changes = Vec::new();
    loop {
        let body = http
            .get_json(
                "changes",
                &[
                    ("pageToken", page_token.as_str()),
                    ("pageSize", "1000"),
                    (
                        "fields",
                        "nextPageToken,newStartPageToken,changes(fileId,removed,file(id,name,mimeType,size,md5Checksum,parents,trashed))",
                    ),
                ],
            )
            .await?;
        if let Some(arr) = body.get("changes").and_then(|v| v.as_array()) {
            changes.extend(arr.iter().cloned());
        }
        if let Some(next) = body
            .get("nextPageToken")
            .and_then(|v| v.as_str())
            .filter(|t| !t.is_empty())
        {
            page_token = next.to_owned();
            continue;
        }
        // Last page: `newStartPageToken` is the cursor for the next tick. Fall
        // back to the token we just used if (unexpectedly) absent.
        let new_start = body
            .get("newStartPageToken")
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .unwrap_or(page_token);
        return Ok((changes, new_start));
    }
}

/// The account is refused: persist the blocked flag so that the status surface reports
/// "re-link account".
async fn block_on_auth(db: &Db, msg: &str) {
    tracing::error!(error = %msg, "auth failure while polling Drive — daemon blocked");
    let _ = crate::state::meta::set_blocked(
        db.connection(),
        crate::state::meta::BlockedKind::Auth,
        msg,
        unix_now(),
    )
    .await;
}

impl Folders {
    /// Walk `file`'s parent chain (one `files.get` per hop not cached) until we either
    /// reach `root_id` or exhaust the chain. A folder that is not accessible is the end of
    /// the chain; any other failure tells nothing.
    async fn place(&mut self, http: &DriveHttp, file: &FileSnapshot, root_id: &str) -> Place {
        let mut chain: Vec<FolderRef> = Vec::new();
        let mut parent = file.parents.first().cloned();
        while let Some(id) = parent {
            if id == root_id {
                chain.reverse();
                return Place::Inside(chain);
            }
            if chain.iter().any(|f| f.id == id) {
                return Place::Outside;
            }
            if self.failed.contains(&id) {
                return Place::Unknown;
            }
            let folder = match self.cache.get(&id) {
                Some(cached) => cached.clone(),
                None => match fetch_folder(http, &id).await {
                    Ok(fetched) => {
                        self.cache.insert(id.clone(), fetched.clone());
                        fetched
                    }
                    Err(Error::Oauth(msg)) => return Place::AccountRefused(msg),
                    Err(e) if e.is_not_accessible() => return Place::Outside,
                    Err(e) => {
                        tracing::warn!(folder = %id, error = %e, "Drive fails on a folder above a change");
                        self.failed.insert(id);
                        return Place::Unknown;
                    }
                },
            };
            chain.push(FolderRef {
                id,
                name: folder.name,
            });
            parent = folder.parent;
        }
        Place::Outside
    }

    /// Count the poll for the folders Drive failed on. Whether the changes that do not
    /// depend on them may be emitted.
    fn settle_failures(&mut self) -> bool {
        self.failing = self
            .failed
            .drain()
            .map(|id| {
                let polls = self.failing.get(&id).map_or(1, |n| n + 1);
                (id, polls)
            })
            .collect();
        self.failing.values().all(|n| *n >= MAX_FAILED_POLLS)
    }
}

/// Asked once: the poll itself is tried again, and what it read must not get old meanwhile.
async fn fetch_folder(http: &DriveHttp, id: &str) -> Result<CachedFolder> {
    let raw = http
        .get_json_once(&format!("files/{id}"), &[("fields", "id,name,parents")])
        .await?;
    let Some(name) = raw.get("name").and_then(|v| v.as_str()) else {
        return Err(Error::Drive(format!("folder {id} has no name")));
    };
    Ok(CachedFolder {
        name: name.to_owned(),
        parent: raw
            .pointer("/parents/0")
            .and_then(|v| v.as_str())
            .map(str::to_owned),
    })
}

/// Take out of `batch` the deletion of each folder that contains an item of `held` here:
/// the item may have been moved out of it, and would be deleted along.
async fn hold_deletions_above(
    db: &Db,
    held: &[String],
    batch: &mut Vec<RemoteChange>,
) -> Result<()> {
    let mut paths = Vec::new();
    for id in held {
        if let Some(item) = items::get_by_remote_id(db.connection(), id).await? {
            paths.push(item.relative_path);
        }
    }
    let mut kept = Vec::with_capacity(batch.len());
    for change in batch.drain(..) {
        let deleted = change.removed || change.file.as_ref().is_some_and(|f| f.trashed);
        if deleted
            && let Some(row) = items::get_by_remote_id(db.connection(), &change.file_id).await?
            && row.kind == ItemKind::Dir
        {
            let below = format!("{}/", row.relative_path);
            if paths.iter().any(|p| p.starts_with(&below)) {
                continue;
            }
        }
        kept.push(change);
    }
    *batch = kept;
    Ok(())
}

/// The path of an item called `name` in `folders`. `None` when a name, which anyone
/// sharing a file chooses, isn't a single safe path component: it could escape the
/// mapped root (e.g. `..`, `a/b`).
fn path_in(folders: &[FolderRef], name: &str) -> Option<String> {
    let names: Vec<&str> = folders
        .iter()
        .map(|f| f.name.as_str())
        .chain([name])
        .collect();
    if !names.iter().all(|n| metadata::is_safe_name(n)) {
        tracing::warn!(
            name,
            "skipping Drive entry whose path contains an unsafe component"
        );
        return None;
    }
    Some(names.join("/"))
}

/// Parse a `file` JSON value from a `changes.list` entry into a [`FileSnapshot`].
fn parse_snapshot(v: &serde_json::Value) -> Option<FileSnapshot> {
    let id = v.get("id")?.as_str()?.to_owned();
    let name = v.get("name")?.as_str()?.to_owned();
    let mime_type = v
        .get("mimeType")
        .and_then(|x| x.as_str())
        .unwrap_or("application/octet-stream")
        .to_owned();
    let size = v.get("size").and_then(|x| match x {
        serde_json::Value::String(s) => s.parse::<i64>().ok(),
        serde_json::Value::Number(n) => n.as_i64(),
        _ => None,
    });
    let md5 = v
        .get("md5Checksum")
        .and_then(|x| x.as_str())
        .map(str::to_owned);
    let parents: Vec<String> = v
        .get("parents")
        .and_then(|x| x.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|p| p.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let trashed = v.get("trashed").and_then(|x| x.as_bool()).unwrap_or(false);
    Some(FileSnapshot {
        id,
        name,
        mime_type,
        size,
        md5,
        parents,
        trashed,
    })
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Mutex;

    use serde_json::{Value, json};
    use tokio_util::sync::CancellationToken;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::daemon::in_flight::InFlightOps;
    use crate::drive::auth::StaticToken;
    use crate::reconcile::continuous::{self, Applied};
    use crate::state::items::{ItemState, NewSyncItem};
    use crate::state::ops::{self, Operation};
    use crate::state::{accounts, mapping};

    #[tokio::test]
    async fn fetch_changes_since_follows_next_page_token() {
        let server = MockServer::builder().start().await;
        // Page 1 (pageToken=start): one change + a nextPageToken, NO newStartPageToken.
        Mock::given(method("GET"))
            .and(query_param("pageToken", "start"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "nextPageToken": "p2",
                "changes": [{ "fileId": "a", "removed": false }],
            })))
            .mount(&server)
            .await;
        // Page 2 (pageToken=p2): the last page — newStartPageToken, no nextPageToken.
        Mock::given(method("GET"))
            .and(query_param("pageToken", "p2"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "newStartPageToken": "final",
                "changes": [{ "fileId": "b", "removed": false }],
            })))
            .mount(&server)
            .await;

        let http = DriveHttp::with_bases(
            Arc::new(StaticToken::new("t")),
            format!("{}/drive/v3", server.uri()),
            format!("{}/upload/drive/v3", server.uri()),
        )
        .unwrap();

        let (changes, new_token) = fetch_changes_since(&http, "start").await.unwrap();
        assert_eq!(changes.len(), 2, "both pages must be accumulated");
        assert_eq!(changes[0]["fileId"], "a");
        assert_eq!(changes[1]["fileId"], "b");
        assert_eq!(
            new_token, "final",
            "cursor must be the last page's newStartPageToken"
        );
    }

    #[tokio::test]
    async fn no_change_is_read_until_drive_gives_the_id_of_my_drive() {
        let tmp = tempfile::tempdir().unwrap();
        let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
        let conn = db.connection();
        let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
        let alias = metadata::ROOT_PLACEHOLDER;
        let mapping_id = mapping::upsert(conn, account, "/l", alias, None, None, 1)
            .await
            .unwrap();
        cursor::set(conn, mapping_id, "1", 1).await.unwrap();

        let server = MockServer::builder().start().await;
        Mock::given(path("/files/root"))
            .respond_with(ResponseTemplate::new(400))
            .up_to_n_times(2)
            .mount(&server)
            .await;
        Mock::given(path("/files/root"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "my-drive", "name": "My Drive", "mimeType": metadata::FOLDER_MIME,
            })))
            .mount(&server)
            .await;
        Mock::given(path("/changes"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "newStartPageToken": "2",
                "changes": [{
                    "fileId": "a",
                    "file": { "id": "a", "name": "a.txt", "parents": ["my-drive"] },
                }],
            })))
            .mount(&server)
            .await;

        let http =
            DriveHttp::with_bases(Arc::new(StaticToken::new("t")), server.uri(), server.uri())
                .unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        let cancel = tokio_util::sync::CancellationToken::new();
        let poller = tokio::spawn(run(
            http,
            db.clone(),
            mapping_id,
            Arc::new(RemoteRoot::new(alias.to_owned())),
            tx,
            Duration::from_millis(10),
            cancel.clone(),
        ));
        let batch = rx.recv().await.unwrap();
        cancel.cancel();
        drop(rx);
        poller.await.unwrap().unwrap();

        let paths: Vec<_> = batch.changes.iter().map(|c| &c.relative_path).collect();
        assert_eq!(paths, [&Some("a.txt".to_owned())]);
        let requests = server.received_requests().await.unwrap();
        let first: Vec<_> = requests.iter().take(4).map(|r| r.url.path()).collect();
        assert_eq!(
            first,
            ["/files/root", "/files/root", "/files/root", "/changes"]
        );
        let mapped = mapping::get_single(conn).await.unwrap().unwrap();
        assert_eq!(mapped.remote_folder_id, "my-drive");
    }

    /// A Drive polled by [`run`], whose batches are applied as the daemon does.
    struct Polled {
        _tmp: tempfile::TempDir,
        db: Db,
        mapping_id: MappingId,
        drive: Arc<Mutex<FakeDrive>>,
        batches: mpsc::Receiver<RemoteBatch>,
        applied: Applied,
        poller: tokio::task::JoinHandle<Result<()>>,
        _server: MockServer,
    }

    #[derive(Default)]
    struct FakeDrive {
        /// The entries of `changes.list` since the token `start`.
        changes: Vec<Value>,
        /// What is answered for the folders reported by no change.
        folders: HashMap<String, ResponseTemplate>,
        polls: usize,
    }

    impl FakeDrive {
        fn answer(&mut self, req: &wiremock::Request) -> ResponseTemplate {
            let id = req.url.path().rsplit('/').next().unwrap();
            if id == "changes" {
                self.polls += 1;
                return ResponseTemplate::new(200).set_body_json(json!({
                    "newStartPageToken": "end",
                    "changes": self.changes,
                }));
            }
            self.folders[id].clone()
        }
    }

    fn live(id: &str, parent: &str, mime: &str) -> Value {
        json!({ "fileId": id, "removed": false, "file": {
            "id": id, "name": id, "mimeType": mime, "size": "1", "md5Checksum": "m",
            "parents": [parent],
        }})
    }

    fn trashed(id: &str) -> Value {
        let mut change = live(id, "top", metadata::FOLDER_MIME);
        change["file"]["trashed"] = json!(true);
        change
    }

    impl Polled {
        /// `synced` are the items already here, as `(id, path, kind)`.
        async fn start(
            changes: Vec<Value>,
            folders: &[(&str, ResponseTemplate)],
            synced: &[(&str, &str, ItemKind)],
        ) -> Self {
            let tmp = tempfile::tempdir().unwrap();
            let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
            let conn = db.connection();
            let account = accounts::upsert(conn, "a@x", 1).await.unwrap();
            let mapping_id = mapping::upsert(conn, account, "/x", "top", None, None, 1)
                .await
                .unwrap();
            cursor::set(conn, mapping_id, "start", 1).await.unwrap();
            for (id, path, kind) in synced {
                let item = NewSyncItem {
                    mapping_id,
                    relative_path: (*path).to_owned(),
                    kind: *kind,
                    remote_id: Some((*id).to_owned()),
                    size: Some(1),
                    md5: Some("m".to_owned()),
                    local_inode: None,
                    last_synced_at: 1,
                    state: ItemState::Synced,
                };
                items::insert(conn, &item).await.unwrap();
            }

            let drive = Arc::new(Mutex::new(FakeDrive {
                changes,
                folders: folders
                    .iter()
                    .map(|(f, a)| ((*f).into(), a.clone()))
                    .collect(),
                polls: 0,
            }));
            let server = MockServer::builder().start().await;
            let answering = drive.clone();
            Mock::given(method("GET"))
                .respond_with(move |req: &wiremock::Request| answering.lock().unwrap().answer(req))
                .mount(&server)
                .await;
            let token = Arc::new(StaticToken::new("t"));
            let http = DriveHttp::with_bases(token, server.uri(), server.uri()).unwrap();
            let (tx, batches) = mpsc::channel(1);
            let poller = tokio::spawn(run(
                http,
                db.clone(),
                mapping_id,
                Arc::new(RemoteRoot::new("top".to_owned())),
                tx,
                Duration::from_millis(1),
                CancellationToken::new(),
            ));
            Self {
                _tmp: tmp,
                db,
                mapping_id,
                drive,
                batches,
                applied: Applied::default(),
                poller,
                _server: server,
            }
        }

        /// Drive answers for the folder from now on.
        fn answer_for(&self, id: &str) {
            let folder = json!({ "id": id, "name": id, "parents": ["top"] });
            let answer = ResponseTemplate::new(200).set_body_json(folder);
            let mut drive = self.drive.lock().unwrap();
            drive.folders.insert(id.to_owned(), answer);
        }

        fn polls(&self) -> usize {
            self.drive.lock().unwrap().polls
        }

        /// Apply the next batch. Returns the ids of its changes, and whether others are held.
        async fn apply_next(&mut self) -> (Vec<String>, bool) {
            let batch = tokio::time::timeout(Duration::from_secs(20), self.batches.recv())
                .await
                .unwrap()
                .unwrap();
            let ids = batch.changes.iter().map(|c| c.file_id.clone()).collect();
            let is_held = batch.new_token.is_none();
            let root = Path::new("/nonexistent");
            let in_flight = InFlightOps::new();
            continuous::apply_batch(
                batch,
                &mut self.applied,
                &self.db,
                self.mapping_id,
                root,
                &in_flight,
            )
            .await;
            (ids, is_held)
        }

        /// Apply the batches until nothing is held. Returns the ids of the last one.
        async fn apply_until_complete(&mut self) -> Vec<String> {
            loop {
                let (ids, is_held) = self.apply_next().await;
                if !is_held {
                    return ids;
                }
            }
        }

        async fn cursor(&self) -> String {
            let token = cursor::get(self.db.connection(), self.mapping_id).await;
            token.unwrap().unwrap()
        }

        async fn queued(&self, op: Operation) -> i64 {
            let counts = ops::count_by_op(self.db.connection()).await.unwrap();
            counts.get(&op).copied().unwrap_or(0)
        }
    }

    impl Drop for Polled {
        /// A request tried again later could reach the server of another test, on the same port.
        fn drop(&mut self) {
            self.poller.abort();
        }
    }

    #[tokio::test]
    async fn a_folder_drive_keeps_failing_on_holds_the_other_changes_for_ten_polls_only() {
        let changes = vec![
            live("in-broken", "broken", "text/plain"),
            live("other", "top", "text/plain"),
        ];
        let mut p = Polled::start(changes, &[("broken", ResponseTemplate::new(503))], &[]).await;

        assert_eq!(p.apply_next().await, (vec!["other".to_owned()], true));
        assert!(p.polls() >= 10, "{} polls", p.polls());
        for _ in 0..3 {
            assert_eq!(p.apply_next().await, (vec!["other".to_owned()], true));
        }
        assert_eq!(p.queued(Operation::Download).await, 1);
        assert_eq!(p.cursor().await, "start");

        p.answer_for("broken");
        assert_eq!(p.apply_until_complete().await, ["in-broken", "other"]);
        assert_eq!(p.cursor().await, "end");
        let row = items::get_by_remote_id(p.db.connection(), "in-broken").await;
        assert_eq!(row.unwrap().unwrap().relative_path, "broken/in-broken");
    }

    #[tokio::test]
    async fn only_an_answer_about_the_folder_tells_that_a_change_is_out_of_scope() {
        let limit = json!({ "error": { "errors": [{ "reason": "dailyLimitExceeded" }] } });
        for (answer, is_held) in [
            (ResponseTemplate::new(404), false),
            (ResponseTemplate::new(403), false),
            (ResponseTemplate::new(403).set_body_json(limit), true),
            (ResponseTemplate::new(408), true),
            (ResponseTemplate::new(503), true),
            (ResponseTemplate::new(200).set_body_string("<html>"), true),
            (ResponseTemplate::new(200).set_body_json(json!({})), true),
        ] {
            let case = format!("{answer:?}");
            let changes = vec![live("in-folder", "folder", "text/plain")];
            let mut p = Polled::start(changes, &[("folder", answer)], &[]).await;
            assert_eq!(p.apply_next().await, (vec![], is_held), "{case}");
            if is_held {
                p.answer_for("folder");
                assert_eq!(p.apply_until_complete().await, ["in-folder"], "{case}");
            }
        }
    }

    #[tokio::test]
    async fn a_change_made_while_others_are_held_is_applied() {
        let held = live("in-broken", "broken", "text/plain");
        let mut other = live("other", "top", "text/plain");
        let mut p = Polled::start(
            vec![held.clone(), other.clone()],
            &[("broken", ResponseTemplate::new(503))],
            &[],
        )
        .await;
        p.apply_next().await;

        other["file"]["md5Checksum"] = json!("m2");
        p.drive.lock().unwrap().changes = vec![held, other];
        for _ in 0..4 {
            p.apply_next().await;
        }
        assert_eq!(p.queued(Operation::Download).await, 2);
    }

    #[tokio::test]
    async fn an_error_of_the_database_while_changes_are_held_does_not_stop_the_polls() {
        let changes = vec![live("in-broken", "broken", "text/plain")];
        let broken = ResponseTemplate::new(503);
        let mut p = Polled::start(changes, &[("broken", broken)], &[]).await;
        let execute = |sql: &'static str| {
            let conn = p.db.connection().clone();
            async move { conn.call(move |c| Ok(c.execute_batch(sql)?)).await.unwrap() }
        };
        execute("ALTER TABLE sync_item RENAME TO broken_item").await;
        let failing = async {
            while p.polls() < MAX_FAILED_POLLS as usize + 3 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let polled = tokio::time::timeout(Duration::from_secs(20), failing).await;
        assert!(polled.is_ok(), "{} polls", p.polls());
        execute("ALTER TABLE broken_item RENAME TO sync_item").await;
        assert_eq!(p.apply_next().await, (vec![], true));
    }

    #[test]
    fn a_folder_that_answers_in_between_is_counted_from_the_start_again() {
        let mut known = Folders::default();
        let mut poll = |fails: bool| {
            if fails {
                known.failed.insert("f".to_owned());
            }
            known.settle_failures()
        };
        for _ in 0..MAX_FAILED_POLLS - 1 {
            assert!(!poll(true));
        }
        assert!(poll(false));
        for _ in 0..MAX_FAILED_POLLS - 1 {
            assert!(!poll(true));
        }
        assert!(poll(true));
    }

    /// What was moved out of the deleted folder would be deleted along here.
    #[tokio::test]
    async fn the_deletion_of_a_folder_waits_for_what_was_moved_out_of_it() {
        let changes = vec![
            live("moved", "broken", metadata::FOLDER_MIME),
            trashed("old"),
            trashed("unrelated"),
        ];
        let synced = [
            ("old", "old", ItemKind::Dir),
            ("moved", "old/moved", ItemKind::Dir),
            ("unrelated", "old2", ItemKind::Dir),
        ];
        let mut p =
            Polled::start(changes, &[("broken", ResponseTemplate::new(503))], &synced).await;

        assert_eq!(p.apply_next().await, (vec!["unrelated".to_owned()], true));
        p.answer_for("broken");
        let all = p.apply_until_complete().await;
        assert_eq!(all, ["moved", "old", "unrelated"]);
    }

    #[test]
    fn path_in_rejects_unsafe_components() {
        let folder = |name: &str| FolderRef {
            id: "dir-id".to_owned(),
            name: name.to_owned(),
        };
        assert_eq!(path_in(&[folder("sub")], "../escape"), None);
        assert_eq!(path_in(&[folder("..")], "ok.txt"), None);
        assert_eq!(path_in(&[], "ok.txt").as_deref(), Some("ok.txt"));
        assert_eq!(
            path_in(&[folder("a"), folder("b")], "ok.txt").as_deref(),
            Some("a/b/ok.txt")
        );
    }

    #[test]
    fn parse_snapshot_extracts_full_record() {
        let v = serde_json::json!({
            "id": "f1",
            "name": "n.txt",
            "mimeType": "text/plain",
            "size": "42",
            "md5Checksum": "deadbeef",
            "parents": ["p1", "p2"],
        });
        let s = parse_snapshot(&v).unwrap();
        assert_eq!(s.id, "f1");
        assert_eq!(s.size, Some(42));
        assert_eq!(s.md5.as_deref(), Some("deadbeef"));
        assert_eq!(s.parents, vec!["p1".to_owned(), "p2".to_owned()]);
    }

    #[test]
    fn parse_snapshot_tolerates_missing_optional_fields() {
        let v = serde_json::json!({"id": "f1", "name": "n.txt"});
        let s = parse_snapshot(&v).unwrap();
        assert!(s.size.is_none() && s.md5.is_none() && s.parents.is_empty());
    }

    #[test]
    fn parse_snapshot_rejects_missing_required() {
        assert!(parse_snapshot(&serde_json::json!({"name": "x"})).is_none());
        assert!(parse_snapshot(&serde_json::json!({"id": "x"})).is_none());
    }

    #[test]
    fn snapshot_is_folder_detects_mime() {
        let folder = FileSnapshot {
            id: "x".into(),
            name: "f".into(),
            mime_type: metadata::FOLDER_MIME.into(),
            size: None,
            md5: None,
            parents: vec![],
            trashed: false,
        };
        assert!(folder.is_folder());
    }
}
