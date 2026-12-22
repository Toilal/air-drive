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
//! `files.get`. No change is read as long as the id of the mapped root is not known.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;

use crate::drive::http::DriveHttp;
use crate::drive::metadata;
use crate::drive::root::RemoteRoot;
use crate::error::Result;
use crate::state::Db;
use crate::state::cursor;
use crate::state::mapping::MappingId;
use crate::state::unix_now;

/// One Drive change that reached the daemon — emitted by the poller, consumed
/// by `reconcile_remote`. `removed = true` means the file was **permanently
/// deleted or access was lost** (`file` is `None`). A *trash* is NOT a removal:
/// it surfaces as a normal change with `file` present and `file.trashed = true`.
#[derive(Debug, Clone)]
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

/// One fully-drained poll delta: the in-scope changes plus the
/// `newStartPageToken` to persist *after* they are durably applied. The consumer
/// owns cursor advancement so a failed apply re-fetches the batch next tick
/// rather than losing the change (the cursor is never advanced past unapplied
/// work).
#[derive(Debug, Clone)]
pub struct RemoteBatch {
    /// In-scope changes for this tick, in feed order.
    pub changes: Vec<RemoteChange>,
    /// Cursor to persist once every change above has been applied.
    pub new_token: String,
}

/// Snapshot of a Drive file as returned by `changes.list`. Mirrors the relevant
/// subset of [`crate::drive::metadata::DriveFileMeta`] plus the parents list
/// (needed for descendant filtering).
#[derive(Debug, Clone)]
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
    let mut folder_cache: HashMap<String, CachedFolder> = HashMap::new();

    loop {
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
            Err(crate::error::Error::Oauth(msg)) => {
                // OAuth refresh / 401 — persist the blocked flag so the
                // status surface reports "re-link account" and stop polling
                // until the user resolves it. The dispatcher follows the same
                // code path on the next op attempt.
                tracing::error!(error = %msg, "auth failure while polling Drive — daemon blocked");
                let _ = crate::state::meta::set_blocked(
                    db.connection(),
                    crate::state::meta::BlockedKind::Auth,
                    &msg,
                    unix_now(),
                )
                .await;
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
            folder_cache.insert(
                folder.id,
                CachedFolder {
                    name: folder.name,
                    parent,
                },
            );
        }

        let mut batch: Vec<RemoteChange> = Vec::new();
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
                let Some(folders) = folders_above(&http, f, root_id, &mut folder_cache).await
                else {
                    continue; // out of scope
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

/// Walk `file`'s parent chain (one `files.get` per hop not cached) until we either
/// reach `root_id` (file is in scope) or exhaust the chain (out of scope). Returns the
/// folders between the root and the file, outermost first, when in scope.
async fn folders_above(
    http: &DriveHttp,
    file: &FileSnapshot,
    root_id: &str,
    cache: &mut HashMap<String, CachedFolder>,
) -> Option<Vec<FolderRef>> {
    let mut chain: Vec<FolderRef> = Vec::new();
    let mut current_id = file.parents.first()?.clone();
    while current_id != root_id {
        if chain.iter().any(|f| f.id == current_id) {
            return None;
        }
        let folder = match cache.get(&current_id) {
            Some(cached) => cached.clone(),
            None => {
                let raw = metadata::get_file_raw(http, &current_id, "id,name,parents")
                    .await
                    .ok()?;
                let fetched = CachedFolder {
                    name: raw.get("name").and_then(|v| v.as_str())?.to_owned(),
                    parent: raw
                        .pointer("/parents/0")
                        .and_then(|v| v.as_str())
                        .map(str::to_owned),
                };
                cache.insert(current_id.clone(), fetched.clone());
                fetched
            }
        };
        chain.push(FolderRef {
            id: current_id,
            name: folder.name,
        });
        // Walked off the top without hitting `root_id` → out of scope.
        current_id = folder.parent?;
    }
    chain.reverse();
    Some(chain)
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
    use super::*;

    #[tokio::test]
    async fn fetch_changes_since_follows_next_page_token() {
        use crate::drive::auth::StaticToken;
        use wiremock::matchers::{method, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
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
        use wiremock::matchers::path;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        use crate::drive::auth::StaticToken;
        use crate::state::{accounts, mapping};

        let tmp = tempfile::tempdir().unwrap();
        let db = Db::open(&tmp.path().join("state.db")).await.unwrap();
        let conn = db.connection();
        let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
        let alias = metadata::ROOT_PLACEHOLDER;
        let mapping_id = mapping::upsert(conn, account, "/l", alias, None, None, 1)
            .await
            .unwrap();
        cursor::set(conn, mapping_id, "1", 1).await.unwrap();

        let server = MockServer::start().await;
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
