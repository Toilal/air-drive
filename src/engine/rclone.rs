//! `RcloneEngine` — the production [`SyncEngine`] backed by the `rclone` binary.
//!
//! Each call shells out via `tokio::process::Command` with `--config /dev/null` and the
//! Drive backend configured via `RCLONE_CONFIG_*` env vars so we don't have to touch
//! the user's own `rclone.conf`. The full set of overrides used:
//!
//! | env var                              | value                                |
//! |--------------------------------------|--------------------------------------|
//! | `RCLONE_CONFIG_AIRDRIVE_TYPE`          | `drive`                              |
//! | `RCLONE_CONFIG_AIRDRIVE_TOKEN`         | `{"access_token":…,"refresh_token":…,"expiry":…}` |
//! | `RCLONE_CONFIG_AIRDRIVE_CLIENT_ID`     | optional override from `[oauth]`     |
//! | `RCLONE_CONFIG_AIRDRIVE_CLIENT_SECRET` | optional override from `[oauth]`     |
//! | `RCLONE_CONFIG_AIRDRIVE_SCOPE`         | `drive`                              |
//!
//! Subcommands:
//!
//! - **upload**: via `DriveHttp`, a resumable upload that creates the file with an id made
//!   beforehand. Not rclone: `rclone copyto` replaces a file that has the name already, and
//!   leaves no way to tell whether a creation whose answer was lost went through.
//! - **download**: stages via [`super::staging`] then `rclone copyto airdrive:<id> <stage>`
//! - **update**: by id via `DriveHttp`, a resumable upload. Not rclone: when the local
//!   file changes mid-transfer, `rclone copyto` sees a checksum mismatch, removes the
//!   destination and retries as a new file — trashing the Drive id we track.
//! - **move_remote**: Drive `files.update` via `DriveHttp` (rename + reparent) —
//!   a metadata-only op; rclone addresses Drive by path, not id, so `moveto`
//!   cannot locate a source given only its id.
//! - **delete_remote**: by id via `DriveHttp` — a `trashed=true` PATCH (default,
//!   recoverable) or a `files.delete` (permanent), per `[sync].remote_deletes`.
//!   Not rclone: it addresses Drive by path, not id, so `rclone delete` cannot
//!   locate a file given only its id (same reasoning as move_remote).
//!
//! **Token handoff**: [`TokenProvider::rclone_token`] supplies the access token, its
//! real expiry, and — when available — the refresh token. With the refresh token plus
//! `client_id` + `client_secret` from `[oauth]`, rclone can refresh on its own during a
//! single long-running transfer instead of failing with `401` when the access token
//! expires mid-operation (issue #5). `--config /dev/null` is kept: rclone refreshes
//! in-memory and discards the write-back, since yup-oauth2 owns the canonical token.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

use crate::config::RemoteDeleteMode;
use crate::drive::auth::{RcloneToken, TokenProvider};
use crate::drive::http::DriveHttp;
use crate::engine::http::{OnDrive, check_version, in_trash, parse_remote_file, version_to_keep};
use crate::engine::staging::{self, Staged};
use crate::engine::{BulkDownload, BulkUpload, Deleted, RemoteFile, SyncEngine, Updated};
use crate::error::{Error, Result};

/// Where the `rclone` binary the engine drives came from. Surfaced via
/// `air-drive status --json` under `rclone.source` so the user can audit which binary
/// is actually in use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RcloneSource {
    /// `[rclone].path` from `config.toml`.
    Config,
    /// First `rclone` found on `$PATH`.
    Path,
    /// Cached binary at `$XDG_CACHE_HOME/air-drive/bin/rclone`.
    Cache,
    /// Downloaded by the daemon from `downloads.rclone.org`.
    Downloaded,
}

/// Resolved rclone binary handle.
#[derive(Debug, Clone)]
pub struct RcloneBinary {
    /// Absolute path to the binary.
    pub path: PathBuf,
    /// Version string as reported by `rclone version` (e.g. `"1.65.2"`).
    pub version: String,
    /// Where the binary came from.
    pub source: RcloneSource,
}

/// Conventional remote name we use in every rclone invocation. Configured per-call
/// via `RCLONE_CONFIG_AIRDRIVE_*` env vars (see module docs).
const REMOTE_NAME: &str = "airdrive";

/// rclone-backed sync engine.
///
/// Downloads and bulk transfers go through the rclone binary so we get its chunked /
/// parallel / resumable machinery. A file is created or updated through the Drive API, by its
/// id. For downloads we have
/// to do a one-shot `files.get` against DriveHttp first because rclone's
/// Drive backend addresses by path, not by id, and we want to fetch by id;
/// the lookup gives us the file's name + parent id, which we then plug into
/// `rclone copyto airdrive:<name> <staging> --drive-root-folder-id <parent>`.
#[derive(Clone)]
pub struct RcloneEngine {
    binary: RcloneBinary,
    token_provider: Arc<dyn TokenProvider>,
    client_id: Option<String>,
    /// OAuth `client_secret` from `[oauth]`. Passed to rclone alongside `client_id`
    /// so it can refresh the access token itself during a long transfer. `None`
    /// (embedded client, no override) means rclone cannot self-refresh — see #180.
    client_secret: Option<String>,
    /// Watched local root, used as the base for [`staging::stage_path`] on downloads.
    local_root: PathBuf,
    /// Shared Drive REST client. Used for the metadata lookup that precedes
    /// every `download` (rclone Drive addresses by path; we have the id), and
    /// for the id-addressed delete/trash that rclone cannot express.
    http: DriveHttp,
    /// How a propagated deletion removes the remote object: trash (recoverable)
    /// or permanent. From `[sync].remote_deletes`.
    delete_mode: RemoteDeleteMode,
}

impl std::fmt::Debug for RcloneEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RcloneEngine")
            .field("binary", &self.binary)
            .field("client_id", &self.client_id)
            .field("local_root", &self.local_root)
            .finish()
    }
}

impl RcloneEngine {
    /// Build a new engine.
    ///
    /// - `binary` — already resolved via [`super::rclone_path::resolve`].
    /// - `token_provider` — supplies the access token rclone is configured with on
    ///   every invocation. Refresh is the provider's responsibility.
    /// - `client_id` — optional OAuth client_id override from `Config.oauth.client_id`.
    /// - `client_secret` — companion `client_secret` from `Config.oauth.client_secret`,
    ///   passed to rclone so it can self-refresh the token during long transfers.
    /// - `local_root` — watched local folder; used as the base for staged downloads.
    /// - `delete_mode` — trash vs permanent deletion, from `[sync].remote_deletes`.
    pub fn new(
        binary: RcloneBinary,
        token_provider: Arc<dyn TokenProvider>,
        client_id: Option<String>,
        client_secret: Option<String>,
        local_root: PathBuf,
        http: DriveHttp,
        delete_mode: RemoteDeleteMode,
    ) -> Self {
        Self {
            binary,
            token_provider,
            client_id,
            client_secret,
            local_root,
            http,
            delete_mode,
        }
    }

    /// Borrow the resolved binary descriptor (for status output).
    pub fn binary(&self) -> &RcloneBinary {
        &self.binary
    }

    /// Build a `Command` with the conventional remote configured via env. Caller adds
    /// the subcommand-specific args (`copyto`, `moveto`, `delete`, …) and runs it.
    async fn base_command(&self) -> Result<Command> {
        let creds = self.token_provider.rclone_token().await?;
        // Without client credentials rclone can't refresh even when it has a refresh
        // token — it would fall back to its own built-in client, which doesn't match
        // our token. This is the embedded-client case (see #180); flag it for the long
        // transfers it affects without spamming every invocation at a higher level.
        if creds.refresh_token.is_some() && self.client_secret.is_none() {
            tracing::debug!(
                "rclone has a refresh token but no client_secret; it cannot self-refresh \
                 (set [oauth].client_id + client_secret) — long transfers may hit 401"
            );
        }
        let token_json = format_token_json(&creds);
        let mut cmd = Command::new(&self.binary.path);
        cmd.env("RCLONE_CONFIG_AIRDRIVE_TYPE", "drive")
            .env("RCLONE_CONFIG_AIRDRIVE_TOKEN", token_json)
            .env("RCLONE_CONFIG_AIRDRIVE_SCOPE", "drive");
        if let Some(cid) = &self.client_id {
            cmd.env("RCLONE_CONFIG_AIRDRIVE_CLIENT_ID", cid);
        }
        if let Some(cs) = &self.client_secret {
            cmd.env("RCLONE_CONFIG_AIRDRIVE_CLIENT_SECRET", cs);
        }
        cmd.arg("--config")
            .arg("/dev/null") // never touch the user's rclone.conf
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            // Kill the child if its owning future is dropped (e.g. the dispatcher
            // task is aborted at shutdown) instead of leaking a detached rclone.
            .kill_on_drop(true);
        Ok(cmd)
    }

    /// The error of an rclone that exited non-zero. It exits the same way whether the file
    /// or Drive is the problem, so Drive is asked: when it cannot be reached, or refuses
    /// the account, its own error is returned.
    async fn failure(&self, stderr: String) -> Error {
        match self.http.probe().await {
            Err(e) if e.is_access_failure() => {
                tracing::warn!(target: "rclone", %stderr, "rclone failed without access to Drive");
                e
            }
            _ => Error::Rclone { stderr },
        }
    }

    /// Spawn `cmd` and capture stdout/stderr. Maps non-zero exits with [`Self::failure`].
    async fn run(&self, mut cmd: Command) -> Result<Vec<u8>> {
        let out = cmd.output().await.map_err(|e| Error::Rclone {
            stderr: format!("spawn rclone: {e}"),
        })?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
            return Err(self.failure(stderr).await);
        }
        Ok(out.stdout)
    }

    /// Spawn `cmd` for a long-running bulk transfer and **stream** its stderr to
    /// the `rclone` tracing target line by line (rclone writes `--stats` /
    /// `-v` progress to stderr), so the operator sees live progress at `info`
    /// instead of a silent multi-minute pause. The last few stderr lines are
    /// retained and given to [`Self::failure`] on a non-zero exit.
    async fn run_streaming(&self, mut cmd: Command) -> Result<()> {
        // This path drains only stderr (where rclone writes `--stats`/`-v`). If
        // stdout stayed piped and rclone wrote enough to it to fill the OS pipe
        // buffer, rclone would block on the write and we'd deadlock waiting on
        // stderr. The bulk transfer needs nothing from stdout, so discard it.
        cmd.stdout(Stdio::null());
        let mut child = cmd.spawn().map_err(|e| Error::Rclone {
            stderr: format!("spawn rclone: {e}"),
        })?;
        // Keep a small tail of stderr so a failure carries actionable context
        // even though we've already streamed the lines out to the log.
        let mut tail: std::collections::VecDeque<String> = std::collections::VecDeque::new();
        if let Some(stderr) = child.stderr.take() {
            let mut lines = BufReader::new(stderr).lines();
            while let Some(line) = lines.next_line().await.map_err(Error::Io)? {
                tracing::info!(target: "rclone", "{line}");
                tail.push_back(line);
                if tail.len() > 20 {
                    tail.pop_front();
                }
            }
        }
        let status = child.wait().await.map_err(|e| Error::Rclone {
            stderr: format!("wait rclone: {e}"),
        })?;
        if !status.success() {
            let stderr = tail.into_iter().collect::<Vec<_>>().join("\n");
            return Err(self.failure(stderr).await);
        }
        Ok(())
    }

    /// Write a `--files-from-raw` list, one path per line, under the local staging dir
    /// and return its path. The caller is responsible for discarding it.
    ///
    /// A path that holds a line break cannot be in it and is left out. `None` when no path
    /// is left.
    fn write_files_from(local_root: &Path, rel_paths: &[&str]) -> Result<Option<PathBuf>> {
        let mut listed = rel_paths.to_vec();
        listed.retain(|path| !path.contains(['\n', '\r']));
        if listed.is_empty() {
            return Ok(None);
        }
        let path = staging::stage_path(local_root, "bulk-files-from.txt")?;
        std::fs::write(&path, listed.join("\n"))?;
        Ok(Some(path))
    }

    /// Append the bootstrap-bulk flags shared by both directions: the
    /// `--files-from-raw` set, bounded parallelism, and streamed one-line progress
    /// stats. The `copy` subcommand and the src/dst operands are added by the
    /// caller *before* this — rclone parses the first positional as the
    /// subcommand, so `copy` MUST come first. Empty directories are propagated by
    /// the reconciler's directory pass, not here, so `--create-empty-src-dirs`
    /// is intentionally omitted (it would risk duplicate Drive folders).
    fn add_bulk_flags(cmd: &mut Command, files_from: &Path) {
        cmd.arg("--files-from-raw")
            .arg(files_from)
            // Follow symlinks so a `[watch].symlinks = follow` tree uploads link
            // targets' bytes during the initial bulk copy. Harmless when the
            // `--files-from-raw` set contains no links (the `skip` default).
            .arg("--copy-links")
            .arg("--transfers")
            .arg("8")
            .arg("--checkers")
            .arg("16")
            .arg("--stats")
            .arg("1s")
            .arg("--stats-one-line")
            .arg("-v");
    }
}

/// Placeholder expiry used when the provider can't supply a real one (e.g.
/// [`crate::drive::auth::StaticToken`] in tests). Far enough out that rclone treats
/// the token as fresh — the legacy behaviour.
const FAR_FUTURE_EXPIRY: &str = "2099-01-01T00:00:00Z";

/// Encode the credentials in the JSON shape rclone's Drive backend expects:
/// `{"access_token": ..., "token_type": "Bearer", "expiry": ..., "refresh_token": ...}`.
///
/// The `expiry` is the token's **real** RFC 3339 expiry when known, so rclone refreshes
/// itself exactly when needed during a long transfer; it falls back to a far-future
/// placeholder otherwise. `refresh_token` is included only when available — with it (and
/// `client_id` + `client_secret`) rclone can self-refresh; without it, only the access
/// token's remaining lifetime is usable. Built with `serde_json` so string escaping is
/// handled correctly.
fn format_token_json(creds: &RcloneToken) -> String {
    let expiry = creds
        .expiry_rfc3339
        .clone()
        .unwrap_or_else(|| FAR_FUTURE_EXPIRY.to_owned());
    let mut map = serde_json::Map::new();
    map.insert(
        "access_token".to_owned(),
        serde_json::Value::String(creds.access_token.clone()),
    );
    map.insert(
        "token_type".to_owned(),
        serde_json::Value::String("Bearer".to_owned()),
    );
    map.insert("expiry".to_owned(), serde_json::Value::String(expiry));
    if let Some(rt) = &creds.refresh_token {
        map.insert(
            "refresh_token".to_owned(),
            serde_json::Value::String(rt.clone()),
        );
    }
    serde_json::Value::Object(map).to_string()
}

#[async_trait::async_trait]
impl SyncEngine for RcloneEngine {
    async fn upload(
        &self,
        local: &Path,
        remote_parent_id: &str,
        name: &str,
        id: &str,
    ) -> Result<RemoteFile> {
        let mut source = tokio::fs::File::open(local).await?;
        // Drive finds the type by itself when the name does not tell it. A `.gdoc` is a
        // file like any other: with the type its name tells, Drive would make a document of it.
        let mime = mime_guess::from_path(name)
            .first_raw()
            .filter(|mime| !crate::reconcile::shortcut::is_native(mime))
            .map(str::to_owned);
        let mut metadata = content_metadata(&source, mime).await?;
        metadata.insert("id".to_owned(), id.into());
        metadata.insert("name".to_owned(), name.into());
        metadata.insert("parents".to_owned(), vec![remote_parent_id].into());
        let file = self
            .http
            .post_upload_resumable(&metadata.into(), FILE_FIELDS, &mut source)
            .await?;
        parse_remote_file(&file)
    }

    async fn update(&self, remote_id: &str, local: &Path, replaces: &[String]) -> Result<Updated> {
        let mut source = tokio::fs::File::open(local).await?;
        let mime = match check_version(&self.http, remote_id, replaces).await? {
            OnDrive::Expected { mime } => mime,
            OnDrive::Other(version) => return Ok(Updated::OtherVersion(version)),
            OnDrive::InTrash => return Err(in_trash(remote_id)),
        };
        // Without the current MIME type, Drive finds one again from the bytes.
        let metadata = content_metadata(&source, mime).await?;
        let file = self
            .http
            .patch_upload_resumable(remote_id, &metadata.into(), FILE_FIELDS, &mut source)
            .await?;
        parse_remote_file(&file).map(Updated::Sent)
    }

    async fn download(&self, remote_id: &str, local_root: &Path) -> Result<Staged> {
        // Prefer the explicitly threaded `local_root`; fall back to the engine's
        // configured root if the caller passed an empty path (defensive).
        let staging_root: &Path = if local_root.as_os_str().is_empty() {
            &self.local_root
        } else {
            local_root
        };
        let staging_path = staging::stage_path(staging_root, remote_id)?;

        // Look up name + parent so we can address the file the way rclone wants
        // it (`<remote>:<path>` with `--drive-root-folder-id <folder>`). One
        // cheap GET against `files.get?fields=name,parents` — much cheaper than
        // streaming the bytes through this process when the file is large
        // (rclone's chunked + parallel download takes over for the actual
        // transfer).
        let meta =
            match crate::drive::metadata::get_file_raw(&self.http, remote_id, "id,name,parents")
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    staging::discard(&staging_path)?;
                    return Err(e);
                }
            };
        let name = meta
            .get("name")
            .and_then(|v| v.as_str())
            .ok_or_else(|| Error::Drive(format!("file {remote_id} has no `name`")))?
            .to_owned();
        let parent_id = meta
            .get("parents")
            .and_then(|v| v.as_array())
            .and_then(|a| a.first())
            .and_then(|p| p.as_str())
            .ok_or_else(|| Error::Drive(format!("file {remote_id} has no `parents`")))?
            .to_owned();

        let mut cmd = self.base_command().await?;
        cmd.arg("copyto")
            .arg(format!("{REMOTE_NAME}:{name}"))
            .arg(&staging_path)
            .arg("--drive-root-folder-id")
            .arg(&parent_id);
        if let Err(e) = self.run(cmd).await {
            staging::discard(&staging_path)?;
            return Err(e);
        }
        Staged::new(staging_path).await
    }

    async fn move_remote(
        &self,
        remote_id: &str,
        new_parent_id: &str,
        new_name: &str,
    ) -> Result<()> {
        // A rename/move is a pure metadata change, so drive it through the Drive
        // API (`files.update`) rather than `rclone moveto`: rclone addresses Drive
        // by path, not id, so given only the object's id it cannot locate the
        // source and fails with "directory not found". This mirrors the HTTP
        // engine and the create/remove-dir paths, which also use `DriveHttp` for
        // metadata-only operations.
        let current =
            crate::drive::metadata::get_file_raw(&self.http, remote_id, "id,parents").await?;
        let old_parents: Vec<String> = current
            .get("parents")
            .and_then(|x| x.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();

        let mut query: Vec<(&str, &str)> = Vec::new();
        let add = new_parent_id.to_owned();
        let remove = old_parents.join(",");
        let needs_move = !old_parents.iter().any(|p| p == new_parent_id);
        if needs_move {
            query.push(("addParents", &add));
            query.push(("removeParents", &remove));
        }
        let body = serde_json::json!({ "name": new_name });
        self.http
            .patch_json(&format!("files/{remote_id}"), &query, &body)
            .await?;
        Ok(())
    }

    async fn delete_remote(&self, remote_id: &str, versions: Option<&[String]>) -> Result<Deleted> {
        if let Some(version) = version_to_keep(&self.http, remote_id, versions).await? {
            return Ok(Deleted::OtherVersion(version));
        }
        // Address by id via the Drive API, not rclone: rclone addresses Drive by
        // path, so `rclone delete airdrive:<id>` treats the id as a path, fails
        // to resolve it, and reports "directory not found". This mirrors
        // `remove_dir_remote` and `HttpEngine::delete_remote`, keeping the two
        // engines substitutable (principle IV).
        match self.delete_mode {
            RemoteDeleteMode::Trash => crate::drive::metadata::trash(&self.http, remote_id).await?,
            RemoteDeleteMode::Permanent => self.http.delete(&format!("files/{remote_id}")).await?,
        }
        Ok(Deleted::Done)
    }

    async fn create_dir_remote(&self, remote_parent_id: &str, name: &str) -> Result<RemoteFile> {
        // Folder create is a metadata op, not a byte transfer — handle it via
        // DriveHttp like the other metadata lookups this engine already does
        // (download/update both call `files.get`), rather than shelling out to
        // `rclone mkdir` (which addresses by path and wouldn't return the id).
        let meta =
            crate::drive::metadata::create_folder(&self.http, remote_parent_id, name).await?;
        Ok(RemoteFile {
            id: meta.id,
            mime: meta.mime_type,
            size: 0,
            md5: None,
        })
    }

    async fn remove_dir_remote(&self, remote_id: &str) -> Result<()> {
        // `rclone delete` removes files, not a directory itself; address the
        // (expected-empty) folder by id via the Drive API, honouring the same
        // trash-vs-permanent policy as file deletes.
        match self.delete_mode {
            RemoteDeleteMode::Trash => crate::drive::metadata::trash(&self.http, remote_id).await,
            RemoteDeleteMode::Permanent => self.http.delete(&format!("files/{remote_id}")).await,
        }
    }

    async fn bulk_download(
        &self,
        items: &[BulkDownload],
        remote_root_id: &str,
        local_root: &Path,
    ) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        // rclone addresses Drive by path, so it needs only the relative paths;
        // the Drive ids carried by `items` are for the id-addressed HTTP engine.
        let rel_paths: Vec<&str> = items.iter().map(|i| i.rel_path.as_str()).collect();
        let Some(files_from) = Self::write_files_from(local_root, &rel_paths)? else {
            return Ok(());
        };
        let mut cmd = self.base_command().await?;
        // `copy` MUST be the first positional (rclone reads it as the
        // subcommand), then source → destination.
        cmd.arg("copy")
            .arg(format!("{REMOTE_NAME}:"))
            .arg(local_root)
            .arg("--drive-root-folder-id")
            .arg(remote_root_id)
            // Native Google Docs have no downloadable bytes; the reconciler
            // handles them as shortcuts and leaves them out of `items`. Skip
            // them defensively so a stray entry can't trigger an export.
            .arg("--drive-skip-gdocs");
        Self::add_bulk_flags(&mut cmd, &files_from);
        let result = self.run_streaming(cmd).await;
        let _ = staging::discard(&files_from);
        result
    }

    async fn bulk_upload(
        &self,
        items: &[BulkUpload],
        local_root: &Path,
        remote_root_id: &str,
    ) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        // rclone recreates the remote folder tree itself from the relative
        // paths, so the per-file `remote_parent_id` is unused here (it serves
        // the id-addressed HTTP engine).
        let rel_paths: Vec<&str> = items.iter().map(|i| i.rel_path.as_str()).collect();
        let Some(files_from) = Self::write_files_from(local_root, &rel_paths)? else {
            return Ok(());
        };
        let mut cmd = self.base_command().await?;
        // `copy` MUST be the first positional (rclone reads it as the
        // subcommand), then source → destination.
        cmd.arg("copy")
            .arg(local_root)
            .arg(format!("{REMOTE_NAME}:"))
            .arg("--drive-root-folder-id")
            .arg(remote_root_id);
        Self::add_bulk_flags(&mut cmd, &files_from);
        let result = self.run_streaming(cmd).await;
        let _ = staging::discard(&files_from);
        result
    }
}

/// What Drive is asked to tell of a file it just got.
const FILE_FIELDS: &str = "id,mimeType,size,md5Checksum";

/// What is told to Drive along with the content of `source`.
async fn content_metadata(
    source: &tokio::fs::File,
    mime: Option<String>,
) -> Result<serde_json::Map<String, serde_json::Value>> {
    let mut metadata = serde_json::Map::new();
    if let Some(mime) = mime {
        metadata.insert("mimeType".to_owned(), mime.into());
    }
    let modified = source.metadata().await?.modified()?;
    if let Ok(ts) =
        time::OffsetDateTime::from(modified).format(&time::format_description::well_known::Rfc3339)
    {
        metadata.insert("modifiedTime".to_owned(), ts.into());
    }
    Ok(metadata)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drive::auth::StaticToken;

    fn dummy_binary() -> RcloneBinary {
        RcloneBinary {
            path: PathBuf::from("/usr/bin/rclone"),
            version: "1.65.0".into(),
            source: RcloneSource::Path,
        }
    }

    #[test]
    fn engine_exposes_resolved_binary() {
        let token = Arc::new(StaticToken::new("tok"));
        let http = DriveHttp::with_bases(token.clone(), "http://x", "http://x/upload").unwrap();
        let engine = RcloneEngine::new(
            dummy_binary(),
            token,
            None,
            None,
            PathBuf::from("/tmp/root"),
            http,
            RemoteDeleteMode::Trash,
        );
        assert_eq!(engine.binary().version, "1.65.0");
        assert_eq!(engine.binary().source, RcloneSource::Path);
    }

    fn creds(access: &str, refresh: Option<&str>, expiry: Option<&str>) -> RcloneToken {
        RcloneToken {
            access_token: access.to_owned(),
            refresh_token: refresh.map(str::to_owned),
            expiry_rfc3339: expiry.map(str::to_owned),
        }
    }

    #[test]
    fn format_token_json_escapes_quotes_and_backslashes() {
        let s = format_token_json(&creds(r#"abc"\xyz"#, None, None));
        assert!(s.contains(r#""access_token":"abc\"\\xyz""#));
        assert!(s.contains(r#""token_type":"Bearer""#));
    }

    #[test]
    fn format_token_json_without_expiry_uses_far_future_and_omits_refresh() {
        let s = format_token_json(&creds("tok", None, None));
        assert!(s.contains("2099-01-01"));
        assert!(!s.contains("refresh_token"));
    }

    #[test]
    fn format_token_json_includes_real_expiry_and_refresh_when_present() {
        let s = format_token_json(&creds("tok", Some("rt-123"), Some("2030-06-01T12:00:00Z")));
        assert!(s.contains(r#""expiry":"2030-06-01T12:00:00Z""#));
        assert!(s.contains(r#""refresh_token":"rt-123""#));
        assert!(!s.contains("2099-01-01"));
    }

    /// Token provider that returns a full credential bundle (refresh token + real
    /// expiry), to exercise the rclone self-refresh handoff in `base_command`.
    struct FullToken;

    #[async_trait::async_trait]
    impl TokenProvider for FullToken {
        async fn token(&self) -> Result<String> {
            Ok("acc".to_owned())
        }
        async fn rclone_token(&self) -> Result<RcloneToken> {
            Ok(RcloneToken {
                access_token: "acc".to_owned(),
                refresh_token: Some("rt-xyz".to_owned()),
                expiry_rfc3339: Some("2030-01-01T00:00:00Z".to_owned()),
            })
        }
    }

    /// Collect a command's environment into a map of UTF-8 key/value pairs.
    fn env_map(cmd: &Command) -> std::collections::HashMap<String, String> {
        cmd.as_std()
            .get_envs()
            .filter_map(|(k, v)| Some((k.to_str()?.to_owned(), v?.to_str()?.to_owned())))
            .collect()
    }

    fn test_http() -> DriveHttp {
        DriveHttp::with_bases(
            Arc::new(StaticToken::new("x")),
            "http://x",
            "http://x/upload",
        )
        .unwrap()
    }

    #[tokio::test]
    async fn base_command_injects_client_secret_and_full_token() {
        let engine = RcloneEngine::new(
            dummy_binary(),
            Arc::new(FullToken),
            Some("cid".to_owned()),
            Some("csecret".to_owned()),
            PathBuf::from("/tmp/root"),
            test_http(),
            RemoteDeleteMode::Trash,
        );
        let cmd = engine.base_command().await.unwrap();
        let env = env_map(&cmd);
        assert_eq!(
            env.get("RCLONE_CONFIG_AIRDRIVE_CLIENT_ID")
                .map(String::as_str),
            Some("cid")
        );
        assert_eq!(
            env.get("RCLONE_CONFIG_AIRDRIVE_CLIENT_SECRET")
                .map(String::as_str),
            Some("csecret")
        );
        let token = env.get("RCLONE_CONFIG_AIRDRIVE_TOKEN").unwrap();
        assert!(token.contains(r#""refresh_token":"rt-xyz""#), "{token}");
        assert!(
            token.contains(r#""expiry":"2030-01-01T00:00:00Z""#),
            "{token}"
        );
    }

    #[tokio::test]
    async fn create_and_remove_dir_remote_go_through_http_not_rclone() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        // RcloneEngine's directory methods are metadata ops that use `self.http`
        // (DriveHttp), bypassing the rclone subprocess — so they're testable
        // against a mock HTTP server without rclone present. The dummy binary
        // path below is never executed.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/files"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "folder-123",
                "name": "newdir",
                "mimeType": "application/vnd.google-apps.folder",
            })))
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/files/folder-123"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;

        let token = Arc::new(StaticToken::new("t"));
        let http = DriveHttp::with_bases(token.clone(), server.uri(), server.uri()).unwrap();
        let engine = RcloneEngine::new(
            dummy_binary(),
            token,
            None,
            None,
            PathBuf::from("/tmp/root"),
            http,
            // Permanent so remove_dir_remote issues the DELETE this test mocks.
            RemoteDeleteMode::Permanent,
        );

        let rf = engine
            .create_dir_remote("parent-id", "newdir")
            .await
            .unwrap();
        assert_eq!(rf.id, "folder-123");
        assert_eq!(rf.mime, "application/vnd.google-apps.folder");

        // Must not error — exercises remove_dir_remote's files.delete path.
        engine.remove_dir_remote("folder-123").await.unwrap();
    }

    #[tokio::test]
    async fn delete_remote_trash_mode_patches_trashed_not_deletes() {
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        // Default (Trash) mode must PATCH `trashed=true` by id, never DELETE.
        let server = MockServer::start().await;
        Mock::given(method("PATCH"))
            .and(path("/files/file-abc"))
            .and(body_json(serde_json::json!({ "trashed": true })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "file-abc",
            })))
            .mount(&server)
            .await;

        let token = Arc::new(StaticToken::new("t"));
        let http = DriveHttp::with_bases(token.clone(), server.uri(), server.uri()).unwrap();
        let engine = RcloneEngine::new(
            dummy_binary(),
            token,
            None,
            None,
            PathBuf::from("/tmp/root"),
            http,
            RemoteDeleteMode::Trash,
        );

        // No DELETE mock is mounted: if the engine issued one, wiremock would 404
        // and `delete_remote` would error. A clean return proves it PATCHed.
        engine.delete_remote("file-abc", None).await.unwrap();
    }

    /// Drive would make a Google document of a file sent with such a type.
    #[tokio::test]
    async fn upload_leaves_out_the_type_of_a_google_document() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let refused = ResponseTemplate::new(400);
        let mock = Mock::given(method("POST")).respond_with(refused);
        mock.mount(&server).await;
        let token = Arc::new(StaticToken::new("t"));
        let http = DriveHttp::with_bases(token.clone(), server.uri(), server.uri()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let (root, mode) = (dir.path().to_owned(), RemoteDeleteMode::Trash);
        let engine = RcloneEngine::new(dummy_binary(), token, None, None, root, http, mode);
        let local = dir.path().join("local");
        std::fs::write(&local, b"{}").unwrap();
        for name in ["a.gdoc", "a.gsheet", "a.gslides"] {
            engine
                .upload(&local, "folder", name, "new")
                .await
                .unwrap_err();
        }
        for request in server.received_requests().await.unwrap() {
            let body = String::from_utf8_lossy(&request.body).into_owned();
            assert!(!body.contains("mimeType"), "{body}");
        }
    }

    #[tokio::test]
    async fn update_overwrites_by_id_without_rclone() {
        use wiremock::matchers::{body_partial_json, body_string, method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/files/file-abc"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "mimeType": "application/x-keepass2" })),
            )
            .mount(&server)
            .await;
        Mock::given(method("PATCH"))
            .and(path("/upload/files/file-abc"))
            .and(query_param("uploadType", "resumable"))
            .and(body_partial_json(serde_json::json!({
                "mimeType": "application/x-keepass2",
                "modifiedTime": "2026-12-21T11:12:43Z",
            })))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("location", format!("{}/session", server.uri())),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/session"))
            .and(body_string("new content"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "file-abc",
                "mimeType": "application/x-keepass2",
                "size": "11",
                "md5Checksum": "cafe",
            })))
            .expect(1)
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let local = dir.path().join("db.kdbx");
        std::fs::write(&local, b"new content").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&local)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_797_851_563))
            .unwrap();

        let token = Arc::new(StaticToken::new("t"));
        let http = DriveHttp::with_bases(
            token.clone(),
            server.uri(),
            format!("{}/upload", server.uri()),
        )
        .unwrap();
        let mut binary = dummy_binary();
        binary.path = PathBuf::from("/nonexistent/rclone");
        let engine = RcloneEngine::new(
            binary,
            token,
            None,
            None,
            dir.path().to_path_buf(),
            http,
            RemoteDeleteMode::Trash,
        );

        let Updated::Sent(rf) = engine.update("file-abc", &local, &[]).await.unwrap() else {
            panic!("the content should be sent");
        };
        assert_eq!(rf.id, "file-abc");
        assert_eq!(rf.size, 11);
        assert_eq!(rf.md5.as_deref(), Some("cafe"));
    }

    /// An engine whose rclone keeps its list of files in `<dir>/list`, then runs the real one,
    /// if there is one, with `<dir>/drive` in the place of Drive.
    fn engine_on_disk(dir: &Path) -> RcloneEngine {
        let script = r#"#!/bin/sh
            dir=${0%/*}
            for arg; do
                [ "$prev" = --files-from-raw ] && cp "$arg" "$dir/list"
                prev=$arg
            done
            command -v rclone >/dev/null || exit 0
            export RCLONE_CONFIG_AIRDRIVE_TYPE=alias
            export RCLONE_CONFIG_AIRDRIVE_REMOTE="$dir/drive"
            exec rclone "$@"
        "#;
        let path = dir.join("rclone.sh");
        // Written by another process: a file this one has open for writing, or a child it is
        // forking meanwhile, cannot be run.
        let written = std::process::Command::new("sh")
            .args(["-c", r#"printf %s "$1" > "$2" && chmod +x "$2""#, "sh"])
            .arg(script)
            .arg(&path)
            .status();
        assert!(written.unwrap().success());
        let binary = RcloneBinary {
            path,
            ..dummy_binary()
        };
        let (token, mode) = (Arc::new(StaticToken::new("t")), RemoteDeleteMode::Trash);
        let root = dir.join("local");
        RcloneEngine::new(binary, token, None, None, root, test_http(), mode)
    }

    #[tokio::test]
    async fn a_bulk_transfer_takes_each_name_as_it_is() {
        let listed = [
            "#todo.txt",
            ";a.txt",
            " before",
            "after ",
            "[a]*{b}?.txt",
            "docs/#b.txt",
            "docs/ c ",
        ];
        let left_out = ["line\nbreak.txt", "docs/return\r"];
        let has_rclone = std::process::Command::new("rclone")
            .arg("version")
            .output()
            .is_ok_and(|out| out.status.success());
        if !has_rclone {
            eprintln!("rclone is not installed: only the list it gets is checked");
        }
        for is_upload in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let (local, drive) = (tmp.path().join("local"), tmp.path().join("drive"));
            let (from, to) = match is_upload {
                true => (&local, &drive),
                false => (&drive, &local),
            };
            for side in [from, to] {
                std::fs::create_dir_all(side.join("docs")).unwrap();
            }
            let engine = engine_on_disk(tmp.path());
            let transfer = async |paths: &[&str]| {
                if is_upload {
                    let items = paths.iter().map(|path| BulkUpload {
                        rel_path: (*path).to_owned(),
                        remote_parent_id: String::new(),
                        name: String::new(),
                    });
                    let items: Vec<_> = items.collect();
                    engine.bulk_upload(&items, &local, "root").await.unwrap();
                } else {
                    let items = paths.iter().map(|path| BulkDownload {
                        remote_id: String::new(),
                        rel_path: (*path).to_owned(),
                    });
                    let items: Vec<_> = items.collect();
                    engine.bulk_download(&items, "root", &local).await.unwrap();
                }
            };
            for path in listed.iter().chain(&left_out) {
                std::fs::write(from.join(path), path).unwrap();
            }

            transfer(&left_out).await;
            assert!(!tmp.path().join("list").exists());
            transfer(&[&listed[..], &left_out].concat()).await;
            let list = std::fs::read_to_string(tmp.path().join("list")).unwrap();
            assert_eq!(list.split('\n').collect::<Vec<_>>(), listed);
            if has_rclone {
                for path in listed {
                    assert_eq!(std::fs::read_to_string(to.join(path)).unwrap(), path);
                }
                assert!(left_out.iter().all(|path| !to.join(path).exists()));
            }
        }
    }

    #[tokio::test]
    async fn a_failure_of_rclone_is_told_from_an_unreachable_drive() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let upload_with_drive_at = async |base: String| {
            let token = Arc::new(StaticToken::new("t"));
            let http = DriveHttp::with_bases(token.clone(), base.clone(), base).unwrap();
            let mut binary = dummy_binary();
            binary.path = PathBuf::from("false");
            let root = tempfile::tempdir().unwrap();
            let mode = RemoteDeleteMode::Trash;
            let local = root.path().to_owned();
            let engine = RcloneEngine::new(binary, token, None, None, local, http, mode);
            let new = BulkUpload {
                rel_path: "a.txt".to_owned(),
                remote_parent_id: "parent".to_owned(),
                name: "a.txt".to_owned(),
            };
            let uploaded = engine.bulk_upload(&[new], root.path(), "parent").await;
            uploaded.unwrap_err()
        };
        let server = MockServer::start().await;
        for (status, expected) in [
            (200, "rclone"),
            (404, "rclone"),
            (401, "oauth"),
            (429, "transient"),
            (503, "transient"),
        ] {
            server.reset().await;
            Mock::given(method("GET"))
                .and(path("/about"))
                .respond_with(ResponseTemplate::new(status))
                .expect(1)
                .mount(&server)
                .await;
            let error = upload_with_drive_at(server.uri()).await;
            let got = match &error {
                Error::Rclone { .. } => "rclone",
                Error::Oauth(_) => "oauth",
                e if e.is_transient() => "transient",
                _ => "other",
            };
            assert_eq!(got, expected, "{status}: {error:?}");
        }
        let error = upload_with_drive_at("http://127.0.0.1:1".to_owned()).await;
        assert!(matches!(error, Error::Network(_)), "{error:?}");
    }

    #[tokio::test]
    async fn base_command_omits_client_secret_when_absent() {
        let engine = RcloneEngine::new(
            dummy_binary(),
            Arc::new(StaticToken::new("tok")),
            None,
            None,
            PathBuf::from("/tmp/root"),
            test_http(),
            RemoteDeleteMode::Trash,
        );
        let cmd = engine.base_command().await.unwrap();
        let env = env_map(&cmd);
        assert!(!env.contains_key("RCLONE_CONFIG_AIRDRIVE_CLIENT_SECRET"));
        assert!(!env.contains_key("RCLONE_CONFIG_AIRDRIVE_CLIENT_ID"));
        // StaticToken has no refresh token and no real expiry → far-future placeholder.
        let token = env.get("RCLONE_CONFIG_AIRDRIVE_TOKEN").unwrap();
        assert!(token.contains("2099-01-01"), "{token}");
        assert!(!token.contains("refresh_token"), "{token}");
    }
}
