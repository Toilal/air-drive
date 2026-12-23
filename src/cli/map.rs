//! `air-drive map`.
//!
//! Canonicalises the local path (creating it if missing), resolves the remote folder
//! argument (Drive ID / URL / `path:` notation) to a Drive ID, and writes the
//! singleton `folder_mapping` row. When it held other folders, the state of their sync is
//! dropped with it, and the next start makes a first sync.
//!
//! Exit codes:
//!
//! - `0` — success.
//! - `4` — local path doesn't exist *and* couldn't be created, or exists but is a file.
//! - `5` — remote folder cannot be resolved.
//! - `6` — the mapping would change while a daemon runs with it.

use std::path::{Path, PathBuf};

use crate::cli::interactive;
use crate::cli::{ExitCode, runtime};
use crate::config::Config;
use crate::daemon::lock::Lock;
use crate::drive::auth::AuthMode;
use crate::drive::http::DriveHttp;
use crate::drive::metadata;
use crate::error::{Error, Result};
use crate::state::mapping::{self, FolderMapping};
use crate::state::unix_now;

/// Run the `map` subcommand.
pub async fn run(
    config_dir_override: Option<&Path>,
    cfg: &Config,
    local_path: PathBuf,
    remote_folder: String,
) -> Result<ExitCode> {
    let paths = runtime::resolve_paths(config_dir_override)?;
    let token = runtime::build_token_provider(cfg, &paths, AuthMode::Interactive).await?;
    let http = runtime::build_drive_http(token)?;

    // 1. Local path: canonicalise; create only when authorised (config flag
    //    or interactive prompt). On non-TTY stdin we refuse silently to keep
    //    daemon invocations conservative.
    let canonical = match canonicalise_local(&local_path, cfg.watch.auto_create_root) {
        Ok(p) => p,
        Err(e) => {
            tracing::error!(path = %local_path.display(), error = %e, "invalid local path");
            return Ok(ExitCode::MapLocalInvalid);
        }
    };
    // 2. Resolve the remote folder spec. A `Mapping` error means "no such
    //    folder" — for any non-URL spec (everything is a path now), retry with
    //    auto-create enabled after authorisation (config or interactive
    //    prompt). URL specs reference a specific existing resource and cannot
    //    be recreated. Any other error path is non-recoverable → exit 5.
    let cfg_auto = cfg.mapping.auto_create_remote_root;
    let is_path_spec = !metadata::is_drive_url(&remote_folder);
    let remote_id = match metadata::resolve_path(&http, &remote_folder, cfg_auto).await {
        Ok(id) => id,
        Err(Error::Mapping(msg)) if !cfg_auto && is_path_spec => {
            let create = interactive::confirm(&format!(
                "remote folder for `{remote_folder}` does not exist on Drive — create it?"
            ))?;
            if !create {
                tracing::error!(error = %msg, "cannot resolve remote folder");
                return Ok(ExitCode::MapRemoteUnresolvable);
            }
            metadata::resolve_path(&http, &remote_folder, true).await?
        }
        Err(Error::Mapping(msg)) => {
            tracing::error!(error = %msg, "cannot resolve remote folder");
            return Ok(ExitCode::MapRemoteUnresolvable);
        }
        Err(e) => return Err(e),
    };

    // 3. Persist. Mapping requires an existing account; if none, treat as user error
    //    and surface ExitCode::GenericError so the user knows to `link` first.
    let db = runtime::open_state(&paths).await?;
    let account = crate::state::accounts::get_single(db.connection()).await?;
    let Some(account) = account else {
        tracing::error!("no linked account — run `air-drive link` first");
        return Ok(ExitCode::GenericError);
    };
    // Drive also gives the real id of "My Drive", which is resolved to its alias.
    let (remote_id, remote_name) = match metadata::get_file(&http, &remote_id).await {
        Ok(folder) => (folder.id, Some(folder.name)),
        Err(_) => (remote_id, None),
    };
    let local = canonical.to_string_lossy();

    // Held until the mapping is written, so that no daemon starts with the former one.
    let lock = match Lock::acquire(paths.config()) {
        Err(e) if !matches!(e, Error::Lock { .. }) => return Err(e),
        lock => lock,
    };
    let changed = match mapping::get_single(db.connection()).await? {
        Some(former) => {
            former
                .account_email
                .as_ref()
                .is_some_and(|email| *email != account.email)
                || former.local_path != local
                || !is_same_remote(&http, &former, &remote_id).await?
        }
        None => false,
    };
    if changed && let Err(Error::Lock { pid }) = &lock {
        tracing::error!(
            holder_pid = ?pid,
            "cannot change the mapping while the daemon is running — run `air-drive stop` first"
        );
        return Ok(ExitCode::LockHeld);
    }
    let conn = db.connection();
    let (name, spec) = (remote_name.as_deref(), Some(remote_folder.trim()));
    if changed {
        mapping::replace(conn, account.id, &local, &remote_id, name, spec, unix_now()).await?;
        tracing::info!("the folders changed: the next start makes a first sync");
    } else {
        mapping::upsert(conn, account.id, &local, &remote_id, name, spec, unix_now()).await?;
    }
    tracing::info!(
        local = %canonical.display(),
        remote = %remote_id,
        "mapping recorded"
    );
    Ok(ExitCode::Ok)
}

/// Try to canonicalise a local path the user passed on the CLI.
///
/// When the path is missing, creation is gated:
/// - `auto_create == true`: create without prompting.
/// - `auto_create == false` (default):
///   - interactive stdin → ask the user; create on confirmation.
///   - non-interactive stdin → refuse conservatively with an actionable error.
fn canonicalise_local(local_path: &Path, auto_create: bool) -> Result<PathBuf> {
    let path = if local_path.exists() {
        local_path.canonicalize()?
    } else {
        let allow_create = if auto_create {
            true
        } else {
            interactive::confirm(&format!(
                "local folder `{}` does not exist — create it?",
                local_path.display()
            ))?
        };
        if !allow_create {
            return Err(Error::Mapping(format!(
                "local folder `{}` does not exist. Create it manually, or set \
                 `watch.auto_create_root = true` in config.toml, or re-run \
                 interactively to confirm.",
                local_path.display()
            )));
        }
        std::fs::create_dir_all(local_path)?;
        tracing::info!(path = %local_path.display(), "created local folder");
        local_path.canonicalize()?
    };
    if !path.is_dir() {
        return Err(Error::Mapping(format!(
            "`{}` is not a directory",
            path.display()
        )));
    }
    Ok(path)
}

/// Whether `remote_id` is the Drive folder of `former`. Either can be the alias of "My
/// Drive".
async fn is_same_remote(http: &DriveHttp, former: &FolderMapping, remote_id: &str) -> Result<bool> {
    let ids = [former.remote_folder_id.as_str(), remote_id];
    if ids[0] == ids[1] {
        return Ok(true);
    }
    if !ids.contains(&metadata::ROOT_PLACEHOLDER) {
        return Ok(false);
    }
    let my_drive = metadata::get_file(http, metadata::ROOT_PLACEHOLDER)
        .await?
        .id;
    Ok(ids
        .iter()
        .all(|id| *id == metadata::ROOT_PLACEHOLDER || *id == my_drive))
}
