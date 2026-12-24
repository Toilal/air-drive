//! `air-drive start`.
//!
//! Acquires the single-instance lock, loads account + mapping, optionally runs
//! the initial reconciliation, then enters the continuous-sync daemon loop
//! ([`crate::daemon::run`]). The loop returns cleanly on SIGTERM / SIGINT
//! (`daemon::wait_for_shutdown_signal`).

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::cli::interactive;
use crate::cli::{ExitCode, runtime};
use crate::config::Config;
use crate::daemon::{DaemonContext, lock::Lock};
use crate::drive::auth::AuthMode;
use crate::drive::http::DriveHttp;
use crate::drive::metadata;
use crate::drive::root::RemoteRoot;
use crate::error::{Error, Result};
use crate::reconcile::{self, Look, conflict};
use crate::state::cursor;
use crate::state::mapping::FolderMapping;
use crate::state::{Db, accounts, mapping, meta, unix_now};

/// Env marker set on the detached child so it runs the daemon in the foreground
/// instead of detaching again (which would recurse).
const DETACHED_CHILD_ENV: &str = "AIR_DRIVE_DETACHED_CHILD";

/// How often a synced folder that holds none of its files is looked at again.
const MISSING_FILES_RECHECK: Duration = Duration::from_secs(30);

/// Run the `start` subcommand. Honours the `--remote-poll-interval` override.
pub async fn run(
    config_dir_override: Option<&Path>,
    cfg: &Config,
    remote_poll_interval: Option<u64>,
    no_download_rclone: bool,
    detached: bool,
) -> Result<ExitCode> {
    let paths = runtime::resolve_paths(config_dir_override)?;

    // 0. `--detached`: re-spawn ourselves in the background and return. The
    //    child carries a marker env var so it skips this branch and runs the
    //    daemon in the foreground (of its own detached session).
    if detached && std::env::var_os(DETACHED_CHILD_ENV).is_none() {
        return spawn_detached(paths.config());
    }

    // 1. Acquire the single-instance lock. On contention, exit 6.
    let _lock = match Lock::acquire(paths.config()) {
        Ok(l) => l,
        Err(Error::Lock { pid }) => {
            tracing::error!(holder_pid = ?pid, "another air-drive daemon is already running");
            return Ok(ExitCode::LockHeld);
        }
        Err(e) => return Err(e),
    };

    // 2. Load account + mapping. Both must exist to proceed.
    let db = runtime::open_state(&paths).await?;
    let Some(_account) = accounts::get_single(db.connection()).await? else {
        return Err(Error::Mapping(
            "no linked account — run `air-drive link` first".into(),
        ));
    };
    let Some(mapping_row) = mapping::get_single(db.connection()).await? else {
        return Err(Error::Mapping(
            "no folder mapping — run `air-drive map` first".into(),
        ));
    };

    // It tells what a previous run found.
    meta::clear_if_mapping(db.connection(), unix_now()).await?;

    // 3. First-time gate. With no change cursor yet, this start performs the
    //    initial full reconciliation — the only way to bootstrap a mapping, so
    //    it runs automatically when non-interactive (systemd, scripts). An
    //    interactive operator is asked first, so a wrong `local_path` or a
    //    surprise full download can be vetoed before any bytes move.
    let cursor_exists = cursor::get(db.connection(), mapping_row.id)
        .await?
        .is_some();
    let do_initial = !cursor_exists;
    if do_initial {
        let remote_label = mapping_row
            .remote_folder_name
            .as_deref()
            .unwrap_or(mapping_row.remote_folder_id.as_str());
        let proceed = interactive::confirm_or_auto(&format!(
            "No sync state yet — perform the initial reconciliation between local \
             `{}` and Drive folder `{remote_label}`?",
            mapping_row.local_path
        ))?;
        if !proceed {
            tracing::info!("initial reconciliation declined; not starting the daemon");
            return Ok(ExitCode::Ok);
        }
    }

    // 4. Build the engine + HTTP client.
    let token = runtime::build_token_provider(cfg, &paths, AuthMode::RefreshOnly).await?;
    let http = runtime::build_drive_http(token.clone())?;
    let local_root = std::path::PathBuf::from(&mapping_row.local_path);
    // Pre-flight: the watcher will inotify-subscribe to `local_root` shortly,
    // and the engine + reconciler will write into it. A missing folder used to
    // surface as a raw `notify watch(...): No such file or directory` error;
    // honour `watch.auto_create_root` instead.
    ensure_local_root(&local_root, cfg.watch.auto_create_root)?;
    // Before anything reads or writes either side.
    if !ensure_local_files(&db, cfg, &mapping_row, &local_root, do_initial).await? {
        tracing::info!("files left missing; not starting the daemon");
        return Ok(ExitCode::Ok);
    }
    // Remote-side counterpart: probe that `remote_folder_id` still resolves to
    // a live (non-trashed) folder. If it was trashed between two daemon runs
    // and the user originally pointed `map` at a `path:` notation target, we
    // can recreate it (gated by `mapping.auto_create_remote_root` or an
    // interactive confirmation) and persist the refreshed Drive ID.
    let remote_root_id = ensure_remote_root(&db, &http, cfg, &mapping_row).await?;
    let engine = runtime::build_engine(
        cfg,
        &paths,
        &http,
        token,
        local_root.clone(),
        no_download_rclone,
    )
    .await?;

    // Housekeeping: drop any leftover partials from a previous crash.
    crate::engine::staging::cleanup_orphans(&local_root)?;

    // 5. First-time initial sync.
    if do_initial {
        reconcile::initial(
            &http,
            engine.clone(),
            &db,
            mapping_row.id,
            &local_root,
            &remote_root_id,
            &cfg.watch.ignore_patterns,
            cfg.watch.symlinks,
        )
        .await?;
    }

    // Test-only escape hatch: integration tests that exercise only the initial-sync
    // path (`tests/integration/initial_sync.rs`) run `start` and wait for the binary
    // to exit via `Command::output()`. They don't want the continuous loop to kick
    // in. The env var is documented in `tests/integration/common/mod.rs`.
    if std::env::var("AIR_DRIVE_TEST_EXIT_AFTER_INITIAL_SYNC").as_deref() == Ok("1") {
        return Ok(ExitCode::Ok);
    }

    // 6. Continuous loop. The cursor must exist by now; if it doesn't,
    //    something is badly wrong — surface as an error rather than silently
    //    skipping the loop.
    if cursor::get(db.connection(), mapping_row.id)
        .await?
        .is_none()
    {
        return Err(Error::Mapping(
            "drive_change_cursor missing after initial-sync — refusing to enter loop".into(),
        ));
    }

    let poll_interval = remote_poll_interval
        .unwrap_or(cfg.daemon.remote_poll_interval_seconds)
        .clamp(10, 60);

    let ctx = DaemonContext {
        db,
        engine,
        http,
        mapping_id: mapping_row.id,
        local_root,
        remote_root: Arc::new(RemoteRoot::new(remote_root_id)),
        remote_poll_interval: Duration::from_secs(poll_interval),
        runtime_dir: paths.runtime().to_path_buf(),
        watch_ignore_patterns: cfg.watch.ignore_patterns.clone(),
        symlinks: cfg.watch.symlinks,
        local_deletes: cfg.sync.local_deletes,
    };

    let cancel = CancellationToken::new();
    tracing::info!(
        poll_interval_secs = poll_interval,
        "entering continuous sync loop"
    );
    crate::daemon::run(ctx, cancel).await?;

    Ok(ExitCode::Ok)
}

/// Re-spawn this executable as a background daemon: same `start` invocation,
/// stdout/stderr redirected to `<config-dir>/daemon.log`, placed in its own
/// process group so it survives the launching shell (nohup-style). The child
/// carries [`DETACHED_CHILD_ENV`] so it runs the daemon in the foreground rather
/// than detaching again. For a supervised always-on service prefer the systemd
/// unit; this is a convenience for ad-hoc background runs.
fn spawn_detached(config_dir: &Path) -> Result<ExitCode> {
    use std::os::unix::process::CommandExt;

    let exe = std::env::current_exe()
        .map_err(|e| Error::Config(format!("cannot locate current executable: {e}")))?;
    // Forward the original arguments verbatim; the marker env (not arg parsing)
    // is what stops the child from re-detaching, so a combined flag like `-vd`
    // can't cause a respawn loop.
    let args: Vec<std::ffi::OsString> = std::env::args_os().skip(1).collect();

    let log_path = config_dir.join("daemon.log");
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .map_err(|e| {
            Error::Config(format!(
                "cannot open daemon log {}: {e}",
                log_path.display()
            ))
        })?;
    let log_err = log.try_clone()?;

    let child = std::process::Command::new(&exe)
        .args(&args)
        .env(DETACHED_CHILD_ENV, "1")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::from(log))
        .stderr(std::process::Stdio::from(log_err))
        .process_group(0)
        .spawn()
        .map_err(|e| Error::Config(format!("failed to spawn detached daemon: {e}")))?;

    println!(
        "air-drive daemon detached (pid {}); logs: {}",
        child.id(),
        log_path.display()
    );
    println!("Stop it with `air-drive stop`.");
    Ok(ExitCode::Ok)
}

/// Ensure the watched folder exists before the daemon attaches the inotify
/// watcher or the engine writes into it.
///
/// - If `path` is an existing directory: succeed.
/// - If `path` exists but is not a directory: actionable error.
/// - If `path` is missing and `auto_create` is `true`: create silently.
/// - If `path` is missing and `auto_create` is `false`:
///   - on an interactive stdin (TTY): prompt the user; create on confirmation.
///   - otherwise (systemd, piped script): refuse with an actionable error
///     pointing the user at the `watch.auto_create_root` toggle. Conservative
///     by design so a daemon restart cannot silently materialise a new tree.
fn ensure_local_root(path: &Path, auto_create: bool) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => Ok(()),
        Ok(_) => Err(Error::Mapping(format!(
            "watched folder `{}` exists but is not a directory; \
             remove the file or pick a different `local_path` via `air-drive map`",
            path.display()
        ))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let allow_create = if auto_create {
                true
            } else {
                interactive::confirm(&format!(
                    "watched folder `{}` does not exist — create it?",
                    path.display()
                ))?
            };
            if !allow_create {
                return Err(Error::Mapping(format!(
                    "watched folder `{}` does not exist. \
                     Create it manually, set `watch.auto_create_root = true` in config.toml, \
                     or re-run interactively to confirm.",
                    path.display()
                )));
            }
            std::fs::create_dir_all(path).map_err(|io| {
                Error::Mapping(format!(
                    "watched folder `{}` does not exist and could not be created: {io}",
                    path.display()
                ))
            })?;
            tracing::info!(path = %path.display(), "created watched folder");
            Ok(())
        }
        Err(e) => Err(Error::Mapping(format!(
            "cannot inspect watched folder `{}`: {e}",
            path.display()
        ))),
    }
}

/// Make sure that a synced folder that holds none of the files synced is not one whose disk
/// is missing: every file would be taken for deleted. Returns `false` when the daemon must not
/// start.
///
/// - On an interactive stdin (TTY): ask the user.
/// - Otherwise: set the `mapping` block and wait until one of the files is back. No signal
///   handler is installed yet, so SIGTERM and SIGINT end the process at once.
async fn ensure_local_files(
    db: &Db,
    cfg: &Config,
    mapping_row: &FolderMapping,
    local_root: &Path,
    do_initial: bool,
) -> Result<bool> {
    let conn = db.connection();
    let root = local_root.display();
    let ignored = &cfg.watch.ignore_patterns;
    conflict::undo_noted_renames(db, mapping_row.id, local_root).await?;
    let missing =
        reconcile::missing_files(db, mapping_row.id, local_root, ignored, cfg.watch.symlinks)
            .await?;
    if missing.is_empty() {
        return Ok(true);
    }
    let mut told = String::new();
    loop {
        let message = match reconcile::look_for(local_root, &missing) {
            Look::Found => {
                conflict::undo_noted_renames(db, mapping_row.id, local_root).await?;
                break;
            }
            Look::Unknown(why) => format!(
                "cannot look for the synced files in `{root}`: nothing is synced until one is \
                 found. {why}"
            ),
            Look::Absent if interactive::is_interactive() => {
                return confirm_missing_files(local_root, do_initial);
            }
            Look::Absent => missing_files_message(local_root, do_initial),
        };
        if interactive::is_interactive() {
            return Err(Error::Mapping(message));
        }
        if message != told {
            tracing::error!("{message}");
            meta::clear_if_mapping(conn, unix_now()).await?;
        }
        // Set again each time: `air-drive link` clears any block.
        if let Err(e) = meta::set_mapping(conn, &message, unix_now()).await {
            tracing::warn!(error = %e, "failed to persist mapping block");
        }
        told = message;
        tokio::time::sleep(MISSING_FILES_RECHECK).await;
        // A file set aside is only looked for at its former path.
        conflict::undo_noted_renames(db, mapping_row.id, local_root).await?;
    }
    if meta::clear_if_mapping(conn, unix_now()).await? {
        tracing::info!("the synced files are back — cleared mapping block");
    }
    Ok(true)
}

fn confirm_missing_files(local_root: &Path, do_initial: bool) -> Result<bool> {
    let question = if do_initial {
        "Download the files again into it?"
    } else {
        "Were the files deleted or moved on purpose, and must they be deleted on Drive too?"
    };
    interactive::confirm(&format!(
        "synced folder `{}` holds none of the files synced. \
         If its disk is not mounted, answer no. {question}",
        local_root.display()
    ))
}

fn missing_files_message(local_root: &Path, do_initial: bool) -> String {
    let otherwise = if do_initial {
        "To download the files again into it, stop the daemon and run `air-drive start` in a \
         terminal."
    } else {
        "If the files were deleted or moved on purpose, stop the daemon and run \
         `air-drive start` in a terminal to confirm it."
    };
    format!(
        "synced folder `{}` holds none of the files synced: nothing is synced until one is \
         back. Mount its disk if it is on one. {otherwise}",
        local_root.display()
    )
}

/// Verify the remote root recorded in `folder_mapping` still resolves to a
/// live, non-trashed folder on Drive. If it doesn't and the original `<remote-
/// folder>` argument was `path:` notation, re-resolve the spec (creating
/// missing segments when authorised) and persist the refreshed Drive ID.
///
/// - If `remote_folder_id` resolves to a live folder: returns its id, stored in place
///   of the alias of "My Drive" if need be.
/// - If Drive cannot be reached: returns the stored id, which can be that alias.
/// - If it 404s or comes back trashed AND `remote_folder_spec` uses `path:`:
///   gated by `mapping.auto_create_remote_root` (silent) or an interactive
///   prompt; on confirmation re-runs `resolve_path` with auto-create, updates
///   the DB, returns the new id.
/// - Otherwise (no spec / bare ID / URL spec / declined / non-interactive
///   stdin): actionable error pointing at `air-drive map` or the config flag.
async fn ensure_remote_root(
    db: &Db,
    http: &DriveHttp,
    cfg: &Config,
    mapping_row: &FolderMapping,
) -> Result<String> {
    let stored_id = mapping_row.remote_folder_id.as_str();
    match metadata::get_file_raw(http, stored_id, "id,mimeType,trashed").await {
        Ok(v) => {
            let trashed = v
                .get("trashed")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            if !trashed {
                let root_id = resolved_root_id(stored_id, &v);
                if root_id != stored_id {
                    mapping::update_remote_folder_id(db.connection(), stored_id, root_id).await?;
                }
                return Ok(root_id.to_owned());
            }
            tracing::warn!(
                folder_id = %stored_id,
                "remote root is in the trash"
            );
        }
        Err(Error::DriveHttp { status: 404, .. }) => {
            tracing::warn!(
                folder_id = %stored_id,
                "remote root no longer exists on Drive"
            );
        }
        Err(e) => {
            // Transient errors (OAuth refresh failure, network, 5xx) are not
            // ours to resolve at pre-flight time — the daemon's continuous
            // loop handles them by flipping `state_meta.blocked_kind`. Trust
            // the stored ID and let the loop surface the real problem.
            tracing::warn!(
                folder_id = %stored_id,
                error = %e,
                "could not probe remote root at startup — deferring to daemon loop"
            );
            return Ok(stored_id.to_owned());
        }
    }

    // Below: the stored ID points at a missing or trashed folder. Try to
    // recover via the original `path:` spec, if we have one and it's path:.
    let Some(spec) = mapping_row.remote_folder_spec.as_deref() else {
        return Err(Error::Mapping(format!(
            "remote folder `{stored_id}` is missing or trashed and the original \
             mapping spec was not recorded. Run `air-drive map <local> <remote>` \
             to point the daemon at a fresh folder."
        )));
    };
    let trimmed_spec = spec.trim();
    if metadata::is_drive_url(trimmed_spec) {
        return Err(Error::Mapping(format!(
            "remote folder `{stored_id}` (URL spec `{trimmed_spec}`) is missing or trashed. \
             URLs reference a specific resource that cannot be recreated — run \
             `air-drive map <local> <name>` to point the daemon at a fresh folder."
        )));
    }

    let allow_create = if cfg.mapping.auto_create_remote_root {
        true
    } else {
        interactive::confirm(&format!(
            "remote folder for `{trimmed_spec}` is missing on Drive — recreate it?"
        ))?
    };
    if !allow_create {
        return Err(Error::Mapping(format!(
            "remote folder `{stored_id}` (spec `{trimmed_spec}`) is missing or trashed. \
             Re-run interactively to confirm, set `mapping.auto_create_remote_root = true` \
             in config.toml, or run `air-drive map` again."
        )));
    }

    let new_id = metadata::resolve_path(http, trimmed_spec, true).await?;
    mapping::update_remote_folder_id(db.connection(), stored_id, &new_id).await?;
    tracing::info!(
        spec = %trimmed_spec,
        old_id = %stored_id,
        new_id = %new_id,
        "recreated remote root and refreshed mapping"
    );
    Ok(new_id)
}

/// Resolve a stored remote-root id (possibly the `"root"` alias) to the concrete
/// Drive folder id echoed by a `files.get` probe, falling back to the stored id
/// when the probe carries none. The change feed walks real parent chains, so it
/// needs the concrete id rather than the alias.
fn resolved_root_id<'a>(stored_id: &'a str, probe: &'a serde_json::Value) -> &'a str {
    probe
        .get("id")
        .and_then(serde_json::Value::as_str)
        .unwrap_or(stored_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolved_root_id_prefers_probe_id_over_alias() {
        // The "root" alias must resolve to the concrete folder id Drive echoes,
        // otherwise the change feed drops every descendant as out-of-scope.
        let probe = serde_json::json!({ "id": "0ARealRootId", "mimeType": "application/vnd.google-apps.folder" });
        assert_eq!(resolved_root_id("root", &probe), "0ARealRootId");
        // A concrete stored id resolves to itself.
        let probe2 = serde_json::json!({ "id": "0ARealRootId" });
        assert_eq!(resolved_root_id("0ARealRootId", &probe2), "0ARealRootId");
        // Missing `id` in the response falls back to the stored value.
        let empty = serde_json::json!({});
        assert_eq!(resolved_root_id("some-id", &empty), "some-id");
    }

    #[test]
    fn ensure_root_succeeds_when_dir_exists() {
        let tmp = tempfile::tempdir().unwrap();
        ensure_local_root(tmp.path(), false).expect("existing dir should succeed");
        ensure_local_root(tmp.path(), true).expect("existing dir should succeed");
    }

    #[test]
    fn ensure_root_creates_when_missing_and_auto_create_true() {
        let tmp = tempfile::tempdir().unwrap();
        let target = tmp.path().join("nested/child");
        assert!(!target.exists());
        ensure_local_root(&target, true).expect("should create the folder");
        assert!(target.is_dir());
    }

    #[test]
    fn ensure_root_errors_actionably_when_missing_and_auto_create_false() {
        let tmp = tempfile::tempdir().unwrap();
        let target = tmp.path().join("missing");
        let err = ensure_local_root(&target, false).expect_err("should refuse");
        let msg = err.to_string();
        // Actionable: mentions the path and the config toggle, hides inotify wording.
        assert!(msg.contains(&target.display().to_string()), "msg: {msg}");
        assert!(msg.contains("watch.auto_create_root"), "msg: {msg}");
        assert!(
            !msg.contains("notify watch"),
            "raw watcher wording leaked: {msg}"
        );
        assert!(!msg.contains("os error"), "raw os error leaked: {msg}");
    }

    #[test]
    fn ensure_root_rejects_existing_non_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("a-file-not-a-dir");
        std::fs::write(&file, "not a dir").unwrap();
        let err = ensure_local_root(&file, true).expect_err("file is not a dir");
        assert!(err.to_string().contains("not a directory"));
    }
}
