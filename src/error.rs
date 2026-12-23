//! Crate-wide error type.
//!
//! Every fallible operation in the daemon returns [`Result<T>`] — an alias for
//! `std::result::Result<T, Error>`. The [`Error`] enum is the canonical sum of every
//! way an operation can fail; lower layers map their native errors into it via `From`
//! impls (mostly auto-derived by `thiserror`'s `#[from]`).

use std::path::PathBuf;

/// Top-level error type for `air-drive`.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// I/O error (filesystem, network sockets, sub-process pipes).
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// SQLite error from the embedded state DB.
    #[error("state DB error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    /// Google Drive REST API error that isn't tied to an HTTP status (missing
    /// field, malformed JSON, …).
    #[error("drive API error: {0}")]
    Drive(String),

    /// Google Drive returned a non-success HTTP status. Carrying the numeric
    /// `status` (and the `reason` Drive puts in the body) lets retry/404
    /// classification be type-driven instead of string-matching the message.
    #[error("drive API error: HTTP {status}: {body}")]
    DriveHttp {
        /// HTTP status code (e.g. 404, 429, 500, 503).
        status: u16,
        /// Response body (Drive's JSON error, kept for the `reason` + diagnostics).
        body: String,
    },

    /// Connection-level failure reaching Drive (DNS, TCP, TLS, timeout). Always
    /// retry-eligible — the request never got a status back.
    #[error("network error: {0}")]
    Network(String),

    /// OAuth / token error (refresh failure, invalid `client_id`, revoked grant).
    #[error("OAuth error: {0}")]
    Oauth(String),

    /// Configuration error (TOML parse failure, invalid section, schema upgrade required).
    #[error("config error: {0}")]
    Config(String),

    /// `rclone` subprocess error. `stderr` is captured for diagnostics.
    #[error("rclone error: {stderr}")]
    Rclone {
        /// Stderr captured from the failed `rclone` invocation.
        stderr: String,
    },

    /// Single-instance lock is held by another live daemon (CLI exit code 6).
    #[error("another daemon is already running (pid {pid:?})")]
    Lock {
        /// PID of the running daemon if it could be read from the lock file.
        pid: Option<u32>,
    },

    /// Folder mapping problem: missing local path, unresolvable remote, etc.
    #[error("mapping error: {0}")]
    Mapping(String),

    /// An item could not be moved to the desktop trash. It is still in place.
    #[error("could not move {path} to the desktop trash: {source}")]
    Trash {
        /// Item that stayed in place.
        path: PathBuf,
        /// Underlying filesystem error.
        source: std::io::Error,
    },

    /// TOML (de)serialisation error coming from the `toml` crate.
    #[error("TOML error: {0}")]
    Toml(String),

    /// File permissions are too loose (tokens MUST be `0600`).
    #[error("file {path} has insecure permissions: got {got:o}, want {want:o}")]
    InsecurePermissions {
        /// Offending file.
        path: PathBuf,
        /// Mode found on disk (POSIX, octal).
        got: u32,
        /// Required mode (POSIX, octal).
        want: u32,
    },
}

impl From<toml::de::Error> for Error {
    fn from(value: toml::de::Error) -> Self {
        Error::Toml(value.to_string())
    }
}

impl From<toml::ser::Error> for Error {
    fn from(value: toml::ser::Error) -> Self {
        Error::Toml(value.to_string())
    }
}

impl From<tokio_rusqlite::Error> for Error {
    fn from(value: tokio_rusqlite::Error) -> Self {
        match value {
            tokio_rusqlite::Error::Rusqlite(e) => Error::Sqlite(e),
            other => Error::Config(format!("state DB connection error: {other}")),
        }
    }
}

impl Error {
    /// Whether Drive is unreachable or unavailable, as opposed to an error about the
    /// request itself. It is worth sending again as it is:
    ///
    /// - any connection-level [`Error::Network`] (the request never got a status);
    /// - `429 Too Many Requests` and all `5xx` server errors;
    /// - `403` only when Drive's body names a rate-limit reason (`rateLimitExceeded`
    ///   / `userRateLimitExceeded`): a plain 403 (permission denied) is fatal.
    pub fn is_transient(&self) -> bool {
        match self {
            Error::Network(_) => true,
            Error::DriveHttp { status, body } => {
                *status == 429
                    || (500..=599).contains(status)
                    || (*status == 403
                        && (body.contains("rateLimitExceeded")
                            || body.contains("userRateLimitExceeded")))
            }
            _ => false,
        }
    }

    /// Whether Drive could not be used at all: unreachable, unavailable or refusing the
    /// account. It tells nothing about the item of the request.
    pub fn is_access_failure(&self) -> bool {
        self.is_transient() || matches!(self, Error::Oauth(_))
    }

    /// Whether Drive tells that the item does not exist for this account, or may not be seen
    /// by it. Any other error, a limit reached included, tells nothing about the item.
    pub fn is_not_accessible(&self) -> bool {
        match self {
            Error::DriveHttp { status: 404, .. } => true,
            Error::DriveHttp { status: 403, body } => !body.contains("LimitExceeded"),
            _ => false,
        }
    }

    /// Whether Drive refuses to create an item because it has one with that id already.
    pub fn is_id_taken(&self) -> bool {
        matches!(self, Error::DriveHttp { status: 409, .. })
    }

    /// True for a Drive `403` whose body carries the `insufficientFilePermissions`
    /// reason: the authenticated user may not mutate this file (typically because
    /// they are not its owner — e.g. trying to trash a file merely shared with
    /// them). Permanent, so it must never be retried.
    pub fn is_insufficient_permissions(&self) -> bool {
        matches!(
            self,
            Error::DriveHttp { status: 403, body } if body.contains("insufficientFilePermissions")
        )
    }
}

/// Crate-wide `Result` alias.
pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insufficient_permissions_classification() {
        let not_owner = Error::DriveHttp {
            status: 403,
            body: r#"{"error":{"errors":[{"reason":"insufficientFilePermissions"}]}}"#.into(),
        };
        assert!(not_owner.is_insufficient_permissions());

        // A different 403 reason (e.g. rate limit) is not this case.
        let other_403 = Error::DriveHttp {
            status: 403,
            body: r#"{"error":{"errors":[{"reason":"userRateLimitExceeded"}]}}"#.into(),
        };
        assert!(!other_403.is_insufficient_permissions());

        // Non-403 statuses never match.
        let not_found = Error::DriveHttp {
            status: 404,
            body: "insufficientFilePermissions".into(),
        };
        assert!(!not_found.is_insufficient_permissions());
        assert!(!Error::Network("down".into()).is_insufficient_permissions());
    }

    #[test]
    fn only_an_answer_about_the_item_tells_that_it_is_not_accessible() {
        let http = |status: u16, reason: &str| Error::DriveHttp {
            status,
            body: format!(r#"{{"error":{{"errors":[{{"reason":"{reason}"}}]}}}}"#),
        };
        for (error, expected) in [
            (http(404, "notFound"), true),
            (http(403, "insufficientFilePermissions"), true),
            (http(403, "userRateLimitExceeded"), false),
            (http(403, "dailyLimitExceeded"), false),
            (http(400, "badRequest"), false),
            (http(408, ""), false),
            (http(429, ""), false),
            (http(503, ""), false),
            (Error::Network("timeout".into()), false),
            (Error::Oauth("revoked".into()), false),
            (Error::Drive("response is not valid JSON".into()), false),
            (Error::Io(std::io::Error::other("disk")), false),
        ] {
            assert_eq!(error.is_not_accessible(), expected, "{error:?}");
        }
    }

    #[test]
    fn is_transient_classifies_by_status_not_string() {
        let http = |status: u16, body: &str| Error::DriveHttp {
            status,
            body: body.into(),
        };
        let rate_limited = r#"{"error":{"errors":[{"reason":"userRateLimitExceeded"}]}}"#;
        for transient in [
            http(429, ""),
            http(500, ""),
            http(503, ""),
            http(504, ""),
            http(522, ""),
            http(403, rate_limited),
            Error::Network("connection refused".into()),
        ] {
            assert!(transient.is_transient(), "{transient:?}");
            assert!(transient.is_access_failure(), "{transient:?}");
        }
        for fatal in [
            http(404, "not found"),
            http(403, "permission denied"),
            Error::Oauth("revoked".into()),
            Error::Drive("missing field".into()),
            Error::Rclone { stderr: "".into() },
        ] {
            assert!(!fatal.is_transient(), "{fatal:?}");
            let is_account = matches!(fatal, Error::Oauth(_));
            assert_eq!(fatal.is_access_failure(), is_account, "{fatal:?}");
        }
    }

    #[test]
    fn insecure_permissions_displays() {
        let err = Error::InsecurePermissions {
            path: PathBuf::from("/tmp/probe"),
            got: 0o644,
            want: 0o600,
        };
        let s = format!("{err}");
        assert!(s.contains("/tmp/probe"));
        assert!(s.contains("644"));
        assert!(s.contains("600"));
    }
}
