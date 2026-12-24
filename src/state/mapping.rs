//! `folder_mapping` table — the local↔remote folder pair to be kept in sync.
//!
//! There is exactly one mapping row in this MVP (`id = 1`); `upsert` always writes to
//! that id. Multi-mapping support is a later feature.

use rusqlite::params;
use tokio_rusqlite::Connection;

use crate::error::Result;
use crate::state::accounts::AccountId;

/// Strongly-typed primary key for a [`FolderMapping`] row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MappingId(pub i64);

/// Snapshot of the `folder_mapping` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FolderMapping {
    /// Primary key (always `MappingId(1)` in this MVP).
    pub id: MappingId,
    /// Owning account.
    pub account_id: AccountId,
    /// Email the owning account had when the folders were mapped; `None` when not known.
    pub account_email: Option<String>,
    /// Canonicalised absolute path of the watched local folder.
    pub local_path: String,
    /// Drive file ID of the watched remote folder (immune to renames).
    pub remote_folder_id: String,
    /// Cached display name of the remote folder; may be `None`.
    pub remote_folder_name: Option<String>,
    /// Original `<remote-folder>` CLI argument passed to `air-drive map`
    /// (Drive ID, URL, or `path:` notation). Used by `air-drive start` to
    /// re-resolve and optionally recreate the remote root if it has been
    /// trashed. `None` for rows inserted before the v3 schema migration.
    pub remote_folder_spec: Option<String>,
    /// Unix epoch seconds, set at first insert.
    pub created_at: i64,
}

/// Insert or update the singleton mapping row. Always operates on id = 1. The state of
/// the sync is kept: use [`replace`] when the row held other folders.
pub async fn upsert(
    conn: &Connection,
    account_id: AccountId,
    local_path: &str,
    remote_folder_id: &str,
    remote_folder_name: Option<&str>,
    remote_folder_spec: Option<&str>,
    now: i64,
) -> Result<MappingId> {
    write(
        conn,
        account_id,
        local_path,
        remote_folder_id,
        remote_folder_name,
        remote_folder_spec,
        now,
        false,
    )
    .await
}

/// Point the singleton mapping at other folders, and [`reset_sync_state`] in the same
/// transaction.
pub async fn replace(
    conn: &Connection,
    account_id: AccountId,
    local_path: &str,
    remote_folder_id: &str,
    remote_folder_name: Option<&str>,
    remote_folder_spec: Option<&str>,
    now: i64,
) -> Result<MappingId> {
    write(
        conn,
        account_id,
        local_path,
        remote_folder_id,
        remote_folder_name,
        remote_folder_spec,
        now,
        true,
    )
    .await
}

/// Forget how far the sync of `mapping_id` went, so that the next start makes a first
/// sync: the change cursor, the rows with their operations and conflicts, the renames made for
/// a conflict not recorded yet, and the block set when the Drive folder was removed or the synced files were missing.
pub fn reset_sync_state(c: &rusqlite::Connection, mapping_id: MappingId) -> rusqlite::Result<()> {
    c.execute(
        "DELETE FROM drive_change_cursor WHERE mapping_id = ?1",
        params![mapping_id.0],
    )?;
    // The queued operations and the conflicts go with their row (`ON DELETE CASCADE`).
    c.execute(
        "DELETE FROM sync_item WHERE mapping_id = ?1",
        params![mapping_id.0],
    )?;
    c.execute(
        "DELETE FROM conflict_rename WHERE mapping_id = ?1",
        params![mapping_id.0],
    )?;
    c.execute(
        "UPDATE state_meta SET blocked_kind = NULL, blocked_message = NULL, blocked_at = NULL
         WHERE id = 1 AND blocked_kind IN ('remote', 'mapping')",
        [],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn write(
    conn: &Connection,
    account_id: AccountId,
    local_path: &str,
    remote_folder_id: &str,
    remote_folder_name: Option<&str>,
    remote_folder_spec: Option<&str>,
    now: i64,
    reset: bool,
) -> Result<MappingId> {
    let local_path = local_path.to_owned();
    let remote_folder_id = remote_folder_id.to_owned();
    let remote_folder_name = remote_folder_name.map(str::to_owned);
    let remote_folder_spec = remote_folder_spec.map(str::to_owned);
    conn.call(move |c| {
        let tx = c.transaction()?;
        tx.execute(
            "INSERT INTO folder_mapping
                (id, account_id, account_email, local_path, remote_folder_id,
                 remote_folder_name, remote_folder_spec, created_at)
             VALUES (1, ?1, (SELECT email FROM account WHERE id = ?1), ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(id) DO UPDATE SET
                 account_id         = excluded.account_id,
                 account_email      = excluded.account_email,
                 local_path         = excluded.local_path,
                 remote_folder_id   = excluded.remote_folder_id,
                 remote_folder_name = excluded.remote_folder_name,
                 remote_folder_spec = excluded.remote_folder_spec",
            params![
                account_id.0,
                local_path,
                remote_folder_id,
                remote_folder_name,
                remote_folder_spec,
                now
            ],
        )?;
        if reset {
            reset_sync_state(&tx, MappingId(1))?;
        }
        tx.commit()?;
        Ok(MappingId(1))
    })
    .await
    .map_err(Into::into)
}

/// Update only the `remote_folder_id` of the singleton mapping, from `old_id`. Used
/// after the daemon recreates a missing remote root, or learns the Drive ID of "My
/// Drive", without touching the other fields (especially `remote_folder_spec`, which is
/// the source of truth for future re-resolutions). Does nothing when `air-drive map`
/// has pointed the mapping at another folder meanwhile.
pub async fn update_remote_folder_id(conn: &Connection, old_id: &str, new_id: &str) -> Result<()> {
    let old_id = old_id.to_owned();
    let new_id = new_id.to_owned();
    conn.call(move |c| {
        c.execute(
            "UPDATE folder_mapping SET remote_folder_id = ?1
             WHERE id = 1 AND remote_folder_id = ?2",
            params![new_id, old_id],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Read the singleton mapping if it exists.
pub async fn get_single(conn: &Connection) -> Result<Option<FolderMapping>> {
    conn.call(|c| {
        let res = c.query_row(
            "SELECT id, account_id, account_email, local_path, remote_folder_id,
                    remote_folder_name, remote_folder_spec, created_at
             FROM folder_mapping WHERE id = 1",
            [],
            |row| {
                Ok(FolderMapping {
                    id: MappingId(row.get(0)?),
                    account_id: AccountId(row.get(1)?),
                    account_email: row.get(2)?,
                    local_path: row.get(3)?,
                    remote_folder_id: row.get(4)?,
                    remote_folder_name: row.get(5)?,
                    remote_folder_spec: row.get(6)?,
                    created_at: row.get(7)?,
                })
            },
        );
        match res {
            Ok(m) => Ok(Some(m)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    })
    .await
    .map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::Db;
    use crate::state::meta::BlockedKind;
    use crate::state::tests::open_temp;
    use crate::state::{accounts, cursor, meta};

    async fn open_temp_with_account() -> (tempfile::TempDir, Db, AccountId) {
        let (tmp, db) = open_temp().await;
        let id = accounts::upsert(db.connection(), "alice@gmail.com", 1)
            .await
            .unwrap();
        (tmp, db, id)
    }

    #[tokio::test]
    async fn upsert_then_get() {
        let (_tmp, db, account_id) = open_temp_with_account().await;
        let id = upsert(
            db.connection(),
            account_id,
            "/home/alice/Drive",
            "remote-folder-1",
            Some("My Drive / Sync"),
            Some("path:My Drive/Sync"),
            42,
        )
        .await
        .unwrap();
        assert_eq!(id, MappingId(1));

        let m = get_single(db.connection()).await.unwrap().unwrap();
        assert_eq!(m.account_email.as_deref(), Some("alice@gmail.com"));
        assert_eq!(m.local_path, "/home/alice/Drive");
        assert_eq!(m.remote_folder_id, "remote-folder-1");
        assert_eq!(m.remote_folder_name.as_deref(), Some("My Drive / Sync"));
        assert_eq!(m.remote_folder_spec.as_deref(), Some("path:My Drive/Sync"));
        assert_eq!(m.created_at, 42);
    }

    #[tokio::test]
    async fn upsert_replaces_existing_row() {
        let (_tmp, db, account_id) = open_temp_with_account().await;
        upsert(db.connection(), account_id, "/old", "old-id", None, None, 1)
            .await
            .unwrap();
        upsert(
            db.connection(),
            account_id,
            "/new",
            "new-id",
            Some("name"),
            Some("path:new"),
            2,
        )
        .await
        .unwrap();
        let m = get_single(db.connection()).await.unwrap().unwrap();
        assert_eq!(m.local_path, "/new");
        assert_eq!(m.remote_folder_id, "new-id");
        assert_eq!(m.remote_folder_name.as_deref(), Some("name"));
        assert_eq!(m.remote_folder_spec.as_deref(), Some("path:new"));
    }

    #[tokio::test]
    async fn only_replace_resets_the_state_of_the_sync() {
        let (_tmp, db, account_id) = open_temp_with_account().await;
        let conn = db.connection();
        let id = upsert(conn, account_id, "/old", "old-id", None, None, 1)
            .await
            .unwrap();
        conn.call(|c| {
            c.execute_batch(
                "INSERT INTO sync_item (id, mapping_id, relative_path, kind, last_synced_at, state)
                     VALUES (1, 1, 'f', 'file', 0, 'synced');
                 INSERT INTO pending_operation (sync_item_id, op, next_attempt_at, enqueued_at)
                     VALUES (1, 'delete_remote', 0, 0);
                 INSERT INTO conflict_record
                     (sync_item_id, original_relative_path, conflict_relative_path, detected_at)
                     VALUES (1, 'f', 'f2', 0);
                 INSERT INTO conflict_rename VALUES (1, 'f', 'f2');",
            )?;
            Ok(())
        })
        .await
        .unwrap();
        cursor::set(conn, id, "token", 1).await.unwrap();
        meta::set_blocked(conn, BlockedKind::Remote, "gone", 1)
            .await
            .unwrap();
        let left = async || {
            conn.call(|c| {
                Ok(c.query_row(
                    "SELECT (SELECT COUNT(*) FROM sync_item)
                          + (SELECT COUNT(*) FROM pending_operation)
                          + (SELECT COUNT(*) FROM conflict_record)
                          + (SELECT COUNT(*) FROM conflict_rename)
                          + (SELECT COUNT(*) FROM drive_change_cursor)
                          + (SELECT COUNT(blocked_kind) FROM state_meta)",
                    [],
                    |r| r.get::<_, i64>(0),
                )?)
            })
            .await
            .unwrap()
        };

        upsert(conn, account_id, "/old", "old-id", Some("name"), None, 2)
            .await
            .unwrap();
        assert_eq!(left().await, 6);

        replace(conn, account_id, "/new", "old-id", None, None, 3)
            .await
            .unwrap();
        assert_eq!(left().await, 0);
        assert_eq!(get_single(conn).await.unwrap().unwrap().local_path, "/new");

        meta::set_blocked(conn, BlockedKind::Mapping, "missing", 1)
            .await
            .unwrap();
        replace(conn, account_id, "/other", "old-id", None, None, 3)
            .await
            .unwrap();
        assert_eq!(left().await, 0);

        meta::set_blocked(conn, BlockedKind::Auth, "link again", 1)
            .await
            .unwrap();
        replace(conn, account_id, "/new", "new-id", None, None, 4)
            .await
            .unwrap();
        assert_eq!(left().await, 1, "the account is still to be linked again");
    }

    #[tokio::test]
    async fn update_remote_folder_id_only_touches_that_column() {
        let (_tmp, db, account_id) = open_temp_with_account().await;
        upsert(
            db.connection(),
            account_id,
            "/local",
            "old-id",
            Some("Sync"),
            Some("path:My Drive/Sync"),
            1,
        )
        .await
        .unwrap();

        for (old_id, new_id) in [("old-id", "new-id"), ("old-id", "late-id")] {
            update_remote_folder_id(db.connection(), old_id, new_id)
                .await
                .unwrap();
        }

        let m = get_single(db.connection()).await.unwrap().unwrap();
        assert_eq!(m.remote_folder_id, "new-id");
        assert_eq!(m.remote_folder_spec.as_deref(), Some("path:My Drive/Sync"));
        assert_eq!(m.remote_folder_name.as_deref(), Some("Sync"));
        assert_eq!(m.local_path, "/local");
    }
}
