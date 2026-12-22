//! `pending_operation` table — the queue of atomic operations waiting for the dispatcher.

use std::collections::HashMap;

use rusqlite::types::Type as SqlType;
use rusqlite::{OptionalExtension, params};
use tokio_rusqlite::Connection;

use crate::error::Result;
use crate::state::items::{ItemId, SyncItem};
use crate::state::mapping::MappingId;

/// Strongly-typed primary key for a [`PendingOperation`] row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpId(pub i64);

/// One of the atomic operations the dispatcher can request from the `SyncEngine`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Operation {
    /// Send the local file to Drive.
    Upload,
    /// Fetch the remote file locally (via the staging dir).
    Download,
    /// Delete the local file.
    DeleteLocal,
    /// Delete the remote file.
    DeleteRemote,
    /// Rename or move on the local side.
    RenameLocal,
    /// Rename or move on the remote side (`rclone moveto`).
    RenameRemote,
    /// Create a local directory.
    CreateDirLocal,
    /// Create a remote directory.
    CreateDirRemote,
    /// Write a local shortcut file pointing at a native Google Doc (issue #3). The
    /// payload carries the file body under `"content"`. One-directional: the
    /// dispatcher writes the pointer but never uploads it back.
    WriteShortcut,
    /// Mark the item as a conflict and rename the local copy.
    MarkConflict,
}

impl Operation {
    pub(super) fn as_sql(self) -> &'static str {
        match self {
            Operation::Upload => "upload",
            Operation::Download => "download",
            Operation::DeleteLocal => "delete_local",
            Operation::DeleteRemote => "delete_remote",
            Operation::RenameLocal => "rename_local",
            Operation::RenameRemote => "rename_remote",
            Operation::CreateDirLocal => "create_dir_local",
            Operation::CreateDirRemote => "create_dir_remote",
            Operation::WriteShortcut => "write_shortcut",
            Operation::MarkConflict => "mark_conflict",
        }
    }

    fn from_sql(s: &str, col: usize) -> rusqlite::Result<Self> {
        Ok(match s {
            "upload" => Operation::Upload,
            "download" => Operation::Download,
            "delete_local" => Operation::DeleteLocal,
            "delete_remote" => Operation::DeleteRemote,
            "rename_local" => Operation::RenameLocal,
            "rename_remote" => Operation::RenameRemote,
            "create_dir_local" => Operation::CreateDirLocal,
            "create_dir_remote" => Operation::CreateDirRemote,
            "write_shortcut" => Operation::WriteShortcut,
            "mark_conflict" => Operation::MarkConflict,
            other => {
                return Err(rusqlite::Error::FromSqlConversionFailure(
                    col,
                    SqlType::Text,
                    format!("unknown pending_operation.op: {other}").into(),
                ));
            }
        })
    }
}

// ---------------------------------------------------------------------------
// Typed op payloads
//
// Each op's `payload` column is a JSON object. Producing it via raw `json!` in
// the reconciler and reading it back via `.get("key")` in the dispatcher meant a
// typo on either side failed silently at runtime. These structs are the single
// shared schema: the producer serialises one, the consumer deserialises the same
// type, and a mismatch is a compile error.
// ---------------------------------------------------------------------------

/// Payload for `RenameLocal`: where Drive has the item. `RenameRemote` has none: it moves
/// the Drive item to where its row is when it runs.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RenamePayload {
    /// New `/`-separated relative path, when the operation was queued.
    pub new_relative_path: String,
    /// Drive id of the folder it is in, which may be renamed before the operation runs.
    /// `None` at the root.
    #[serde(default)]
    pub folder_id: Option<String>,
}

/// Payload for `DeleteLocal`: whether to keep a tombstone (a remote *trash*, so a
/// later restore re-links) vs. a permanent removal.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DeleteLocalPayload {
    /// Keep the `sync_item` as a tombstone for a possible restore.
    pub tombstone: bool,
}

/// Payload for `Download`: what to fetch. It is written where the row of the item is when
/// the operation runs.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DownloadPayload {
    /// Drive file id to download.
    pub remote_id: String,
    /// Expected size in bytes.
    pub size: i64,
    /// Expected hex md5.
    pub md5: String,
}

/// Payload for `WriteShortcut`: the rendered native-Google-Doc pointer body.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ShortcutPayload {
    /// File body to write at the shortcut path.
    pub content: String,
}

/// Serialise a typed payload to the JSON string stored in `pending_operation`.
/// The payload structs are flat and always serialise, so a failure is treated as
/// an empty payload (which the consumer then rejects with a clear error).
pub fn encode_payload<T: serde::Serialize>(p: &T) -> String {
    serde_json::to_string(p).unwrap_or_default()
}

/// Deserialise an op's stored payload into its typed struct. Errors (missing or
/// malformed payload) surface as [`crate::error::Error::Mapping`] so the
/// dispatcher reports them instead of silently no-oping.
pub fn decode_payload<T: serde::de::DeserializeOwned>(payload: &Option<String>) -> Result<T> {
    let s = payload
        .as_deref()
        .ok_or_else(|| crate::error::Error::Mapping("op is missing its payload".into()))?;
    serde_json::from_str(s)
        .map_err(|e| crate::error::Error::Mapping(format!("malformed op payload: {e}")))
}

/// Owned snapshot of a `pending_operation` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingOperation {
    /// Primary key.
    pub id: OpId,
    /// Item this operation acts on.
    pub sync_item_id: ItemId,
    /// What to do.
    pub op: Operation,
    /// Op-specific JSON-encoded payload (e.g. `{"new_relative_path": "..."}`).
    pub payload: Option<String>,
    /// Number of attempts made so far.
    pub attempts: i64,
    /// Earliest Unix epoch second at which the dispatcher may try this op again.
    pub next_attempt_at: i64,
    /// One-line summary of the most recent failure, if any.
    pub last_error: Option<String>,
    /// When the row was first inserted.
    pub enqueued_at: i64,
}

/// Enqueue a new operation. `next_attempt_at` defaults to `now` so the dispatcher picks
/// it up on the next tick.
pub async fn enqueue(
    conn: &Connection,
    sync_item_id: ItemId,
    op: Operation,
    payload: Option<&str>,
    now: i64,
) -> Result<OpId> {
    tracing::debug!(
        op = ?op,
        sync_item_id = sync_item_id.0,
        payload = payload.unwrap_or("-"),
        "enqueue op"
    );
    let payload = payload.map(str::to_owned);
    conn.call(move |c| Ok(insert(c, sync_item_id, op, payload.as_deref(), now)?))
        .await
        .map_err(Into::into)
}

pub(super) fn insert(
    conn: &rusqlite::Connection,
    sync_item_id: ItemId,
    op: Operation,
    payload: Option<&str>,
    now: i64,
) -> rusqlite::Result<OpId> {
    conn.execute(
        "INSERT INTO pending_operation
            (sync_item_id, op, payload, attempts, next_attempt_at, last_error, enqueued_at)
         VALUES (?1, ?2, ?3, 0, ?4, NULL, ?4)",
        params![sync_item_id.0, op.as_sql(), payload, now],
    )?;
    Ok(OpId(conn.last_insert_rowid()))
}

/// Pull the next due operation, or `None` if the queue is empty / nothing is due yet.
pub async fn next_due(conn: &Connection, now: i64) -> Result<Option<PendingOperation>> {
    conn.call(move |c| {
        let res = c.query_row(
            "SELECT id, sync_item_id, op, payload, attempts, next_attempt_at, last_error,
                    enqueued_at
             FROM pending_operation
             WHERE next_attempt_at <= ?1
             ORDER BY next_attempt_at ASC, id ASC
             LIMIT 1",
            params![now],
            row_to_pending,
        );
        match res {
            Ok(p) => Ok(Some(p)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    })
    .await
    .map_err(Into::into)
}

/// Record an attempt outcome. Bumps `attempts`, sets `last_error`, and schedules the
/// next retry.
pub async fn mark_attempt(
    conn: &Connection,
    id: OpId,
    last_error: Option<&str>,
    next_attempt_at: i64,
) -> Result<()> {
    let last_error = last_error.map(str::to_owned);
    conn.call(move |c| {
        c.execute(
            "UPDATE pending_operation
             SET attempts = attempts + 1,
                 last_error = ?1,
                 next_attempt_at = ?2
             WHERE id = ?3",
            params![last_error, next_attempt_at, id.0],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Drop the operations of the same kind queued before `op` for its item.
pub async fn drop_older(conn: &Connection, op: &PendingOperation) -> Result<()> {
    let (id, item, kind) = (op.id, op.sync_item_id, op.op);
    conn.call(move |c| {
        c.execute(
            "DELETE FROM pending_operation WHERE sync_item_id = ?1 AND op = ?2 AND id < ?3",
            params![item.0, kind.as_sql(), id.0],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Drop the other downloads that `op` makes useless once it has brought the version with
/// `md5`: those queued before it, and those of that same version.
pub async fn drop_settled_downloads(
    conn: &Connection,
    op: &PendingOperation,
    md5: &str,
) -> Result<()> {
    let (id, item, md5) = (op.id, op.sync_item_id, md5.to_owned());
    conn.call(move |c| {
        c.execute(
            "DELETE FROM pending_operation
             WHERE sync_item_id = ?1 AND op = ?2
               AND (id < ?3 OR (id > ?3 AND json_extract(payload, '$.md5') = ?4))",
            params![item.0, Operation::Download.as_sql(), id.0, md5],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Move an operation's next attempt to `next_attempt_at` without counting one.
pub async fn postpone(conn: &Connection, id: OpId, next_attempt_at: i64) -> Result<()> {
    conn.call(move |c| {
        c.execute(
            "UPDATE pending_operation SET next_attempt_at = ?1 WHERE id = ?2",
            params![next_attempt_at, id.0],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// The pending `DeleteLocal` of the topmost folder above `relative_path`, if any,
/// with that folder's path: it takes everything in it along.
pub async fn local_delete_above(
    conn: &Connection,
    mapping_id: MappingId,
    relative_path: &str,
) -> Result<Option<(PendingOperation, String)>> {
    let folders: Vec<String> = relative_path
        .match_indices('/')
        .map(|(i, _)| relative_path[..i].to_owned())
        .collect();
    conn.call(move |c| {
        for folder in folders {
            if let Some(op) = local_delete_of(c, mapping_id, &folder)? {
                return Ok(Some((op, folder)));
            }
        }
        Ok(None)
    })
    .await
    .map_err(Into::into)
}

/// The first pending `RenameLocal` of something below `folder` that was tried fewer
/// than `max_attempts` times.
pub async fn local_rename_below(
    conn: &Connection,
    mapping_id: MappingId,
    folder: &str,
    max_attempts: i64,
) -> Result<Option<PendingOperation>> {
    let below = format!("{folder}/");
    conn.call(move |c| {
        Ok(c.query_row(
            "SELECT o.id, o.sync_item_id, o.op, o.payload, o.attempts, o.next_attempt_at,
                    o.last_error, o.enqueued_at
             FROM pending_operation o JOIN sync_item i ON i.id = o.sync_item_id
             WHERE i.mapping_id = ?1 AND substr(i.relative_path, 1, length(?2)) = ?2
               AND o.op = ?3 AND o.attempts < ?4
             ORDER BY o.next_attempt_at ASC, o.id ASC
             LIMIT 1",
            params![
                mapping_id.0,
                below,
                Operation::RenameLocal.as_sql(),
                max_attempts
            ],
            row_to_pending,
        )
        .optional()?)
    })
    .await
    .map_err(Into::into)
}

/// The first pending rename that has to reach Drive before `op`, if it is the deletion of
/// a folder: any other item renamed before may have been in it. Only those tried fewer
/// than `max_attempts` times count.
pub async fn remote_rename_before(
    conn: &Connection,
    op: OpId,
    max_attempts: i64,
) -> Result<Option<PendingOperation>> {
    conn.call(move |c| {
        Ok(c.query_row(
            "SELECT o.id, o.sync_item_id, o.op, o.payload, o.attempts, o.next_attempt_at,
                    o.last_error, o.enqueued_at
             FROM pending_operation me
             JOIN sync_item mine ON mine.id = me.sync_item_id
             JOIN pending_operation o ON o.id < me.id AND o.attempts < ?2
             JOIN sync_item i ON i.id = o.sync_item_id
             WHERE me.id = ?1 AND me.op = ?3 AND mine.kind = 'dir'
               AND o.op = ?4 AND i.id != mine.id AND i.mapping_id = mine.mapping_id
             ORDER BY o.next_attempt_at ASC, o.id ASC
             LIMIT 1",
            params![
                op.0,
                max_attempts,
                Operation::DeleteRemote.as_sql(),
                Operation::RenameRemote.as_sql()
            ],
            row_to_pending,
        )
        .optional()?)
    })
    .await
    .map_err(Into::into)
}

/// The first pending `RenameLocal` that moves something from elsewhere into the folder
/// `op` deletes on Drive, or below it: it would leave with the folder. Only those tried
/// fewer than `max_attempts` times count.
pub async fn local_rename_into(
    conn: &Connection,
    op: OpId,
    max_attempts: i64,
) -> Result<Option<PendingOperation>> {
    conn.call(move |c| {
        Ok(c.query_row(
            "SELECT o.id, o.sync_item_id, o.op, o.payload, o.attempts, o.next_attempt_at,
                    o.last_error, o.enqueued_at
             FROM pending_operation me
             JOIN sync_item mine ON mine.id = me.sync_item_id
             JOIN sync_item folder ON folder.mapping_id = mine.mapping_id
              AND substr(folder.relative_path || '/', 1, length(mine.relative_path) + 1)
                  = mine.relative_path || '/'
             JOIN pending_operation o ON o.op = ?4 AND o.attempts < ?2
              AND json_extract(o.payload, '$.folder_id') = folder.remote_id
             JOIN sync_item i ON i.id = o.sync_item_id
              AND substr(i.relative_path, 1, length(mine.relative_path) + 1)
                  != mine.relative_path || '/'
             WHERE me.id = ?1 AND me.op = ?3 AND mine.kind = 'dir'
             ORDER BY o.next_attempt_at ASC, o.id ASC
             LIMIT 1",
            params![
                op.0,
                max_attempts,
                Operation::DeleteRemote.as_sql(),
                Operation::RenameLocal.as_sql()
            ],
            row_to_pending,
        )
        .optional()?)
    })
    .await
    .map_err(Into::into)
}

/// The first pending `Download` of an item, among those tried fewer than `max_attempts`
/// times.
pub async fn download_of(
    conn: &Connection,
    item: ItemId,
    max_attempts: i64,
) -> Result<Option<PendingOperation>> {
    conn.call(move |c| {
        Ok(c.query_row(
            "SELECT id, sync_item_id, op, payload, attempts, next_attempt_at,
                    last_error, enqueued_at
             FROM pending_operation
             WHERE sync_item_id = ?1 AND op = ?2 AND attempts < ?3
             ORDER BY next_attempt_at ASC, id ASC
             LIMIT 1",
            params![item.0, Operation::Download.as_sql(), max_attempts],
            row_to_pending,
        )
        .optional()?)
    })
    .await
    .map_err(Into::into)
}

/// Whether `relative_path`, or a folder above it, has a pending `DeleteLocal`.
pub async fn is_local_delete_pending(
    conn: &Connection,
    mapping_id: MappingId,
    relative_path: &str,
) -> Result<bool> {
    let path = relative_path.to_owned();
    let own = conn
        .call(move |c| Ok(local_delete_of(c, mapping_id, &path)?))
        .await?;
    Ok(own.is_some()
        || local_delete_above(conn, mapping_id, relative_path)
            .await?
            .is_some())
}

fn local_delete_of(
    conn: &rusqlite::Connection,
    mapping_id: MappingId,
    relative_path: &str,
) -> rusqlite::Result<Option<PendingOperation>> {
    conn.query_row(
        "SELECT o.id, o.sync_item_id, o.op, o.payload, o.attempts, o.next_attempt_at,
                o.last_error, o.enqueued_at
         FROM pending_operation o JOIN sync_item i ON i.id = o.sync_item_id
         WHERE i.mapping_id = ?1 AND i.relative_path = ?2 AND o.op = ?3
         ORDER BY o.id ASC
         LIMIT 1",
        params![mapping_id.0, relative_path, Operation::DeleteLocal.as_sql()],
        row_to_pending,
    )
    .optional()
}

/// Drop the pending `DeleteLocal` of an item, if any.
pub async fn cancel_local_delete(conn: &Connection, sync_item_id: ItemId) -> Result<()> {
    conn.call(move |c| {
        c.execute(
            "DELETE FROM pending_operation WHERE sync_item_id = ?1 AND op = ?2",
            params![sync_item_id.0, Operation::DeleteLocal.as_sql()],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Drop the pending `DeleteRemote` of an item that is back on disk, if any.
pub async fn cancel_remote_delete(conn: &Connection, item: &SyncItem) -> Result<()> {
    let id = item.id;
    conn.call(move |c| {
        c.execute(
            "DELETE FROM pending_operation WHERE sync_item_id = ?1 AND op = ?2",
            params![id.0, Operation::DeleteRemote.as_sql()],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Whether an operation of this kind is queued for an item.
pub async fn is_queued(conn: &Connection, id: ItemId, op: Operation) -> Result<bool> {
    conn.call(move |c| {
        Ok(c.query_row(
            "SELECT EXISTS (SELECT 1 FROM pending_operation WHERE sync_item_id = ?1 AND op = ?2)",
            params![id.0, op.as_sql()],
            |r| r.get(0),
        )?)
    })
    .await
    .map_err(Into::into)
}

/// Whether an operation is still queued.
pub async fn exists(conn: &Connection, id: OpId) -> Result<bool> {
    conn.call(move |c| {
        Ok(c.query_row(
            "SELECT EXISTS (SELECT 1 FROM pending_operation WHERE id = ?1)",
            params![id.0],
            |r| r.get(0),
        )?)
    })
    .await
    .map_err(Into::into)
}

/// Remove a finished operation.
pub async fn delete(conn: &Connection, id: OpId) -> Result<()> {
    conn.call(move |c| {
        c.execute("DELETE FROM pending_operation WHERE id = ?1", params![id.0])?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Count pending operations grouped by [`Operation`] — used by the status command.
pub async fn count_by_op(conn: &Connection) -> Result<HashMap<Operation, i64>> {
    conn.call(|c| {
        let mut stmt = c.prepare("SELECT op, COUNT(*) FROM pending_operation GROUP BY op")?;
        let rows = stmt.query_map([], |row| {
            let op_s: String = row.get(0)?;
            let n: i64 = row.get(1)?;
            let op = Operation::from_sql(&op_s, 0)?;
            Ok((op, n))
        })?;
        let mut out = HashMap::new();
        for row in rows {
            let (op, n) = row?;
            out.insert(op, n);
        }
        Ok(out)
    })
    .await
    .map_err(Into::into)
}

fn row_to_pending(row: &rusqlite::Row<'_>) -> rusqlite::Result<PendingOperation> {
    let op_s: String = row.get(2)?;
    Ok(PendingOperation {
        id: OpId(row.get(0)?),
        sync_item_id: ItemId(row.get(1)?),
        op: Operation::from_sql(&op_s, 2)?,
        payload: row.get(3)?,
        attempts: row.get(4)?,
        next_attempt_at: row.get(5)?,
        last_error: row.get(6)?,
        enqueued_at: row.get(7)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::Db;
    use crate::state::items::{ItemKind, ItemState, NewSyncItem};
    use crate::state::tests::open_temp;
    use crate::state::{accounts, items, mapping};

    async fn open_temp_with_item() -> (tempfile::TempDir, Db, ItemId) {
        let (tmp, db) = open_temp().await;
        let account_id = accounts::upsert(db.connection(), "alice@gmail.com", 1)
            .await
            .unwrap();
        let mapping_id = mapping::upsert(
            db.connection(),
            account_id,
            "/home/alice",
            "rid",
            None,
            None,
            1,
        )
        .await
        .unwrap();
        let item_id = items::insert(
            db.connection(),
            &NewSyncItem {
                mapping_id,
                relative_path: "f".into(),
                kind: ItemKind::File,
                remote_id: None,
                size: None,
                md5: None,
                local_inode: None,
                last_synced_at: 0,
                state: ItemState::PendingLocal,
            },
        )
        .await
        .unwrap();
        (tmp, db, item_id)
    }

    #[tokio::test]
    async fn enqueue_then_next_due() {
        let (_tmp, db, item_id) = open_temp_with_item().await;
        let op_id = enqueue(db.connection(), item_id, Operation::Upload, None, 100)
            .await
            .unwrap();
        let due = next_due(db.connection(), 200).await.unwrap().unwrap();
        assert_eq!(due.id, op_id);
        assert_eq!(due.op, Operation::Upload);
        assert_eq!(due.attempts, 0);
    }

    #[tokio::test]
    async fn next_due_skips_future_ops() {
        let (_tmp, db, item_id) = open_temp_with_item().await;
        enqueue(db.connection(), item_id, Operation::Upload, None, 1000)
            .await
            .unwrap();
        assert!(next_due(db.connection(), 500).await.unwrap().is_none());
        assert!(next_due(db.connection(), 1000).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn mark_attempt_bumps_counter_and_reschedules() {
        let (_tmp, db, item_id) = open_temp_with_item().await;
        let op_id = enqueue(db.connection(), item_id, Operation::Upload, None, 0)
            .await
            .unwrap();
        mark_attempt(db.connection(), op_id, Some("boom"), 500)
            .await
            .unwrap();
        let due = next_due(db.connection(), 500).await.unwrap().unwrap();
        assert_eq!(due.attempts, 1);
        assert_eq!(due.last_error.as_deref(), Some("boom"));
        assert_eq!(due.next_attempt_at, 500);
    }

    #[tokio::test]
    async fn count_by_op_aggregates() {
        let (_tmp, db, item_id) = open_temp_with_item().await;
        enqueue(db.connection(), item_id, Operation::Upload, None, 0)
            .await
            .unwrap();
        enqueue(db.connection(), item_id, Operation::Upload, None, 0)
            .await
            .unwrap();
        enqueue(db.connection(), item_id, Operation::Download, None, 0)
            .await
            .unwrap();

        let counts = count_by_op(db.connection()).await.unwrap();
        assert_eq!(counts.get(&Operation::Upload).copied().unwrap_or(0), 2);
        assert_eq!(counts.get(&Operation::Download).copied().unwrap_or(0), 1);
    }

    #[tokio::test]
    async fn write_shortcut_op_round_trips_through_db() {
        // Exercises the v5 migration's extended `op` CHECK: a `write_shortcut`
        // row must insert and read back as the right variant.
        let (_tmp, db, item_id) = open_temp_with_item().await;
        let payload = r#"{"content":"{}"}"#;
        let op_id = enqueue(
            db.connection(),
            item_id,
            Operation::WriteShortcut,
            Some(payload),
            0,
        )
        .await
        .unwrap();
        let due = next_due(db.connection(), 1).await.unwrap().unwrap();
        assert_eq!(due.id, op_id);
        assert_eq!(due.op, Operation::WriteShortcut);
        assert_eq!(due.payload.as_deref(), Some(payload));
    }

    #[tokio::test]
    async fn delete_removes_row() {
        let (_tmp, db, item_id) = open_temp_with_item().await;
        let op_id = enqueue(db.connection(), item_id, Operation::Upload, None, 0)
            .await
            .unwrap();
        delete(db.connection(), op_id).await.unwrap();
        assert!(next_due(db.connection(), 1).await.unwrap().is_none());
    }
}
