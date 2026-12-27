//! `pending_operation` table — the queue of atomic operations waiting for the dispatcher.

use std::collections::HashMap;

use rusqlite::types::Type as SqlType;
use rusqlite::{OptionalExtension, params};
use tokio_rusqlite::Connection;

use crate::error::Result;
use crate::state::items::{ItemId, SyncItem};
use crate::state::mapping::MappingId;
use crate::state::synced;

/// How many times an operation may fail for a reason of its own before it is given up. One
/// that reached this is no longer tried until the next start ([`retry_given_up`]).
pub const MAX_ATTEMPTS: i64 = 10;

/// `next_attempt_at` of an operation given up: far enough in the future (year ~3000) that
/// [`next_due`] never selects it.
pub const PARKED_FOREVER: i64 = 32_503_680_000;

/// Strongly-typed primary key for a [`PendingOperation`] row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OpId(pub i64);

/// Operations as a JSON array, for `json_each`.
fn ids_sql(ops: &[OpId]) -> String {
    serde_json::json!(ops.iter().map(|op| op.0).collect::<Vec<_>>()).to_string()
}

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
    /// The operations carried out on Drive, or that read from it.
    const ON_DRIVE: [Operation; 5] = [
        Operation::Upload,
        Operation::Download,
        Operation::DeleteRemote,
        Operation::RenameRemote,
        Operation::CreateDirRemote,
    ];

    /// Whether it can only be carried out while Drive is reachable.
    pub fn needs_drive(self) -> bool {
        Self::ON_DRIVE.contains(&self)
    }

    /// The kinds that need Drive, as a JSON array for `json_each`.
    fn on_drive_sql() -> String {
        serde_json::json!(Self::ON_DRIVE.map(Self::as_sql)).to_string()
    }

    /// Its name in the database and in `air-drive status --json`.
    pub fn as_sql(self) -> &'static str {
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

/// Payload for `RenameLocal`: where Drive has the item.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RenamePayload {
    /// New `/`-separated relative path, when the operation was queued.
    pub new_relative_path: String,
    /// Drive id of the folder it is in, which may be renamed before the operation runs.
    /// `None` at the root.
    #[serde(default)]
    pub folder_id: Option<String>,
    /// Whether the disk may have it already (see [`record_begun`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub begun: bool,
}

/// A Drive file about to be created. Whether it was is only known once Drive answers.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Creation {
    /// Its id, made beforehand.
    pub id: String,
    /// The relative path of the local file when it was sent.
    pub path: String,
}

/// Payload for `Upload`, from its first attempt on.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct UploadPayload {
    /// The md5 of each content it tried to send, for Drive may have got one although no
    /// answer came.
    #[serde(default)]
    pub sent: Vec<String>,
    /// The Drive file it creates, when the item has none (see [`record_creation`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creates: Option<Creation>,
}

impl UploadPayload {
    fn add_sent(&mut self, md5: String) {
        if !self.sent.contains(&md5) {
            self.sent.push(md5);
        }
    }
}

/// Payload for `RenameRemote`. Without one, the Drive item is moved to where its row is when
/// the operation runs.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RenameRemotePayload {
    /// Only change its name, whatever the folder it is in on Drive.
    #[serde(default)]
    pub in_place: bool,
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

/// Record a failure that is not the operation's own, without counting an attempt.
pub async fn put_back(
    conn: &Connection,
    id: OpId,
    last_error: &str,
    next_attempt_at: i64,
) -> Result<()> {
    let last_error = last_error.to_owned();
    conn.call(move |c| {
        c.execute(
            "UPDATE pending_operation SET last_error = ?1, next_attempt_at = ?2 WHERE id = ?3",
            params![last_error, next_attempt_at, id.0],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Postpone to `until` the operations that need Drive and are due before, as long as the
/// daemon is blocked. Returns how many there were: none once Drive answers again.
pub async fn hold_until(conn: &Connection, until: i64) -> Result<usize> {
    conn.call(move |c| {
        Ok(c.execute(
            "UPDATE pending_operation SET next_attempt_at = ?1
             WHERE next_attempt_at < ?1 AND op IN (SELECT value FROM json_each(?2))
               AND EXISTS (SELECT 1 FROM state_meta WHERE blocked_kind IS NOT NULL)",
            params![until, Operation::on_drive_sql()],
        )?)
    })
    .await
    .map_err(Into::into)
}

/// Make due at once the operations that waited for Drive.
pub(super) fn release(conn: &rusqlite::Connection, now: i64) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE pending_operation SET next_attempt_at = ?1
         WHERE next_attempt_at > ?1 AND attempts < ?2
           AND op IN (SELECT value FROM json_each(?3))",
        params![now, MAX_ATTEMPTS, Operation::on_drive_sql()],
    )
}

/// Give another round of attempts to the operations given up. Returns how many there were.
pub async fn retry_given_up(conn: &Connection, now: i64) -> Result<usize> {
    conn.call(move |c| {
        Ok(c.execute(
            "UPDATE pending_operation SET attempts = 0, next_attempt_at = ?1
             WHERE attempts >= ?2",
            params![now, MAX_ATTEMPTS],
        )?)
    })
    .await
    .map_err(Into::into)
}

/// [`retry_given_up`], for the downloads of files below `folder` only.
pub async fn retry_downloads_below(
    conn: &Connection,
    mapping_id: MappingId,
    folder: &str,
    now: i64,
) -> Result<()> {
    let below = format!("{folder}/");
    conn.call(move |c| {
        c.execute(
            "UPDATE pending_operation SET attempts = 0, next_attempt_at = ?1
             WHERE attempts >= ?2 AND op = ?3 AND sync_item_id IN (
                SELECT id FROM sync_item
                WHERE mapping_id = ?4 AND substr(relative_path, 1, length(?5)) = ?5)",
            params![
                now,
                MAX_ATTEMPTS,
                Operation::Download.as_sql(),
                mapping_id.0,
                below
            ],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Whether an operation of the same kind was queued after `op` for its item.
pub async fn is_superseded(conn: &Connection, op: &PendingOperation) -> Result<bool> {
    let (id, item, kind) = (op.id, op.sync_item_id, op.op);
    conn.call(move |c| {
        Ok(c.query_row(
            "SELECT EXISTS (SELECT 1 FROM pending_operation
                            WHERE sync_item_id = ?1 AND op = ?2 AND id > ?3)",
            params![item.0, kind.as_sql(), id.0],
            |r| r.get(0),
        )?)
    })
    .await
    .map_err(Into::into)
}

/// Record that the `RenameLocal` `op` is about to change the disk. It is synced: after a power loss,
/// the disk would otherwise have a rename that nothing tells about.
pub async fn record_begun(conn: &Connection, op: OpId) -> Result<()> {
    conn.call(move |c| {
        synced(c, |c| {
            c.execute(
                "UPDATE pending_operation SET payload = json_set(payload, '$.begun', json('true'))
                 WHERE id = ?1",
                [op.0],
            )?;
            Ok(())
        })
    })
    .await
    .map_err(Into::into)
}

/// The renames made on Drive that the disk may have, wholly or in part, before the rows: those
/// [begun](record_begun), oldest first.
pub async fn begun_renames(
    conn: &Connection,
    mapping_id: MappingId,
) -> Result<Vec<(PendingOperation, RenamePayload)>> {
    let begun: Vec<PendingOperation> = conn
        .call(move |c| {
            Ok(c.prepare(
                "SELECT o.id, o.sync_item_id, o.op, o.payload, o.attempts, o.next_attempt_at,
                        o.last_error, o.enqueued_at
                 FROM pending_operation o JOIN sync_item i ON i.id = o.sync_item_id
                 WHERE i.mapping_id = ?1 AND o.op = ?2 AND json_extract(o.payload, '$.begun')
                 ORDER BY o.id",
            )?
            .query_map(
                params![mapping_id.0, Operation::RenameLocal.as_sql()],
                row_to_pending,
            )?
            .collect::<rusqlite::Result<_>>()?)
        })
        .await?;
    let with_payload = |op: PendingOperation| Ok((op.clone(), decode_payload(&op.payload)?));
    begun.into_iter().map(with_payload).collect()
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

/// Record in an `Upload` the md5 of what it is about to send (see [`UploadPayload`]).
pub async fn record_sending(conn: &Connection, op: OpId, md5: &str) -> Result<()> {
    let md5 = md5.to_owned();
    conn.call(move |c| Ok(edit_upload(c, op, |payload| payload.add_sent(md5))))
        .await??;
    Ok(())
}

/// Keep in an `Upload` the Drive file it is about to create: whatever happens to the answer,
/// that file is known by its id ([`creation_of`], [`created_by`]). `md5` is that of what it is
/// about to send, as in [`record_sending`]. Both are synced to the disk. `false` when the
/// `Upload` is gone, the item having been deleted or replaced: nothing is to be sent.
pub async fn record_creation(
    conn: &Connection,
    op: OpId,
    creation: &Creation,
    md5: &str,
) -> Result<bool> {
    let (creation, md5) = (creation.clone(), md5.to_owned());
    conn.call(move |c| {
        synced(c, |c| {
            Ok(edit_upload(c, op, |payload| {
                payload.creates = Some(creation);
                payload.add_sent(md5);
            }))
        })
    })
    .await?
}

fn edit_upload(
    c: &rusqlite::Connection,
    op: OpId,
    edit: impl FnOnce(&mut UploadPayload),
) -> Result<bool> {
    let stored: Option<Option<String>> = c
        .query_row(
            "SELECT payload FROM pending_operation WHERE id = ?1",
            [op.0],
            |r| r.get(0),
        )
        .optional()?;
    let mut payload = match stored {
        None => return Ok(false),
        Some(None) => UploadPayload::default(),
        Some(stored) => decode_payload(&stored)?,
    };
    edit(&mut payload);
    c.execute(
        "UPDATE pending_operation SET payload = ?1 WHERE id = ?2",
        params![encode_payload(&payload), op.0],
    )?;
    Ok(true)
}

/// The Drive file that may have been created for an item which is not linked to it.
pub async fn creation_of(conn: &Connection, item: ItemId) -> Result<Option<Creation>> {
    conn.call(move |c| Ok(creation_in(c, item)?))
        .await
        .map_err(Into::into)
}

/// [`creation_of`], within a transaction.
pub(super) fn creation_in(
    conn: &rusqlite::Connection,
    item: ItemId,
) -> rusqlite::Result<Option<Creation>> {
    conn.query_row(
        "SELECT o.payload ->> '$.creates.id', o.payload ->> '$.creates.path'
         FROM pending_operation o JOIN sync_item i ON i.id = o.sync_item_id
         WHERE i.id = ?1 AND i.remote_id IS NULL AND o.payload ->> '$.creates.id' IS NOT NULL
         ORDER BY o.id LIMIT 1",
        [item.0],
        |r| {
            Ok(Creation {
                id: r.get(0)?,
                path: r.get(1)?,
            })
        },
    )
    .optional()
}

/// The item a Drive file was created for, when it is not linked to it yet.
pub async fn created_by(conn: &Connection, remote_id: &str) -> Result<Option<(ItemId, Creation)>> {
    let id = remote_id.to_owned();
    conn.call(move |c| {
        Ok(c.query_row(
            "SELECT i.id, o.payload ->> '$.creates.path'
             FROM pending_operation o JOIN sync_item i ON i.id = o.sync_item_id
             WHERE i.remote_id IS NULL AND o.payload ->> '$.creates.id' = ?1
             ORDER BY o.id LIMIT 1",
            [&id],
            |r| Ok((ItemId(r.get(0)?), r.get(1)?)),
        )
        .optional()?
        .map(|(item, path)| (item, Creation { id, path })))
    })
    .await
    .map_err(Into::into)
}

/// Forget the Drive file to create for an item, for the next attempt to make another one.
pub async fn forget_creation(conn: &Connection, item: ItemId) -> Result<()> {
    conn.call(move |c| {
        c.execute(
            "UPDATE pending_operation SET payload = json_remove(payload, '$.creates')
             WHERE sync_item_id = ?1 AND payload IS NOT NULL",
            [item.0],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// The md5 of what the queued `Upload`s of an item tried to send: Drive may have it, the
/// answer being lost.
pub async fn maybe_sent(conn: &Connection, item: ItemId) -> Result<Vec<String>> {
    conn.call(move |c| {
        Ok(c.prepare(
            "SELECT DISTINCT sent.value
             FROM pending_operation o, json_each(o.payload, '$.sent') sent
             WHERE o.sync_item_id = ?1 AND o.op = ?2",
        )?
        .query_map(params![item.0, Operation::Upload.as_sql()], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
    })
    .await
    .map_err(Into::into)
}

/// Once `op`, an `Upload`, has found or put on Drive a version that is known: drop those
/// queued before it, and what those queued since tried to send.
pub async fn settle_uploads(conn: &Connection, op: &PendingOperation) -> Result<()> {
    drop_older(conn, op).await?;
    let (id, item, kind) = (op.id, op.sync_item_id, op.op);
    conn.call(move |c| {
        c.execute(
            "UPDATE pending_operation SET payload = NULL
             WHERE sync_item_id = ?1 AND op = ?2 AND id > ?3",
            params![item.0, kind.as_sql(), id.0],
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
/// with that folder's path: it takes everything in it along. Only those tried fewer than
/// `max_attempts` times count.
pub async fn local_delete_above(
    conn: &Connection,
    mapping_id: MappingId,
    relative_path: &str,
    max_attempts: i64,
) -> Result<Option<(PendingOperation, String)>> {
    let folders: Vec<String> = relative_path
        .match_indices('/')
        .map(|(i, _)| relative_path[..i].to_owned())
        .collect();
    conn.call(move |c| {
        for folder in folders {
            if let Some(op) = local_delete_of(c, mapping_id, &folder, max_attempts)? {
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
    let folder = folder.to_owned();
    conn.call(move |c| {
        let renames = local_renames_below(c, mapping_id, &folder, max_attempts)?;
        Ok(renames.into_iter().next())
    })
    .await
    .map_err(Into::into)
}

/// The first pending rename that has to reach Drive before `op`, if it is the deletion of
/// a folder: any other item renamed before may have been in it. Only those tried fewer
/// than `max_attempts` times count, `stalled` left out.
pub async fn remote_rename_before(
    conn: &Connection,
    op: OpId,
    max_attempts: i64,
    stalled: &[OpId],
) -> Result<Option<PendingOperation>> {
    let stalled = ids_sql(stalled);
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
               AND o.id NOT IN (SELECT value FROM json_each(?5))
             ORDER BY o.next_attempt_at ASC, o.id ASC
             LIMIT 1",
            params![
                op.0,
                max_attempts,
                Operation::DeleteRemote.as_sql(),
                Operation::RenameRemote.as_sql(),
                stalled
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
/// times, `stalled` left out.
pub async fn download_of(
    conn: &Connection,
    item: ItemId,
    max_attempts: i64,
    stalled: &[OpId],
) -> Result<Option<PendingOperation>> {
    let stalled = ids_sql(stalled);
    conn.call(move |c| {
        Ok(c.query_row(
            "SELECT id, sync_item_id, op, payload, attempts, next_attempt_at,
                    last_error, enqueued_at
             FROM pending_operation
             WHERE sync_item_id = ?1 AND op = ?2 AND attempts < ?3
               AND id NOT IN (SELECT value FROM json_each(?4))
             ORDER BY next_attempt_at ASC, id ASC
             LIMIT 1",
            params![item.0, Operation::Download.as_sql(), max_attempts, stalled],
            row_to_pending,
        )
        .optional()?)
    })
    .await
    .map_err(Into::into)
}

/// Whether `relative_path`, or a folder above it, has a pending `DeleteLocal`, given up or
/// not.
pub async fn is_local_delete_pending(
    conn: &Connection,
    mapping_id: MappingId,
    relative_path: &str,
) -> Result<bool> {
    let path = relative_path.to_owned();
    let own = conn
        .call(move |c| Ok(local_delete_of(c, mapping_id, &path, i64::MAX)?))
        .await?;
    Ok(own.is_some()
        || local_delete_above(conn, mapping_id, relative_path, i64::MAX)
            .await?
            .is_some())
}

fn local_delete_of(
    conn: &rusqlite::Connection,
    mapping_id: MappingId,
    relative_path: &str,
    max_attempts: i64,
) -> rusqlite::Result<Option<PendingOperation>> {
    conn.query_row(
        "SELECT o.id, o.sync_item_id, o.op, o.payload, o.attempts, o.next_attempt_at,
                o.last_error, o.enqueued_at
         FROM pending_operation o JOIN sync_item i ON i.id = o.sync_item_id
         WHERE i.mapping_id = ?1 AND i.relative_path = ?2 AND o.op = ?3 AND o.attempts < ?4
         ORDER BY o.id ASC
         LIMIT 1",
        params![
            mapping_id.0,
            relative_path,
            Operation::DeleteLocal.as_sql(),
            max_attempts
        ],
        row_to_pending,
    )
    .optional()
}

/// The first `op` queued for an item that was tried fewer than `max_attempts` times.
pub(super) fn queued(
    conn: &rusqlite::Connection,
    id: ItemId,
    op: Operation,
    max_attempts: i64,
) -> rusqlite::Result<Option<PendingOperation>> {
    conn.query_row(
        "SELECT id, sync_item_id, op, payload, attempts, next_attempt_at, last_error,
                enqueued_at
         FROM pending_operation
         WHERE sync_item_id = ?1 AND op = ?2 AND attempts < ?3
         ORDER BY id LIMIT 1",
        params![id.0, op.as_sql(), max_attempts],
        row_to_pending,
    )
    .optional()
}

/// Every pending `RenameLocal` of something below `folder` (see [`local_rename_below`]).
pub(super) fn local_renames_below(
    conn: &rusqlite::Connection,
    mapping_id: MappingId,
    folder: &str,
    max_attempts: i64,
) -> rusqlite::Result<Vec<PendingOperation>> {
    conn.prepare(
        "SELECT o.id, o.sync_item_id, o.op, o.payload, o.attempts, o.next_attempt_at,
                o.last_error, o.enqueued_at
         FROM pending_operation o JOIN sync_item i ON i.id = o.sync_item_id
         WHERE i.mapping_id = ?1 AND substr(i.relative_path, 1, length(?2)) = ?2
           AND o.op = ?3 AND o.attempts < ?4
         ORDER BY o.next_attempt_at ASC, o.id ASC",
    )?
    .query_map(
        params![
            mapping_id.0,
            format!("{folder}/"),
            Operation::RenameLocal.as_sql(),
            max_attempts
        ],
        row_to_pending,
    )?
    .collect()
}

/// Have what is directly in `folder` deleted instead of it when its `DeleteLocal` is queued:
/// `moving`, renamed on Drive, takes its place. What was moved out of it there stays, for its
/// own rename to be carried out.
pub(super) fn delete_local_all_but(
    conn: &rusqlite::Connection,
    folder: &SyncItem,
    moving: ItemId,
) -> rusqlite::Result<()> {
    let never_sent = encode_payload(&DeleteLocalPayload { tombstone: false });
    conn.execute(
        "INSERT INTO pending_operation
            (sync_item_id, op, payload, attempts, next_attempt_at, last_error, enqueued_at)
         SELECT i.id, o.op, CASE WHEN i.remote_id IS NULL THEN ?1 ELSE o.payload END,
                o.attempts, o.next_attempt_at, o.last_error, o.enqueued_at
         FROM pending_operation o JOIN sync_item i ON i.mapping_id = ?2
          AND substr(i.relative_path, 1, length(?3)) = ?3
          AND instr(substr(i.relative_path, length(?3) + 1), '/') = 0
         WHERE o.sync_item_id = ?4 AND o.op = ?5 AND i.id != ?6 AND i.trashed_at IS NULL
           AND NOT EXISTS (SELECT 1 FROM pending_operation
                           WHERE sync_item_id = i.id AND op IN (?5, ?7))",
        params![
            never_sent,
            folder.mapping_id.0,
            format!("{}/", folder.relative_path),
            folder.id.0,
            Operation::DeleteLocal.as_sql(),
            moving.0,
            Operation::RenameLocal.as_sql()
        ],
    )?;
    Ok(())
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

/// Drop the pending `RenameLocal` of an item that has its former path back on Drive, if any. One
/// that has [begun](record_begun) stays while it is tried: nothing else tells what the disk has.
/// Once it is given up, the events of what it moved have had the rows follow.
pub async fn cancel_local_rename(conn: &Connection, sync_item_id: ItemId) -> Result<()> {
    conn.call(move |c| {
        c.execute(
            "DELETE FROM pending_operation
             WHERE sync_item_id = ?1 AND op = ?2
               AND (attempts >= ?3 OR NOT IFNULL(json_extract(payload, '$.begun'), 0))",
            params![
                sync_item_id.0,
                Operation::RenameLocal.as_sql(),
                MAX_ATTEMPTS
            ],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Whether a `RenameLocal` of an item has [begun](record_begun) and is still being tried.
pub async fn is_local_rename_underway(conn: &Connection, id: ItemId) -> Result<bool> {
    conn.call(move |c| {
        Ok(c.query_row(
            "SELECT EXISTS (SELECT 1 FROM pending_operation
                            WHERE sync_item_id = ?1 AND op = ?2 AND attempts < ?3
                              AND json_extract(payload, '$.begun'))",
            params![id.0, Operation::RenameLocal.as_sql(), MAX_ATTEMPTS],
            |r| r.get(0),
        )?)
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

/// Every queued operation, oldest first.
#[cfg(test)]
pub(crate) async fn all(conn: &Connection) -> Result<Vec<PendingOperation>> {
    conn.call(|c| {
        Ok(c.prepare(
            "SELECT id, sync_item_id, op, payload, attempts, next_attempt_at, last_error,
                    enqueued_at
             FROM pending_operation ORDER BY id",
        )?
        .query_map([], row_to_pending)?
        .collect::<rusqlite::Result<_>>()?)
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

/// Remove an operation that succeeded, with those of the same kind given up before for its
/// item: it did what they could not.
pub async fn finish(conn: &Connection, op: &PendingOperation) -> Result<()> {
    let (id, item, kind) = (op.id, op.sync_item_id, op.op);
    conn.call(move |c| {
        c.execute(
            "DELETE FROM pending_operation
             WHERE id = ?1 OR (sync_item_id = ?2 AND op = ?3 AND id < ?1 AND attempts >= ?4)",
            params![id.0, item.0, kind.as_sql(), MAX_ATTEMPTS],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Drop the operations of this kind given up for an item.
pub async fn drop_given_up(conn: &Connection, item: ItemId, op: Operation) -> Result<()> {
    conn.call(move |c| {
        c.execute(
            "DELETE FROM pending_operation WHERE sync_item_id = ?1 AND op = ?2 AND attempts >= ?3",
            params![item.0, op.as_sql(), MAX_ATTEMPTS],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Remove an operation.
pub async fn delete(conn: &Connection, id: OpId) -> Result<()> {
    conn.call(move |c| {
        c.execute("DELETE FROM pending_operation WHERE id = ?1", params![id.0])?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Count pending operations grouped by [`Operation`], those given up apart
/// ([`given_up`]) — used by the status command.
pub async fn count_by_op(conn: &Connection) -> Result<HashMap<Operation, i64>> {
    conn.call(|c| {
        let mut stmt = c.prepare(
            "SELECT op, COUNT(*) FROM pending_operation WHERE attempts < ?1 GROUP BY op",
        )?;
        let rows = stmt.query_map([MAX_ATTEMPTS], |row| {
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

/// An operation given up after [`MAX_ATTEMPTS`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GivenUp {
    /// What could not be done.
    pub op: Operation,
    /// `/`-separated path of its item, relative to the synced folder.
    pub relative_path: String,
    /// Its last failure.
    pub last_error: Option<String>,
}

/// The operations given up, oldest first.
pub async fn given_up(conn: &Connection) -> Result<Vec<GivenUp>> {
    conn.call(|c| {
        Ok(c.prepare(
            "SELECT o.op, i.relative_path, o.last_error
             FROM pending_operation o JOIN sync_item i ON i.id = o.sync_item_id
             WHERE o.attempts >= ?1 ORDER BY o.id",
        )?
        .query_map([MAX_ATTEMPTS], |row| {
            let op: String = row.get(0)?;
            Ok(GivenUp {
                op: Operation::from_sql(&op, 0)?,
                relative_path: row.get(1)?,
                last_error: row.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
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
    use crate::state::tests::{note_writes, open_temp, writes};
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

    /// Queue `op`, tried `attempts` times and due at `at`.
    async fn queue(db: &Db, item: ItemId, op: Operation, attempts: i64, at: i64) -> OpId {
        let id = enqueue(db.connection(), item, op, None, at).await.unwrap();
        db.connection()
            .call(move |c| {
                Ok(c.execute(
                    "UPDATE pending_operation SET attempts = ?1 WHERE id = ?2",
                    params![attempts, id.0],
                )?)
            })
            .await
            .unwrap();
        id
    }

    async fn get(db: &Db, id: OpId) -> PendingOperation {
        let queued = all(db.connection()).await.unwrap();
        queued.into_iter().find(|op| op.id == id).unwrap()
    }

    #[tokio::test]
    async fn operations_that_need_drive_wait_for_it_until_it_answers() {
        use crate::state::meta::{self, BlockedKind};

        let (_tmp, db, item) = open_temp_with_item().await;
        let conn = db.connection();
        let upload = queue(&db, item, Operation::Upload, 0, 5).await;
        let retried = queue(&db, item, Operation::DeleteRemote, 3, 40).await;
        let local = queue(&db, item, Operation::RenameLocal, 0, 5).await;
        let parked = queue(&db, item, Operation::Upload, MAX_ATTEMPTS, PARKED_FOREVER).await;
        let due = async || {
            let mut due = Vec::new();
            for id in [upload, retried, local, parked] {
                due.push(get(&db, id).await.next_attempt_at);
            }
            due
        };

        assert_eq!(hold_until(conn, 60).await.unwrap(), 0, "Drive answers");
        meta::set_transient(conn, "down", 1).await.unwrap();
        assert_eq!(hold_until(conn, 60).await.unwrap(), 2);
        assert_eq!(due().await, [60, 60, 5, PARKED_FOREVER]);

        assert!(meta::clear_if_transient(conn, 20).await.unwrap());
        assert_eq!(due().await, [20, 20, 5, PARKED_FOREVER]);

        // Only what waited for Drive is brought forward.
        postpone(conn, upload, 90).await.unwrap();
        assert!(!meta::clear_if_transient(conn, 20).await.unwrap());
        meta::set_blocked(conn, BlockedKind::Remote, "gone", 1)
            .await
            .unwrap();
        assert!(!meta::clear_if_transient(conn, 20).await.unwrap());
        assert_eq!(get(&db, upload).await.next_attempt_at, 90);
    }

    #[tokio::test]
    async fn operations_given_up_are_apart_until_they_are_tried_again() {
        let (_tmp, db, item) = open_temp_with_item().await;
        let conn = db.connection();
        let kinds = [
            Operation::Upload,
            Operation::Download,
            Operation::DeleteLocal,
            Operation::DeleteRemote,
            Operation::RenameLocal,
            Operation::RenameRemote,
            Operation::CreateDirLocal,
            Operation::CreateDirRemote,
            Operation::WriteShortcut,
        ];
        for op in kinds {
            // Counted once more when it was parked, by an earlier version.
            queue(&db, item, op, MAX_ATTEMPTS + 1, PARKED_FOREVER).await;
        }
        let last = queue(&db, item, Operation::Upload, MAX_ATTEMPTS - 1, 80).await;
        assert_eq!(count_by_op(conn).await.unwrap()[&Operation::Upload], 1);
        assert_eq!(count_by_op(conn).await.unwrap().len(), 1);
        let given: Vec<_> = given_up(conn).await.unwrap().iter().map(|g| g.op).collect();
        assert_eq!(given, kinds);

        assert_eq!(retry_given_up(conn, 7).await.unwrap(), kinds.len());
        assert!(given_up(conn).await.unwrap().is_empty());
        for op in kinds {
            let due = next_due(conn, 7).await.unwrap().unwrap();
            assert_eq!((due.op, due.attempts), (op, 0));
            delete(conn, due.id).await.unwrap();
        }
        assert!(next_due(conn, 7).await.unwrap().is_none());
        let kept = get(&db, last).await;
        assert_eq!(
            (kept.attempts, kept.next_attempt_at),
            (MAX_ATTEMPTS - 1, 80)
        );
    }

    #[tokio::test]
    async fn an_operation_that_succeeds_settles_those_given_up_before_it() {
        let (_tmp, db, item) = open_temp_with_item().await;
        let conn = db.connection();
        queue(&db, item, Operation::Upload, MAX_ATTEMPTS, PARKED_FOREVER).await;
        let other = queue(&db, item, Operation::Download, MAX_ATTEMPTS, PARKED_FOREVER).await;
        let retried = queue(&db, item, Operation::Upload, 2, 30).await;
        let done = queue(&db, item, Operation::Upload, 0, 1).await;
        let later = queue(&db, item, Operation::Upload, 0, 40).await;
        finish(conn, &get(&db, done).await).await.unwrap();
        let left: Vec<_> = all(conn).await.unwrap().iter().map(|op| op.id).collect();
        assert_eq!(left, [other, retried, later]);
    }

    #[tokio::test]
    async fn what_uploads_tried_to_send_is_known_until_one_succeeds() {
        let (_tmp, db, item) = open_temp_with_item().await;
        let conn = db.connection();
        let older = queue(&db, item, Operation::Upload, 1, 9).await;
        let done = queue(&db, item, Operation::Upload, 0, 1).await;
        let later = queue(&db, item, Operation::Upload, 0, 9).await;
        assert!(maybe_sent(conn, item).await.unwrap().is_empty());
        for (op, md5) in [
            (older, "v1"),
            (older, "v2"),
            (older, "v1"),
            (done, "v2"),
            (done, "v3"),
            (later, "v4"),
        ] {
            record_sending(conn, op, md5).await.unwrap();
        }
        let mut sent = maybe_sent(conn, item).await.unwrap();
        sent.sort();
        assert_eq!(sent, ["v1", "v2", "v3", "v4"]);

        let done = get(&db, done).await;
        settle_uploads(conn, &done).await.unwrap();
        finish(conn, &done).await.unwrap();
        assert!(maybe_sent(conn, item).await.unwrap().is_empty());
        let left: Vec<_> = all(conn).await.unwrap().iter().map(|op| op.id).collect();
        assert_eq!(left, [later]);
    }

    #[tokio::test]
    async fn a_rename_that_has_begun_is_known_whatever_happens_next() {
        let (_tmp, db, item) = open_temp_with_item().await;
        let conn = db.connection();
        let mapping_id = items::get_by_id(conn, item)
            .await
            .unwrap()
            .unwrap()
            .mapping_id;
        let mut queued = Vec::new();
        for to in ["b.txt", "c.txt"] {
            let payload = encode_payload(&RenamePayload {
                new_relative_path: to.to_owned(),
                folder_id: Some("f".to_owned()),
                begun: false,
            });
            let op = enqueue(conn, item, Operation::RenameLocal, Some(&payload), 1).await;
            queued.push(op.unwrap());
        }
        queue(&db, item, Operation::Upload, 0, 1).await;
        assert!(begun_renames(conn, mapping_id).await.unwrap().is_empty());

        note_writes(conn, "pending_operation").await;
        record_begun(conn, queued[0]).await.unwrap();
        let synced = [("pending_operation".to_owned(), true)];
        assert_eq!(writes(conn).await, synced);
        let begun = begun_renames(conn, mapping_id).await.unwrap();
        let [(op, payload)] = begun.try_into().unwrap();
        assert_eq!(op.id, queued[0]);
        assert_eq!(payload.new_relative_path, "b.txt");
        assert_eq!(payload.folder_id.as_deref(), Some("f"));
        assert!(begun_renames(conn, MappingId(99)).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_file_being_created_is_kept_until_its_item_is_linked_to_it() {
        let (_tmp, db, item) = open_temp_with_item().await;
        let conn = db.connection();
        items::detach_remote(conn, item).await.unwrap();
        let first = queue(&db, item, Operation::Upload, 1, 9).await;
        queue(&db, item, Operation::Upload, 0, 1).await;
        assert_eq!(creation_of(conn, item).await.unwrap(), None);

        let creation = Creation {
            id: "new".to_owned(),
            path: "a.txt".to_owned(),
        };
        note_writes(conn, "pending_operation").await;
        record_creation(conn, first, &creation, "v1").await.unwrap();
        let write = |is_synced| ("pending_operation".to_owned(), is_synced);
        assert_eq!(writes(conn).await, [write(true)]);
        record_sending(conn, first, "v1").await.unwrap();
        assert_eq!(writes(conn).await, [write(false)]);
        assert_eq!(
            creation_of(conn, item).await.unwrap().as_ref(),
            Some(&creation)
        );
        assert_eq!(maybe_sent(conn, item).await.unwrap(), ["v1"]);
        let by = created_by(conn, "new").await.unwrap();
        assert_eq!(by, Some((item, creation)));
        assert_eq!(created_by(conn, "other").await.unwrap(), None);

        items::set_remote_id(conn, item, "new").await.unwrap();
        assert_eq!(creation_of(conn, item).await.unwrap(), None);
        assert_eq!(created_by(conn, "new").await.unwrap(), None);

        items::detach_remote(conn, item).await.unwrap();
        forget_creation(conn, item).await.unwrap();
        assert_eq!(creation_of(conn, item).await.unwrap(), None);
        assert_eq!(maybe_sent(conn, item).await.unwrap(), ["v1"]);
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
