//! `sync_item` table — known file or folder participating in the sync.
//!
//! One row per logical filesystem object under the mapping. Acts as the source of
//! truth for "what was synced last time" — the reconciler reads it to decide whether
//! an event represents a real change or an echo, and writes it once an operation
//! commits.

use rusqlite::types::Type as SqlType;
use rusqlite::{OptionalExtension, params};
use tokio_rusqlite::Connection;

use crate::error::{Error, Result};
use crate::state::clashes;
use crate::state::conflicts;
use crate::state::mapping::MappingId;
use crate::state::ops::{self, Operation};
use crate::state::renames;

/// Strongly-typed primary key for a [`SyncItem`] row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ItemId(pub i64);

/// `kind` enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ItemKind {
    /// A regular file.
    File,
    /// A directory.
    Dir,
}

impl ItemKind {
    pub(super) fn as_sql(self) -> &'static str {
        match self {
            ItemKind::File => "file",
            ItemKind::Dir => "dir",
        }
    }

    fn from_sql(s: &str, col: usize) -> rusqlite::Result<Self> {
        match s {
            "file" => Ok(ItemKind::File),
            "dir" => Ok(ItemKind::Dir),
            other => Err(rusqlite::Error::FromSqlConversionFailure(
                col,
                SqlType::Text,
                format!("unknown sync_item.kind: {other}").into(),
            )),
        }
    }
}

/// `state` enum tracking the item's lifecycle (see data-model state diagram).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ItemState {
    /// In sync on both sides at the last persisted fingerprint.
    Synced,
    /// Local change observed, not yet uploaded.
    PendingLocal,
    /// Remote change observed, not yet downloaded.
    PendingRemote,
    /// Both sides diverged → conflict was opened.
    Conflict,
    /// Skipped (native Google Docs, symlink, …).
    Skipped,
}

impl ItemState {
    pub(super) fn as_sql(self) -> &'static str {
        match self {
            ItemState::Synced => "synced",
            ItemState::PendingLocal => "pending_local",
            ItemState::PendingRemote => "pending_remote",
            ItemState::Conflict => "conflict",
            ItemState::Skipped => "skipped",
        }
    }

    fn from_sql(s: &str, col: usize) -> rusqlite::Result<Self> {
        match s {
            "synced" => Ok(ItemState::Synced),
            "pending_local" => Ok(ItemState::PendingLocal),
            "pending_remote" => Ok(ItemState::PendingRemote),
            "conflict" => Ok(ItemState::Conflict),
            "skipped" => Ok(ItemState::Skipped),
            other => Err(rusqlite::Error::FromSqlConversionFailure(
                col,
                SqlType::Text,
                format!("unknown sync_item.state: {other}").into(),
            )),
        }
    }
}

/// Owned snapshot of a `sync_item` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncItem {
    /// Primary key.
    pub id: ItemId,
    /// Owning mapping.
    pub mapping_id: MappingId,
    /// POSIX-style path relative to the watched local root.
    pub relative_path: String,
    /// File or directory.
    pub kind: ItemKind,
    /// Drive file ID. `None` during the brief window between a local create and its
    /// first upload.
    pub remote_id: Option<String>,
    /// Size in bytes for files; `None` for dirs.
    pub size: Option<i64>,
    /// Hex MD5 for files; `None` for dirs and items with no Drive MD5.
    pub md5: Option<String>,
    /// Local inode hint for optimistic cache lookups (not authoritative).
    pub local_inode: Option<i64>,
    /// Unix epoch seconds of the last successful sync of this item.
    pub last_synced_at: i64,
    /// Lifecycle state.
    pub state: ItemState,
    /// When `Some`, the item is a **tombstone**: the file was trashed on Drive and
    /// its local copy removed, but the row is kept (with its `remote_id`) so a later
    /// restore re-links to the original path instead of creating a duplicate. The
    /// value is the Unix epoch second of the trash, used by the retention GC.
    pub trashed_at: Option<i64>,
}

impl SyncItem {
    /// Whether it is new on Drive, or restored there, and not on disk yet.
    pub fn is_import_pending(&self) -> bool {
        self.state == ItemState::PendingLocal && self.remote_id.is_some()
    }

    /// The md5 of the last version synced: none for a file not on disk yet, whose row has
    /// that of the version to import.
    pub fn synced_md5(&self) -> Option<&str> {
        self.md5.as_deref().filter(|_| !self.is_import_pending())
    }
}

/// Owned struct without an id, used when inserting new rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSyncItem {
    /// Owning mapping.
    pub mapping_id: MappingId,
    /// Relative path to the local root.
    pub relative_path: String,
    /// File or directory.
    pub kind: ItemKind,
    /// Drive file ID, when known.
    pub remote_id: Option<String>,
    /// Size in bytes for files.
    pub size: Option<i64>,
    /// Hex MD5 for files.
    pub md5: Option<String>,
    /// Optional local inode hint.
    pub local_inode: Option<i64>,
    /// Unix epoch seconds of the last successful sync.
    pub last_synced_at: i64,
    /// Initial state.
    pub state: ItemState,
}

/// Insert a new row, returning its generated id.
pub async fn insert(conn: &Connection, item: &NewSyncItem) -> Result<ItemId> {
    let item = item.clone();
    conn.call(move |c| Ok(insert_row(c, &item)?))
        .await
        .map_err(Into::into)
}

/// Insert the row of a new item and queue its first operation, both or neither: a row without
/// its operation is taken for a known item, and never synced.
pub async fn insert_with_operation(
    conn: &Connection,
    item: &NewSyncItem,
    op: Operation,
    payload: Option<&str>,
    now: i64,
) -> Result<()> {
    tracing::debug!(
        op = ?op,
        relative_path = %item.relative_path,
        payload = payload.unwrap_or("-"),
        "enqueue op of a new item"
    );
    let item = item.clone();
    let payload = payload.map(str::to_owned);
    conn.call(move |c| {
        let tx = c.transaction()?;
        let id = insert_row(&tx, &item)?;
        ops::insert(&tx, id, op, payload.as_deref(), now)?;
        tx.commit()?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

fn insert_row(conn: &rusqlite::Connection, item: &NewSyncItem) -> rusqlite::Result<ItemId> {
    conn.execute(
        "INSERT INTO sync_item
            (mapping_id, relative_path, kind, remote_id, size, md5, local_inode,
             last_synced_at, state)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            item.mapping_id.0,
            item.relative_path,
            item.kind.as_sql(),
            item.remote_id,
            item.size,
            item.md5,
            item.local_inode,
            item.last_synced_at,
            item.state.as_sql(),
        ],
    )?;
    Ok(ItemId(conn.last_insert_rowid()))
}

/// Look up an item by (mapping, relative path) — the unique index.
pub async fn get_by_relative_path(
    conn: &Connection,
    mapping_id: MappingId,
    relative_path: &str,
) -> Result<Option<SyncItem>> {
    let relative_path = relative_path.to_owned();
    conn.call(move |c| {
        let res = c.query_row(
            "SELECT id, mapping_id, relative_path, kind, remote_id, size, md5, local_inode,
                    last_synced_at, state, trashed_at
             FROM sync_item WHERE mapping_id = ?1 AND relative_path = ?2",
            params![mapping_id.0, relative_path],
            row_to_item,
        );
        match res {
            Ok(item) => Ok(Some(item)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    })
    .await
    .map_err(Into::into)
}

/// Fetch a single item by primary key.
pub async fn get_by_id(conn: &Connection, id: ItemId) -> Result<Option<SyncItem>> {
    conn.call(move |c| {
        let res = c.query_row(
            "SELECT id, mapping_id, relative_path, kind, remote_id, size, md5, \
                    local_inode, last_synced_at, state, trashed_at \
             FROM sync_item WHERE id = ?1",
            params![id.0],
            row_to_item,
        );
        match res {
            Ok(i) => Ok(Some(i)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    })
    .await
    .map_err(Into::into)
}

/// Look up a sync item by its Drive `remote_id`.
pub async fn get_by_remote_id(conn: &Connection, remote_id: &str) -> Result<Option<SyncItem>> {
    let remote_id = remote_id.to_owned();
    conn.call(move |c| {
        let res = c.query_row(
            "SELECT id, mapping_id, relative_path, kind, remote_id, size, md5, \
                    local_inode, last_synced_at, state, trashed_at \
             FROM sync_item WHERE remote_id = ?1",
            params![remote_id],
            row_to_item,
        );
        match res {
            Ok(i) => Ok(Some(i)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    })
    .await
    .map_err(Into::into)
}

/// Update the Drive `remote_id` (set after a successful first-upload).
pub async fn set_remote_id(conn: &Connection, id: ItemId, remote_id: &str) -> Result<()> {
    let remote_id = remote_id.to_owned();
    conn.call(move |c| {
        c.execute(
            "UPDATE sync_item SET remote_id = ?1 WHERE id = ?2",
            params![remote_id, id.0],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Rewrite a sync item's `relative_path`, and that of an open conflict it is part of.
pub async fn set_relative_path(conn: &Connection, id: ItemId, new_path: &str) -> Result<()> {
    let new_path = new_path.to_owned();
    conn.call(move |c| {
        let tx = c.transaction()?;
        // A row may already live at the destination — a file renamed/moved onto
        // an existing tracked path (e.g. an editor's atomic save: write temp,
        // rename over the target). Renaming onto it would trip the unique index
        // on (mapping_id, relative_path) and wedge the op. The moved row wins;
        // drop the stale occupant first so the move converges. (Mirrors the
        // collision dedup in `rename_subtree`.)
        tx.execute(
            "DELETE FROM sync_item \
             WHERE id != ?1 AND mapping_id = (SELECT mapping_id FROM sync_item WHERE id = ?1) \
               AND relative_path = ?2",
            params![id.0, new_path],
        )?;
        let moved: Option<(i64, String)> = tx
            .query_row(
                "SELECT mapping_id, relative_path FROM sync_item WHERE id = ?1",
                [id.0],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((mapping_id, old_path)) = moved {
            conflicts::follow(&tx, MappingId(mapping_id), &old_path, &new_path)?;
        }
        tx.execute(
            "UPDATE sync_item SET relative_path = ?1 WHERE id = ?2",
            params![new_path, id.0],
        )?;
        tx.commit()?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Rewrite the `relative_path` of a file, or of a directory **and all its descendants**, in a
/// single transaction, replacing the leading `old_prefix` with `new_prefix`.
///
/// Used when it is renamed or moved on Drive: the filesystem `mv` relocates the
/// whole subtree at once and emits no per-descendant events, so the daemon rewrites the
/// rows itself (see [`crate::state::renames`] for the local renames). Each item keeps its
/// `remote_id` — no re-upload. The open conflicts follow.
///
/// A row may already be at a new path:
///
/// - the same Drive item, or one still to be written: under a Drive eventual-consistency
///   cascade (#19) a child can be imported at the *new* path before its folder is renamed.
///   It wins, and the moving row is dropped;
/// - a tombstone only holds the path for its own file, and gives way;
/// - a folder gives way to a moving one: they are a single one on disk. If it was to be
///   deleted, what else it contains still is;
/// - anything else is another file, and an error: nothing is changed.
pub async fn rename_subtree(
    conn: &Connection,
    mapping_id: MappingId,
    old_prefix: &str,
    new_prefix: &str,
) -> Result<()> {
    let old = old_prefix.to_owned();
    let new = new_prefix.to_owned();
    let taken = conn
        .call(move |c| {
            let tx = c.transaction()?;
            for row in renames::subtree(&tx, mapping_id, &old)? {
                let path = format!("{new}{}", &row.relative_path[old.len()..]);
                let there = renames::item_at(&tx, mapping_id, &path)?.filter(|t| t.id != row.id);
                if let Some(there) = there {
                    let are_folders = row.kind == ItemKind::Dir && there.kind == ItemKind::Dir;
                    if there.trashed_at.is_some() {
                        renames::delete(&tx, &there)?;
                    } else if row.trashed_at.is_some()
                        || clashes::is_already_there(&tx, &row, &there)?
                    {
                        renames::delete(&tx, &row)?;
                        continue;
                    } else if are_folders {
                        ops::delete_local_all_but(&tx, &there, row.id)?;
                        renames::delete(&tx, &there)?;
                    } else {
                        return Ok(Some(path));
                    }
                }
                renames::set_path(&tx, &row, &path)?;
            }
            conflicts::follow(&tx, mapping_id, &old, &new)?;
            tx.commit()?;
            Ok(None)
        })
        .await?;
    match taken {
        None => Ok(()),
        Some(path) => Err(Error::Mapping(format!("another item is at {path}"))),
    }
}

/// Settle the rows of a folder whose local copy is gone, and of everything below
/// it, in a single transaction: the filesystem reports nothing for the children of
/// a folder moved away, and a row left behind would later be taken for a local
/// deletion.
///
/// With `trashed_at` set, files known to Drive become tombstones, so that a restore
/// re-links them; everything else is dropped. Conflicts below the folder are closed:
/// neither copy is there any more.
pub async fn settle_deleted_subtree(
    conn: &Connection,
    mapping_id: MappingId,
    folder: &str,
    trashed_at: Option<i64>,
) -> Result<()> {
    let folder = folder.to_owned();
    conn.call(move |c| {
        let tx = c.transaction()?;
        let below = format!("{folder}/");
        tx.execute(
            "DELETE FROM conflict_record WHERE sync_item_id IN
                (SELECT id FROM sync_item
                 WHERE mapping_id = ?1 AND substr(relative_path, 1, length(?2)) = ?2)",
            params![mapping_id.0, below],
        )?;
        if let Some(at) = trashed_at {
            tx.execute(
                "UPDATE sync_item SET trashed_at = ?1
                 WHERE mapping_id = ?2 AND substr(relative_path, 1, length(?3)) = ?3
                   AND kind = 'file' AND remote_id IS NOT NULL AND trashed_at IS NULL",
                params![at, mapping_id.0, below],
            )?;
        }
        tx.execute(
            "DELETE FROM sync_item
             WHERE mapping_id = ?1
               AND (relative_path = ?2 OR substr(relative_path, 1, length(?3)) = ?3)
               AND NOT (?4 AND trashed_at IS NOT NULL)",
            params![mapping_id.0, folder, below, trashed_at.is_some()],
        )?;
        tx.commit()?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Escape `%`, `_` and `\` for use inside a SQL `LIKE` pattern with `ESCAPE '\'`.
fn escape_like(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

/// Update the (size, md5) fingerprint and `last_synced_at` for an item.
pub async fn update_fingerprint(
    conn: &Connection,
    id: ItemId,
    size: Option<i64>,
    md5: Option<&str>,
    last_synced_at: i64,
) -> Result<()> {
    let md5 = md5.map(str::to_owned);
    conn.call(move |c| {
        c.execute(
            "UPDATE sync_item
             SET size = ?1, md5 = ?2, last_synced_at = ?3
             WHERE id = ?4",
            params![size, md5, last_synced_at, id.0],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Update the lifecycle state of an item.
pub async fn set_state(conn: &Connection, id: ItemId, state: ItemState) -> Result<()> {
    conn.call(move |c| {
        c.execute(
            "UPDATE sync_item SET state = ?1 WHERE id = ?2",
            params![state.as_sql(), id.0],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Promote an item to `synced` after a successful transfer, but only from a
/// `pending_*` state: a `conflict` or `skipped` row is owned by another flow and
/// must not be silently cleared.
pub async fn mark_synced_if_pending(conn: &Connection, id: ItemId) -> Result<()> {
    conn.call(move |c| {
        c.execute(
            "UPDATE sync_item SET state = 'synced'
             WHERE id = ?1 AND state IN ('pending_local', 'pending_remote')",
            params![id.0],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Delete an item by id. Cascades into `pending_operation` and `conflict_record`.
pub async fn delete(conn: &Connection, id: ItemId) -> Result<()> {
    conn.call(move |c| {
        c.execute("DELETE FROM sync_item WHERE id = ?1", params![id.0])?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Mark an item as a tombstone: its local copy was removed because the file was
/// trashed on Drive, but the row (and its `remote_id`) is kept so a later restore
/// re-links to the original path. `trashed_at` is the Unix epoch second of the
/// trash, consumed by [`gc_tombstones`].
pub async fn mark_trashed(conn: &Connection, id: ItemId, trashed_at: i64) -> Result<()> {
    conn.call(move |c| {
        c.execute(
            "UPDATE sync_item SET trashed_at = ?1 WHERE id = ?2",
            params![trashed_at, id.0],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Clear an item's tombstone (a trashed file was restored on Drive), leaving it in `state`.
pub async fn revive(conn: &Connection, id: ItemId, state: ItemState) -> Result<()> {
    conn.call(move |c| {
        c.execute(
            "UPDATE sync_item SET trashed_at = NULL, state = ?1 WHERE id = ?2",
            params![state.as_sql(), id.0],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Cut an item loose from its remote file: clears the `remote_id`, the synced
/// fingerprint and the tombstone, so the next upload creates a new remote file.
pub async fn detach_remote(conn: &Connection, id: ItemId) -> Result<()> {
    conn.call(move |c| {
        c.execute(
            "UPDATE sync_item \
             SET remote_id = NULL, size = NULL, md5 = NULL, trashed_at = NULL \
             WHERE id = ?1",
            params![id.0],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Permanently delete tombstones trashed strictly before `cutoff` (a Unix epoch
/// second). Returns the number of rows reclaimed. Never touched: live items
/// (`trashed_at IS NULL`), and those still to be deleted on Drive.
pub async fn gc_tombstones(conn: &Connection, cutoff: i64) -> Result<usize> {
    conn.call(move |c| {
        let n = c.execute(
            "DELETE FROM sync_item WHERE trashed_at IS NOT NULL AND trashed_at < ?1
               AND id NOT IN (SELECT sync_item_id FROM pending_operation
                              WHERE op = 'delete_remote')",
            params![cutoff],
        )?;
        Ok(n)
    })
    .await
    .map_err(Into::into)
}

/// Materialise every item belonging to a mapping. Allocates a `Vec`; this is fine for
/// the MVP's scale ceiling of ≤ 50 000 items.
pub async fn list_for_mapping(conn: &Connection, mapping_id: MappingId) -> Result<Vec<SyncItem>> {
    conn.call(move |c| {
        let mut stmt = c.prepare(
            "SELECT id, mapping_id, relative_path, kind, remote_id, size, md5, local_inode,
                    last_synced_at, state, trashed_at
             FROM sync_item WHERE mapping_id = ?1
             ORDER BY relative_path",
        )?;
        let rows = stmt.query_map(params![mapping_id.0], row_to_item)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    })
    .await
    .map_err(Into::into)
}

/// Immediate tracked children of the directory at `dir_rel` (POSIX path; `""`
/// means the mapped root): every live `sync_item` whose `relative_path` is
/// exactly `dir_rel/<name>` with no further `/`. Returns `(child_name, state)`.
///
/// Used by the shell overlay's bulk `status-dir` query so a folder of N files
/// costs one round-trip instead of N. The `LIKE` narrows to the subtree (with
/// metacharacters escaped); the exact one-level match is finished in Rust.
pub async fn list_child_states(
    conn: &Connection,
    mapping_id: MappingId,
    dir_rel: &str,
) -> Result<Vec<(String, ItemState)>> {
    let prefix = if dir_rel.is_empty() {
        String::new()
    } else {
        format!("{dir_rel}/")
    };
    let like = format!("{}%", escape_like(&prefix));
    conn.call(move |c| {
        let mut stmt = c.prepare(
            "SELECT relative_path, state FROM sync_item
             WHERE mapping_id = ?1 AND trashed_at IS NULL
               AND relative_path LIKE ?2 ESCAPE '\\'",
        )?;
        let rows = stmt.query_map(params![mapping_id.0, like], |row| {
            let path: String = row.get(0)?;
            let state = ItemState::from_sql(&row.get::<_, String>(1)?, 1)?;
            Ok((path, state))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (path, state) = row?;
            // Keep only immediate children: the remainder past the prefix has no `/`.
            let Some(rest) = path.strip_prefix(&prefix) else {
                continue;
            };
            if !rest.is_empty() && !rest.contains('/') {
                out.push((rest.to_owned(), state));
            }
        }
        Ok(out)
    })
    .await
    .map_err(Into::into)
}

/// List the live (non-tombstoned) skipped items of a mapping, ordered by path.
///
/// Skipped items are things the daemon deliberately does not sync as opaque bytes —
/// today, native Google Docs represented as local shortcut files (issue #3).
/// `air-drive status` surfaces them so they are visible rather than silently absent.
pub async fn list_skipped(conn: &Connection, mapping_id: MappingId) -> Result<Vec<SyncItem>> {
    conn.call(move |c| {
        let mut stmt = c.prepare(
            "SELECT id, mapping_id, relative_path, kind, remote_id, size, md5, local_inode,
                    last_synced_at, state, trashed_at
             FROM sync_item
             WHERE mapping_id = ?1 AND state = 'skipped' AND trashed_at IS NULL
             ORDER BY relative_path",
        )?;
        let rows = stmt.query_map(params![mapping_id.0], row_to_item)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    })
    .await
    .map_err(Into::into)
}

pub(super) fn row_to_item(row: &rusqlite::Row<'_>) -> rusqlite::Result<SyncItem> {
    let kind_s: String = row.get(3)?;
    let state_s: String = row.get(9)?;
    Ok(SyncItem {
        id: ItemId(row.get(0)?),
        mapping_id: MappingId(row.get(1)?),
        relative_path: row.get(2)?,
        kind: ItemKind::from_sql(&kind_s, 3)?,
        remote_id: row.get(4)?,
        size: row.get(5)?,
        md5: row.get(6)?,
        local_inode: row.get(7)?,
        last_synced_at: row.get(8)?,
        state: ItemState::from_sql(&state_s, 9)?,
        trashed_at: row.get(10)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::Db;
    use crate::state::tests::open_temp;
    use crate::state::{accounts, mapping};

    async fn open_temp_with_mapping() -> (tempfile::TempDir, Db, MappingId) {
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
        (tmp, db, mapping_id)
    }

    fn sample(mapping_id: MappingId, path: &str) -> NewSyncItem {
        NewSyncItem {
            mapping_id,
            relative_path: path.into(),
            kind: ItemKind::File,
            remote_id: Some("r1".into()),
            size: Some(123),
            md5: Some("deadbeef".into()),
            local_inode: Some(42),
            last_synced_at: 1000,
            state: ItemState::Synced,
        }
    }

    #[tokio::test]
    async fn insert_then_get_by_relative_path() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let id = insert(db.connection(), &sample(mapping_id, "a/b.txt"))
            .await
            .unwrap();
        let item = get_by_relative_path(db.connection(), mapping_id, "a/b.txt")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(item.id, id);
        assert_eq!(item.relative_path, "a/b.txt");
        assert_eq!(item.size, Some(123));
        assert_eq!(item.state, ItemState::Synced);
    }

    #[tokio::test]
    async fn rename_subtree_rewrites_dir_and_all_descendants() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let conn = db.connection();
        // A non-trivial subtree under `docs`, plus a sibling that must NOT move.
        for p in [
            "docs",
            "docs/sub",
            "docs/spec.txt",
            "docs/sub/deep.txt",
            "other.txt",
        ] {
            insert(conn, &sample(mapping_id, p)).await.unwrap();
        }

        rename_subtree(conn, mapping_id, "docs", "documents")
            .await
            .unwrap();

        // The whole `docs/...` subtree is rewritten under `documents/...`.
        for p in ["docs", "docs/sub", "docs/spec.txt", "docs/sub/deep.txt"] {
            assert!(
                get_by_relative_path(conn, mapping_id, p)
                    .await
                    .unwrap()
                    .is_none(),
                "{p} should no longer exist"
            );
        }
        for p in [
            "documents",
            "documents/sub",
            "documents/spec.txt",
            "documents/sub/deep.txt",
        ] {
            let it = get_by_relative_path(conn, mapping_id, p)
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("{p} should exist after rename"));
            // remote_id preserved → no re-upload.
            assert_eq!(it.remote_id.as_deref(), Some("r1"));
        }
        // The sibling outside the subtree is untouched.
        assert!(
            get_by_relative_path(conn, mapping_id, "other.txt")
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn mark_trashed_then_revive_roundtrip() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let conn = db.connection();
        let id = insert(conn, &sample(mapping_id, "f.txt")).await.unwrap();
        assert!(
            get_by_id(conn, id)
                .await
                .unwrap()
                .unwrap()
                .trashed_at
                .is_none()
        );
        mark_trashed(conn, id, 1234).await.unwrap();
        assert_eq!(
            get_by_id(conn, id).await.unwrap().unwrap().trashed_at,
            Some(1234)
        );
        revive(conn, id, ItemState::Synced).await.unwrap();
        assert!(
            get_by_id(conn, id)
                .await
                .unwrap()
                .unwrap()
                .trashed_at
                .is_none()
        );
    }

    /// Rows of a folder `d`, and of siblings that must never be touched.
    async fn deleted_subtree(trashed_at: Option<i64>) -> Vec<(String, Option<i64>)> {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let conn = db.connection();
        for (path, kind, remote_id) in [
            ("d", ItemKind::Dir, Some("r")),
            ("d/a.txt", ItemKind::File, Some("r")),
            ("d/new.txt", ItemKind::File, None),
            ("d/sub", ItemKind::Dir, Some("r")),
            ("d/sub/b.txt", ItemKind::File, Some("r")),
            ("D/a.txt", ItemKind::File, Some("r")),
            ("d2/a.txt", ItemKind::File, Some("r")),
            ("d.txt", ItemKind::File, Some("r")),
        ] {
            let row = NewSyncItem {
                kind,
                remote_id: remote_id.map(str::to_owned),
                ..sample(mapping_id, path)
            };
            insert(conn, &row).await.unwrap();
        }
        settle_deleted_subtree(conn, mapping_id, "d", trashed_at)
            .await
            .unwrap();
        let mut rows: Vec<_> = list_for_mapping(conn, mapping_id)
            .await
            .unwrap()
            .into_iter()
            .map(|i| (i.relative_path, i.trashed_at))
            .collect();
        rows.sort();
        rows
    }

    #[tokio::test]
    async fn settle_deleted_subtree_keeps_tombstones_for_a_trashed_folder() {
        let expected = [
            ("D/a.txt", None),
            ("d.txt", None),
            ("d/a.txt", Some(7)),
            ("d/sub/b.txt", Some(7)),
            ("d2/a.txt", None),
        ];
        assert_eq!(
            deleted_subtree(Some(7)).await,
            expected.map(|(p, t)| (p.to_owned(), t))
        );
    }

    #[tokio::test]
    async fn settle_deleted_subtree_drops_everything_for_a_deleted_folder() {
        let expected = [("D/a.txt", None), ("d.txt", None), ("d2/a.txt", None)];
        assert_eq!(
            deleted_subtree(None).await,
            expected.map(|(p, t)| (p.to_owned(), t))
        );
    }

    #[tokio::test]
    async fn settle_deleted_subtree_closes_the_conflicts_below() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let conn = db.connection();
        for path in ["d/a.txt", "other.txt"] {
            let id = insert(conn, &sample(mapping_id, path)).await.unwrap();
            conflicts::insert(conn, id, path, "copy", 1).await.unwrap();
        }
        settle_deleted_subtree(conn, mapping_id, "d", Some(7))
            .await
            .unwrap();
        let open = conflicts::list_unresolved(conn).await.unwrap();
        let paths: Vec<_> = open.iter().map(|c| &c.original_relative_path).collect();
        assert_eq!(paths, ["other.txt"]);
    }

    #[tokio::test]
    async fn a_conflict_follows_the_rows() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let conn = db.connection();
        let id = insert(conn, &sample(mapping_id, "d/a")).await.unwrap();
        conflicts::insert(conn, id, "d/a", "d/copy", 1)
            .await
            .unwrap();
        rename_subtree(conn, mapping_id, "d", "e").await.unwrap();
        set_relative_path(conn, id, "b").await.unwrap();
        let open = conflicts::list_unresolved(conn).await.unwrap();
        assert_eq!(open[0].original_relative_path, "b");
        assert_eq!(open[0].conflict_relative_path, "e/copy");
    }

    #[tokio::test]
    async fn gc_tombstones_reclaims_only_old_ones() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let conn = db.connection();
        let live = insert(conn, &sample(mapping_id, "live.txt")).await.unwrap();
        let old = insert(conn, &sample(mapping_id, "old.txt")).await.unwrap();
        let recent = insert(conn, &sample(mapping_id, "recent.txt"))
            .await
            .unwrap();
        let waiting = insert(conn, &sample(mapping_id, "waiting.txt"))
            .await
            .unwrap();
        for (id, at) in [(old, 1000), (waiting, 1000), (recent, 5000)] {
            mark_trashed(conn, id, at).await.unwrap();
        }
        let deletion = crate::state::ops::Operation::DeleteRemote;
        crate::state::ops::enqueue(conn, waiting, deletion, None, 1000)
            .await
            .unwrap();

        // cutoff 3000: reclaims the old tombstone (1000), keeps the recent (5000)
        // and never touches the live row.
        let reclaimed = gc_tombstones(conn, 3000).await.unwrap();
        assert_eq!(reclaimed, 1);
        assert!(get_by_id(conn, live).await.unwrap().is_some());
        assert!(get_by_id(conn, old).await.unwrap().is_none());
        assert!(get_by_id(conn, recent).await.unwrap().is_some());
        assert!(get_by_id(conn, waiting).await.unwrap().is_some());
    }

    /// The rows, by Drive id, after renaming the folder `old` onto `new`, which has a file
    /// and a folder of the same names in it. `None` when it is refused.
    async fn rename_onto_a_folder(set_there: &str) -> Option<Vec<(String, String)>> {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let conn = db.connection();
        for (path, id, kind) in [
            ("old", "old", ItemKind::Dir),
            ("old/a", "a", ItemKind::File),
            ("old/k", "k", ItemKind::Dir),
            ("new", "new", ItemKind::Dir),
            ("new/a", "a there", ItemKind::File),
            ("new/k", "k there", ItemKind::Dir),
            ("new/k/z", "z", ItemKind::File),
        ] {
            let row = NewSyncItem {
                remote_id: Some(id.to_owned()),
                kind,
                ..sample(mapping_id, path)
            };
            insert(conn, &row).await.unwrap();
        }
        let sql = format!("UPDATE sync_item SET {set_there} WHERE remote_id = 'a there'");
        conn.call(move |c| Ok(c.execute(&sql, [])?)).await.unwrap();
        let rows = async || -> Vec<(String, String)> {
            let rows = list_for_mapping(conn, mapping_id).await.unwrap();
            let pair = |i: SyncItem| (i.remote_id.unwrap(), i.relative_path);
            rows.into_iter().map(pair).collect()
        };
        let before = rows().await;
        let renamed = rename_subtree(conn, mapping_id, "old", "new").await;
        let after = rows().await;
        if renamed.is_err() {
            assert_eq!(after, before);
            return None;
        }
        Some(after)
    }

    #[tokio::test]
    async fn rename_subtree_drops_a_row_only_for_what_stands_for_it() {
        let merged = |a: &str| {
            pairs(&[
                ("old", "new"),
                (a, "new/a"),
                ("k", "new/k"),
                ("z", "new/k/z"),
            ])
        };
        for (set_there, expected) in [
            ("trashed_at = 1", Some(merged("a"))),
            ("state = 'pending_local'", Some(merged("a there"))),
            ("remote_id = 'a'", Some(merged("a"))),
            ("size = 2", None),
        ] {
            assert_eq!(
                rename_onto_a_folder(set_there).await,
                expected,
                "{set_there}"
            );
        }
    }

    /// `e` was trashed on Drive, once `e/k` was moved out of it under its name.
    #[tokio::test]
    async fn a_folder_that_takes_the_place_of_its_parent_leaves_the_rest_to_be_deleted() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let conn = db.connection();
        for (path, kind, remote_id) in [
            ("e", ItemKind::Dir, Some("e")),
            ("e/new", ItemKind::File, None),
            ("e/old", ItemKind::File, Some("old")),
            ("e/moved", ItemKind::File, Some("moved")),
            ("e/k", ItemKind::Dir, Some("k")),
            ("e/k/s", ItemKind::Dir, Some("k/s")),
            ("e/k/x", ItemKind::File, Some("k/x")),
            ("e/s", ItemKind::Dir, Some("s")),
            ("e/s/deep", ItemKind::File, Some("s/deep")),
            ("e2", ItemKind::File, Some("e2")),
        ] {
            let row = NewSyncItem {
                kind,
                remote_id: remote_id.map(str::to_owned),
                ..sample(mapping_id, path)
            };
            insert(conn, &row).await.unwrap();
        }
        let e = get_by_relative_path(conn, mapping_id, "e").await.unwrap();
        let payload = Some(r#"{"tombstone":true}"#);
        let deletion = ops::enqueue(conn, e.unwrap().id, ops::Operation::DeleteLocal, payload, 1);
        ops::mark_attempt(conn, deletion.await.unwrap(), None, 7)
            .await
            .unwrap();
        let moved = get_by_relative_path(conn, mapping_id, "e/moved")
            .await
            .unwrap();
        ops::enqueue(
            conn,
            moved.unwrap().id,
            ops::Operation::RenameLocal,
            None,
            1,
        )
        .await
        .unwrap();
        rename_subtree(conn, mapping_id, "e/k", "e").await.unwrap();

        let deletions = conn.call(|c| {
            let sql =
                "SELECT i.relative_path || ' ' || o.attempts || ' ' || o.next_attempt_at || ' '
                              || o.payload
                       FROM pending_operation o JOIN sync_item i ON i.id = o.sync_item_id
                       WHERE o.op = 'delete_local' ORDER BY 1";
            Ok(c.prepare(sql)?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<String>>>()?)
        });
        assert_eq!(
            deletions.await.unwrap(),
            [
                r#"e/new 1 7 {"tombstone":false}"#,
                r#"e/old 1 7 {"tombstone":true}"#,
                r#"e/s/deep 1 7 {"tombstone":true}"#,
            ]
        );
        let e = get_by_relative_path(conn, mapping_id, "e").await.unwrap();
        assert_eq!(e.unwrap().remote_id.as_deref(), Some("k"));
    }

    /// The path of each row, by Drive id, after renaming `from`. Each path is its own id.
    async fn paths_after_renaming(from: &str, to: &str, paths: &[&str]) -> Vec<(String, String)> {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let conn = db.connection();
        for path in paths {
            let row = NewSyncItem {
                remote_id: Some((*path).to_owned()),
                ..sample(mapping_id, path)
            };
            insert(conn, &row).await.unwrap();
        }
        rename_subtree(conn, mapping_id, from, to).await.unwrap();
        let mut rows: Vec<_> = list_for_mapping(conn, mapping_id)
            .await
            .unwrap()
            .into_iter()
            .map(|item| (item.remote_id.unwrap(), item.relative_path))
            .collect();
        rows.sort();
        rows
    }

    fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
        expected
            .iter()
            .map(|(id, path)| ((*id).to_owned(), (*path).to_owned()))
            .collect()
    }

    #[tokio::test]
    async fn rename_subtree_leaves_a_folder_whose_name_differs_by_case() {
        let rows = paths_after_renaming(
            "Docs",
            "Archive",
            &["Docs", "Docs/a.txt", "docs", "docs/a.txt", "docs/b.txt"],
        )
        .await;
        let expected = pairs(&[
            ("Docs", "Archive"),
            ("Docs/a.txt", "Archive/a.txt"),
            ("docs", "docs"),
            ("docs/a.txt", "docs/a.txt"),
            ("docs/b.txt", "docs/b.txt"),
        ]);
        assert_eq!(rows, expected);
    }

    #[tokio::test]
    async fn rename_subtree_takes_wildcards_and_accents_literally() {
        for (from, lookalike) in [("50%", "500 off"), ("a_b", "axb"), ("É_é", "Éxé")] {
            let own = format!("{from}/a.txt");
            let other = format!("{lookalike}/a.txt");
            let rows = paths_after_renaming(from, "new", &[from, &own, lookalike, &other]).await;
            let mut expected = pairs(&[
                (from, "new"),
                (&own, "new/a.txt"),
                (lookalike, lookalike),
                (&other, &other),
            ]);
            expected.sort();
            assert_eq!(rows, expected);
        }
    }

    #[tokio::test]
    async fn rename_subtree_does_not_touch_lookalike_prefix() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let conn = db.connection();
        // `docs2` shares the `docs` text prefix but is NOT a descendant of `docs`.
        for p in ["docs", "docs/a.txt", "docs2", "docs2/b.txt"] {
            insert(conn, &sample(mapping_id, p)).await.unwrap();
        }

        rename_subtree(conn, mapping_id, "docs", "documents")
            .await
            .unwrap();

        assert!(
            get_by_relative_path(conn, mapping_id, "documents/a.txt")
                .await
                .unwrap()
                .is_some()
        );
        // `docs2` and its child must be left alone (prefix is `docs/`, not `docs`).
        assert!(
            get_by_relative_path(conn, mapping_id, "docs2/b.txt")
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn set_relative_path_dedupes_on_destination_collision() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let conn = db.connection();
        // `target.txt` already exists; renaming `src.txt` onto it must converge
        // (drop the stale occupant) rather than trip the unique index.
        let src = insert(conn, &sample(mapping_id, "src.txt")).await.unwrap();
        let _target = insert(conn, &sample(mapping_id, "target.txt"))
            .await
            .unwrap();

        set_relative_path(conn, src, "target.txt").await.unwrap();

        // The moved row now lives at target.txt; exactly one row there; src gone.
        assert!(
            get_by_relative_path(conn, mapping_id, "src.txt")
                .await
                .unwrap()
                .is_none()
        );
        let at_target = get_by_relative_path(conn, mapping_id, "target.txt")
            .await
            .unwrap()
            .expect("a row at target.txt");
        assert_eq!(at_target.id, src, "the moved row must win the collision");
    }

    #[tokio::test]
    async fn rename_subtree_dedupes_on_destination_collision() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let conn = db.connection();
        // Pre-rename rows plus a child already imported at the NEW path — the
        // eventual-consistency cascade of #19: `documents/spec.txt` exists before
        // the `docs -> documents` rename runs.
        for p in ["docs", "docs/spec.txt", "documents/spec.txt"] {
            insert(conn, &sample(mapping_id, p)).await.unwrap();
        }

        // Must converge, not trip the unique (mapping_id, relative_path) index.
        rename_subtree(conn, mapping_id, "docs", "documents")
            .await
            .unwrap();

        // The already-applied target row survives; the stale source rows are gone.
        assert!(
            get_by_relative_path(conn, mapping_id, "documents/spec.txt")
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            get_by_relative_path(conn, mapping_id, "docs/spec.txt")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            get_by_relative_path(conn, mapping_id, "documents")
                .await
                .unwrap()
                .is_some(),
            "the renamed directory row should land at the new prefix"
        );
        assert!(
            get_by_relative_path(conn, mapping_id, "docs")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn duplicate_relative_path_in_same_mapping_is_rejected() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        insert(db.connection(), &sample(mapping_id, "dup"))
            .await
            .unwrap();
        assert!(
            insert(db.connection(), &sample(mapping_id, "dup"))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn update_fingerprint_changes_size_md5() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let id = insert(db.connection(), &sample(mapping_id, "f"))
            .await
            .unwrap();
        update_fingerprint(db.connection(), id, Some(999), Some("cafebabe"), 9999)
            .await
            .unwrap();
        let item = get_by_relative_path(db.connection(), mapping_id, "f")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(item.size, Some(999));
        assert_eq!(item.md5.as_deref(), Some("cafebabe"));
        assert_eq!(item.last_synced_at, 9999);
    }

    #[tokio::test]
    async fn mark_synced_if_pending_only_promotes_pending_rows() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let cases = [
            ("pl", ItemState::PendingLocal, ItemState::Synced),
            ("pr", ItemState::PendingRemote, ItemState::Synced),
            ("c", ItemState::Conflict, ItemState::Conflict),
            ("s", ItemState::Skipped, ItemState::Skipped),
        ];
        for (path, initial, expected) in cases {
            let id = insert(
                db.connection(),
                &NewSyncItem {
                    state: initial,
                    ..sample(mapping_id, path)
                },
            )
            .await
            .unwrap();
            mark_synced_if_pending(db.connection(), id).await.unwrap();
            let item = get_by_id(db.connection(), id).await.unwrap().unwrap();
            assert_eq!(item.state, expected, "{path}");
        }
    }

    #[tokio::test]
    async fn set_state_and_delete() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let id = insert(db.connection(), &sample(mapping_id, "x"))
            .await
            .unwrap();
        set_state(db.connection(), id, ItemState::Conflict)
            .await
            .unwrap();
        let item = get_by_relative_path(db.connection(), mapping_id, "x")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(item.state, ItemState::Conflict);

        delete(db.connection(), id).await.unwrap();
        assert!(
            get_by_relative_path(db.connection(), mapping_id, "x")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn list_skipped_returns_only_live_skipped_items() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        let conn = db.connection();
        // A synced file, a live skipped shortcut, and a tombstoned skipped one.
        insert(conn, &sample(mapping_id, "regular.txt"))
            .await
            .unwrap();
        let shortcut = NewSyncItem {
            state: ItemState::Skipped,
            ..sample(mapping_id, "Notes.gdoc")
        };
        insert(conn, &shortcut).await.unwrap();
        let trashed = NewSyncItem {
            state: ItemState::Skipped,
            ..sample(mapping_id, "Gone.gdoc")
        };
        let trashed_id = insert(conn, &trashed).await.unwrap();
        mark_trashed(conn, trashed_id, 123).await.unwrap();

        let skipped = list_skipped(conn, mapping_id).await.unwrap();
        let paths: Vec<_> = skipped.iter().map(|i| i.relative_path.as_str()).collect();
        assert_eq!(paths, vec!["Notes.gdoc"]);
    }

    #[tokio::test]
    async fn list_for_mapping_orders_by_path() {
        let (_tmp, db, mapping_id) = open_temp_with_mapping().await;
        for p in ["c", "a", "b"] {
            insert(db.connection(), &sample(mapping_id, p))
                .await
                .unwrap();
        }
        let items = list_for_mapping(db.connection(), mapping_id).await.unwrap();
        let paths: Vec<_> = items.iter().map(|i| i.relative_path.as_str()).collect();
        assert_eq!(paths, vec!["a", "b", "c"]);
    }

    #[tokio::test]
    async fn corrupt_enum_value_is_rejected() {
        // Sanity check: bypass the CHECK constraint by writing directly with PRAGMA off
        // is not portable; instead, just verify that from_sql returns a typed error.
        let err = ItemKind::from_sql("xxx", 3).unwrap_err();
        assert!(matches!(err, rusqlite::Error::FromSqlConversionFailure(..)));
        let err = ItemState::from_sql("xxx", 9).unwrap_err();
        assert!(matches!(err, rusqlite::Error::FromSqlConversionFailure(..)));
    }
}
