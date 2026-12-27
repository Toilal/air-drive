//! Local renames on their way to Drive.
//!
//! The rows take their new path as soon as a local rename is seen, in the transaction
//! that queues its [`Operation::RenameRemote`]. While that operation is queued, the item
//! is *waiting*: Drive still has it under its former name, so its row and Drive are
//! matched by Drive id, never by path.

use std::collections::HashSet;

use rusqlite::{OptionalExtension, Transaction, params};
use tokio_rusqlite::Connection;

use crate::engine::staging::PARTIAL_DIR;
use crate::error::Result;
use crate::state::conflicts;
use crate::state::items::{self, ItemId, ItemKind, ItemState, SyncItem, row_to_item};
use crate::state::mapping::MappingId;
use crate::state::ops::{self, Creation, OpId, Operation};

pub(super) const ITEM: &str =
    "SELECT id, mapping_id, relative_path, kind, remote_id, size, md5, local_inode,
                           last_synced_at, state, trashed_at FROM sync_item";

/// A path no synced item can have, for the row of an item that has none any more.
fn path_apart(use_: &str, item: &SyncItem) -> String {
    let name = item.relative_path.rsplit('/').next().unwrap_or_default();
    format!("{PARTIAL_DIR}/{use_}/{}/{name}", item.id.0)
}

/// The path of an item as the user knows it: its name alone when it has no path any more.
pub fn shown_path(relative_path: &str) -> &str {
    match relative_path.strip_prefix(PARTIAL_DIR) {
        Some(rest) if rest.starts_with('/') => rest.rsplit('/').next().unwrap_or(rest),
        _ => relative_path,
    }
}

/// Whether something else was renamed over `item`, whose deletion on Drive is queued.
pub fn is_replaced(item: &SyncItem) -> bool {
    item.relative_path
        .strip_prefix(PARTIAL_DIR)
        .is_some_and(|rest| rest.starts_with("/replaced/"))
}

/// Move the row of an item renamed locally to `to`, with the rows below it and the open
/// conflicts, and queue what tells Drive: a [`Operation::RenameRemote`], or its creation
/// when it is not there. A file is also queued for upload, as its content may have changed
/// around the rename.
///
/// A row already at a new path gives way (see [`make_room`]).
pub async fn follow_local(conn: &Connection, id: ItemId, to: &str, now: i64) -> Result<()> {
    let to = to.to_owned();
    conn.call(move |c| {
        let tx = c.transaction()?;
        follow(&tx, id, &to, now)?;
        tx.commit()?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

pub(super) fn follow(tx: &Transaction<'_>, id: ItemId, to: &str, now: i64) -> rusqlite::Result<()> {
    let Some(item) = tx
        .query_row(&format!("{ITEM} WHERE id = ?1"), [id.0], row_to_item)
        .optional()?
    else {
        return Ok(());
    };
    conflicts::follow(tx, item.mapping_id, &item.relative_path, to)?;
    if save_over(tx, &item, to, now)? {
        return Ok(());
    }
    // The local rename wins over those made on Drive that have not run.
    drop_queued(tx, id, Operation::RenameLocal)?;
    // Queued before the deletion of what is replaced, which may be the folder it was in.
    if item.remote_id.is_some() && item.trashed_at.is_none() {
        // The first one keeps its rank, which the deletions of folders go by, and may be
        // running with the former path. The new one brings the last path.
        tx.execute(
            "DELETE FROM pending_operation
             WHERE sync_item_id = ?1 AND op = ?2 AND id > (
                SELECT MIN(id) FROM pending_operation WHERE sync_item_id = ?1 AND op = ?2)",
            params![id.0, Operation::RenameRemote.as_sql()],
        )?;
        ops::insert(tx, id, Operation::RenameRemote, None, now)?;
    } else if item.kind == ItemKind::Dir {
        ops::insert(tx, id, Operation::CreateDirRemote, None, now)?;
    }

    let from = &item.relative_path;
    let moved = subtree(tx, item.mapping_id, from)?;
    // The former and the new paths overlap when a folder moves into its former self.
    for row in &moved {
        set_path(tx, row, &path_apart("moving", row))?;
    }
    for row in &moved {
        let path = format!("{to}{}", &row.relative_path[from.len()..]);
        if make_room(tx, row, &path, row.id == id, now)? {
            set_path(tx, row, &path)?;
        } else {
            delete(tx, row)?;
        }
    }

    if item.kind == ItemKind::File && item.state != ItemState::Skipped {
        ops::insert(tx, id, Operation::Upload, None, now)?;
    }
    Ok(())
}

/// Many programs save a file by writing a new one, then renaming it over the first. Unless
/// the new one is on Drive already, its content goes to the Drive file it replaces, which
/// keeps its id. `false` when `item` renamed to `path` is something else.
fn save_over(
    tx: &Transaction<'_>,
    item: &SyncItem,
    path: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    let is_file = |i: &SyncItem| i.kind == ItemKind::File && i.trashed_at.is_none();
    if !is_file(item) || item.remote_id.is_some() {
        return Ok(false);
    }
    let Some(saved) = item_at(tx, item.mapping_id, path)?.filter(|there| {
        is_file(there) && !there.is_import_pending() && there.state != ItemState::Skipped
    }) else {
        return Ok(false);
    };
    if saved.remote_id.is_none() && ops::creation_in(tx, saved.id)?.is_none() {
        return Ok(false);
    }
    // Its first upload may be running.
    replace(tx, item, now)?;
    tx.execute(
        "DELETE FROM pending_operation WHERE sync_item_id = ?1 AND op = ?2",
        params![saved.id.0, Operation::DeleteRemote.as_sql()],
    )?;
    ops::insert(tx, saved.id, Operation::Upload, None, now)?;
    Ok(true)
}

/// Clear `path` for the row of `moved`. `false` when the row there stays instead:
///
/// - a file just imported from Drive keeps its row when a folder is renamed onto its own;
/// - a tombstone only holds a path nothing else wants;
/// - anything else was replaced on disk: it is deleted on Drive, by its id, and its
///   queued upload goes to the moved file.
fn make_room(
    tx: &Transaction<'_>,
    moved: &SyncItem,
    path: &str,
    is_renamed_item: bool,
    now: i64,
) -> rusqlite::Result<bool> {
    let Some(there) = item_at(tx, moved.mapping_id, path)? else {
        return Ok(true);
    };
    if there.trashed_at.is_some() {
        delete(tx, &there)?;
        return Ok(true);
    }
    let same_file = there.remote_id.is_some() && there.remote_id == moved.remote_id;
    let stays = moved.trashed_at.is_some() || there.is_import_pending() || same_file;
    if stays && !is_renamed_item {
        return Ok(false);
    }
    if there.is_import_pending() || same_file {
        delete(tx, &there)?;
        return Ok(true);
    }
    if moved.kind == ItemKind::File && has_op(tx, &there, Operation::Upload)? {
        ops::insert(tx, moved.id, Operation::Upload, None, now)?;
    }
    replace(tx, &there, now)?;
    Ok(true)
}

/// Set the row of a replaced item apart, until its deletion has reached Drive. It is
/// marked as trashed, since nothing is left of it on disk. What a folder contained leaves
/// Drive with it, but what waits to be moved into it there is deleted by itself.
pub(super) fn replace(tx: &Transaction<'_>, item: &SyncItem, now: i64) -> rusqlite::Result<()> {
    if item.kind == ItemKind::Dir && item.remote_id.is_some() {
        let (inside, elsewhere) = by_place(tx, item)?;
        for row in elsewhere {
            replace(tx, &row, now)?;
        }
        for row in subtree(tx, item.mapping_id, &item.relative_path)? {
            if row.id != item.id && ops::creation_in(tx, row.id)?.is_some() {
                replace(tx, &row, now)?;
            }
        }
        let mut imported: Vec<String> = Vec::new();
        for row in inside {
            if row.id == item.id {
                continue;
            }
            if !row.is_import_pending() {
                delete(tx, &row)?;
            } else if !imported.iter().any(|dir| is_below(&row, dir)) {
                // New on Drive in the folder that is to be deleted there: it goes to the
                // one that took its place first.
                ops::insert(tx, row.id, Operation::RenameRemote, None, now)?;
                imported.push(row.relative_path);
            }
        }
    }
    set_path(tx, item, &path_apart("replaced", item))?;
    tx.execute(
        "UPDATE sync_item SET trashed_at = ?1 WHERE id = ?2",
        params![now, item.id.0],
    )?;
    // What an upload without an answer may have created is to be deleted too.
    let payload = ops::creation_in(tx, item.id)?.map(|creation| {
        ops::encode_payload(&ops::UploadPayload {
            creates: Some(creation),
            ..Default::default()
        })
    });
    tx.execute(
        "DELETE FROM pending_operation WHERE sync_item_id = ?1",
        [item.id.0],
    )?;
    ops::insert(
        tx,
        item.id,
        Operation::DeleteRemote,
        payload.as_deref(),
        now,
    )?;
    Ok(())
}

pub(super) fn item_at(
    tx: &Transaction<'_>,
    mapping_id: MappingId,
    path: &str,
) -> rusqlite::Result<Option<SyncItem>> {
    tx.query_row(
        &format!("{ITEM} WHERE mapping_id = ?1 AND relative_path = ?2"),
        params![mapping_id.0, path],
        row_to_item,
    )
    .optional()
}

/// The row at `path` and those below it, parents first.
pub(super) fn subtree(
    tx: &Transaction<'_>,
    mapping_id: MappingId,
    path: &str,
) -> rusqlite::Result<Vec<SyncItem>> {
    tx.prepare(&format!(
        "{ITEM} WHERE mapping_id = ?1
                  AND (relative_path = ?2 OR substr(relative_path, 1, length(?3)) = ?3)
         ORDER BY relative_path"
    ))?
    .query_map(params![mapping_id.0, path, format!("{path}/")], row_to_item)?
    .collect()
}

/// The items at or below `path` whose deletion on Drive is queued.
pub async fn with_queued_deletion(
    conn: &Connection,
    mapping_id: MappingId,
    path: &str,
) -> Result<Vec<SyncItem>> {
    let path = path.to_owned();
    conn.call(move |c| {
        let below = format!("{path}/");
        let deletion = Operation::DeleteRemote.as_sql();
        Ok(c.prepare(&format!(
            "{ITEM} WHERE mapping_id = ?1
                      AND id IN (SELECT sync_item_id FROM pending_operation WHERE op = ?2)
                      AND (relative_path = ?3 OR substr(relative_path, 1, length(?4)) = ?4)"
        ))?
        .query_map(params![mapping_id.0, deletion, path, below], row_to_item)?
        .collect::<rusqlite::Result<_>>()?)
    })
    .await
    .map_err(Into::into)
}

pub(super) fn is_below(row: &SyncItem, folder: &str) -> bool {
    row.relative_path
        .strip_prefix(folder)
        .is_some_and(|rest| rest.starts_with('/'))
}

/// The rows on Drive at or below `folder`: those Drive has in it, and the topmost of those
/// it has elsewhere, as they wait to be moved there.
fn by_place(
    tx: &Transaction<'_>,
    folder: &SyncItem,
) -> rusqlite::Result<(Vec<SyncItem>, Vec<SyncItem>)> {
    let (mut inside, mut elsewhere) = (Vec::new(), Vec::<SyncItem>::new());
    for row in subtree(tx, folder.mapping_id, &folder.relative_path)? {
        if row.remote_id.is_none() || elsewhere.iter().any(|e| is_below(&row, &e.relative_path)) {
            continue;
        }
        if row.id != folder.id && has_op(tx, &row, Operation::RenameRemote)? {
            elsewhere.push(row);
        } else {
            inside.push(row);
        }
    }
    Ok((inside, elsewhere))
}

pub(super) fn set_path(tx: &Transaction<'_>, item: &SyncItem, path: &str) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE sync_item SET relative_path = ?1 WHERE id = ?2",
        params![path, item.id.0],
    )?;
    Ok(())
}

pub(super) fn drop_queued(tx: &Transaction<'_>, id: ItemId, op: Operation) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM pending_operation WHERE sync_item_id = ?1 AND op = ?2",
        params![id.0, op.as_sql()],
    )?;
    Ok(())
}

pub(super) fn delete(tx: &Transaction<'_>, item: &SyncItem) -> rusqlite::Result<()> {
    tx.execute("DELETE FROM sync_item WHERE id = ?1", [item.id.0])?;
    Ok(())
}

pub(super) fn has_op(
    tx: &Transaction<'_>,
    item: &SyncItem,
    op: Operation,
) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM pending_operation WHERE sync_item_id = ?1 AND op = ?2)",
        params![item.id.0, op.as_sql()],
        |r| r.get(0),
    )
}

/// The item and, for a folder, the rows of what Drive has in it: what leaves with it.
pub async fn on_drive_in(conn: &Connection, id: ItemId) -> Result<Vec<ItemId>> {
    conn.call(move |c| {
        let tx = c.transaction()?;
        let item = tx
            .query_row(&format!("{ITEM} WHERE id = ?1"), [id.0], row_to_item)
            .optional()?;
        let inside = match item {
            Some(item) => by_place(&tx, &item)?.0,
            None => Vec::new(),
        };
        Ok(inside.into_iter().map(|row| row.id).collect())
    })
    .await
    .map_err(Into::into)
}

/// The path of a file below `folder` that waits to be downloaded, given up or not: Drive has
/// a version of it that was never on disk.
pub async fn download_below(
    conn: &Connection,
    mapping_id: MappingId,
    folder: &str,
) -> Result<Option<String>> {
    let below = format!("{folder}/");
    conn.call(move |c| {
        Ok(c.query_row(
            "SELECT i.relative_path
             FROM pending_operation o JOIN sync_item i ON i.id = o.sync_item_id
             WHERE o.op = ?1 AND i.mapping_id = ?2 AND i.trashed_at IS NULL
               AND substr(i.relative_path, 1, length(?3)) = ?3
             ORDER BY i.relative_path LIMIT 1",
            params![Operation::Download.as_sql(), mapping_id.0, below],
            |r| r.get(0),
        )
        .optional()?)
    })
    .await
    .map_err(Into::into)
}

/// Cancel the deletion on Drive of what is at `path` and of the folders above, for something
/// to go there. What else they contained and is not `on_disk` any more is deleted by itself
/// instead. `false` when none of them is being deleted.
pub async fn bring_back(
    conn: &Connection,
    mapping_id: MappingId,
    path: &str,
    on_disk: impl Fn(&str) -> bool + Send + 'static,
    now: i64,
) -> Result<bool> {
    let path = path.to_owned();
    conn.call(move |c| {
        let tx = c.transaction()?;
        let mut deleted = None;
        let above = path.match_indices('/').map(|(end, _)| &path[..end]);
        for path in above.chain([path.as_str()]) {
            if let Some(item) = item_at(&tx, mapping_id, path)?
                && has_op(&tx, &item, Operation::DeleteRemote)?
            {
                deleted = Some(item);
                break;
            }
        }
        let Some(deleted) = deleted else {
            return Ok(false);
        };
        for row in subtree(&tx, mapping_id, &deleted.relative_path)? {
            if format!("{path}/").starts_with(&format!("{}/", row.relative_path)) {
                tx.execute(
                    "DELETE FROM pending_operation WHERE sync_item_id = ?1 AND op = ?2",
                    params![row.id.0, Operation::DeleteRemote.as_sql()],
                )?;
            } else if !on_disk(&row.relative_path) {
                drop_or_delete_on_drive(&tx, &row, now)?;
            }
        }
        tx.commit()?;
        Ok(true)
    })
    .await
    .map_err(Into::into)
}

/// Queue the deletion on Drive of an item that is gone from the disk, unless it was not
/// there yet, such as a new Google Doc whose shortcut is still to be written.
fn delete_on_drive(tx: &Transaction<'_>, item: &SyncItem, now: i64) -> rusqlite::Result<()> {
    let was_there = item.trashed_at.is_none()
        && !item.is_import_pending()
        && !has_op(tx, item, Operation::WriteShortcut)?;
    if !was_there {
        return Ok(());
    }
    tx.execute(
        "DELETE FROM pending_operation WHERE sync_item_id = ?1 AND op = ?2 AND attempts >= ?3",
        params![
            item.id.0,
            Operation::DeleteRemote.as_sql(),
            ops::MAX_ATTEMPTS
        ],
    )?;
    if !has_op(tx, item, Operation::DeleteRemote)? {
        ops::insert(tx, item.id, Operation::DeleteRemote, None, now)?;
    }
    Ok(())
}

/// Drop these rows with their operations. Returns their paths, parents first.
pub async fn forget(conn: &Connection, ids: Vec<ItemId>) -> Result<Vec<String>> {
    conn.call(move |c| {
        let tx = c.transaction()?;
        let mut paths = Vec::new();
        for id in ids {
            let path: Option<String> = tx
                .query_row(
                    "DELETE FROM sync_item WHERE id = ?1 RETURNING relative_path",
                    [id.0],
                    |r| r.get(0),
                )
                .optional()?;
            paths.extend(path);
        }
        tx.commit()?;
        paths.sort();
        Ok(paths)
    })
    .await
    .map_err(Into::into)
}

/// The rows below `path` that are not on Drive.
pub async fn never_sent_in(
    conn: &Connection,
    mapping_id: MappingId,
    path: &str,
) -> Result<Vec<SyncItem>> {
    let path = path.to_owned();
    conn.call(move |c| {
        let tx = c.transaction()?;
        let mut rows = subtree(&tx, mapping_id, &path)?;
        rows.retain(|row| row.relative_path != path && row.remote_id.is_none());
        Ok(rows)
    })
    .await
    .map_err(Into::into)
}

/// Drop the row of an item deleted before it was on Drive, with those of what a folder
/// contained. What was moved there from elsewhere on Drive is to be deleted there, and so is
/// a file that an upload may have created. `false` when the item itself is one of them.
pub async fn drop_never_sent(conn: &Connection, id: ItemId, now: i64) -> Result<bool> {
    conn.call(move |c| {
        let tx = c.transaction()?;
        let mut is_dropped = true;
        let item = tx
            .query_row(&format!("{ITEM} WHERE id = ?1"), [id.0], row_to_item)
            .optional()?;
        if let Some(item) = item {
            let (inside, elsewhere) = by_place(&tx, &item)?;
            for row in inside.into_iter().chain(elsewhere) {
                delete_on_drive(&tx, &row, now)?;
            }
            for row in subtree(&tx, item.mapping_id, &item.relative_path)? {
                if row.remote_id.is_none() {
                    drop_or_delete_on_drive(&tx, &row, now)?;
                }
            }
            is_dropped = tx
                .query_row("SELECT 1 FROM sync_item WHERE id = ?1", [id.0], |_| Ok(()))
                .optional()?
                .is_none();
        }
        tx.commit()?;
        Ok(is_dropped)
    })
    .await
    .map_err(Into::into)
}

/// Settle a row that nothing is left of on disk: its item is to be deleted on Drive, or the row
/// is dropped when neither Drive nor an upload without an answer can have put it there.
fn drop_or_delete_on_drive(tx: &Transaction<'_>, row: &SyncItem, now: i64) -> rusqlite::Result<()> {
    if row.remote_id.is_some() || ops::creation_in(tx, row.id)?.is_some() {
        delete_on_drive(tx, row, now)
    } else {
        delete(tx, row)
    }
}

/// [`drop_or_delete_on_drive`], for what a folder deleted on Drive contained.
pub async fn drop_left_behind(conn: &Connection, row: SyncItem, now: i64) -> Result<()> {
    conn.call(move |c| {
        let tx = c.transaction()?;
        drop_or_delete_on_drive(&tx, &row, now)?;
        tx.commit()?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Record the Drive id of an item created there under `sent_path`. A rename seen since
/// is queued, as the item was not on Drive to be renamed.
pub async fn link_remote(
    conn: &Connection,
    id: ItemId,
    remote_id: &str,
    sent_path: &str,
    now: i64,
) -> Result<()> {
    let (remote_id, sent_path) = (remote_id.to_owned(), sent_path.to_owned());
    conn.call(move |c| {
        let tx = c.transaction()?;
        tx.execute(
            "UPDATE sync_item SET remote_id = ?1 WHERE id = ?2",
            params![remote_id, id.0],
        )?;
        let item = tx
            .query_row(&format!("{ITEM} WHERE id = ?1"), [id.0], row_to_item)
            .optional()?;
        if let Some(item) = item
            && item.relative_path != sent_path
            && !is_replaced(&item)
            && !has_op(&tx, &item, Operation::RenameRemote)?
        {
            ops::insert(&tx, id, Operation::RenameRemote, None, now)?;
        }
        tx.commit()?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Link `id` to the Drive file created for it, as Drive has it now (`size`, `md5`). Its base is
/// that content when it is one of those sent, or else the only one that was.
pub async fn link_creation(
    conn: &Connection,
    id: ItemId,
    creation: &Creation,
    size: Option<i64>,
    md5: Option<&str>,
    now: i64,
) -> Result<()> {
    let sent = ops::maybe_sent(conn, id).await?;
    let base = match (md5, sent.as_slice()) {
        (Some(md5), sent) if sent.iter().any(|sent| sent == md5) => Some((size, md5)),
        (_, [only]) => Some((None, only.as_str())),
        _ => None,
    };
    link_remote(conn, id, &creation.id, &creation.path, now).await?;
    if let Some((size, md5)) = base {
        items::update_fingerprint(conn, id, size, Some(md5), now).await?;
        items::mark_synced_if_pending(conn, id).await?;
    }
    Ok(())
}

/// Link the item at `path` to a Drive file which has that name already. `false`, and nothing
/// is done, when either is another item's by now.
pub async fn link_found(
    conn: &Connection,
    id: ItemId,
    remote_id: &str,
    path: &str,
) -> Result<bool> {
    let (remote_id, path) = (remote_id.to_owned(), path.to_owned());
    conn.call(move |c| {
        Ok(c.execute(
            "UPDATE sync_item SET remote_id = ?1
             WHERE id = ?2 AND relative_path = ?3 AND remote_id IS NULL
               AND NOT EXISTS (SELECT 1 FROM sync_item WHERE remote_id = ?1)",
            params![remote_id, id.0, path],
        )? > 0)
    })
    .await
    .map_err(Into::into)
}

/// Keep `item` where it is when `path`, where Drive has it now, is in itself: it was moved
/// on Drive into a folder that was moved into it locally. The local move wins, and the item
/// is put back on Drive first, as neither side can have each folder in the other one.
///
/// `false` when it can move to `path`, or could once a move made on Drive has run.
pub async fn stays_out(conn: &Connection, item: &SyncItem, path: &str, now: i64) -> Result<bool> {
    let (mapping_id, above, path) = (item.mapping_id, item.relative_path.clone(), path.to_owned());
    let is_moved_into_it: bool = conn
        .call(move |c| {
            Ok(c.query_row(
                "SELECT EXISTS (
                    SELECT 1 FROM pending_operation o JOIN sync_item i ON i.id = o.sync_item_id
                    WHERE o.op = ?1 AND i.mapping_id = ?2
                      AND substr(i.relative_path, 1, length(?3) + 1) = ?3 || '/'
                      AND substr(?4, 1, length(i.relative_path) + 1) = i.relative_path || '/')",
                params![Operation::RenameRemote.as_sql(), mapping_id.0, above, path],
                |r| r.get(0),
            )?)
        })
        .await?;
    if is_moved_into_it {
        ops::enqueue(conn, item.id, Operation::RenameRemote, None, now).await?;
    }
    Ok(is_moved_into_it)
}

/// Whether the rename of this very item is waiting.
pub async fn is_waiting(conn: &Connection, id: ItemId) -> Result<bool> {
    ops::is_queued(conn, id, Operation::RenameRemote).await
}

/// Whether the folder at `path`, or one above it, is waiting.
pub async fn is_waiting_at_or_above(
    conn: &Connection,
    mapping_id: MappingId,
    path: &str,
) -> Result<bool> {
    let below = format!("{path}/");
    conn.call(move |c| {
        Ok(c.query_row(
            "SELECT EXISTS (
                SELECT 1 FROM pending_operation o JOIN sync_item i ON i.id = o.sync_item_id
                WHERE o.op = ?1 AND i.mapping_id = ?2
                  AND substr(?3, 1, length(i.relative_path) + 1) = i.relative_path || '/')",
            params![Operation::RenameRemote.as_sql(), mapping_id.0, below],
            |r| r.get(0),
        )?)
    })
    .await
    .map_err(Into::into)
}

/// The Drive ids of the items that Drive still has under a name they lost locally: those
/// waiting to be renamed, and those replaced and waiting to be deleted.
pub async fn misnamed_on_drive(
    conn: &Connection,
    mapping_id: MappingId,
) -> Result<HashSet<String>> {
    conn.call(move |c| {
        Ok(c.prepare(
            "SELECT remote_id FROM sync_item i
             WHERE mapping_id = ?1 AND remote_id IS NOT NULL
               AND (substr(relative_path, 1, length(?2)) = ?2 OR EXISTS (
                    SELECT 1 FROM pending_operation WHERE sync_item_id = i.id AND op = ?3))",
        )?
        .query_map(
            params![
                mapping_id.0,
                format!("{PARTIAL_DIR}/replaced/"),
                Operation::RenameRemote.as_sql()
            ],
            |r| r.get(0),
        )?
        .collect::<rusqlite::Result<_>>()?)
    })
    .await
    .map_err(Into::into)
}

/// The renames queued with their destination by a version that left the row at its former
/// path, oldest first.
pub async fn queued_with_a_path(
    conn: &Connection,
    mapping_id: MappingId,
) -> Result<Vec<(OpId, ItemId, String)>> {
    conn.call(move |c| {
        Ok(c.prepare(
            "SELECT o.id, i.id, json_extract(o.payload, '$.new_relative_path')
             FROM pending_operation o JOIN sync_item i ON i.id = o.sync_item_id
             WHERE i.mapping_id = ?1 AND o.op = ?2
               AND json_extract(o.payload, '$.new_relative_path') IS NOT NULL
             ORDER BY o.id",
        )?
        .query_map(
            params![mapping_id.0, Operation::RenameRemote.as_sql()],
            |r| Ok((OpId(r.get(0)?), ItemId(r.get(1)?), r.get(2)?)),
        )?
        .collect::<rusqlite::Result<_>>()?)
    })
    .await
    .map_err(Into::into)
}

/// Drop the destination held by a queued rename, once its row is there.
pub async fn forget_path(conn: &Connection, op: OpId) -> Result<()> {
    conn.call(move |c| {
        c.execute(
            "UPDATE pending_operation SET payload = NULL WHERE id = ?1",
            [op.0],
        )?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::state::Db;
    use crate::state::items::{self, NewSyncItem};
    use crate::state::tests::open_temp;
    use crate::state::{accounts, mapping};

    pub(in crate::state) struct State {
        _tmp: tempfile::TempDir,
        pub db: Db,
        pub mapping_id: MappingId,
    }

    impl State {
        /// Synced items, each path being its own Drive id: folders end with a `/`.
        pub async fn new(paths: &[&str]) -> Self {
            let (tmp, db) = open_temp().await;
            let conn = db.connection();
            let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
            let mapping_id = mapping::upsert(conn, account, "/home/a", "root", None, None, 1)
                .await
                .unwrap();
            let state = Self {
                _tmp: tmp,
                db,
                mapping_id,
            };
            for path in paths {
                state.add(path, Some(path), ItemState::Synced).await;
            }
            state
        }

        pub async fn add(&self, path: &str, remote_id: Option<&str>, state: ItemState) -> ItemId {
            let kind = match path.ends_with('/') {
                true => ItemKind::Dir,
                false => ItemKind::File,
            };
            let row = NewSyncItem {
                mapping_id: self.mapping_id,
                relative_path: path.trim_end_matches('/').to_owned(),
                kind,
                remote_id: remote_id.map(str::to_owned),
                size: None,
                md5: None,
                local_inode: None,
                last_synced_at: 0,
                state,
            };
            items::insert(self.db.connection(), &row).await.unwrap()
        }

        pub async fn id(&self, path: &str) -> ItemId {
            items::get_by_relative_path(self.db.connection(), self.mapping_id, path)
                .await
                .unwrap()
                .unwrap()
                .id
        }

        pub async fn queue(&self, path: &str, op: Operation) {
            let id = self.id(path).await;
            ops::enqueue(self.db.connection(), id, op, None, 1)
                .await
                .unwrap();
        }

        /// Add a file that an upload without an answer may have created.
        pub async fn add_maybe_created(&self, path: &str) {
            let item = self.add(path, None, ItemState::PendingLocal).await;
            let conn = self.db.connection();
            let upload = ops::enqueue(conn, item, Operation::Upload, None, 1).await;
            let creation = ops::Creation {
                id: format!("id of {path}"),
                path: path.to_owned(),
            };
            let recorded = ops::record_creation(conn, upload.unwrap(), &creation, "v0").await;
            assert!(recorded.unwrap());
        }

        pub async fn rename(&self, from: &str, to: &str) {
            let id = self.id(from).await;
            follow_local(self.db.connection(), id, to, 1).await.unwrap();
        }

        /// `path = Drive id: queued operations`, a replaced item having no path.
        pub async fn rows(&self) -> Vec<String> {
            let rows = items::list_for_mapping(self.db.connection(), self.mapping_id)
                .await
                .unwrap();
            let mut out = Vec::new();
            for row in rows {
                let id = row.id.0;
                let queued: Option<String> = self
                    .db
                    .connection()
                    .call(move |c| {
                        Ok(c.query_row(
                            "SELECT group_concat(op, ' ') FROM
                                (SELECT op FROM pending_operation WHERE sync_item_id = ?1
                                 ORDER BY id)",
                            [id],
                            |r| r.get(0),
                        )?)
                    })
                    .await
                    .unwrap();
                let path = match is_replaced(&row) {
                    true => "(replaced)",
                    false => &row.relative_path,
                };
                assert_eq!(is_replaced(&row), row.trashed_at.is_some());
                out.push(format!(
                    "{path} = {}: {}",
                    row.remote_id.as_deref().unwrap_or("-"),
                    queued.unwrap_or_default()
                ));
            }
            out.sort();
            out
        }
    }

    #[tokio::test]
    async fn the_rows_follow_and_the_first_rename_keeps_its_rank() {
        let s = State::new(&["d/", "d/a", "d/sub/", "d/sub/b", "d2/", "d2/a"]).await;
        s.rename("d", "tmp").await;
        s.queue("d2", Operation::DeleteRemote).await;
        s.rename("tmp", "e").await;
        s.rename("e", "f").await;
        let conn = s.db.connection();
        let deletion = ops::next_due(conn, 1).await.unwrap().unwrap();
        assert_eq!(deletion.op, Operation::RenameRemote);
        assert_eq!(
            s.rows().await,
            [
                "d2 = d2/: delete_remote",
                "d2/a = d2/a: ",
                "f = d/: rename_remote rename_remote",
                "f/a = d/a: ",
                "f/sub = d/sub/: ",
                "f/sub/b = d/sub/b: ",
            ]
        );
    }

    #[tokio::test]
    async fn a_local_rename_drops_the_waiting_ones_made_on_drive_of_that_item_only() {
        let s = State::new(&["d/", "d/a", "b"]).await;
        for path in ["d", "d/a", "b"] {
            s.queue(path, Operation::RenameLocal).await;
        }
        s.rename("d", "e").await;
        assert_eq!(
            s.rows().await,
            [
                "b = b: rename_local",
                "e = d/: rename_remote",
                "e/a = d/a: rename_local",
            ]
        );
    }

    #[tokio::test]
    async fn only_an_item_going_into_what_waits_in_it_stays_out() {
        let s = State::new(&["a/", "b/", "c/", "c/d/", "p/", "p/e/", "p/e/f/"]).await;
        s.rename("b", "a/b").await;
        s.rename("p", "q").await;
        for (item, path, expected) in [
            ("a", "a", false),
            ("a", "ab/a", false),
            ("a/b", "a/c", false),
            ("c", "c/d/c", false),
            ("q/e", "q/e/f/e", false),
            ("a", "a/b/a", true),
        ] {
            let row = s.id(item).await;
            let conn = s.db.connection();
            let row = items::get_by_id(conn, row).await.unwrap().unwrap();
            assert_eq!(stays_out(conn, &row, path, 1).await.unwrap(), expected);
            let queued = is_waiting(conn, row.id).await.unwrap();
            assert_eq!(queued, expected || item == "a/b", "{item} to {path}");
        }
    }

    #[tokio::test]
    async fn a_folder_brought_back_leaves_the_rest_to_be_deleted() {
        let s = State::new(&["g/", "g/h/", "g/h/z", "g/there", "k/", "k/y"]).await;
        s.add("g/new", Some("g/new"), ItemState::PendingLocal).await;
        s.add("g/unsent", None, ItemState::PendingLocal).await;
        for doc in ["g/doc", "g/new doc"] {
            s.add(doc, Some(doc), ItemState::Skipped).await;
        }
        s.queue("g/new doc", Operation::WriteShortcut).await;
        let bring_back = async |path: &str| {
            let on_disk = |path: &str| path == "g/there";
            bring_back(s.db.connection(), s.mapping_id, path, on_disk, 1)
                .await
                .unwrap()
        };
        assert!(!bring_back("g/h/x").await);
        s.queue("g", Operation::DeleteRemote).await;
        assert!(!bring_back("k/x").await);
        assert!(bring_back("g/h/x").await);
        assert_eq!(
            s.rows().await,
            [
                "g = g/: ",
                "g/doc = g/doc: delete_remote",
                "g/h = g/h/: ",
                "g/h/z = g/h/z: delete_remote",
                "g/new = g/new: ",
                "g/new doc = g/new doc: write_shortcut",
                "g/there = g/there: ",
                "k = k/: ",
                "k/y = k/y: ",
            ]
        );
    }

    /// Deleted before the folder or not.
    #[tokio::test]
    async fn a_file_brought_back_is_not_deleted_itself() {
        for deleted in [false, true] {
            let s = State::new(&["g/", "g/a", "g/ab", "h"]).await;
            for path in ["g/a", "h"] {
                if deleted {
                    s.queue(path, Operation::DeleteRemote).await;
                }
            }
            s.queue("g", Operation::DeleteRemote).await;
            for path in ["g/a", "h"] {
                let conn = s.db.connection();
                let brought_back = bring_back(conn, s.mapping_id, path, |_: &str| false, 1).await;
                assert_eq!(brought_back.unwrap(), deleted || path == "g/a");
            }
            assert_eq!(
                s.rows().await,
                [
                    "g = g/: ",
                    "g/a = g/a: ",
                    "g/ab = g/ab: delete_remote",
                    "h = h: "
                ]
            );
        }
    }

    #[tokio::test]
    async fn only_a_download_below_the_folder_keeps_it_on_drive() {
        let s = State::new(&["d/", "d/a", "d/gone", "d/sub/", "d/sub/b", "d2/", "d2/c"]).await;
        let conn = s.db.connection();
        let below = async || download_below(conn, s.mapping_id, "d").await.unwrap();
        s.queue("d/a", Operation::Upload).await;
        s.queue("d/gone", Operation::Download).await;
        items::mark_trashed(conn, s.id("d/gone").await, 1)
            .await
            .unwrap();
        s.queue("d2/c", Operation::Download).await;
        assert_eq!(below().await, None);
        s.queue("d/sub/b", Operation::Download).await;
        assert_eq!(below().await.as_deref(), Some("d/sub/b"));
    }

    #[tokio::test]
    async fn a_renamed_file_is_checked_for_changes() {
        let s = State::new(&["a"]).await;
        s.rename("a", "b").await;
        assert_eq!(s.rows().await, ["b = a: rename_remote upload"]);
    }

    #[tokio::test]
    async fn what_is_not_on_drive_is_created_there_under_its_new_name() {
        let s = State::new(&[]).await;
        for path in ["d/", "d/a", "f"] {
            s.add(path, None, ItemState::PendingLocal).await;
        }
        s.rename("d", "e").await;
        s.rename("f", "g").await;
        assert_eq!(
            s.rows().await,
            ["e = -: create_dir_remote", "e/a = -: ", "g = -: upload"]
        );
    }

    #[tokio::test]
    async fn a_doc_is_renamed_but_never_uploaded() {
        let s = State::new(&[]).await;
        s.add("a.gdoc", Some("doc"), ItemState::Skipped).await;
        s.rename("a.gdoc", "b.gdoc").await;
        assert_eq!(s.rows().await, ["b.gdoc = doc: rename_remote"]);
    }

    #[tokio::test]
    async fn a_folder_can_take_the_place_of_its_parent_or_go_into_its_former_self() {
        let s = State::new(&["d/", "d/a", "d/sub/", "d/sub/sub/", "d/sub/sub/b"]).await;
        s.rename("d/sub", "d").await;
        assert_eq!(
            s.rows().await,
            [
                "(replaced) = d/: delete_remote",
                "d = d/sub/: rename_remote",
                "d/sub = d/sub/sub/: ",
                "d/sub/b = d/sub/sub/b: ",
            ]
        );

        let s = State::new(&["d/", "d/sub/", "d/sub/a"]).await;
        s.rename("d", "d/sub").await;
        assert_eq!(
            s.rows().await,
            [
                "d/sub = d/: rename_remote",
                "d/sub/sub = d/sub/: ",
                "d/sub/sub/a = d/sub/a: ",
            ]
        );
    }

    /// What was in the folder must have left it on Drive before it is deleted there.
    #[tokio::test]
    async fn the_deletion_of_a_replaced_folder_waits_for_what_replaced_it() {
        for (moved, deletion_queued) in [
            ("d/sub", false),
            ("d/sub", true),
            ("d/sub/sub", false),
            ("d/a", false),
            ("e", false),
        ] {
            let s = State::new(&["d/", "d/a", "d/sub/", "d/sub/sub/", "e/"]).await;
            if deletion_queued {
                s.queue("d", Operation::DeleteRemote).await;
            }
            s.rename(moved, "d").await;
            let conn = s.db.connection();
            let deletion = conn
                .call(|c| {
                    Ok(c.query_row(
                        "SELECT id FROM pending_operation WHERE op = 'delete_remote'",
                        [],
                        |r| r.get(0).map(OpId),
                    )?)
                })
                .await
                .unwrap();
            let before = ops::remote_rename_before(conn, deletion, 10, &[])
                .await
                .unwrap();
            assert_eq!(
                before.map(|op| op.sync_item_id),
                Some(s.id("d").await),
                "{moved}"
            );
        }
    }

    #[tokio::test]
    async fn a_replaced_item_is_deleted_on_drive_by_its_id() {
        let s = State::new(&["a", "b"]).await;
        s.queue("b", Operation::DeleteRemote).await;
        s.queue("b", Operation::Download).await;
        s.rename("a", "b").await;
        assert_eq!(
            s.rows().await,
            [
                "(replaced) = b: delete_remote",
                "b = a: rename_remote upload"
            ]
        );
    }

    #[tokio::test]
    async fn a_file_saved_through_a_new_one_keeps_its_drive_id() {
        let s = State::new(&["a"]).await;
        s.queue("a", Operation::DeleteRemote).await;
        s.add("tmp", None, ItemState::PendingLocal).await;
        s.queue("tmp", Operation::Upload).await;
        let tmp = s.id("tmp").await;
        s.rename("tmp", "a").await;
        // The upload of the new file was running.
        link_remote(s.db.connection(), tmp, "late", "tmp", 1)
            .await
            .unwrap();
        assert_eq!(
            s.rows().await,
            ["(replaced) = late: delete_remote", "a = a: upload"]
        );

        let s = State::new(&[]).await;
        s.add("a.gdoc", Some("doc"), ItemState::Skipped).await;
        s.add("tmp", None, ItemState::PendingLocal).await;
        s.rename("tmp", "a.gdoc").await;
        assert_eq!(
            s.rows().await,
            ["(replaced) = doc: delete_remote", "a.gdoc = -: upload"]
        );
    }

    #[tokio::test]
    async fn a_replaced_folder_leaves_with_what_it_contained() {
        let s = State::new(&["d/", "e/", "e/a"]).await;
        s.add("e/new", None, ItemState::PendingLocal).await;
        for (path, id) in [("e/imported", "i"), ("e/more/", "m"), ("e/more/x", "x")] {
            s.add(path, Some(id), ItemState::PendingLocal).await;
        }
        s.rename("d", "e").await;
        assert_eq!(
            s.rows().await,
            [
                "(replaced) = e/: delete_remote",
                "e = d/: rename_remote",
                "e/imported = i: rename_remote",
                "e/more = m: rename_remote",
                "e/more/x = x: ",
                "e/new = -: ",
            ]
        );
    }

    #[tokio::test]
    async fn what_waits_to_be_moved_into_a_folder_does_not_leave_drive_with_it() {
        let tree = ["d/", "e/", "e/a", "x/", "x/y/", "x/y/z", "f"];
        let s = State::new(&tree).await;
        s.rename("x", "e/x").await;
        s.rename("f", "e/x/f").await;
        s.queue("e/a", Operation::RenameRemote).await;
        let left = on_drive_in(s.db.connection(), s.id("e").await)
            .await
            .unwrap();
        assert_eq!(left, [s.id("e").await]);
        s.rename("d", "e").await;
        assert_eq!(
            s.rows().await,
            [
                "(replaced) = e/: delete_remote",
                "(replaced) = e/a: delete_remote",
                "(replaced) = f: delete_remote",
                "(replaced) = x/: delete_remote",
                "e = d/: rename_remote",
            ]
        );
    }

    #[tokio::test]
    async fn what_was_moved_into_a_folder_never_sent_is_deleted_on_drive_with_it() {
        let s = State::new(&["a", "x/", "x/y"]).await;
        s.add("d/", None, ItemState::PendingLocal).await;
        s.add("d/new", None, ItemState::PendingLocal).await;
        s.rename("a", "d/a").await;
        s.rename("x", "d/x").await;
        drop_never_sent(s.db.connection(), s.id("d").await, 1)
            .await
            .unwrap();
        assert_eq!(
            s.rows().await,
            [
                "d/a = a: rename_remote upload delete_remote",
                "d/x = x/: rename_remote delete_remote",
                "d/x/y = x/y: ",
            ]
        );
    }

    #[tokio::test]
    async fn what_may_have_been_created_is_deleted_when_its_folder_is_brought_back() {
        let s = State::new(&["d/"]).await;
        s.add_maybe_created("d/a").await;
        s.queue("d", Operation::DeleteRemote).await;
        let conn = s.db.connection();
        let brought_back = bring_back(conn, s.mapping_id, "d/x", |_: &str| false, 1).await;
        assert!(brought_back.unwrap());
        assert_eq!(
            s.rows().await,
            ["d = d/: ", "d/a = -: upload delete_remote"]
        );
    }

    #[tokio::test]
    async fn what_may_have_been_created_is_deleted_with_its_replaced_folder() {
        let s = State::new(&["d/", "e/"]).await;
        s.add_maybe_created("d/a").await;
        s.rename("e", "d").await;
        let replaced = [
            "(replaced) = -: delete_remote",
            "(replaced) = d/: delete_remote",
        ];
        let expected = [&replaced[..], &["d = e/: rename_remote"]].concat();
        assert_eq!(s.rows().await, expected);
    }

    #[tokio::test]
    async fn a_deletion_given_up_is_queued_again() {
        let s = State::new(&[]).await;
        s.add_maybe_created("a").await;
        let conn = s.db.connection();
        for _ in 0..2 {
            let id = s.id("a").await;
            assert!(!drop_never_sent(conn, id, 1).await.unwrap());
            assert_eq!(s.rows().await, ["a = -: upload delete_remote"]);
            let left = ops::all(conn).await.unwrap();
            assert_eq!(left.last().unwrap().attempts, 0);
            for _ in 0..ops::MAX_ATTEMPTS {
                let deletion = left.last().unwrap().id;
                ops::mark_attempt(conn, deletion, None, 1).await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn the_upload_queued_at_the_new_path_goes_to_the_moved_file() {
        let s = State::new(&["d/", "d/a"]).await;
        s.add("e/a", None, ItemState::PendingLocal).await;
        s.queue("e/a", Operation::Upload).await;
        s.rename("d", "e").await;
        assert_eq!(
            s.rows().await,
            [
                "(replaced) = -: delete_remote",
                "e = d/: rename_remote",
                "e/a = d/a: upload",
            ]
        );
    }

    #[tokio::test]
    async fn a_file_already_imported_at_the_new_path_keeps_its_row() {
        let s = State::new(&["d/", "d/a", "d/b"]).await;
        s.add("e/a", Some("new"), ItemState::PendingLocal).await;
        s.queue("e/a", Operation::Download).await;
        s.add("e/b", Some("d/b"), ItemState::Synced).await;
        s.rename("d", "e").await;
        assert_eq!(
            s.rows().await,
            [
                "e = d/: rename_remote",
                "e/a = new: download",
                "e/b = d/b: "
            ]
        );
    }

    #[tokio::test]
    async fn a_tombstone_gives_way() {
        let s = State::new(&["a", "b", "d/", "d/a", "e/a"]).await;
        let conn = s.db.connection();
        items::mark_trashed(conn, s.id("b").await, 1).await.unwrap();
        items::mark_trashed(conn, s.id("d/a").await, 1)
            .await
            .unwrap();
        s.rename("a", "b").await;
        s.rename("d", "e").await;
        assert_eq!(
            s.rows().await,
            [
                "b = a: rename_remote upload",
                "e = d/: rename_remote",
                "e/a = e/a: "
            ]
        );
    }

    #[tokio::test]
    async fn an_item_renamed_while_it_was_created_on_drive_is_renamed_there() {
        for (sent, expected) in [("a", "a = id: "), ("former", "a = id: rename_remote")] {
            let s = State::new(&[]).await;
            let id = s.add("a", None, ItemState::PendingLocal).await;
            link_remote(s.db.connection(), id, "id", sent, 1)
                .await
                .unwrap();
            assert_eq!(s.rows().await, [expected]);
        }
    }

    #[tokio::test]
    async fn only_the_folder_and_what_is_below_wait_with_it() {
        let s = State::new(&["d/", "d/sub/", "x/"]).await;
        s.rename("d", "e").await;
        let conn = s.db.connection();
        for (path, waits) in [("e", true), ("e/sub", true), ("e2", false), ("x", false)] {
            let found = is_waiting_at_or_above(conn, s.mapping_id, path)
                .await
                .unwrap();
            assert_eq!(found, waits, "{path}");
        }
        assert!(is_waiting(conn, s.id("e").await).await.unwrap());
        assert!(!is_waiting(conn, s.id("e/sub").await).await.unwrap());
    }
}
