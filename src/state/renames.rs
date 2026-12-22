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
use crate::state::items::{ItemId, ItemKind, ItemState, SyncItem, row_to_item};
use crate::state::mapping::MappingId;
use crate::state::ops::{self, OpId, Operation};

const ITEM: &str = "SELECT id, mapping_id, relative_path, kind, remote_id, size, md5, local_inode,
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

fn follow(tx: &Transaction<'_>, id: ItemId, to: &str, now: i64) -> rusqlite::Result<()> {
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
    tx.execute(
        "DELETE FROM pending_operation WHERE sync_item_id = ?1 AND op = ?2",
        params![id.0, Operation::RenameLocal.as_sql()],
    )?;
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
        is_file(there)
            && there.remote_id.is_some()
            && !there.is_import_pending()
            && there.state != ItemState::Skipped
    }) else {
        return Ok(false);
    };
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

/// The local file at `from` was renamed to `to` on disk, for `keeper` to take its name: open
/// their conflict, and rename the row of the file as [`follow_local`] does.
///
/// The row at `from` is not always that of the file: a Drive item that is not on disk yet,
/// or `keeper` itself, keeps its row there. Without a `keeper`, neither file is known from
/// Drive, and the row of the renamed one holds the conflict, if it has one.
pub async fn set_aside(
    conn: &Connection,
    mapping_id: MappingId,
    keeper: Option<ItemId>,
    from: &str,
    to: &str,
    now: i64,
) -> Result<()> {
    let (from, to) = (from.to_owned(), to.to_owned());
    conn.call(move |c| {
        let tx = c.transaction()?;
        let mut holder = keeper;
        match item_at(&tx, mapping_id, &from)? {
            None => conflicts::follow(&tx, mapping_id, &from, &to)?,
            Some(there) if Some(there.id) == keeper || is_to_be_written(&tx, &there)? => {
                holder = Some(there.id);
            }
            Some(there) => {
                follow(&tx, there.id, &to, now)?;
                holder = keeper.or(Some(there.id));
            }
        }
        if let Some(holder) = holder {
            let keeper = keeper.unwrap_or(holder);
            conflicts::reopen(&tx, holder, keeper, &from, &to, now)?;
        }
        tx.commit()?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Make the file at `path` and `keeper`, which has the same content and is about to be
/// renamed over it, a single one. The row at `path` goes, and its Drive item is deleted.
pub async fn merge_into(
    conn: &Connection,
    mapping_id: MappingId,
    keeper: ItemId,
    path: &str,
    now: i64,
) -> Result<()> {
    let path = path.to_owned();
    conn.call(move |c| {
        let tx = c.transaction()?;
        if let Some(there) = item_at(&tx, mapping_id, &path)?
            && there.id != keeper
            && there.trashed_at.is_none()
            && !is_to_be_written(&tx, &there)?
        {
            conflicts::hand_over(&tx, there.id, keeper)?;
            if there.remote_id.is_some() {
                replace(&tx, &there, now)?;
            } else {
                delete(&tx, &there)?;
            }
        }
        tx.commit()?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

/// Settle the rows that `item`, about to be renamed to `to` as on Drive, or something in it
/// clashes with, when one of the two is not on disk. The deletion of that one is either on
/// its way to Drive, by its id, and its row is set apart, or about to be reported.
///
/// The path of a clash that has to wait is returned:
///
/// - a file that was just deleted or renamed, or is not downloaded yet;
/// - an item that is not at that path on Drive any more, its local deletion or rename being
///   queued. Two items can take the name of each other: with `is_settling` only;
/// - a folder whose own rename has not reached Drive.
///
/// Any other that is on disk on both sides is left.
pub async fn settle_clashes(
    conn: &Connection,
    item: &SyncItem,
    to: &str,
    is_settling: bool,
    on_disk: impl Fn(&str) -> bool + Send + 'static,
    now: i64,
) -> Result<Option<String>> {
    let (item, to) = (item.clone(), to.to_owned());
    conn.call(move |c| {
        let tx = c.transaction()?;
        for row in subtree(&tx, item.mapping_id, &item.relative_path)? {
            let path = format!("{to}{}", &row.relative_path[item.relative_path.len()..]);
            let Some(there) = item_at(&tx, item.mapping_id, &path)? else {
                continue;
            };
            if there.id == item.id
                || is_below(&there, &item.relative_path)
                || row.trashed_at.is_some()
                || there.trashed_at.is_some()
                || is_already_there(&tx, &row, &there)?
            {
                continue;
            }
            let is_leaving = is_queued_at_or_above(&tx, &there, Operation::DeleteLocal)?
                && !is_below(&item, &there.relative_path);
            let is_moving = is_settling && has_op(&tx, &there, Operation::RenameLocal)?;
            if is_leaving || is_moving {
                return Ok(Some(path));
            }
            let gone = if !on_disk(&path) {
                &there
            } else if !on_disk(&row.relative_path)
                && (row.kind == ItemKind::File
                    || is_queued_at_or_above(&tx, &row, Operation::DeleteRemote)?)
            {
                &row
            } else if there.kind == ItemKind::Dir && has_op(&tx, &there, Operation::RenameRemote)? {
                return Ok(Some(path));
            } else {
                continue;
            };
            if gone.id == item.id {
                return Ok(Some(path));
            }
            if is_queued_at_or_above(&tx, gone, Operation::DeleteRemote)? {
                replace(&tx, gone, now)?;
            } else if gone.state == ItemState::Skipped
                && !is_to_be_written(&tx, gone)?
                && !is_settling
            {
                delete(&tx, gone)?;
            } else {
                return Ok(Some(path));
            }
        }
        tx.commit()?;
        Ok(None)
    })
    .await
    .map_err(Into::into)
}

/// Whether `op` is queued for `item`, or for a folder above it.
fn is_queued_at_or_above(
    tx: &Transaction<'_>,
    item: &SyncItem,
    op: Operation,
) -> rusqlite::Result<bool> {
    let path = &item.relative_path;
    let above = path.match_indices('/').map(|(end, _)| &path[..end]);
    for path in above.chain([path.as_str()]) {
        if let Some(row) = item_at(tx, item.mapping_id, path)?
            && has_op(tx, &row, op)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether `item` is on Drive, and what is on disk at its path, if anything, is something
/// else.
fn is_to_be_written(tx: &Transaction<'_>, item: &SyncItem) -> rusqlite::Result<bool> {
    Ok(item.is_import_pending() || has_op(tx, item, Operation::WriteShortcut)?)
}

/// Whether the row `there` stands for `moved` at its new path: it is the same Drive item, or
/// one written there from Drive before the folder of `moved` was renamed.
pub(super) fn is_already_there(
    tx: &Transaction<'_>,
    moved: &SyncItem,
    there: &SyncItem,
) -> rusqlite::Result<bool> {
    let is_same = there.remote_id.is_some() && there.remote_id == moved.remote_id;
    Ok(is_same || is_to_be_written(tx, there)?)
}

/// Set the row of a replaced item apart, until its deletion has reached Drive. It is
/// marked as trashed, since nothing is left of it on disk. What a folder contained leaves
/// Drive with it, but what waits to be moved into it there is deleted by itself.
fn replace(tx: &Transaction<'_>, item: &SyncItem, now: i64) -> rusqlite::Result<()> {
    if item.kind == ItemKind::Dir && item.remote_id.is_some() {
        let (inside, elsewhere) = by_place(tx, item)?;
        for row in elsewhere {
            replace(tx, &row, now)?;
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
    tx.execute(
        "DELETE FROM pending_operation WHERE sync_item_id = ?1",
        [item.id.0],
    )?;
    ops::insert(tx, item.id, Operation::DeleteRemote, None, now)?;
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

fn is_below(row: &SyncItem, folder: &str) -> bool {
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

pub(super) fn delete(tx: &Transaction<'_>, item: &SyncItem) -> rusqlite::Result<()> {
    tx.execute("DELETE FROM sync_item WHERE id = ?1", [item.id.0])?;
    Ok(())
}

fn has_op(tx: &Transaction<'_>, item: &SyncItem, op: Operation) -> rusqlite::Result<bool> {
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

/// Cancel the deletion on Drive of the folders above `path`, for something to go there.
/// What else they contained and is not `on_disk` any more is deleted by itself instead.
/// `false` when none of them is being deleted.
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
        for (end, _) in path.match_indices('/') {
            if let Some(folder) = item_at(&tx, mapping_id, &path[..end])?
                && has_op(&tx, &folder, Operation::DeleteRemote)?
            {
                deleted = Some(folder);
                break;
            }
        }
        let Some(deleted) = deleted else {
            return Ok(false);
        };
        for row in subtree(&tx, mapping_id, &deleted.relative_path)? {
            if path.starts_with(&format!("{}/", row.relative_path)) {
                tx.execute(
                    "DELETE FROM pending_operation WHERE sync_item_id = ?1 AND op = ?2",
                    params![row.id.0, Operation::DeleteRemote.as_sql()],
                )?;
            } else if !on_disk(&row.relative_path) {
                if row.remote_id.is_none() {
                    delete(&tx, &row)?;
                } else {
                    delete_on_drive(&tx, &row, now)?;
                }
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
    if was_there && !has_op(tx, item, Operation::DeleteRemote)? {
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
/// contained. What was moved there from elsewhere on Drive is to be deleted there.
pub async fn drop_never_sent(conn: &Connection, id: ItemId, now: i64) -> Result<()> {
    conn.call(move |c| {
        let tx = c.transaction()?;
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
                    delete(&tx, &row)?;
                }
            }
        }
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
             WHERE i.mapping_id = ?1 AND o.op = ?2 AND o.payload IS NOT NULL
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
mod tests {
    use super::*;
    use crate::state::Db;
    use crate::state::items::{self, NewSyncItem};
    use crate::state::tests::open_temp;
    use crate::state::{accounts, mapping};

    struct State {
        _tmp: tempfile::TempDir,
        db: Db,
        mapping_id: MappingId,
    }

    impl State {
        /// Synced items, each path being its own Drive id: folders end with a `/`.
        async fn new(paths: &[&str]) -> Self {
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

        async fn add(&self, path: &str, remote_id: Option<&str>, state: ItemState) -> ItemId {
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

        async fn id(&self, path: &str) -> ItemId {
            items::get_by_relative_path(self.db.connection(), self.mapping_id, path)
                .await
                .unwrap()
                .unwrap()
                .id
        }

        async fn queue(&self, path: &str, op: Operation) {
            let id = self.id(path).await;
            ops::enqueue(self.db.connection(), id, op, None, 1)
                .await
                .unwrap();
        }

        async fn rename(&self, from: &str, to: &str) {
            let id = self.id(from).await;
            follow_local(self.db.connection(), id, to, 1).await.unwrap();
        }

        /// `path = Drive id: queued operations`, a replaced item having no path.
        async fn rows(&self) -> Vec<String> {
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

    impl State {
        /// Whether `from` can be renamed to `to` as on Drive, those `gone` not being on
        /// disk. Nothing is changed when it has to wait.
        async fn settle(&self, from: &str, to: &str, gone: &[&str], settling: bool) -> bool {
            let conn = self.db.connection();
            let item = items::get_by_id(conn, self.id(from).await).await.unwrap();
            let gone: Vec<String> = gone.iter().map(|path| (*path).to_owned()).collect();
            let on_disk = move |path: &str| !gone.iter().any(|g| g == path);
            let before = self.rows().await;
            let clash = settle_clashes(conn, &item.unwrap(), to, settling, on_disk, 1)
                .await
                .unwrap();
            if clash.is_some() {
                assert_eq!(self.rows().await, before);
            }
            clash.is_none()
        }

        /// The open conflicts, each as `original, copy, held by`.
        async fn conflicts(&self) -> Vec<String> {
            let conn = self.db.connection();
            let mut out = Vec::new();
            for c in conflicts::list_unresolved(conn).await.unwrap() {
                let holder = items::get_by_id(conn, c.sync_item_id).await.unwrap();
                let holder = holder.unwrap().remote_id;
                let (original, copy) = (c.original_relative_path, c.conflict_relative_path);
                out.push(format!(
                    "{original}, {copy}, {}",
                    holder.unwrap_or_default()
                ));
            }
            out
        }
    }

    #[tokio::test]
    async fn a_clash_with_what_is_gone_waits_until_it_is_explained() {
        let paths = ["a", "b", "d/", "d/x", "e/", "e/x"];
        for (from, to, gone, deleted, expected) in [
            ("a", "b", "-", "-", true),
            ("a", "b", "b", "-", false),
            ("a", "b", "b", "b", true),
            ("a", "b", "a", "a", false),
            ("a", "e/x", "e/x", "e", true),
            ("d", "e", "d/x", "-", false),
            ("d", "e", "d/x", "d/x", true),
            ("d", "e", "e/x", "-", false),
            ("d", "e", "d", "-", true),
            ("d", "e", "d", "d", false),
        ] {
            let s = State::new(&paths).await;
            if deleted != "-" {
                s.queue(deleted, Operation::DeleteRemote).await;
            }
            let is_settled = s.settle(from, to, &[gone], true).await;
            assert_eq!(is_settled, expected, "{from} to {to}, {gone} gone");
            if expected && deleted != "-" {
                let apart = format!("(replaced) = {gone}: delete_remote");
                assert!(
                    s.rows().await.contains(&apart),
                    "{gone} should be set apart"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_doc_that_drive_refused_to_delete_gives_its_name_up() {
        let s = State::new(&["a"]).await;
        s.add("b", Some("b"), ItemState::Skipped).await;
        assert!(!s.settle("a", "b", &["b"], true).await);
        assert!(s.settle("a", "b", &["b"], false).await);
        assert_eq!(s.rows().await, ["a = a: "]);
    }

    #[tokio::test]
    async fn a_name_given_up_on_drive_is_waited_for() {
        use Operation::{DeleteLocal, RenameLocal};
        for (from, to, on, op, while_settling, later) in [
            ("a", "b", "b", DeleteLocal, false, false),
            ("a", "e/x", "e", DeleteLocal, false, false),
            ("a", "b", "b", RenameLocal, false, true),
            ("d", "e", "e", RenameLocal, false, true),
            // The deletion of `e` waits for what is moved out of it.
            ("e/d", "e", "e", DeleteLocal, true, true),
        ] {
            let s = State::new(&["a", "b", "d/", "e/", "e/d/", "e/x"]).await;
            s.queue(on, op).await;
            let case = format!("{from} to {to}, {op:?}");
            assert_eq!(
                s.settle(from, to, &[], true).await,
                while_settling,
                "{case}"
            );
            assert_eq!(s.settle(from, to, &[], false).await, later, "{case}");
        }
    }

    #[tokio::test]
    async fn a_folder_waits_for_the_local_rename_of_the_one_it_joins() {
        let s = State::new(&["d/", "g/"]).await;
        s.rename("g", "e").await;
        assert!(!s.settle("d", "e", &[], false).await);
    }

    #[tokio::test]
    async fn a_file_set_aside_takes_its_row_but_not_that_of_a_file_to_come() {
        let s = State::new(&["a", "b"]).await;
        s.add("new", Some("new"), ItemState::PendingLocal).await;
        s.add("unsent", None, ItemState::PendingLocal).await;
        let keeper = Some(s.id("a").await);
        for path in ["b", "new", "unsent", "unseen"] {
            let copy = format!("{path} copy");
            set_aside(s.db.connection(), s.mapping_id, keeper, path, &copy, 1)
                .await
                .unwrap();
        }
        assert_eq!(
            s.rows().await,
            [
                "a = a: ",
                "b copy = b: rename_remote upload",
                "new = new: ",
                "unsent copy = -: upload",
            ]
        );
        assert_eq!(
            s.conflicts().await,
            [
                "b, b copy, a",
                "new, new copy, new",
                "unsent, unsent copy, a",
                "unseen, unseen copy, a",
            ]
        );
    }

    /// The files of a conflict are renamed over each other on Drive, whichever is.
    #[tokio::test]
    async fn two_files_have_a_single_conflict() {
        for (original, copy) in [("a", "b"), ("b", "a")] {
            let s = State::new(&["a", "b", "c"]).await;
            let conn = s.db.connection();
            let holder = s.id(original).await;
            for copy in [copy, "c"] {
                conflicts::insert(conn, holder, original, copy, 1)
                    .await
                    .unwrap();
            }
            let keeper = Some(s.id("a").await);
            set_aside(conn, s.mapping_id, keeper, "b", "d", 2)
                .await
                .unwrap();
            let mut expected = match original {
                "a" => vec!["a, c, a", "b, d, a"],
                _ => vec!["d, c, b", "b, d, a"],
            };
            expected.sort_unstable();
            let mut open = s.conflicts().await;
            open.sort();
            assert_eq!(open, expected);
        }
    }

    #[tokio::test]
    async fn a_file_merged_leaves_drive_and_its_conflict_stays() {
        let s = State::new(&["a", "b", "c"]).await;
        s.add("unsent", None, ItemState::PendingLocal).await;
        s.queue("b", Operation::Upload).await;
        s.queue("unsent", Operation::Upload).await;
        let conn = s.db.connection();
        let (a, b) = (s.id("a").await, s.id("b").await);
        conflicts::insert(conn, b, "b", "c", 1).await.unwrap();
        for path in ["b", "unsent", "a", "unseen"] {
            merge_into(conn, s.mapping_id, a, path, 1).await.unwrap();
        }
        assert_eq!(
            s.rows().await,
            ["(replaced) = b: delete_remote", "a = a: ", "c = c: "]
        );
        assert_eq!(s.conflicts().await, ["b, c, a"]);
    }
}
