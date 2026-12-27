//! Renames made on Drive to a path another item has here.
//!
//! The renamed item takes the path. What the other one becomes depends on what is on disk
//! and on what is queued for it: see [`to_run_before`], [`settle_clashes`], [`merge_into`] and [`set_aside`].

use rusqlite::{OptionalExtension, Transaction, params};
use tokio_rusqlite::Connection;

use crate::engine::RemoteFile;
use crate::error::Result;
use crate::state::conflicts;
use crate::state::items::{ItemId, ItemKind, ItemState, SyncItem, row_to_item};
use crate::state::mapping::MappingId;
use crate::state::ops::{
    self, DownloadPayload, OpId, Operation, PendingOperation, RenamePayload, RenameRemotePayload,
};
use crate::state::renames::{
    ITEM, delete, drop_queued, follow, has_op, is_below, is_replaced, item_at, replace, set_path,
    subtree,
};
use crate::state::synced;

/// The local file at `from` was renamed to `to` on disk, for `keeper` to take its name: open
/// their conflict, and rename the row of the file as [`follow_local`] does. Its Drive file
/// stays in its folder, which is another one than that of the row once the folder of `keeper`
/// has joined the one of the file.
///
/// The row at `from` is not always that of the file: a Drive item that is not on disk yet,
/// or `keeper` itself, keeps its row there. That of a file which is not synced, such as the
/// shortcut of a Google Doc, only changes here: its Drive item keeps its name. Without a
/// `keeper`, neither file is known from Drive, and the row of the renamed one holds the
/// conflict, if it has one.
///
/// This is synced to the disk, for the item of Drive to be written at `from` next: with a file at
/// both paths, nothing tells of their conflict but its record.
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
        synced(c, |c| {
            let tx = c.transaction()?;
            let mut holder = keeper;
            match item_at(&tx, mapping_id, &from)? {
                None => conflicts::follow(&tx, mapping_id, &from, &to)?,
                Some(there) if Some(there.id) == keeper || is_to_be_written(&tx, &there)? => {
                    holder = Some(there.id);
                }
                Some(there) if there.state == ItemState::Skipped => {
                    conflicts::follow(&tx, mapping_id, &from, &to)?;
                    drop_queued(&tx, there.id, Operation::RenameLocal)?;
                    set_path(&tx, &there, &to)?;
                    holder = keeper.or(Some(there.id));
                }
                Some(there) => {
                    let is_moving = is_moving_on_drive(&tx, &there)?;
                    follow(&tx, there.id, &to, now)?;
                    if !is_moving {
                        rename_in_place(&tx, &there)?;
                    }
                    holder = keeper.or(Some(there.id));
                }
            }
            if let Some(holder) = holder {
                let keeper = keeper.unwrap_or(holder);
                conflicts::reopen(&tx, holder, keeper, &from, &to, now)?;
            }
            conflicts::forget_noted(&tx, mapping_id, &to)?;
            tx.commit()?;
            Ok(())
        })
    })
    .await
    .map_err(Into::into)
}

/// The local file of `item`, renamed to the path of `new`, has this content: have it be `new`, a
/// Drive file, when that is the last version there. The row and the Drive file of `item` go.
/// `false`, and nothing is done, when the content or the name of one of them is to change.
///
/// This is synced to the disk, as in [`merge_into`].
pub async fn become_new(
    conn: &Connection,
    item: &SyncItem,
    new: &SyncItem,
    (size, md5): (i64, String),
    now: i64,
) -> Result<bool> {
    let (item, new) = (item.clone(), new.clone());
    conn.call(move |c| {
        synced(c, |c| {
            let tx = c.transaction()?;
            let is_same = last_version(&tx, &new)?.as_ref() == Some(&md5)
                && !has_op(&tx, &new, Operation::RenameLocal)?
                && !has_op(&tx, &item, Operation::RenameLocal)?
                && !has_op(&tx, &item, Operation::Download)?;
            if !is_same {
                return Ok(false);
            }
            conflicts::follow(
                &tx,
                item.mapping_id,
                &item.relative_path,
                &new.relative_path,
            )?;
            conflicts::hand_over(&tx, item.id, new.id)?;
            drop_queued(&tx, new.id, Operation::Download)?;
            tx.execute(
                "UPDATE sync_item SET size = ?1, md5 = ?2, last_synced_at = ?3, state = ?4
                 WHERE id = ?5",
                params![size, md5, now, ItemState::Synced.as_sql(), new.id.0],
            )?;
            if item.trashed_at.is_none() {
                replace(&tx, &item, now)?;
            }
            tx.commit()?;
            Ok(true)
        })
    })
    .await
    .map_err(Into::into)
}

/// The md5 of the version of `item` that Drive has, as far as is known here.
fn last_version(tx: &Transaction<'_>, item: &SyncItem) -> rusqlite::Result<Option<String>> {
    let downloaded = tx
        .query_row(
            "SELECT json_extract(payload, '$.md5') FROM pending_operation
             WHERE sync_item_id = ?1 AND op = ?2 ORDER BY id DESC LIMIT 1",
            params![item.id.0, Operation::Download.as_sql()],
            |r| r.get(0),
        )
        .optional()?;
    Ok(downloaded.unwrap_or_else(|| item.md5.clone()))
}

/// The local file of `item` was renamed to `path`, the one of `keeper`, then to `copy` on disk,
/// for `keeper` to be written there: have the row of `item` follow it, and open their conflict. It
/// is synced to the disk, as in [`set_aside`].
pub async fn set_aside_renamed(
    conn: &Connection,
    item: &SyncItem,
    keeper: ItemId,
    path: &str,
    copy: &str,
    now: i64,
) -> Result<()> {
    let (item, path, copy) = (item.clone(), path.to_owned(), copy.to_owned());
    conn.call(move |c| {
        synced(c, |c| {
            let tx = c.transaction()?;
            follow(&tx, item.id, &copy, now)?;
            conflicts::reopen(&tx, keeper, keeper, &path, &copy, now)?;
            conflicts::forget_noted(&tx, item.mapping_id, &copy)?;
            tx.commit()?;
            Ok(())
        })
    })
    .await
    .map_err(Into::into)
}

/// The local file of `item` was renamed from `from` to `to` on disk, for a new Drive file to
/// take its name: open their conflict, and queue the download of that file, on a row of its
/// own. `false`, and nothing is done, when `item` is not a new file at `from` any more, or when
/// the Drive file is another item's. It is synced to the disk, as in [`set_aside`].
pub async fn give_name_to(
    conn: &Connection,
    item: ItemId,
    (from, to): (&str, &str),
    file: &RemoteFile,
    now: i64,
) -> Result<bool> {
    let (from, to, file) = (from.to_owned(), to.to_owned(), file.clone());
    conn.call(move |c| {
        synced(c, |c| {
            let tx = c.transaction()?;
            let mapping_id: Option<i64> = tx
                .query_row(
                    "SELECT mapping_id FROM sync_item
                 WHERE id = ?1 AND relative_path = ?2 AND remote_id IS NULL
                   AND NOT EXISTS (SELECT 1 FROM sync_item WHERE remote_id = ?3)",
                    params![item.0, from, file.id],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(mapping_id) = mapping_id else {
                return Ok(false);
            };
            follow(&tx, item, &to, now)?;
            tx.execute(
                "INSERT INTO sync_item
                (mapping_id, relative_path, kind, remote_id, size, md5, last_synced_at, state)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7)",
                params![
                    mapping_id,
                    from,
                    ItemKind::File.as_sql(),
                    file.id,
                    file.size,
                    file.md5,
                    ItemState::PendingLocal.as_sql(),
                ],
            )?;
            let keeper = ItemId(tx.last_insert_rowid());
            let payload = ops::encode_payload(&DownloadPayload {
                remote_id: file.id,
                size: file.size,
                md5: file.md5.unwrap_or_default(),
            });
            ops::insert(&tx, keeper, Operation::Download, Some(&payload), now)?;
            conflicts::reopen(&tx, keeper, keeper, &from, &to, now)?;
            conflicts::forget_noted(&tx, MappingId(mapping_id), &to)?;
            tx.commit()?;
            Ok(true)
        })
    })
    .await
    .map_err(Into::into)
}

/// Have the queued rename of `item` on Drive leave it in its folder there.
fn rename_in_place(tx: &Transaction<'_>, item: &SyncItem) -> rusqlite::Result<()> {
    let payload = ops::encode_payload(&RenameRemotePayload { in_place: true });
    tx.execute(
        "UPDATE pending_operation SET payload = ?1 WHERE sync_item_id = ?2 AND op = ?3",
        params![payload, item.id.0, Operation::RenameRemote.as_sql()],
    )?;
    Ok(())
}

/// Whether `item` was moved locally to another folder, which has not reached Drive yet.
fn is_moving_on_drive(tx: &Transaction<'_>, item: &SyncItem) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM pending_operation
                        WHERE sync_item_id = ?1 AND op = ?2
                          AND json_extract(payload, '$.in_place') IS NOT TRUE)",
        params![item.id.0, Operation::RenameRemote.as_sql()],
        |r| r.get(0),
    )
}

/// Whether `item`, a file which is not synced, stays where [`set_aside`] put it although
/// Drive has it at `path`: another item still has that path.
pub async fn stays_aside(conn: &Connection, item: &SyncItem, path: &str) -> Result<bool> {
    let (item, path) = (item.clone(), path.to_owned());
    if item.state != ItemState::Skipped {
        return Ok(false);
    }
    conn.call(move |c| {
        let tx = c.transaction()?;
        let is_taken = item_at(&tx, item.mapping_id, &path)?.is_some_and(|i| i.id != item.id);
        Ok(is_taken && conflicts::is_open(&tx, &path, &item.relative_path)?)
    })
    .await
    .map_err(Into::into)
}

/// Make the file at `path` and `keeper`, which has the same content and is about to be
/// renamed over it, a single one. The row at `path` goes, and its Drive item is deleted.
/// This is synced to the disk, for what is at `path` next not to be taken for that item.
pub async fn merge_into(
    conn: &Connection,
    mapping_id: MappingId,
    keeper: ItemId,
    path: &str,
    now: i64,
) -> Result<()> {
    let path = path.to_owned();
    conn.call(move |c| {
        synced(c, |c| {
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
    })
    .await
    .map_err(Into::into)
}

/// Where an item renamed on Drive goes: into the folder that is there on Drive, wherever a
/// rename made since on either side has put it.
pub async fn path_on_disk(conn: &Connection, renamed: RenamePayload) -> Result<String> {
    conn.call(move |c| Ok(destination(&c.transaction()?, &renamed)?))
        .await
        .map_err(Into::into)
}

fn destination(tx: &Transaction<'_>, renamed: &RenamePayload) -> rusqlite::Result<String> {
    let path = &renamed.new_relative_path;
    let folder = match &renamed.folder_id {
        Some(id) => tx
            .query_row(&format!("{ITEM} WHERE remote_id = ?1"), [id], row_to_item)
            .optional()?,
        None => None,
    };
    Ok(match folder.filter(|folder| !is_replaced(folder)) {
        Some(folder) => {
            let name = path.rsplit('/').next().unwrap_or(path);
            format!("{}/{name}", folder.relative_path)
        }
        None => path.clone(),
    })
}

/// The operation that has to run before `op`, a rename made on Drive, for its new path to be
/// free: Drive has deleted or renamed the item that is there too, or a folder above it; or
/// that item is a folder whose own rename has not reached Drive. When something in the
/// renamed folder is still to be downloaded and clashes, it has to be there to be compared.
///
/// Two items can take the name of each other: none waits then. What failed `max_attempts`
/// times, or is in `stalled`, is not waited for, but the rename of a folder that has not
/// reached Drive: it is tried again later, and would be lost with the row of the folder.
pub async fn to_run_before(
    conn: &Connection,
    op: &PendingOperation,
    max_attempts: i64,
    stalled: &[OpId],
) -> Result<Option<PendingOperation>> {
    let (op, stalled) = (op.clone(), stalled.to_owned());
    conn.call(move |c| {
        let tx = c.transaction()?;
        for other in waited_for(&tx, &op, max_attempts)? {
            let is_stalled = other.op == Operation::Download && stalled.contains(&other.id);
            if !is_stalled && !leads_to(&tx, &other, &op, max_attempts, &mut Vec::new())? {
                return Ok(Some(other));
            }
        }
        Ok(None)
    })
    .await
    .map_err(Into::into)
}

fn leads_to(
    tx: &Transaction<'_>,
    from: &PendingOperation,
    to: &PendingOperation,
    max_attempts: i64,
    seen: &mut Vec<OpId>,
) -> rusqlite::Result<bool> {
    if (from.sync_item_id, from.op) == (to.sync_item_id, to.op) {
        return Ok(true);
    }
    if seen.contains(&from.id) {
        return Ok(false);
    }
    seen.push(from.id);
    for next in waited_for(tx, from, max_attempts)? {
        if leads_to(tx, &next, to, max_attempts, seen)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The operations that `op` waits for, if it is a rename or a deletion made on Drive.
fn waited_for(
    tx: &Transaction<'_>,
    op: &PendingOperation,
    max_attempts: i64,
) -> rusqlite::Result<Vec<PendingOperation>> {
    let item = tx
        .query_row(
            &format!("{ITEM} WHERE id = ?1"),
            [op.sync_item_id.0],
            row_to_item,
        )
        .optional()?;
    let Some(item) = item else {
        return Ok(Vec::new());
    };
    if op.op == Operation::DeleteLocal {
        return ops::local_renames_below(tx, item.mapping_id, &item.relative_path, max_attempts);
    }
    let payload = op.payload.as_deref().map(serde_json::from_str);
    let (Operation::RenameLocal, Some(Ok(renamed))) = (op.op, payload) else {
        return Ok(Vec::new());
    };
    let to = destination(tx, &renamed)?;
    let mut out = Vec::new();
    for row in subtree(tx, item.mapping_id, &item.relative_path)? {
        let Some(there) = clash_of(tx, &item, &to, &row)? else {
            continue;
        };
        for op in [Operation::DeleteLocal, Operation::RenameLocal] {
            // What takes the item along is what waits for it.
            let leaving = queued_at_or_above(tx, &there, op, max_attempts)?
                .filter(|(holder, _)| !is_below(&item, &holder.relative_path));
            out.extend(leaving.map(|(_, op)| op));
        }
        if row.kind == ItemKind::Dir && there.kind == ItemKind::Dir {
            out.extend(ops::queued(
                tx,
                there.id,
                Operation::RenameRemote,
                i64::MAX,
            )?);
        }
        if is_to_be_written(tx, &row)? {
            for op in [Operation::Download, Operation::WriteShortcut] {
                out.extend(ops::queued(tx, row.id, op, max_attempts)?);
            }
        }
    }
    Ok(out)
}

/// The item that `row`, in `item` or itself, finds at its path once `item` is renamed to
/// `to`: neither that same Drive item, nor a tombstone.
fn clash_of(
    tx: &Transaction<'_>,
    item: &SyncItem,
    to: &str,
    row: &SyncItem,
) -> rusqlite::Result<Option<SyncItem>> {
    let path = format!("{to}{}", &row.relative_path[item.relative_path.len()..]);
    let Some(there) = item_at(tx, item.mapping_id, &path)? else {
        return Ok(None);
    };
    let is_moving_along = there.id == item.id || is_below(&there, &item.relative_path);
    let is_clash = !is_moving_along
        && row.trashed_at.is_none()
        && there.trashed_at.is_none()
        && !is_already_there(tx, row, &there)?;
    Ok(is_clash.then_some(there))
}

/// Whether an item can be renamed: see [`settle_clashes`].
#[derive(Debug, PartialEq, Eq)]
pub enum Settled {
    /// It can, once the local file at each path is set aside for the item that takes it.
    Free(Vec<(ItemId, String)>),
    /// Not until what was at this path is explained.
    Waits(String),
}

/// Settle the rows that `item`, about to be renamed to `to` as on Drive, or something in it
/// clashes with, when one of the two is not on disk. The deletion of that one is either on
/// its way to Drive, by its id, and its row is set apart, or about to be reported.
///
/// A clash [waits](Settled::Waits) for that. Without `is_settling`, a folder, or a file that is
/// no longer synced, does not wait any more and is forgotten. Those that are both on disk are
/// left.
///
/// A Drive file that is not on disk because it could not be downloaded holds nothing: the
/// local one is [in the way](Settled::Free) of it.
pub async fn settle_clashes(
    conn: &Connection,
    item: &SyncItem,
    to: &str,
    is_settling: bool,
    on_disk: impl Fn(&str) -> bool + Send + 'static,
    now: i64,
) -> Result<Settled> {
    let (item, to) = (item.clone(), to.to_owned());
    conn.call(move |c| {
        let tx = c.transaction()?;
        let mut in_the_way = Vec::new();
        for row in subtree(&tx, item.mapping_id, &item.relative_path)? {
            // It leaves with a folder of `item` that was settled just before.
            if item_at(&tx, row.mapping_id, &row.relative_path)?.is_none() {
                continue;
            }
            let Some(there) = clash_of(&tx, &item, &to, &row)? else {
                continue;
            };
            let gone = if !on_disk(&there.relative_path) {
                &there
            } else if !on_disk(&row.relative_path)
                && (row.kind == ItemKind::File || is_leaving_drive(&tx, &row)?)
            {
                &row
            } else {
                continue;
            };
            if gone.id == row.id && there.kind == ItemKind::File && is_to_be_written(&tx, &row)? {
                in_the_way.push((row.id, there.relative_path));
                continue;
            }
            if gone.id == item.id {
                return Ok(Settled::Waits(there.relative_path));
            }
            // What nothing may ever report: the start-up scan looks for missing files only.
            let is_silent = gone.kind == ItemKind::Dir || gone.state == ItemState::Skipped;
            if is_leaving_drive(&tx, gone)? {
                replace(&tx, gone, now)?;
            } else if is_silent && !is_to_be_written(&tx, gone)? && !is_settling {
                delete(&tx, gone)?;
            } else {
                return Ok(Settled::Waits(there.relative_path));
            }
        }
        tx.commit()?;
        Ok(Settled::Free(in_the_way))
    })
    .await
    .map_err(Into::into)
}

/// Whether the deletion on Drive of `item`, or of a folder above it, is queued.
fn is_leaving_drive(tx: &Transaction<'_>, item: &SyncItem) -> rusqlite::Result<bool> {
    Ok(queued_at_or_above(tx, item, Operation::DeleteRemote, i64::MAX)?.is_some())
}

/// Whether the deletion of `item`, or of a folder above it, is queued, on Drive or here.
pub async fn is_leaving(conn: &Connection, item: &SyncItem) -> Result<bool> {
    let item = item.clone();
    conn.call(move |c| {
        let tx = c.transaction()?;
        Ok(is_leaving_drive(&tx, &item)?
            || queued_at_or_above(&tx, &item, Operation::DeleteLocal, i64::MAX)?.is_some())
    })
    .await
    .map_err(Into::into)
}

/// The first `op` queued for `item` or a folder above it, the topmost one, with that item.
/// Only those tried fewer than `max_attempts` times count.
fn queued_at_or_above(
    tx: &Transaction<'_>,
    item: &SyncItem,
    op: Operation,
    max_attempts: i64,
) -> rusqlite::Result<Option<(SyncItem, PendingOperation)>> {
    let path = &item.relative_path;
    let above = path.match_indices('/').map(|(end, _)| &path[..end]);
    for path in above.chain([path.as_str()]) {
        if let Some(row) = item_at(tx, item.mapping_id, path)?
            && let Some(op) = ops::queued(tx, row.id, op, max_attempts)?
        {
            return Ok(Some((row, op)));
        }
    }
    Ok(None)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::renames::tests::State;
    use crate::state::tests::{note_writes, writes};
    use crate::state::{items, renames};

    impl State {
        /// Whether `from` can be renamed to `to` as on Drive, those `gone` not being on
        /// disk. Nothing is changed when it has to wait.
        async fn settle(&self, from: &str, to: &str, gone: &[&str], settling: bool) -> bool {
            let conn = self.db.connection();
            let item = items::get_by_id(conn, self.id(from).await).await.unwrap();
            let gone: Vec<String> = gone.iter().map(|path| (*path).to_owned()).collect();
            let on_disk = move |path: &str| !gone.iter().any(|g| g == path);
            let before = self.rows().await;
            let settled = settle_clashes(conn, &item.unwrap(), to, settling, on_disk, 1)
                .await
                .unwrap();
            if matches!(settled, Settled::Waits(_)) {
                assert_eq!(self.rows().await, before);
            }
            settled == Settled::Free(Vec::new())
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
    async fn a_new_file_only_gives_its_name_to_a_file_no_other_item_has() {
        for (path, drive_id, expected) in [
            ("new", "found", true),
            ("new", "b", false),
            ("before", "found", false),
        ] {
            let s = State::new(&["b"]).await;
            let item = s.add("new", None, ItemState::PendingLocal).await;
            let conn = s.db.connection();
            let before = s.rows().await;
            let file = RemoteFile {
                id: drive_id.to_owned(),
                mime: String::new(),
                size: 1,
                md5: Some("theirs".to_owned()),
            };
            let given = give_name_to(conn, item, (path, "copy"), &file, 1).await;
            assert_eq!(given.unwrap(), expected);
            if expected {
                assert_eq!(s.conflicts().await, ["new, copy, found"]);
                let there = items::get_by_id(conn, s.id("new").await).await.unwrap();
                assert!(there.unwrap().is_import_pending());
                assert_eq!(s.id("copy").await, item);
            } else {
                assert_eq!(s.rows().await, before);
                let linked = renames::link_found(conn, item, drive_id, path).await;
                assert!(!linked.unwrap());
                assert_eq!(s.rows().await, before);
            }
        }
    }

    /// After a power loss, the row of the file replaced would pass for that of the one renamed.
    #[tokio::test]
    async fn the_row_of_a_replaced_file_is_gone_from_the_disk_first() {
        let s = State::new(&["a", "b"]).await;
        let conn = s.db.connection();
        note_writes(conn, "pending_operation").await;
        let keeper = s.id("a").await;
        merge_into(conn, s.mapping_id, keeper, "b", 1)
            .await
            .unwrap();
        assert_eq!(writes(conn).await, [("pending_operation".to_owned(), true)]);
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
    async fn a_file_that_cannot_be_downloaded_holds_nothing() {
        let s = State::new(&["d/", "e/", "e/x", "b"]).await;
        for path in ["d/x", "a"] {
            s.add(path, Some(path), ItemState::PendingLocal).await;
        }
        let conn = s.db.connection();
        for (from, new, to, taken) in [("d", "d/x", "e", "e/x"), ("a", "a", "b", "b")] {
            let item = items::get_by_id(conn, s.id(from).await)
                .await
                .unwrap()
                .unwrap();
            let on_disk = move |path: &str| path != new;
            let settled = settle_clashes(conn, &item, to, true, on_disk, 1);
            let in_the_way = vec![(s.id(new).await, taken.to_owned())];
            assert_eq!(settled.await.unwrap(), Settled::Free(in_the_way));
        }
    }

    #[tokio::test]
    async fn what_a_deleted_folder_contained_goes_with_it() {
        let s = State::new(&["d/", "d/k/", "d/k/x", "e/", "e/k/", "e/k/x"]).await;
        s.queue("d/k", Operation::DeleteRemote).await;
        assert!(s.settle("d", "e", &["d/k", "d/k/x"], true).await);
        assert_eq!(
            s.rows().await,
            [
                "(replaced) = d/k/: delete_remote",
                "d = d/: ",
                "e = e/: ",
                "e/k = e/k/: ",
                "e/k/x = e/k/x: ",
            ]
        );
    }

    #[tokio::test]
    async fn only_what_may_never_be_reported_gives_its_name_up() {
        for (from, to, gone, left) in [
            ("a", "b", "b", false),
            ("a", "doc", "doc", true),
            ("d", "e", "e", true),
            ("a", "e", "e", true),
        ] {
            let s = State::new(&["a", "b", "d/", "e/"]).await;
            s.add("doc", Some("doc"), ItemState::Skipped).await;
            assert!(!s.settle(from, to, &[gone], true).await, "{from} to {to}");
            assert_eq!(
                s.settle(from, to, &[gone], false).await,
                left,
                "{from} to {to}"
            );
            let is_known = s
                .rows()
                .await
                .iter()
                .any(|r| r.starts_with(&format!("{gone} =")));
            assert_eq!(is_known, !left, "{from} to {to}");
        }
    }

    impl State {
        /// Queue the rename of `from` to `to` made on Drive.
        async fn renamed_on_drive(&self, from: &str, to: &str) -> PendingOperation {
            let payload = ops::encode_payload(&RenamePayload {
                new_relative_path: to.to_owned(),
                folder_id: None,
                begun: false,
            });
            let (conn, id) = (self.db.connection(), self.id(from).await);
            let op = ops::enqueue(conn, id, Operation::RenameLocal, Some(&payload), 1);
            let op = op.await.unwrap();
            let due = conn.call(move |c| Ok(ops::queued(c, id, Operation::RenameLocal, 9)?));
            let due = due.await.unwrap().unwrap();
            assert_eq!(due.id, op);
            due
        }

        /// What `op` waits for: the operation and the item it is about.
        async fn waits_for(&self, op: &PendingOperation) -> Option<(Operation, String)> {
            self.waits_without(op, &[]).await
        }

        async fn waits_without(
            &self,
            op: &PendingOperation,
            stalled: &[OpId],
        ) -> Option<(Operation, String)> {
            let conn = self.db.connection();
            let other = to_run_before(conn, op, 9, stalled).await.unwrap()?;
            let item = items::get_by_id(conn, other.sync_item_id).await.unwrap();
            Some((other.op, item.unwrap().relative_path))
        }

        async fn give_up(&self) {
            let sql = "UPDATE pending_operation SET attempts = 9";
            let conn = self.db.connection();
            conn.call(move |c| Ok(c.execute(sql, [])?)).await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_rename_waits_for_what_frees_its_new_path() {
        use Operation::{DeleteLocal, DeleteRemote, Download, RenameLocal, RenameRemote, Upload};
        for (from, to, op, on, waits, waits_if_given_up) in [
            ("a", "b", Upload, "b", false, false),
            ("a", "b", DeleteRemote, "b", false, false),
            ("a", "b", DeleteLocal, "b", true, false),
            ("a", "b", RenameLocal, "b", true, false),
            // The new path of a file goes along with it.
            ("a", "b", RenameRemote, "b", false, false),
            ("d", "e", RenameRemote, "e", true, true),
            ("d", "e", DeleteLocal, "e", true, false),
            ("d", "e", DeleteLocal, "e/x", true, false),
            ("a", "e/x", DeleteLocal, "e", true, false),
            ("d", "e", Download, "new/x", false, false),
            ("new", "e", Download, "new/x", true, false),
            // The deletion of `e` waits for what is moved out of it.
            ("e/k", "e", DeleteLocal, "e", false, false),
            ("e/k", "e", DeleteLocal, "e/x", true, false),
        ] {
            let paths = ["a", "b", "d/", "d/x", "e/", "e/x", "e/k/", "e/k/x", "new/"];
            let s = State::new(&paths).await;
            s.add("new/x", Some("new/x"), ItemState::PendingLocal).await;
            let case = format!("{from} to {to}, {op:?} of {on}");
            s.queue(on, op).await;
            s.give_up().await;
            let rename = s.renamed_on_drive(from, to).await;
            let expected = |waits: bool| waits.then(|| (op, on.to_owned()));
            assert_eq!(
                s.waits_for(&rename).await,
                expected(waits_if_given_up),
                "{case}"
            );

            let sql = "UPDATE pending_operation SET attempts = 0";
            let conn = s.db.connection();
            conn.call(move |c| Ok(c.execute(sql, [])?)).await.unwrap();
            assert_eq!(s.waits_for(&rename).await, expected(waits), "{case}");

            let id = s.id(on).await;
            let queued = conn.call(move |c| Ok(ops::queued(c, id, op, 9)?));
            let stalled = queued.await.unwrap().unwrap().id;
            let waits_if_stalled = waits && op != Download;
            assert_eq!(
                s.waits_without(&rename, &[stalled]).await,
                expected(waits_if_stalled),
                "{case}"
            );
        }
    }

    #[tokio::test]
    async fn renames_that_wait_for_each_other_do_not() {
        let s = State::new(&["a", "b", "c", "d"]).await;
        let mut renames = Vec::new();
        for (from, to) in [("a", "b"), ("b", "c"), ("c", "a"), ("d", "a")] {
            renames.push(s.renamed_on_drive(from, to).await);
        }
        let mut waits = Vec::new();
        for rename in &renames {
            waits.push(s.waits_for(rename).await.map(|(_, on)| on));
        }
        assert_eq!(waits, [None, None, None, Some("a".to_owned())]);

        // `e` is trashed, but not `e/k`, which takes the name `d` gives up for that of `e`.
        let s = State::new(&["d/", "e/", "e/k/"]).await;
        s.queue("e", Operation::DeleteLocal).await;
        let d = s.renamed_on_drive("d", "e").await;
        let k = s.renamed_on_drive("e/k", "d").await;
        assert_eq!(s.waits_for(&d).await, None);
        assert_eq!(s.waits_for(&k).await, None);
    }

    #[tokio::test]
    async fn a_file_set_aside_takes_its_row_but_not_that_of_a_file_to_come() {
        let s = State::new(&["a", "b"]).await;
        s.add("new", Some("new"), ItemState::PendingLocal).await;
        s.add("unsent", None, ItemState::PendingLocal).await;
        s.add("doc", Some("doc"), ItemState::Skipped).await;
        for path in ["b", "doc"] {
            s.queue(path, Operation::RenameLocal).await;
        }
        let keeper = Some(s.id("a").await);
        for path in ["b", "new", "unsent", "unseen", "doc"] {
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
                "doc copy = doc: ",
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
                "doc, doc copy, a",
            ]
        );
    }

    /// The `rename_remote` queued for `path`, once set aside: whether each is in place.
    async fn renames_of(s: &State, path: &str) -> Vec<bool> {
        let (conn, id) = (s.db.connection(), s.id(path).await);
        conn.call(move |c| {
            let sql = "SELECT COALESCE(json_extract(payload, '$.in_place'), 0)
                       FROM pending_operation
                       WHERE sync_item_id = ?1 AND op = 'rename_remote' ORDER BY id";
            Ok(c.prepare(sql)?
                .query_map([id.0], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_file_set_aside_stays_in_its_folder_on_drive_unless_it_was_moved() {
        let s = State::new(&["a", "d/", "d/b", "k/", "moved"]).await;
        let (conn, keeper) = (s.db.connection(), Some(s.id("a").await));
        let aside = async |from: &str, to: &str| {
            set_aside(conn, s.mapping_id, keeper, from, to, 1)
                .await
                .unwrap();
        };
        aside("d/b", "d/b1").await;
        assert_eq!(renames_of(&s, "d/b1").await, [true]);
        aside("d/b1", "d/b2").await;
        assert_eq!(renames_of(&s, "d/b2").await, [true, true]);
        s.rename("d/b2", "k/b").await;
        assert_eq!(renames_of(&s, "k/b").await.last(), Some(&false));
        aside("k/b", "k/b3").await;
        assert_eq!(renames_of(&s, "k/b3").await.last(), Some(&false));

        s.rename("moved", "k/moved").await;
        aside("k/moved", "k/moved1").await;
        assert!(!renames_of(&s, "k/moved1").await.contains(&true));
        let legacy = crate::state::renames::queued_with_a_path(conn, s.mapping_id);
        assert_eq!(legacy.await.unwrap(), []);
    }

    #[tokio::test]
    async fn a_doc_set_aside_stays_while_its_name_is_taken() {
        let s = State::new(&["a", "b"]).await;
        s.add("doc", Some("doc"), ItemState::Skipped).await;
        let (conn, keeper) = (s.db.connection(), Some(s.id("a").await));
        for path in ["b", "doc"] {
            let copy = format!("{path} copy");
            set_aside(conn, s.mapping_id, keeper, path, &copy, 1)
                .await
                .unwrap();
        }
        let stays = async |item: &str, path: &str| {
            let item = items::get_by_id(conn, s.id(item).await).await.unwrap();
            stays_aside(conn, &item.unwrap(), path).await.unwrap()
        };
        assert!(!stays("doc copy", "doc").await);
        for path in ["b", "doc"] {
            s.add(path, Some("taken"), ItemState::Synced).await;
        }
        assert!(stays("doc copy", "doc").await);
        assert!(!stays("doc copy", "b").await);
        assert!(!stays("b copy", "b").await);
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
