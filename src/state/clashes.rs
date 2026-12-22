//! Renames made on Drive to a path another item has here.
//!
//! The renamed item takes the path. What the other one becomes depends on what is on disk
//! and on what is queued for it: see [`settle_clashes`], [`merge_into`] and [`set_aside`].

use rusqlite::Transaction;
use tokio_rusqlite::Connection;

use crate::error::Result;
use crate::state::conflicts;
use crate::state::items::{ItemId, ItemKind, ItemState, SyncItem};
use crate::state::mapping::MappingId;
use crate::state::ops::Operation;
use crate::state::renames::{delete, follow, has_op, is_below, item_at, replace, subtree};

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::items;
    use crate::state::renames::tests::State;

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
