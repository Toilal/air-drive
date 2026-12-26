//! `conflict_record` table — open conflicts surfaced by the status command — and
//! `conflict_rename` table — the renames made for a conflict that is not recorded yet.

use rusqlite::{Transaction, params};
use tokio_rusqlite::Connection;

use crate::error::Result;
use crate::state::items::ItemId;
use crate::state::mapping::MappingId;
use crate::state::synced;

/// Strongly-typed primary key for a [`ConflictRecord`] row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConflictId(pub i64);

/// Snapshot of a `conflict_record` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictRecord {
    /// Primary key.
    pub id: ConflictId,
    /// Item that kept the canonical name (the remote version, per the Q2 clarification).
    pub sync_item_id: ItemId,
    /// Canonical relative path retained.
    pub original_relative_path: String,
    /// Companion `.conflict-…` path holding the local-side version.
    pub conflict_relative_path: String,
    /// When the conflict was detected (Unix epoch seconds).
    pub detected_at: i64,
}

/// Open a new conflict record, synced to the disk for the file to be renamed next.
pub async fn insert(
    conn: &Connection,
    sync_item_id: ItemId,
    original_relative_path: &str,
    conflict_relative_path: &str,
    detected_at: i64,
) -> Result<ConflictId> {
    let original = original_relative_path.to_owned();
    let conflict = conflict_relative_path.to_owned();
    conn.call(move |c| {
        synced(c, |c| {
            c.execute(
                "INSERT INTO conflict_record
                    (sync_item_id, original_relative_path, conflict_relative_path, detected_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![sync_item_id.0, original, conflict, detected_at],
            )?;
            Ok(ConflictId(c.last_insert_rowid()))
        })
    })
    .await
    .map_err(Into::into)
}

/// List every unresolved conflict in deterministic order (oldest first).
pub async fn list_unresolved(conn: &Connection) -> Result<Vec<ConflictRecord>> {
    conn.call(|c| {
        let mut stmt = c.prepare(
            "SELECT id, sync_item_id, original_relative_path, conflict_relative_path, detected_at
             FROM conflict_record
             ORDER BY detected_at ASC, id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(ConflictRecord {
                id: ConflictId(row.get(0)?),
                sync_item_id: ItemId(row.get(1)?),
                original_relative_path: row.get(2)?,
                conflict_relative_path: row.get(3)?,
                detected_at: row.get(4)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    })
    .await
    .map_err(Into::into)
}

/// Note that the local file at `original` is about to be renamed to `copy`, for a conflict
/// recorded once it is. It is synced to the disk.
pub async fn note_rename(
    conn: &Connection,
    mapping_id: MappingId,
    original: &str,
    copy: &str,
) -> Result<()> {
    let (original, copy) = (original.to_owned(), copy.to_owned());
    conn.call(move |c| {
        synced(c, |c| {
            c.execute(
                "INSERT OR REPLACE INTO conflict_rename
                    (mapping_id, original_relative_path, conflict_relative_path)
                 VALUES (?1, ?2, ?3)",
                params![mapping_id.0, original, copy],
            )?;
            Ok(())
        })
    })
    .await
    .map_err(Into::into)
}

/// The renames noted whose conflict is not recorded: the path of each file and that of its copy.
pub async fn noted_renames(
    conn: &Connection,
    mapping_id: MappingId,
) -> Result<Vec<(String, String)>> {
    conn.call(move |c| {
        let mut stmt = c.prepare(
            "SELECT original_relative_path, conflict_relative_path FROM conflict_rename
             WHERE mapping_id = ?1 ORDER BY rowid",
        )?;
        let rows = stmt.query_map([mapping_id.0], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    })
    .await
    .map_err(Into::into)
}

/// Forget the rename noted to `copy`.
pub async fn forget_rename(conn: &Connection, mapping_id: MappingId, copy: &str) -> Result<()> {
    let copy = copy.to_owned();
    conn.call(move |c| Ok(forget_noted(c, mapping_id, &copy)?))
        .await
        .map_err(Into::into)
}

/// [`forget_rename`], in the transaction that records the conflict.
pub(super) fn forget_noted(
    c: &rusqlite::Connection,
    mapping_id: MappingId,
    copy: &str,
) -> rusqlite::Result<()> {
    c.execute(
        "DELETE FROM conflict_rename WHERE mapping_id = ?1 AND conflict_relative_path = ?2",
        params![mapping_id.0, copy],
    )?;
    Ok(())
}

/// Give the files of the open conflicts their new path when `from` is renamed to `to`: one
/// of them, or a folder above. A file renamed over the other one resolves the conflict.
pub(super) fn follow(
    tx: &Transaction<'_>,
    mapping_id: MappingId,
    from: &str,
    to: &str,
) -> rusqlite::Result<()> {
    for path in ["original_relative_path", "conflict_relative_path"] {
        tx.execute(
            &format!(
                "UPDATE conflict_record SET {path} = ?1 || substr({path}, length(?2) + 1)
                 WHERE ({path} = ?2 OR substr({path}, 1, length(?3)) = ?3)
                   AND sync_item_id IN (SELECT id FROM sync_item WHERE mapping_id = ?4)"
            ),
            params![to, from, format!("{from}/"), mapping_id.0],
        )?;
    }
    tx.execute(
        "DELETE FROM conflict_record WHERE original_relative_path = conflict_relative_path",
        [],
    )?;
    Ok(())
}

/// Open the conflict of `original`, the name `keeper` is about to take, and `copy`, in place
/// of the one these two files may already have. `holder` is the item it is closed with.
pub(super) fn reopen(
    tx: &Transaction<'_>,
    holder: ItemId,
    keeper: ItemId,
    original: &str,
    copy: &str,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM conflict_record
         WHERE EXISTS (
            SELECT 1 FROM sync_item WHERE id = ?1
              AND ((original_relative_path = relative_path AND conflict_relative_path = ?2)
                OR (original_relative_path = ?2 AND conflict_relative_path = relative_path)))",
        params![keeper.0, copy],
    )?;
    tx.execute(
        "INSERT INTO conflict_record
            (sync_item_id, original_relative_path, conflict_relative_path, detected_at)
         VALUES (?1, ?2, ?3, ?4)",
        params![holder.0, original, copy, now],
    )?;
    Ok(())
}

/// Whether the conflict of `original` and `copy` is open.
pub(super) fn is_open(tx: &Transaction<'_>, original: &str, copy: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM conflict_record
                        WHERE original_relative_path = ?1 AND conflict_relative_path = ?2)",
        params![original, copy],
        |r| r.get(0),
    )
}

/// Have the open conflicts of `from` held by `to`.
pub(super) fn hand_over(tx: &Transaction<'_>, from: ItemId, to: ItemId) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE conflict_record SET sync_item_id = ?1 WHERE sync_item_id = ?2",
        params![to.0, from.0],
    )?;
    Ok(())
}

/// Remove a resolved conflict.
pub async fn delete(conn: &Connection, id: ConflictId) -> Result<()> {
    conn.call(move |c| {
        c.execute("DELETE FROM conflict_record WHERE id = ?1", params![id.0])?;
        Ok(())
    })
    .await
    .map_err(Into::into)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::state::Db;
    use crate::state::items::{ItemKind, ItemState, NewSyncItem};
    use crate::state::tests::open_temp;
    use crate::state::{accounts, items, mapping};

    pub(crate) async fn open_temp_with_item() -> (tempfile::TempDir, Db, ItemId) {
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
                state: ItemState::Conflict,
            },
        )
        .await
        .unwrap();
        (tmp, db, item_id)
    }

    #[tokio::test]
    async fn insert_list_delete() {
        let (_tmp, db, item_id) = open_temp_with_item().await;
        let cid = insert(
            db.connection(),
            item_id,
            "doc.txt",
            "doc.conflict-20260517T123000Z.txt",
            42,
        )
        .await
        .unwrap();

        let list = list_unresolved(db.connection()).await.unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].id, cid);
        assert_eq!(list[0].original_relative_path, "doc.txt");

        delete(db.connection(), cid).await.unwrap();
        assert!(list_unresolved(db.connection()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn list_orders_by_detected_at() {
        let (_tmp, db, item_id) = open_temp_with_item().await;
        insert(db.connection(), item_id, "a", "a.conflict", 200)
            .await
            .unwrap();
        insert(db.connection(), item_id, "b", "b.conflict", 100)
            .await
            .unwrap();
        let list = list_unresolved(db.connection()).await.unwrap();
        let paths: Vec<_> = list
            .iter()
            .map(|c| c.original_relative_path.as_str())
            .collect();
        assert_eq!(paths, vec!["b", "a"]);
    }

    /// The open conflict of `d/a` and `copy`, after renaming `from` to `to`.
    async fn after_renaming(copy: &str, from: &str, to: &str) -> Option<(String, String)> {
        let (_tmp, db, item_id) = open_temp_with_item().await;
        let conn = db.connection();
        insert(conn, item_id, "d/a", copy, 1).await.unwrap();
        let (from, to) = (from.to_owned(), to.to_owned());
        conn.call(move |c| {
            let tx = c.transaction()?;
            follow(&tx, MappingId(1), &from, &to)?;
            Ok(tx.commit()?)
        })
        .await
        .unwrap();
        let open = list_unresolved(conn).await.unwrap().pop()?;
        Some((open.original_relative_path, open.conflict_relative_path))
    }

    #[tokio::test]
    async fn a_conflict_follows_its_files_and_the_folders_above() {
        for (from, to, original, copy) in [
            ("d", "é", "é/a", "é/a.copy"),
            ("d", "d/d", "d/d/a", "d/d/a.copy"),
            ("d/a", "b", "b", "d/a.copy"),
            ("d/a.copy", "x/c", "d/a", "x/c"),
            ("D", "e", "d/a", "d/a.copy"),
            ("d/a.c", "e", "d/a", "d/a.copy"),
        ] {
            let open = after_renaming("d/a.copy", from, to).await.unwrap();
            assert_eq!(open, (original.to_owned(), copy.to_owned()), "{from}");
        }
    }

    #[tokio::test]
    async fn a_copy_in_another_folder_does_not_follow() {
        let open = after_renaming("k/copy", "d", "e").await.unwrap();
        assert_eq!(open, ("e/a".to_owned(), "k/copy".to_owned()));
    }

    #[tokio::test]
    async fn a_file_renamed_over_the_other_one_closes_the_conflict() {
        for (from, to) in [("d/a.copy", "d/a"), ("d/a", "d/a.copy")] {
            assert_eq!(after_renaming("d/a.copy", from, to).await, None, "{from}");
        }
    }
}
