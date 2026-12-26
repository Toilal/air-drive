//! Renames on disk that follow those made on Drive.
//!
//! A plain `rename` replaces what is at the destination. Here, a local file that already has
//! the name is kept:
//!
//! - with the same content, the two files become a single one;
//! - otherwise it is set aside as the local version of a conflict, the renamed item keeping
//!   the name as on Drive (see [`conflict::move_aside`]).
//!
//! A folder is merged into one that has its name, file by file.

use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use crate::config::SymlinkPolicy;
use crate::engine::staging::{self, FileState, is_there};
use crate::error::{Error, Result};
use crate::reconcile::{conflict, fingerprint, links};
use crate::state::items::{self, SyncItem};
use crate::state::mapping::MappingId;
use crate::state::ops::{self, Operation};
use crate::state::{Db, clashes, unix_now};

/// Rename `from` to `to` on disk, `from` keeping its row for the caller to move.
pub(super) async fn rename(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    from: &Path,
    to: &Path,
    symlinks: SymlinkPolicy,
) -> Result<()> {
    if from != to && is_there(from) && is_there(to) {
        make_way(db, mapping_id, local_root, from, to, symlinks).await?;
    }
    match tokio::fs::rename(from, to).await {
        // The destination holds something: a local folder of the same name, or a child
        // downloaded into the new path before its folder was renamed (#19).
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::DirectoryNotEmpty | ErrorKind::AlreadyExists
            ) =>
        {
            let merged = Box::pin(merge(db, mapping_id, local_root, from, to, symlinks)).await;
            // `NotFound` would tell the caller that `from` itself is gone.
            merged.map_err(|e| Error::Mapping(format!("{} is not merged yet: {e}", from.display())))
        }
        renamed => renamed.map_err(Error::Io),
    }
}

/// Move every entry of the folder `from` into `to`, then remove `from`.
async fn merge(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    from: &Path,
    to: &Path,
    symlinks: SymlinkPolicy,
) -> Result<()> {
    let mut entries = tokio::fs::read_dir(from).await?;
    while let Some(entry) = entries.next_entry().await? {
        let (from, to) = (entry.path(), to.join(entry.file_name()));
        let is_merged = entry.file_type().await?.is_dir()
            && to.is_dir()
            && !is_link(local_root, &to, symlinks)?;
        if is_merged {
            Box::pin(merge(db, mapping_id, local_root, &from, &to, symlinks)).await?;
        } else {
            Box::pin(rename(db, mapping_id, local_root, &from, &to, symlinks)).await?;
        }
    }
    staging::sync_folder(to).await;
    Ok(tokio::fs::remove_dir(from).await?)
}

/// Keep the local file at `to`, about to be replaced by the one at `from`. A folder on either
/// side is left: it is merged, or cannot be replaced. A link that is not followed is always set
/// aside.
async fn make_way(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    from: &Path,
    to: &Path,
    symlinks: SymlinkPolicy,
) -> Result<()> {
    if is_folder(to).await? || (is_folder(from).await? && !is_link(local_root, to, symlinks)?) {
        return Ok(());
    }
    if is_link(local_root, to, symlinks)? {
        let path = conflict::strip_root(to, local_root)?;
        let below = format!("{path}/");
        let is_replaced =
            |item: &SyncItem| item.relative_path == path || item.relative_path.starts_with(&below);
        links::download_again(db, mapping_id, is_replaced).await?;
    }
    let moved = row_at(db, mapping_id, local_root, from).await?;
    // A name that changes its case only, where the case does not tell two files apart.
    if is_same_file(from, to).await? && row_at(db, mapping_id, local_root, to).await?.is_none() {
        return Ok(());
    }
    let keeper = moved.map(|item| item.id);
    if !is_queued_at(db, mapping_id, local_root, from, Operation::Download).await?
        && !is_queued_at(db, mapping_id, local_root, to, Operation::Download).await?
        && !is_queued_at(db, mapping_id, local_root, to, Operation::RenameLocal).await?
        && have_same_content(from, to).await
    {
        let Some(keeper) = keeper else {
            return Ok(());
        };
        let path = conflict::strip_root(to, local_root)?;
        let conn = db.connection();
        return clashes::merge_into(conn, mapping_id, keeper, &path, unix_now()).await;
    }
    conflict::move_aside(db, mapping_id, local_root, to, keeper).await?;
    Ok(())
}

/// Whether a link that is not followed is at `path`.
fn is_link(local_root: &Path, path: &Path, symlinks: SymlinkPolicy) -> Result<bool> {
    let path = conflict::strip_root(path, local_root)?;
    Ok(links::find(local_root, &path, symlinks).is_some())
}

async fn is_folder(path: &Path) -> Result<bool> {
    Ok(tokio::fs::symlink_metadata(path).await?.is_dir())
}

async fn is_same_file(a: &Path, b: &Path) -> Result<bool> {
    let (a, b) = (
        tokio::fs::symlink_metadata(a).await?,
        tokio::fs::symlink_metadata(b).await?,
    );
    Ok((a.dev(), a.ino()) == (b.dev(), b.ino()))
}

async fn row_at(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    path: &Path,
) -> Result<Option<SyncItem>> {
    let path = conflict::strip_root(path, local_root)?;
    items::get_by_relative_path(db.connection(), mapping_id, &path).await
}

/// Whether `op` is queued for the item at `path`: with a [`Operation::Download`], what is on
/// disk there is not its last version; with a [`Operation::RenameLocal`], it has another name
/// on Drive.
async fn is_queued_at(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    path: &Path,
    op: Operation,
) -> Result<bool> {
    match row_at(db, mapping_id, local_root, path).await? {
        Some(item) => ops::is_queued(db.connection(), item.id, op).await,
        None => Ok(false),
    }
}

/// Whether two regular files are identical, the one at `replaced` staying the same while they
/// are compared. One that cannot be read is not.
async fn have_same_content(kept: &Path, replaced: &Path) -> bool {
    let size = |path: &Path| {
        let file = std::fs::symlink_metadata(path).ok()?;
        file.is_file().then_some(file.len())
    };
    let before = FileState::read(replaced);
    if size(kept).is_none() || size(kept) != size(replaced) {
        return false;
    }
    let (Ok(kept), Ok(found)) = (
        fingerprint::compute_local(kept).await,
        fingerprint::compute_local(replaced).await,
    ) else {
        return false;
    };
    kept == found && FileState::read(replaced) == before
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::items::{ItemKind, ItemState, NewSyncItem};
    use crate::state::{accounts, conflicts, mapping};

    struct Tree {
        root: tempfile::TempDir,
        _state: tempfile::TempDir,
        db: Db,
        mapping_id: MappingId,
    }

    impl Tree {
        /// Files on disk with their content, each known under its path as Drive id.
        async fn new(files: &[(&str, &str)]) -> Self {
            let (root, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let db = Db::open(&state.path().join("state.db")).await.unwrap();
            let conn = db.connection();
            let account = accounts::upsert(conn, "a@example.com", 1).await.unwrap();
            let mapping_id = mapping::upsert(conn, account, "/home/a", "root", None, None, 1)
                .await
                .unwrap();
            let tree = Self {
                root,
                _state: state,
                db,
                mapping_id,
            };
            for (path, content) in files {
                tree.write(path, content);
                tree.add(path).await;
            }
            tree
        }

        fn write(&self, path: &str, content: &str) {
            let path = self.root.path().join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        }

        async fn add(&self, path: &str) {
            let row = NewSyncItem {
                mapping_id: self.mapping_id,
                relative_path: path.to_owned(),
                kind: ItemKind::File,
                remote_id: Some(path.to_owned()),
                size: None,
                md5: None,
                local_inode: None,
                last_synced_at: 0,
                state: ItemState::Synced,
            };
            items::insert(self.db.connection(), &row).await.unwrap();
        }

        /// Rename on disk, then the rows.
        async fn rename(&self, from: &str, to: &str) -> Result<()> {
            let root = self.root.path();
            let (old, new) = (root.join(from), root.join(to));
            rename(
                &self.db,
                self.mapping_id,
                root,
                &old,
                &new,
                SymlinkPolicy::Skip,
            )
            .await?;
            items::rename_subtree(self.db.connection(), self.mapping_id, from, to).await
        }

        /// Each file on disk with its content and the Drive id of its row. The time in the
        /// name of a conflict copy is left out.
        async fn files(&self) -> Vec<(String, String, Option<String>)> {
            let mut files = Vec::new();
            for file in files_in(self.root.path()) {
                let path = conflict::strip_root(&file, self.root.path()).unwrap();
                let row = row_at(&self.db, self.mapping_id, self.root.path(), &file)
                    .await
                    .unwrap();
                let content = std::fs::read_to_string(&file).unwrap();
                files.push((without_time(&path), content, row.and_then(|r| r.remote_id)));
            }
            files.sort();
            files
        }

        async fn conflicts(&self) -> Vec<(String, String)> {
            conflicts::list_unresolved(self.db.connection())
                .await
                .unwrap()
                .into_iter()
                .map(|c| {
                    let copy = without_time(&c.conflict_relative_path);
                    (c.original_relative_path, copy)
                })
                .collect()
        }
    }

    fn files_in(dir: &Path) -> Vec<std::path::PathBuf> {
        let mut out = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            match entry.path() {
                path if path.is_dir() => out.extend(files_in(&path)),
                path => out.push(path),
            }
        }
        out
    }

    fn without_time(path: &str) -> String {
        match path.split_once(".conflict-") {
            Some((stem, rest)) => format!("{stem}.conflict{}", &rest["20260101T000000Z".len()..]),
            None => path.to_owned(),
        }
    }

    fn file(path: &str, content: &str, id: &str) -> (String, String, Option<String>) {
        let id = (!id.is_empty()).then(|| id.to_owned());
        (path.to_owned(), content.to_owned(), id)
    }

    fn pair(original: &str, copy: &str) -> (String, String) {
        (original.to_owned(), copy.to_owned())
    }

    #[tokio::test]
    async fn a_folder_is_merged_file_by_file() {
        let t = Tree::new(&[
            ("d/same", "1"),
            ("d/sub/x.txt", "drive"),
            ("d/sub/own", "2"),
            ("d/only/y", "3"),
            ("e/sub/x.txt", "local"),
            ("e/other", "4"),
        ])
        .await;
        t.write("e/same", "1");
        t.rename("d", "e").await.unwrap();
        assert_eq!(
            t.files().await,
            [
                file("e/only/y", "3", "d/only/y"),
                file("e/other", "4", "e/other"),
                file("e/same", "1", "d/same"),
                file("e/sub/own", "2", "d/sub/own"),
                file("e/sub/x.conflict.txt", "local", "e/sub/x.txt"),
                file("e/sub/x.txt", "drive", "d/sub/x.txt"),
            ]
        );
        assert_eq!(
            t.conflicts().await,
            [pair("e/sub/x.txt", "e/sub/x.conflict.txt")]
        );
        assert!(!t.root.path().join("d").exists());
    }

    #[tokio::test]
    async fn files_set_aside_within_a_second_do_not_replace_each_other() {
        let t = Tree::new(&[("a", "1"), ("b", "2"), ("c", "3"), ("n", "4")]).await;
        for from in ["a", "b", "c"] {
            t.rename(from, "n").await.unwrap();
        }
        let expected = [
            file("n", "3", "c"),
            file("n.conflict", "1", "a"),
            file("n.conflict", "2", "b"),
            file("n.conflict", "4", "n"),
        ];
        assert_eq!(t.files().await, expected);
    }

    #[tokio::test]
    async fn the_folders_that_get_the_content_of_another_one_are_synced() {
        let t = Tree::new(&[("d/a.txt", "a"), ("d/sub/b.txt", "b")]).await;
        for path in ["e/c.txt", "e/sub/d.txt"] {
            t.write(path, "there");
        }
        t.rename("d", "e").await.unwrap();
        let mut synced = crate::engine::staging::tests::synced_in(t.root.path());
        synced.sort();
        assert_eq!(synced, ["e", "e/sub"]);
    }

    /// Rename `a` over `b`, which has the same content, with `op` queued for `on`.
    async fn rename_over_a_duplicate(
        op: Operation,
        on: &str,
    ) -> Vec<(String, String, Option<String>)> {
        let t = Tree::new(&[("a", "1"), ("b", "1")]).await;
        let conn = t.db.connection();
        let item = items::get_by_relative_path(conn, t.mapping_id, on);
        let id = item.await.unwrap().unwrap().id;
        ops::enqueue(conn, id, op, None, 0).await.unwrap();
        t.rename("a", "b").await.unwrap();
        t.files().await
    }

    #[tokio::test]
    async fn only_files_with_the_same_last_version_and_name_are_duplicates() {
        let one = vec![file("b", "1", "a")];
        let both = vec![file("b", "1", "a"), file("b.conflict", "1", "b")];
        for (op, on, expected) in [
            (Operation::Upload, "a", &one),
            (Operation::Upload, "b", &one),
            (Operation::Download, "a", &both),
            (Operation::Download, "b", &both),
            (Operation::RenameLocal, "a", &one),
            (Operation::RenameLocal, "b", &both),
        ] {
            let files = rename_over_a_duplicate(op, on).await;
            assert_eq!(files, *expected, "{op:?} of {on}");
        }
    }

    #[tokio::test]
    async fn a_file_the_daemon_has_not_seen_is_kept() {
        let t = Tree::new(&[("d/a", "drive")]).await;
        t.write("d/b", "new in d");
        t.write("e/a", "new in e");
        t.write("e/b", "new in e");
        t.rename("d", "e").await.unwrap();
        let expected = [
            file("e/a", "drive", "d/a"),
            file("e/a.conflict", "new in e", ""),
            file("e/b", "new in d", ""),
            file("e/b.conflict", "new in e", ""),
        ];
        assert_eq!(t.files().await, expected);
        assert_eq!(t.conflicts().await, [pair("e/a", "e/a.conflict")]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlink_is_set_aside_even_to_the_same_content() {
        let t = Tree::new(&[("a", "1"), ("c", "1")]).await;
        let root = t.root.path();
        std::os::unix::fs::symlink(root.join("c"), root.join("b")).unwrap();
        t.rename("a", "b").await.unwrap();
        let links = files_in(root).into_iter().filter(|path| path.is_symlink());
        assert_eq!(links.count(), 1);
        assert_eq!(t.conflicts().await, [pair("b", "b.conflict")]);
    }

    /// Two hard links stand for the two names a file has where the case does not matter.
    #[tokio::test]
    async fn a_file_does_not_clash_with_itself() {
        for (is_known, conflicts) in [(false, 0), (true, 1)] {
            let t = Tree::new(&[("a", "1")]).await;
            let root = t.root.path();
            std::fs::hard_link(root.join("a"), root.join("A")).unwrap();
            if is_known {
                t.add("A").await;
            }
            let conn = t.db.connection();
            let item = items::get_by_relative_path(conn, t.mapping_id, "a");
            let id = item.await.unwrap().unwrap().id;
            ops::enqueue(conn, id, Operation::Download, None, 0)
                .await
                .unwrap();
            t.rename("a", "A").await.unwrap();
            assert_eq!(t.conflicts().await.len(), conflicts);
            assert!(root.join("A").exists());
        }
    }

    #[tokio::test]
    async fn nothing_is_changed_when_the_rows_cannot_follow() {
        let t = Tree::new(&[("a", "1"), ("b", "2")]).await;
        let before = t.files().await;
        let sql = "CREATE TRIGGER stop BEFORE INSERT ON conflict_record
                   BEGIN SELECT RAISE(ABORT, 'stopped'); END";
        let conn = t.db.connection();
        conn.call(move |c| Ok(c.execute_batch(sql)?)).await.unwrap();
        t.rename("a", "b").await.unwrap_err();
        assert_eq!(t.files().await, before);
    }
}
