//! Symlinks that are not followed, where Drive has something.
//!
//! Such a link is never synced, and nothing is read, written or deleted through it. It does not
//! stand for the item whose path it has: it gives its name to what comes from Drive, and is no
//! deletion of what was synced there.

use std::path::Path;

use crate::config::SymlinkPolicy;
use crate::engine::staging::sync_folder_of;
use crate::error::Result;
use crate::state::items::{self, ItemKind, ItemState, SyncItem};
use crate::state::mapping::MappingId;
use crate::state::ops::{self, Operation};
use crate::state::{Db, unix_now};
use crate::watch::classify_local;

use super::{conflict, shortcut};

/// The paths of the symlinks on the way to `path`, itself included, from the top.
fn on_the_way<'a>(local_root: &'a Path, path: &'a str) -> impl Iterator<Item = &'a str> {
    let folders = path.match_indices('/').map(|(end, _)| &path[..end]);
    folders
        .chain([path])
        .filter(|path| local_root.join(path).is_symlink())
}

/// Whether `path`, relative to `local_root`, or a folder above it, is a symlink, followed or not.
pub fn is_linked(local_root: &Path, path: &str) -> bool {
    on_the_way(local_root, path).next().is_some()
}

/// The symlink that is not followed at `path`, or above it: what it leads to is not what Drive
/// has there.
pub fn find<'a>(local_root: &'a Path, path: &'a str, symlinks: SymlinkPolicy) -> Option<&'a str> {
    on_the_way(local_root, path)
        .find(|link| classify_local(&local_root.join(link), local_root, symlinks).is_none())
}

/// Whether a folder above `path` is a symlink that is not followed.
pub fn is_below(local_root: &Path, path: &str, symlinks: SymlinkPolicy) -> bool {
    find(local_root, path, symlinks).is_some_and(|link| link != path)
}

/// Rename the link that [`find`] tells of, for something of Drive to be put at `path`. The
/// caller holds the rows still.
///
/// When `path` is below the link, a folder takes the place of the link. What was synced there is
/// [to be downloaded](download_again).
pub async fn move_aside(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    path: &str,
    symlinks: SymlinkPolicy,
) -> Result<()> {
    let Some(link) = find(local_root, path, symlinks) else {
        return Ok(());
    };
    let below = format!("{link}/");
    download_again(db, mapping_id, |item| {
        item.relative_path.starts_with(&below)
    })
    .await?;
    let row = items::get_by_relative_path(db.connection(), mapping_id, link).await?;
    let (at, keeper) = (local_root.join(link), row.map(|row| row.id));
    conflict::move_aside(db, mapping_id, local_root, &at, keeper).await?;
    if link != path {
        tokio::fs::create_dir(&at).await?;
        sync_folder_of(&at).await;
    }
    Ok(())
}

/// Take the items `is_replaced` tells of for what they are once a link has taken
/// their place: not on disk. Those of Drive are queued to be written there again, as if they
/// were new, and the others are forgotten.
///
/// Until then, no deletion found at their path is theirs. An item that is being deleted, or whose
/// folder is, stays so.
pub async fn download_again(
    db: &Db,
    mapping_id: MappingId,
    is_replaced: impl Fn(&SyncItem) -> bool,
) -> Result<()> {
    let conn = db.connection();
    let rows = items::list_for_mapping(conn, mapping_id).await?;
    if !rows.iter().any(&is_replaced) {
        return Ok(());
    }
    let mut deleted: Vec<String> = Vec::new();
    for item in rows {
        let path = &item.relative_path;
        if ops::is_queued(conn, item.id, Operation::DeleteRemote).await? {
            deleted.push(format!("{path}/"));
            continue;
        }
        if !is_replaced(&item)
            || item.trashed_at.is_some()
            || deleted.iter().any(|folder| path.starts_with(folder))
            || ops::is_local_delete_pending(conn, mapping_id, path).await?
        {
            continue;
        }
        let Some(remote_id) = &item.remote_id else {
            items::delete(conn, item.id).await?;
            continue;
        };
        let (op, payload) = match (item.kind, &item.md5) {
            (ItemKind::Dir, _) => (Operation::CreateDirLocal, None),
            (ItemKind::File, Some(md5)) if item.state != ItemState::Skipped => {
                let payload = ops::DownloadPayload {
                    remote_id: remote_id.clone(),
                    size: item.size.unwrap_or(0),
                    md5: md5.clone(),
                };
                (Operation::Download, Some(ops::encode_payload(&payload)))
            }
            (ItemKind::File, _) => {
                let Some(mime) = shortcut::mime_of(path) else {
                    continue;
                };
                let content = shortcut::content(mime, remote_id);
                let payload = ops::encode_payload(&ops::ShortcutPayload { content });
                (Operation::WriteShortcut, Some(payload))
            }
        };
        if !ops::is_queued(conn, item.id, op).await? {
            ops::enqueue(conn, item.id, op, payload.as_deref(), unix_now()).await?;
        }
        if item.state != ItemState::Skipped {
            items::set_state(conn, item.id, ItemState::PendingLocal).await?;
        }
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::engine::staging::tests::synced_in;
    use crate::state::conflicts;
    use std::os::unix::fs::symlink;

    #[tokio::test]
    async fn the_folder_that_replaces_a_link_is_synced_like_the_rename_of_the_link() {
        for (path, synced) in [("d", vec![""]), ("d/a.txt", vec!["", ""])] {
            let (tmp, db, item) = conflicts::tests::open_temp_with_item().await;
            let item = items::get_by_id(db.connection(), item).await.unwrap();
            let root = tmp.path().join("root");
            std::fs::create_dir(&root).unwrap();
            symlink("gone", root.join("d")).unwrap();
            let mapping_id = item.unwrap().mapping_id;
            move_aside(&db, mapping_id, &root, path, SymlinkPolicy::Skip)
                .await
                .unwrap();
            assert_eq!(root.join("d").is_dir(), path != "d");
            assert_eq!(synced_in(&root), synced, "{path}");
        }
    }

    #[test]
    fn the_first_link_that_is_not_followed_is_found() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        std::fs::create_dir_all(root.join("d/e")).unwrap();
        std::fs::create_dir(tmp.path().join("outside")).unwrap();
        symlink(root.join("d"), root.join("in")).unwrap();
        symlink(tmp.path().join("outside"), root.join("d/out")).unwrap();
        symlink("gone", root.join("d/e/dangling")).unwrap();
        for (path, skip, follow) in [
            ("d/e", None, None),
            ("d/a.txt", None, None),
            ("in/a.txt", Some("in"), None),
            ("in/out/a.txt", Some("in"), Some("in/out")),
            ("d/out/f/a.txt", Some("d/out"), Some("d/out")),
            ("d/e/dangling", Some("d/e/dangling"), Some("d/e/dangling")),
        ] {
            assert_eq!(find(&root, path, SymlinkPolicy::Skip), skip, "{path}");
            assert_eq!(find(&root, path, SymlinkPolicy::Follow), follow, "{path}");
            assert_eq!(is_linked(&root, path), skip.is_some(), "{path}");
        }
    }
}
