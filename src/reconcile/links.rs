//! Symlinks that are not followed, where Drive has something.
//!
//! Such a link is never synced, and nothing is read, written or deleted through it. It does not
//! stand for the item whose path it has: it gives its name to what comes from Drive, and is no
//! deletion of what was synced there.

use std::path::Path;

use crate::config::SymlinkPolicy;
use crate::error::Result;
use crate::state::items::{self, ItemKind, ItemState};
use crate::state::mapping::MappingId;
use crate::state::ops::{self, Operation};
use crate::state::{Db, unix_now};
use crate::watch::classify_local;

use super::conflict;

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

/// Rename the link that [`find`] tells of, for something of Drive to be put at `path`. The
/// caller holds the rows still.
///
/// The files synced in a folder that the link took the place of are not on disk: they are
/// queued for download, or the next start-up scan would delete them on Drive. That folder is
/// created again when it is the one `path` is in.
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
    let row = items::get_by_relative_path(db.connection(), mapping_id, link).await?;
    download_below(db, mapping_id, link).await?;
    let (at, keeper) = (local_root.join(link), row.map(|row| row.id));
    conflict::move_aside(db, mapping_id, local_root, &at, keeper).await?;
    if link != path {
        tokio::fs::create_dir(&at).await?;
    }
    Ok(())
}

/// Queue the download of what was synced below `folder`, as for items that are new on Drive.
pub async fn download_below(db: &Db, mapping_id: MappingId, folder: &str) -> Result<()> {
    let conn = db.connection();
    let below = format!("{folder}/");
    for item in items::list_for_mapping(conn, mapping_id).await? {
        let is_synced = item.relative_path.starts_with(&below)
            && item.trashed_at.is_none()
            && item.state != ItemState::Skipped
            && !item.is_import_pending()
            && !ops::is_queued(conn, item.id, Operation::DeleteRemote).await?;
        if is_synced {
            download(db, &item).await?;
        }
    }
    Ok(())
}

/// Queue the download of `item`, which is synced and not on disk.
pub async fn download(db: &Db, item: &items::SyncItem) -> Result<()> {
    let conn = db.connection();
    let (op, payload) = match (item.kind, &item.remote_id, &item.md5) {
        (ItemKind::Dir, Some(_), _) => (Operation::CreateDirLocal, None),
        (ItemKind::File, Some(id), Some(md5)) => {
            let payload = ops::encode_payload(&ops::DownloadPayload {
                remote_id: id.clone(),
                size: item.size.unwrap_or(0),
                md5: md5.clone(),
            });
            (Operation::Download, Some(payload))
        }
        _ => return Ok(()),
    };
    if !ops::is_queued(conn, item.id, op).await? {
        ops::enqueue(conn, item.id, op, payload.as_deref(), unix_now()).await?;
    }
    items::set_state(conn, item.id, ItemState::PendingLocal).await
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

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
