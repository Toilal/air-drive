//! What changed in the synced folder without an event, while the daemon runs.
//!
//! The comparison is that of [`super::startup_local_scan`], but operations run meanwhile, and
//! events come: it changes nothing, and gives the events that are missing.

use std::collections::{BTreeSet, HashSet};
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use globset::GlobSet;

use crate::config::SymlinkPolicy;
use crate::error::{Error, Result};
use crate::state::Db;
use crate::state::items::{self, ItemId, ItemKind, ItemState, SyncItem};
use crate::state::mapping::MappingId;
use crate::state::ops::{self, Operation};
use crate::state::unix_now;
use crate::watch::{LocalKind, WatchEvent, classify_local};

use super::{
    Listing, LocalEntry, collect_entry, deletion_is_to_queue, fingerprint_if_there, is_at_or_below,
    is_ignored, links, relative_path, shortcut, walk_what_is_readable,
};

/// What [`Missed::find`] finds.
#[derive(Debug, Default)]
pub struct Found {
    /// The missing events.
    pub events: Vec<WatchEvent>,
    /// The items that a link that is not followed took the place of.
    pub replaced: HashSet<ItemId>,
}

/// Compares the synced folder with its rows.
pub struct Missed<'a> {
    db: &'a Db,
    mapping_id: MappingId,
    local_root: &'a Path,
    ignore: GlobSet,
    symlinks: SymlinkPolicy,
}

impl<'a> Missed<'a> {
    /// `ignore_patterns` are those of the watcher.
    pub fn new(
        db: &'a Db,
        mapping_id: MappingId,
        local_root: &'a Path,
        ignore_patterns: &[String],
        symlinks: SymlinkPolicy,
    ) -> Result<Self> {
        Ok(Self {
            db,
            mapping_id,
            local_root,
            ignore: crate::watch::build_ignore_matcher(ignore_patterns)?,
            symlinks,
        })
    }

    /// The events that tell how the disk differs from the rows. An event that is still to be
    /// applied, or an operation that runs, can explain it too: see [`Self::is_still_true`].
    pub async fn find(&self) -> Result<Found> {
        let (root, symlinks) = (self.local_root.to_path_buf(), self.symlinks);
        let listing = list(move || walk_what_is_readable(&root, symlinks)).await?;
        self.compare(listing, None).await
    }

    /// Do the same in `folders`, just renamed, whose rows have followed. One that is not there any
    /// more is left to the event that tells why. Only the files that [`may_have_changed`] are read.
    pub async fn find_in(&self, folders: BTreeSet<PathBuf>) -> Result<Found> {
        let (root, symlinks) = (self.local_root.to_path_buf(), self.symlinks);
        let listed = list(move || list_folders(&root, folders, symlinks)).await?;
        self.compare(listed.0, Some(&listed.1)).await
    }

    /// Compare `listing` with the rows, those at or below `tops` only if any.
    async fn compare(&self, listing: Listing, tops: Option<&HashSet<String>>) -> Result<Found> {
        for (folder, error) in &listing.unreadable {
            tracing::warn!(%folder, %error, "what changed in this folder is not looked for");
        }

        let is_ignored_file =
            |entry: &LocalEntry| !entry.is_dir && is_ignored(&self.ignore, &entry.relative_path);
        let compared = listing.entries.iter().filter(|e| !is_ignored_file(e));
        let paths = compared.map(|e| e.relative_path.as_str());
        let listed: HashSet<&str> = paths.collect();
        let mut found = Vec::new();
        let mut new_folders = HashSet::new();
        for entry in &listing.entries {
            let path = &entry.relative_path;
            // The event of a new folder is for all that it holds, as is its creation once the
            // file it replaced is deleted.
            if is_at_or_below(path, &new_folders) || is_ignored_file(entry) {
                continue;
            }
            let event = self.change_of(entry, tops.is_some()).await?;
            let is_new = matches!(event, Some(WatchEvent::Created(_) | WatchEvent::Deleted(_)));
            if entry.is_dir && is_new {
                new_folders.insert(path.clone());
            }
            found.extend(event);
        }
        let mut replaced = HashSet::new();
        for item in items::list_for_mapping(self.db.connection(), self.mapping_id).await? {
            if tops.is_some_and(|tops| !is_at_or_below(&item.relative_path, tops)) {
                continue;
            }
            if self.is_replaced_by_link(&item) {
                replaced.insert(item.id);
            }
            let is_listed = listed.contains(item.relative_path.as_str());
            if !is_listed && self.is_deleted(&item).await? {
                found.push(self.deletion_of(&item));
            }
        }
        Ok(Found {
            events: found,
            replaced,
        })
    }

    /// Whether an event of [`Self::find`] is still to be reported. The caller holds the rows still,
    /// and the disk where operations change it.
    pub async fn is_still_true(&self, event: &WatchEvent) -> Result<bool> {
        let path = event.path();
        if !matches!(event, WatchEvent::Deleted(_) | WatchEvent::DeletedIfDir(_)) {
            return Ok(std::fs::symlink_metadata(path).is_ok());
        }
        let path = relative_path(self.local_root, path)?;
        let conn = self.db.connection();
        match items::get_by_relative_path(conn, self.mapping_id, &path).await? {
            Some(item) => self.is_deleted(&item).await,
            None => Ok(false),
        }
    }

    /// Have those of the `replaced` items that still are downloaded again, next to the link. The
    /// caller holds the rows still, once all the events of what happened before [`Self::find`]
    /// are applied: an item can have been renamed before the link took its name.
    pub async fn download_replaced(&self, replaced: &HashSet<ItemId>) -> Result<()> {
        let is_replaced =
            |item: &SyncItem| replaced.contains(&item.id) && self.is_replaced_by_link(item);
        links::download_again(self.db, self.mapping_id, is_replaced).await
    }

    fn is_replaced_by_link(&self, item: &SyncItem) -> bool {
        let path = &item.relative_path;
        links::find(self.local_root, path, self.symlinks).is_some()
            && (item.kind == ItemKind::Dir || !is_ignored(&self.ignore, path))
    }

    /// A file whose name is ignored may be in the place of a folder, and is not to be sent.
    fn deletion_of(&self, item: &SyncItem) -> WatchEvent {
        let path = self.local_root.join(&item.relative_path);
        if item.kind == ItemKind::Dir && is_ignored(&self.ignore, &item.relative_path) {
            WatchEvent::DeletedIfDir(path)
        } else {
            WatchEvent::Deleted(path)
        }
    }

    /// With `by_date`, a file that cannot have changed since it was synced is not read.
    async fn change_of(&self, entry: &LocalEntry, by_date: bool) -> Result<Option<WatchEvent>> {
        let conn = self.db.connection();
        let path = &entry.relative_path;
        let abs = self.local_root.join(path);
        let item = match items::get_by_relative_path(conn, self.mapping_id, path).await? {
            Some(item) if entry.is_dir || item.trashed_at.is_none() => item,
            _ => return Ok(Some(WatchEvent::Created(abs))),
        };
        if item.state == ItemState::Skipped {
            let is_kept = !entry.is_dir
                && ops::is_queued(conn, item.id, Operation::DeleteRemote).await?
                && shortcut::is_back(&item, &abs).await;
            return Ok(is_kept.then_some(WatchEvent::Modified(abs)));
        }
        if entry.is_dir != (item.kind == ItemKind::Dir) {
            let is_deleted = self.is_deleted(&item).await?;
            return Ok(is_deleted.then_some(WatchEvent::Deleted(abs)));
        }
        let is_to_read = !entry.is_dir
            && (!by_date
                || std::fs::metadata(&abs).is_ok_and(|file| {
                    may_have_changed(file.ctime(), item.last_synced_at, unix_now())
                }));
        let is_changed = is_to_read
            && match fingerprint_if_there(&abs).await {
                Ok(Some((size, md5))) => item.md5 != Some(md5) || item.size != Some(size),
                Ok(None) => return Ok(None),
                Err(e) => {
                    tracing::warn!(path = %abs.display(), error = %e, "cannot be compared");
                    return Ok(None);
                }
            };
        // What is there is not to be deleted on Drive.
        let is_back = ops::is_queued(conn, item.id, Operation::DeleteRemote).await?;
        Ok((is_changed || is_back).then_some(WatchEvent::Modified(abs)))
    }

    /// Whether the deletion of `item` is still to be reported: nothing is at its path, or a folder
    /// where it is a file and the reverse, which is created on Drive once the item is deleted
    /// there. As for the start-up scan, that of a folder that nothing replaces is not.
    async fn is_deleted(&self, item: &SyncItem) -> Result<bool> {
        let path = &item.relative_path;
        let abs = self.local_root.join(path);
        if links::find(self.local_root, path, self.symlinks).is_some() {
            return Ok(false);
        }
        let is_replaced = match std::fs::symlink_metadata(&abs) {
            Ok(_) => match classify_local(&abs, self.local_root, self.symlinks) {
                Some(kind) if (kind == LocalKind::Dir) != (item.kind == ItemKind::Dir) => true,
                _ => return Ok(false),
            },
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => false,
            Err(_) => return Ok(false),
        };
        let conn = self.db.connection();
        let is_never_sent =
            item.remote_id.is_none() && ops::creation_of(conn, item.id).await?.is_none();
        let is_replaced_folder = is_replaced
            && item.kind == ItemKind::Dir
            && !ops::is_queued(conn, item.id, Operation::DeleteRemote).await?;
        // With a download queued, it is about to be written.
        Ok((is_never_sent
            || is_replaced_folder
            || deletion_is_to_queue(conn, item, &self.ignore).await?)
            && !ops::is_queued(conn, item.id, Operation::Download).await?)
    }
}

async fn list<T: Send + 'static>(work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| Error::Mapping(format!("the synced folder is not listed: {e}")))?
}

/// List those of `folders` that are there, with their paths.
fn list_folders(
    root: &Path,
    folders: BTreeSet<PathBuf>,
    symlinks: SymlinkPolicy,
) -> Result<(Listing, HashSet<String>)> {
    let mut found = Listing::default();
    let mut visited = HashSet::new();
    let mut tops = HashSet::new();
    for folder in folders {
        let path = relative_path(root, &folder)?;
        if is_at_or_below(&path, &tops)
            || classify_local(&folder, root, symlinks) != Some(LocalKind::Dir)
            || links::is_below(root, &path, symlinks)
        {
            continue;
        }
        collect_entry(root, &folder, symlinks, &mut visited, &mut found)?;
        tops.insert(path);
    }
    Ok((found.sorted(), tops))
}

/// Whether a file whose `ctime` is `changed_at` may have changed since it was synced. No program
/// can set the `ctime`, and the rename of a folder leaves that of its files as it is.
///
/// A recent one always may: the file can have changed while it was being synced, and the clock of
/// a network drive can be late.
fn may_have_changed(changed_at: i64, synced_at: i64, now: i64) -> bool {
    const RECENT_SECS: i64 = 600;
    changed_at > synced_at || now - changed_at < RECENT_SECS
}

#[cfg(test)]
mod tests {
    use super::may_have_changed;

    #[test]
    fn a_file_is_read_when_it_changed_after_its_sync_or_recently() {
        let now = 100_000;
        for (changed_at, synced_at, expected) in [
            (50_000, 50_001, false),
            (50_000, 50_000, false),
            (50_001, 50_000, true),
            // Edited while it was being sent.
            (now - 3, now - 1, true),
            // Written to a network drive whose clock is two minutes late.
            (now - 120, now - 60, true),
        ] {
            assert_eq!(may_have_changed(changed_at, synced_at, now), expected);
        }
    }
}
