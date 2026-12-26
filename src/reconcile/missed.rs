//! What changed in the synced folder without an event, while the daemon runs.
//!
//! The comparison is that of [`super::startup_local_scan`], but operations run meanwhile, and
//! events come: it changes nothing, and gives the events that are missing.

use std::collections::HashSet;
use std::io::ErrorKind;
use std::path::Path;

use globset::GlobSet;

use crate::config::SymlinkPolicy;
use crate::error::{Error, Result};
use crate::state::Db;
use crate::state::items::{self, ItemKind, ItemState, SyncItem};
use crate::state::mapping::MappingId;
use crate::state::ops::{self, Operation};
use crate::watch::WatchEvent;

use super::{
    LocalEntry, deletion_is_to_queue, fingerprint_if_there, is_at_or_below, is_ignored, links,
    missing_files, relative_path, walk_local,
};

/// Compares the synced folder with its rows.
pub struct Missed<'a> {
    db: &'a Db,
    mapping_id: MappingId,
    local_root: &'a Path,
    ignore_patterns: &'a [String],
    ignore: GlobSet,
    symlinks: SymlinkPolicy,
}

impl<'a> Missed<'a> {
    /// `ignore_patterns` are those of the watcher.
    pub fn new(
        db: &'a Db,
        mapping_id: MappingId,
        local_root: &'a Path,
        ignore_patterns: &'a [String],
        symlinks: SymlinkPolicy,
    ) -> Result<Self> {
        Ok(Self {
            db,
            mapping_id,
            local_root,
            ignore_patterns,
            ignore: crate::watch::build_ignore_matcher(ignore_patterns)?,
            symlinks,
        })
    }

    /// The events that tell how the disk differs from the rows. An event that is still to be
    /// applied, or an operation that runs, can explain it too: see [`Self::is_still_true`].
    ///
    /// Fails when none of the synced files is there: their disk was probably unmounted, or they
    /// were all renamed just before the rows follow. None of them is taken for deleted.
    pub async fn find(&self) -> Result<Vec<WatchEvent>> {
        let (root, symlinks) = (self.local_root.to_path_buf(), self.symlinks);
        let entries = tokio::task::spawn_blocking(move || walk_local(&root, symlinks))
            .await
            .map_err(|e| Error::Mapping(format!("the synced folder is not listed: {e}")))??
            .entries;
        // Once the tree is listed: it may have been unmounted meanwhile.
        let missing = missing_files(
            self.db,
            self.mapping_id,
            self.local_root,
            self.ignore_patterns,
            self.symlinks,
        );
        if !missing.await?.is_empty() {
            return Err(Error::Mapping(format!(
                "none of the synced files is in `{}` any more",
                self.local_root.display()
            )));
        }

        let mut found = Vec::new();
        let mut new_folders = HashSet::new();
        for entry in &entries {
            let path = &entry.relative_path;
            // The event of a new folder is for all that it holds.
            if is_at_or_below(path, &new_folders)
                || (!entry.is_dir && is_ignored(&self.ignore, path))
            {
                continue;
            }
            let event = self.change_of(entry).await?;
            if entry.is_dir && matches!(event, Some(WatchEvent::Created(_))) {
                new_folders.insert(path.clone());
            }
            found.extend(event);
        }
        for item in items::list_for_mapping(self.db.connection(), self.mapping_id).await? {
            if self.is_deleted(&item).await? {
                let path = self.local_root.join(&item.relative_path);
                found.push(WatchEvent::Deleted(path));
            }
        }
        Ok(found)
    }

    /// Whether an event of [`Self::find`] is still to be reported. The caller holds the rows still,
    /// and the disk where operations change it.
    pub async fn is_still_true(&self, event: &WatchEvent) -> Result<bool> {
        let path = event.path();
        if !matches!(event, WatchEvent::Deleted(_)) {
            return Ok(std::fs::symlink_metadata(path).is_ok());
        }
        let path = relative_path(self.local_root, path)?;
        let conn = self.db.connection();
        match items::get_by_relative_path(conn, self.mapping_id, &path).await? {
            Some(item) => self.is_deleted(&item).await,
            None => Ok(false),
        }
    }

    /// Have what a link that is not followed took the place of downloaded again, next to it. The
    /// caller holds the rows still.
    pub async fn download_replaced(&self) -> Result<()> {
        let is_replaced = |item: &SyncItem| {
            let path = &item.relative_path;
            links::find(self.local_root, path, self.symlinks).is_some()
                && (item.kind == ItemKind::Dir || !is_ignored(&self.ignore, path))
        };
        links::download_again(self.db, self.mapping_id, is_replaced).await
    }

    async fn change_of(&self, entry: &LocalEntry) -> Result<Option<WatchEvent>> {
        let conn = self.db.connection();
        let path = &entry.relative_path;
        let abs = self.local_root.join(path);
        let item = match items::get_by_relative_path(conn, self.mapping_id, path).await? {
            Some(item) if entry.is_dir || item.trashed_at.is_none() => item,
            _ => return Ok(Some(WatchEvent::Created(abs))),
        };
        if item.state == ItemState::Skipped || (entry.is_dir && item.kind != ItemKind::Dir) {
            return Ok(None);
        }
        let is_changed = !entry.is_dir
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

    /// Whether the deletion of `item` is still to be reported. As for the start-up scan, that of a
    /// folder Drive has is not.
    async fn is_deleted(&self, item: &SyncItem) -> Result<bool> {
        let path = &item.relative_path;
        let gone = match std::fs::symlink_metadata(self.local_root.join(path)) {
            Ok(_) => false,
            Err(e) => matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory),
        };
        if !gone || links::find(self.local_root, path, self.symlinks).is_some() {
            return Ok(false);
        }
        let conn = self.db.connection();
        let is_never_sent =
            item.remote_id.is_none() && ops::creation_of(conn, item.id).await?.is_none();
        // With a download queued, it is about to be written.
        Ok(
            (is_never_sent || deletion_is_to_queue(conn, item, &self.ignore).await?)
                && !ops::is_queued(conn, item.id, Operation::Download).await?,
        )
    }
}
