//! What the daemon does when the system did not tell all that changed: it dropped file events, or a
//! folder was renamed.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::{Mutex, Notify};
use tokio::time::Instant;

use crate::config::SymlinkPolicy;
use crate::daemon::runtime;
use crate::engine::staging::PARTIAL_DIR;
use crate::error::{Error, Result};
use crate::reconcile::missed::Missed;
use crate::reconcile::{identity_of, missing_files};
use crate::state::Db;
use crate::state::mapping::MappingId;
use crate::watch::{WatchEvent, Watcher};

/// How long before the first retry; each one then waits twice as long, up to [`LAST_RETRY`].
const FIRST_RETRY: Duration = Duration::from_secs(1);
const LAST_RETRY: Duration = Duration::from_secs(300);

/// Looks for what changed in the synced folder without an event.
pub(super) struct Rescan {
    pub db: Db,
    pub mapping_id: MappingId,
    pub local_root: PathBuf,
    /// The [identity](identity_of) of the synced folder where the synced files were last known to
    /// be. Without their disk, another folder is at its path, where they all look deleted.
    pub disk: (u64, u64),
    /// Whether changes may have been missed since all of them were last looked for.
    pub is_loss_pending: bool,
    pub ignore_patterns: Vec<String>,
    pub symlinks: SymlinkPolicy,
    pub watcher: Watcher,
    /// Signalled once what was reported before a [`WatchEvent::Checkpoint`] is applied.
    pub checkpoint: Arc<Notify>,
    /// Held while the rows and the disk have to match.
    pub batch_gate: Arc<Mutex<()>>,
    /// Signalled when an operation is queued.
    pub wake: Arc<Notify>,
}

impl Rescan {
    /// Look at everything each time `lost` is signalled. The losses signalled meanwhile are looked
    /// for together, once more. What fails is tried again: the synced files may have been renamed
    /// just before, or their disk unmounted for a while.
    ///
    /// The folders that `renamed` gives are looked at alone, once their rows have followed.
    pub async fn run(mut self, lost: Arc<Notify>, mut renamed: UnboundedReceiver<PathBuf>) {
        let mut retry_in = FIRST_RETRY;
        let mut retry_at = None;
        loop {
            tokio::select! {
                () = lost.notified() => self.is_loss_pending = true,
                () = tokio::time::sleep_until(retry_at.unwrap_or_else(Instant::now)),
                    if retry_at.is_some() => {}
                Some(folder) = renamed.recv() => {
                    let mut folders = BTreeSet::from([folder]);
                    while let Ok(folder) = renamed.try_recv() {
                        folders.insert(folder);
                    }
                    match self.look_in(folders).await {
                        Ok(()) => continue,
                        Err(e) => {
                            tracing::warn!(error = %e, "cannot look for the changes in a renamed folder; will look everywhere");
                            self.is_loss_pending = true;
                        }
                    }
                }
            }
            if self.look().await {
                (retry_in, retry_at) = (FIRST_RETRY, None);
            } else {
                retry_at = Some(Instant::now() + retry_in);
                retry_in = (retry_in * 2).min(LAST_RETRY);
            }
        }
    }

    /// Look for what changed in `folders` right after they were renamed. `notify` watches each
    /// folder by its path: it reports such a change under the former one, or not at all until it
    /// watches the new one.
    async fn look_in(&self, folders: BTreeSet<PathBuf>) -> Result<()> {
        self.ensure_same_disk()?;
        self.watcher.flush().await?;
        let found = self.scan(Some(folders)).await?;
        tracing::debug!(found, "looked for the changes in the renamed folders");
        Ok(())
    }

    /// Returns whether all the folders are watched and all the changes were looked for.
    async fn look(&mut self) -> bool {
        // First of all: what is written without the disk is not to be watched, nor sent.
        if let Err(e) = self.find_disk().await {
            // The former disk is not watched any more once it is unmounted.
            self.is_loss_pending = true;
            tracing::warn!(error = %e, "cannot look for the changes whose events were lost; will retry");
            return false;
        }
        // What is in the folders that are watched is still to be looked for.
        let watched = if self.is_loss_pending {
            self.watcher.watch_again().await
        } else {
            self.watcher.watch_the_rest().await
        };
        if let Err(e) = &watched {
            tracing::warn!(error = %e, "some folders are not watched; will retry");
            // Only the folders that are not watched may have changed: reading all the files each
            // time would cost too much.
            if !self.is_loss_pending {
                return false;
            }
        }
        match self.scan(None).await {
            Ok(found) => {
                tracing::info!(found, "looked for the changes whose events were lost");
                self.is_loss_pending = false;
                watched.is_ok()
            }
            Err(e) => {
                tracing::warn!(error = %e, "cannot look for the changes whose events were lost; will retry");
                false
            }
        }
    }

    /// Fails when the folder is not the one of [`Self::disk`], unless it holds synced files: their
    /// disk is back, or the folder was replaced by a copy.
    async fn find_disk(&mut self) -> Result<()> {
        let found = identity_of(&self.local_root)?;
        if found == self.disk {
            return Ok(());
        }
        let missing = missing_files(
            &self.db,
            self.mapping_id,
            &self.local_root,
            &self.ignore_patterns,
            self.symlinks,
        );
        if !missing.await?.is_empty() || identity_of(&self.local_root)? != found {
            return self.ensure_same_disk();
        }
        self.disk = found;
        Ok(())
    }

    fn ensure_same_disk(&self) -> Result<()> {
        if identity_of(&self.local_root)? == self.disk {
            return Ok(());
        }
        Err(Error::Mapping(format!(
            "another folder is at `{}`: its disk was probably unmounted",
            self.local_root.display()
        )))
    }

    /// Report the changes that nothing told, in `folders` only if any, and return how many.
    ///
    /// They go through the same channel as the events, behind those of what happened before:
    /// the rows have then followed the renames, and what was only renamed is not deleted on Drive.
    async fn scan(&self, folders: Option<BTreeSet<PathBuf>>) -> Result<usize> {
        {
            let _still = self.batch_gate.lock().await;
            runtime::follow_interrupted_renames(
                &self.db,
                self.mapping_id,
                &self.local_root,
                self.symlinks,
            )
            .await?;
        }
        let missed = Missed::new(
            &self.db,
            self.mapping_id,
            &self.local_root,
            &self.ignore_patterns,
            self.symlinks,
        )?;
        let found = match folders {
            Some(folders) => missed.find_in(folders).await?,
            None => missed.find().await?,
        };
        self.watcher.catch_up().await?;
        let mut reported = 0;
        for event in found.events {
            let _still = self.batch_gate.lock().await;
            if missed.is_still_true(&event).await? {
                // Once it is looked at: the disk was there then.
                self.ensure_same_disk()?;
                self.watcher.report(event);
                reported += 1;
            }
        }
        if !found.replaced.is_empty() {
            let path = self.local_root.join(PARTIAL_DIR);
            self.watcher.report(WatchEvent::Checkpoint(path));
            self.checkpoint.notified().await;
            let _still = self.batch_gate.lock().await;
            self.ensure_same_disk()?;
            missed.download_replaced(&found.replaced).await?;
            self.wake.notify_one();
        }
        Ok(reported)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::DaemonContext;
    use crate::daemon::tests::{context, queue_rename, queued};
    use crate::reconcile::missed::Found;
    use crate::reconcile::{continuous, fingerprint};
    use crate::state::items::{self, ItemId, ItemKind, ItemState, NewSyncItem};
    use crate::state::ops::{self, Operation};
    use crate::watch::{build_ignore_matcher, debounce};
    use std::collections::HashSet;
    use tokio::sync::mpsc;

    /// A row, whose content is `v0` for a file.
    async fn insert(ctx: &DaemonContext, path: &str, kind: ItemKind, id: Option<&str>) -> ItemId {
        let content = ctx.runtime_dir.with_file_name("content");
        std::fs::write(&content, "v0").unwrap();
        let (size, md5) = fingerprint::compute_local(&content).await.unwrap();
        let is_sent_file = kind == ItemKind::File && id.is_some();
        let row = NewSyncItem {
            mapping_id: ctx.mapping_id,
            relative_path: path.to_owned(),
            kind,
            remote_id: id.map(str::to_owned),
            size: is_sent_file.then_some(size),
            md5: is_sent_file.then_some(md5),
            local_inode: None,
            last_synced_at: 1,
            state: ItemState::Synced,
        };
        items::insert(ctx.db.connection(), &row).await.unwrap()
    }

    async fn queue(ctx: &DaemonContext, item: ItemId, op: Operation) {
        ops::enqueue(ctx.db.connection(), item, op, None, 1)
            .await
            .unwrap();
    }

    fn missed(ctx: &DaemonContext) -> Missed<'_> {
        Missed::new(
            &ctx.db,
            ctx.mapping_id,
            &ctx.local_root,
            &ctx.watch_ignore_patterns,
            ctx.symlinks,
        )
        .unwrap()
    }

    /// With a live watcher, whose events come out of the receiver.
    fn rescan(ctx: &DaemonContext) -> (Rescan, UnboundedReceiver<WatchEvent>) {
        let ignore = crate::watch::build_ignore_matcher(&ctx.watch_ignore_patterns).unwrap();
        let (watcher, events) =
            Watcher::start(&ctx.local_root, Arc::new(ignore), ctx.symlinks).unwrap();
        let rescan = Rescan {
            db: ctx.db.clone(),
            mapping_id: ctx.mapping_id,
            local_root: ctx.local_root.clone(),
            disk: identity_of(&ctx.local_root).unwrap(),
            is_loss_pending: true,
            ignore_patterns: ctx.watch_ignore_patterns.clone(),
            symlinks: ctx.symlinks,
            watcher,
            checkpoint: Arc::default(),
            batch_gate: Arc::default(),
            wake: Arc::default(),
        };
        (rescan, events)
    }

    async fn apply_all(ctx: &DaemonContext, events: &mut UnboundedReceiver<WatchEvent>) {
        let mut received = Vec::new();
        while let Ok(event) = events.try_recv() {
            received.push(event);
        }
        let ignore = build_ignore_matcher(&ctx.watch_ignore_patterns).unwrap();
        for event in debounce::coalesce(received) {
            let (db, root) = (&ctx.db, &ctx.local_root);
            continuous::apply_local(event, db, ctx.mapping_id, root, &ignore, ctx.symlinks)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn only_what_differs_from_the_rows_is_found() {
        use WatchEvent::{Created, Deleted, Modified};
        let tmp = tempfile::tempdir().unwrap();
        let mut ctx = context(tmp.path()).await;
        ctx.watch_ignore_patterns = vec!["*.ignored".to_owned()];
        let root = ctx.local_root.clone();
        let conn = ctx.db.connection();
        let on_disk = [
            ("same", "v0"),
            ("edited", "v1"),
            ("back", "v0"),
            ("trashed", "v0"),
            ("skipped", "v1"),
            ("replaced.gdoc", "v1"),
            ("new", "v1"),
            ("new.ignored", "v1"),
        ];
        for (path, content) in on_disk {
            std::fs::write(root.join(path), content).unwrap();
        }
        for path in ["back.gdoc", "same.gdoc"] {
            let mime = "application/vnd.google-apps.document";
            let content = crate::reconcile::shortcut::content(mime, path);
            std::fs::write(root.join(path), content).unwrap();
        }
        std::fs::create_dir_all(root.join("new folder/below")).unwrap();
        std::fs::write(root.join("new folder/below/a"), "v1").unwrap();
        std::fs::create_dir(root.join("folder")).unwrap();
        std::os::unix::fs::symlink("nowhere", root.join("replaced")).unwrap();

        for folder in ["folder", "gone folder"] {
            insert(&ctx, folder, ItemKind::Dir, Some(folder)).await;
        }
        for path in ["same", "edited", "gone", "gone.ignored", "replaced"] {
            insert(&ctx, path, ItemKind::File, Some(path)).await;
        }
        insert(&ctx, "never sent", ItemKind::File, None).await;
        for (path, op) in [
            ("back", Operation::DeleteRemote),
            ("being deleted", Operation::DeleteRemote),
            ("being downloaded", Operation::Download),
        ] {
            let item = insert(&ctx, path, ItemKind::File, Some(path)).await;
            queue(&ctx, item, op).await;
        }
        let trashed = insert(&ctx, "trashed", ItemKind::File, Some("trashed")).await;
        items::mark_trashed(conn, trashed, 1).await.unwrap();
        for (path, is_deleted) in [
            ("skipped", false),
            ("same.gdoc", false),
            ("back.gdoc", true),
            ("replaced.gdoc", true),
        ] {
            let skipped = insert(&ctx, path, ItemKind::File, Some(path)).await;
            items::set_state(conn, skipped, ItemState::Skipped)
                .await
                .unwrap();
            if is_deleted {
                queue(&ctx, skipped, Operation::DeleteRemote).await;
            }
        }

        let before = queued(&ctx).await;
        let Found {
            events: mut found,
            replaced,
        } = missed(&ctx).find().await.unwrap();
        assert_eq!(queued(&ctx).await, before, "it only looks");
        found.sort_by(|a, b| a.path().cmp(b.path()));
        let expected = [
            Modified(root.join("back")),
            Modified(root.join("back.gdoc")),
            Modified(root.join("edited")),
            Deleted(root.join("gone")),
            Deleted(root.join("never sent")),
            Created(root.join("new")),
            Created(root.join("new folder")),
            Created(root.join("trashed")),
        ];
        assert_eq!(found, expected);

        missed(&ctx).download_replaced(&replaced).await.unwrap();
        let mut after = queued(&ctx).await;
        after.retain(|op| !before.contains(op));
        assert_eq!(after, [("replaced".to_owned(), Operation::Download)]);
    }

    /// The bare folder that an unmounted disk leaves is stood for by another one, renamed there.
    #[tokio::test]
    async fn nothing_is_reported_without_the_disk_of_the_synced_files() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        let root = &ctx.local_root;
        for path in ["a", "gone"] {
            insert(&ctx, path, ItemKind::File, Some(path)).await;
        }
        std::fs::write(root.join("a"), "v0").unwrap();
        let (mut rescan, mut events) = rescan(&ctx);
        let (disk, bare) = (tmp.path().join("disk"), tmp.path().join("bare"));
        std::fs::create_dir(&bare).unwrap();
        std::fs::write(bare.join("stray"), "v1").unwrap();
        std::fs::rename(root, &disk).unwrap();
        std::fs::rename(&bare, root).unwrap();

        assert!(!rescan.look().await);
        std::fs::write(root.join("another"), "v1").unwrap();
        rescan.watcher.catch_up().await.unwrap();
        assert!(events.try_recv().is_err(), "it is not watched either");
        // It goes after the folder was looked for.
        assert!(rescan.scan(None).await.is_err());
        assert!(events.try_recv().is_err());

        // Mounted again, with another identity.
        std::fs::remove_dir_all(root).unwrap();
        std::fs::create_dir(root).unwrap();
        std::fs::rename(disk.join("a"), root.join("a")).unwrap();
        assert!(rescan.look().await);
        let gone = WatchEvent::Deleted(root.join("gone"));
        assert_eq!(events.try_recv().unwrap(), gone);
    }

    #[tokio::test]
    async fn a_folder_that_cannot_be_read_does_not_hide_the_other_changes() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        let closed = ctx.local_root.join("closed");
        std::fs::create_dir(&closed).unwrap();
        insert(&ctx, "closed", ItemKind::Dir, Some("closed")).await;
        for path in ["closed/a", "gone"] {
            insert(&ctx, path, ItemKind::File, Some(path)).await;
        }
        std::fs::set_permissions(&closed, PermissionsExt::from_mode(0o0)).unwrap();
        let found = missed(&ctx).find().await.unwrap();
        assert_eq!(
            found.events,
            [WatchEvent::Deleted(ctx.local_root.join("gone"))]
        );
        // The start-up scan tells what is missing from the listing alone.
        let (db, root) = (&ctx.db, &ctx.local_root);
        let scanned =
            crate::reconcile::startup_local_scan(db, ctx.mapping_id, root, &[], ctx.symlinks);
        assert!(scanned.await.is_err());
        assert!(queued(&ctx).await.is_empty());
    }

    /// What replaces an item that Drive has is created once the item is deleted there.
    #[tokio::test]
    async fn a_file_replaced_by_a_folder_is_deleted_as_is_a_folder_replaced_by_a_file() {
        for (id, op) in [
            (Some("id"), [Operation::DeleteRemote; 2]),
            (None, [Operation::CreateDirRemote, Operation::Upload]),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let ctx = context(tmp.path()).await;
            let root = &ctx.local_root;
            insert(&ctx, "file", ItemKind::File, id).await;
            insert(&ctx, "folder", ItemKind::Dir, id.map(|_| "other")).await;
            std::fs::create_dir(root.join("file")).unwrap();
            std::fs::write(root.join("file/a"), "v1").unwrap();
            std::fs::write(root.join("folder"), "v1").unwrap();
            let (rescan, mut events) = rescan(&ctx);
            assert_eq!(rescan.scan(None).await.unwrap(), 2);
            apply_all(&ctx, &mut events).await;
            let mut queued = queued(&ctx).await;
            queued.retain(|(path, _)| path != "file/a");
            let expected = ["file", "folder"].map(str::to_owned).into_iter().zip(op);
            assert_eq!(queued, expected.collect::<Vec<_>>());
        }
    }

    #[tokio::test]
    async fn an_ignored_file_that_replaced_a_folder_is_not_sent() {
        for (id, op) in [(Some("id"), Some(Operation::DeleteRemote)), (None, None)] {
            let tmp = tempfile::tempdir().unwrap();
            let mut ctx = context(tmp.path()).await;
            ctx.watch_ignore_patterns = vec!["*.swp".to_owned()];
            let path = "folder.swp";
            let folder = insert(&ctx, path, ItemKind::Dir, id).await;
            std::fs::write(ctx.local_root.join(path), "v1").unwrap();
            let (rescan, mut events) = rescan(&ctx);
            assert_eq!(rescan.scan(None).await.unwrap(), 1);
            apply_all(&ctx, &mut events).await;
            let expected = op.map(|op| (path.to_owned(), op));
            assert_eq!(queued(&ctx).await, Vec::from_iter(expected));
            let left = items::get_by_id(ctx.db.connection(), folder).await;
            assert_eq!(left.unwrap().is_some(), id.is_some());
        }
    }

    #[tokio::test]
    async fn the_changes_are_found_when_nothing_synced_is_left() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        insert(&ctx, "gone", ItemKind::File, Some("gone")).await;
        let new = ctx.local_root.join("new");
        std::fs::write(&new, "v1").unwrap();
        let (mut rescan, mut events) = rescan(&ctx);
        assert!(rescan.look().await);
        assert_eq!(events.try_recv().unwrap(), WatchEvent::Created(new));
        let gone = WatchEvent::Deleted(ctx.local_root.join("gone"));
        assert_eq!(events.try_recv().unwrap(), gone);
    }

    #[tokio::test]
    async fn what_is_explained_meanwhile_is_not_reported() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        let at = |path: &str| ctx.local_root.join(path);
        std::fs::write(at("kept"), "v0").unwrap();
        std::fs::write(at("new"), "v1").unwrap();
        for path in ["kept", "written", "downloaded", "followed", "gone"] {
            insert(&ctx, path, ItemKind::File, Some(path)).await;
        }
        let missed = missed(&ctx);
        let found = missed.find().await.unwrap().events;
        assert_eq!(found.len(), 5);

        std::fs::remove_file(at("new")).unwrap();
        std::fs::write(at("written"), "v0").unwrap();
        let conn = ctx.db.connection();
        let row = async |path| {
            let item = items::get_by_relative_path(conn, ctx.mapping_id, path).await;
            item.unwrap().unwrap().id
        };
        queue(&ctx, row("downloaded").await, Operation::Download).await;
        items::rename_subtree(conn, ctx.mapping_id, "followed", "elsewhere")
            .await
            .unwrap();
        let mut left = Vec::new();
        for event in found {
            if missed.is_still_true(&event).await.unwrap() {
                left.push(event);
            }
        }
        assert_eq!(left, [WatchEvent::Deleted(at("gone"))]);
    }

    /// The rows are still at the former path when the scan looks at them.
    #[tokio::test]
    async fn what_was_renamed_is_not_deleted_on_drive() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        let root = &ctx.local_root;
        std::fs::create_dir(root.join("d")).unwrap();
        insert(&ctx, "d", ItemKind::Dir, Some("d")).await;
        for path in ["a", "d/b", "gone", "kept"] {
            insert(&ctx, path, ItemKind::File, Some(path)).await;
            std::fs::write(root.join(path), "v0").unwrap();
        }
        let (rescan, mut events) = rescan(&ctx);
        std::fs::rename(root.join("a"), root.join("a2")).unwrap();
        std::fs::rename(root.join("d"), root.join("d2")).unwrap();
        std::fs::remove_file(root.join("gone")).unwrap();
        rescan.scan(None).await.unwrap();
        apply_all(&ctx, &mut events).await;

        let conn = ctx.db.connection();
        for (path, id) in [("a2", "a"), ("d2", "d"), ("d2/b", "d/b")] {
            let row = items::get_by_relative_path(conn, ctx.mapping_id, path).await;
            assert_eq!(row.unwrap().unwrap().remote_id.as_deref(), Some(id));
        }
        let mut deleted = queued(&ctx).await;
        deleted.retain(|(_, op)| *op == Operation::DeleteRemote);
        assert_eq!(deleted, [("gone".to_owned(), Operation::DeleteRemote)]);
    }

    /// Nothing tells what is done below `e`: only the rename of `d` is applied.
    #[tokio::test]
    async fn what_changed_in_a_renamed_folder_is_found_there_only() {
        use WatchEvent::{Created, Deleted, DeletedIfDir, Modified};
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let mut ctx = context(tmp.path()).await;
        ctx.watch_ignore_patterns = vec!["*.tmp".to_owned()];
        let (conn, e) = (ctx.db.connection(), ctx.local_root.join("e"));
        for folder in ["e", "e/closed", "e/now_a_file", "e/now_ignored.tmp"] {
            insert(&ctx, folder, ItemKind::Dir, Some(folder)).await;
        }
        for file in [
            "e/closed/a",
            "e/downloaded",
            "e/edited",
            "e/gone",
            "e/now_a_folder",
            "e/same",
            "e/trashed",
            "elsewhere",
        ] {
            insert(&ctx, file, ItemKind::File, Some(file)).await;
        }
        let row = async |path| {
            let item = items::get_by_relative_path(conn, ctx.mapping_id, path).await;
            item.unwrap().unwrap().id
        };
        queue(&ctx, row("e/downloaded").await, Operation::Download).await;
        items::mark_trashed(conn, row("e/trashed").await, 1)
            .await
            .unwrap();

        for folder in ["closed", "new", "now_a_folder", "trashed"] {
            std::fs::create_dir_all(e.join(folder)).unwrap();
        }
        for (file, content) in [
            ("edited", "v1"),
            ("ignored.tmp", "v1"),
            ("new/a", "v1"),
            ("now_a_file", "v1"),
            ("now_a_folder/a", "v1"),
            ("now_ignored.tmp", "v1"),
            ("same", "v0"),
            ("trashed/a", "v1"),
        ] {
            std::fs::write(e.join(file), content).unwrap();
        }
        std::fs::set_permissions(e.join("closed"), PermissionsExt::from_mode(0o0)).unwrap();
        // What a link leads to is not in the synced folder, and a folder that is gone is not
        // deleted.
        let outside = tmp.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("a"), "v1").unwrap();
        std::os::unix::fs::symlink(&outside, ctx.local_root.join("link")).unwrap();
        insert(&ctx, "left", ItemKind::Dir, Some("left")).await;
        insert(&ctx, "left/a", ItemKind::File, Some("left/a")).await;

        let folders = ["e", "e/new", "left", "link"].map(|path| ctx.local_root.join(path));
        let found = missed(&ctx).find_in(folders.into()).await.unwrap();
        assert!(found.replaced.is_empty());
        let mut found = found.events;
        found.sort_by(|a, b| a.path().cmp(b.path()));
        let expected = [
            Modified(e.join("edited")),
            Deleted(e.join("gone")),
            Created(e.join("new")),
            Deleted(e.join("now_a_file")),
            Deleted(e.join("now_a_folder")),
            DeletedIfDir(e.join("now_ignored.tmp")),
            Created(e.join("trashed/a")),
        ];
        assert_eq!(found, expected);
    }

    #[tokio::test]
    async fn a_renamed_folder_is_looked_at_and_everything_is_when_that_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        let (root, disk) = (&ctx.local_root, tmp.path().join("disk"));
        std::fs::create_dir(root.join("e")).unwrap();
        insert(&ctx, "e", ItemKind::Dir, Some("e")).await;
        for path in ["e/gone", "gone"] {
            insert(&ctx, path, ItemKind::File, Some(path)).await;
        }
        let (rescan, mut events) = rescan(&ctx);
        let (renamed, folders) = mpsc::unbounded_channel();
        let running = tokio::spawn(rescan.run(Arc::default(), folders));
        let mut next = async || {
            let next = tokio::time::timeout(Duration::from_secs(30), events.recv());
            next.await.expect("nothing is found").unwrap()
        };
        renamed.send(root.join("e")).unwrap();
        assert_eq!(next().await, WatchEvent::Deleted(root.join("e/gone")));

        std::fs::rename(root, &disk).unwrap();
        renamed.send(root.join("e")).unwrap();
        tokio::time::sleep(FIRST_RETRY / 2).await;
        std::fs::rename(&disk, root).unwrap();
        while next().await != WatchEvent::Deleted(root.join("gone")) {}
        running.abort();
    }

    /// Each case is a loss, then what the look after it finds.
    #[tokio::test]
    async fn the_changes_are_looked_for_after_each_loss_though_not_all_is_watched() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        let (root, disk) = (&ctx.local_root, tmp.path().join("disk"));
        let (mut rescan, mut events) = rescan(&ctx);
        let create = |name: &str| {
            std::fs::write(root.join(name), "v1").unwrap();
            root.join(name)
        };
        let mut found = async || {
            tokio::time::sleep(debounce::DEFAULT_WINDOW).await;
            let mut found = HashSet::new();
            while let Ok(event) = events.try_recv() {
                found.insert(event.path().to_owned());
            }
            found
        };
        rescan.watcher.set_full(true);

        // The disk is away at first.
        std::fs::rename(root, &disk).unwrap();
        assert!(!rescan.look().await);
        std::fs::rename(&disk, root).unwrap();
        let first = create("first");
        rescan.watcher.watch_again().await.unwrap_err();
        found().await;
        assert!(!rescan.look().await);
        assert!(found().await.contains(&first));

        // Nothing is lost: the files are not all read again.
        create("unseen");
        assert!(!rescan.look().await);
        assert!(found().await.is_empty());

        rescan.is_loss_pending = true;
        assert!(!rescan.look().await);
        assert!(found().await.contains(&root.join("unseen")));

        let last = create("last");
        rescan.watcher.set_full(false);
        assert!(rescan.look().await);
        assert!(found().await.contains(&last));
    }

    #[tokio::test]
    async fn a_loss_while_not_all_is_watched_has_the_changes_looked_for_again() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        let (rescan, mut events) = rescan(&ctx);
        rescan.watcher.set_full(true);
        rescan.watcher.watch_again().await.unwrap_err();
        let lost = Arc::new(Notify::new());
        let running = tokio::spawn(rescan.run(lost.clone(), mpsc::unbounded_channel().1));
        for name in ["first", "second"] {
            let path = ctx.local_root.join(name);
            std::fs::write(&path, "v1").unwrap();
            lost.notify_one();
            let is_found = async { while events.recv().await.unwrap().path() != path {} };
            let in_time = tokio::time::timeout(Duration::from_secs(10), is_found).await;
            assert!(in_time.is_ok(), "{name}");
        }
        running.abort();
    }

    #[tokio::test]
    async fn the_scan_is_tried_again_once_the_disk_is_back() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        let (root, disk) = (&ctx.local_root, tmp.path().join("disk"));
        for path in ["a", "gone"] {
            insert(&ctx, path, ItemKind::File, Some(path)).await;
        }
        std::fs::write(root.join("a"), "v0").unwrap();
        let (rescan, mut events) = rescan(&ctx);
        std::fs::rename(root, &disk).unwrap();
        let lost = Arc::new(Notify::new());
        lost.notify_one();
        let retried = tokio::spawn(rescan.run(lost, mpsc::unbounded_channel().1));
        tokio::time::sleep(FIRST_RETRY / 2).await;
        assert!(events.try_recv().is_err());
        std::fs::rename(&disk, root).unwrap();
        let gone = WatchEvent::Deleted(root.join("gone"));
        let is_found = async { while events.recv().await.unwrap() != gone {} };
        let in_time = tokio::time::timeout(Duration::from_secs(30), is_found).await;
        assert!(in_time.is_ok());
        retried.abort();
    }

    /// The rows are still at the former path, below the link, when the scan looks at them.
    #[tokio::test]
    async fn what_was_renamed_is_not_forgotten_when_a_link_takes_its_name() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        let root = &ctx.local_root;
        std::fs::create_dir(root.join("d")).unwrap();
        std::fs::write(root.join("d/new"), "v1").unwrap();
        insert(&ctx, "d", ItemKind::Dir, Some("d")).await;
        let new = insert(&ctx, "d/new", ItemKind::File, None).await;
        queue(&ctx, new, Operation::Upload).await;
        // A link that replaced something else.
        insert(&ctx, "replaced", ItemKind::File, Some("replaced")).await;
        std::os::unix::fs::symlink("nowhere", root.join("replaced")).unwrap();
        let (rescan, mut events) = rescan(&ctx);
        std::fs::rename(root.join("d"), root.join("e")).unwrap();
        // The watcher looks at what is at the former path as it reads the event.
        rescan.watcher.catch_up().await.unwrap();
        std::os::unix::fs::symlink("e", root.join("d")).unwrap();

        let checkpoint = rescan.checkpoint.clone();
        let mut applying = async || {
            let mut received = Vec::new();
            loop {
                match events.recv().await.unwrap() {
                    WatchEvent::Checkpoint(_) => break,
                    event => received.push(event),
                }
            }

            let is_forgotten = items::get_by_id(ctx.db.connection(), new).await;
            assert!(is_forgotten.unwrap().is_some());
            let ignore = build_ignore_matcher(&ctx.watch_ignore_patterns).unwrap();
            for event in debounce::coalesce(received) {
                let (db, root) = (&ctx.db, &ctx.local_root);
                continuous::apply_local(event, db, ctx.mapping_id, root, &ignore, ctx.symlinks)
                    .await
                    .unwrap();
            }
            checkpoint.notify_one();
        };
        let (scanned, ()) = tokio::join!(rescan.scan(None), applying());
        scanned.unwrap();
        let queued = queued(&ctx).await;
        for expected in [
            ("e/new", Operation::Upload),
            ("replaced", Operation::Download),
        ] {
            assert!(queued.contains(&(expected.0.to_owned(), expected.1)));
        }
        assert!(
            !queued
                .iter()
                .any(|(_, op)| *op == Operation::CreateDirLocal)
        );
    }

    /// Its events can be among those that were lost.
    #[tokio::test]
    async fn a_rename_made_on_drive_and_interrupted_is_followed_first() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path()).await;
        insert(&ctx, "x", ItemKind::File, Some("x")).await;
        std::fs::write(ctx.local_root.join("y"), "v0").unwrap();
        let op = queue_rename(&ctx, "x", "y").await;
        ops::record_begun(ctx.db.connection(), op).await.unwrap();
        let (rescan, mut events) = rescan(&ctx);
        assert_eq!(rescan.scan(None).await.unwrap(), 0);
        assert!(events.try_recv().is_err());
    }
}
