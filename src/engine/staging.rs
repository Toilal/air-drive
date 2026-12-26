//! Download staging — atomic rename + orphan cleanup.
//!
//! Both [`super::http::HttpEngine`] and [`super::rclone::RcloneEngine`] stage downloads
//! into `<local_root>/.air-drive-partial/<op-id>`, or below [`first_sync_dir`] for the first
//! sync, and the bytes reach the final location only once they are all written. That last step
//! is atomic, which means a crash mid-download never leaves a truncated file at the destination
//! path.
//!
//! The destination can be edited, renamed or deleted at any time: [`Staged::promote`] writes
//! nothing over a file that is not the one the caller compared.
//!
//! On daemon startup, [`cleanup_orphans`] sweeps the single files that a previous crash left.
//! What a first sync received stays, for the next one to use.

use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use tokio::task::JoinSet;

use crate::error::{Error, Result};
use crate::reconcile::fingerprint;

/// Name of the folder used for partial downloads: in the watched local root, and for a moment in
/// a folder of another filesystem ([`Staged::promote`]). It is never synced, wherever it is.
pub const PARTIAL_DIR: &str = ".air-drive-partial";

/// Compute a unique staging path for the given local root and op id. The directory is
/// created on the fly; callers do not need to pre-create it.
pub fn stage_path(local_root: &Path, op_id: &str) -> Result<PathBuf> {
    let dir = local_root.join(PARTIAL_DIR);
    std::fs::create_dir_all(&dir)?;
    Ok(dir.join(op_id))
}

/// The folder where the first sync receives its downloads, each at its path in the synced folder.
pub fn first_sync_dir(local_root: &Path) -> PathBuf {
    local_root.join(PARTIAL_DIR).join("first-sync")
}

/// Remove [`first_sync_dir`] with what is left in it.
pub fn discard_first_sync(local_root: &Path) -> Result<()> {
    match std::fs::remove_dir_all(first_sync_dir(local_root)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(Error::Io(e)),
        _ => Ok(()),
    }
}

/// Whether `path` is in a [`PARTIAL_DIR`] of the synced folder, or is one.
pub fn is_partial(path: &Path, local_root: &Path) -> bool {
    path.strip_prefix(local_root)
        .is_ok_and(|rel| rel.components().any(|c| c.as_os_str() == PARTIAL_DIR))
}

/// Whether something is at `path`, a dangling symlink included.
pub fn is_there(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok()
}

/// Rename a file, and fail with [`AlreadyExists`](std::io::ErrorKind::AlreadyExists) when
/// something is at `to`. Where the system cannot tell in the rename itself, it is looked at just
/// before.
pub fn rename_to_free_path(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        use nix::errno::Errno;
        use nix::fcntl::{RenameFlags, renameat2};
        match renameat2(None, from, None, to, RenameFlags::RENAME_NOREPLACE) {
            Err(Errno::EINVAL | Errno::ENOSYS) => {}
            renamed => return Ok(renamed?),
        }
    }
    if is_there(to) {
        return Err(std::io::ErrorKind::AlreadyExists.into());
    }
    std::fs::rename(from, to)
}

/// Create the folder at `path` and those missing above it, each synced to the disk before the
/// next one: a later call does not sync what is there already.
/// Fails when something else is at one of these paths.
pub async fn create_folders(path: &Path) -> Result<()> {
    let missing: Vec<_> = path.ancestors().take_while(|f| !f.is_dir()).collect();
    for folder in missing.iter().rev() {
        tokio::fs::create_dir_all(folder).await?;
        sync_folder_of(folder).await;
    }
    Ok(())
}

/// Sync to the disk what was created or renamed in the folder that `path` is in. A power loss can
/// undo it until then.
///
/// Not every filesystem can do it: a failure is only logged.
pub async fn sync_folder_of(path: &Path) {
    sync_folder(path.parent().unwrap_or(path)).await;
}

/// Sync to the disk what was created, renamed or deleted in the folder at `path`. A failure is only
/// logged.
pub async fn sync_folder(path: &Path) {
    sync_or_log(path).await;
}

/// Sync to the disk the file at `path`, that another program may have just written, with the
/// folders it is in, up to `local_root`. To be done once its content is read, and before that
/// content is sent or recorded: an empty file left by a power loss would pass for an edit, and a
/// missing one for a deletion.
///
/// A failure is only logged: when the disk fails, Drive is to get the file all the more.
pub async fn sync_in_place(path: &Path, local_root: &Path) -> InPlace {
    let file = sync_or_log(path).await;
    sync_folders_above(path, local_root).await;
    InPlace {
        file,
        path: path.to_owned(),
        local_root: local_root.to_owned(),
    }
}

/// A file [synced](sync_in_place), kept open: it can be found again whatever its name becomes.
#[derive(Debug)]
pub struct InPlace {
    file: Option<tokio::fs::File>,
    path: PathBuf,
    local_root: PathBuf,
}

impl InPlace {
    /// Sync to the disk what the file got since, and under any name: it may have been edited in
    /// place, replaced by a rename over it, then renamed. As the file that replaced it is another
    /// one, all that their filesystem has to write is synced. This can take seconds, and is for the
    /// rare file edited while it is sent. A failure is only logged.
    pub async fn sync_edits(&self) {
        sync_or_log(&self.path).await;
        sync_folders_above(&self.path, &self.local_root).await;
        if let Some(file) = &self.file
            && let Err(e) = self.sync_with_filesystem(file).await
        {
            let path = self.path.display();
            tracing::warn!(%path, error = %e, "could not sync an edit to the disk");
        }
    }

    async fn sync_with_filesystem(&self, file: &tokio::fs::File) -> std::io::Result<()> {
        let file = file.try_clone().await?.into_std().await;
        let synced = tokio::task::spawn_blocking(move || {
            file.sync_all()?;
            sync_filesystem(&file)
        });
        synced.await??;
        #[cfg(test)]
        tests::note_sync(&tests::with_filesystem(&self.path))?;
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn sync_filesystem(file: &std::fs::File) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    Ok(nix::unistd::syncfs(file.as_raw_fd())?)
}

#[cfg(not(target_os = "linux"))]
fn sync_filesystem(_: &std::fs::File) -> std::io::Result<()> {
    nix::unistd::sync();
    Ok(())
}

/// How many files are synced at the same time: the filesystem writes them together.
const SYNCED_AT_A_TIME: usize = 32;

/// [`sync_in_place`] for many files, each folder being synced once.
pub async fn sync_all_in_place(paths: Vec<PathBuf>, local_root: &Path) -> Result<()> {
    let folders: BTreeSet<PathBuf> = paths
        .iter()
        .flat_map(|path| folders_above(path, local_root))
        .map(Path::to_owned)
        .collect();
    let mut under_way = JoinSet::new();
    for path in paths {
        if under_way.len() == SYNCED_AT_A_TIME {
            under_way
                .join_next()
                .await
                .transpose()
                .map_err(std::io::Error::from)?;
        }
        under_way.spawn(async move { drop(sync_or_log(&path).await) });
    }
    while let Some(synced) = under_way.join_next().await {
        synced.map_err(std::io::Error::from)?;
    }
    for folder in folders {
        sync_or_log(&folder).await;
    }
    Ok(())
}

fn folders_above<'a>(path: &'a Path, local_root: &'a Path) -> impl Iterator<Item = &'a Path> {
    let above = path.ancestors().skip(1);
    above.take_while(move |folder| folder.starts_with(local_root))
}

/// Sync to the disk the folders that `path` is in, up to `local_root`.
pub async fn sync_folders_above(path: &Path, local_root: &Path) {
    for folder in folders_above(path, local_root) {
        sync_or_log(folder).await;
    }
}

/// What is gone has nothing to sync. A filesystem that never syncs a folder says so for each one, so
/// that is no warning.
async fn sync_or_log(path: &Path) -> Option<tokio::fs::File> {
    match sync(path).await {
        Ok(file) => return Some(file),
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) if matches!(e.kind(), ErrorKind::InvalidInput | ErrorKind::Unsupported) => {
            tracing::debug!(path = %path.display(), error = %e, "cannot be synced to the disk");
        }
        Err(e) => {
            tracing::warn!(path = %path.display(), error = %e, "could not sync to the disk");
        }
    }
    None
}

async fn sync(path: &Path) -> std::io::Result<tokio::fs::File> {
    #[cfg(test)]
    tests::note_sync(path)?;
    let file = tokio::fs::File::open(path).await?;
    file.sync_all().await?;
    Ok(file)
}

/// Which file is at a path, and when it was last written: it stays equal as long as the file
/// is neither replaced nor edited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileState {
    device: u64,
    inode: u64,
    size: u64,
    modified: (i64, i64),
    /// The time of the last change of any kind, which a program cannot set.
    changed: (i64, i64),
}

impl FileState {
    /// The state of what is at `path`, `None` when nothing is. That of a symlink is the state
    /// of its target, unless it is dangling.
    pub fn read(path: &Path) -> Option<Self> {
        let found = std::fs::metadata(path).or_else(|_| std::fs::symlink_metadata(path));
        found.ok().map(|m| Self {
            device: m.dev(),
            inode: m.ino(),
            size: m.len(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
        })
    }
}

/// A version received from Drive, whole but not at its final path yet. Its bytes are erased
/// if it is dropped before.
#[derive(Debug)]
pub struct Staged {
    path: PathBuf,
    /// Size in bytes.
    pub size: i64,
    /// Hex md5.
    pub md5: String,
}

impl Staged {
    /// Take over the bytes written at `path`, a [`stage_path`] or below [`first_sync_dir`], and
    /// sync them to the disk: an empty file left by a power loss would pass for an edit, and
    /// replace the version of Drive.
    pub async fn new(path: PathBuf) -> Result<Self> {
        let read = async {
            sync(&path).await?;
            fingerprint::compute_local(&path).await
        };
        match read.await {
            Ok((size, md5)) => Ok(Self { path, size, md5 }),
            Err(e) => {
                discard(&path)?;
                Err(e)
            }
        }
    }

    /// Move the bytes atomically to `final_path`, over what is there. `replaces` is the
    /// [state](FileState::read) of what is to be replaced, `None` when nothing is.
    ///
    /// Fails and writes nothing when the parent directory is missing, or when what is at
    /// `final_path` is not in that state any more. Otherwise the file is synced to the disk in its
    /// folder: one missing after a power loss would pass for deleted.
    ///
    /// The synced folder can hold folders of other filesystems, that nothing is moved to: the
    /// bytes are copied there first, in a [`PARTIAL_DIR`] next to `final_path`.
    pub async fn promote(&self, final_path: &Path, replaces: Option<FileState>) -> Result<()> {
        match move_to(&self.path, final_path, replaces) {
            Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::CrossesDevices => {
                self.promote_copy(final_path, replaces).await?;
            }
            moved => moved?,
        }
        sync_folder_of(final_path).await;
        Ok(())
    }

    async fn promote_copy(&self, final_path: &Path, replaces: Option<FileState>) -> Result<()> {
        let near = stage_path(
            final_path.parent().unwrap_or(final_path),
            &final_path.file_name().unwrap_or_default().to_string_lossy(),
        )?;
        let copied = copy_as_it_is(&self.path, &near).await;
        let moved = copied.and_then(|()| move_to(&near, final_path, replaces));
        discard(&near)?;
        if let Some(folder) = near.parent() {
            let _ = std::fs::remove_dir(folder);
        }
        moved
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        if let Err(e) = discard(&self.path) {
            tracing::warn!(path = %self.path.display(), error = %e, "could not remove partial");
        }
    }
}

/// Copy a file with its modification time, and sync the copy to the disk.
async fn copy_as_it_is(from: &Path, to: &Path) -> Result<()> {
    tokio::fs::copy(from, to).await?;
    let modified = std::fs::metadata(from)?.modified()?;
    let copy = std::fs::File::options().append(true).open(to)?;
    copy.set_modified(modified)?;
    sync(to).await?;
    Ok(())
}

fn move_to(from: &Path, to: &Path, replaces: Option<FileState>) -> Result<()> {
    if FileState::read(to) != replaces {
        return Err(changed(to));
    }
    match replaces {
        Some(_) => std::fs::rename(from, to).map_err(Error::Io),
        None => move_to_free_path(from, to),
    }
}

fn changed(path: &Path) -> Error {
    let path = path.display();
    Error::Mapping(format!(
        "{path} changed before its new version was in place"
    ))
}

/// Rename a file, and fail when something is at `to`, even if it was just created.
fn move_to_free_path(from: &Path, to: &Path) -> Result<()> {
    use std::io::ErrorKind::{AlreadyExists, PermissionDenied, Unsupported};
    match std::fs::hard_link(from, to) {
        Ok(()) => {
            // In place already: what is left at `from` goes with the `Staged`.
            let _ = discard(from);
            Ok(())
        }
        Err(e) if e.kind() == AlreadyExists => Err(changed(to)),
        // Some filesystems, such as FAT, have no hard links.
        Err(e) if matches!(e.kind(), PermissionDenied | Unsupported) => {
            std::fs::rename(from, to).map_err(Error::Io)
        }
        Err(e) => Err(Error::Io(e)),
    }
}

/// Delete the staging file if it exists. Used to clean up on download failure so we
/// don't leak bytes into `.air-drive-partial/`.
pub fn discard(staging: &Path) -> Result<()> {
    match std::fs::remove_file(staging) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(Error::Io(e)),
    }
}

/// Remove every leftover file at the top of `<local_root>/.air-drive-partial/`. Logs a warning
/// for each cleared file via [`tracing`]. Missing partial dir is a no-op. The folders stay: the
/// next first sync goes on from [`first_sync_dir`].
pub fn cleanup_orphans(local_root: &Path) -> Result<usize> {
    let dir = local_root.join(PARTIAL_DIR);
    let entries = match std::fs::read_dir(&dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(Error::Io(e)),
    };
    let mut removed = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_file() {
            if let Err(e) = std::fs::remove_file(&path) {
                tracing::warn!(path = %path.display(), error = %e, "could not remove orphan partial");
                continue;
            }
            removed += 1;
            tracing::info!(path = %path.display(), "removed orphan partial download");
        }
    }
    Ok(removed)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Mutex;

    use super::*;

    /// What was synced to the disk, by all the tests.
    static SYNCED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

    /// What cannot be synced to the disk.
    static UNSYNCABLE: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

    pub(super) fn note_sync(path: &Path) -> std::io::Result<()> {
        if UNSYNCABLE.lock().unwrap().iter().any(|p| p == path) {
            return Err(std::io::Error::other("not synced"));
        }
        SYNCED.lock().unwrap().push(path.to_owned());
        Ok(())
    }

    /// How the sync of a file with its filesystem is noted.
    pub(crate) fn with_filesystem(path: &Path) -> PathBuf {
        PathBuf::from(format!("{} and its filesystem", path.display()))
    }

    /// Have every sync of `path` to the disk fail.
    pub(crate) fn fail_to_sync(path: &Path) {
        UNSYNCABLE.lock().unwrap().push(path.to_owned());
    }

    /// The files and folders in `root` that were synced to the disk, in that order. `root` itself
    /// is at `""`.
    pub(crate) fn synced_in(root: &Path) -> Vec<String> {
        let synced = SYNCED.lock().unwrap();
        let inside = synced
            .iter()
            .filter_map(|path| path.strip_prefix(root).ok());
        inside
            .map(|path| path.to_string_lossy().into_owned())
            .collect()
    }

    #[tokio::test]
    async fn a_file_is_synced_with_the_folders_it_is_in() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        std::fs::create_dir_all(root.join("d/e")).unwrap();
        std::fs::write(root.join("d/e/a.txt"), "mine").unwrap();
        fail_to_sync(&root.join("d/e"));
        sync_in_place(&root.join("d/e/a.txt"), &root).await;
        assert_eq!(synced_in(tmp.path()), ["root/d/e/a.txt", "root/d", "root"]);
    }

    #[tokio::test]
    async fn an_edit_is_synced_whatever_became_of_the_file() {
        type Change = fn(&Path);
        let changes: [Change; 6] = [
            |root| std::fs::write(root.join("d/a.txt"), "edit").unwrap(),
            |root| std::fs::rename(root.join("d/a.txt"), root.join("b.txt")).unwrap(),
            |root| std::fs::rename(root.join("d"), root.join("e")).unwrap(),
            |root| {
                std::fs::rename(root.join("d/a.txt"), root.join("b.txt")).unwrap();
                // Cannot be opened, whoever runs the tests.
                std::os::unix::fs::symlink("a.txt", root.join("d/a.txt")).unwrap();
            },
            |root| {
                std::fs::write(root.join("new"), "edit").unwrap();
                std::fs::rename(root.join("new"), root.join("d/a.txt")).unwrap();
                std::fs::rename(root.join("d/a.txt"), root.join("b.txt")).unwrap();
            },
            |root| std::fs::remove_file(root.join("d/a.txt")).unwrap(),
        ];
        for change in changes {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path();
            std::fs::create_dir(root.join("d")).unwrap();
            std::fs::write(root.join("d/a.txt"), "mine").unwrap();
            let file = sync_in_place(&root.join("d/a.txt"), root).await;
            change(root);
            file.sync_edits().await;
            let last = synced_in(root).pop();
            assert_eq!(last.unwrap(), "d/a.txt and its filesystem");
        }
    }

    #[test]
    fn stage_path_creates_partial_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let p = stage_path(tmp.path(), "op-1").unwrap();
        assert!(p.parent().unwrap().is_dir());
        assert_eq!(p.parent().unwrap().file_name().unwrap(), PARTIAL_DIR);
        assert_eq!(p.file_name().unwrap(), "op-1");
    }

    #[test]
    fn a_rename_to_a_free_path_replaces_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let path = |name: &str| tmp.path().join(name);
        std::fs::write(path("a"), "a").unwrap();
        std::fs::write(path("b"), "b").unwrap();
        std::os::unix::fs::symlink("gone", path("link")).unwrap();
        for taken in ["b", "link"] {
            let error = rename_to_free_path(&path("a"), &path(taken)).unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        }
        assert_eq!(std::fs::read(path("b")).unwrap(), b"b");
        rename_to_free_path(&path("a"), &path("c")).unwrap();
        assert_eq!(std::fs::read(path("c")).unwrap(), b"a");
        assert!(!is_there(&path("a")));
    }

    #[tokio::test]
    async fn promote_atomically_moves_into_place() {
        let tmp = tempfile::tempdir().unwrap();
        let staging = stage_path(tmp.path(), "op-2").unwrap();
        let dest = tmp.path().join("out.bin");
        for content in [b"hello", b"again"] {
            std::fs::write(&staging, content).unwrap();
            let staged = Staged::new(staging.clone()).await.unwrap();
            staged.promote(&dest, FileState::read(&dest)).await.unwrap();
            assert!(!staging.exists());
            assert_eq!(std::fs::read(&dest).unwrap(), content);
            let written = fingerprint::compute_local(&dest).await.unwrap();
            assert_eq!((staged.size, staged.md5.clone()), written);
        }
    }

    #[tokio::test]
    async fn a_file_goes_to_a_folder_that_cannot_be_synced() {
        let tmp = tempfile::tempdir().unwrap();
        fail_to_sync(tmp.path());
        let staging = stage_path(tmp.path(), "op").unwrap();
        std::fs::write(&staging, b"hello").unwrap();
        let staged = Staged::new(staging).await.unwrap();
        let dest = tmp.path().join("out.bin");
        staged.promote(&dest, None).await.unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"hello");
        assert_eq!(synced_in(tmp.path()), [".air-drive-partial/op"]);
    }

    #[tokio::test]
    async fn a_folder_is_only_created_where_nothing_else_is() {
        let tmp = tempfile::tempdir().unwrap();
        let path = |name: &str| tmp.path().join(name);
        std::fs::create_dir(path("folder")).unwrap();
        std::fs::write(path("file"), "mine").unwrap();
        std::os::unix::fs::symlink("folder", path("link")).unwrap();
        std::os::unix::fs::symlink("gone", path("dangling")).unwrap();
        for (at, is_created) in [
            ("folder", true),
            ("link", true),
            ("link/new", true),
            ("new", true),
            ("file", false),
            ("file/new", false),
            ("dangling", false),
            ("dangling/new", false),
        ] {
            let created = create_folders(&path(at)).await;
            assert_eq!(created.is_ok(), is_created, "{at}");
            assert_eq!(path(at).is_dir(), is_created, "{at}");
        }
        assert_eq!(std::fs::read(path("file")).unwrap(), b"mine");
        assert!(!is_there(&path("gone")));
    }

    #[tokio::test]
    async fn each_folder_created_is_synced_in_the_one_above() {
        let tmp = tempfile::tempdir().unwrap();
        for _ in 0..2 {
            create_folders(&tmp.path().join("a/b")).await.unwrap();
            assert_eq!(synced_in(tmp.path()), ["", "a"]);
        }
        create_folders(&tmp.path().join("a/b/c")).await.unwrap();
        assert_eq!(synced_in(tmp.path()), ["", "a", "a/b"]);
        assert!(tmp.path().join("a/b/c").is_dir());

        let too_long = "x".repeat(300);
        let failed = create_folders(&tmp.path().join("d").join(too_long)).await;
        failed.unwrap_err();
        assert!(tmp.path().join("d").is_dir());
        assert_eq!(synced_in(tmp.path()), ["", "a", "a/b", ""]);
    }

    #[tokio::test]
    async fn promote_writes_nothing_where_the_destination_is_gone() {
        let tmp = tempfile::tempdir().unwrap();
        let was = tmp.path().join("was.bin");
        std::fs::write(&was, b"old").unwrap();
        for (dest, replaces) in [("out.bin", FileState::read(&was)), ("gone/out.bin", None)] {
            let staging = stage_path(tmp.path(), "op").unwrap();
            std::fs::write(&staging, b"hello").unwrap();
            let staged = Staged::new(staging.clone()).await.unwrap();
            staged
                .promote(&tmp.path().join(dest), replaces)
                .await
                .unwrap_err();
            drop(staged);
            assert!(!staging.exists());
            assert!(!tmp.path().join(dest).exists());
        }
        assert!(!tmp.path().join("gone").exists());
    }

    /// A folder on another disk than the temporary ones, which not every computer has.
    fn on_another_filesystem(tmp: &Path) -> Option<tempfile::TempDir> {
        let other = tempfile::tempdir_in("/dev/shm").ok()?;
        let device = |path| std::fs::metadata(path).map(|m| m.dev()).ok();
        (device(other.path()) != device(tmp)).then_some(other)
    }

    #[tokio::test]
    async fn promote_reaches_a_folder_of_another_filesystem() {
        let tmp = tempfile::tempdir().unwrap();
        let Some(other) = on_another_filesystem(tmp.path()) else {
            eprintln!("there is a single filesystem: nothing is checked");
            return;
        };
        let modified = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000_000);
        let dest = other.path().join("out.bin");
        let stage = async |content: &str| {
            let staging = stage_path(tmp.path(), "op").unwrap();
            std::fs::write(&staging, content).unwrap();
            let file = std::fs::File::options().append(true).open(&staging);
            file.unwrap().set_modified(modified).unwrap();
            Staged::new(staging).await.unwrap()
        };
        for content in ["new", "newer"] {
            let before = synced_in(other.path()).len();
            let staged = stage(content).await;
            staged.promote(&dest, FileState::read(&dest)).await.unwrap();
            assert_eq!(std::fs::read_to_string(&dest).unwrap(), content);
            let synced = synced_in(other.path());
            assert_eq!(synced[before..], [".air-drive-partial/out.bin", ""]);
            let written = std::fs::metadata(&dest).unwrap();
            assert_eq!(written.modified().unwrap(), modified);
        }
        stage("other").await.promote(&dest, None).await.unwrap_err();
        assert_eq!(std::fs::read_to_string(&dest).unwrap(), "newer");
        assert_eq!(std::fs::read_dir(other.path()).unwrap().count(), 1);
        let left = std::fs::read_dir(tmp.path().join(PARTIAL_DIR)).unwrap();
        assert_eq!(left.count(), 0);
    }

    #[test]
    fn a_file_is_moved_over_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let [from, taken, link, free] =
            ["from", "taken", "link", "free"].map(|name| tmp.path().join(name));
        std::fs::write(&from, b"theirs").unwrap();
        std::fs::write(&taken, b"mine").unwrap();
        std::os::unix::fs::symlink("nowhere", &link).unwrap();
        for to in [&taken, &link] {
            move_to_free_path(&from, to).unwrap_err();
            assert_eq!(std::fs::read(&from).unwrap(), b"theirs");
        }
        assert_eq!(std::fs::read(&taken).unwrap(), b"mine");
        assert!(link.is_symlink());

        move_to_free_path(&from, &free).unwrap();
        assert!(!from.exists());
        assert_eq!(std::fs::read(&free).unwrap(), b"theirs");
    }

    #[tokio::test]
    async fn promote_writes_nothing_over_what_changed_meanwhile() {
        type Change = fn(&Path);
        let changes: [(bool, Change); 4] = [
            (false, |dest| std::fs::write(dest, b"new").unwrap()),
            (true, |dest| std::fs::write(dest, b"longer").unwrap()),
            // The same size, within the same tick of the clock.
            (true, |dest| {
                let modified = std::fs::metadata(dest).unwrap().modified().unwrap();
                let other = dest.with_extension("tmp");
                std::fs::write(&other, b"new").unwrap();
                let file = std::fs::File::options().append(true).open(&other).unwrap();
                file.set_modified(modified).unwrap();
                std::fs::rename(&other, dest).unwrap();
            }),
            (true, |dest| {
                std::fs::write(dest, b"new").unwrap();
                let file = std::fs::File::options().append(true).open(dest).unwrap();
                file.set_modified(std::time::UNIX_EPOCH).unwrap();
            }),
        ];
        for (is_there, change) in changes {
            let tmp = tempfile::tempdir().unwrap();
            let staging = stage_path(tmp.path(), "op").unwrap();
            std::fs::write(&staging, b"hello").unwrap();
            let dest = tmp.path().join("out.bin");
            if is_there {
                std::fs::write(&dest, b"old").unwrap();
            }
            let replaces = FileState::read(&dest);
            change(&dest);
            let changed = std::fs::read(&dest).unwrap();
            let staged = Staged::new(staging.clone()).await.unwrap();
            staged.promote(&dest, replaces).await.unwrap_err();
            drop(staged);
            assert!(!staging.exists());
            assert_eq!(std::fs::read(&dest).unwrap(), changed);
        }
    }

    #[test]
    fn the_state_of_a_symlink_is_that_of_its_target() {
        let tmp = tempfile::tempdir().unwrap();
        let (target, link) = (tmp.path().join("target"), tmp.path().join("link"));
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let dangling = FileState::read(&link);
        assert!(dangling.is_some());
        std::fs::write(&target, b"hello").unwrap();
        assert_ne!(FileState::read(&link), dangling);
        assert_eq!(FileState::read(&link), FileState::read(&target));
    }

    #[test]
    fn discard_is_idempotent() {
        let tmp = tempfile::tempdir().unwrap();
        let staging = stage_path(tmp.path(), "op-3").unwrap();
        std::fs::write(&staging, b"x").unwrap();
        discard(&staging).unwrap();
        discard(&staging).unwrap(); // already gone — must not error
    }

    #[test]
    fn cleanup_orphans_clears_leftovers() {
        let tmp = tempfile::tempdir().unwrap();
        for name in ["op-1", "op-2", "op-3"] {
            let p = stage_path(tmp.path(), name).unwrap();
            std::fs::write(&p, b"leftover").unwrap();
        }
        let received = first_sync_dir(tmp.path()).join("a.txt");
        std::fs::create_dir_all(received.parent().unwrap()).unwrap();
        std::fs::write(&received, b"received").unwrap();
        let removed = cleanup_orphans(tmp.path()).unwrap();
        assert_eq!(removed, 3);
        assert!(received.exists());
        for _ in 0..2 {
            discard_first_sync(tmp.path()).unwrap();
        }
        let leftover = std::fs::read_dir(tmp.path().join(PARTIAL_DIR))
            .unwrap()
            .count();
        assert_eq!(leftover, 0);
    }

    #[test]
    fn cleanup_orphans_noop_when_dir_missing() {
        let tmp = tempfile::tempdir().unwrap();
        let removed = cleanup_orphans(tmp.path()).unwrap();
        assert_eq!(removed, 0);
    }
}
