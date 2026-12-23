//! Download staging — atomic rename + orphan cleanup.
//!
//! Both [`super::http::HttpEngine`] and [`super::rclone::RcloneEngine`] stage downloads
//! into `<local_root>/.air-drive-partial/<op-id>` and only `rename(2)` them into the
//! final location once the bytes are fully written. The rename is atomic on the same
//! filesystem (POSIX guarantee), which means a crash mid-download never leaves a
//! truncated file at the destination path.
//!
//! The destination can be edited, renamed or deleted at any time: [`Staged::promote`] writes
//! nothing over a file that is not the one the caller compared.
//!
//! On daemon startup, [`cleanup_orphans`] sweeps any leftovers under
//! `.air-drive-partial/` from a previous crash.

use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};
use crate::reconcile::fingerprint;

/// Subdirectory name (relative to the watched local root) used for partial downloads.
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

/// Whether something is at `path`, a dangling symlink included.
pub fn is_there(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok()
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
    /// Take over the bytes written at `path`, a [`stage_path`] or below [`first_sync_dir`].
    pub async fn new(path: PathBuf) -> Result<Self> {
        match fingerprint::compute_local(&path).await {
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
    /// `final_path` is not in that state any more.
    pub fn promote(&self, final_path: &Path, replaces: Option<FileState>) -> Result<()> {
        if FileState::read(final_path) != replaces {
            return Err(changed(final_path));
        }
        match replaces {
            Some(_) => std::fs::rename(&self.path, final_path).map_err(Error::Io),
            None => move_to_free_path(&self.path, final_path),
        }
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        if let Err(e) = discard(&self.path) {
            tracing::warn!(path = %self.path.display(), error = %e, "could not remove partial");
        }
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
mod tests {
    use super::*;

    #[test]
    fn stage_path_creates_partial_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let p = stage_path(tmp.path(), "op-1").unwrap();
        assert!(p.parent().unwrap().is_dir());
        assert_eq!(p.parent().unwrap().file_name().unwrap(), PARTIAL_DIR);
        assert_eq!(p.file_name().unwrap(), "op-1");
    }

    #[tokio::test]
    async fn promote_atomically_moves_into_place() {
        let tmp = tempfile::tempdir().unwrap();
        let staging = stage_path(tmp.path(), "op-2").unwrap();
        let dest = tmp.path().join("out.bin");
        for content in [b"hello", b"again"] {
            std::fs::write(&staging, content).unwrap();
            let staged = Staged::new(staging.clone()).await.unwrap();
            staged.promote(&dest, FileState::read(&dest)).unwrap();
            assert!(!staging.exists());
            assert_eq!(std::fs::read(&dest).unwrap(), content);
            let written = fingerprint::compute_local(&dest).await.unwrap();
            assert_eq!((staged.size, staged.md5.clone()), written);
        }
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
                .unwrap_err();
            drop(staged);
            assert!(!staging.exists());
            assert!(!tmp.path().join(dest).exists());
        }
        assert!(!tmp.path().join("gone").exists());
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
            staged.promote(&dest, replaces).unwrap_err();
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
