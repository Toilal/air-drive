//! Desktop trash: moves an item to the trash defined by the freedesktop.org
//! [Trash specification](https://specifications.freedesktop.org/trash-spec/latest/),
//! from which a file manager can restore it.
//!
//! An item goes to the home trash when it is on the same filesystem, else to the
//! trash at the top of its own filesystem. The move is always a `rename(2)`: an
//! item is never copied, nor left half-moved.

use std::ffi::{OsStr, OsString};
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

/// Shared trash directory at the top of a filesystem; also the prefix of the
/// per-user one (`.Trash-<uid>`).
const TOP_TRASH: &str = ".Trash";

const INFO_SUFFIX: &str = ".trashinfo";

/// Longest file name Linux filesystems accept, in bytes.
const NAME_MAX: usize = 255;

const STICKY_BIT: u32 = 0o1000;

/// Move `path` (a file, a directory or a symlink, never its target) to the
/// desktop trash. On error the item is still in place.
pub fn move_to_trash(path: &Path) -> io::Result<()> {
    move_item(path, home_trash()).map(drop)
}

/// Whether `path` is a trash directory sitting inside the synced `root`, or
/// something in one: the home trash, or the one at the top of the root's filesystem
/// or of another one mounted below the root. Nothing there may be synced: moving a file to such a trash
/// would otherwise look like a rename inside the tree.
pub fn is_in_trash(path: &Path, root: &Path) -> bool {
    is_in_trash_of(path, root, home_trash(), |dir| {
        is_filesystem_top(dir, &mount_points())
    })
}

fn is_in_trash_of(
    path: &Path,
    root: &Path,
    home_trash: Option<&Path>,
    is_filesystem_top: impl Fn(&Path) -> bool,
) -> bool {
    if home_trash.is_some_and(|trash| path.starts_with(trash)) {
        return true;
    }
    path.ancestors()
        .take_while(|dir| *dir != root)
        .filter(|dir| dir.file_name().is_some_and(is_top_trash_name))
        .filter_map(Path::parent)
        .any(|top| top == root || is_filesystem_top(top))
}

fn is_top_trash_name(name: &OsStr) -> bool {
    name.as_bytes()
        .strip_prefix(TOP_TRASH.as_bytes())
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(b"-"))
}

/// `$XDG_DATA_HOME/Trash`, symlinks resolved so that it compares with the
/// canonical synced root.
fn home_trash() -> Option<&'static Path> {
    static HOME_TRASH: OnceLock<Option<PathBuf>> = OnceLock::new();
    HOME_TRASH
        .get_or_init(|| {
            let trash = directories::BaseDirs::new()?.data_dir().join("Trash");
            let existing = nearest_existing(&trash)?;
            let missing = trash.strip_prefix(existing).ok()?;
            let resolved = fs::canonicalize(existing).ok()?;
            Some(if missing.as_os_str().is_empty() {
                resolved
            } else {
                resolved.join(missing)
            })
        })
        .as_deref()
}

/// Returns where the item now is.
fn move_item(path: &Path, home_trash: Option<&Path>) -> io::Result<PathBuf> {
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "path has no parent directory",
        ));
    };
    let parent = fs::canonicalize(parent)?;
    let source = parent.join(name);
    fs::symlink_metadata(&source)?;
    let device = fs::metadata(&parent)?.dev();

    if let Some(trash) = home_trash
        && let Some(existing) = nearest_existing(trash)
        && fs::metadata(existing)?.dev() == device
    {
        create_private_dirs(trash)?;
        match move_into(trash, &source, &source) {
            // Two mounts of one filesystem share a device number, yet a rename
            // does not cross them.
            Err(e) if e.kind() == ErrorKind::CrossesDevices => {}
            result => return result,
        }
    }

    let top = filesystem_top(&parent, &mount_points());
    let trash = top_trash(top, nix::unistd::getuid().as_raw())?;
    let recorded = source.strip_prefix(top).unwrap_or(&source);
    move_into(&trash, &source, recorded)
}

fn nearest_existing(path: &Path) -> Option<&Path> {
    path.ancestors().find(|p| p.exists())
}

/// The directory at or above `dir` where its filesystem is mounted.
fn filesystem_top<'a>(dir: &'a Path, mounts: &[PathBuf]) -> &'a Path {
    dir.ancestors()
        .find(|d| is_filesystem_top(d, mounts))
        .unwrap_or(dir)
}

/// The device number alone misses a bind mount, which shares the one of its source;
/// the mount table alone misses a btrfs subvolume, which no rename leaves either.
fn is_filesystem_top(dir: &Path, mounts: &[PathBuf]) -> bool {
    let device = |d: &Path| fs::metadata(d).map(|m| m.dev()).ok();
    match dir.parent() {
        None => true,
        Some(parent) => mounts.iter().any(|m| m == dir) || device(dir) != device(parent),
    }
}

fn mount_points() -> Vec<PathBuf> {
    fs::read("/proc/self/mountinfo")
        .map(|table| parse_mount_points(&table))
        .unwrap_or_default()
}

/// The fifth field of each line of `/proc/self/mountinfo`, whose blanks and
/// backslashes are written as `\` and three octal digits.
fn parse_mount_points(table: &[u8]) -> Vec<PathBuf> {
    table
        .split(|b| *b == b'\n')
        .filter_map(|line| line.split(|b| *b == b' ').nth(4))
        .map(|field| {
            let mut out = Vec::with_capacity(field.len());
            let mut rest = field;
            while let Some((&byte, tail)) = rest.split_first() {
                let escaped = (byte == b'\\')
                    .then(|| tail.get(..3))
                    .flatten()
                    .and_then(|digits| std::str::from_utf8(digits).ok())
                    .and_then(|digits| u8::from_str_radix(digits, 8).ok());
                out.push(escaped.unwrap_or(byte));
                rest = if escaped.is_some() { &tail[3..] } else { tail };
            }
            PathBuf::from(OsString::from_vec(out))
        })
        .collect()
}

/// The user's trash at the top of a filesystem: `.Trash/<uid>` when an
/// administrator set up a valid `.Trash`, else `.Trash-<uid>`.
fn top_trash(top: &Path, uid: u32) -> io::Result<PathBuf> {
    let shared = top.join(TOP_TRASH);
    let shared_is_valid = fs::symlink_metadata(&shared)
        .is_ok_and(|m| m.file_type().is_dir() && m.mode() & STICKY_BIT != 0);
    if shared_is_valid {
        let own = shared.join(uid.to_string());
        if ensure_owned_dir(&own, uid).is_ok() {
            return Ok(own);
        }
    }
    let own = top.join(format!("{TOP_TRASH}-{uid}"));
    ensure_owned_dir(&own, uid)?;
    Ok(own)
}

/// Create `dir` if missing, and refuse one that is a symlink or someone else's:
/// the top of a filesystem may be writable by everyone.
fn ensure_owned_dir(dir: &Path, uid: u32) -> io::Result<()> {
    match DirBuilder::new().mode(0o700).create(dir) {
        Err(e) if e.kind() != ErrorKind::AlreadyExists => return Err(e),
        _ => {}
    }
    let meta = fs::symlink_metadata(dir)?;
    if meta.file_type().is_dir() && meta.uid() == uid {
        Ok(())
    } else {
        Err(io::Error::new(
            ErrorKind::PermissionDenied,
            format!("{} is not a trash directory of this user", dir.display()),
        ))
    }
}

fn create_private_dirs(dir: &Path) -> io::Result<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(dir)
}

/// Move `source` into `trash` under a free name. `recorded` is the original path
/// written for the file manager.
fn move_into(trash: &Path, source: &Path, recorded: &Path) -> io::Result<PathBuf> {
    let files = trash.join("files");
    let infos = trash.join("info");
    create_private_dirs(&files)?;
    create_private_dirs(&infos)?;
    let name = source.file_name().unwrap_or_default();

    let mut attempt = 1u32;
    loop {
        let trashed_name = numbered_name(name, attempt);
        attempt = attempt.saturating_add(1);

        let mut info_name = trashed_name.clone();
        info_name.push(INFO_SUFFIX);
        let info = infos.join(info_name);
        // Creating the info file exclusively is what reserves the name.
        let mut info_file = match OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&info)
        {
            Ok(f) => f,
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        };
        let target = files.join(&trashed_name);
        if fs::symlink_metadata(&target).is_ok() {
            fs::remove_file(&info)?;
            continue;
        }

        let moved = info_file
            .write_all(info_contents(recorded).as_bytes())
            .and_then(|()| fs::rename(source, &target));
        return match moved {
            Ok(()) => Ok(target),
            Err(e) => {
                let _ = fs::remove_file(&info);
                Err(e)
            }
        };
    }
}

/// `name`, then `name.2`, `name.3`…, shortened so that its info file's name fits.
fn numbered_name(name: &OsStr, attempt: u32) -> OsString {
    let number = if attempt == 1 {
        String::new()
    } else {
        format!(".{attempt}")
    };
    let bytes = name.as_bytes();
    let mut end = bytes.len().min(NAME_MAX - INFO_SUFFIX.len() - number.len());
    // Never cut inside a UTF-8 sequence.
    while end < bytes.len() && end > 0 && bytes[end] & 0b1100_0000 == 0b1000_0000 {
        end -= 1;
    }
    let mut out = bytes[..end].to_vec();
    out.extend_from_slice(number.as_bytes());
    OsString::from_vec(out)
}

fn info_contents(recorded: &Path) -> String {
    format!(
        "[Trash Info]\nPath={}\nDeletionDate={}\n",
        percent_encode(recorded),
        chrono::Local::now().format("%Y-%m-%dT%H:%M:%S"),
    )
}

fn percent_encode(path: &Path) -> String {
    let mut out = String::new();
    for &byte in path.as_os_str().as_bytes() {
        if byte.is_ascii_alphanumeric() || b"/-_.~".contains(&byte) {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    struct Fixture {
        _tmp: tempfile::TempDir,
        root: PathBuf,
        home_trash: PathBuf,
    }

    fn fixture() -> Fixture {
        let tmp = tempfile::tempdir().unwrap();
        let base = fs::canonicalize(tmp.path()).unwrap();
        let root = base.join("synced");
        fs::create_dir(&root).unwrap();
        Fixture {
            root,
            home_trash: base.join("data/Trash"),
            _tmp: tmp,
        }
    }

    fn info_of(trashed: &Path) -> String {
        let trash = trashed.parent().unwrap().parent().unwrap();
        let mut name = trashed.file_name().unwrap().to_owned();
        name.push(INFO_SUFFIX);
        fs::read_to_string(trash.join("info").join(name)).unwrap()
    }

    #[test]
    fn file_goes_to_the_home_trash_with_its_original_path() {
        let fx = fixture();
        let file = fx.root.join("été 100%.txt");
        fs::write(&file, b"content").unwrap();

        let trashed = move_item(&file, Some(&fx.home_trash)).unwrap();

        assert!(!file.exists());
        assert_eq!(trashed, fx.home_trash.join("files/été 100%.txt"));
        assert_eq!(fs::read(&trashed).unwrap(), b"content");
        let info = info_of(&trashed);
        let lines: Vec<&str> = info.lines().collect();
        assert_eq!(lines[0], "[Trash Info]");
        assert_eq!(
            lines[1],
            format!("Path={}/%C3%A9t%C3%A9%20100%25.txt", fx.root.display())
        );
        let date = lines[2].strip_prefix("DeletionDate=").unwrap();
        let date = chrono::NaiveDateTime::parse_from_str(date, "%Y-%m-%dT%H:%M:%S").unwrap();
        let age = chrono::Local::now().naive_local() - date;
        assert!(age.num_seconds().abs() < 60, "local time expected: {date}");
        let mode = fs::metadata(&fx.home_trash).unwrap().mode() & 0o777;
        assert_eq!(mode, 0o700);
    }

    #[test]
    fn folder_is_one_entry_with_everything_in_it() {
        let fx = fixture();
        let dir = fx.root.join("docs");
        fs::create_dir_all(dir.join("sub")).unwrap();
        fs::write(dir.join("sub/a.txt"), b"a").unwrap();
        fs::write(dir.join(".DS_Store"), b"x").unwrap();

        let trashed = move_item(&dir, Some(&fx.home_trash)).unwrap();

        assert!(!dir.exists());
        assert_eq!(fs::read(trashed.join("sub/a.txt")).unwrap(), b"a");
        assert!(trashed.join(".DS_Store").exists());
        let entries = fs::read_dir(fx.home_trash.join("info")).unwrap().count();
        assert_eq!(entries, 1);
    }

    #[test]
    fn same_name_twice_keeps_both() {
        let fx = fixture();
        let file = fx.root.join("a.txt");
        let mut trashed = Vec::new();
        for content in [b"one", b"two"] {
            fs::write(&file, content).unwrap();
            trashed.push(move_item(&file, Some(&fx.home_trash)).unwrap());
        }
        assert_eq!(fs::read(&trashed[0]).unwrap(), b"one");
        assert_eq!(fs::read(&trashed[1]).unwrap(), b"two");
    }

    #[test]
    fn an_entry_without_its_info_file_is_not_overwritten() {
        let fx = fixture();
        let orphan = fx.home_trash.join("files/a.txt");
        fs::create_dir_all(orphan.parent().unwrap()).unwrap();
        fs::write(&orphan, b"orphan").unwrap();
        let file = fx.root.join("a.txt");
        fs::write(&file, b"new").unwrap();

        let trashed = move_item(&file, Some(&fx.home_trash)).unwrap();

        assert_eq!(fs::read(&orphan).unwrap(), b"orphan");
        assert_eq!(fs::read(&trashed).unwrap(), b"new");
        assert!(!fx.home_trash.join("info/a.txt.trashinfo").exists());
    }

    #[test]
    fn a_symlink_is_moved_not_its_target() {
        let fx = fixture();
        let target = fx.root.join("target.txt");
        fs::write(&target, b"t").unwrap();
        let link = fx.root.join("link");
        symlink(&target, &link).unwrap();

        let trashed = move_item(&link, Some(&fx.home_trash)).unwrap();

        assert!(target.exists());
        assert!(fs::symlink_metadata(&link).is_err());
        assert_eq!(fs::read_link(trashed).unwrap(), target);
    }

    #[test]
    fn an_unusable_trash_leaves_the_file_in_place() {
        let fx = fixture();
        let file = fx.root.join("a.txt");
        fs::write(&file, b"content").unwrap();
        fs::create_dir_all(fx.home_trash.parent().unwrap()).unwrap();
        fs::write(&fx.home_trash, b"not a directory").unwrap();

        assert!(move_item(&file, Some(&fx.home_trash)).is_err());
        assert_eq!(fs::read(&file).unwrap(), b"content");
    }

    #[test]
    fn a_failed_move_leaves_no_info_file() {
        let fx = fixture();
        let dir = fx.root.join("dir");
        fs::create_dir(&dir).unwrap();
        // A directory cannot be moved into itself.
        let trash = dir.join("Trash");

        assert!(move_item(&dir, Some(&trash)).is_err());
        assert!(dir.exists());
        assert_eq!(fs::read_dir(trash.join("info")).unwrap().count(), 0);
    }

    #[test]
    fn a_missing_file_is_reported_as_not_found() {
        let fx = fixture();
        for missing in ["gone.txt", "gone/a.txt"] {
            let err = move_item(&fx.root.join(missing), Some(&fx.home_trash)).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::NotFound);
        }
    }

    #[test]
    fn the_longest_file_name_can_be_trashed() {
        let fx = fixture();
        // 255 bytes, with a two-byte character across the cut.
        let name = format!("{}é{}", "a".repeat(244), "b".repeat(9));
        assert_eq!(name.len(), NAME_MAX);
        let file = fx.root.join(&name);
        fs::write(&file, b"content").unwrap();

        let trashed = move_item(&file, Some(&fx.home_trash)).unwrap();

        assert_eq!(trashed.file_name().unwrap().to_str(), Some(&name[..244]));
        assert!(info_of(&trashed).contains("%C3%A9bbbbbbbbb\n"));
    }

    #[test]
    fn another_filesystem_uses_its_own_trash() {
        let fx = fixture();
        let shm = Path::new("/dev/shm");
        let device = |p: &Path| fs::metadata(p).map(|m| m.dev());
        if !matches!((device(shm), device(&fx.root)), (Ok(a), Ok(b)) if a != b) {
            eprintln!("skipped: /dev/shm is not another filesystem here");
            return;
        }
        let other = tempfile::Builder::new()
            .prefix("air-drive-trash-")
            .tempdir_in(shm)
            .unwrap();
        let name = format!("{}.txt", other.path().file_name().unwrap().display());
        let file = other.path().join(&name);
        fs::write(&file, b"content").unwrap();

        let trashed = move_item(&file, Some(&fx.home_trash)).unwrap();
        let info = info_of(&trashed);
        let content = fs::read(&trashed).unwrap();
        let trash = trashed.parent().unwrap().parent().unwrap().to_owned();
        fs::remove_file(&trashed).unwrap();
        fs::remove_file(trash.join("info").join(format!("{name}{INFO_SUFFIX}"))).unwrap();
        // Only succeeds on empty directories: another entry keeps them.
        for dir in [trash.join("files"), trash.join("info"), trash.clone()] {
            let _ = fs::remove_dir(dir);
        }

        assert!(trash.starts_with(shm), "{}", trash.display());
        assert_eq!(content, b"content");
        assert!(!file.exists());
        assert!(!fx.home_trash.exists());
        let relative = file.strip_prefix(shm).unwrap();
        assert!(info.contains(&format!("Path={}\n", relative.display())));
    }

    #[test]
    fn mount_points_are_read_from_the_mount_table() {
        let table = b"36 35 98:0 /src /home/me/My\\040Drive rw,noatime - ext4 /dev/sda1 rw\n\
                      37 35 0:5 / /dev/shm rw shared:3 - tmpfs tmpfs rw\n";
        let expected = ["/home/me/My Drive", "/dev/shm"].map(PathBuf::from);
        assert_eq!(parse_mount_points(table), expected);
        assert!(mount_points().contains(&PathBuf::from("/")));
    }

    #[test]
    fn a_bind_mount_is_a_filesystem_top() {
        let fx = fixture();
        let dir = fx.root.join("a/b");
        fs::create_dir_all(&dir).unwrap();
        let mounts = [fx.root.join("a"), fx.root.clone()];
        assert_eq!(filesystem_top(&dir, &mounts), fx.root.join("a"));
    }

    #[test]
    fn top_trash_prefers_a_valid_shared_directory() {
        let fx = fixture();
        let uid = nix::unistd::getuid().as_raw();
        let own = fx.root.join(format!(".Trash-{uid}"));
        assert_eq!(top_trash(&fx.root, uid).unwrap(), own);

        let shared = fx.root.join(TOP_TRASH);
        fs::create_dir(&shared).unwrap();
        fs::set_permissions(&shared, fs::Permissions::from_mode(0o777)).unwrap();
        assert_eq!(top_trash(&fx.root, uid).unwrap(), own, "no sticky bit");

        fs::set_permissions(&shared, fs::Permissions::from_mode(0o1777)).unwrap();
        assert_eq!(
            top_trash(&fx.root, uid).unwrap(),
            shared.join(uid.to_string())
        );
    }

    #[test]
    fn top_trash_refuses_a_symlink() {
        let fx = fixture();
        let uid = nix::unistd::getuid().as_raw();
        let elsewhere = fx.root.join("elsewhere");
        fs::create_dir(&elsewhere).unwrap();
        symlink(&elsewhere, fx.root.join(format!(".Trash-{uid}"))).unwrap();
        let err = top_trash(&fx.root, uid).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    }

    #[test]
    fn trash_directories_inside_the_root_are_recognised() {
        let root = Path::new("/mnt/disk");
        let home = Path::new("/mnt/disk/.local/share/Trash");
        let nested = root.join("nested");
        let inside = |p: &str| is_in_trash_of(&root.join(p), root, Some(home), |dir| dir == nested);
        assert!(inside(".Trash"));
        assert!(inside(".Trash/1000/files/a.txt"));
        assert!(inside(".Trash-1000"));
        assert!(inside(".Trash-1000/files/a.txt"));
        assert!(inside(".local/share/Trash/files/a.txt"));

        assert!(inside("nested/.Trash-1000/files/a.txt"));

        assert!(!inside(""));
        assert!(!inside("nested/a.txt"));
        assert!(!inside(".Trashed"));
        assert!(!inside("sub/.Trash-1000/a.txt"));
        assert!(!inside(".local/share/a.txt"));
    }
}
