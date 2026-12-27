//! Conflict detection + resolution.
//!
//! ## When a conflict fires
//!
//! The continuous reconciler sees a remote change with a new md5. If our
//! `sync_item` recorded fingerprint matches the new remote md5, the change is
//! an echo of our own write — skipped. If the local file still has the last-synced
//! md5, it's a pure remote-side edit — straight Download. The third case is
//! a conflict: both sides drifted from the last-synced fingerprint
//! independently.
//!
//! The local file may also be edited once the Download is queued, so the dispatcher
//! makes the same comparison once the bytes have arrived, before it writes them.
//!
//! Per Q2 of the clarification round the remote version keeps
//! the canonical name; a [`conflict_record`] row is inserted, then the local version is
//! renamed to `<stem>.conflict-YYYYMMDDTHHMMSSZ.<ext>`. Both files then flow through the
//! normal pipelines (Download for the canonical, Upload for the renamed local).
//!
//! In both places the Download is queued before the conflict is opened. After a stop at any
//! step, it runs again, and opens the conflict if the file was not renamed.
//!
//! ## Resolution
//!
//! The user resolves a conflict by deleting one of the two files (or by
//! merging into one and deleting the other). [`cleanup_on_local_delete`] is
//! called from the watcher path on `Deleted` events, and once a deletion made on Drive
//! has removed the local copy: if the deleted path is either side of an open
//! `conflict_record`, or a folder above it, the row is removed and the file's sync
//! proceeds normally.

use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use crate::engine::RemoteFile;
use crate::engine::staging::{is_there, rename_to_free_path, sync_folder_of, sync_in_place};
use crate::error::{Error, Result};
use crate::reconcile::fingerprint;
use crate::state::Db;
use crate::state::conflicts;
use crate::state::items::{self, ItemId, ItemKind, SyncItem};
use crate::state::mapping::MappingId;
use crate::state::ops::{self, Operation};
use crate::state::{clashes, renames, unix_now};

/// The longest file name that the usual filesystems take.
const MAX_NAME_BYTES: usize = 255;

/// Compute the conflict-renamed sibling for a local path:
/// `doc.txt` → `doc.conflict-20260518T093000Z.txt`. Extension-less files get
/// the suffix appended directly (`README` → `README.conflict-...`). A long name is cut to
/// leave room for it.
pub fn conflict_path_for(canonical: &Path, unix_now: i64) -> PathBuf {
    let parent = canonical.parent().unwrap_or_else(|| Path::new(""));
    let file_name = canonical
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("file");
    let mark = format!(".conflict-{}", format_iso_z(unix_now));
    let room = MAX_NAME_BYTES - mark.len();
    let (stem, ext) = match file_name.rfind('.') {
        Some(dot) if dot > 0 && file_name.len() - dot < room => file_name.split_at(dot),
        _ => (file_name, ""),
    };
    let mut end = stem.len().min(room - ext.len());
    while !stem.is_char_boundary(end) {
        end -= 1;
    }
    parent.join(format!("{}{mark}{ext}", &stem[..end]))
}

/// The name of the file that `name`, given by [`conflict_path_for`], is a copy of: the
/// former one, unless it was cut. `None` when it is not such a name.
pub fn original_name(name: &str) -> Option<String> {
    let (stem, rest) = name.rsplit_once(".conflict-")?;
    let (time, ext) = rest.split_at_checked("YYYYMMDDTHHMMSSZ".len())?;
    let is_time = time.bytes().enumerate().all(|(i, byte)| match i {
        8 => byte == b'T',
        15 => byte == b'Z',
        _ => byte.is_ascii_digit(),
    });
    (is_time && (ext.is_empty() || ext.starts_with('.'))).then(|| format!("{stem}{ext}"))
}

/// Record the conflict of the local file of `item` with its version of Drive, then rename that
/// file to its conflict path, which is returned. In that order, a stop between the two leaves a
/// record to drop (see [`drop_unmade`]), not a copy that no conflict tells of.
///
/// The Download of the version of Drive has to be queued: it is what tells that the file is not
/// deleted.
pub async fn open_conflict(
    db: &Db,
    item: &SyncItem,
    local_root: &Path,
    unix_now: i64,
) -> Result<PathBuf> {
    drop_unmade(db, local_root, item).await?;
    let conn = db.connection();
    let canonical = item.relative_path.as_str();
    let canonical_local = local_root.join(canonical);
    let conflict_local = free_conflict_path(&canonical_local, unix_now);
    let conflict_relative = strip_root(&conflict_local, local_root)?;
    let record = conflicts::insert(conn, item.id, canonical, &conflict_relative, unix_now).await?;
    if let Err(e) = std::fs::rename(&canonical_local, &conflict_local) {
        if let Err(e) = conflicts::delete(conn, record).await {
            tracing::warn!(error = %e, canonical, "could not remove the record of a conflict");
        }
        return Err(Error::Mapping(format!(
            "rename {} → {}: {e}",
            canonical_local.display(),
            conflict_local.display()
        )));
    }
    tracing::warn!(
        canonical,
        conflict = conflict_relative.as_str(),
        "opened conflict — both sides will sync, user resolves by deleting one"
    );
    Ok(conflict_local)
}

/// Drop the conflicts of `item` that [`open_conflict`] recorded before it was stopped, without
/// having renamed the file.
///
/// A copy that was made has a row soon after, which stays until its rename or its deletion is
/// seen, so one that has no row and is not on disk is taken as never made.
pub async fn drop_unmade(db: &Db, local_root: &Path, item: &SyncItem) -> Result<()> {
    let conn = db.connection();
    for record in conflicts::list_unresolved(conn).await? {
        let copy = &record.conflict_relative_path;
        if record.sync_item_id == item.id
            && !is_there(&local_root.join(copy))
            && items::get_by_relative_path(conn, item.mapping_id, copy)
                .await?
                .is_none()
        {
            conflicts::delete(conn, record.id).await?;
        }
    }
    Ok(())
}

/// Keep the local file at `path` as the local version of a conflict, for `keeper` to take its
/// name: a Drive item renamed there, or not on disk yet. Unlike in [`open_conflict`], the file
/// is not that Drive item: its own row, and its Drive file if it has one, are renamed with it
/// (see [`clashes::set_aside`]). Returns its new path.
///
/// Nothing is changed when it fails, unless another file has taken the name meanwhile: both stay.
pub async fn move_aside(
    db: &Db,
    mapping_id: MappingId,
    local_root: &Path,
    path: &Path,
    keeper: Option<ItemId>,
) -> Result<String> {
    let now = unix_now();
    let made = NotedRename::make(db, mapping_id, local_root, path, now).await?;
    let (from, to) = (&made.from, &made.to);
    if let Err(e) = clashes::set_aside(db.connection(), mapping_id, keeper, from, to, now).await {
        made.undo().await?;
        return Err(e);
    }
    tracing::warn!(
        canonical = %from,
        conflict = %to,
        "an item of Drive takes the name of a local file, which is kept as a conflict"
    );
    Ok(made.to)
}

/// Keep the new local file of `item` as the local version of a conflict with `file`, which was
/// just created on Drive under that name and is downloaded there.
///
/// Nothing is changed when it fails, unless another file has taken the name meanwhile: both stay.
pub async fn give_name_to(
    db: &Db,
    local_root: &Path,
    item: &SyncItem,
    file: &RemoteFile,
) -> Result<()> {
    let now = unix_now();
    let path = &item.relative_path;
    let local = local_root.join(path);
    let made = NotedRename::make(db, item.mapping_id, local_root, &local, now).await?;
    let given = clashes::give_name_to(db.connection(), item.id, (path, &made.to), file, now).await;
    if !matches!(given, Ok(true)) {
        made.undo().await?;
        given?;
        return Err(Error::Mapping(format!("{path} has just changed")));
    }
    tracing::warn!(
        canonical = %path,
        conflict = %made.to,
        "a file just created on Drive has the name of a new local one, which is kept as a conflict"
    );
    Ok(())
}

/// Have the local file of `item`, just renamed to `path`, leave that name to the Drive file whose
/// row is there and which was not on disk yet. `false`, and nothing is done, when there is none or
/// when the local file cannot be renamed, as when it has another name again.
///
/// With the same content, the local file becomes that Drive file. Otherwise, it is kept as the
/// local version of a conflict, with its row. The download may have come before the rename was
/// reported, and set it aside already.
pub async fn yield_to_new_on_drive(
    db: &Db,
    local_root: &Path,
    item: &SyncItem,
    path: &str,
) -> Result<bool> {
    let (conn, now) = (db.connection(), unix_now());
    let Some(there) = items::get_by_relative_path(conn, item.mapping_id, path)
        .await?
        .filter(|there| {
            there.id != item.id
                && there.kind == ItemKind::File
                && there.trashed_at.is_none()
                && there.remote_id.is_some()
                && there.remote_id != item.remote_id
        })
    else {
        return Ok(false);
    };
    let local = local_root.join(path);
    let is_new = ops::is_queued(conn, there.id, Operation::WriteShortcut).await?
        || there.is_import_pending() && ops::is_queued(conn, there.id, Operation::Download).await?;
    if !is_new && !was_just_synced(&there, &local) || clashes::is_leaving(conn, &there).await? {
        return Ok(false);
    }
    if !is_new && let Some(copy) = copy_without_row(db, local_root, &there).await? {
        renames::follow_local(conn, item.id, &copy, now).await?;
        return Ok(true);
    }
    if !item.is_import_pending()
        && let Ok(content) = fingerprint::compute_local(&local).await
    {
        sync_in_place(&local, local_root).await;
        if clashes::become_new(conn, item, &there, content, now).await? {
            return Ok(true);
        }
    }
    if !is_new {
        return Ok(false);
    }
    // The row is still at the former path, where a file missing after a stop passes for deleted.
    let former = local_root.join(&item.relative_path);
    let made =
        match NotedRename::make_from(db, item.mapping_id, local_root, &local, &former, now).await {
            Ok(made) => made,
            Err(e) => {
                tracing::warn!(error = %e, path, "could not set a renamed file aside");
                return Ok(false);
            }
        };
    let aside = clashes::set_aside_renamed(conn, item, there.id, path, &made.to, now);
    if let Err(e) = aside.await {
        made.undo().await?;
        return Err(e);
    }
    tracing::warn!(
        canonical = %path,
        conflict = %made.to,
        "a file was renamed to the name of a new one on Drive, and is kept as a conflict"
    );
    Ok(true)
}

/// Whether what is at `local` is what `item` was last synced with, and not a file renamed there
/// since, which would have a later `ctime`.
fn was_just_synced(item: &SyncItem, local: &Path) -> bool {
    std::fs::metadata(local).is_ok_and(|file| file.ctime() <= item.last_synced_at)
}

/// The local version of an open conflict of `item` that is on disk and that no row is about.
async fn copy_without_row(db: &Db, local_root: &Path, item: &SyncItem) -> Result<Option<String>> {
    let conn = db.connection();
    for record in conflicts::list_unresolved(conn).await? {
        let copy = record.conflict_relative_path;
        if record.sync_item_id == item.id
            && record.original_relative_path == item.relative_path
            && is_there(&local_root.join(&copy))
            && items::get_by_relative_path(conn, item.mapping_id, &copy)
                .await?
                .is_none()
        {
            return Ok(Some(copy));
        }
    }
    Ok(None)
}

/// The rename of a local file to its conflict name, noted in the state until the conflict is
/// recorded: after a stop between the two, [`undo_noted_renames`] undoes it. That of a file
/// whose path is not UTF-8 is not noted, as the state does not tell its exact name.
///
/// The rename, or its undoing, is on the disk before the note goes: the state would else tell of
/// a file at a path that a power loss took from it, which passes for a deletion.
struct NotedRename<'a> {
    db: &'a Db,
    mapping_id: MappingId,
    /// Where the file goes back.
    original: &'a Path,
    copy: PathBuf,
    from: String,
    to: String,
}

impl<'a> NotedRename<'a> {
    async fn make(
        db: &'a Db,
        mapping_id: MappingId,
        local_root: &Path,
        original: &'a Path,
        now: i64,
    ) -> Result<Self> {
        Self::make_from(db, mapping_id, local_root, original, original, now).await
    }

    /// [`Self::make`], for a file now at `path` that is to go back to `original`.
    async fn make_from(
        db: &'a Db,
        mapping_id: MappingId,
        local_root: &Path,
        path: &Path,
        original: &'a Path,
        now: i64,
    ) -> Result<Self> {
        let copy = free_conflict_path(path, now);
        let made = Self {
            db,
            mapping_id,
            from: strip_root(original, local_root)?,
            to: strip_root(&copy, local_root)?,
            original,
            copy,
        };
        if original.to_str().is_some() {
            conflicts::note_rename(db.connection(), mapping_id, &made.from, &made.to).await?;
        }
        if let Err(e) = tokio::fs::rename(path, &made.copy).await {
            made.forget().await;
            return Err(e.into());
        }
        sync_folder_of(path).await;
        Ok(made)
    }

    async fn undo(&self) -> Result<()> {
        rename_to_free_path(&self.copy, self.original)?;
        sync_folder_of(self.original).await;
        self.forget().await;
        Ok(())
    }

    /// A note left behind does no harm: its copy is not there.
    async fn forget(&self) {
        let conn = self.db.connection();
        if let Err(e) = conflicts::forget_rename(conn, self.mapping_id, &self.to).await {
            tracing::warn!(error = %e, conflict = %self.to, "could not forget the rename of a file");
        }
    }
}

/// Give back their name, the one their row has, to the files that [`move_aside`],
/// [`give_name_to`] or [`yield_to_new_on_drive`] renamed before the daemon was stopped, their
/// conflict not being recorded. What set them aside is still to be
/// done, and opens the conflict again if there is still one.
///
/// Must run before anything takes such a rename for one the user made. A file stays where it is
/// when another one has its name, or once its row has followed it. When neither path is there,
/// the disk may not be mounted: the rename stays noted.
pub async fn undo_noted_renames(db: &Db, mapping_id: MappingId, local_root: &Path) -> Result<()> {
    let conn = db.connection();
    for (from, to) in conflicts::noted_renames(conn, mapping_id).await? {
        let (original, copy) = (local_root.join(&from), local_root.join(&to));
        let (is_original_there, is_copy_there) = (is_there(&original), is_there(&copy));
        if !is_original_there && !is_copy_there {
            continue;
        }
        if !is_original_there
            && items::get_by_relative_path(conn, mapping_id, &to)
                .await?
                .is_none()
        {
            match rename_to_free_path(&copy, &original) {
                Ok(()) => tracing::info!(canonical = %from, conflict = %to,
                    "gave its name back to a file set aside before a stop"),
                Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
                Err(e) => {
                    tracing::warn!(error = %e, canonical = %from, conflict = %to,
                        "could not give its name back to a file set aside before a stop");
                    continue;
                }
            }
        }
        sync_folder_of(&original).await;
        conflicts::forget_rename(conn, mapping_id, &to).await?;
    }
    Ok(())
}

/// [`conflict_path_for`], later by as many seconds as it takes for nothing to be there: a file
/// can have two conflicts within a second.
fn free_conflict_path(canonical: &Path, mut unix_now: i64) -> PathBuf {
    loop {
        let path = conflict_path_for(canonical, unix_now);
        if !is_there(&path) {
            return path;
        }
        unix_now += 1;
    }
}

/// Whether the rename of `from`, the path of `item`, to `to` is the one [`open_conflict`],
/// [`move_aside`], [`give_name_to`] or [`yield_to_new_on_drive`] made. The user can make the same
/// one later: `from` then holds nothing any more, while the version from Drive is there, or on its
/// way, after the daemon's.
pub async fn set_aside(
    db: &Db,
    local_root: &Path,
    item: ItemId,
    from: &str,
    to: &str,
) -> Result<bool> {
    let is_recorded = conflicts::list_unresolved(db.connection())
        .await?
        .iter()
        .any(|c| c.original_relative_path == from && c.conflict_relative_path == to);
    Ok(is_recorded
        && (is_there(&local_root.join(from))
            || ops::is_queued(db.connection(), item, Operation::Download).await?
            || ops::is_queued(db.connection(), item, Operation::WriteShortcut).await?))
}

/// When either side of a `conflict_record` is deleted locally, by itself or with a folder
/// above it, remove the record. Called from `apply_local` on Deleted events, and by the
/// dispatcher for a deletion made on Drive, which no event follows when the file was not on
/// disk. Silent no-op when the path isn't part of any open conflict.
pub async fn cleanup_on_local_delete(db: &Db, relative_path: &str) -> Result<()> {
    let is_gone = |path: &str| {
        path.strip_prefix(relative_path)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    };
    let rows = conflicts::list_unresolved(db.connection()).await?;
    for row in rows {
        if is_gone(&row.original_relative_path) || is_gone(&row.conflict_relative_path) {
            conflicts::delete(db.connection(), row.id).await?;
            tracing::info!(
                cleared = relative_path,
                conflict_id = row.id.0,
                "conflict resolved — one side was deleted"
            );
        }
    }
    Ok(())
}

/// The `/`-separated path of `absolute`, relative to `root`.
pub(crate) fn strip_root(absolute: &Path, root: &Path) -> Result<String> {
    let rel = absolute
        .strip_prefix(root)
        .map_err(|e| Error::Mapping(format!("strip_prefix: {e}")))?;
    Ok(rel
        .to_string_lossy()
        .replace(std::path::MAIN_SEPARATOR, "/"))
}

// ---------------------------------------------------------------------------
// `YYYYMMDDTHHMMSSZ` formatting — no chrono dep
// ---------------------------------------------------------------------------

/// Render a Unix epoch second as `YYYYMMDDTHHMMSSZ`. Pure integer math via
/// Howard Hinnant's days-from-civil inversion.
pub fn format_iso_z(unix_secs: i64) -> String {
    let days = unix_secs.div_euclid(86_400);
    let secs_of_day = unix_secs.rem_euclid(86_400) as u32;
    let h = secs_of_day / 3600;
    let m = (secs_of_day / 60) % 60;
    let s = secs_of_day % 60;
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}{month:02}{day:02}T{h:02}{m:02}{s:02}Z")
}

/// Howard Hinnant's `civil_from_days` — for a count of days since 1970-01-01
/// returns `(year, month, day)` with month in `1..=12`, day in `1..=31`.
fn civil_from_days(days_since_epoch: i64) -> (i32, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = (yoe as i64 + era * 400) as i32;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::staging::tests::synced_in;
    use crate::state::tests::{note_writes, writes};

    // 1_715_000_000 is 2024-05-06T12:53:20Z (verified against the format_iso_z
    // round-trip test below — see the leap-day case).
    const TS_FIXED: i64 = 1_715_000_000;
    const TS_STR: &str = "20240506T125320Z";

    #[test]
    fn conflict_path_keeps_extension() {
        let canonical = Path::new("/x/y/doc.txt");
        let got = conflict_path_for(canonical, TS_FIXED);
        assert_eq!(
            got.to_string_lossy(),
            format!("/x/y/doc.conflict-{TS_STR}.txt")
        );
    }

    #[test]
    fn conflict_path_handles_no_extension() {
        let canonical = Path::new("/x/y/README");
        let got = conflict_path_for(canonical, TS_FIXED);
        assert_eq!(
            got.to_string_lossy(),
            format!("/x/y/README.conflict-{TS_STR}")
        );
    }

    #[test]
    fn conflict_path_handles_dotfile() {
        // A leading-dot file like `.env` has no real "extension" — we treat
        // it as a name + dotted-suffix.
        let canonical = Path::new("/x/.env");
        let got = conflict_path_for(canonical, TS_FIXED);
        assert_eq!(got.to_string_lossy(), format!("/x/.env.conflict-{TS_STR}"));
    }

    #[test]
    fn a_copy_tells_the_name_of_its_original() {
        for name in ["doc.txt", "README", ".env", "a.b.c", "a.conflict-1.txt"] {
            let copy = conflict_path_for(Path::new(name), TS_FIXED);
            let copy = copy.to_str().unwrap();
            assert_eq!(original_name(copy).as_deref(), Some(name));
            let again = conflict_path_for(Path::new(copy), TS_FIXED);
            assert_eq!(
                original_name(again.to_str().unwrap()).as_deref(),
                Some(copy)
            );
        }
        for name in [
            "doc.txt",
            "a.conflict-20240506T125320.txt",
            "a.conflict-20240506T125320Ztxt",
            "a.conflict-2024-506T125320Z.txt",
            "a.conflict-é",
        ] {
            assert_eq!(original_name(name), None, "{name}");
        }
    }

    #[test]
    fn a_long_name_leaves_room_for_the_mark() {
        let mark = format!(".conflict-{TS_STR}");
        let room = 255 - mark.len();
        let name = |stem: &str, ext: &str| format!("{stem}{mark}{ext}");
        for (file, expected) in [
            (
                "a".repeat(room - 4) + ".txt",
                name(&"a".repeat(room - 4), ".txt"),
            ),
            (
                "a".repeat(room - 3) + ".txt",
                name(&"a".repeat(room - 4), ".txt"),
            ),
            ("a".repeat(255), name(&"a".repeat(room), "")),
            (
                "é".repeat(125) + ".txt",
                name(&"é".repeat((room - 4) / 2), ".txt"),
            ),
            (
                format!("a.{}", "b".repeat(250)),
                name(&format!("a.{}", "b".repeat(room - 2)), ""),
            ),
        ] {
            let copy = conflict_path_for(Path::new(&file), TS_FIXED);
            assert_eq!(copy.to_string_lossy(), expected);
        }
    }

    /// The row of `item`, at `doc.txt`.
    async fn doc(db: &Db, item: ItemId) -> SyncItem {
        let conn = db.connection();
        let row = items::get_by_id(conn, item).await.unwrap().unwrap();
        SyncItem {
            relative_path: "doc.txt".to_owned(),
            ..row
        }
    }

    #[tokio::test]
    async fn a_second_conflict_in_the_same_second_keeps_the_first_copy() {
        let (tmp, db, item) = conflicts::tests::open_temp_with_item().await;
        let root = tmp.path().join("root");
        std::fs::create_dir(&root).unwrap();
        let item = doc(&db, item).await;
        let canonical = root.join("doc.txt");
        for content in ["first", "second"] {
            std::fs::write(&canonical, content).unwrap();
            let copy = open_conflict(&db, &item, &root, TS_FIXED).await.unwrap();
            assert_eq!(std::fs::read_to_string(copy).unwrap(), content);
        }
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 2);
    }

    #[tokio::test]
    async fn a_file_that_is_not_renamed_has_no_conflict() {
        let (tmp, db, item) = conflicts::tests::open_temp_with_item().await;
        let item = doc(&db, item).await;
        open_conflict(&db, &item, tmp.path(), TS_FIXED)
            .await
            .unwrap_err();
        let open = conflicts::list_unresolved(db.connection()).await.unwrap();
        assert_eq!(open, []);
    }

    /// The record is on the disk before the file is renamed: without it, the file is not.
    #[tokio::test]
    async fn a_file_edited_on_both_sides_is_renamed_once_its_conflict_is_on_the_disk() {
        let (tmp, db, item) = conflicts::tests::open_temp_with_item().await;
        let (conn, item) = (db.connection(), doc(&db, item).await);
        let root = tmp.path().join("root");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("doc.txt"), "mine").unwrap();
        let stop = "CREATE TRIGGER stop BEFORE INSERT ON conflict_record
                    BEGIN SELECT RAISE(ABORT, 'stopped'); END";
        for (sql, is_renamed) in [(stop, false), ("DROP TRIGGER stop", true)] {
            conn.call(move |c| Ok(c.execute_batch(sql)?)).await.unwrap();
            if is_renamed {
                note_writes(conn, "conflict_record").await;
            }
            let opened = open_conflict(&db, &item, &root, TS_FIXED).await;
            assert_eq!(opened.is_ok(), is_renamed);
            assert_eq!(is_there(&root.join("doc.txt")), !is_renamed);
        }
        assert_eq!(writes(conn).await, [("conflict_record".to_owned(), true)]);
    }

    /// The reason of the failure is told, not that its record could not be removed.
    #[tokio::test]
    async fn a_conflict_whose_record_stays_tells_why_the_file_was_not_renamed() {
        let (tmp, db, item) = conflicts::tests::open_temp_with_item().await;
        let item = doc(&db, item).await;
        let sql = "CREATE TRIGGER stop BEFORE DELETE ON conflict_record
                   BEGIN SELECT RAISE(ABORT, 'stopped'); END";
        let conn = db.connection();
        conn.call(move |c| Ok(c.execute_batch(sql)?)).await.unwrap();
        let error = open_conflict(&db, &item, tmp.path(), TS_FIXED).await;
        let error = error.unwrap_err().to_string();
        assert!(error.contains("rename"), "{error}");
    }

    const COPY: &str = "doc.conflict-20260101T000000Z.txt";

    /// What is in the folder `root`, with its content.
    fn files(root: &Path) -> Vec<(String, String)> {
        let entries = std::fs::read_dir(root).unwrap().map(|entry| entry.unwrap());
        let mut files: Vec<_> = entries
            .map(|entry| {
                let name = entry.file_name().into_string().unwrap();
                (name, std::fs::read_to_string(entry.path()).unwrap())
            })
            .collect();
        files.sort();
        files
    }

    fn named(files: &[(&str, &str)]) -> Vec<(String, String)> {
        let owned = files.iter().map(|(n, c)| (n.to_string(), c.to_string()));
        owned.collect()
    }

    #[tokio::test]
    async fn a_noted_rename_is_undone_unless_its_name_is_taken_or_its_row_followed() {
        const BACK: &[(&str, &str)] = &[("doc.txt", "mine")];
        const ASIDE: &[(&str, &str)] = &[(COPY, "mine")];
        const BOTH: &[(&str, &str)] = &[(COPY, "mine"), ("doc.txt", "other")];
        for (before, has_row, after, is_noted) in [
            (ASIDE, false, BACK, false),
            (BACK, false, BACK, false),
            (BOTH, false, BOTH, false),
            (ASIDE, true, ASIDE, false),
            (&[], false, &[], true),
        ] {
            let (tmp, db, item) = conflicts::tests::open_temp_with_item().await;
            let (conn, mapping) = (db.connection(), doc(&db, item).await.mapping_id);
            let root = tmp.path().join("root");
            std::fs::create_dir(&root).unwrap();
            for (name, content) in before {
                std::fs::write(root.join(name), content).unwrap();
            }
            if has_row {
                items::rename_subtree(conn, mapping, "f", COPY)
                    .await
                    .unwrap();
            }
            conflicts::note_rename(conn, mapping, "doc.txt", COPY)
                .await
                .unwrap();
            undo_noted_renames(&db, mapping, &root).await.unwrap();
            assert_eq!(files(&root), named(after), "{before:?} {has_row}");
            let noted = conflicts::noted_renames(conn, mapping).await.unwrap();
            assert_eq!(!noted.is_empty(), is_noted, "{before:?} {has_row}");
        }
    }

    #[tokio::test]
    async fn a_rename_is_undone_on_the_disk_before_it_is_forgotten() {
        let (tmp, db, item) = conflicts::tests::open_temp_with_item().await;
        let (conn, mapping) = (db.connection(), doc(&db, item).await.mapping_id);
        std::fs::write(tmp.path().join(COPY), "mine").unwrap();
        conflicts::note_rename(conn, mapping, "doc.txt", COPY)
            .await
            .unwrap();
        let sql = "CREATE TRIGGER stop BEFORE DELETE ON conflict_rename
                   BEGIN SELECT RAISE(ABORT, 'stopped'); END";
        conn.call(move |c| Ok(c.execute_batch(sql)?)).await.unwrap();
        // The second time, the file has its name already.
        for times in [1, 2] {
            let undone = undo_noted_renames(&db, mapping, tmp.path()).await;
            undone.unwrap_err();
            assert!(is_there(&tmp.path().join("doc.txt")));
            assert_eq!(synced_in(tmp.path()).len(), times);
        }
    }

    /// Set aside the file of `item`, at `f`, in one of the two ways.
    async fn set_aside_as(db: &Db, root: &Path, item: ItemId, is_given: bool) -> Result<()> {
        let item = items::get_by_id(db.connection(), item).await?.unwrap();
        if is_given {
            let file = RemoteFile {
                id: "theirs".to_owned(),
                mime: "text/plain".to_owned(),
                size: 6,
                md5: Some("md5".to_owned()),
            };
            return give_name_to(db, root, &item, &file).await;
        }
        let path = root.join("f");
        move_aside(db, item.mapping_id, root, &path, None)
            .await
            .map(drop)
    }

    #[tokio::test]
    async fn a_file_set_aside_leaves_no_rename_to_undo() {
        for is_given in [false, true] {
            let (tmp, db, item) = conflicts::tests::open_temp_with_item().await;
            let mapping = doc(&db, item).await.mapping_id;
            let root = tmp.path().join("root");
            std::fs::create_dir(&root).unwrap();
            std::fs::write(root.join("f"), "mine").unwrap();
            let conn = db.connection();
            for table in ["conflict_rename", "conflict_record"] {
                note_writes(conn, table).await;
            }
            set_aside_as(&db, &root, item, is_given).await.unwrap();
            let synced = ["conflict_rename", "conflict_record"].map(|t| (t.to_owned(), true));
            assert_eq!(writes(conn).await, synced);
            let noted = conflicts::noted_renames(conn, mapping).await.unwrap();
            assert_eq!(noted, []);
            let open = conflicts::list_unresolved(conn).await.unwrap();
            let [conflict] = open.as_slice() else {
                panic!("{open:?}");
            };
            let copy = conflict.conflict_relative_path.as_str();
            assert_eq!(files(&root), named(&[(copy, "mine")]));
        }
    }

    /// At each step: the rename is noted, made, and its conflict recorded.
    #[tokio::test]
    async fn a_file_that_cannot_be_set_aside_keeps_its_name() {
        for is_given in [false, true] {
            for step in ["conflict_rename", "disk", "conflict_record"] {
                let (tmp, db, item) = conflicts::tests::open_temp_with_item().await;
                let mapping = doc(&db, item).await.mapping_id;
                let root = tmp.path().join("root");
                std::fs::create_dir(&root).unwrap();
                let conn = db.connection();
                let mut expected = named(&[]);
                if step != "disk" {
                    std::fs::write(root.join("f"), "mine").unwrap();
                    expected = named(&[("f", "mine")]);
                    let sql = format!(
                        "CREATE TRIGGER stop BEFORE INSERT ON {step}
                         BEGIN SELECT RAISE(ABORT, 'stopped'); END"
                    );
                    conn.call(move |c| Ok(c.execute_batch(&sql)?))
                        .await
                        .unwrap();
                }
                let error = set_aside_as(&db, &root, item, is_given).await;
                assert!(error.is_err(), "{step}");
                assert_eq!(files(&root), expected, "{step}");
                // Once renamed, and once it has its name back.
                let synced = if step == "conflict_record" { 2 } else { 0 };
                assert_eq!(synced_in(&root).len(), synced, "{step}");
                let noted = conflicts::noted_renames(conn, mapping).await.unwrap();
                assert_eq!(noted, [], "{step}");
                let open = conflicts::list_unresolved(conn).await.unwrap();
                assert_eq!(open, [], "{step}");
            }
        }
    }

    #[tokio::test]
    async fn a_file_saved_while_another_is_set_aside_is_not_replaced() {
        let (tmp, db, item) = conflicts::tests::open_temp_with_item().await;
        let mapping = doc(&db, item).await.mapping_id;
        let root = tmp.path().join("root");
        std::fs::create_dir(&root).unwrap();
        let path = root.join("doc.txt");
        std::fs::write(&path, "mine").unwrap();
        let made = NotedRename::make(&db, mapping, &root, &path, TS_FIXED).await;
        let made = made.unwrap();
        std::fs::write(&path, "saved").unwrap();
        made.undo().await.unwrap_err();
        let both = named(&[(&made.to, "mine"), ("doc.txt", "saved")]);
        assert_eq!(files(&root), both);
    }

    /// `f`, renamed to `new`, the name of a Drive file still to be downloaded.
    async fn renamed_to_new(root: &Path, db: &Db, f: ItemId) -> SyncItem {
        let conn = db.connection();
        let item = items::get_by_id(conn, f).await.unwrap().unwrap();
        let new = items::insert(
            conn,
            &crate::state::items::NewSyncItem {
                mapping_id: item.mapping_id,
                relative_path: "new".to_owned(),
                kind: ItemKind::File,
                remote_id: Some("new".to_owned()),
                local_inode: None,
                size: Some(6),
                md5: Some("md5".to_owned()),
                last_synced_at: 0,
                state: crate::state::items::ItemState::PendingLocal,
            },
        )
        .await
        .unwrap();
        ops::enqueue(conn, new, Operation::Download, None, 1)
            .await
            .unwrap();
        std::fs::write(root.join("new"), "mine").unwrap();
        item
    }

    #[tokio::test]
    async fn a_renamed_file_not_set_aside_is_back_where_its_row_is() {
        const BACK: &[(&str, &str)] = &[("f", "mine")];
        // The conflict cannot be recorded.
        let (tmp, db, f) = conflicts::tests::open_temp_with_item().await;
        let (conn, root) = (db.connection(), tmp.path().join("root"));
        std::fs::create_dir(&root).unwrap();
        let item = renamed_to_new(&root, &db, f).await;
        let sql = "CREATE TRIGGER stop BEFORE INSERT ON conflict_record
                   BEGIN SELECT RAISE(ABORT, 'stopped'); END";
        conn.call(move |c| Ok(c.execute_batch(sql)?)).await.unwrap();
        let failed = yield_to_new_on_drive(&db, &root, &item, "new").await;
        failed.unwrap_err();
        assert_eq!(files(&root), named(BACK));

        // The daemon is stopped before that.
        std::fs::rename(root.join("f"), root.join("new")).unwrap();
        let (path, former) = (root.join("new"), root.join("f"));
        let mapping = item.mapping_id;
        let made = NotedRename::make_from(&db, mapping, &root, &path, &former, TS_FIXED).await;
        assert!(made.unwrap().to.starts_with("new.conflict-"));
        undo_noted_renames(&db, mapping, &root).await.unwrap();
        assert_eq!(files(&root), named(BACK));
        let row = items::get_by_id(conn, f).await.unwrap().unwrap();
        assert_eq!(row.relative_path, "f");
    }

    /// Its rename is then for the caller to follow.
    #[tokio::test]
    async fn a_file_that_left_the_name_of_a_new_one_is_not_set_aside() {
        let (tmp, db, f) = conflicts::tests::open_temp_with_item().await;
        let item = renamed_to_new(tmp.path(), &db, f).await;
        std::fs::remove_file(tmp.path().join("new")).unwrap();
        let is_aside = yield_to_new_on_drive(&db, tmp.path(), &item, "new").await;
        assert!(!is_aside.unwrap());
        let conn = db.connection();
        assert_eq!(conflicts::list_unresolved(conn).await.unwrap(), []);
        let noted = conflicts::noted_renames(conn, item.mapping_id).await;
        assert_eq!(noted.unwrap(), []);
    }

    /// Its name cannot be told by the state, so its rename is not noted either.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_file_whose_name_is_not_utf8_gets_it_back_as_it_was() {
        use std::os::unix::ffi::OsStrExt;

        let (tmp, db, item) = conflicts::tests::open_temp_with_item().await;
        let (conn, mapping) = (db.connection(), doc(&db, item).await.mapping_id);
        let path = tmp.path().join(std::ffi::OsStr::from_bytes(b"caf\xe9.txt"));
        std::fs::write(&path, "mine").unwrap();
        let made = NotedRename::make(&db, mapping, tmp.path(), &path, TS_FIXED).await;
        let made = made.unwrap();
        assert!(!is_there(&path));
        let noted = conflicts::noted_renames(conn, mapping).await.unwrap();
        assert_eq!(noted, []);
        made.undo().await.unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "mine");
        assert!(!is_there(&made.copy));
    }

    #[test]
    fn format_iso_z_round_trips_known_values() {
        // 1970-01-01T00:00:00Z
        assert_eq!(format_iso_z(0), "19700101T000000Z");
        // 2024-02-29T00:00:00Z — leap day sanity.
        let leap = 1_709_164_800;
        assert_eq!(format_iso_z(leap), "20240229T000000Z");
        // One second before epoch — negative seconds.
        assert_eq!(format_iso_z(-1), "19691231T235959Z");
    }
}
