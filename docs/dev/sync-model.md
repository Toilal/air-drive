# Sync model

air-drive's reason to exist is **event-driven synchronization on both sides** —
not periodic polling. This document explains how events on each side become
convergent operations, and how echoes and conflicts are handled. Read
[architecture](architecture.md) first for the module map.

## Two event sources

### Local side — inotify + debounce

The `watch` module wraps `notify` (inotify on Linux). Raw filesystem events are
noisy — a single save can produce several events — so they pass through a
**debouncer** (`watch/debounce.rs`) before becoming `WatchEvent`s.

The channel the watcher writes to has **no limit**: nothing reads it during the
[start-up scan](#startup-catch-up), and an event dropped there would be a change that never
reaches Drive. The channels after it hold 1,024 events each, and wait for room.

Files whose **name** matches any `[watch].ignore_patterns` glob are dropped at
this stage: no upload, no rename propagation, no delete propagation. The patterns
never apply to a **folder**, live or at start-up: it is synced whatever its name. What it holds is
listed when it is created or changed, and each file found is matched too, by `apply_local`: it sends
no file with an ignored name, whatever asks it to. See
[configuration](../user/configuration.md#default-ignore-patterns).

Symlinks are classified by `watch::classify_local` according to the
`[watch].symlinks` policy — the single source of truth shared by the live
watcher filter and the `reconcile` tree walkers. Under `skip` (default) a
symlink is ignored; under `follow` it is resolved to its target (a file or
directory), with two guards: a link whose target resolves **outside** the
watched root is skipped, and directory-symlink cycles are broken by tracking
visited canonical paths. See [configuration](../user/configuration.md#symlinks). What
becomes of the items of Drive at the path of a link that is not followed is told in
[Links in the place of synced items](#links-in-the-place-of-synced-items).

When a **new directory** is created, a file dropped into it can land before
`notify` registers the recursive watch on the new subdir, so the file's own
event is never delivered. To avoid silently missing it, `apply_local`'s
`Created(dir)` handling **rescans the new directory** and enqueues every entry
already inside it, but the files with an ignored name.

A **within-tree rename** arrives from inotify as a correlated `From`+`To` pair
(matched by cookie) and becomes a single `Renamed` event. A **move out of the
watched tree** — most commonly a desktop file manager moving a file to the
trash — is a lone `From` with no matching `To`. The watcher buffers each `From`
for `RENAME_CORRELATION_TTL` (1 s — the halves of a real rename arrive together,
so this is a generous margin that also bounds detection latency); a buffered
`From` that never gets its `To` is emitted as a `Deleted` (so the deletion
propagates to Drive), driven either by the next event's sweep or, on an
otherwise quiet tree, by a small reaper task. This keeps "send to trash" on the
prompt event-driven path instead of waiting for the safety-net reconcile.

Because such a `Deleted` comes about a second late, the path may hold a new file by
then. `apply_local` treats a deletion of a path that exists again, as the same kind
of item, as an edit of it.

A **rename to or from an ignored name** depends on what was renamed, which only the
destination tells (`watch::resolve_rename`):

- a **folder** is a `Renamed`, like any other;
- a **file renamed to an ignored name** is left in the buffer, to expire into a
  `Deleted`. The deletion waits because some editors save by renaming the file to a
  backup name (`*~`) before writing the new one;
- a **file leaving its ignored name** is a `Created`.

Renames in a row (`a` to `b`, then `b` to `c`) are followed as one, by the debouncer, or
by the watcher when an intermediate folder with an ignored name was already gone when its
rename was read.

The debouncer reports events in the order they happened, and **never loses a rename** to
what follows it on the same path, since it is what tells which item is there:

- an edit of the renamed file is part of the `Renamed`, whose handling checks the content;
- its deletion is also the `Deleted` of the former path;
- what happened in a folder just before its rename is reported after it, under the new
  path.

When something with an ignored name is removed or moved out of the tree, nothing on disk
tells what it was. The watcher emits a `DeletedIfDir`, which `apply_local` handles as a
`Deleted` when a folder is synced at that path, and drops otherwise.

A `delete_remote` can wait, while the sync is paused or Drive is unreachable. When the
item is back at its path before it runs, live or at start-up, it is cancelled
(`ops::cancel_remote_delete`). When its deletion was already running, the item is
uploaded again as a new one, a folder with everything in it. A file with an ignored name, which
Drive has when it was put there by another client, and the shortcut of a
[Google Doc](#native-google-docs) have their deletion cancelled in the same way, but are never
uploaded. Another file saved under the name of that shortcut leaves the deletion of the doc
queued, and is uploaded as a new one once it has run.

A **folder deleted on Drive** takes what it contains there along. The dispatcher drops the
rows of all that Drive had in it (`renames::on_drive_in`): a row left behind would tell that
the file is still synced, and it would not be uploaded if the folder came back. What is on
disk is queued again as new: the folder that came back while its deletion was running, or
what was renamed out of it meanwhile. A folder that comes back later is uploaded as a new
one, live or at start-up; it is not taken out of Drive's trash.

A file moved out of the folder before must not leave with it: the `delete_remote` of a
folder waits for every `rename_remote` of another item queued before it, whatever their
paths (`runtime::next_op`). One that was given up holds nothing, nor does one that
failed 10 times with a transient error while Drive was reachable.

A desktop trash can sit **inside** the synced folder: `.Trash` or `.Trash-<uid>` when
that folder, or a folder below it, is the top of a filesystem, or the home trash when it
contains `$XDG_DATA_HOME`. The watcher and the local tree walks skip it
(`trash::is_in_trash`), and a move into it is a `Deleted`, not a `Renamed`.

### Remote side — changes.list + pageToken

The `drive::changes` module polls the Drive
[`changes.list`](https://developers.google.com/drive/api/reference/rest/v3/changes/list)
endpoint using a persisted `pageToken`, every `remote_poll_interval` seconds
(clamped to `[10, 60]`). Each delta becomes a `RemoteChange`.

Short polling is used because Drive offers no push mechanism without a public
HTTPS endpoint. The interval budget keeps the daemon well under Drive's quota
(1000 req / 100 s / user). This is still "event-driven" in spirit: the daemon
reacts to *changes*, not to a full re-scan.

A change is in the synced folder when the parents of its file lead up to the id of that
folder. "My Drive" also has an alias, `root`, which is never the id of a parent. The mapping
holds the real id from the moment Drive gives it, at `air-drive map` or at a start. Until
then (`drive::root::RemoteRoot`), as after a start with Drive unreachable, each poll asks for
it first: no change is read and the `pageToken` stays where it is, so nothing is missed. The
operations that need the folder wait for it too.

A change only names the parent of its file. To place it, the poller walks the folders above
up to the synced one, with one `files.get` for each it does not know yet. A folder that is
not accessible (`Error::is_not_accessible`: 404, or 403 but for a limit reached) is the end of
the walk: the file is out of the synced folder, and its change is skipped. Any other failure
tells nothing about the folder, and the changes [wait](#a-folder-drive-fails-on).

## From events to operations

The reconciler (`reconcile::continuous`) has two entry points consumed by the
daemon loop:

- `apply_local(WatchEvent)` — local change → `pending_operation` rows.
- `apply_batch(RemoteBatch)` — the remote changes of a poll → `pending_operation` rows, with
  one `apply_remote(RemoteChange)` for each.

They run one at a time, and the dispatcher picks no operation meanwhile.

Both are **stateless beyond the database**, but for what was applied of a batch that comes
[again](#a-folder-drive-fails-on): they read/write SQLite and never talk to the engine. The dispatcher (`daemon::runtime`) is what actually executes
operations. This separation means a crash between "enqueue" and "execute" loses
nothing — the op is durably queued.

The operation vocabulary (the `op` column of `pending_operation`):

```
upload            download
delete_local      delete_remote
rename_local      rename_remote
create_dir_local  create_dir_remote
write_shortcut
```

The schema also accepts `mark_conflict`, which nothing queues.

A path the reconciler sees for the first time is recorded as a `sync_item` in
`pending_local` (`skipped` for a [native Google Doc](#native-google-docs)), in the transaction
that queues its first op (`items::insert_with_operation`): if the daemon stops
halfway neither is written, and the item is still new when Drive reports it again or when
the [start-up scan](#startup-catch-up) finds it. Once the dispatcher
completes the `upload` / `download` (or `create_dir_local` / `create_dir_remote` — a folder is
also promoted whenever it is created or found on Drive while resolving a child's
parent chain), the row moves to `synced`; this is
the state the shell overlay reads for its per-file emblem. Only `pending_*` rows
are promoted — a `conflict` or `skipped` row keeps its state.

**Creating a file.** A name is not unique in a Drive folder, and the file may have been
created there since the last poll. Before a first upload (`runtime::NewFile`), the dispatcher
therefore lists what the Drive folder has under that name, with one `files.list`. Files that
have a row are left out: they are only waiting to be renamed or deleted there.

| On Drive, under that name          | What is done                                               |
| ---------------------------------- | ---------------------------------------------------------- |
| nothing                            | the file is created                                        |
| a file with the same content       | the row is linked to it, nothing is sent                   |
| a file with a content this upload tried to send | the row is linked to it, and the content replaced |
| a file with another content        | that file keeps the name: the local one is renamed to a [conflict](#conflicts) copy, which its row and its `upload` follow, and the file from Drive gets a row of its own and a `download` (`conflict::give_name_to`) |

What Drive has without an md5, a folder or a Google Doc, does not count. A listing can be late:
the file found is read again by its id, and one in the trash or renamed since does not count
either.

`SyncEngine::upload` creates the file through the Drive API, with an id made beforehand
(`metadata::generate_id`) and kept in the payload of the `upload`, with the path and the md5
sent, before anything is sent (`ops::record_creation`), and
[on the disk](state-schema.md#what-survives-a-power-loss) by then. An answer can be lost although
the file was created.
The row is then linked to it by that id (`renames::link_creation`), whatever the file is called
by then, by the first that finds it:

- **the change that reports it** (`apply_remote`), which is then applied like any other: a
  rename or an edit made on Drive since is not lost;
- **the next attempt**, which looks for the id before anything else. Drive also refuses to
  create a second file with it (`409`, `Error::is_id_taken`). If the file was trashed since,
  another id is made, and the file is created again.

Until then, the row counts as one that may be on Drive. A local rename since the path sent
queues a `rename_remote` once it is linked, a deletion, of the file or of a folder it is in by
then, queues a `delete_remote`, which looks for the id too, and a program that saves by renaming
a new file over it updates it. A file deleted or replaced before its id is kept is not sent.

A file created on Drive between the look-up and the upload leaves two files of the same name
there, both kept.

**Uploading an edit.** `update` replaces the content of the tracked Drive id with
a resumable upload through the Drive API. Drive swaps the content only once every
byte has arrived, so an interrupted transfer leaves the remote file as it was. It
is not routed through `rclone copyto`: when the local file changes mid-transfer
(an editor or password manager saving several times in a row), rclone finds a
checksum mismatch, removes the destination and retries as a new file. The tracked
id would end up in Drive's trash, and that trash would come back through
`changes.list` as a deletion of the local file. The dispatcher records the
fingerprint Drive reports, not the hash taken before the transfer, so a file that
changed in between is compared against what Drive actually holds.

Just before it sends anything, `update` compares the md5 Drive has now with that of the
versions the edit may replace, for a change made on Drive is only read by the next poll. This
is part of the contract of `SyncEngine::update`:

| On Drive                                       | What is done                              |
| ---------------------------------------------- | ----------------------------------------- |
| the last version synced (none for a file still to be imported) | the edit is sent          |
| the content of the local file                  | nothing is sent, the fingerprint is recorded |
| another version                                | nothing is sent, that version is queued for `download`, which opens a [conflict](#conflicts) |
| in the trash                                   | nothing is sent, and the upload is retried until the poll reports it: the file then follows it to the [desktop trash](#deletions-on-drive), and the upload is dropped |
| no md5, or refused for a reason about the file | the edit is sent                          |

A change made on Drive while the bytes are being sent is replaced: Drive offers no conditional
update.

An answer can be lost although Drive got everything, when the daemon is killed for instance.
The md5 of what is about to be sent is therefore kept in the payload of the `upload` first
(`ops::record_sending`). As long as an `upload` of the file is queued, a version it tried to
send is the daemon's own (`ops::maybe_sent`): a later edit may replace it, a deletion may
delete it, and `apply_remote` takes it for an echo.

An `upload` whose file is missing is retried: the file was just deleted, which drops the
row and its operations, or renamed, which gives the row its new path.

**Downloading.** Like an `upload`, a `download` holds no path. The engine only stages the
bytes; nothing is touched in the tree until they are all there, so that a download that
fails leaves the local file as it is. `runtime::place` then puts them where the row is. The
file may have been renamed or edited since the operation was queued, while it waited for a
retry, or while the bytes arrived, and the disk can be ahead of the row:

- **Where**: when the file, or a folder above it, is not where its row says, the
  dispatcher gives the row one second to follow a rename
  (`runtime::once_rename_is_seen`), or two when a folder is missing, for a move out of the
  synced folder to be reported. Past that the file was deleted, and it is written again: its `delete_remote` and
  those of the folders above it are cancelled (see
  [below](#a-new-version-on-drive-of-what-is-deleted-locally)).
- **What**: the content of the local file is compared with the last version synced and with
  the bytes received, not with the version announced when the operation was queued, which
  Drive may not have any more:

  | The local file                               | What is done                                |
  | -------------------------------------------- | ------------------------------------------- |
  | is not there, or is the last version synced  | the version from Drive is written           |
  | is the version from Drive                    | nothing is written                          |
  | was edited, and Drive still has the last version synced | nothing is written, the edit is uploaded |
  | was edited, and so was Drive                 | a [conflict](#conflicts): it is set aside, then the version from Drive is written |

  A file found where a new Drive file goes is another one: it counts as edited. One that
  cannot be read is not replaced, and the operation is retried.
- **Still**: the rows (`batch_gate`) and the file (`staging::FileState`: device, inode, size,
  modification and change times) have to be as they were before the comparison, or everything is
  looked at again. `Staged::promote` checks the file a last time just before `rename(2)`.

The fingerprint recorded is that of the bytes received, not of a later read of the file, so
that an edit saved just after is sent.

An `upload` waits for a `download` queued for the same file (`runtime::next_op`): Drive has a
version not seen here yet, which the edit may not replace. A download given up
after `MAX_ATTEMPTS` holds nothing, nor does one that failed 10 times with a transient error
while Drive was reachable: the `upload` then finds that version on Drive, and queues its
download again.

`delete_remote` (and the directory variant) is addressed **by Drive id**, not by
path: the engine PATCHes `trashed=true` or issues a `files.delete`, depending on
[`[sync].remote_deletes`](../user/configuration.md#sync--synchronisation-policy)
(default `trash`, recoverable). It is **not** routed through `rclone` — rclone's
Drive backend addresses by path, so it cannot locate an object given only its id
(the same reason `rename_remote` goes straight to the Drive API). The trashed/
deleted echo that later returns from `changes.list` is dropped by the `in_flight`
tracker, which is consulted before both the `removed` and `trashed` branches of
`apply_remote`. An item that no longer exists on Drive (`404`) is deleted already: it
is a success, and its rows are settled as after any deletion.

**Files the user doesn't own.** Trashing a file requires ownership, so
propagating a local delete of a merely-shared file fails with `403
insufficientFilePermissions`. That error is permanent (never retried). The
dispatcher falls back to **"Remove from My Drive"** — a `files.update` clearing
the file's parents, which unlinks it from the user's tree (the owner keeps their
copy), matching the local deletion. One erased or no longer shared meanwhile is
settled in the same way. If even that is refused (e.g. the file lives
in a folder the user doesn't own), the dispatcher gives up gracefully: it marks
the `sync_item` `skipped` so neither side re-syncs it and logs an actionable
warning, rather than looping on a delete that can never succeed.

### A new version on Drive of what is deleted locally

A deletion is of the version that was on the computer. A newer one from Drive that was never
there, its `download` still queued or the change not read yet, stays on Drive and comes back
on the computer, in the same Drive file.

- **A file.** Just before it deletes anything, `delete_remote` compares the md5 Drive has now
  with that of the last version synced and of those an `upload` may have sent
  (`ops::maybe_sent`). This is part of the contract of `SyncEngine::delete_remote`, and costs
  one request. Over another version nothing is deleted, and that version is queued for
  `download`. A file that is in Drive's trash already, that has no md5, or that Drive refuses
  to describe for a reason about the file, is deleted. The version is not looked at for a
  Google Doc shortcut, nor for an item that was [replaced](#local-renames).
- **A folder** is deleted in one move, and only what is queued is looked at. When a `download`
  waits for a file below it, given up or not (`renames::download_below`), the deletion of the
  folder is replaced by that of each other item it contained that was on disk
  (`renames::bring_back`). The folder comes back with the files that were waiting, new or
  changed, and the rest is deleted. Downloads given up get another round of attempts.
- **What is written first.** A `download` or a `create_dir_local` can run before the
  `delete_remote` of the same file, or of a folder above it. It cancels that deletion in the
  same way before it writes anything, once the move of a missing folder had the time to be
  reported. Otherwise the deletion would take the new version for
  the one synced, or the watcher would see the folder come back and keep on Drive files that
  are not on the computer any more.

A change of a file that is not read yet is not seen when its folder is moved out of the synced
folder in one move: it would take a listing of each folder. The new version is in Drive's trash,
or erased with `remote_deletes = "permanent"`.

## Local renames

The rows of `sync_item` follow a local rename **as soon as it is seen**, those below a
folder included, in the transaction that queues the `rename_remote`
(`renames::follow_local`). The database then always describes the disk, however long the
rename takes to reach Drive: the sync can be paused, Drive unreachable or the queue long.

While its `rename_remote` is queued, an item is **waiting**: Drive still has it under its
former name. Its row and Drive are matched by Drive id, never by name:

- **The operation holds no path.** It moves the Drive item to where its row is when it
  runs, so that several renames end up right. That of a [conflict copy](#conflicts) only
  changes the name.
- **What is sent to Drive** in a folder that waits goes to the id of its row
  (`runtime::ensure_remote_folder`). A folder on Drive whose name is out of date is never
  taken for a new local one of that name. The order of the operations does not matter,
  but for the [deletion of a folder](#local-side--inotify--debounce).
- **What Drive reports** carries the former path (`continuous::local_path_of`). A waiting
  item keeps the path of its row, so the local rename wins over one made on Drive
  meanwhile. Anything in a folder that waits, or below one, is placed under the row of the
  closest such folder, found by the ids the poller gives with the change.
- **A renamed file** is also queued for `upload`, which does nothing when its content is
  the one last synced.
- **A renamed folder** is then [looked at](#lost-events) for what changed in it right after the
  rename.

A row already at the new path gives way (`renames::make_room`): what it described was
**replaced** on disk. If it is linked to a Drive item, that item is deleted by its id: its
row is set apart under `.air-drive-partial/replaced/`, with only its `delete_remote`, and
what Drive still reports about it is ignored. What was just added to a replaced folder on
Drive, and is not on disk yet, is moved to the folder that took its place first. Otherwise its queued upload goes to the moved
file. Three exceptions:

- a file new on Drive and not on disk yet, or a Google document whose shortcut is not, keeps its row and its name when a local file is renamed to
  it (`conflict::yield_to_new_on_drive`). With the same content, the two become that Drive file, and
  the other one is deleted on Drive; otherwise the renamed file is set aside as the local version of
  a [conflict](#conflicts), its row and its Drive file with it. When the download came first and set
  the file aside before its rename was reported, the row follows it to its copy;
- a file just imported from Drive in the renamed folder keeps its row;
- a file that is not on Drive yet, renamed over a synced one, is how many programs save:
  the row there stays, and its Drive file gets the new content (`renames::save_over`).

An item renamed before it was ever uploaded is created under its new name. If the rename
comes while it is being created, the `rename_remote` is queued once its Drive id is known.

A `rename_local` can be queued before a local rename and run after it:

- **It goes to the folder of its item on Drive**, found by its Drive id
  (`clashes::path_on_disk`), whatever its path was when the operation was queued. A folder
  renamed since, on either side, takes the renamed file along, and a new one under its
  former name does not get it. The queued path is for a folder that has no row yet.
- **It is dropped by a local rename of its own item**, which wins (`renames::follow_local`).
- **It is dropped when Drive reports the item at the path of its row again**: the rename was
  undone there (`ops::cancel_local_rename`). One that has [begun](#startup-catch-up) goes on, as the
  disk can have a part of it: the change waits, the cursor being held, and undoes it once it is over. One that was given up is dropped.
- **Only the last one of an item runs** (`ops::is_superseded`, `ops::drop_older`): another
  would bring back an older name, or clash with a local file for a name it no longer has.
- **It is not queued, or not run, when its item would go into itself**: the folder it was
  moved into on Drive was moved into it locally. The local move wins, and a
  `rename_remote` puts the item back on Drive (`renames::stays_out`). Drive refuses the
  move of the other folder until then, so it is retried.
- **It can run before the local rename is reported.** An item or a folder that is not on
  disk where its row tells was just renamed or deleted: the operation creates nothing and
  is retried (`runtime::rename_on_disk`). After `SETTLING_ATTEMPTS` failures, it goes on
  with what is on disk.
- **It brings back a folder deleted locally**, for the item moved into it on Drive to stay on
  both sides. The `delete_remote` of the folder waits for it (`ops::local_rename_into`), and
  is replaced by that of each other item the folder contained (`renames::bring_back`).
- **It keeps a local file that already has the name** (`daemon::moves`). The disk is looked
  at just before the rename, so a file the daemon has not seen yet is kept too:
  - with **the same content**, a single file is left. The Drive file of the local one, if it
    has one, is deleted by its id (`clashes::merge_into`). A file whose new version waits to be
    downloaded has another content, and one renamed on Drive too is no duplicate;
  - with **another content**, the renamed item keeps the name as on Drive, and the local file
    becomes the local version of a [conflict](#conflicts) (`conflict::move_aside`). The
    shortcut of a [Google Doc](#native-google-docs) is renamed here only: Drive can have two
    documents of the same name. It stays so while its name is taken
    (`clashes::stays_aside`).
- **A folder joins a local one of the same name**, file by file, as above. The local folder
  is that of the renamed one from then on. If it was being deleted, as the parent folder the
  renamed one was moved out of, what else it contains still is
  (`ops::delete_local_all_but`). If it was on Drive too, Drive keeps the two folders of that
  name, each with its files.
- **It waits for a name that is being given up**, without counting an attempt
  (`clashes::to_run_before`): by an item deleted or renamed on Drive too, whose
  `delete_local` or `rename_local` has not run yet, or by a folder Drive has under another
  name, whose `rename_remote` has not run yet. What is still to be downloaded in the renamed
  folder and clashes is waited for too, to be compared; if it cannot be downloaded, the local
  file is set aside. Two files that swap their names do
  not wait for each other, and one becomes a conflict copy.
- **It is retried when its name was held by a file that is gone from the disk**
  (`clashes::settle_clashes`), for the deletion or the rename of that file to be reported.
  If its deletion is already queued, the row is set apart like that of a replaced item.
  Nothing reports a folder deleted while the daemon was stopped: after `SETTLING_ATTEMPTS`,
  it gives its name up.

The version from Drive of an [edit conflict](#conflicts) keeps the row: the local version,
which the daemon renames itself, does not take it along and is a new file.

## Deletions on Drive

A file or folder trashed on Drive, permanently deleted, or no longer accessible
becomes a `delete_local`. The dispatcher moves the local copy to the desktop trash
([`trash`](architecture.md#module-layout-src)), or erases it, depending on
[`[sync].local_deletes`](../user/configuration.md#sync--synchronisation-policy). It
does not look at the content: edits not uploaded yet leave with the file, and are in
the trash.

- **The rows.** A *trashed* file keeps its `sync_item` as a tombstone (`trashed_at`),
  so that a restore on Drive downloads it back to where Drive has it now. Until then the
  row is `pending_local`, like that of a new Drive file: its absence from the disk is not a
  deletion. It stops being a tombstone only once the download is queued, so that a restore
  cut short is done when Drive reports it again. After a permanent deletion or a loss of
  access, the row is dropped. A tombstone holds the path for its own file only: another
  Drive item that lands there takes it.
- **A folder** leaves in one move, and the filesystem reports nothing for what it
  contains. The dispatcher settles the rows of the whole subtree at once
  (`items::settle_deleted_subtree`): tombstones for its files, or no row at all. A row
  left behind would look like a local deletion at the next start, and the file would be
  trashed on Drive.
- **Its children** may be reported too, before or after it. The reconciler applies a
  whole batch of changes before the dispatcher picks an operation, and the pending
  deletion of a folder takes the place of those below it (`runtime::next_op`), so the
  trash holds one entry for the folder. What Drive moved out of the folder is moved
  first, whatever the order of the changes.
- **The echo** of the removal is dropped when the row is a tombstone or is gone, and
  while a `delete_local` is pending for the item or a folder above it.
- **When the trash cannot be used**, the item stays in place and the operation follows
  the usual [retries](#failure-handling-and-back-off); the daemon never falls back to
  erasing. If Drive reports the item as live again meanwhile, the pending deletion is
  cancelled.

## Echo suppression

When air-drive uploads a file, Drive's `changes.list` will later report that
very change — and a download we perform triggers a local inotify event. Left
unchecked, these "echoes" would ping-pong forever.

The reconciler consults `sync_item` (the per-path record of last-synced size /
md5 / inode) to recognise a change it caused itself and drop it. The `in_flight`
tracker (`daemon/in_flight.rs`) covers the window where an op is mid-execution. When an
update sent nothing, or a deletion failed or found
[another version](#a-new-version-on-drive-of-what-is-deleted-locally), Drive reports nothing more: what was skipped meanwhile was a change made there, and the
dispatcher applies it (`runtime::apply_skipped`).

One subtlety: a freshly **locally-created** file/folder is uploaded, and its
`changes.list` echo can arrive *before* the upload op has written the new Drive
id back onto the `sync_item` (so the by-`remote_id` lookup misses). To avoid
re-importing our own creation (a duplicate / churn), `apply_remote` also checks
the id kept in the queued uploads, which links the row, then
the resolved path: if a row already exists there, the change is the echo of a
local create whose remote-id link is still pending, and it is suppressed — the
upload op owns linking the id.

The row there can also be that of another Drive file, trashed or renamed in the same batch, as
when an application saves by a new file of the same name. The new one then waits: the change
cursor stays until the other one has left the path, and the next poll reads the new one again
(`waits_for_its_path`). What was applied is not applied again meanwhile.

A pure **remote rename / move** of a regular file (same `remote_id`, unchanged
md5, but a different resolved path) would otherwise be indistinguishable from an
echo and dropped. So `apply_remote` checks the resolved path *before* the md5
echo test: a path change on a known file enqueues a `rename_local` (mirroring the
folder and gdoc rename branches) rather than a re-download, and a combined
rename-plus-edit also queues a `download`, in either order. After our own local
rename, the row already has the new path, so the returning echo resolves to the
same path and is correctly suppressed.

### Folder rename vs file move

A file's resolved path can change for two reasons, and they need opposite
handling. Before treating a path change as a per-file rename, `apply_remote`
compares the change's **parent id** to the directory it tracks at the file's old
parent path:

- **Same parent id** → the *folder* was renamed in place (the child keeps its
  parent, only the name changed). Drive may deliver only the child's change, or
  deliver it before the folder's own change. Moving the child alone would strand
  the emptied old directory and let the watcher re-upload it as a duplicate
  folder. So the daemon enqueues the `rename_local` for the **directory** — an
  idempotent subtree move that carries every child and removes the old path.
  What Drive reports of the child itself is applied too: its own `rename_local` when its
  name changed, or when one to a name it had meanwhile is still queued, and a `download`
  when its md5 changed.
- **Different parent id** → a genuine move into another folder → per-file
  `rename_local`.

When a directory `rename_local` finds its destination already populated (a child
downloaded into the new path first, under an eventual-consistency cascade), it
**merges** the source subtree into the destination and drops the emptied source
instead of failing with `ENOTEMPTY`. The DB rewrite (`items::rename_subtree`) drops the
source row when the one at the new path is that of the same Drive item, or of one still to
be downloaded; another file there is an error, never dropped. Together these make a remote folder rename converge however
Drive orders or splits the underlying change events (issue #19).

## Native Google Docs

Native Google formats (`application/vnd.google-apps.*` — Docs, Sheets, Slides,
Drawings, …) have no md5 and no byte stream Drive will hand us, so they cannot be
synced as opaque files. Instead of leaving them invisible, the daemon writes a
**local shortcut file**: a small JSON pointer carrying the doc's web URL and Drive
id (mirroring the Google Drive desktop client's `.gdoc`/`.gsheet`/`.gslides`
files). The mime → extension/URL mapping lives in `reconcile/shortcut.rs`.

- **Naming**: the pointer sits at the doc's path plus a per-type extension, e.g. a
  Google Doc named `Notes` becomes `Notes.gdoc`; a Sheet `Budget` → `Budget.gsheet`.
  Unknown native types fall back to `.glink`.
- **One-directional**: shortcuts are written, renamed, and removed to track the
  remote doc, but **never uploaded back**. Their `sync_item` rows carry
  `state = skipped`, which both surfaces them in `air-drive status` (the `skipped`
  block) and tells `apply_local` to ignore the on-disk pointer instead of treating
  it as a regular file to upload. A pointer without a row, left by a folder that is no
  longer mapped or copied by the user, is told by its content (`shortcut::is_shortcut`),
  and stays local.
- **Flow**: `apply_remote` (continuous) and the initial reconciliation pass detect
  a native doc, persist the `skipped` row, and write the pointer — the continuous
  path via a queued `write_shortcut` operation (the dispatcher renders the payload
  to disk), the initial pass synchronously. A rename on Drive enqueues a
  `rename_local` to move the pointer; a trash/delete flows through the normal
  `delete_local` path (matched by `remote_id`), removing the pointer. A content
  edit of the doc is a no-op — the pointer URL is stable.

## Initial reconciliation

The one-shot initial pass lives in `reconcile/mod.rs` and runs automatically on
the first `start` of a mapping, i.e. when the Drive change cursor is empty (on an
interactive terminal the daemon confirms first; see
[CLI reference](../user/cli.md#start)). `air-drive map` empties the cursor when it changes
the account or either folder, with everything that describes the former ones
(`mapping::reset_sync_state`): rows of another folder would have the start-up scan take
their files for deleted. The pass:

1. Asks Drive for the change cursor (`changes.getStartPageToken`), then walks the local tree
   and the remote tree once.
2. Reconciles directories on both sides (so empty folders propagate and every
   remote parent folder exists, with its id cached, before any file moves). A local file at
   the path of a Drive folder is first set aside as a [conflict](#conflicts), the folder
   keeping the name: it takes part in the rest of the pass under its new name, and an ignored
   one stays ignored. One that an interrupted pass had synced is still the same Drive file,
   which is renamed with it. A Drive file at the path of a local folder stays on Drive only, with a
   warning in the log.
   A [link that is not followed](#links-in-the-place-of-synced-items) at the path of a
   folder of Drive is set aside too, and so is one above it.
3. Writes a local shortcut + `skipped` row for each native Google Doc. When a link is at its
   path, only the row is recorded, and the start-up scan queues the writing (`write_shortcut`).
4. Classifies every leaf as `local-only`, `remote-only`, or `both`, dropping any
   whose **name** matches a `[watch].ignore_patterns` glob — the same filter the
   continuous watcher applies, so a pattern means the same thing during bootstrap
   and steady state.
5. Records the `both` files that have the same md5. With another one, the file from Drive
   is to keep the name, but nothing is changed here: once the transfers are over, the local one
   is queued for `upload` as a new file, which
   [finds the other one](#from-events-to-operations) on Drive. If it was deleted meanwhile, the
   one from Drive is queued for `download`.
6. Fetches the `remote-only` set (`reconcile/downloads.rs`) by batches of 1,000 files or 1 GiB
   at most, one [`SyncEngine::bulk_download`](architecture.md#sync-engine) each, so that the
   files appear as the sync goes. The engine writes to `.air-drive-partial/first-sync/`, never
   to the synced folder, which can change at any time. After a batch, each file:
   - is moved to its path when nothing is there, and recorded with the size and md5 of what was
     received. A folder of another filesystem is reached by a copy, made in a
     `.air-drive-partial/` next to the file and then renamed;
   - otherwise gets the row and the queued `download` of a new file of Drive. A file created
     there meanwhile is compared with it once it is downloaded: linked when the content is the
     same, otherwise a [conflict](#conflicts), the one from Drive keeping the name. If it is gone
     by then, the one from Drive takes its place;
   - gets the same queued `download` when it was not received, or when what was received cannot be
     read or [synced to the disk](state-schema.md#what-survives-a-power-loss). Only a full disk
     stops the pass. A batch that fails without Drive
     or the account being the cause does not stop the next ones. rclone writes a few characters
     otherwise in a name (a line break or another control character, `／`, `‛`), and is not given
     such a name.

   Among items of the same name in the same place on Drive, a folder is preferred, otherwise a
   single file is queued for `download` from the start, as rclone would take either one. The
   others stay on Drive only, with a warning in the log.

   A folder that is deleted here meanwhile is made again for the files still to be placed in it.
   What an interrupted batch had received in `.air-drive-partial/first-sync/` is put in place
   when Drive still has the same content. The rest of that folder is dropped before the first
   batch, and the folder is gone once the downloads are over.
7. Creates the `local-only` files on Drive, as described [below](#uploads-of-the-first-sync).
8. Persists the change cursor **last**.

What changes during the pass, which can last for hours, is synced after it:

- **On Drive**: the cursor is older than the walk, so the first poll reports it, along with
  what the pass did itself. The rows tell the latter apart, like any other echo.
- **On the computer**: the [start-up scan](#startup-catch-up) runs once the watcher is on.

The pass fails when the folder at the local path is no longer the one it started with, as when
its disk was unmounted: the scan would take every file recorded for deleted. This is looked at
before the downloads are recorded, as they may be in the bare folder, and before the cursor is
stored. The next start then [looks for the files](#none-of-the-synced-files-is-there) recorded
before.

The reconciler owns every policy decision here — the engine only moves the exact paths it is
handed, so the transfers can never sync an ignored or native-Doc file, nor replace either
version of a conflicting one.

### Uploads of the first sync

Drive can have changed a lot since it was listed: the downloads alone can take hours. So each
file is created on its own, like [any new file](#from-events-to-operations), 8 at a time
(`reconcile::first_uploads`):

- Its folder must still be where it was, not renamed, moved or deleted, nor any folder above it,
  or the file would be out of the synced folder with nothing to tell of it. Each folder is
  looked up again after 10 seconds. Otherwise the file is queued for `upload`, which goes by the
  path and creates the folder again.
- Its name is looked up in that folder just before. When Drive has a file there, nothing is sent
  and the local one is queued for `upload`: that operation links the two when the content is the
  same, and opens a [conflict](#conflicts) otherwise.
- It is created with an id made beforehand; the ids are asked for 100 at a time. Its row is
  recorded as soon as Drive has it, with the size and md5 that Drive tells: an edit made while
  it was sent is then a difference with the row, that a scan finds.
- When it fails for a reason of its own, it is queued for `upload` with that id, so that a
  creation whose answer was lost is found again. The others go on. When Drive cannot be reached
  or refuses the account, asked for something that depends on no item after a transient error,
  the pass stops, and starts over at the next `start`.

Each file takes three requests or more. `DriveHttp` holds them to the quota, 10 a second once a
burst of 100 is spent, so about 3 small files a second go up. The number of files done is
logged at `info` every 10 seconds.

Persisting the cursor last means an interrupted initial pass leaves files copied
but no cursor; the next `start` simply re-runs the (idempotent) pass — md5-equal
files, those just uploaded included, are recorded without re-transfer. The rows of the
interrupted pass are dropped first, with their operations, when Drive no longer has the same
item at the same path (`reconcile::forget_what_moved`). A listing can be late to tell of a file
that was just uploaded, so one it misses is asked for by its id, which the row has, or the
queued `upload` of a creation that got no answer. A `both` file that
such a pass had synced, and that changed on one side only since, is no conflict: its new
version is uploaded, or queued for `download`.

## Conflicts

A conflict is a file modified on **both** sides between syncs. The version from Drive
keeps the name. The local one is renamed at once to a sibling
(`<stem>.conflict-<UTC>.<ext>`), uploaded as a new file, and a row in `conflict_record`
holds both paths (`conflict::open_conflict`), so neither edit is lost. Conflicts are
surfaced via `air-drive status`.

One is looked for when a change is read from Drive (`apply_remote`), and again when the
bytes of its [download](#from-events-to-operations) are there: the file may have been
edited while it waited, was tried again, or while the daemon was stopped. An edit made before
the change is read is not sent over it, and queues that download itself.

Either way the `download` is queued before the conflict is opened, so the file set aside is not
taken for deleted at the next start if the daemon stops there. It is not left to the `download`
alone: the file can be deleted on Drive before that has run, and the edit would go with the
local file. When the conflict cannot be opened, as in a read-only folder, it is left to the
`download`, which is tried again.

The record is written, and [on the disk](state-schema.md#what-survives-a-power-loss), before the
file is renamed, and removed if the rename fails. After a stop
between the two, the file still has its name, and the conflict is opened again. The record
without a copy is dropped then, or by the `download` when there is no conflict any more
(`conflict::drop_unmade`). It is told by its copy, which is neither on disk nor in `sync_item`.
A copy that the user renamed before the daemon ever saw it looks the same: both files are then
synced, but their conflict is not listed any more.

A new local file whose name was just [taken on Drive](#from-events-to-operations) opens one too,
as does each file that differs at the [initial reconciliation](#initial-reconciliation). The
local file is one of its own there: its row goes with it. A local file that has the path of a
Drive folder at that pass opens one with the folder.

So does a local file renamed to the name of a [new Drive file](#local-renames) that is not
downloaded yet.

A file renamed on Drive to the name of a local one with another content opens one too. The
renamed file keeps the name, and unlike the local version of an edit, the local file is one
of its own: its row goes with it, so its Drive file is renamed, or it is uploaded under its
new name if it was not on Drive (`clashes::set_aside`). That `rename_remote` leaves the file
in its folder on Drive, which may be shared, even when the renamed folder it comes with has
taken the place of that one on the computer.

In these cases the record comes after the rename, as it goes with changes of the rows. Both
paths are written in `conflict_rename` before the rename, and removed with the transaction that
records the conflict, or once the file has its name back after an error. Both writes are
[on the disk](state-schema.md#what-survives-a-power-loss) before what comes next, the rename or
the item of Drive written at the freed path. So is the rename before its note is removed
(`staging::sync_folder_of`), and so is its undoing: the file would else pass for deleted, and its
Drive file go to the trash. After a stop between the
two, the next start gives the file its name back (`conflict::undo_noted_renames`), as the scan
would take the copy for a new file and the file for a deleted one. The operation that had set it
aside is still queued, as is the download of a new Drive file, or the initial reconciliation still to be made, and opens the conflict
again if there is still one. This comes before the [look for the synced
files](#none-of-the-synced-files-is-there), and again when they are found after a wait. Nothing is
renamed when another file has the former path, or when the row of the file has followed it since:
the copy is then a file like any other. When neither path is on disk, as when it is not mounted,
the rename stays noted. If the user renamed a folder above the copy meanwhile, or if the path is
not UTF-8, which the state cannot tell exactly, the copy is synced as a new file.

The two paths **follow the renames** of either file, or of a folder above it, made locally
or on Drive, in the transaction that moves the rows (`conflicts::follow`). The user settles
a conflict by leaving a single file: it is closed when one of them is deleted, with its
folder or not, or renamed over the other. A `delete_local` closes it too, once it has removed
the item: nothing is reported for a version from Drive trashed there before its `download`.

Detection compares three fingerprints: the local file's **current** md5, the
**last-synced** md5 (`sync_item`), and the **remote** md5. A conflict is opened
only when local differs from last-synced *and* from remote. If local already
equals remote, the two sides agree — this is a re-delivery of a change already
applied to disk whose `sync_item` fingerprint isn't persisted yet (the change
feed can hand the same entry back before the `Download` op records the new md5),
so it is treated as a no-op rather than a spurious conflict.

## Links in the place of synced items

A symlink that is not followed (`links::find`: any link with `symlinks = "skip"`, one that is
dangling or leads out of the synced folder with `follow`) can be at the path of an item of
Drive, or of a folder above it. What it leads to is not that item: it is not compared with
the version of Drive, and nothing is read, written or deleted through the link.

- **Something of Drive is to be put there**: the link is renamed as the local version of a
  [conflict](#conflicts) first (`links::move_aside`), and is not uploaded. This holds for
  `download`, `create_dir_local`, `write_shortcut`, and for the destination of a
  `rename_local`, whose folder is created again when a link has replaced it.
- **The start-up scan** queues no deletion for a row that has such a link at its path or above.
  What the row stands for is not on disk any more, so it is written again
  (`links::download_again`): its `download`, `create_dir_local` or `write_shortcut` is queued,
  and the row set back to `pending_local`, which is that of an item still to be written. The
  link can then be removed, or renamed, without it being a deletion. The same is done for what
  was synced in a folder when the link in its place is set aside. Left out: an item in the
  trash of Drive, one whose deletion, or that of a folder above it, is queued on either side,
  and a file with an ignored name. A row that is not linked to a file of Drive is dropped: if
  an `upload` without an answer created one, the poll that reports it finds a new file. The
  type of a Google Doc is told by the extension of its shortcut.
  The comparison of what was [renamed during the scan](#startup-catch-up) does the same, and
  leaves out a path below such a link. It first cancels the deletions queued for what a
  link replaced there: the scan may have queued them as it missed the link. A file really
  deleted before then comes back. Once the daemon runs, a rename leaves such a deletion queued.
- **An event of the watcher** below the link is about what the link leads to, and is dropped. A
  move from there is a creation, and a move to there a deletion.
- **An `upload`** queued before the link took the place of the file sends nothing, and neither
  do the uploads of the first sync. That of a new file drops its row,
  unless its `delete_remote` is queued, which is then left to run.
- **A `delete_local`** leaves the link, and settles the rows.
- **A `rename_local`** of an item that has a link at its path or above leaves the link: only the
  rows move, and the item is downloaded at its new path.

While the daemon runs, a link that comes after the deletion of an item changes nothing to that
deletion, which is sent to Drive like any other. One that replaces a file at once (`ln -sf`) is no
deletion: the row stays `synced`, up to the next version of the file or the next start.

## Failure handling and back-off

What happens to an operation that fails depends on what the failure is about:

- **The operation itself** (a 4xx answer about the item, an unreadable local file, a full
  disk, …): it is retried with exponential back-off, initial 1 s, doubling, capped at
  60 s, with ±20 % jitter, up to `MAX_ATTEMPTS` (10). It is then **given up**: it stays in
  `pending_operation` with its `last_error`, is no longer selected, and `air-drive status`
  lists it in the `failed` section, apart from the pending ones. It gets another round of
  attempts at the next start, or leaves the queue when a later operation of the same kind
  succeeds for its item.
- **Drive, unreachable or unavailable** (`Error::is_transient`: network, 429, 5xx, 403
  rate limit), or **the account** (`Error::Oauth`): no attempt is counted, so that an
  outage, however long, loses nothing. The operation is tried again within a minute, or
  once the account is linked again.

After a transient failure the dispatcher asks Drive for something that depends on no item
(`DriveHttp::probe`). If that fails too, it sets the `transient` block below and postpones
the other operations that need Drive (`ops::hold_until`): while the block lasts, one
operation a minute tries Drive instead of each spending its own retries. Those that only
touch the disk go on. If Drive answers, only the operation that failed waits: an item
Drive keeps failing on does not hold the others.

When Drive answers again, clearing the block makes the operations that waited due at once,
in the same transaction.

rclone exits with the same code whether Drive is unreachable or the file is the problem.
`RcloneEngine` therefore probes Drive when rclone fails, and returns the error of the probe
if it is transient or about the account: the dispatcher needs to know nothing of rclone.

`blocked_kind` separates **terminal** failures that need user action — `auth`
(re-link), `remote` (watched folder gone), `mapping`
([synced files missing](#none-of-the-synced-files-is-there)) — from
the **recoverable** `transient` kind. When a `changes.list` poll, or an operation,
fails past the HTTP layer's own retry budget (network / 5xx), the poller or the
dispatcher flips to `transient` so `status` shows "Drive unreachable" instead of
stalling silently. It never takes the place of a terminal kind (`meta::set_transient`).
The next poll that succeeds, or the next operation if Drive then answers a probe, clears it
(`meta::clear_if_transient`, which leaves the terminal kinds in place), so `status`
reports healthy again on its own once Drive recovers.

### A folder Drive fails on

`changes.list` can answer while the `files.get` of a folder above a changed file fails
without telling whether the folder is accessible:

- **The account is refused**: the poll ends there and sets the `auth` block, as when
  `changes.list` is refused.
- **Drive fails on the folder** (unreachable, 5xx, an answer that is not that of Drive): the
  changes of a poll are applied together, as what was moved out of a deleted folder has to be
  moved first. So none is applied, the cursor does not move, and the next poll reads them all
  again. No block is set, since Drive is not unreachable. The folder is asked for once at each
  poll, without the retries of the HTTP layer.

A folder that has failed for `MAX_FAILED_POLLS` (10) polls in a row does not hold the other
changes any longer. They are applied without those of the files in it, nor the deletion of a
folder that one of these files, or folders, is still in on the computer: it may have been
moved out of it on Drive, and would be deleted along. The cursor stays where it is until the
folder answers (`RemoteBatch::new_token` is `None`), so each poll, and a restart, reads
everything again. `continuous::apply_batch` skips the changes it has already applied: each
time would queue their operations once more.

However long a change is held, an edit made here meanwhile does not replace the version it
brings: an [upload](#from-events-to-operations) looks at Drive first.

### Access-token refresh

The daemon never runs an interactive OAuth flow — only `air-drive link` does.
It uses a refresh-only token provider (`drive::refresh`) that renews the access
token from the refresh token stored in `tokens.json` and classifies failures:

- connection failure, timeout, `429` or `5xx` from the token endpoint →
  `Error::Network`, handled like any other transient Drive failure (retried on
  the next tick, `transient` block);
- any other rejection (`invalid_grant` — revoked, or past the 7-day cap of a
  `Testing` OAuth client — `invalid_client`, …) or a missing refresh token →
  `Error::Oauth`, which sets the terminal `auth` block.

Whenever the cached access token is stale the provider re-reads `tokens.json`,
so the tokens written by `air-drive link` are picked up by a running daemon
without a restart (`link` also clears the `auth` block).

## None of the synced files is there

A disk that is not mounted leaves a bare folder at its mount point, where the start-up scan
would take every file for deleted. So before the daemon asks Drive anything, `start`
(`ensure_local_files`) looks for the files that were synced (`reconcile::missing_files`), and
stops at the first one it finds. When there is none, the disk is taken for missing, whatever
else the folder holds: a stray file at the mount point tells nothing.

A file whose creation on Drive was under way is looked for too, since the scan would delete it
there. Not looked for: a file whose deletion, or that of a folder above it, is queued on
either side, one from Drive that was never written here, one with an ignored name, and one
below a symlink that is not followed, in the place of its folder. Folders
and native Google Docs are not either, as the start-up scan keeps their rows when they are
deleted while the daemon is stopped. The local version of a file in [conflict](#conflicts),
set aside, stands for that file, and so does what is at the path of a rename queued by a
version whose rows had not followed, or interrupted (see [Startup
catch-up](#startup-catch-up)).

- In a terminal, the user is asked. On yes, the start goes on and the scan queues the
  deletions.
- Otherwise the `mapping` block is set, and the start waits there: no first sync, scan, poll
  or operation, nor control socket. The files are looked for every 30 s. Once one is back, the
  block is cleared and the start goes on: the watcher is attached to what is there then, since
  an inotify watch made before the mount would stay on the folder below it.
- When the disk answers with another error than "not found", the files are not taken for
  deleted: the start waits in the same way, the block giving the error, and fails with it in a
  terminal.

`mapping` takes the place of a `transient` block, never of `auth` nor `remote`
(`meta::set_mapping`), and clearing it leaves these in place (`meta::clear_if_mapping`). It is
set again at each look, as `link` clears any block, and one left by a previous run is
cleared at each start.

## Startup catch-up

First, `ops::retry_given_up` gives the operations given up after `MAX_ATTEMPTS`, whatever
their kind, another round of attempts.

Then `reconcile::resume_local_renames` takes up the [local renames](#local-renames) that
had not reached Drive. A `rename_remote` with a path in its payload was queued by a version
whose rows had not followed: they do now, unless the disk tells that the rename was undone.

Then `daemon::runtime::follow_interrupted_renames` has the rows follow the `rename_local` that were
interrupted, by the end of the daemon or a power loss. Such an operation is marked as `begun` before
it changes the disk, which can then have all of the rename, or a part of it for a folder that is
[merged](#folder-rename-vs-file-move), when the rows have none. The scan would take what is at the new
path for new files, and have the Drive items trashed, so it does not run when the state cannot be
written: the daemon stops. The disk is left as it is: the operations stay
queued, and do the rest in their turn. The folders that a rename changes are synced to the disk before
the rows move (see [What survives a power loss](state-schema.md#what-survives-a-power-loss)).

The event paths only see changes that happen *while the daemon runs*. A change
made while it was stopped, or during the initial reconciliation, is recovered at start, from
both sides:

- **Remote**: the change poller resumes from the persisted `pageToken`, so every
  Drive delta since the last run is replayed through `apply_remote` (conflicts
  included).
- **Local**: inotify wasn't running meanwhile, so a dedicated
  **startup local scan** (`reconcile::startup_local_scan`) diffs the local tree
  against `sync_item` (the last-synced fingerprints) and feeds the differences —
  new/modified/deleted files — through `apply_local` as synthesized watch events.
  What was never sent and is gone is simply forgotten.
  It reuses the continuous pipeline's three-way conflict + echo handling and does
  **not** touch the change cursor. It runs at every start, after the initial
  reconciliation if there is one. The scan asks Drive nothing: what
  it finds is queued, and waits as long as [Drive is unreachable](#failure-handling-and-back-off).
  What changed on Drive too is found by the operations, which look at the version it has
  just before they [replace](#from-events-to-operations) or
  [delete](#a-new-version-on-drive-of-what-is-deleted-locally) it. A missing file whose
  `download` is queued is not taken for deleted: it is about to be written, and the local
  version may have been set aside for a [conflict](#conflicts). Nor is one that has
  [a link in its place](#links-in-the-place-of-synced-items). The scan looks for missing
  files only: a folder deleted while the daemon was stopped, or during the initial
  reconciliation, stays on Drive, empty.
  The watcher is live before the scan starts. What changes meanwhile is applied from its events
  once the scan is over (`daemon::catch_up`), and a file that is gone when its turn comes is left
  to them. No operation runs before: the scan can take a renamed file for one deleted and
  another created, and the event, which tells that it is the same one, then cancels its
  deletion.
  The scan may have missed any part of what was renamed meanwhile, and the event does not tell
  what had changed in it before. Once the events are applied, all that was renamed is compared
  with its rows, where it is now (`reconcile::compare_renamed`), which reads its files again.
  What is renamed once more during that comparison is compared once more. Events that keep
  coming are waited for up to 5 seconds in all.

## Lost events

When too many files change at once, the queue of the kernel gets full
(`fs.inotify.max_queued_events`, 16,384 events by default) and it drops the next ones. The watcher
is told, logs a warning and gives a `Lost` event, which goes through the debouncer like the others:
it reaches the reconciler once those that came before are applied, and several in a row make a
single one. `daemon::rescan` then:

1. watches the synced folder again from its root, for the folders whose creation or rename was lost;
2. has the rows follow the renames made on Drive that were interrupted, as at
   [start-up](#startup-catch-up);
3. compares the disk with the rows (`reconcile::missed`), as the start-up scan does, but changes
   nothing: unlike it, operations run and events come meanwhile. It gives the events that are missing;
4. waits for what the kernel reported so far to be read, then looks at each of them again under
   `batch_gate`, for what an operation did meanwhile. Those that still hold are sent through the same
   channel as the events, behind them: the rows have followed the renames by the time a deletion is
   applied, so that a file that was only renamed is not deleted on Drive. A file being downloaded is
   not taken for deleted either;
5. has what [a link replaced](#links-in-the-place-of-synced-items) downloaded again, once all of that
   is applied: a `Checkpoint` event, sent last, tells it. An item renamed before the link took its
   name is then at its new path.

`batch_gate` is not held while the files are read. Nothing is looked for, watched nor reported once
another folder is at the path of the synced one, by its device and inode, unless a synced file is
in it: the disk was probably unmounted, and every file would be taken for deleted. This is checked
first, then after each of the changes was looked at again. What fails is tried again, after 1 second
then twice as long each time, up to 5 minutes. When some folders cannot be watched, as past
`fs.inotify.max_user_watches`, the changes are still looked for after each loss, then once more when
all the folders are watched; the tries in between do not read the files again.

A rename whose events were lost is a deletion and a creation, as when it is made while the daemon is
stopped. As then, a folder deleted stays on Drive, empty.

### In a folder just renamed

`notify` watches each folder by its path. When one is renamed, it moves the watches below it after it
has given the event. What changes until then is reported under the former path, where nothing is any
more, or not at all. So once the rename of a folder is applied, `daemon::rescan` waits for `notify` to
watch it again, and does steps 2 to 5 in that folder only (`Missed::find_in`). A folder that is not
there any more is left to its own event.

There, a file is only read when its `ctime` is later than its `last_synced_at` or less than 10 minutes
old, so that a large folder is not read as a whole each time it is renamed. When this fails, everything
is looked at, as after a loss.

## Safety net

`safety_net_interval_seconds` is reserved for a future *periodic* full
reconciliation — a backstop for changes missed while the daemon runs (such as a poll that
errored), constrained to ≥ 5 min so it never becomes
the primary mode (constitution principle II). That periodic loop is not wired
yet; the **startup catch-up** above already covers the common
daemon-was-down case, and events that the kernel tells it dropped are
[looked for](#lost-events) at once.
