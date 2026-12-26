# State schema

All sync state is persisted to a single SQLite file, `state.db`, in the config
directory (`~/.config/air-drive/state.db` by default). Nothing that matters
survives only in memory — `pageToken`, mapping, pending operations, conflicts,
and accounts are all on disk, so a crash or restart resumes cleanly.

The schema lives in `src/state/schema.rs`; typed accessors per table live in the
sibling `src/state/*.rs` files.

## What survives a power loss

The file is in `WAL` mode with `synchronous = NORMAL`: a write survives the end of the process at
once, but a power loss only from the next checkpoint on. The disk or Drive can then be ahead of the
state. For most writes, the scan and the changes of Drive are read again at the next start, from what
the state has.

A few writes are synced to the disk before the daemon goes on (`state::synced`, which
sets `synchronous = FULL` for a single write):

| Write                                                               | Before                                         |
| ------------------------------------------------------------------- | ---------------------------------------------- |
| a row of `conflict_rename`                                          | the file is renamed                            |
| the conflict recorded after such a rename, with the rows it changes | the item of Drive is written at the freed path |
| the `conflict_record` of a file edited on both sides                | the file is renamed                            |
| `creates` and `sent` in the payload of a queued `upload`            | the file is created on Drive                   |
| `begun` in the payload of a queued `rename_local`                   | the item is renamed on the disk                |
| the row removed for an identical file that takes its path           | the file is renamed over it                    |

Syncing takes a few milliseconds, far more than the write itself, so no other write is synced. The
files that the first synchronization creates on Drive have no id in the state: Drive is listed again
if it is interrupted. `fullfsync = ON` has macOS sync through the cache of the drive.

The other way round, the state must not be ahead of the disk: a file recorded as synced that is
empty would pass for an edit, and be uploaded over the version of Drive, and one that is missing for
a deletion. So a file received from Drive is synced to the disk before it is put in place
(`staging::Staged::new`), and its folder before it is recorded (`Staged::promote`). So is each folder
created for an item of Drive (`staging::create_folders`). When the content cannot be synced, the
download fails and is tried again. A folder that cannot be is only logged, as not every filesystem
can do it.

Many programs do not sync what they save. So a file is synced with the folders it is in
(`staging::sync_in_place`) once its md5 is computed, before it is sent: an upload still queued may
replace what it sent. One that has the content of Drive already is synced before it is recorded. An
edit that was sent in place of what was hashed is too, with all that its filesystem has to write
(`staging::InPlace::sync_edits`), as the file may have been replaced and renamed meanwhile. When a file cannot be
synced, it is sent all the same: Drive then has the only good copy.

A deletion is synced before its row is settled, whichever side it was made on: what comes back would
be uploaded as a new file.

## Versioning and migrations

- A `schema_version` table records applied versions. A `BOOTSTRAP` block creates
  it unconditionally on every open, so the migration runner can always read
  `MAX(version)` without fragile "no such table" checks.
- `MIGRATIONS` is a **forward-only** ladder: `MIGRATIONS[i]` moves the DB from
  version `i` to `i + 1`. Each migration carries only the schema additions of
  its version.
- The current `LATEST_VERSION` is **10**.

| Version | Adds                                                                                  |
| ------- | ------------------------------------------------------------------------------------- |
| v1      | Core tables: `account`, `folder_mapping`, `sync_item`, `pending_operation`, `conflict_record`, `drive_change_cursor`. |
| v2      | `state_meta` — single-row surfaceable daemon state (blocked + last-sync counters).    |
| v3      | `folder_mapping.remote_folder_spec` — the original CLI `<remote-folder>` spec, kept so the daemon can re-resolve / recreate the remote root if it was trashed on Drive between runs. |
| v4      | `sync_item.trashed_at` (nullable epoch) — tombstone marker: a file trashed on Drive keeps its row (and `remote_id`) so a restore re-links instead of duplicating (#8). A start-up GC reclaims tombstones older than 30 days, unless they are still to be deleted on Drive. |
| v5      | Adds the `write_shortcut` operation to `pending_operation.op`. Native Google Docs are materialised as local shortcut files (#3); the dispatcher needs a dedicated op to write them. SQLite can't alter a CHECK in place, so the table is rebuilt with the extended `op` set (rows copied, index recreated). Nothing FK-references `pending_operation`, so the drop/rename is safe inside the migration transaction. |
| v6      | Extends `state_meta.blocked_kind` with the recoverable `transient` kind (Drive briefly unreachable; cleared on the next successful Drive call, vs the terminal `auth`/`remote`/`mapping` kinds). SQLite can't alter a CHECK in place, so the singleton table is rebuilt with the widened set and its one row copied across. |
| v7      | Data-only repair, no schema change. Promotes to `synced` every `pending_local` / `pending_remote` `sync_item` that is linked to Drive (`remote_id` set), has been transferred (`last_synced_at > 0`) and has no queued `pending_operation`. Rows created by continuous sync used to stay `pending_local` after a successful upload/download, so the shell overlay showed them as syncing forever. |
| v8      | Data-only repair, no schema change. Promotes to `synced` every `pending_local` / `pending_remote` **folder** row (`kind = 'dir'`) linked to Drive with no queued `pending_operation`. Folders created locally stayed `pending_local` once created on Drive; v7 skipped them because folders keep `last_synced_at = 0`. |
| v9      | `folder_mapping.account_email` — the account the folders were mapped with, filled with the linked one. The `account` row is updated in place when another account is linked, so `account_id` does not tell that it changed. |
| v10     | `conflict_rename` — the local files being renamed for a conflict that is recorded after the rename, for the next start to undo a rename whose conflict was not. |

To add a schema change: append a new `Vn_SCHEMA` constant, push it onto
`MIGRATIONS`, and bump `LATEST_VERSION`. Never edit a shipped migration in place.

## Tables

> The MVP is single-account / single-mapping (rows `id = 1`), but the data model
> is multi-account by design — `sync_item`, `pending_operation`, etc. all key off
> `mapping_id` / `account_id` so N accounts and mappings need no schema change.

### `account`

The linked Google Drive account.

| Column       | Type    | Notes                          |
| ------------ | ------- | ------------------------------ |
| `id`         | INTEGER | PK (single row, `id = 1` MVP). |
| `email`      | TEXT    | Account email.                 |
| `created_at` | INTEGER | Unix epoch.                    |
| `linked_at`  | INTEGER | Unix epoch.                    |

### `folder_mapping`

One local↔remote folder pair. When `air-drive map` changes the account or either folder, the
transaction that writes the row also empties `drive_change_cursor`, `sync_item`,
`pending_operation`, `conflict_record` and `conflict_rename`, and lifts the `remote` or `mapping` block of `state_meta`.

| Column               | Type    | Notes                                                |
| -------------------- | ------- | ---------------------------------------------------- |
| `id`                 | INTEGER | PK.                                                  |
| `account_id`         | INTEGER | FK → `account(id)` `ON DELETE CASCADE`.              |
| `local_path`         | TEXT    | Absolute watched local path.                         |
| `remote_folder_id`   | TEXT    | Authoritative Drive folder ID. `root`, the alias of "My Drive", only until Drive gives the real one. |
| `remote_folder_name` | TEXT    | Display name (nullable).                             |
| `created_at`         | INTEGER | Unix epoch.                                          |
| `remote_folder_spec` | TEXT    | (v3) Original CLI spec, for re-resolution/recreation. |
| `account_email`      | TEXT    | (v9) Email of the account when the folders were mapped. |

### `sync_item`

One row per known file or folder under the mapped subtree.

| Column           | Type    | Notes                                                                           |
| ---------------- | ------- | ------------------------------------------------------------------------------- |
| `id`             | INTEGER | PK (autoincrement).                                                             |
| `mapping_id`     | INTEGER | FK → `folder_mapping(id)` `ON DELETE CASCADE`.                                   |
| `relative_path`  | TEXT    | Path relative to the root (`/`-separated), as it is on disk: a local rename is recorded as soon as it is seen. `.air-drive-partial/replaced/<id>/<name>` for an item replaced on disk by a rename and still to be deleted on Drive. |
| `kind`           | TEXT    | `file` \| `dir`.                                                                 |
| `remote_id`      | TEXT    | Drive ID (nullable).                                                             |
| `size`           | INTEGER | Bytes (nullable).                                                                |
| `md5`            | TEXT    | Content hash (nullable).                                                         |
| `local_inode`    | INTEGER | For rename detection (nullable).                                                 |
| `last_synced_at` | INTEGER | Unix epoch.                                                                      |
| `state`          | TEXT    | `synced` \| `pending_local` \| `pending_remote` \| `conflict` \| `skipped`.      |
| `trashed_at`     | INTEGER | (v4) Tombstone marker, nullable. Non-null = the file, or a folder above it, was trashed on Drive and its local copy removed, but the row is kept for restore de-duplication (#8). Also set on a replaced item. |

Unique index on `(mapping_id, relative_path)`.

### `pending_operation`

Queued atomic operations awaiting the dispatcher.

| Column            | Type    | Notes                                                                 |
| ----------------- | ------- | --------------------------------------------------------------------- |
| `id`              | INTEGER | PK (autoincrement).                                                   |
| `sync_item_id`    | INTEGER | FK → `sync_item(id)` `ON DELETE CASCADE`.                             |
| `op`              | TEXT    | `upload`, `download`, `delete_local`, `delete_remote`, `rename_local`, `rename_remote`, `create_dir_local`, `create_dir_remote`, `write_shortcut`, `mark_conflict`. |
| `payload`         | TEXT    | Op-specific JSON (nullable). No path for `rename_remote` and `download`: both go by the path of the row, but `in_place` has a `rename_remote` leave the item in its folder on Drive. An `upload` lists in `sent` the md5 of what it tried to send, and keeps in `creates` the Drive id of the file it creates and the path it was sent from. |
| `attempts`        | INTEGER | Failures of the operation's own (default 0), not those of an unreachable Drive. From 10 on it is given up, until the next start. |
| `next_attempt_at` | INTEGER | Unix epoch; indexed for due-row scans. In the year 3000 once given up. |
| `last_error`      | TEXT    | Last failure message (nullable).                                     |
| `enqueued_at`     | INTEGER | Unix epoch.                                                          |

### `conflict_record`

One row per file modified on both sides.

| Column                   | Type    | Notes                                       |
| ------------------------ | ------- | ------------------------------------------- |
| `id`                     | INTEGER | PK (autoincrement).                         |
| `sync_item_id`           | INTEGER | FK → `sync_item(id)` `ON DELETE CASCADE`.  |
| `original_relative_path` | TEXT    | The path that diverged.                     |
| `conflict_relative_path` | TEXT    | The renamed sibling preserving the loser.   |
| `detected_at`            | INTEGER | Unix epoch.                                 |

### `conflict_rename`

(v10) One row per local file being renamed to its conflict name, written before the rename and
removed in the transaction that records the conflict. One found at start is that of a rename to
undo.

| Column                   | Type    | Notes                                          |
| ------------------------ | ------- | ---------------------------------------------- |
| `mapping_id`             | INTEGER | FK → `folder_mapping(id)` `ON DELETE CASCADE`. |
| `original_relative_path` | TEXT    | The path of the file.                          |
| `conflict_relative_path` | TEXT    | The path it is renamed to.                     |

Primary key on `(mapping_id, conflict_relative_path)`.

### `drive_change_cursor`

The Drive `changes.list` page token (singleton, `id = 1`).

| Column       | Type    | Notes                                          |
| ------------ | ------- | ---------------------------------------------- |
| `id`         | INTEGER | PK.                                            |
| `mapping_id` | INTEGER | FK → `folder_mapping(id)` `ON DELETE CASCADE`. |
| `page_token` | TEXT    | Current `pageToken`.                           |
| `updated_at` | INTEGER | Unix epoch.                                    |

### `state_meta`

Single-row (`id = 1`) surfaceable daemon state, read by `air-drive status`. New
state can be added as columns without breaking compat.

| Column             | Type    | Notes                                          |
| ------------------ | ------- | ---------------------------------------------- |
| `id`               | INTEGER | PK, `CHECK (id = 1)`.                           |
| `blocked_kind`     | TEXT    | `auth` \| `remote` \| `mapping` \| `transient` (nullable). `transient` is recoverable (auto-cleared on the next successful Drive call); the others are terminal, `mapping` being cleared by the daemon once one of the synced files is back. |
| `blocked_message`  | TEXT    | Human-readable block reason (nullable).        |
| `blocked_at`       | INTEGER | Unix epoch (nullable).                          |
| `last_sync_at`     | INTEGER | Unix epoch (nullable).                          |
| `items_uploaded`   | INTEGER | Counter (default 0).                            |
| `items_downloaded` | INTEGER | Counter (default 0).                            |
