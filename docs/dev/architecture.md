# Architecture

air-drive is a small Rust daemon that keeps a local folder and a Google Drive
folder in sync, reacting to events on **both** sides. This document maps the
codebase and explains how the pieces fit together. For the *why* behind the
design, see [`../../CLAUDE.md`](../../CLAUDE.md).

## High-level picture

```
            ┌──────────────────────── air-drive daemon ────────────────────────┐
            │                                                                   │
  local FS  │   watch (notify)  ──debounce──▶                                   │
  ─────────▶│                                  reconcile::continuous            │
            │                                  (apply_local / apply_batch)      │
  Drive API │   drive::changes  ──poll──────▶        │                          │
  ─────────▶│   (changes.list + pageToken)           ▼                          │
            │                                  pending_operation (SQLite)       │
            │                                        │                          │
            │                                        ▼                          │
            │                            daemon::runtime (dispatcher)           │
            │                                        │                          │
            │                                        ▼                          │
            │                            engine: SyncEngine (rclone)  ─────────▶│──▶ Drive
            └───────────────────────────────────────────────────────────────────┘
```

Everything is coordinated behind a single
`tokio_util::sync::CancellationToken`. `SIGTERM` / `SIGINT` flip the token, the
loops drain whatever is in flight, and `daemon::run` returns cleanly. The drain
is bounded: tasks still running 20 s after cancellation are aborted (an aborted
in-flight transfer stays `pending` and re-runs next start), and a call that cannot
be interrupted, such as a disk that does not answer, is left 5 s later, so shutdown
always completes inside systemd's stop timeout.

## Module layout (`src/`)

| Module        | Responsibility                                                                                  |
| ------------- | ----------------------------------------------------------------------------------------------- |
| `cli/`        | Argument parsing (`clap`) and one handler per subcommand. Resolves paths + config, then dispatches. |
| `config/`     | `config.toml` schema (`mod.rs`), XDG path resolution (`paths.rs`), comment-preserving auto-migration (`migrate.rs`). |
| `daemon/`     | Orchestration: the event loop (`mod.rs`), the op dispatcher (`runtime.rs`), the search for the changes whose events were lost (`rescan.rs`), the renames on disk that keep what is at the destination (`moves.rs`), single-instance lock (`lock.rs`), the control socket (`pause.rs`: pause/resume + `status-path` per-file status + `subscribe` live-activity stream), per-file status derivation for the shell overlay (`file_status.rs`), in-flight op tracking (`in_flight.rs`). |
| `drive/`      | Google Drive REST client: OAuth (`auth.rs`, plus the daemon's refresh-only provider in `refresh.rs`), HTTP plumbing (`http.rs`), `changes.list` polling (`changes.rs`), metadata helpers (`metadata.rs`), the id of the synced folder (`root.rs`). |
| `engine/`     | The `SyncEngine` trait (`mod.rs`) and its implementations: `RcloneEngine` (`rclone.rs`), an HTTP-based engine (`http.rs`), rclone binary resolution (`rclone_path.rs`), verified auto-download (`rclone_download.rs`), staging dirs (`staging.rs`). |
| `reconcile/`  | Turns events into operations: the one-shot initial pass (`mod.rs`) with its downloads (`downloads.rs`) and its uploads (`first_uploads.rs`), continuous `apply_local`/`apply_batch` (`continuous.rs`), conflict handling (`conflict.rs`), links in the place of items of Drive (`links.rs`), the changes whose events were lost (`missed.rs`), content fingerprinting (`fingerprint.rs`), native-doc shortcut files (`shortcut.rs`). |
| `state/`      | SQLite persistence: schema + migrations (`schema.rs`), and typed accessors per table (`accounts.rs`, `mapping.rs`, `items.rs`, `ops.rs`, `cursor.rs`, `conflicts.rs`, `meta.rs`), what a local rename does to the rows (`renames.rs`), and what one made on Drive does to the item at its new path (`clashes.rs`). |
| `trash.rs`    | Moves an item to the desktop trash (freedesktop.org Trash specification), and recognises a trash that sits inside the synced folder. |
| `watch/`      | Local filesystem watcher (`notify`) and debouncer (`debounce.rs`).                              |
| `observability.rs` | Logging / tracing setup.                                                                    |
| `error.rs`    | The crate-wide `Error` / `Result` types (`thiserror`).                                           |

## The five concurrent loops

`daemon::run` (`src/daemon/mod.rs`) wires up five cooperating tasks:

1. **Watcher** (`watch`) — receives `notify` events, debounces them, and emits
   `WatchEvent`s.
2. **Change poller** (`drive::changes`) — polls Drive `changes.list` every
   `remote_poll_interval` (clamped `[10, 60] s`) and emits a
   `RemoteBatch` of changes for each poll.
3. **Reconciler** (`reconcile::continuous`) — consumes both event streams,
   consults `sync_item` to suppress echoes, and writes rows into
   `pending_operation`. It is stateless beyond the database, but for what was
   applied of a batch that [comes again](sync-model.md#a-folder-drive-fails-on);
   it never talks to the engine.
4. **Dispatcher** (`daemon::runtime`) — pulls due rows from `pending_operation`
   and executes them via the `SyncEngine`. On success the row is deleted; on
   failure it applies exponential back-off (1 s → 60 s, ±20 % jitter, max 10
   attempts) and reschedules. After the attempt cap the op is left in place with
   its `last_error` set, in the `failed` section of `air-drive status`, until the next
   start. An unreachable Drive counts no attempt, see
   [failure handling](sync-model.md#failure-handling-and-back-off).
5. **Rescan** (`daemon::rescan`) — idle until the kernel drops file events or a folder is renamed.
   It then watches the synced folder anew, compares it with `sync_item`, and sends the missing
   events to the debouncer, behind the others. It takes the gate below for each of them, not while
   it reads the files. Only the renamed folder is compared, and it needs no new watch. See
   [lost events](sync-model.md#lost-events).

The reconciler signals the dispatcher on a wake channel whenever it enqueues an
op, so the dispatcher reacts immediately instead of waiting out its poll
interval.

A gate shared by the two keeps the dispatcher from picking an op while a local event or a
batch of remote changes is being applied, so that a folder and its children are all queued
before any of them runs. It also keeps the dispatcher from settling a deletion that has
just run on Drive while the same item is being queued again.

A periodic **safety-net** reconciliation (≥ 5 min, `safety_net_interval_seconds`)
guards against missed events. It is a guard, never the primary path — the
event-driven loops above are.

## Pluggable engine

<a id="sync-engine"></a>
Application code never touches `rclone`'s CLI directly; it depends on the
`SyncEngine` trait in `engine/mod.rs`. `RcloneEngine` drives the `rclone` binary
via `tokio::process::Command` for downloads, one by one or in bulk. What is about a given Drive
id (`upload`, `update`, `move_remote`, `delete_remote`) goes through the Drive API, since
rclone addresses by path. A native Rust engine (`NativeEngine`) is the
long-term goal and must be substitutable without touching the rest of the
daemon. See [`../../CLAUDE.md`](../../CLAUDE.md) §IV.

The trait's steady-state surface is **per-file** (`upload`, `download`,
`move_remote`, `delete_remote`, …) — that granularity is what the event-driven
loop is built on, and the continuous loop uses nothing else. The one exception is
**bootstrap**: `bulk_download` moves a pre-computed *set* of files
in a single batched transfer, used only by the [initial
reconciliation](sync-model.md#initial-reconciliation) where O(files) process
spawns would dominate. `RcloneEngine` realises it as one `rclone copy
--files-from-raw` (with `--transfers`/`--checkers` parallelism and
`--stats` progress streamed line-by-line to the `rclone` tracing target, visible
at `info`); `HttpEngine` as a per-file loop. The reconciler still owns all policy
— the engine only moves the exact paths it is handed. A bulk download writes to
`.air-drive-partial/first-sync/`; the reconciler puts the files in place. Uploads
spawn no process, so the initial reconciliation calls `upload` for each file, 8 at a
time (`reconcile::first_uploads`).

`upload` creates a file with the Drive id it is given, and never replaces anything. An id that
Drive has already is an error of its own (`Error::is_id_taken`), so that a creation whose
answer was lost can be repeated. See
[Creating a file](sync-model.md#from-events-to-operations).

`update` is told which versions it may replace. Every engine compares them with the one Drive
has just before it sends anything, and sends nothing over another one. See
[Uploading an edit](sync-model.md#from-events-to-operations). In the same way, `delete_remote`
is told which versions it may delete, and leaves another one on Drive. See
[A new version on Drive of what is deleted locally](sync-model.md#a-new-version-on-drive-of-what-is-deleted-locally).

`download` only stages the bytes, and returns them with their size and md5
(`staging::Staged`). The dispatcher compares them with the local file, which may have been
edited meanwhile, before it puts them in place. See
[Downloading](sync-model.md#from-events-to-operations).

## State

All sync state — Drive `pageToken`, mapping, sync items, pending operations,
conflicts, accounts — is persisted to SQLite, never held in memory only. See the
[state schema](state-schema.md).

## Related reading

- [Sync model](sync-model.md) — how events become convergent operations.
- [State schema](state-schema.md) — the tables behind it all.
