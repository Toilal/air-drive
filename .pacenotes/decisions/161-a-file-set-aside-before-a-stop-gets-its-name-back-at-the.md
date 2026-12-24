---
issue: 161
date: 2026-12-24
paths: ["src/reconcile/conflict.rs", "src/state/conflicts.rs", "src/cli/start.rs"]
---
# A file set aside before a stop gets its name back at the next start

**Why**: The record goes with changes of the rows, so it comes after the rename. The operation that set the file aside is still queued after a stop: once the file has its name back, it opens the conflict the usual way, or does not if Drive has changed since.

**Ruled out**: Completing the conflict at start, which needs all that the interrupted call knew. Finding the copy by its name, without a table: a cut name does not tell the former one, and a file the user named so would be renamed.
