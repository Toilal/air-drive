---
issue: 139
date: 2026-12-23
paths: ["src/reconcile/downloads.rs", "src/engine/rclone.rs"]
---
# The first sync downloads by batches to a folder of its own

**Why**: rclone lists a folder when a transfer starts, then writes each file over whatever is there by then: a file saved here meanwhile was lost. Only air-drive can look at the path just before it puts a file there. The batches make the files appear as the sync goes.

**Ruled out**: `rclone copy --ignore-existing` into the synced folder: it goes by the same listing, and the file is replaced all the same (rclone 1.72.1). A single transfer: nothing is in place until its end.
