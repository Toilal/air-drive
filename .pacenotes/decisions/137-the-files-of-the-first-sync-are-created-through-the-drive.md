---
issue: 137
date: 2026-12-23
paths: ["src/reconcile/first_uploads.rs", "src/reconcile/mod.rs", "src/engine/mod.rs"]
---
# The files of the first sync are created through the Drive API, not by rclone

**Why**: rclone uploads by path: a file created on Drive since the listing, which can be hours old, gets the local content. By the API, each name is looked up just before, and the row is recorded with the id, size and md5 Drive tells.

**Ruled out**: `rclone copy --ignore-existing`: it looks each name up again just before the upload, and replaces the file it finds (1.72.1). Queueing every file for the dispatcher: it runs one operation at a time.
