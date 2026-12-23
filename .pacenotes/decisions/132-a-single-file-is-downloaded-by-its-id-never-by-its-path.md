---
issue: 132
date: 2026-12-23
paths: ["src/engine/rclone.rs"]
---
# A single file is downloaded by its id, never by its path

**Why**: rclone knows some files by another name than Drive: it writes a control character, `／` or `‛` otherwise. A download by path of such a file fails each time (seen on the real Drive with a line break), and takes either one of two files of the same name. `rclone backend copyid` takes the id, which the queue has.

**Ruled out**: Writing the names as rclone does: its rules depend on the backend and the version. Downloading through the Drive API: it gives up what rclone does for large files.
