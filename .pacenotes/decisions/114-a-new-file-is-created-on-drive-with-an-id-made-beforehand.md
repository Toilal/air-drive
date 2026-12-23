---
issue: 114
date: 2026-12-23
paths: ["src/engine/rclone.rs", "src/daemon/runtime.rs", "src/state/ops.rs"]
---
# A new file is created on Drive with an id made beforehand, not by rclone

**Why**: A name is not unique on Drive. With an id made beforehand and kept in the queued upload, the daemon tells its own file from another one of the same name, and a creation whose answer was lost is repeated without a second file: Drive answers `409`. Checked on the real Drive with resumable uploads.

**Ruled out**: `rclone copyto`: it replaces a file that has the name already, and tells nothing of a creation whose answer was lost. Looking files up by name and content only: a file renamed or edited since the lost answer is not found, and is created twice.
