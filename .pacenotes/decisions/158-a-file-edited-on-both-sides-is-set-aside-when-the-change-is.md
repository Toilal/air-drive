---
issue: 158
date: 2026-12-24
paths: ["src/reconcile/continuous.rs", "src/reconcile/conflict.rs"]
---
# A file edited on both sides is set aside when the change is read, not once it is downloaded

**Why**: The change of a file edited on both sides opens the conflict at once, although its download makes the same comparison later. Until the local version is set aside, a deletion of the file on Drive takes the edit with it, for good with `local_deletes = "permanent"`. The download is queued just before, for a stop not to pass for a deletion.

**Ruled out**: Leaving it to the download, which would be the only place to open one: that download can wait long, the sync paused or Drive unreachable, and the edit keeps its name meanwhile.
