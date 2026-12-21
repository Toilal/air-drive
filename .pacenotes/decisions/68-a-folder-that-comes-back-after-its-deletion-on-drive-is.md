---
issue: 68
date: 2026-12-21
paths: ["src/daemon/runtime.rs", "src/state/items.rs"]
---
# A folder that comes back after its deletion on Drive is uploaded as a new one

**Why**: A folder moved out of the synced folder, deleted on Drive, then put back is uploaded as a new one, with everything in it, as a single file already was. Its rows are dropped when it is deleted on Drive, so nothing tells any more what was there.

**Ruled out**: taking the folder out of Drive's trash, which would keep the Drive ids and the revisions: air-drive would have to remember what it trashed, and to compare it with what came back.
