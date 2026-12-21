---
issue: 70
date: 2026-12-21
paths: ["src/state/renames.rs", "src/reconcile/continuous.rs", "src/daemon/runtime.rs"]
---
# The rows follow a local rename at once, before it reaches Drive

**Why**: `sync_item` describes the disk. A rename can take long to reach Drive, the sync paused or Drive unreachable, and local events, the start-up scan and uploads look items up by path meanwhile. Until Drive has the new name, items are matched with it by id, and the local rename wins over one made there.

**Ruled out**: moving the rows once the rename has run, each reader looking for a pending one: those that miss it duplicate, lose or trash files; only detecting the duplicate folders, which leaves the lost edits.
