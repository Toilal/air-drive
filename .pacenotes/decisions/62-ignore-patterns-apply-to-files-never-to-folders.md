---
issue: 62
date: 2026-12-21
paths: ["src/watch/mod.rs", "src/reconcile/mod.rs"]
---
# Ignore patterns apply to files, never to folders

**Why**: `watch.ignore_patterns` is there for the scratch files of editors and systems. A folder is synced whatever its name, live and at start-up, and so is what it contains, each file being matched on its own name. A pattern matches a name, never a segment of a path.

**Ruled out**: ignoring a folder whose name matches, with everything in it: renaming a synced folder to such a name would delete on Drive files that are still there locally.
