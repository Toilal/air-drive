---
issue: 90
date: 2026-12-22
paths: ["src/daemon/moves.rs", "src/state/clashes.rs", "src/reconcile/conflict.rs"]
---
# A file renamed on Drive keeps its name over a local one that has it

**Why**: As for a file edited on both sides: nothing changes for the other Drive clients. With the same content a single file is left, as two identical ones are noise. Two folders become one on the computer only.

**Ruled out**: The local file keeping the name: it renames what someone just renamed on Drive. Merging the folders on Drive too: it moves files out of a folder that may be shared, or trashes what was not seen in it yet.
