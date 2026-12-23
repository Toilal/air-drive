---
issue: 115
date: 2026-12-23
paths: ["src/state/mapping.rs", "src/cli/map.rs"]
---
# Mapping other folders starts the sync over

**Why**: The rows, the queued operations and the change cursor describe two folders. Read against another one, they have files taken for deleted. A first sync deletes nothing, whatever the new folders hold.

**Ruled out**: Keeping the state when the local folder was only moved elsewhere: that folder cannot be told from one that lacks the files, and a first sync only compares the files that are the same. Changing the mapping under a running daemon: it holds the former folders in memory, and would write their state back.
