---
issue: 129
date: 2026-12-23
paths: ["src/cli/start.rs", "src/reconcile/mod.rs"]
---
# The disk is taken for missing until one of the synced files is found at start

**Why**: A disk that is not mounted leaves a bare folder, where the start-up scan takes every file for deleted. Only a synced file tells that the disk is there: a single stray file at the mount point would otherwise let everything be deleted on Drive.

**Ruled out**: Waiting only while the folder is empty: one editor swap file lifts it. Counting folders and Google Docs shortcuts: their rows stay when deleted while the daemon is stopped, so each confirmed deletion would be asked again. Waiting inside the running daemon: an inotify watch made before the mount stays on the folder below it.
