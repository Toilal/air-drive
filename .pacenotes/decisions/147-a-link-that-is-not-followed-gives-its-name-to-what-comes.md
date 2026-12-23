---
issue: 147
date: 2026-12-23
paths: ["src/reconcile/links.rs", "src/daemon/runtime.rs", "src/reconcile/mod.rs"]
---
# A link that is not followed gives its name to what comes from Drive

**Why**: A link that is not followed is not synced, so it stands neither for the file of Drive at its path nor for a deletion. Drive keeps the name, as for any local item in conflict, and nothing goes through the link: its target is often a file moved elsewhere on purpose. The link is renamed, never removed.

**Ruled out**: Leaving the link and the file of Drive on Drive only: the computer silently lacks it. Comparing the target with the version of Drive: with the same content, nothing would be written and the file recorded as synced.
