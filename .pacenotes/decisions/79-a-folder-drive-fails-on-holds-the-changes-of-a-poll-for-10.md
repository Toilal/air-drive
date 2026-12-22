---
issue: 79
date: 2026-12-22
paths: ["src/drive/changes.rs", "src/reconcile/continuous.rs"]
---
# A folder Drive fails on holds the changes of a poll for 10 polls, then only its own

**Why**: The changes of a poll are applied together, as what was moved out of a deleted folder has to be moved first. But Drive can keep failing on one folder only: without a limit, it would hold every other change for good. The cursor stays meanwhile, so nothing is lost.

**Ruled out**: Applying at the first failure the changes that could be placed; dropping, or keeping aside, the change that could not be and moving the cursor on.
