---
issue: 71
date: 2026-12-21
paths: ["src/daemon/runtime.rs", "src/reconcile/continuous.rs", "src/state/ops.rs"]
---
# A rename made on Drive is queued with the id of the folder it goes to

**Why**: A rename made on Drive can wait: the sync paused, or a retry. The folder it goes to can be renamed meanwhile, on either side, and a new one can take its former name. Its Drive id tells which folder it is, so its path is only looked up when the operation runs.

**Ruled out**: rewriting the queued paths each time rows move: each is that of a different state of Drive, so a folder above renamed too, or operations that run out of order, make it wrong.
