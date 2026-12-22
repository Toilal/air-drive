---
issue: 92
date: 2026-12-22
paths: ["src/reconcile/mod.rs"]
---
# The start-up scan queues what changed here without asking Drive

**Why**: A check made by the scan needs an answer from Drive, so a start without network drops the change until the next start. The operations compare the version Drive has just before they replace or delete it, and wait as long as Drive is unreachable.

**Ruled out**: Scanning again once Drive answers: a second retry mechanism, for a check that the operations make anyway.
