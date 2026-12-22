---
issue: 72
date: 2026-12-22
paths: ["src/daemon/runtime.rs", "src/state/ops.rs", "src/engine/rclone.rs"]
---
# An operation is given up for a reason of its own only, never for an outage

**Why**: An outage must lose nothing, however long it lasts, while an error about the item itself must not be retried forever. But Drive can also answer 5xx about one item only: never counted, it would starve everything else if the queue were held on it. So Drive is then asked for something that depends on no item, and the others wait only if that fails too.

**Ruled out**: a higher limit, which a longer outage reaches; never giving anything up; holding the queue on the first transient error.
