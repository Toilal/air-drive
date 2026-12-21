---
issue: 60
date: 2026-12-21
paths: ["src/trash.rs", "Cargo.toml"]
---
# Desktop trash: own module instead of a crate

**Why**: Files deleted on Drive go to the desktop trash. The `trash` crate covers the need, but its repository is archived since 2026-12-13 and announces no further fix, security included, and its last version needs Rust 1.87, above the project's 1.85. air-drive only needs to move an item to the trash, on Linux: a small part of the freedesktop.org specification.

**Ruled out**: the `trash` crate, no longer maintained; `gio trash` as a subprocess, which adds a system dependency that some installations lack.
