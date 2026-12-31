---
"jazz-tools": patch
---

Opening a local store for the first time no longer crashes when its storage is full or locked at that moment. In Node, this ended the whole process if the disk filled up at one particular step. The app now gets a storage error, and the store opens normally once there is room.

Rust: `jazz::db::Db::become_replica` now returns `Result<(), Error>`, and `jazz::binding_host::Binding::new` returns `Result<Self, Error>`. Code that calls them directly has to handle the error.
