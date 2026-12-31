---
"jazz-tools": patch
---

A live history in a native client now names the version that left the list. Before, when a version left, for example the oldest of a `limit(2)` after an edit, the change could name another version of the same row. In Rust and Go, and in Kotlin's `watch`, the kept list then lost that one. Kotlin's `subscribe` still reports only the row's id. TypeScript was not affected.
