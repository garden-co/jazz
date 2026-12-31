---
"jazz-tools": patch
---

Keep large values (files, long text) on the device ahead of reads with `db.keepOffline(query, columns)`: the whole values of every row the query matches download while online, including rows that join the query later and new versions, and the keep survives reloads. `kept.progress()` reports the bytes held and `kept.release()` stops it. Rust clients get `keep_offline_query`, `keep_offline`, `release_offline`, `kept_progress` and `kept_offline`, and Swift, Kotlin and Go get the same through jazz-ffi (`keepOffline`, `releaseOffline`, `keptProgress`, `keptOffline`). In React Native the keep lives in the scope's persistent store, through three append-only foreground commands. No wire changes.
