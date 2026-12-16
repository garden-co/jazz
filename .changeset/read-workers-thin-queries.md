---
"jazz-tools": patch
---

A persistent server store can serve thin clients' one-shot queries on read workers beside its store thread (`JAZZ_READ_WORKERS`, `StorageConfig::with_read_workers`, `ServerBuilder::with_read_workers`; off by default), so a slow query no longer holds up writes or other sessions' reads. A pool that cannot open its store falls back to the store thread, logged once and shown by `AppStore::read_workers`.
