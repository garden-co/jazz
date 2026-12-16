---
"jazz-tools": patch
---

Read workers are on by default for persistent server stores: a `sqlite()` store answers thin clients' one-shot queries on read threads (one per CPU core, up to 4), so a slow query no longer holds up writes or other users' reads. Each open read thread holds its own copy of the schema and caches (about 0.3 MiB for a small schema, up to about 70 MiB for a wide one); a read thread closes its connection after a minute with nothing to read, and under memory pressure the standalone server closes read threads (down to one, then none) before it shrinks its storage cache. Set `JAZZ_READ_WORKERS` (or the server's `--read-workers`, or `readWorkers` in the native core's options) to a count, `auto`, or `off` to cap them; a value it doesn't recognize turns them off. `/health` shows them under `readWorkers`: open and allowed read threads, each one's SQLite memory, and reads that fell back to the store thread.
