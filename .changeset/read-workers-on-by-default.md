---
"jazz-tools": patch
---

Read workers are on by default for persistent server stores: a `sqlite()` store answers thin clients' one-shot queries on read threads (one per CPU core, up to 4), so a slow query no longer holds up writes or other users' reads. Set `JAZZ_READ_WORKERS` (or the server's `--read-workers`, or `readWorkers` in the native core's options) to a count, `auto`, or `off`; a value it doesn't recognize turns them off. If the workers can't start or can't open the store, reads fall back to the store thread, which is logged and shown under `readWorkers` in `/health`.
