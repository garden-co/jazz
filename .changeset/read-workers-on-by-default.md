---
"jazz-tools": patch
---

Read workers are on by default for persistent server stores: a `sqlite()` store answers thin clients' one-shot queries on 2 to 4 read threads (one per CPU core), so a slow query no longer holds up writes or other users' reads. Set `JAZZ_READ_WORKERS` (or the server's `--read-workers`) to a count, `auto`, or `off`. If the workers can't open the store, reads fall back to the store thread, which is logged once and shown under `readWorkers` in `/health`.
