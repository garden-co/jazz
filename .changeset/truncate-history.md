---
"jazz-tools": minor
---

Add `jazz.truncateHistory(table, ids)` to the backend: each listed row keeps its current version, and every version it superseded is deleted on the core, with the large values only those versions referenced. Use it for retention limits and redaction: update the row to blank what must go, then truncate its history. Reads at a past point before the truncation leave the row out, and a client's text or large-value edit made over a removed version is refused with reason `base_truncated`. Clients keep the history they already synced, and the removed versions may remain on disk until the store scrubs freed pages.
