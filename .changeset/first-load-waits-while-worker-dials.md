---
"jazz-tools": patch
---

A browser tab's first load now waits for the server while its shared worker is still connecting, instead of answering early from the worker's store with no rows (or stale ones).
