---
"jazz-tools": patch
---

Backend contexts: cancelling a graceful shutdown (`shutdown({ waitForSync: true })` interrupted, e.g. by credential invalidation) now also stops the native runtime's wait for pending writes to reach the server, instead of leaving it waiting.
