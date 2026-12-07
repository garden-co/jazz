---
"jazz-tools": patch
---

Synced queries that join or correlate on a string or bytes value larger than about 64 KB now stay current. Before, the server read such a value as empty when it followed the rows a result depends on, so a client subscribed to such a join never got its joined rows, and the result went stale. Values up to 64 KB were never affected.
