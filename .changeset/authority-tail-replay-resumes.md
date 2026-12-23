---
"jazz-tools": patch
---

The server checks only the edits a large text or bytes value adds since a version it already checked, instead of replaying its whole edit tail on every write. Combined with hashing each chunk node once, the server's CPU with 4 writers typing into a 100 KB markdown note drops from 12.6 s to 0.66 s per second (local runs).
