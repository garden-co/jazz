---
"jazz-tools": patch
---

Queries with `includeDeleted()` no longer return a row erased with `jazz.eraseRows()`. It came back as a deleted row with every column `null`, required ones included. Update the server before its clients: on an older server, a serializable transaction from an updated client that reads with `includeDeleted()` fails with a conflict when the read matches an erased row.
