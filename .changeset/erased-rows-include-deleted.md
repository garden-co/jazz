---
"jazz-tools": patch
---

Queries with `includeDeleted()` no longer return a row erased with `jazz.eraseRows()`. It came back as a deleted row with every column `null`, required ones included.
