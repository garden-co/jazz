---
"jazz-tools": patch
---

The server no longer sends rows a query reaches only through a deleted row. A query that finds its rows through related rows (projects through task -> note) used to send a deleted task and the notes under it; results were already right, the rows were just extra data. A deleted row's tombstone is still sent when the client holds the row.
