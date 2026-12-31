---
"jazz-tools": patch
---

The server no longer sends rows a query reaches only through a deleted row. A query that finds its rows through related rows (projects through task -> note) used to send the notes under a deleted task; results were already right, the rows were just extra data. The deleted task's tombstone is still sent.
