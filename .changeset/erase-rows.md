---
"jazz-tools": minor
---

Add `jazz.eraseRows(table, ids)` to the backend, for erasure requests such as GDPR's: every version of each listed row is deleted on the core, with the large values only those versions referenced, and the row leaves a tombstone without content. The row is never written again: an update, delete, restore or insert of its id is refused with reason `row_erased`, also when a client made it offline. Clients lose the row like a deleted one, and reads at a past point leave it out. Tables with `branchBy` are not supported yet. Backups taken before the erasure still hold the row.

`jazz.truncateHistory(table, ids)` now returns `at` in place of `operation` and `floor`. Stores from beta.8 retain their truncation protection when they reopen.
