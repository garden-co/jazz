---
"jazz-tools": patch
---

Fix `jazz.truncateHistory` and `jazz.eraseRows` failing with "unknown table" for tables that a migration created or renamed. Both now find a table by the name your app's current schema gives it. If your Jazz server runs separately from your backend, upgrade both: the fix needs both.

A call can now be refused where it went through before: if any deployed version of your schema has `branchBy` on the table (both operations) or an encrypted text column in it (`truncateHistory` only), the documented limits apply.
