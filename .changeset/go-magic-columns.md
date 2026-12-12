---
"jazz-tools": patch
---

**Go (experimental):** `Select` reads a row's `CreatedAt`, `UpdatedAt`, `CreatedBy` and `UpdatedBy`. `CreatedBy` and `UpdatedBy` are now `Column[R, jazz.RowAuthor]` (the account, and the identity it signed in with, as TS's RowAuthor), not `Column[R, string]`: filtering and ordering by them were never supported and are refused, so only code that compiled but failed at run time changes.
