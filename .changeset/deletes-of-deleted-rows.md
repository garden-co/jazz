---
"jazz-tools": patch
---

Deletes now check permissions on rows that are already deleted too. Repeating a delete still succeeds if you may delete the row now, or could just before it was deleted; otherwise it now fails with `permission_denied`. Only your access now counts if a table involved keeps only its latest versions, or if history that a `not exists` rule reads was truncated or erased since.

A write to a row on several branches that names no branch also checks permissions first, before asking for a branch.
