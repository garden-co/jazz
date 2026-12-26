---
"jazz-tools": patch
---

Deleting a row that is already deleted succeeds if you may delete it now, and otherwise fails with `permission_denied`, unless you only had access through rows deleted in the same transaction. So when two members each delete a project together with its memberships, both deletes succeed.

A late delete can therefore fail now if your access was removed in a separate step. Everything else in its transaction, such as an insert, is then refused too. To avoid this, delete rows that give access to each other in one transaction, such as a project and its memberships. You can ignore `permission_denied` for a row that is already gone. If a rule reads a table that keeps only its latest versions, only your access now counts.

A delete, update or upsert of a row on several branches that names no branch checks permissions first, before asking for a branch.
