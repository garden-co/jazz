---
"jazz-tools": patch
---

Deletes now check permissions on rows that are already deleted too. Repeating a delete still succeeds if you may delete the row now, or could when it was deleted. Otherwise it now fails with `permission_denied`.
