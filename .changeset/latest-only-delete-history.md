---
"jazz-tools": patch
---

Deleting a row in a latest-only table (`table.history("latest")`) no longer keeps a second copy of the row in its history. Before, every delete left the row's last version in history next to its tombstone, so deleting rows doubled the space they took. Now an accepted delete leaves only the tombstone, which still holds the row's values, so a restore without values and `includeDeleted()` reads work as before. Rows deleted before this release keep their history copy.
