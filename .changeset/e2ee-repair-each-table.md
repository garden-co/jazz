---
"jazz-tools": patch
---

After a device wrote encrypted rows under a key the server refused, Jazz now encrypts again every row the user may update. Before, one row the user couldn't update could keep Jazz from the other rows of its table and the space's remaining tables, and those stayed unreadable to others.

If you deploy permissions that allow the update later, an open app connected directly to the server now tries again when it reconnects. A browser tab still needs a reload.

`db.encryption.onReport` tells an app when a row it reported as `row-unreadable-to-others` is fixed, with `repair: "repaired"`.
