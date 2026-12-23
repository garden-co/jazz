---
"jazz-tools": patch
---

After a device wrote encrypted rows under a key the server refused, Jazz now encrypts again every row the user may update. Before, one row the user couldn't update could keep Jazz from the other rows of its table and the space's remaining tables, and those stayed unreadable to others.

What your app writes to such a row in the meantime is kept, and `onMutationError` and `getSyncStatus().rejected` stay about your app's own writes.

If you deploy permissions that allow the update later, an open app connected directly to the server now tries again when it reconnects. A browser tab still needs a reload.

`db.encryption.onReport` tells an app when others can read such a row again: `row-unreadable-to-others` with `repair: "repaired"`.
