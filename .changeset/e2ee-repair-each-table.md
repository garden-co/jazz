---
"jazz-tools": patch
---

After a device wrote encrypted rows under a key the server refused, Jazz now encrypts them again in every table the user may update. Before, if the user couldn't update rows in one table, Jazz skipped the space's remaining tables, and rows there stayed unreadable to others.
