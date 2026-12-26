---
"jazz-tools": minor
---

Use `jazz-tools reset-client-dbs <appId>` to rebuild previously synced client databases on reconnect. This permanently discards unsynced changes and local-only rows. Upgrade clients before requesting a reset. Older Jazz versions cannot sync afterward.
