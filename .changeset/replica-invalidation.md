---
"jazz-tools": minor
---

Use `jazz-tools invalidate-replicas <appId>` to force previously synced replicas to rebuild on reconnect. This permanently discards unsynced changes and local-only rows. Upgrade clients before invalidating them. Earlier Jazz versions cannot sync after invalidation.
