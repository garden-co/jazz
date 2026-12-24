---
"jazz-tools": minor
---

Use `jazz-tools invalidate-replicas <appId>` to force previously synced replicas to rebuild on reconnect, or set `replicaGeneration` on `createJazz` to invalidate them once with a deployment. This permanently discards unsynced changes and local-only rows. Upgrade clients before invalidating them. Earlier Jazz versions cannot sync after invalidation.
