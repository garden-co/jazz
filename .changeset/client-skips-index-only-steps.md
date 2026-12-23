---
"jazz-tools": patch
---

Adding a single-column index to an app that has migrations no longer breaks its clients. After such a deploy, backend clients failed to read with `StoreOpenedWithoutMigrations`, and browsers opening the app for the first time showed no rows and had their writes refused. A browser that first opened the app while it was affected must reset its store with `db.deleteClientStorage()`, which drops its unsynced writes.
