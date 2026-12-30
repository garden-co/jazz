---
"jazz-tools": patch
---

Swift, Kotlin and Go can now read Jazz's magic columns: jazz-ffi queries may `select` `$createdAt`, `$updatedAt`, `$deletedAt`, `$createdBy`, `$updatedBy` and `$deletedBy`, and rows carry them (an author as `{ account, identity: { issuer, subject } }`, as TS's `RowAuthor`). Swift reads them with `query.withMetadata()`, filters and sorts by `JazzApp.Task.createdAt`/`updatedAt`, and watches history live with `jazz.watch(query.history())`.
