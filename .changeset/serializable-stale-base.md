---
"jazz-tools": patch
---

Serializable transactions are now first-committer-wins against the row a write was made over, not only against the transaction's snapshot. Before, a client that still held an old copy of a row it no longer watched could commit a serializable `update`, `upsert` or `delete` over that copy after another writer's edit. The other writer's edit was then silently overwritten (plain columns) or merged (text-merge columns).

Such a commit is now refused, and the row keeps the other writer's edit. The client sees the same rejection any serializable conflict gives: in TypeScript, a `PersistedWriteRejectedError` with code `"serialization_conflict"`; in Rust, an error whose `is_serialization_conflict()` is true. The rejection sends the client the current row, so retrying the transaction builds on it and commits. This also applies to:

- an `upsert` of a row the client never loaded that another writer created meanwhile;
- writes on branches;
- writes through branch views, live or frozen.

Clients whose copy of the row is current commit exactly as before. Mergeable writes are unchanged.

This also applies to latest-only tables.

**Upgrade clients that write serializably through live branch views.** These clients now name the base row they copied when they write a row the view inherits. Against an upgraded server, the following serializable writes of an inherited row are refused as a conflict until the client is upgraded, and retrying doesn't help. The error message says the client needs an upgrade.
- From clients before 2.0.0-beta.6: `update`, `upsert` and `delete`.
- From beta.6 clients: `delete`.

Mergeable writes and frozen views aren't affected.
