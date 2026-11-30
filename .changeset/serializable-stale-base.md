---
"jazz-tools": patch
---

Serializable transactions are now first-committer-wins against the row a write was made over, not only against the transaction's snapshot. Before, a client that still held an old copy of a row it no longer watched could commit a serializable `update`, `upsert` or `delete` over that copy after another writer's edit. The other writer's edit was then silently overwritten (plain columns) or merged (text-merge columns).

Such a commit is now refused, and the row keeps the other writer's edit. The client sees the same rejection any serializable conflict gives: in TypeScript, a `PersistedWriteRejectedError` with code `"serialization_conflict"`; in Rust, an error whose `is_serialization_conflict()` is true. The rejection sends the client the current row, so retrying the transaction builds on it and commits. This also applies to:

- an `upsert` or `delete` of a row the client never loaded that another writer created meanwhile;
- writes on branches;
- writes through branch views, live or frozen;
- latest-only tables.

Clients whose copy of the row is current commit exactly as before. Mergeable writes are unchanged.

**Breaking:** upgrade clients that write serializably through live branch views. A client now names the base row it copied when it writes a row the view inherits, and an upgraded server checks it. Released clients don't name it for these serializable writes of an inherited row:

- clients before 2.0.0-beta.6: `update`, `upsert` and `delete`;
- beta.6 clients: `delete`.

Against an upgraded server, those writes conflict every time, and retrying doesn't help until the client is upgraded. An `update` fails with a message saying to upgrade the client. An `upsert` or `delete` fails with the ordinary conflict message, because a current client's blind write looks the same and does succeed on retry. Mergeable writes from these clients, and writes through frozen views, keep working.
