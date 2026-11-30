---
"jazz-tools": patch
---

Serializable transactions are now first-committer-wins against the row a write was made over, not only against the transaction's snapshot. Before, a client that still held an old copy of a row it no longer watched could commit a serializable `update`, `upsert` or `delete` over that copy after another writer's edit. The other writer's edit was then silently overwritten (plain columns) or merged (text-merge columns).

Such a commit is now refused, and the row keeps the other writer's edit. The client sees the same rejection any serializable conflict gives: in TypeScript, a `PersistedWriteRejectedError` with code `"serialization_conflict"` (`"transaction_conflict"` on a thin client; treat both as "read again and retry"); in Rust, an error whose `is_conflict()` is true. The rejection sends the client the current row, so retrying the transaction builds on it and commits. This also applies to:

- an `upsert` or `delete` of a row the client never loaded that another writer created meanwhile;
- writes on branches;
- writes through branch views, live or frozen;
- latest-only tables.

Clients whose copy of the row is current commit exactly as before. Mergeable writes are unchanged.

**Breaking:** upgrade clients that write serializably through live branch views. A client now names the base row it copied when it writes a row the view inherits, and an upgraded server checks it. Released clients don't name it for these serializable writes of an inherited row:

- clients before 2.0.0-beta.6: `update`, `upsert` and `delete`;
- beta.6 clients: `delete`.

Against an upgraded server, those writes conflict every time, and retrying doesn't help until the client is upgraded:

- An `update` fails with a message saying to upgrade the client.
- A serializable `delete` of an inherited row through a live branch view, from any client from 2.0.0-beta.0 through 2.0.0-beta.6, fails with the ordinary serialization conflict on every retry, with no hint why. The fix is upgrading the client. The server can't add a hint here, because a current client's blind delete looks the same and does succeed on retry.
- A serializable `upsert` of an inherited row through a live branch view, from clients before 2.0.0-beta.6, fails the same way, and is fixed the same way.

Mergeable writes from these clients, and writes through frozen views, keep working. Thin clients aren't affected: their transactions are built on the server, which names the base row, so a beta.6 thin client's `delete` of an inherited row commits.

Only what a transaction reads through `tx` is validated. A value the app read earlier through `db` is not, and a local-first read can return the device's older copy while the newer one syncs in. If a write depends on a row's current value, read it with `tx.one(...)` inside the transaction.
