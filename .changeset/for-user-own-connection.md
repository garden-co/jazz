---
"jazz-tools": minor
---

**`client.forUser` reads and writes over its own connection as that user**, in TypeScript and Rust (`for_user`), and in the bindings built on Rust. The server answers it with your permissions, as it answers the user's own browser. Before, all users shared the backend client's connection and store. The API is the same. What changes:

- **Connections:** handles for the same user, login and claims share a connection and an in-memory store. It closes 30 seconds after its last use, and opens again on the next. A live read, an open transaction or an unsent write keeps it open. In TypeScript, shutting down a user's last handle closes it sooner.
- **Limits:** a client keeps at most 256 users' connections open, and 16 for one user. When all are in use, a read waits up to 5 seconds, then fails with `UserConnectionLimitError` (`code: "user_connection_limit"`, `Error::UserConnectionLimit` in Rust). Writes queue instead. Set `userConnections: { idleMs, max, maxPerUser, waitMs }` on `createJazzClient` or `jazz.createClient`, or `Config::user_connections` in Rust. Each connection counts toward the 1,024 the server accepts, so lower `max` when many backend processes act for users.
- **`"local-first"` reads** on a user's handle now wait up to 5 seconds for the server on their first load, because the store starts empty. `firstLoadRemoteWaitMs: 0` answers at once.
- **Reads from the server still see earlier writes** of the backend and its other users: a read first waits until the server has answered those on their way, for `waitMs` at most, and not for one whose connection is lost or that is queued at the connection limit.
- **`"local-first"` reads see only their own store's unsent writes.** Users no longer see the backend's or each other's, and the backend's own `"local-first"` reads no longer see its users'. The backend's default `"remote"` reads do.
- **Breaking: some writes need their row in the store of the handle that makes them.** Rows the backend's `db` has loaded no longer count for its users, nor theirs for it. Read the row first, in the same transaction if there is one, before an `update` in a transaction or an `updateStreaming` (`not_observed` otherwise), an `upsert` with only some columns (`write_rejected`), and an `upsert` or `delete` in a serializable transaction (`serialization_conflict`). Before a `restore`, read it with `includeDeleted()`. A plain `update` loads the row by itself in TypeScript, but not in Rust, Swift, Kotlin or Go.
- **Unsent writes** of a user are held in memory, also with a persistent driver, so they are lost if the process stops first. Wait for a write (`.wait({ tier: "global", timeoutMs })`) when you need certainty.
- **`getSyncStatus()`** of the backend client counts its users' unsent writes too.
- **When the server ends the user's session** (`jazz.revokeUser`, for example), older handles fail and their live reads end with the error. A `forUser` made after the user signed in again gets a connection of its own.
- **Reads of the past** (`allAsOf`, `oneAsOf`) now work through `forUser`.
- **Device accounts:** `forUser` for a session from a device proof stops acting when the proof expires, live reads included, and needs a new `sessionFor` to go on.
