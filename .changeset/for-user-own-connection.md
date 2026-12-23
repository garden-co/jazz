---
"jazz-tools": minor
---

**`client.forUser` reads and writes over its own connection as that user**, in TypeScript and Rust (`for_user`), and in the bindings built on Rust. The server answers it with your permissions, as it answers the user's own browser. Before, all users shared the backend client's connection and store. The API is the same. What changes:

- **Connections:** handles for the same user, login and claims share a connection and an in-memory store. It closes 30 seconds after its last use, and opens again on the next. A live read, an open transaction or an unsent write keeps it open. In TypeScript, shutting down a user's last handle closes it sooner.
- **Limits:** a client keeps at most 256 users' connections open, and 16 for one user. When all are in use, a read waits up to 5 seconds, then fails with `UserConnectionLimitError` (`code: "user_connection_limit"`, `Error::UserConnectionLimit` in Rust). Writes queue instead. Set `userConnections: { idleMs, max, maxPerUser, waitMs }` on `createJazzClient` or `jazz.createClient`, or `Config::user_connections` in Rust. Each connection counts toward the 1,024 the server accepts, so lower `max` when many backend processes act for users.
- **`"local-first"` reads** on a user's handle now wait up to 5 seconds for the server on their first load, because the store starts empty. `firstLoadRemoteWaitMs: 0` answers at once.
- **Reads from the server see earlier writes** of the backend and its other users, as before: a read first waits until the server has answered those still on their way. Writes queued at the connection limit are not waited for. The backend's own `"local-first"` reads no longer include its users' writes.
- **Unsent writes** of a user are held in memory, also with a persistent driver, so they are lost if the process stops first. Wait for a write (`.wait({ tier: "global", timeoutMs })`) when you need certainty.
- **`getSyncStatus()`** of the backend client counts its users' unsent writes too.
- **Reads of the past** (`allAsOf`, `oneAsOf`) now work through `forUser`.
- **Device accounts:** `forUser` for a session from a device proof needs a new `sessionFor` once the proof has expired.
