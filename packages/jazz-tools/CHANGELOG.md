# jazz-tools

## 2.0.0-beta.13

### Patch Changes

- 991af34: Fix a storage fault that could damage large text, JSON and bytes values.
- 6525c0f: Fix a live query that never delivered when it became ready while its client was closing and the close then failed, as when a sign-in or sign-out waits for a server it can't reach. The client stays open in that case, and its query now delivers too.
- 028b922: A browser tab no longer gets stuck when its worker loses the tab's first request, as WebKit can cause when a tab of an earlier deployment closes at that moment. The tab now asks again after 3 seconds. Before, it waited 10 seconds and failed to start (or stayed on the thin client), and `retry()` failed until the page was reloaded.
- 16ea3a4: A Cloudflare Worker running Jazz is less than half the size: about 27.5 MiB instead of 63 MiB of Workers' 64 MiB limit, so apps with more code of their own fit again. Vercel and other backend functions shrink by about 37 MB. The Inspector's files, which every backend carries, now hold one compressed WebAssembly build instead of two uncompressed ones. The Inspector works as before, and nothing needs to change in your app or its config. In an app with encrypted columns, the in-page Inspector now says why it can't show rows.
- 45eb489: A tab opened after a deploy now starts while a tab of the previous deployment is still open. This is about deploys that change the address of Jazz's worker file: a new Jazz version, a changed assets folder, or a `deploymentId` in Next.js. Only one of the two workers can have the account's local store.

  - By default (`localFirst: "background"`), the new tab runs on the thin client meanwhile, and moves to the local store once the other tab closes or reloads. The `Db`, its live queries and its writes carry on. Until then `snapshot.localFirst` is `false`, and `snapshot.localFirstUnavailable.error` is a `StoreHeldByAnotherTabError`. Operations on encrypted columns wait for the local store, for up to 30 seconds. The tab stores nothing on the device in the meantime: a change made then that hasn't reached the server is lost if the tab is closed first, even if the tab has moved to the local store since.
  - With `localFirst: "now"`, the start fails with a `StoreHeldByAnotherTabError` after about 5 seconds. A session from `startJazzClient` or a provider then starts by itself once the other tab lets go. `createJazzClient` rejects, and you can call it again.

  A tab with encrypted tables no longer gets stuck when the other tab closes within a second or two of it opening. Before, it could say it was ready while reads failed or got no answer and inserts weren't stored.

- 08d3a5b: In Safari 26, reloading or closing an app's last tab while it saves no longer leaves the app stuck on "connecting".
  - jazz-wasm@2.0.0-beta.13
  - jazz-rn@2.0.0-beta.13

## 2.0.0-beta.12

### Patch Changes

- feb33a8: Set `JAZZ_AUTHORITY_NAMESPACE` on native Jazz servers to give multiple cores of one logical database the same UUID. The server refuses to replace an existing namespace. Leave the variable unset to keep automatic namespace generation.
- 2a94964: A backend's local-first read with `firstLoadRemoteWaitMs` now waits for the server while the backend is still connecting. On a backend that had just started, it returned whatever was stored locally (often nothing) at once, however long it was told to wait. It still returns local data as soon as the connection attempt fails, and reads that don't set the option are unchanged.
- 7a16441: `where` takes `startsWith` and `endsWith` on string columns. They compare bytes, so they are case-sensitive, and a missing value never matches. The query engine evaluates them; a server older than this client refuses a read that uses them, and the client does not send it. Query JSON built by hand (the FFI's `where`, `QueryBuilder` JSON) also takes an OR group, `{ "or": [[…], […]] }`: it holds when every condition of any one alternative holds.

  The Better Auth adapter now passes `starts_with`, `ends_with` and `OR` clauses to the engine, which filters, sorts and pages. Before, it filtered prefixes and suffixes in JavaScript after the read, and refused `OR` with `UnsupportedBetterAuthQueryError`. `OR` clauses mean what Better Auth's SQL adapters make of them: every `AND` clause holds, and at least one `OR` clause does. Unlike SQL `LIKE`, `starts_with`/`ends_with` treat `%`, `_` and `\` literally and never ignore case; `ne` (as before) also matches a `null` column, where SQL's `<>` does not.

- 0fbc415: A branch column may now have the same name as another table's column of a different type. This also fixes branch columns named `version` in apps with encryption, and `branch` in apps with encrypted merged text.
- 9426851: Docs: `deviceAccounts.classicalKeys` and `encryption.classicalKeys` explain that a new app's first user decides `"refuse"` even on an older release, which then locks that user out. To avoid it, set `"accept"` from the start on new apps or environments that older clients can reach, and with `remote()`, `vercel()` or Durable Objects, deploy the backend first. To recover, lower both settings to `"unpublished-only"`, let users open the updated app, then optionally raise them again (on `encryption.systemPolicies` 2).
- 82d45d7: Adding a single-column index to an app that has migrations no longer breaks its clients. After such a deploy, backend clients failed to read with `StoreOpenedWithoutMigrations`, and browsers opening the app for the first time showed no rows and had their writes refused. A browser that first opened the app while it was affected must reset its store with `db.deleteClientStorage()`, which drops its unsynced writes.
- 4908761: Deleting a row that was no longer on the device could stop the browser from syncing until the app reconnected or the page was reopened. Changes made in the meantime were lost if all of the app's tabs were closed before the app had reconnected. The delete now goes through, and so do later changes. Update your server too: that also helps people who haven't loaded your new version yet. If someone deletes a row they created but may not read, their app may no longer be able to restore it once the server has confirmed the delete.
- 2b6cb44: Encryption: account replay decides a device approval by the device keys accepted at or before it, as the state at that position does. Keys accepted later no longer change the outcome.
- af6baf9: `db.encryption.keys.deliver()` called while offline now always answers each held space with "this client is offline". Before, if the connection dropped just before the call, a space with nothing left to deliver could instead come back as an empty result (`delivered: 0, failed: 0`), depending on whether the database or the encryption runtime noticed the dropped connection first. The delivery pass now reads the members and deliveries it serves from the server only, and stops with the offline failure when the client goes offline, as it already did when the client knew it was offline. This also holds for native and Rust clients on their first disconnection, whose encryption runtime is not told when the connection first comes up. Hosts that never report the connection state keep the previous behaviour.
- 4af8c87: A device now stores its held-key documents with their verification authenticator in the session that creates or acquires the keys. The first reopen after that no longer checks and rewrites every held-key document, so it costs the same as any later reopen. Documents stored by earlier versions are still authenticated once on their next load, as before.
- c10b4d2: After an app restarts, a live query shows the encrypted rows it can read without a wait of several seconds. When the query also covered rows this device has no key for, it could stay empty for 2 to 15 seconds, because the last answer from the private key store didn't wake it.
- 024b08e: Encrypted rows no longer stay unreadable for several seconds after their key arrived. A key, or another encryption change, that reached a client while it was checking a space was only noticed at the next unrelated activity, up to about 15 seconds later. The client now looks again right after the check.
- 59dbe1d: After the server refuses the encryption key a device made for a new space, that device's next write is no longer encrypted under the refused key. The server used to store such a write, and only that device could read it. When the refusal was for missing permission, the write now fails with `space-pending`.
- 5d480a3: Encryption: a device now remembers how far it has checked each space's key history, in a signed record of its own in the private store, and when it fetches the space's keys again it reads and checks only what was added since, so fetching keys stays fast as a space's key changes many times. A fetch that brings no new key no longer rewrites the space's held-key document; the device instead reads its small device record to notice another tab's sign-out wipe, as it does before letting a write use a key it already holds. If the server shows a device a key history that doesn't start with the one it checked, the device reports the new `chain-fork` report (space, depth, the version it checked and the one shown), keeps its keys and refuses that space's key fetch with the `chain-fork` error code; its other spaces are unaffected, and only wiping the device's encryption data accepts another history. Older releases sharing the same private store ignore the new record.
- 4e97bbb: While a live query is open and the client is connected, a row that arrives because it joins a related row the client already has (a team added under an org the user reads through its teams) now leaves the client when the row that granted access to it is deleted. Before, it stayed until it was next written.
- 1f019fa: Reconnecting after a long time is faster on stores with many changes, except for lists that read a table with branches.
- 2fe3fc5: A row added under a related row a client already has now brings the rows under it. For a query that finds its rows through related rows (orgs through team -> membership), a new team under an org the client already had reached the client without its memberships, so when another team of that org was deleted the client dropped the org even though the server still had it.
- 5d16be9: The server no longer sends rows a query reaches only through a deleted row. A query that finds its rows through related rows (projects through task -> note) used to send the notes under a deleted task; results were already right, the rows were just extra data. The deleted task's tombstone is still sent.
- 0a40991: A row that becomes readable through a change to what its read rule checks (a grant row added, say) now reaches a client with the rows under it, without waiting for its next write. For a query that finds its rows through related rows (orgs through team -> membership), a team granted to the reader after it joined an org she already had did not reach her until it was next written, or reached her without its memberships, so her client could drop the org while the server still had it.
- 36d7441: A ledger read waits up to 5 seconds for its transaction's own accepted writes to settle when a cross-shard hold stands below them, instead of failing with `NotObserved` at once.
- 97f7d8c: Two open lists with the same related rows on different branches could show each other's rows. Saving from the wrong one could overwrite text, and deleting could remove the page on the other branch. Each list now shows its own branch. By default, the server builds these lists, so update your server too.
- d0957d9: Live queries keep their order when one update changes several rows. Before, an update that removed, added or moved more than one row at once (one transaction, several quick writes, or catching up after being offline) could leave the right rows in the wrong order until the query was opened again. This affected `db.subscribe`, `useAll` and the other framework bindings, with and without `limit`, and live history queries.
- ffb7004: A live query now keeps all of a session's own rows when another session of the same account is open with different claims. Before, rows the session had just written could be missing from its live query, and from later reads of the same query.
- ccf0ad9: Fixed several schema changes that got an app stuck between `jazz-tools generate` and `jazz-tools migrations create`. Adding a composite index, `.history("latest")` or a `.merge(...)`, reordering columns or changing a default could leave an app stuck: `generate` asked for a migration, and `migrations create` said none was needed. `migrations create` now writes the empty migration `generate` asks for. In an app already stuck this way, run `migrations create` again to get it. Single-column indexes still need no migration.
- a001033: Rust callers can use `Query::referenced_tables(&schema)` to validate a query and get its distinct source tables, including intermediate references in include paths. History reads report their underlying table.
- 799be98: Read workers are experimental and off by default, and can be turned on for persistent server stores: set `JAZZ_READ_WORKERS` (or the server's `--read-workers`, or `readWorkers` in the native core's options) to a count or `auto`, and a `sqlite()` store answers thin clients' one-shot queries on read threads, so a slow query doesn't hold up writes or other users' reads. `auto` runs one per CPU core, at least 2 and at most 4, in the `jazz-tools` server and `serveCore`, and one where Jazz runs inside your own process. They can make reads slower and use more memory, above all with many tables, so measure your own app with them. Each open read thread holds its own copy of the schema and caches (about 0.3 MiB for a small schema, up to about 70 MiB for a wide one); a read thread closes its connection after a minute with nothing to read, and under memory pressure the standalone server closes read threads (down to one, then none) before it shrinks its storage cache. A value `JAZZ_READ_WORKERS` doesn't recognize leaves them off. `/health` shows them under `readWorkers`: open and allowed read threads, each one's SQLite memory, and reads that fell back to the store thread.
- 67a6506: A persistent server store can serve thin clients' one-shot queries on read workers beside its store thread (`JAZZ_READ_WORKERS`, `StorageConfig::with_read_workers`, `ServerBuilder::with_read_workers`), so a slow query no longer holds up writes or other sessions' reads. A pool that cannot open its store falls back to the store thread, logged once and shown by `AppStore::read_workers`.
- 708cb83: One-shot `remote` reads in React Native, or in a browser tab behind its worker, no longer miss rows the server just sent. If the server's messages for one answer arrived separately, the read could leave out the newest rows, or come back empty on a new store. One-shot `local-first` reads that wait for the server had the same problem and are fixed too.
- 2054cd7: Allow hosted backend clients to select a remote partition with `jazz.createClient({ experimental_partition: id })`. This selects a socket destination only. Privileged callers must still filter their queries.
- 4c1d5b7: A repeated read, or a live query that was offline, no longer comes back with too few rows, or none, after rows were erased (`eraseRows`) or had their history truncated (`truncateHistory`). This mostly affected reads with a `limit` or `offset`, and ones that list a row only while no other row exists. The fix is in the server and covers clients that read from it directly. After rows of a table are erased, each client downloads every query that uses that table in full once more, the next time it reads or reconnects. The same happens after truncating the history of rows that changed since the client's last read. If you clean up regularly, do it in one batch rather than a few rows at a time. A list that is already too short isn't repaired by this. If the query has a `limit`, reading it once without the `limit` repairs the list. Clearing the client's local data repairs any list, but only do that once all its changes have synced: it also deletes those that haven't.
- 3e1f430: One-shot reads from a session with claims now resume from where the client last settled, as subscriptions already do, instead of the server sending every row again. Every server session carries claims (an empty set when `authenticate` returns none), so before this change no one-shot read resumed, and an app's reopen re-downloaded rows it already held, such as each encrypted space's root row read by the background key pass. A read still resumes only when the session's bundle and claims are the same as when the client last settled; under other claims it opens fresh.

  After upgrading the server, each client re-downloads its data once on its next sync, as a fresh client would. Later syncs resume as before.

- 5fb1d57: Reads in a serializable transaction after its first one now resume from where the client last settled, instead of the server sending every row again. Before this change only a transaction's first read resumed: the reads after it run at the transaction's snapshot, and those always opened fresh, so a reopen re-downloaded rows the client already held, such as the account rows each encrypted space's background key pass reads. A read at a snapshot resumes only from where an earlier read at a snapshot settled, at or before its own snapshot, under the same identity, bundle and claims, and only while nothing its access depends on has changed since; otherwise it opens fresh.
- 91f1bca: `createJazz` can reuse the core's admission of a device account's key for plain requests (`sessionFor`) for the session TTL, one hour by default. Each request still verifies its proof. Reuse is off by default with `guestKeyAfterLink: "revoke"`, for Ed25519 proofs under `"unpublished-only"` or `"refuse"`, and when the core cannot confirm its stage allows reuse. Set `deviceAccountReuseSeconds` to choose an explicit duration. Use 0 to ask the core on every request.

  The core's `found-local-first` response includes `classicalKeys` as pinned in `device-account-admin-commands-v2`. Under `"refuse"` it also includes `unpublishedRemain` when the core can determine it with a bounded lookup. The backend asks again on each request by default when the core reports unpublished accounts or omits this summary. Backends that ignore the new fields continue to work, and older cores without stage metadata serve requests with reuse off by default.

- 54cf616: Fix a cause of the Jazz worker failing with "Maximum call stack size exceeded" on Safari when it reads many past row versions at once. Reading more than 64 row versions at once ran an SQL expression nested 512 levels deep. It now stays about 40 levels deep, finds the same rows and uses the same index.
- 088fa13: Check each session's writes against that session's own claims. When two sessions of one account were open at once with different claims (say, two organisations), thin-session writes, transaction stages and their commits were checked against the claims of whichever session opened last. A session write now always carries its claims. Rust: `WriteIdentity::Session` takes the claims as a second field (`WriteIdentity::session(author, claims)`, or `Db::session_as_bound(author)` for the claims bound now), `WriteIdentity` is no longer `Copy`, and the write option structs are no longer `Eq`.
- 2fa6237: `sqlite({ readWorkers })` and `vercel({ readWorkers })` set how many read workers (experimental) the store's core runs beside its store thread: a count (`0` for none), `"off"` or `"auto"`, the same values as `JAZZ_READ_WORKERS`, which the option overrides. `vercel()` passes it to its Sandbox core (from the core's next start) and to its local store in dev. Unset, there are none; `"auto"` runs one per vCPU (2 to 4) on a `vercel()` core and one in a `sqlite()` store in your own process. The new `ReadWorkers` type is exported from `jazz-tools/backend`.
- 89d850b: The server stops sending rows a query reaches only through a row deleted while the query is open, as it already did for rows deleted before the query opened. A query that finds its rows through related rows (orgs through team -> membership) used to keep sending new memberships of a team deleted after the client subscribed; results were already right, the rows were just extra data. Restoring the team follows its related rows again.
- a0c64dc: Fix the local-first client when the signed-in user's claims changed while another tab of the app was open: a new tab can read and save again. A tab that signs in again with changed claims no longer stays offline.
- d7e7308: Text columns that merge (`merge("text")`, `"markdown"`, `"html"`) keep merging after the server restarts. Before, a column or table added after the app's first deployed schema lost that setting when the server restarted: of two overlapping edits, both accepted, the later one replaced the earlier one, with no error. Upgrading the server is enough; edits already lost that way stay in the row's history.

  If the schema versions a server holds disagree on such a column's setting, merging now wins, whatever order they were deployed in. So adding a text merge to a column that came after the first schema takes effect, and removing one doesn't stop the column merging. The exception is a table that any version declares `.history("latest")`: text never merges there, and it keeps accepting texts up to 64 KB from clients whose version has no merge on the column. A column in the app's first schema keeps the setting it has there, as before.

  Counters and g-sets in tables or columns added after the first schema are unchanged.

- 963ae1c: Undoing a schema edit after its migration was written now gets a clear error. `jazz-tools generate` and `jazz-tools migrations create` say which migrations lead away from the restored schema, and which files to delete and restore if the edit was never deployed. Before, `generate` failed with "no version … in `history`", and `migrations create` wrote a migration that couldn't work. `generate` also refuses a history that the server would refuse as a cycle, such as an edit undone together with a column reorder.
- bf40016: Schemas can declare partition roots and routing columns, together called sharding rules. They are part of the schema hash, migration snapshots and deployments, so changing only a routing declaration still produces a migration. They are not part of a schema version's id: devices on 2.0.0-beta.11 keep reading and syncing schemas that declare them. Unsharded schemas keep their existing hashes and ids.

  Once a schema with a sharding rule is deployed, that server can't go back to 2.0.0-beta.11, even if you remove the rule again. Devices can go back, and keep their values and unsent changes. Servers of apps without sharding rules can go back too.

  A store that already holds a sharded schema from a preview build does not open with this release. Set it up again: recreate the server's store, and clear the device's local data. Clearing it also deletes changes the device has not synced yet.

  In Rust, use `TableSchemaBuilder::root()` and `.fk_column("team", "teams").routed_by("team")` to declare a partition root and route rows to it. Use `SchemaBuilder::try_build()` to handle invalid sharding declarations as errors. The existing `build()` method panics on invalid sharding declarations.

- 5b6c62d: A core now reads its store into the page cache right after it opens, with parallel reads and while it already serves, up to 70% of its memory. On a network disk (a Vercel Drive), queries get up to speed sooner after a cold start. `/health` reports `warming` progress meanwhile. The warm-up runs on Linux; on macOS it needs a memory limit to be set, and it does not run on Windows. Turn it off with `jazz-tools server --warm-store false` (`JAZZ_WARM_STORE=0`) or `vercel({ warm: false })`.
  - jazz-wasm@2.0.0-beta.12
  - jazz-rn@2.0.0-beta.12

## 2.0.0-beta.11

### Minor Changes

- d2f8181: A closed database now reports `error.code === "closed"` (was `storage`, or `GenericFailure` from napi). This covers a call made after `close()`/`shutdown()`, a write refused by a closing database ("database is closing or closed"), and a wait the close ended, such as a pending `wait({ tier: "global" })` ("database is closed"). The TypeScript runtime's own "runtime is closed" errors, a closed backend client and a closed `createJazz` handle carry the same code, so callers can tell "ended by close, write kept" apart from a real storage failure. Thin clients also see it: a request a closing server refuses now answers `"closed"` (was `"storage"`). On React Native, a call into a closed foreground runtime, or into the native runtime after its teardown, throws with `code: "closed"` too (it had no code). Messages are unchanged apart from the code name in a native error's prefix (`Closed: …`). Rust: `ErrorCode::Closed` (`"closed"`); the sync wire still carries it as `storage`, so peers that predate it are unaffected.
- fa64462: **Breaking changes to backend clients and provider imports**

  `createJazz` still serves routes, authenticates requests with `authenticate` and publishes permissions. It no longer opens a client for you.

  ```ts
  const jazz = createJazz({ app, permissions, store, authenticate });
  const client = await jazz.createClient();
  const db = client.db; // replaces jazz.db
  ```

  `jazz.createClient()` reuses the published app and permissions and defaults to in-memory storage. Remote clients still use `createJazzClient({ serverUrl, app, permissions, driver, credential })`. Both return a `BackendClientSession`.

  `await jazz.close()` drains pending writes and closes all clients opened with `jazz.createClient()`. Use `client.close()` to release one earlier. Remote clients still need their own `close()`.

  **Migrate user and request operations**

  Trusted clients accept `{ userId, claims? }` or a verified `PublicSession` as a single `UserContext`. Both methods return `Promise<Db>` and record the user as the author. `forUser` applies the user's permissions. `withAttribution` keeps backend permissions.

  | Before                                                                     | After                                            |
  | -------------------------------------------------------------------------- | ------------------------------------------------ |
  | `client.forUser(userId)`                                                   | `client.forUser({ userId })`                     |
  | `jazz.forUser(userId, { claims })` or `client.forUser(userId, { claims })` | `client.forUser({ userId, claims })`             |
  | `jazz.accountFor(request)`                                                 | `(await jazz.sessionFor(request))?.user ?? null` |
  | `jazz.forReqUser(request)`                                                 | `client.forUser(session)`                        |
  | `jazz.withAttribution(request)`                                            | `client.withAttribution(session)`                |

  For request-based calls, resolve the session first with `await jazz.sessionFor(request)`.

  - Handle `null` for signed-out callers and users without a Jazz account.
  - Pass the original session within the same app and process to preserve the login and claims.
  - To accept device account bearer tokens as `forReqUser` did, use `jazz.sessionFor(request, { deviceAccounts: true })`.

  **Update provider imports**

  | Import from             | APIs                                                               |
  | ----------------------- | ------------------------------------------------------------------ |
  | `jazz-tools/vercel`     | `vercel`, `perBranch`, `vercelBlob` and their types                |
  | `jazz-tools/rivet`      | `rivet`                                                            |
  | `jazz-tools/cloudflare` | `durableObjects`, `jazzBackend`, `jazzWorkerFetch` and their types |

  `jazz-tools/durable-object` has been removed. Its core, routing and blob helpers are available from `jazz-tools/cloudflare`. Shared APIs including `createJazz`, `createJazzClient`, `remote`, `sqlite` and `s3` stay in `jazz-tools/backend`.

  **Cloudflare (experimental)**

  - `jazzWorker(make)` still returns `{ fetch, JazzCore, JazzBackend }`. `make` now runs once per Worker isolate. Open a client inside each route that needs one and close it before returning.
  - The Worker serves Jazz routes directly. Idle browser sync sockets consume no Workers CPU. Use `durableObjects({ lifecycle: "hibernate" })` to let the core sleep between messages. The `JazzBackend` Durable Object stays awake only for open HTTP streams, the fallback when networks block WebSockets.
  - For manual setup, replace `routeToJazzBackend` with `jazzWorkerFetch(make)` and remove `idleCloseSeconds` from `jazzBackend(make)`.

  **Update Effect integration (`jazz-tools/effect/backend`)**

  Pass the client to `JazzBackend.fromJazz` and `layerJazz`. `JazzBackend.layer` opens one for you. `JazzBackend.forReqUser` and `withAttribution` remain available.

- b1e0734: Behaviour change: a wait at the global tier for a write that added members to an encrypted space now also waits for their key deliveries, and can reject where it used to resolve. This covers `db.encryption.members.add(...).wait({ tier: "global" })` and `.wait({ tier: "global" })` on a transaction that added members with `tx.encryption.members.add` (such as the one creating a space with its members). Before, the wait settled once the member row reached the server, and the delivery followed in a later pass (or the next session of a device holding the key, if the client closed first).

  The adding device now delivers to exactly the accounts the write added, in batches of up to 100 deliveries (one per member and key version the member lacks), before its usual pass over the space; `timeoutMs` covers the delivery too. A space with no key yet has nothing to deliver, and the wait resolves.

  When a delivery can't be made now (offline, an account without a sealing key yet, an account history this client can't read, or a device that doesn't hold the space's key) the wait rejects with the new `KeyDeliveryPendingError`, which lists each pending member row with its reason and carries the wait's `value` (the member row, or the transaction's result, which the rejection would otherwise hide). The member was added all the same and its delivery stays queued: don't retry the add. Waiting again waits for the delivery again. A wait at the local tier is unchanged.

- a43191b: Behaviour change: a wait at the global tier for the encrypted write that creates a space's first key (an insert, update, upsert, streaming write or transaction) now also waits for the key deliveries to the space's members, and rejects with `KeyDeliveryPendingError` when one can't be made now. Before, members added before that write got the key only in a later pass, or in the writer's next session if it closed first. Waits for writes that create no key are unchanged.
- ffa0456: Encrypted text merges are on. The `e2ee-text-merge` gate is gone: no flag or build feature is needed. The `e2ee-text-merge` cargo feature is kept as a no-op, so builds that name it still compile. This replaces the earlier notes that said encrypted text merges were behind the `e2ee-text-merge` gate, off by default.

  What it does: a `text`, `markdown` or `html` merge strategy now works on an encrypted `string` column. Concurrent edits, offline ones included, merge on your users' devices as they would on a plain text column, and the server never sees the text. A device saves the merged value so others read it without merging again. A cell whose merge isn't known yet reads as `merge-pending`. `editedFrom` edits the merged value. Devices report `merge-fallback`, `merge-mismatch`, `merge-resolution-refused` and `merge-resolution-unreadable`, and `mergeResolutionMetrics` shows how saving merges is going. Every build advertises `FEATURE_ENCRYPTED_TEXT_MERGE`, still negotiated per link.

  Roll an encrypted text column out in order:

  1. Upgrade your servers and relays: a client of an app with an encrypted text column refuses to connect to one that doesn't support encrypted text.
  2. Release your app's clients on this version.
  3. Deploy the column once clients on an older Jazz are gone (mobile users may not update for a while). From then on, an older client can't open the app at all, since it can't read the schema. This can't be undone: the app keeps the `__e2ee_merge_resolutions` system table the column adds, even if you drop the column.

  See the [Encrypted text](https://jazz.tools/docs/e2ee/text) docs.

- 8cf79fc: Add `jazz.eraseRows(table, ids)` to the backend, for erasure requests such as GDPR's: every version of each listed row is deleted on the core, with the large values only those versions referenced, and the row leaves a tombstone without content. The row is never written again: an update, delete, restore or insert of its id is refused with reason `row_erased`, also when a client made it offline. Clients lose the row like a deleted one, and reads at a past point leave it out. Tables with `branchBy` are not supported yet. Backups taken before the erasure still hold the row.

  `jazz.truncateHistory(table, ids)` now returns `at` in place of `operation` and `floor`.

- 4d7b08d: Add `jazz-tools/nitro-ui`: Jazz for [NitroUI](https://nitro-ui.com/) apps, with the same `JazzProvider`, hooks and `db` as `jazz-tools/expo`. It runs on Jazz's native relay through the `jazz-nitro-ui` native module.
- e349733: Device accounts sign in with a post-quantum key. An updated browser, Node, React Native, Expo or native (Swift, Go, Kotlin) client publishes its account's ML-DSA-65 + Ed25519 key through the app's backend before its first sign-in, then signs in with it; older clients keep signing in with Ed25519. A Rust app backend (`Endpoint`) serves the publish route too and checks post-quantum proofs against the published key. `createJazz({ deviceAccounts: { classicalKeys } })` decides which accounts may still sign in with Ed25519 alone: `"accept"`, `"unpublished-only"` or `"refuse"` (an existing account that never published can then no longer sign in). Left unset, a new app's first device-account sign-in stores `"refuse"` and an app that already has device accounts keeps `"accept"`; a backend's `"accept"` sent before that first sign-in wins, so set it to keep older clients. Once `"refuse"` is stored, a backend's `"accept"` is ignored with a warning: lower it with `jazz.deviceAccounts.setClassicalKeys("accept")`. Ed25519 device accounts connecting straight to a core, without a backend that publishes their key, are no longer supported; `startLocalJazzServer` (tests and development) still accepts them unless given `classicalKeys`. `jazz.deviceAccounts.keyCounts()` and the Inspector count how many accounts have published, with the core's current setting. A refused sign-in is HTTP 426 `post_quantum_required`, reported to updated clients as auth failure reason `"update_required"` or `DeviceAccountUpdateRequiredError`. `createJazz` sends the setting to its core on every store (in-process, `remote()`, `vercel()`, Durable Objects, Rivet), which keeps it; left unset, it sends nothing. The option only ever raises the core's setting: a backend that starts with a less strict value (an old deployment, a preview) leaves the stricter one in force and warns. `jazz.deviceAccounts.setClassicalKeys(stage)` lowers it on purpose.

  **Behaviour change:** once an account has published, `db.getDeviceAccountProof()` returns a post-quantum proof, which only `createJazz` from this version on checks (`forReqUser`, `accountFor`, `withAttribution`). If more than one backend checks these proofs, update all of them before your clients.

- aff778a: End-to-end encryption uses post-quantum keys. An updated client publishes its device's X-Wing (ML-KEM-768 + X25519) and ML-DSA-65 + Ed25519 keys with its request, or at its next account read for a device enrolled earlier. Under `"unpublished-only"` once every active device has published, and under `"refuse"` at once, the account then moves to a new key that only post-quantum keys receive. Under `"accept"` it doesn't: a device removal or recovery key retirement seals to devices' X-Wing keys, but the account's new key is X-Wing only if every active device had published, and it keeps a classical copy for older releases. Recovery keys that haven't published get the account's key under X25519 except under `"refuse"`. A new app is post-quantum from its first user: until then it serves as `"accept"` and still lets older clients in, and when its core accepts the app's first encrypted account it stores `"refuse"`; an app whose encryption tables already hold rows stores `"accept"` when its core opens and upgrades silently. `createJazz({ encryption: { classicalKeys } })` overrides that and decides how long classical-only keys stay allowed: `"accept"` (older clients keep working), `"unpublished-only"` (published devices get post-quantum deliveries only and must sign with their post-quantum key) or `"refuse"` (from the moment the core takes it, new keys are sealed only to post-quantum keys and new signatures must be post-quantum; existing keys stay classical until they change, and a device that hadn't published is frozen and re-enrolls as a new device once another device moves the account to a new key). Under the two stricter settings the server refuses clients from before post-quantum support with `post_quantum_required`, which an updated client reports as `update_required`. createJazz sends it to its core at start and on reload, and the core keeps it; with `sqlite()` or `memory()` a new store starts at it. The option only ever raises the core's setting: a backend that starts with a less strict value (an old deployment, a preview) leaves the stricter one in force and warns, and createJazz also warns when the core's value later differs. `jazz.encryption.setClassicalKeys(stage)` lowers it on purpose. Left unset, it sends nothing. `jazz.encryption.keyCounts({ environment })` and the Inspector count how many active devices have published, from a replay of each account's public history, with the core's setting; `unverified` counts the unpublished devices whose rows don't verify under the environment label. `startLocalJazzServer({ encryptionClassicalKeys })` and `JazzServer.start` set the setting a new store starts at. New `onReport` reports: `post-quantum-keys-refused`, `post-quantum-key-mismatch` and `device-frozen`. A client writes no account records until its core's setting has reached it. `db.encryption.recovery.list()` entries gain `postQuantum`. Keys and data delivered before an account moves to a post-quantum key stay as strong as X25519, and a space's current key stays so until the space's key next changes after its members' accounts have moved. This protects against recorded traffic decrypted later, not against a compromised core or an attacker who can already forge Ed25519.
- b29bb94: **Breaking:** history is narrower by default. A table without `readHistory` now shows a past version (`$history`) only to a reader who can read the row now and could read it while that version was current: `allOf(hasCurrentAccess(), hasHistoricalAccess())`. Before, anyone who could read the row now saw all of its history, including versions written before they had access. Large values of past versions already followed this rule, so rows and their chunks now agree. Reads as of a past snapshot or position, and reads through a frozen branch base, follow the same rule for versions a later write has superseded. To keep the old behaviour for a table, set `readHistory: hasCurrentAccess()`. See "Upgrading from beta.9" in Backups and Upgrades.
- 78be7f4: Add `readHistory`, a per-table permission for reading past versions (`$history`). It takes `true`, `false`, `{ now, past }`, or a rule with `hasCurrentAccess()` / `hasHistoricalAccess()` and `allOf` / `anyOf`. Every way a rule can pass must check current access. A past version's chunked large values follow the same rule. Tables without `readHistory` behave as before.

  Rolling a server back to a version from before `readHistory` drops the rule: that server ignores it and shows history to anyone who can read the current row, which is wider than `readHistory: false` or a stricter rule. Don't roll a server back past this version while a deployed permissions bundle sets `readHistory`.

- 98f04b5: Write rejection events now say what was refused, and can include rejections a `wait()` handled.

  - `MutationErrorEvent.rows` lists the rows the rejected transaction wrote, as `{ table, id }`.
  - `MutationErrorEvent.detail` carries, for a policy refusal, what the policy check said, e.g. ``UPDATE policy (WITH CHECK) denied the new row in `todos` ``. It names what the writer may know (the table, the operation and the check, or why no policy ran, such as an anonymous writer), never a policy's conditions or anything read from rows the writer can't read. `reason` is unchanged ("Write rejected by server authorization" for a server refusal).
  - `db.onMutationError(listener, { includeHandled: true })` also receives rejections an active `wait()` handled, marked `handled: true`, for tracing every rejection. Without the option, listeners see exactly what they saw before. Handled rejections are never logged as unhandled or kept for later listeners. The thin client and the local-first runtimes agree on this.

  Rust bindings: `jazz::db::UpstreamRejection` has a new `rows` field. `binding_host::Hooks` has a new `rejection` hook, which is told of every refusal with its rows and whether it was handled; when it is set, the existing `rejected` hook is not called. There is also a new `binding_host::mutation_error_detail`.

- ae5e5aa: Add reads of the past: `db.allAsOf(query, time)` and `db.oneAsOf(query, time)` read a query's rows as they were at a past time, once, from the server, and return the time they were read as of. The time is a `Date` or Unix milliseconds, resolved to the end of that millisecond. A row shows if the table's `read` rule passed then and you can read it now: its present version if it is unchanged since, its `readHistory` rule if a later write replaced it. A client returns only the rows the server's answer lists, and refuses, with an error naming jazz#6702, reads that include or nest related rows, filter through another table, aggregate or flat-join, or are made for another user (`client.forUser()`); it also refuses one when its server is too old to read the past. In Rust, `ReadOpts::as_of` and `Jazz::all_as_of` do the same; Swift, Kotlin and Go take Unix milliseconds.

### Patch Changes

- 63723e0: A server applying text merges on a large note no longer stores a consolidated tree's chunks again for every later write, nor keeps every merged value it ever made in memory.
- 7a2e645: The server checks only the edits a large text or bytes value adds since a version it already checked, instead of replaying its whole edit tail on every write. Combined with hashing each chunk node once, the server's CPU with 4 writers typing into a 100 KB markdown note drops from 12.6 s to 0.66 s per second (local runs).
- ac7e1d2: `jazz.forUser(userId, { claims })` on the main backend (`createJazz`): the database as an existing user, under their permissions and with writes attributed to them, for a user your own code has already verified (an OAuth or MCP token, a signed webhook) when there is no request for `forReqUser`. It does not call `authenticate`: the caller vouches for the user and the claims, and the permissions see exactly the claims passed (`{}` when none). It matches a trusted backend client's `client.forUser`, never creates an account (`NoJazzAccountError` for a user without one), copies the claims deeply at call time, and rejects an empty user id or claims that aren't plain data.
- 09e33d4: Backend contexts: cancelling a graceful shutdown (`shutdown({ waitForSync: true })` interrupted, e.g. by credential invalidation) now also stops the native runtime's wait for pending writes to reach the server, instead of leaving it waiting.
- 3906b44: Backend sign-in and account linking now report when your app's session expires if it ends before the configured Jazz session limit.
- 3291863: Download the browser WASM binary again once when the browser fails the download. Chromium can fail one of a page's and its worker's concurrent downloads of a binary larger than its in-memory HTTP cache allows (Incognito windows, automated browsers), which stopped Jazz from starting.
- d4ad675: A client looking up the server's version beneath its own pending writes re-encoded only that version, instead of every version in the row's history. Typing into a large text value that others edit no longer costs the client time in proportion to how often the value has changed.
- 0609831: **Native clients (`jazz-app-support`, `jazz-ffi`): a connection the server closes no longer stops sync for good.** When the server ended a client's WebSocket and the client sent on it before noticing, the client reported `the client's sync driver stopped: Storage: Failed("websocket pump is closed")`, and every later read and write failed with it, local ones included. It now treats that as a lost connection, as it does when it notices first: local reads and writes go on, and it reconnects and sends what it had queued over the new connection.
- 3751741: Consolidating a large value's edit history stores only the chunks of the final value, not one copy of a rewritten chunk per edit: a 448-edit consolidation of a 100 KB note wrote 46 MB of chunks it never read.
- 558b07f: A core whose store is busy (a slow query waiting on storage) now answers WebSocket upgrades and `/health` at once, also while a deployment waits for the store. Before, a deployment arriving then held one of the core's request threads until the store was free, and a core with one request thread (a one-vCPU Vercel Sandbox) answered nothing else meanwhile, so connections to it ended without reaching it.
- 0ca1a4c: `db.encryption.keys.deliver()` now settles as soon as the link to the server drops, answering each space it could not serve with "this client is offline", instead of waiting for the next connection. This happened when the call came just before the client noticed the closed socket (on Node, typically its first outage). A space whose delivery was already committed when the link dropped is answered with "committed, but the authority's acceptance needs the link: this client is offline"; that delivery reaches the server with the next connection and is never made twice. Key acquisition, rotations, repairs, the check before an encrypted write and the runtime's own account checks (after a reconnect, removal completions, an awaiting device's challenge check) likewise stop waiting when the link drops. The encryption runtime's diagnostic stage now names the step it is on (syncing the watched spaces, the delivery pass the app asked for) instead of showing "watching the account" for all of them. A client whose link closes under a send, before it notices the link end, now treats it as a lost link and reconnects, instead of stopping sync with "the client's sync driver stopped".
- 0b5e7bc: Encrypted apps on `encryption.systemPolicies` 2 now delete key deliveries that no member needs any more, so their number grows with members rather than with members × rotations. After a rotation, the account that rotated removes the replaced version's deliveries once the new key has been delivered. `db.encryption.keys.compact(space)` clears older ones, for example in existing spaces, and returns `{ deleted, complete }`; a failed automatic run is reported as `compaction-failed`. The server only lets a delivery be deleted once its recipient has a later key version reached through ordinary rotations, or has left the space. Clients also keep the deliveries of versions a recovery rotation skipped. The server removes deleted deliveries and their history after 30 days (`JAZZ_PURGE_HORIZON_MS`). Apps on version 1, the default, keep every delivery and their permissions bundle, and `compact` throws. `jazz-tools migrations create` moves an app to version 2, and to the newest system tables, even with no schema change, printing one line; the next deploy then publishes a new permissions bundle. A `schema.ts` app keeps the version in `migrations/system-policies.ts`, which jazz-tools 2.0.0-beta.9 and older refuse, so they can't write the app back to version 1. A new `schema.ts` app with encrypted tables starts on version 2: its first `generate`, before it has a `jazz.app.json` or migration snapshots, writes `migrations/system-policies.ts`. An app that already has a `jazz.app.json` keeps its version, even if its `migrations/` is missing. Apps that write `jazz.app.json` by hand or generate it from Rust stay on version 1 until `migrations create`. Version 1 is exactly what 2.0.0-beta.9 derives. Moving an existing account to a post-quantum key under a stricter `encryption.classicalKeys` needs version 2: on version 1, clients write nothing and report `post-quantum-rotation-needs-system-policies`. A server rolled back to 2.0.0-beta.9 still starts and serves apps on version 2: it stores no encryption settings, and a version-2 permissions bundle uses only policy expressions beta.9 reads. Beta.9 refuses a new deploy of a version-2 app, and beta.9 tooling and clients refuse its `jazz.app.json`. The purge runs on either version. Because any server may purge, a server now refuses a history read of key deliveries on either version, even for an app on version 1 that never deletes one; a read at a snapshot from before a purge is refused for good, with a query error.
- 4ff8d34: Devices resolving encrypted text merges reuse how they cut recent versions of a note into words, as the server does for plaintext notes. Merge results are unchanged, byte for byte.
- b2492b9: Docs: a new Encrypted Text page covers declaring encrypted `text`, `markdown` and `html` columns, what users see (`merge-pending`, waiting reads, offline), the reports and metrics, the limits of this release, and what the server still learns. The encryption pages now point to it.
- 89d3c03: A core now tells a client it has accepted its connection before it does any work that waits on its store (an `Accepted` frame, then `Progress` frames while it opens the session), so a client can tell a core that is busy from one it can't reach. A connection that heard from the core is never counted toward `vercel()` recycling its session, and a core that stays busy past the client's wait ends the connection as `core_busy` instead of "the server did not answer". Clients offer the feature (`FEATURE_EARLY_ACCEPT`, `wire-early-accept-v1`) in their hello; an older core ignores it and sends nothing early, and an older client gets no early frame, so both behave as before.
- a6e6ae2: E2EE: encrypted apps reopen, start and read faster in the browser. The private store bridge passes stored documents as bytes instead of base64, a JWT start opens the shared worker's store and server link while the page loads, and a first read of a space waits for fewer round trips.

  `StoreTarget` gains two optional methods, `takeStoreRequestsWithBytes` and `replyStoreWithBytes`; a target without them is served as before.

- cbf9505: E2EE: a device account's key setup is faster, natively and in the browser. A start reads and verifies the account once where it used to repeat the same read, and in the browser `db.encryption.ready()` on a new device recovers with the account secret in the same pass that verifies the account.

  The `accountSecret()` callback of a device account may now be called earlier in the browser: before the runtime has verified the account, including on starts whose verification then fails. Its result is used only once the account is verified, as before.

- ef98ae8: Reduce SQLite system table reads when a store opens and on thin client writes, which lowers row-read costs on Cloudflare Durable Objects.

  The Durable Object host now logs core tick errors and keeps an alarm armed, so a failing core can't go to sleep with nothing to wake it.

- f1cc351: Swift, Kotlin and Go (jazz-ffi) queries filter and sort by who wrote a row. `$createdBy.account` and `$updatedBy.account` compare the author's account id (`eq`, `ne`, `in`, `notIn`) and sort. `$createdBy.identity` and `$updatedBy.identity` compare the exact login, `{"issuer", "subject"}` (`eq`, `ne`). Before, every condition on an author column was refused with "has no column". Conditions on a whole author (`$createdBy`) aren't supported in jazz-ffi yet. Use `.account` or `.identity`.
- 0e8084a: **`jazz-ffi` (Swift, Kotlin, Go): an edit refused as `no {table} row {id}` now says why.** When an edit is refused because this device can't see or use the row yet, the message keeps its `no {table} row {id}` start and now ends with the original reason in parentheses. For example, `no tasks row … (NotObserved: key-pending: space … has no held key)` is a space whose key this device can't use yet, not a missing row. Code that matches the start of the message, or checks that it contains `no {table} row`, works as before.
- 4a1b681: Keep remote reads waiting while the link retries a first connection whose socket dropped before the server admitted it, instead of failing them all with that socket's error (`websocket closed (code=1006 …)`). A backend whose function froze while connecting to its core no longer fails every call that was waiting on that connection when it thaws. Reads still fail once the outage is published, and on a refused credential or a stopped link.
- 6820e4e: A browser tab's first load now waits for the server while its shared worker is still connecting, instead of answering early from the worker's store with no rows (or stale ones).
- e01a8a0: Preserve the requested Go read tier when deriving a query with projection, traversal, history, or deleted-row selection.
- 6a4e3c1: Release Go streaming upload resources when finalization fails, including when cancellation hands off the pending finish call.
- eb62f7f: The HTTP stream fallback no longer holds a client for good after WebSocket upgrades failed or hung at a backend that upgrades them (say, while its core restarted): the client tries a socket again in the background after 5 minutes (backing off to an hour while upgrades still fail), and reconnects over WebSockets once one opens. A backend that says it can't upgrade still gets the stream as before. On Vercel, `next()` now ends an HTTP stream session with a close record shortly before the function's deadline, as it does sockets, so the client reopens it instead of being cut off at `maxDuration`.
- 9e1e185: Deploying a build of the app that only adds or removes indexes no longer reloads or blocks open tabs. A tab of the new build now shares the local store with tabs of the old one: the store admits the new build's schema beside its own and builds its indexes before the tab reads. This covers both single-column indexes (`.indexOnly`) and composite indexes (`.compositeIndex`), as long as the two builds' schemas differ in nothing else, including columns and policies. Before, a single-column index change left the new tab waiting for the old tabs to close, and a composite index change reloaded every open tab.
- 5d8bb6e: Preserve distinct occurrences of the same row when reactive query results are reconciled after a reset or a large update.
- 58337f0: Jazz for Kotlin has `JazzSession`, as TS's and Swift's: it follows who is signed in (a device account, your sign-in's bearer token, or no one) and hands out a `Jazz` client per user (`client()`, the same until `clientEpoch` changes; `clients`, a `Flow` of them). It has `snapshot()` and `snapshots`, `refresh()`, the device-account calls, `linkDeviceAccount()` (a guest who signs up goes on as that user at once, with a client whose writes carry their login), `signOut()`, `retry()` and `close()`. `JazzException` gains `Replaced` (a client kept past a change of user, for good) and `NoUser` (no one signed in); code with an exhaustive `when` over `JazzException` needs the two new cases.
- 7884554: Reads of large text, JSON and bytes values hash each chunk node once, instead of every time they load it: a server replaying a value's edit tail loaded the same nodes for every edit, and every whole-value read hashed every node again. Large-value reads such as a 4 MB file download or scrubbing a 64 MB track get several times faster.
- d7d6e47: Reads of a large text, JSON or bytes value reuse the last few whole values the store assembled, instead of assembling them from their chunks again. A merge, the splice that writes it, the next merge and every subscription refresh of a large note now share one assembly.
- 1e38663: Publish migration companion files before advancing the schema snapshot, and clean up newly published files when migration creation fails.
- e73ce77: A Node or Bun process no longer aborts at exit (SIGABRT, exit code 134) when a write wait such as `insert(...).wait({ tier: "global" })` is still pending as its database closes. Closing a database now ends the waits still pending on it: such a wait (in practice a `global` one the server hasn't accepted yet) rejects with the native error "database is closed" (code `storage`) instead of never settling, and the closed database is released at once instead of at thread exit. Code that catches the TS adapter's "Wait for transaction failed: native runtime is closed" for a wait made before close sees this error instead. Writes that were made are kept and sync on the next open. Dropping a database during thread teardown no longer touches already-destroyed thread-local state either.
- e8a58ac: Native setup docs and Go's `EndpointAppID`: configure native clients with the TypeScript backend's own app id (`remote()`'s `appId`, or `jazz.appId`); an endpoint-derived id isn't supported against TypeScript backends yet, and `memory()` backends can't be used with native clients.
- 5d4dbd1: **Native clients (`jazz-app-support`, `jazz-ffi`): an encrypted write made while disconnected no longer fails with `key-pending`.** A device that holds a space's key but had not yet checked the space for a rotation (it never wrote there since opening, or a member's account changed just before it disconnected) refused every write to that space until it reconnected, because the encryption runtime was never told that the connection was down. The client now tells it when the link goes down (`disconnect`, or a dropped connection) and when it comes back, and a device that starts without reaching the server is told it is offline once its first attempt fails, as the JavaScript hosts already do: offline, a write seals under the key the device holds, and the first write after reconnecting checks the space again. Through `jazz-ffi`, such a refusal still reads as `no {table} row {id}`, and its original reason is now logged at `debug` level.
- 19c62ba: NitroUI apps no longer crash at startup with "Property 'structuredClone' doesn't exist". NitroUI's Hermes lacks `structuredClone`, `AbortController` and `AbortSignal`, which Jazz uses; the new `jazz-tools/nitro-ui/globals` installs plain-JS versions where they are missing, and `jazz-nitro-ui/bundler` imports it first in the app's entry.
- 68d76c7: Fix: on Node, `db.encryption.members.add(...)` and `tx.encryption.members.add(...)` no longer fail with a transport error, losing the add, when called while offline, and `db.encryption.members.list(...)` no longer fails offline. These reads used to take the client's default read tier, which on Node is a remote read that fails offline. They now read local-first in every environment: online, each read waits up to 5 seconds for the server's answer, so a device with a fresh store still sees memberships made elsewhere; offline, each reads this client's local data at once. An offline add is recorded locally, as in the browser, and the member row and the key delivery reach the server once the link is back.
- c854267: An ordered, limited query (`orderBy(...).limit(n)`) that reads through a cut — a snapshot read, or a client's settled read while it holds newer rows from other writers — now returns its rows in the order of an index that matches its ordering. Before, Jazz read every row matching the filter, checked the read policy on each and sorted them all before applying the limit, even when such an index existed. Now SQLite merges the index-ordered current rows with the few rows changed since the cut, and stops once the limit is reached, so rows past the window are never policy-checked. Results are unchanged.
- 41c85a4: The server no longer reads the whole value of every earlier write in a commit that writes the same plaintext text column several times: those values are only needed for encrypted columns' merge records.
- 3e045c0: Policy denial messages now name the table on every path. UPDATE and UPSERT (WITH CHECK), the USING check on updates, DELETE and RESTORE refusals now end with "in `<table>`", as INSERT refusals already did, e.g. ``authorization_denied: UPDATE policy (WITH CHECK) denied the new row in `todos` ``. Each message keeps its existing lead, so matching on "DELETE policy denied" or "read policy denied UPDATE" still works. The messages stay within what the writer may know: the table, the operation and the check. They never include a policy's conditions, and a refused delete still reads the same whether or not the row exists.
- c26460b: Policies can negate an `exists`: `not(exists.<table>(…))` allows a row only while no matching row exists, e.g. a status readable unless its owner has an opt-out row. Schemas with it used to fail to load; access now follows the other table live, so a matching row appearing revokes the row on every replica and its deletion restores it.
- d323632: `jazz-tools print-ts` now checks a text column's `mergeFn` (and the app's `defaultMergeFn`) instead of silently dropping it. The default version, 1, prints as nothing, because generate never writes it back. Any other version, or a pin on a column without a text merge strategy, is reported as something the TS DSL can't express.
- c4e8950: A Remote read's 15 s coverage budget now counts only time the process was running. A read left waiting when a serverless function is frozen between requests, or a Node process is stopped, no longer fails with `NotObserved: Timed out waiting for query coverage` the moment it thaws: it gets the rest of its budget, and at least 1 s more to read what arrived meanwhile. Browsers keep the wall-clock budget.
- 3178dfb: Replicas prune cached row history when a compatible upstream syncs a truncation or erasure. Replicas that receive an erasure tombstone also reject later writes to that row while offline.
- f476085: React Native and Expo: end-to-end encryption no longer takes the client for offline just after it connected. The native host owns its socket, so encryption heard of the link only when it attached (before the socket connected, so offline) and then from a 250 ms poll that ran only while the app watched the sync status. A call in between, such as `db.encryption.keys.deliver()` right after a write reached the server, failed with `acquiring a key needs the authority: this client is offline`. Each encryption call now first tells the runtime the link as it is, and the link is watched for as long as encryption runs, whatever the app listens to.
- 56873db: **Rust (`jazz-app-support`): read who created and last updated a row, and when.** `query.with_metadata()` reads each row as a `WithMetadata<Row>`: the row (its columns read through, `todo.title`) and its `metadata`, with `created_at`, `created_by`, `updated_at` and `updated_by`. Authors are a `RowAuthor` (`account`, and `identity` with `issuer` and `subject`), as TypeScript's. It works with `select`, `include`, `hop_to` and subscriptions, and inside an include's query. `created_by()` and `updated_by()` filter rows by account (`.eq(account)`, `.ne`, `.is_in`) or by exact login (`.identity_eq(&identity)`); like TypeScript, they can't be ordered by.
- e172757: A gather read inside a serializable transaction now follows the transaction's staged rows to existing rows the snapshot's answer never listed: a staged row that links to an existing row (a new team under an existing one, or an existing team moved under another), and a staged change that makes an existing row a seed. The read returns those rows and what they reach, and the commit conflicts if they change before it.
- dff3208: Native sessions (Swift, Go, Rust `JazzSession`, C `jazz_session_call`) kept in memory no longer lose a device account's last writes when it links to the app's sign-in. `linkDeviceAccount` closes the device's client and opens one for the linked user, and in memory nothing kept the writes that client hadn't uploaded yet. It now first waits up to 10 seconds for them to reach the server. If they haven't, the link is refused (nothing is linked, the device account stays signed in with its writes) and can be tried again once they have synced. Writes made while the link request runs get the same wait afterwards; any still unsent then are lost with the device's client, and the session's snapshot says so (an `unsynced` error with how many) instead of nothing. A sign-in that links its guest by itself (`linkGuest`) waits the same 10 seconds but then links anyway, reporting any unsent writes as `unsynced`, so its user keeps the guest's account. Sessions with a persistent store were not affected.
- b64f9e7: Text merges on large notes no longer index every word of both versions before diffing them: only the part between their shared start and end is. Merge results are unchanged, byte for byte.
- d10ed4c: The server's text merges on large notes reuse how they cut recent versions of the note into words, instead of cutting each version again. Merge results are unchanged, byte for byte.
- c196480: Report failures of thin-client writes even when a previous wait for the write timed out or was cancelled.
- a9d1b58: `vercel()`: the handover driver settles any leftover handover fence before it starts another attempt, stops waiting for an earlier version's handover once that one has moved the core, and removes a new Sandbox whose creation timed out but went through anyway. The handover driver script now carries the licences of the code it bundles, and the docs say how long one request's token lets a handover retry, and where a `credentials` token goes.
- Updated dependencies [d2f8181]
- Updated dependencies [ffa0456]
- Updated dependencies [e62c875]
- Updated dependencies [e73ce77]
  - jazz-wasm@2.0.0-beta.11
  - jazz-rn@2.0.0-beta.11

## 2.0.0-beta.10

### Patch Changes

- b2d7d4a: A backend on serverless functions (Vercel, Lambda) no longer gives up a connection to its core because the function was frozen between requests. The 10 s handshake timeout and the heartbeat silence check now ignore time the process spent suspended: a timer that fires late waits for one more second awake, so the server's hello or heartbeat that arrived meanwhile is read first. A link that died while the function was frozen (a proxy or NAT dropped it without a close) is now replaced within about a second of the next request, instead of after 120 s of silence, during which queries failed with "Timed out waiting for query coverage" after 15 s. A timed-out connection now says which step it was stuck in (whether the socket ever opened) and for how long the process was suspended.
  - jazz-wasm@2.0.0-beta.10
  - jazz-rn@2.0.0-beta.10

## 2.0.0-beta.9

### Patch Changes

- a6a2775: Fix writes from one browser tab being rejected with "a write's base names another node's commit this store cannot resolve" when they update a row another tab of the same browser wrote shortly before. If the shared worker had already synced the other tab's write but this tab hadn't heard yet, the worker refused the new write, and every later write from that tab built on it failed too. Such writes now commit. Tables with `history: "latest"` (presence rows written by every tab) hit this most often.
- 2d0dcd2: `vercel()`: a function instance's first request now starts a due handover right away. A cold instance reaches the running core through a wake, which didn't trigger the handover, so it waited for a later check or the 30-second keepalive.
  - jazz-wasm@2.0.0-beta.9
  - jazz-rn@2.0.0-beta.9

## 2.0.0-beta.8

### Minor Changes

- e6beb33: Add `.after(lastRow)` to Jazz queries for cursor-based pagination. The next page starts just after the last row you saw. When rows have the same sort value, Jazz uses their IDs to decide which comes next.

  Upgrade servers and replicas before clients use `.after()`. Older versions reject the entire sync message if it contains a cursor query.

- b47bbab: Add `jazz.truncateHistory(table, ids)` to the backend: each listed row keeps its current version, and every version it superseded is deleted on the core, with the large values only those versions referenced. Use it for retention limits and redaction: update the row to blank what must go, then truncate its history. Reads at a past point before the truncation leave the row out, and a client's text or large-value edit made over a removed version is refused with reason `base_truncated`. Clients keep the history they already synced, and the removed versions may remain on disk until the store scrubs freed pages.

### Patch Changes

- 48e55e3: Keep a Node host alive when a client resets a sync socket that `jazz.attach()` is still holding or refusing (the 503 while the store opens or after `jazz.close()`): Node stops handling an upgrade socket's errors once it hands it over, so the reset raised an uncaught `read ECONNRESET` and crashed the process.
- 834b6c5: The authority decides a text merge from the row's versions between a write's base and the write, instead of reading the row's whole history.
- 5a8d2aa: A held key whose stored record only a newer client can open is no longer replaced by a key derived from a newer one when the store is opened. That record may mark the key as refused, so the key isn't used for writes, as before derived held keys. Keys below it are still recovered from the space's history.
- efb8976: Synced queries that join or correlate on a string or bytes value larger than about 64 KB now stay current. Before, the server read such a value as empty when it followed the rows a result depends on, so a client subscribed to such a join never got its joined rows, and the result went stale. Values up to 64 KB were never affected.
- 4492677: End-to-end encryption: `db.encryption.devices.completeRemovals()` no longer loses the outcomes of the requests it tried when a failure of the account ends the call afterwards. It still rejects with that failure's `EncryptionError` (same `code` and `message`); the error now also carries `outcomes`, the requests tried before it with their outcomes in the order tried, so a refused request among them is still seen. When no request was tried first, `outcomes` is unset. In Rust, `E2eeClient::complete_removal_requests` returns the new `ClientError::RemovalsIncomplete { outcomes, source }` in that case; the error is unchanged when no request was tried. For now the outcomes are TypeScript-only: a Rust app's `Encryption::call("completeRemovals", …)`, and the Swift, Kotlin and Go bindings, still fail with the failure's own `Error::Encryption` code and message, without them.
- 5e846a0: End-to-end encryption: `db.encryption.keys.deliver()` now says why a space's delivery pass failed. Its result gains `failures`, one `{ space: { scopeId, id }, reason }` per failed space, next to the `delivered` and `failed` counts, and each failure is also reported as `delivery-failed`, as failures of the passes Jazz runs itself are, unless that space's failure was already reported in this round of passes. Both give the reason as `"<code>: <message>"`; `delivery-failed` reasons from Jazz's own passes now carry the code too. The Kotlin, Go and Swift `KeyDeliveryResult` gain the same `failures`. Before, the call returned only the count and the reason was lost.
- 1a9f5d7: End-to-end encryption: a space whose members this client changed is now taken off the retry queue as soon as any delivery pass serves it (the app's `db.encryption.keys.deliver()`, a reconnect or the background pass), so no extra pass runs for it later. A delivery retry that failed offline now always waits 2 s, as documented, even after earlier failures online.
- 1ab45a1: End-to-end encryption: a member added by this client now gets the space's key even when the delivery pass that follows the change finds nothing to deliver yet or fails. Before, a member added in the transaction that creates the space (before the server accepted the space's root), or a pass that failed, left that member without the key for the rest of the session unless the app called `db.encryption.keys.deliver()` again, reconnected or restarted. The space now stays due until a pass over it succeeds with its root accepted, tried again after 2 s, doubling to 32 s; the sixth failed attempt in a row leaves it to those other moments. A failed attempt is still reported as `delivery-failed`.
- 3218117: Encrypted text merges in the bindings (still behind the `e2ee-text-merge` gate, off by default):

  - Every binding crate takes the gate: `jazz-wasm`, `jazz-app-support` and `jazz-ffi` (Swift, Kotlin and Go) gain an `e2ee-text-merge` feature, as `jazz-napi` has.
  - **Wire:** a link whose server `Hello` names no authority now keeps the features the carrier negotiated. NAPI and WASM `connectUpstream` take them, so an app with an encrypted text column no longer refuses that link for lacking `FEATURE_ENCRYPTED_TEXT_MERGE`.
  - **Metrics:** `mergeResolutionMetrics` reports how saving merged values is going on a device: unsaved merges and the oldest one's age, and merges saved by trigger. It is in TS (`db.encryption.mergeResolutionMetrics()`), Swift, Kotlin, Go (`MergeResolutionMetrics`) and Rust (`Encryption::merge_resolution_metrics`).
  - **TS types:** `EncryptionReport` names `merge-fallback`, `merge-mismatch` and `merge-resolution-refused`. A new `UnreadableCode` type lists `unreadableRows`' codes, `merge-pending` among them.
  - **Fix:** in Rust and the FFI, a text edit (`edit_text`, `editedFrom`) of an encrypted text cell whose merge inputs aren't held yet now fails `merge-pending` instead of "no such row".
  - **Fix:** `migrations create` for a `schema.ts` project that adds an encrypted text column leaves Jazz's system tables (`__e2ee_merge_resolutions`) out of the migration, as the Rust writer does, and its witnesses' `s.bytes().merge(...)` (the column as stored) now loads.

  Outside the gate:

  - The `connectUpstream` fallback (a server `Hello` that names no authority) now takes every feature the carrier negotiated (compression, scope views, serializable branch reads, affix predicates, ...), where it took none.
  - `migrations create` for a `schema.ts` app leaves Jazz's system tables out of every migration, as the Rust writer already did.
  - A migration witness may give a `bytes` column a text strategy only for the stored column of an encrypted text column, which its version declares encrypted; `generate` used to accept it on any `bytes` column. In `schema.ts`, Rust refuses it on a plain `bytes` column, as before.
  - New API: `mergeResolutionMetrics` in every language and the `UnreadableCode` type.

- a825776: Encrypted text merges (behind the `e2ee-text-merge` gate, off by default): a saved merge of a note larger than about 64 KB is now read whole. Before, it read as empty, so a device that had not worked out that merge itself treated it as unreadable, and its editor's next write could drop other writers' text for everyone. A saved merge that does not decrypt is never treated as unreadable any more: the device works the merge out from its inputs, fetching them if it lacks them (the row is `merge-pending` meanwhile), and reports `merge-resolution-unreadable`. Without the gate nothing changes.
- 195daf5: Encrypted text merges (behind the `e2ee-text-merge` gate, off by default): devices holding a space's keys now show each encrypted text cell's effective value, the one the same app without encryption shows. Where the server marked a write for merging, every read derives the three-way merge locally from the stored inputs with the column's pinned merge function, or takes a stored resolution. A row whose merge inputs this device doesn't hold yet is left out of an ordinary read and reported `merge-pending` while they are fetched (a `LocalOnly` read fetches nothing), and a strict read fails with the new reason `merge-pending`; neither ever returns a pending cell's value as sent. Text edits (`editedFrom`) of an encrypted text column merge over the effective value, and live reads asking for splices of one get them diffed between effective values. Received merge annotations are kept in the device's private store, so a device that restarts offline still reads what it read before. New reports: `merge-fallback` (a merge past the work budget) and `merge-mismatch` (a stored resolution that differs from the derivation, checked when `set_merge_mismatch_check` is on). Reads that wait (`Remote`, `WaitForRemote`, remote-settle subscriptions) wait, within their own bound, for the merge inputs they asked for, and keep what arrived in the device's private store, so they answer the merge and answer the same offline and after an offline restart. Without the gate nothing changes.
- e88f130: Behind the `e2ee-text-merge` gate, the authority decides merges on encrypted text columns exactly as on plaintext ones, from metadata alone, and records each "merge" as a mark row of `__e2ee_merge_resolutions`; the write is stored as sent.
- ef51aae: Behind the `e2ee-text-merge` gate, the authority accepts a resolution row of `__e2ee_merge_resolutions` only from a session that may update the target row, and refuses the rest in order (`authorization-denied`, `no-such-pending`, `already-resolved`, `stale-inputs`, `malformed`). Only Core inserts mark and copy rows, and merge rows are placed with their target row for sharding.
- cb6c33b: Encrypted text merges (behind the `e2ee-text-merge` gate, off by default): key holders now save merges as resolution rows, so readers stop deriving them. The writer saves its own merged write as soon as the write settles; a device holding the row in a live query saves a mark still unresolved after 2 s plus up to 2 s; a device writing the row saves the row's unresolved marks at once. One-shot reads never save, and each resolution is a commit of its own, never part of an app's transaction. A `merged` value is always freshly sealed under the newest key held, and a write whose stored value does not decrypt is saved as `unreadable`. Refusals are handled: `already-resolved` adopts the stored resolution, `stale-inputs` retries once, `authorization-denied` stops for that row, others are reported as `merge-resolution-refused`. `E2eeClient::merge_resolution_metrics` reports unresolved marks and their age, and resolutions by trigger, including how often the live-query fallback saved instead of the writer. Without the gate nothing changes.
- 1ffefc7: Encrypted text columns, schema side, behind the `e2ee-text-merge` cargo feature (off by default, so existing apps behave as before). With it on, an encrypted `string` column may take the `text`, `markdown` or `html` merge strategy: the strategy and merge-function version (`mergeFn`) sit on its stored `bytes` column, and the column's sealed type gains a `merge` key. `counter` and `g-set` stay refused, and so does an equality index on such a column. The first version that declares one gains Jazz's `__e2ee_merge_resolutions` system table, and every later version keeps it. The table is insert-only and closed to sessions until encrypted text merges ship. Columns may also pin a merge-function version, `mergeFn`; a schema whose columns pin none keeps its hash. Keep the gate off in releases until the feature ships: a build without it does not admit a catalogue in which a deployment already carries `__e2ee_merge_resolutions`, as with any system table it doesn't know.
- af6066f: Opening an encrypted space that has rotated many times is faster. A device used to store every key of a space in its private store, one sealed record per rotation. It now stores only the keys it can't work out again from a newer key, and recovers the earlier keys from the space's history when it opens the store. For a space rotated 1,000 times, a new member's first load drops from about 350 ms to 130 ms natively, and reopening from 150–230 ms to 70–100 ms. The stored format is unchanged. A client on an earlier release that opens the same store holds only the stored keys until it is online again.
- 7901e1f: The Inspector's `explain` now follows inherited clauses one level. For a clause like "the row projectId points to allows read", each row names the parent row it points to and that row's own verdict (whether the user may read it, and by which of the parent table's clauses): `rows[].via` and `inherited` in the answer, and a "↳ projects …: readable (owner = session.user)" line in the Inspector's **Explain why**. Parents in a table an agent token may not see are left out.
- 5c2853e: Local writes and reads are cheaper again. Since 2.0.0-beta.5, each local write moved its large internal state through every layer of the commit, and each read of a store that hadn't received a namespace yet ran an extra SQLite query. Writes now keep that state in one place, and the store remembers that it has no namespace yet. In instruction counts, a local update under a row policy costs about 19% less, and a two-query task detail read about 5% less. Nothing else changes.
- 8ac2ea2: A `vercel()` core's start-up line about its memory warning no longer reads like the warning itself. It now says `Memory warning armed: warns past 70% of 16384 MiB (11469 MiB)`, where it used to say `Memory warning: past 70% of 16384 MiB`. The warning proper still says the core "is running low on memory".
- 1fd6946: Open a fresh store much faster under an app with a long migration history, as a local-first page does on every load. A store that starts empty, like a browser page's in-memory store, now creates each table once with every column its migrations added, instead of altering it once per migration. Admitting a version no longer re-reads every earlier version's schema, and compiling a schema hashes it once instead of once per policy. On a synthetic app with 80 tables and 60 migrations, opening the WASM runtime's in-memory store from Node drops from 15.5 s (2.0.0-beta.7) to 2.2 s, and the page's long task in headless Chromium from 13.1 s to 1.9 s, on a slow 2-core machine.
- de74df8: Hash each schema version once when a store is opened along the app's migrations, instead of once per version the migration walk scans past. This is one part of the slow local-first open for apps with long migration histories. A local phase measured natively (`Db::open` of a fresh in-memory store, synthetic app with 80 tables and 60 migrations) drops from 9.3 s to 5.4 s.
- c292cae: The local-first client now picks one of two Wasm builds from your schema. An app without end-to-end encryption loads a smaller build, about 24% smaller gzipped. An app whose schema uses encryption loads the full build, as before. The page and its worker load the same build, and a store written under one build opens under the other.

  Your build output contains both `.wasm` files, but a browser fetches only one. If a service worker precaches every `.wasm`, cache only `jazz_wasm_plain_bg` (without encryption) or `jazz_wasm_bg` (with it). An app that sets `runtimeSources.wasmUrl`, `baseUrl`, `wasmSource`, `wasmModule` or `brokerWorkerUrl` keeps the full build.

- edb0ed6: Sync: a write's `wait({ tier: "global" })` in a browser tab (over its worker) or a React Native app (over its native relay) now resolves only once a read through that worker or relay sees the write. Before, the worker or relay could pass on the server's acceptance before it knew the position the write landed at, and a serializable read right after (such as an encrypted space's key delivery after the space's first write) could fail with "found a row not accepted at its cut". When the server's position reaches the worker after the acceptance, the Global wait now resolves with it, one message later.
- 4e42db2: A relay no longer stops serving everyone when one client's branch view needs a large value it hasn't fetched yet. Before, if a row on a draft branch arrived at the relay ahead of its base row's large-value chunks, the relay's tick failed partway through: clients later in that tick got nothing, and the rows written since the previous tick never reached them by their watches. Now only that row's masking waits for the chunks, and it goes out once they arrive; everyone else is served in the same tick. The same holds when a client opens a branch view over rows whose chunks haven't arrived. Any other failure while sending one client its updates now disconnects that client alone (it reconnects and resumes) instead of failing the whole tick.
- 239d1ba: Text-merging columns merge with their pinned merge-function version (`mergeFn`, default 1, so existing apps don't change). A write needing a merge by a version the server doesn't implement is rejected with reason `unsupported_merge_function` instead of being merged by another version, and a deploy refuses a column pinned to an unknown version. `jazz.app.json` takes an optional `defaultMergeFn`, which text columns take when a deploy introduces them; existing columns keep theirs.
- e2ce816: `jazz-text` versions its merge: `MERGE_FN` (1) and `merge(version, format, base, held, sent, budget)`, which refuses a version it doesn't implement with a typed `Unsupported` error. Version 1 is today's merge, byte for byte, and a frozen conformance corpus (`crates/jazz-text/fixtures/text_merge_vectors_v1.json`) pins it. Long, heavily edited values no longer recurse once per diff split, so they no longer overflow small stacks (WASM, iOS secondary threads).
- 7f65773: `vercel()`: the warm handover before Vercel's 24-hour session limit now runs inside the core's own Sandbox instead of in a web function, which Vercel can freeze between requests (the first real handover failed that way). A request that finds the session due only starts it, handing over its Vercel OIDC token; the Sandbox then runs one handover per session, retries a failed attempt with backoff until shortly before the limit, and falls back to the cold restart (logged) if none succeeds. The new Sandbox's session now lasts as long as the handover needs, errors say what Vercel's API or the new Sandbox answered (HTTP status and body), and functions of 2.0.0-beta.7 and beta.8 that are still running can't start a second handover alongside it. Each step is logged to `/data/handover.log` in the Sandbox. `rotateAfterMs` works as before.
- d212aa9: `vercel()`: a backend with no work no longer wakes its core. The backend's own link to the core used to reconnect, and so resume the core, whenever the core stopped, for as long as the function instance ran. That included the instances of a removed deployment, which kept a core running for minutes. Once Sandbox and Drive had been deleted, it also recreated both with an empty Drive. Now that link reconnects only while app work on `jazz.db` needs the core: a remote read, a live subscription, an open transaction, or a write not yet delivered. A reconnect nobody asked for never creates a core.
- e36570d: **Behaviour change for encrypted apps: reads that wait for the server now also wait for missing keys.** This covers a `Remote` read, a read with `firstLoadRemoteWaitMs`, and a subscription whose first result waits for the server.

  - **Before:** such a read answered as soon as the server did. A row whose space key the device didn't hold yet was left out and reported `key-pending`, and a one-shot read never got it.
  - **Now:** the device first fetches the key delivered to it, so the row is in the answer, or in the subscription's first result.
  - **Bounds:** a read with `firstLoadRemoteWaitMs` waits no longer than that. A `Remote` read waits for keys at most 15 s (`REMOTE_WAIT_LIMIT`).
  - **Several spaces:** if a read is missing keys in several spaces, they are fetched one after another, about one server round trip each, within the same bound. A first load across many spaces may come closer to its timeout.
  - **When a key doesn't arrive in time:** the row is still left out and reported as before, and the read answers at its bound.
  - **Offline and after a restart:** fetched keys stay stored on the device, so the same read answers the same.
  - **Unchanged:** `LocalOnly` reads, `LocalFirst` reads without a wait, and plain live subscriptions answer at once and add the row once its key arrives.

- Updated dependencies [3218117]
- Updated dependencies [c292cae]
  - jazz-wasm@2.0.0-beta.8
  - jazz-rn@2.0.0-beta.8

## 2.0.0-beta.7

### Patch Changes

- e7ca7d1: Applications can supply a `JazzProvider` to connect `createJazz` to their core and accept incoming WebSockets on their hosting platform.
- dfdeb0b: Stores keep their namespace, node codes and lazily created tables' existence in memory instead of reading them with a SQL statement on every query and write, which mostly helps Durable Objects, where each statement crosses into the host.
- c6cc54f: Encryption: opening the app no longer acquires the keys of, and delivers for, every space the device holds before the app's first reads. Deliveries already stored are not treated as new, a space a read is waiting for is served first, and the once-per-session pass over every held space runs in the background, one space at a time and behind the app's reads (under steady reads it still gets a short share every few seconds). A browser tab also picks up deliveries made while the app was closed. The first connection after the app opens is no longer treated as a reconnect.
- fd89b5b: **Breaking change.** Persistent Jazz cores require an explicit `blobs` destination for large values. On upgrade, select the destination your core already uses.

  - **Native SQLite.** Use `sqlite({ path, blobs: files() })` to keep existing blobs in `<path>/blobs`.
  - **Vercel Sandbox.** Set `blobs` on `vercel({ ... })`. If you relied on automatic selection, use `vercelBlob()` for a connected Vercel Blob store or `"sqlite"` if the Sandbox kept blobs in its database.
  - **Cloudflare Durable Objects.** Pass `{ blobs: … }` as the second argument to `jazzWorker(make, options)`. For a separately deployed core, replace the direct `JazzCore` re-export in the core Worker with `export const JazzCore = createJazzCore({ blobs: … })`. Use `blobs: (env) => r2(env.JAZZ_BLOBS)` for an existing R2 binding or `blobs: "sqlite"` for inline storage.

  All three cores support `"sqlite"`, `s3(...)` for S3-compatible buckets, and `vercelBlob(...)`. Native SQLite and Vercel Sandbox also support `files()` on persistent disk. Cloudflare supports `r2(...)` for direct bucket access.

- 78abb73: Faster policy-checked reads: when a query filters a column by equality (for example `where({ organizationId })`), its read policy uses the filter's value for that column, so a check like "the viewer is a member of this organization" runs once per query instead of once per row. Results are unchanged. Ordering by a key that already ends with `id` no longer adds a second `id` tie-break.
- 3e2fc93: Native clients and the server now use reqwest 0.13. They trust the same certificate authorities as before: native clients trust the operating system's roots that parse beside the webpki roots, and still open when the OS store is empty, missing or holds nothing usable; the server trusts the webpki roots. A Rust program that also depends on a crate turning on reqwest 0.12's native-roots feature (such as rivetkit) no longer changes which roots Jazz's clients trust or makes them fail to build.
- 1a99d69: Servers reuse the view a pinned session reads and writes through instead of rebuilding it (a whole schema clone) on every thin request, cutting fixed CPU per query and write.
- 0893cfc: Add `rivet()` to host the Jazz core in a Rivet actor. Rows live in the actor’s SQLite database. Set the required `blobs` option to `"sqlite"`, `s3()`, or `vercelBlob()` to choose where large values live.
- e1f0cc3: Serializable transactions are now first-committer-wins against the row a write was made over, not only against the transaction's snapshot. Before, a client that still held an old copy of a row it no longer watched could commit a serializable `update`, `upsert` or `delete` over that copy after another writer's edit. The other writer's edit was then silently overwritten (plain columns) or merged (text-merge columns).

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

- fe348a5: A tick after writes that hold no large values no longer opens a large-value reclaim transaction: one probe statement says whether there is anything to reclaim.
- 2a1965e: Preparing a query, and the identity checks on writes, no longer rehash the whole schema to get its version id; they use the one kept when the schema was built.
- be2294d: `vercel()`: a busy core now hands over to a fresh, warm Sandbox before Vercel's 24-hour session limit, instead of restarting cold. The new Sandbox copies the store while the core keeps serving; writes pause for a few seconds at the switch (2.5–4 s in our tests, up to about 7 s for an older deployment following it), and nothing acknowledged is lost. Set `rotateAfterMs` to change when (20 hours by default), or `0` to turn it off. Deployments of earlier versions (one you roll back to, say) keep working: the core's first Sandbox forwards them to the Sandbox that serves it now.
- c0c372f: `vercel()` warns when a core is running low on memory. Each core now counts the rows its live subscriptions hold, and estimates their size, at little cost. When the store's memory plus those rows pass 70% of the core's memory, the core logs a warning naming the app, the core and both numbers. Its memory is the cgroup limit, or 2 GB per vCPU when there is none. The function's log repeats the warning, within 5 minutes while the app is in use (the backend asks the core every 5 minutes, so it arrives even when all traffic is over sockets) and at most every 10 minutes, with what to do: more `vcpus` (`vercel sandbox config vcpus`, then a stop), fewer or narrower subscriptions, or self-hosting. Nothing is resized.
- Updated dependencies [3e2fc93]
  - jazz-rn@2.0.0-beta.7
  - jazz-wasm@2.0.0-beta.7

## 2.0.0-beta.6

### Minor Changes

- b64d9e7: Append variants to an encrypted enum as part of a migration that creates a new schema version. If appending variants is your only change, `jazz-tools migrations create` and `jazz-tools generate` refuse it. Add a change that creates a new version, such as adding an index, then run `jazz-tools migrations create` again.

  Jazz keeps the original sealed type so existing values remain readable. When you use `jazz-tools print-ts` to turn an app file into TypeScript, the printer writes all current variants into `schema.ts` and preserves the original sealed type in an accompanying `.encryption.json` file.

- 7df4575: **Breaking for Swift and Kotlin custom private stores.** Implement `loadAll` to return the documents in one incarnation-checked snapshot. Jazz uses this callback at startup. Go stores can opt in with `LoadAll`. Jazz continues to authenticate each record and preserve its saved revision.
- b64d9e7: Use aggregates such as `count()` on tables with encrypted columns. Aggregate arguments, grouping and filters can use plaintext columns. Queries that use encrypted columns in any of those places are refused. `count()` includes matching rows even while this device is waiting for keys to open their encrypted values.
- e7698ca: Add `db.encryption.members.add`, `list`, and `remove` with typed space tables, and `tx.encryption.members.add` for transactions. A signed-in client adds the creator to a new space in the same transaction. Set `addCreatorAsMember: false` on the insert or in the client's `encryption` options to opt out.

  The first space insert with automatic membership on a thin browser client loads the local-first encryption runtime. Either opt-out keeps plaintext space inserts on the thin client.

  Adding a member is idempotent: adding an account that's already a member of the space, yourself included, returns its existing member row and writes nothing. So an app that still adds the creator after creating the space lists it once. The check reads the client's local data: a client that hasn't synced an existing membership yet adds a second row, and so can two concurrent adds of the same account (in `Promise.all`, in or out of a transaction). `remove` deletes every row. Direct inserts into `__e2ee_members` don't check this. Because the check reads first, `db.encryption.members.add` returns a `MemberWrite`: await it for the row, or call `.wait({ tier })` as on an insert's result. `tx.encryption.members.add` returns a promise of the row.

### Patch Changes

- c7b2ad0: Core: three new permission-policy nodes, for Jazz's upcoming end-to-end encryption tables. `InheritsFrom` inherits a policy from the row named by a (table identity, row ID) pair. `table_id('T')` is a table's catalogue identity, and an identity a store doesn't know yet grants nothing. `InsertedByThisTransaction` holds only for a row the checking transaction itself freshly inserts. A deploy refuses an `InheritsFrom` that reaches another `InheritsFrom`, or one reached from a read policy. Existing apps behave as before, and a permission bundle that doesn't use the new nodes keeps its ID; the only cost is that a transaction now records the rows it freshly inserts.
- daba0d2: `applyDiffs` and `editedFrom` now work in branch views on React Native and in the thin client too. The thin client uses them only with a server that negotiates the new `FEATURE_THIN_VIEW_PARTIAL_UPDATES` wire feature. Against an older server, such as one running beta.0, the edit throws an explicit error and everything else keeps working. Older thin clients are unaffected. On React Native the edit needs a native build of the same version; an older native build throws instead of writing to the root.
- 08788ca: Support `applyDiffs` and `editedFrom` in branch views. An edit of a row a draft inherits applies to the base's value (a frozen base's value at its cut) and copies the row into the draft. Fix a text-merge data loss: when two writers made the first edit of the same inherited row in a draft at once, the authority kept only the later write. Their edits now merge, as counter and set columns already did.
- 607c929: Device accounts founded under the app id their backend states: Rust API changes.

  **Breaking changes**

  - **`jazz` (`jazz-core`) `tools::websocket_prelude_auth::AuthConfig`:** gains a public field, `local_first_founding: Option<String>`. Struct literals that name every field without `..Default::default()` need it.
  - **`jazz-server` `portable::guest::admit_guest`:** takes the stated founding (`stated_founding: Option<&str>`) after the stated audience.
  - **`jazz-server` `portable::admission::GuestVerifier`:** takes 4 arguments, the founding among them.

  The other Rust changes are additions: `identity::verify_client_runtime_author_founded_until_at`, `binding_host::verify_self_signed_founded`, `Binding::admit_founded_device_account_session`, and a trailing optional `founding` on the napi and wasm self-signed opens, `acceptSubscriberWithSelfSignedProof` and `admitLocalFirstSession`.

- 75372e4: Browser device accounts work on apps that encrypt, and browsers share encrypted spaces with the app's Node and native clients. A browser now learns its app's id from its backend (`createJazz`, when its core supports it) and founds new device accounts under it, states that namespace beside its proof for the backend to vouch for, and uses it as its end-to-end encryption domain and private-store scope. Device accounts founded before keep their endpoint namespace and their account ids; browser storage stays on the endpoint scope. On its first run offline, an app that encrypts waits to reach its backend once before it founds its device account; a plain app founds under the endpoint and keeps it. When the server refuses an account's credential (other than an expired or missing one, which the session renews), `db.encryption.ready()` now fails at once with the server's reason instead of after its timeout.

  Restoring a device key a browser doesn't keep (`restoreDeviceAccount(key)`) asks the backend where that key's account was founded and opens that account. A core downgraded to a release before this one refuses device accounts that browsers founded under the app id until it is upgraded again.
  In a browser, restoring a key the device doesn't keep now needs the backend: offline it rejects with `device_account_restore_needs_backend`.

- fb8f500: A store whose commit seq row (`commit_seq.v1`) can't be trusted now fails to open with an error that names the fix. That happens when the row holds a value that isn't a seq, or a trigger under the row's names has SQL this build didn't write. Deleting that row, or dropping that trigger, is safe: the next open recovers the seq by scanning, and the next write records it again.
- 20bcbf4: Compatibility: a Durable Object core now creates the account registry's tables when it starts, for every app, plain apps included. Before, they were created on the first use of the accounts route. These are new tables in the object's SQL; no existing table or stored encoding changes.
- e69c622: End-to-end encryption: API changes to the bindings and Rust crates.

  **Breaking changes**

  - **Node (napi) `openMemoryKeyless`:** takes `proof: { token, claimedAuthor, appId }` (`openMemoryKeyless(schema, config, bindings, appId, environment, proof?)`); a session proof must name its app.
  - **Node (napi) `EncryptionRuntime` and `KeylessProof`:** removed; an encrypted open builds its runtime itself.
  - **Node (napi) `NapiDb.takeStoreRequests` and `NapiDb.replyStore`:** removed.
  - **Browser (wasm) `openBrowserKeyless`:** `openBrowserKeyless(…, token?, claimedAuthor?)` is now `openBrowserKeyless(…, proof?)` with `proof: { token, claimedAuthor, appId }`.
  - **Browser (wasm) `WasmDb.takeStoreRequests` and `WasmDb.replyStore`:** removed.
  - **Kotlin `openWithStore`:** takes a typed `PrivateStore` instead of a `(String) -> StoreReply` callback.
  - **Kotlin `StoreReply`:** removed.
  - **Kotlin `devices()`:** throws when the runtime answers with something other than an array.
  - **UniFFI exports `table_identity`, `encryption_ready`, `encryption_state` and `encryption_reports`, and their C `jazz_call` methods:** removed.
  - **`jazz-ffi` `JazzError::Encryption { code, reason, io }`:** a new variant, so an exhaustive match on `JazzError` (Rust `match`, Kotlin `when`, Swift `switch`) needs a case for it. It is added after every existing variant, so earlier variants keep their UniFFI indexes; a host speaking contract 1 gets it as `Refused`, or as `Io` when `io` is set.
  - **Swift `deviceId()`, `answer()` and `recoveryCreate()`:** throw instead of returning `""`.
  - **`jazz-core` `JazzError::KeyRefusal { refusal, original }`:** a new variant for a write refused because its space's key is pending, which no longer matches `Write`/`WriteRejected` directly; `into_original()` gives the original error.
  - **`jazz-core` `UnsupportedPolicy` and `SchemaConversionError::unsupported_policy()`:** removed.
  - **`jazz-core` schema diagnostics:** the path of a refused `exists` condition is now `…Exists.condition`.
  - **`jazz-e2ee` `content::repair`, `StreamValueReader`, `StreamResealer`, `EqualityValueBuf`, `EqualityItems`, `encrypt_stream_value`, `recovery_material_check` and `HpkeKeyPair::generate`:** removed.
  - **`jazz-e2ee` `RefusalCode::{DeviceIdentityConflict, ApprovalClosed, SpacePending}` and `RecoveryFailure::{Cancelled, MaterialUnusable}`:** removed.
  - **`jazz-e2ee` `EqualityValue`:** no longer has a lifetime or `Copy`.
  - **`jazz-e2ee` successor records:** their fields moved into `.columns`.
  - **`jazz-e2ee-client` `E2eeClient::{read, write, prepare_space, create_space, deliver_space, set_member_change_wait}`:** removed.
  - **`jazz-e2ee-client` `E2eeClient::take_reports`:** only with the `testing` feature, as a test observation; hosts use `on_report` and `flush_reports`.
  - **`jazz-e2ee-client` `SpaceCreation`, `CELL_TYPE_ENCODING` and `host::runtime::{Options, build}`:** removed.
  - **`jazz-app-support` `with_key_wait`:** takes the client first (`with_key_wait(&client, || …)`), whose closing ends its wait.
  - **`jazz-core` `EncryptionRuntime::begin_streaming_upload`:** takes a second argument, `ended`, the future of the client's closing; a wait for the space's key ends with it (`JazzError::ChannelClosed`).
  - **Rust `jazz::db::DbConfig` and `jazz::db::InsertOptions` (released in 2.0.0-beta.5):** each gains a public field, `add_creator_as_member` (`bool` on `DbConfig`, `false` from `DbConfig::new`; `Option<bool>` on `InsertOptions`). Neither struct is `#[non_exhaustive]`, so code that builds one with a struct literal naming every field no longer compiles. Add the field, or use `DbConfig::new` / `..InsertOptions::default()`.
  - **Rust `JazzClient` reads inside a transaction (released in 2.0.0-beta.5):** they now read at the tier they ask for. In beta.5 every transaction read was local-first, whatever its tier. A failed `ReadTier::Remote` read in a transaction now returns `JazzError::QueryFailed`, which carries the database error and its code, instead of `JazzError::Query` with the message only. Other tiers still return `JazzError::Query`.

  **Other changes**

  - Removing a space member from Rust, Swift, Kotlin or Go (`remove_member`, `removeMember`, `RemoveMember`) commits a serializable transaction even when it finds no membership to delete, so that the authority confirms the read. That sends a serializable commit with reads and no writes. Compatibility with released servers: the shape isn't new on the wire. The commit's types (`WireKind`, `WireRead`) and the protocol crate are unchanged since 2.0.0-beta.5, and an empty list of ops encodes like any other. Servers have validated read-only serializable commits since 2.0.0-alpha.60: an unchanged read commits, and a stale one fails `transaction_conflict` (`a_read_only_serializable_commit_validates_its_reads` in `crates/jazz/tests/serializable_sync.rs`, in every release since). Member removal is the only API that sends one, and it needs an encryption-capable server, which no release before this one is. Servers from alpha.59 and earlier speak wire v3 and refuse the connection at the handshake.
  - Closing an app ends the waits for encryption: a write waiting for its space's key and `encryption().ready(…)` in Rust fail `Stopped` (`closed` through `jazz-ffi`: `waitUntilReady` in Swift, Kotlin and Go), and TypeScript's `db.encryption.ready()` rejects with code `closed`, instead of holding the close until their deadline.
  - Closing an app also ends an encrypted streaming upload waiting for its space's key (Rust fails `ChannelClosed`, `closed` through `jazz-ffi`) and a TypeScript write waiting for its space's key (it rejects with an `EncryptionError` of code `closed`).
  - A C host's private store callback may call `"close"` on its own handle: it closes without waiting, as the callback runs on the client's thread, and the client stops once the callback returns (see `jazz_ffi.h`). It used to deadlock.
  - That close from inside the store callback can't wait for writes, so it ignores a `timeoutMs`: when it then loses writes (memory storage, unsent), it fails `unsynced` with `pending` (`Unsynced { pending }` through UniFFI; `io` without contract 2) instead of answering null, as a close that waited would at its timeout.
  - An encryption call cut short by its handle's close (`jazz-ffi`'s `encryptionCall`, and Swift's, Kotlin's and Go's encryption operations) reports `closed`, not `io` (the private store's "the app is closed").
  - A write waiting for a key retries on the error's structured `reason` and `space` fields, not its message text. The internal `retryAfterKey` helper changed shape, and its module no longer exports `KEY_WAIT_MS`.
  - A retyped encrypted column is refused naming both types as `jazz.app.json` writes them, the sealed one first.

- 3674709: An app's files can now declare which columns are end-to-end encrypted. A table's `encryption` entry in `jazz.app.json` names its space (the column holding the space row's ID, or `id` for a table whose rows are their own spaces), its space table (`scope`) and its encrypted columns, and each `history` version carries its own. A schema that declares encryption gains Jazz's system tables for spaces, members, device requests, device keys and account identities and roots, and Jazz derives their permissions itself: an app can't write policies for them, and its own policies may only test the members table with `exists`. The deploy checks the declarations and refuses what could lose or expose data: a space table whose read rule doesn't come from the members table, system tables that don't match the declarations, and a migration that changes an encrypted column's type, space table or space column, judged against the declarations each version was first deployed with. It also warns about a space table's update rule that is broader than it looks, and about an encrypted table that is readable more or less widely than its space row. A server running without a store keeps no declarations, so it refuses an app with Jazz's system tables. An encrypted column may declare a plaintext default (public, since the server stores it), which a migration adding a required encrypted column must give; an existing plain column can't become encrypted (copy the data into a new encrypted table instead); equality is declared when a table is created, can't be dropped while its token column stays, and is allowed on the types the equality format encodes: scalars, enums, JSON (matched by its exact text) and arrays of them. Until encryption ships in clients, every client open (`createJazz`'s backend session, `Jazz::open`, the FFI and the bindings) refuses an app whose files declare it.
- 19e443f: The device account secret now crosses into the native (napi), wasm and React Native relay builds in its stored text form, `jazz-auth-v1:` followed by 43 unpadded base64url characters, instead of as 64 hexadecimal characters. This covers the encryption runtime's constructors, relay account admission and the automatic recovery with the account secret. The stored form is unchanged: secrets are kept as `jazz-auth-v1:` text, and the hexadecimal form was only ever passed between the JavaScript package and its build, never stored, so there is nothing to migrate. Recovery with a 24-word phrase or a recovery key (`automatic: false`) still passes 64 hexadecimal characters.

  The JavaScript package and its native or wasm build must come from the same Jazz version. When they don't, the napi and wasm builds now say so: given 64 hexadecimal characters, the runtime's constructor names the `jazz-auth-v1:` format it expects and the likely version mismatch, and the JavaScript package explains an older build's refusal of the text form as a version mismatch too, from the runtime's readiness and from the automatic recovery (`EncryptionError` code `secret-format-mismatch`). On React Native, relay account admission refuses a secret in the other format, in either direction, with the generic `invalid_command` status, as it does any request it cannot read.

- 8d83ea0: An app that declares encryption can now deploy to the Durable Object host. Its deploy reads the whole deploy body, keeps each schema version's encryption declarations in the same `e2ee_declarations` host table as the native server (in the same transaction as the catalogue change), and installs the account registry's founders view over the object's own SQL, so every account rule applies as on the native server. Apps without encryption deploy as before.
- 49070e8: Rust, Swift, Kotlin and Go apps can now open an app that declares end-to-end encryption. An end user's device supplies its private store (where it keeps its keys; Jazz ships none): `Config::encryption` in `jazz-app-support` (feature `e2ee-client`), `Config.encryption` in Swift, `JazzConfig.encryption` in Kotlin and `Config.Encryption` in Go, each with an `encryption` handle for the account, its devices, recovery and keys. An account the app signs in itself recovers a new device with a 24-word phrase (`recoveryCreate`, `recoveryRegister`, `recoveryRestore`); a device account recovers from its own account key. A Rust backend (or backend client) opens an encrypted app too, holding no keys and writing no encrypted column. `jazz-ffi` takes the store as a callback (`JazzHandle.open_with_store`, `jazz_open_encrypted`); the native relay behind React Native opens an encrypted app in Rust (the JavaScript side is not wired yet). A client with no private store is still refused, naming the option.
- 0a9b005: End-to-end encryption: registering a recovery root (an app account's recovery phrase or passkey, or a device account's secret at its first start) now also writes a post-quantum commitment for the root, in the new public `__e2ee_commitments` system table: an SLH-DSA-SHA2-128s public key derived from the recovery secret, signed by the root. Users see no new step, since the secret is already in hand at registration. Nothing reads or checks commitments yet, so behaviour is otherwise unchanged; a later release will use them to verify accounts after a break of today's signatures. The table is added to version 1 of the encryption system tables, which has not been released. The exported recovery-material fallback, which had no implementation, is removed from the protocol spec.
- 67fa7e5: List encrypted space members with `db.encryption.members.where` and remove an account with `db.encryption.members.remove`. Removal returns the number of visible member rows deleted once the authority accepts the transaction. Call `db.encryption.keys.rotate` to rotate the space key immediately afterwards.
- 5f8b797: Deploy and codegen errors that tell you to copy data into a new encrypted table now link to the Encryption Limits docs page, since the separate guide for encrypting existing data has been removed.
- 507cf83: Declare end-to-end encryption in `schema.ts`. `.encrypted()` seals a column on the device (`.encrypted({ equality: true })` also lets rows be found by its exact value), a table's third argument names its space (`s.table(columns, relations, { space: "project" })`, or `{ space: "id" }` for a table whose rows are their own spaces), and `isMember(table, id)` in the permissions writes the members rule a space table's read rule must be. `jazz-tools generate` writes the same `jazz.app.json` as the hand-written declaration: the column stored as `bytes`, its equality token column, and the table's `encryption` entry with the plaintext type. It refuses, naming the table, a space that isn't `"id"` or a relation over one `uuid` column, encrypted columns without a space, and a merge strategy on an encrypted column. `jazz-tools migrations create` keeps a version's encryption declarations beside its snapshot, in `migrations/snapshots/<snapshot>.encryption.json`, so later versions of an encrypted app generate with their history; it and `generate` refuse a change to an encrypted column's plaintext type (a conversion, not supported yet), including one that stores the same bytes. A new encrypted column on an existing table that is optional or declares a default needs no step: the migration fills the rows stored before it with the empty ciphertext, which they read as never written (null, or the default). A required one without a default is refused by `migrations create` and `generate`: sealing a value for those rows needs their spaces' keys. Apps without encryption generate the same files as before, and write no such file.
- 293ff66: Add native helpers to add, list, and remove encrypted space members in Rust, Swift, Kotlin, and Go. Rust can also stage an admission in a transaction.
- 512812f: A Node `createJazzClient` that names no `appId` (as in the docs' Node example) learns the app's id from its backend, as browsers do: its device accounts are founded under it and it encrypts under it, so it shares encrypted spaces with the app's browsers and its other clients. A client that names `appId` keeps it.
- 8e90c0b: A bare Node script that opens an encrypted app with `createJazzClient` (or signs in with `refresh()`) no longer exits with code 13 ("unsettled top-level await") while the encryption runtime loads or makes its device. The runtime's store wake now holds Node's event loop while the runtime waits for the private store to answer, and releases it once idle, so a script still exits on its own.
- 131e72e: **Breaking:** the experimental `jazz-tools/e2ee`, `jazz-tools/e2ee/browser` and `jazz-tools/e2ee/native` crypto entry points are removed ahead of end-to-end encryption's Rust implementation, which every binding will share. They were published in jazz-tools 2.0.0-alpha.60 through alpha.66 but never documented or supported. `jazz-napi` drops the libsodium functions behind them (`e2eeSodium*`, `E2eeSodiumStream`) and its `libsodium-sys-stable` dependency, and `libsodium` and `libsodium-wrappers` are no longer development dependencies of jazz-tools.
- 6dc3b1e: React Native and Expo device accounts work on apps that encrypt, and share encrypted spaces with the app's Node and browser clients. Like a browser, an RN or Expo app with no `scope` now learns its app's id from its backend (`createJazz`, when its core supports it), keeps it in its account store, and founds new device accounts under it. Native admission checks the account against that id, the native sync connection states it beside the account's token for the backend to vouch for, and it is the account's end-to-end encryption domain. The founding route takes no credential, so it answers in bearer and cookie modes alike. Device accounts founded before keep their endpoint namespace and their account ids, and on-device storage stays on the endpoint scope. On its first run offline, an app that encrypts waits to reach its backend once before it founds its device account. When the server refuses the account's credential (any refusal but an expired or missing one), `db.encryption.ready()` on React Native and Expo now fails at once with the server's reason, as in a browser, instead of after its timeout: the native relay wakes the app when its upstream refuses the credential. A user the app's backend signs in on React Native or Expo encrypts under the app id its backend named, as in a browser. A device key restored on an RN or Expo device (`restoreDeviceAccount(key)`) opens the account it was founded as, as in a browser: its backend says where, and offline it rejects with `device_account_restore_needs_backend`, as in a browser.

  The native relay ABI is now 8 (`2.0.0-beta.5` shipped ABI 6). A `jazz-tools` bundle running over a native build of another Jazz version, such as a beta.5 binary under an over-the-air update, now fails at startup with a typed `NativeRelayVersionMismatchError` (exported from `jazz-tools/react-native` and `jazz-tools/expo`) that names both ABIs, rather than a generic refusal. Rebuild the native app with matching `jazz-tools` and `jazz-rn` versions.

- e2d201c: Breaking change for Rust users: building the published Jazz crates now requires Rust 1.100 or later, up from Rust 1.93. Prebuilt npm binaries require no local Rust toolchain.
- 4363a99: The Rust backend's Jazz endpoint (`jazz-app-support`, feature `unstable-endpoint`) admits browsers' device accounts, as `createJazz` does: an app's browser guests behind a Rust backend found their accounts under the app's id, work on apps that encrypt, and share encrypted spaces with the app's Node and native clients.

  - `GET <base>/apps/<id>/accounts/founding` names the app id once the core reports `localFirstFounding` (`GET /apps/<id>/backend/features`). It answers `{}` for a core that founds under the endpoint only, and 503 while the core can't be asked. A yes is kept for good, a no for five minutes.
  - A device key's proof `POST`ed as the founding route's plain-text body gets where that key's account was founded, so a browser restoring the key opens that account: `founded` is `"app"`, `"endpoint"` (this endpoint's own URLs only) or `null`. A `GET`, a `POST` without a valid proof, or a body declared or found longer than 4096 bytes gets only `{ appId }`. Every founding answer carries `Access-Control-Allow-Origin: *`, so a page on another origin can read it without a preflight.
  - A device-account proof signed for the endpoint's URL is admitted. The endpoint vouches for it as `local_first_audience`, and for the browser's `auth.local_first_founding` once it checks that names this app and that the core supports it. While that support is unknown, the socket closes with 1013 for the client to retry.
  - `backend-link` takes an endpoint URL as the `audience`, for browser accounts founded under their endpoint.
  - New: `Endpoint::public_url`, the URL browsers reach the endpoint at (TS `publicUrl`). Without it, the request's `Host` (and a same-host `Origin`) names the endpoint. A caller reaching the backend directly can forge that `Host`, so production backends should set it.

  - A browser's or device's thin-client transactions (`jazz-tools/thin`) commit through the Rust endpoint. The backend's client for the session now names the device's account, and states the vouched audience and founding to the core, as `createJazz` does.

  **Breaking changes**

  - **`jazz` (`jazz-core`) `tools::websocket_prelude_auth::AuthConfig`:** gains a public field, `local_first_audience: Option<String>`. Struct literals that name every field without `..Default::default()` need it. With `backend_secret` and `jwt_token`, the native transport states it, and `local_first_founding`, as the prelude's top-level `local_first_audience` and `local_first_founding`.
  - **`AuthConfig` serialization:** `local_first_founding` and `local_first_audience` are no longer serialised when `None`, so the native prelude matches `websocket_prelude_v1.json` again.

- 5500524: A server that admits a new schema version now ends its sync sessions with a retryable "reconnect later" instead of restating every live subscription in place. Clients reconnect and resume, so they're sent only what changed. A session pinned to a permissions bundle also resumes when the deploy re-pins it to a new bundle: the server works out what the old bundle showed it and sends the difference, so rows that both bundles show aren't sent again. Thin sessions keep the in-place restatement, as before.
- ec8e682: Sync a membership check's supporting rows by the reader too: a read policy's `EXISTS` with `column = session.user` (or `session.identity.subject` / `.issuer`) now ships and watches only the reader's own matching row, not every member's, so first loads no longer grow with the number of members.
- 58d0532: Docs: how an end-to-end encrypted app behaves in the browser before the local-first client has loaded (operations on encrypted columns wait up to 30 seconds and start the load; writes made meanwhile are kept in memory and run in order; a transaction callback may run twice), and that a device protects only the history of other accounts it has seen. The `client` and `encryption` options describe this, and the `localFirst` option no longer says that only the local-first client has `db.transaction`.
- 65784cf: Fix `applyDiffs` and `editedFrom` inside thin-client transactions: they failed at commit with "large-value cell is not observed" (since at least beta.5). Document how concurrent writes behave on the thin client: text merges with `editedFrom`, and whole-value text and counter writes are last-writer-wins.
- bcf39e7: `vercel()` gives back a session's recycle when Vercel refuses to stop it, so the next waiter can stop it instead of every waiter waiting out its deadline.
- e5f897e: `vercel()` now explains why `@vercel/sandbox` 4.1.0 to 5.0.0 fail to load in a plain Node Vercel Function (one Vercel doesn't bundle): they `require()` an ES module through `@vercel/drives`, which Vercel's Node runtime doesn't allow. The error says to install `@vercel/sandbox@4.0.0`; Next.js apps bundle the package and aren't affected.
- Updated dependencies [6dc3b1e]
  - jazz-rn@2.0.0-beta.6
  - jazz-wasm@2.0.0-beta.6

## 2.0.0-beta.5

### Patch Changes

- 292c963: Opening a store no longer scans every history table to find where its commit seq resumes. The seq lives in one `_jazz_meta` row (`commit_seq.v1`), kept current by SQLite triggers in the same transaction as every write that takes a seq. Older cores writing to the same store keep it current too. An existing store is scanned as before until its first write records the row. From then on, an open reads only the row. A large store on network storage (a Vercel Sandbox Drive) opens without reading its whole history.
- 906b7f0: `vercel()` no longer stops a core's session while the core is still opening its store. A large store can take tens of seconds to open, and Vercel's router answers "not listening" all that time, which the store used to read as a router glitch after 12 s, so every waiter stopped each new session before it could listen. A session is now recycled only when a check inside the Sandbox finds its core listening while the router still can't reach it, and at most once per session across all function instances. A wake that runs out of time while the core opens says so. The core's launcher logs every stop signal with how long after its launch it arrived.
  - jazz-wasm@2.0.0-beta.5
  - jazz-rn@2.0.0-beta.5

## 2.0.0-beta.4

### Patch Changes

- a898ebb: A Vercel Function using `jazz-tools/backend` fits Vercel's 250 MB limit again: `jazz-napi` no longer bundles every platform's binary; npm installs only yours. If it's missing (optional dependencies omitted, or `node_modules` created on another platform), the error names the `@garden-co/jazz-napi-<platform>` package to install.
  - jazz-wasm@2.0.0-beta.4
  - jazz-rn@2.0.0-beta.4

## 2.0.0-beta.3

### Patch Changes

- 96254bb: Cloudflare: run your backend and its Jazz core in one Worker with `jazzWorker` (from the new `jazz-tools/cloudflare`), two Durable Object bindings and no secrets. `durableObjects({ binding: env.JAZZ })` no longer needs `secret`: without `JAZZ_CORE_SECRET`, the core makes its own secret on its first start and hands it to the backend over Workers RPC, which only code holding the binding can call. A Worker that sets `JAZZ_CORE_SECRET` keeps using it. The Cloudflare docs page now shows the one-Worker setup.
- 7d3da7d: A large schema default (a `string` or `bytes` default above the inline threshold) no longer travels whole inside every commit that creates a row. The client sends the default's chunks ahead of the commit, as it does for a large value the app writes, and the commit names it by reference. Upserts that create a row now push the chunks their filled-in cells need.
- 58b25a9: A backend never follows a redirect from a remote core. A core reached through `remote()` or a `durableObjects()` URL that answers a request with a 3xx now fails with a `CoreRedirectError` naming the configured URL and where the core pointed, instead of a bare "answered with a redirect" (`durableObjects()` reported its `GET /app` redirect as "did not answer as a Jazz Durable Object core"). Configure the store with the core's final URL. Every request the backend's network transport sends uses `redirect: "manual"`, so no caller can forward the backend credential to another origin by following one.
- Updated dependencies [96254bb]
  - jazz-wasm@2.0.0-beta.3
  - jazz-rn@2.0.0-beta.3

## 2.0.0-beta.2

### Patch Changes

- 2a5d4fd: Jazz's underlying SQLite API is now async, which enables running Jazz on top of databases that expose an async API. Managed hosts can build Jazz without bundled SQLite by disabling default features.
- 575189c: **Native clients (`jazz-app-support`, `jazz-ffi`): a user signed in with the app's bearer opens their persistent store offline.** Each successful bearer sign-in records the bearer JWT's `iss`/`sub` and the account the server named in `<dataDir>/bearer-accounts.json`. When the app's endpoint can't be reached at open (no HTTP answer: connecting fails, the connection drops, or the request times out), a JWT bearer that signed in on this device before opens that account's store, with reads and local writes working.

  Until the server has signed the bearer in again as the same account, the client makes no request and uploads nothing as that user. `reconnect` and `disconnect` don't change this: they take effect once it is verified. The session keeps trying to sign in, with a backoff, while the server can't be reached or answers anything other than a sign-in or a no (a `5xx`, `429`, `404`, a redirect, or a page that isn't a sign-in, such as a captive portal's). If the server names another account, or says no to the bearer (`401`, `403`), the client stops and the session reads signed out. Writes made offline stay in that account's local store, and upload the next time that account signs in on this device. While it waits, the session reads signed in as the remembered user.

  An opaque bearer, a user who never signed in on this device, a deleted store, and a server that answers at open (`4xx`/`5xx`) still fail the open, now with a message saying that opening offline needs an earlier sign-in on this device.

- 54d3e71: Closing the Rust client and the native bindings no longer waits for a host name lookup still in progress, which no timeout bounds (an unresponsive DNS server could hold up close for as long as the system resolver takes). The store is let go of all the same, so it reopens at once.
- c4b067e: Closing the Rust client and the native bindings no longer waits for calls that wait on the server.

  - **Rust (behaviour change):** `Jazz::shutdown` fails calls waiting on the server or network (`wait_for_sync`, a global tier, remote reads, `for_user`, `link`, `refresh`) with `Error::Stopped` at once, and `Jazz::close(timeout)` when its write drain ends. Before, each could hold it up for 30 seconds. Local work already started still finishes. Their writes may still apply, and a refusal of one whose wait was interrupted is still reported as a mutation error.
  - **Rust:** `JazzSession::close` doesn't wait for a sign-in or refresh under way, which fails with `Error::Stopped` and installs no client; close waits up to 2 seconds for an interrupted open to let go of its store. A closed session's `Jazz` reports `Error::Stopped`, not `Error::Replaced`, which is now only for a session that goes on.
  - Closing still has no hard time limit (work under way, the store closing), so don't close on a UI thread. The C ABI waits for a running token callback; Swift's and Kotlin's token providers aren't waited for and may outlive it.
  - **C ABI (additive):** `jazz_call(h, "close", {"timeoutMs"?})` and `jazz_session_call(s, "close", {})` close without freeing and may run beside any other call, so a host can end the calls in flight, wait for them, and then free. Freeing also waits for a token callback that closed the handle from inside.
  - **Swift, Kotlin and Go bindings:** `shutdown` on a `for_user` or session handle ends that handle's waiting calls, and closing a session reports `closed`, not `replaced`.

- 6efba23: **Fix (Go, experimental):** a cancelled context no longer leaves anything open. A `Tx` cancelled while it begins, or ended by `runtime.Goexit` (`t.Fatal`), rolls back. A streaming upload cancelled while it begins, or before its reader is done, is aborted. A cancelled `Open` or `OpenSession` stops asking the token provider and returns once the app it was opening is closed again, so its store is free for the next open. A cancelled `SignOut` or `DeleteClientStorage` frees the app once it has closed, and a cancelled `Session.DB` returns at once.
- 3589976: Go: `DB.Close`, `DB.Shutdown` and `Session.Close` no longer hang while a call waits for an unreachable server. That call fails with `jazz.ErrClosed` (what it sent may still apply), `Shutdown` keeps to its context's deadline plus up to 2 seconds to end sync, and calls made while closing fail at once. Closing cancels the token provider's context and waits for the provider to return; a provider may call `Close` itself. `Close` now returns what failed as it closed, having closed all the same.
- b011c33: jazz-ffi (Go, Swift, Kotlin, C) rolls back open transactions and aborts uploads whenever their client stops: signing out, a session's sign-out or change of user, and `deleteClientStorage`, which used to abort no uploads.
- 9abd8c6: **Kotlin:** cancelling a coroutine, or `withTimeout`, now ends a wait on the server at once: `waitForSync`, a write at `WriteTier.Global` and a read at `ReadTier.Remote` no longer wait until the server answers or the app closes. A write that was already saved locally throws `JazzException.StillQueued` (new), with the cancellation as its cause: don't retry it, it may still sync, and a later refusal reaches `mutationErrors`.
- e5371f2: **Behaviour change (Kotlin):** a call whose coroutine is cancelled before it starts does nothing: `watch` and `subscribe` no longer subscribe from a cancelled collector (every other call already threw first). A `transaction` whose caller is cancelled before its commit starts now rolls back and throws the cancellation, even if the block returned normally; a commit that has started stands.
- 9ef3464: jazz-kotlin: `close()` returns at once, so it's safe on Android's main thread and at the end of `use {}`. The app is closed from then on: new calls throw `JazzException.Closed`, subscriptions end and a bearer provider isn't asked again, while the native core finishes shutting down in the background. The new `closeAndWait()` waits for that and throws what it threw. Opening the same `dataDir` again, or `deleteClientStorage` on another app of it, waits for that teardown by itself.
- e3791e5: **Breaking (Kotlin, Maven users):** jazz-kotlin is now one Kotlin Multiplatform library with JVM and Android targets. On Maven Central, `tools.jazz:jazz-kotlin` now holds only Gradle module metadata, and the JVM jar moved to `tools.jazz:jazz-kotlin-jvm`. With Gradle nothing changes: `implementation("tools.jazz:jazz-kotlin:<version>")` picks `jazz-kotlin-jvm` on the JVM and `tools.jazz:jazz-kotlin-android` (the same coordinates as before) on Android. Maven builds and other builds that don't read module metadata must depend on `tools.jazz:jazz-kotlin-jvm` instead. The jar and AAR attached to GitHub releases keep their names (`jazz-kotlin-<version>.jar`, `jazz-kotlin-android-<version>.aar`) and contents.
- 1bb853e: `migrations create` now handles a third schema version ([jazz#6296](https://github.com/garden-co/jazz/issues/6296)). Before, once the app already shipped two versions, editing `tables` again made the earlier migration (written without `to`) target the edited schema, and the command refused with "the migration does not produce the columns". When it moves the previous version into `history`, it now names that version as the `to` of every migration that had none.
- e3261fa: Per-call cancellation and timeouts for the Rust client and the native bindings (contract 2, additive).

  - **Rust (behaviour change):** dropping a call's future (as `tokio::time::timeout` does), a `JazzSession` operation's included, now ends its waits on the server on the client's thread, not only the caller's wait. What it wrote may still apply, and a refusal of it is still reported to `mutation_errors()` and to the next `wait_for_sync()`. A `CallControl` (`CallControl::new(timeout)`, `cancel()`) and `Jazz::controlled(control)` cut calls short explicitly: they fail `Error::Interrupted`, or `Error::StillQueued` when the call committed a write locally. A call made once its control has ended does nothing. `JazzSession::controlled(control)` does the same for the session's operations (refresh, sign-in, link, sign-out, retry): cut short, they fail `Error::Interrupted`, and the snapshot reports the failure for `retry`.
  - **UniFFI (Swift, Kotlin):** `CallControl(timeoutMs)` with `cancel()`, and `JazzHandle.controlled(control)`, a view on the same app whose calls obey it, and `Session.controlled(control)` for the session's operations. A call it cuts short fails `JazzError.Interrupted { interruption: "cancelled" | "timeout", queued }`.
  - **C ABI:** `jazz_call(h, "callBegin", {"timeoutMs"?}) -> {"call"}`, then `"call"` in any call's args, `"cancel" {call}` and `"callEnd" {call}`, on a handle (`jazz_call`) and on a session (`jazz_session_call`). A call that is cut short fails with kind `"interrupted"`, carrying `"reason"` and `"queued"`.
  - Rollbacks and upload aborts ignore controls, so a binding can always clean up after a cancel.
  - Only calls made with a control can fail with `interrupted`, so older hosts see nothing new.

- 1489266: Rust: a call whose caller stops waiting (its future dropped, as `tokio::time::timeout` drops it) loses no bookkeeping.

  - A durable write (`jazz.durable(tier)`: insert, update, delete, upsert, restore, transactions, `OpenTransaction::commit`, streaming writes) whose caller stopped waiting may still apply, and a refusal of it is still reported: to `mutation_errors()` and to the next `wait_for_sync()`, as a plain write's refusal is. Before, it was reported nowhere.
  - Once begun, `Jazz::close(timeout)` and `Jazz::delete_client_storage()` run to their end even if their caller goes away: the client stops and lets go of its store, and the store is deleted. Before, an abandoned close left the client running and its store held.

- 4b0c8a6: Rust, Swift, Kotlin and Go clients trust the CAs the OS trusts for HTTPS requests too (sign-in, linking, `for_user`, the HTTP stream fallback and a backend's requests to its server), as their WebSocket already did, so they work behind a private or corporate CA. The public roots built in are still trusted, also when the OS store is empty or unreadable. The OS store is read once per process: a CA installed later needs a restart. On Android and iOS, CAs installed on the device are still not trusted.
- bc725ca: **Sessions.** With `linkDeviceAccountOnSignUp: false`, `refresh()` after your own sign-in now signs a user who has no Jazz account yet in to an account of their own, as documented, and the device account stays on the device. `signOut()` now counts on the device as soon as it starts: when it can't finish because writes can't upload yet, it still rejects and the tab stays signed in so you can call it again, but a reload opens no one, and the next sign-in gets its own account. The account's key and unsynced writes stay on the device and upload when it signs in again.
- 0a42174: Jazz for Swift: cancelling the calling task now ends a wait on the server at once, as in TypeScript and Kotlin. `waitForSync`, a write or transaction commit at `.global`, and a read at `.remote` no longer wait until the server answers or the app closes. A write already saved locally throws `JazzError.stillQueued` (new): don't retry it, it may still sync, and a later refusal reaches `mutationErrors`. A task cancelled before a call starts does nothing, and a transaction cancelled before its commit rolls back. `JazzError` gains the `stillQueued` case, so code switching over every case needs it.
- a9618b9: **Swift: leaving a watch stream no longer deadlocks.** Ending iteration of `JazzSession.snapshots`, `clients`, `Client.session`, `syncChanges` or `mutationErrors` while jazz-ffi was delivering a state into that stream could hang both threads: the stream's termination waited for the delivery, and the delivery waited for the termination. The watch is now cancelled off the terminating thread. This hung `JazzSession.clients` intermittently when the user changed.
- 250e05c: `vercel()`: a backend read made while the core wakes no longer fails with "the server did not answer the connection within 10 s" when the wake takes longer than 10 s. The 10 s handshake timeout now starts only once the connection to the core is actually made, and it pauses while a connection that never opened waits for another wake. The wake keeps its own 60 s deadline and its own error. The timeout still applies in full to a core that accepts the connection and never answers, and to every other transport, as before (#6294).
- 052a2ff: `vercel()`: a backend now logs one line each time it wakes its core, saying how long the wake took and what it did, e.g. `jazz: vercel(): core jazz-prj-production woke in 8412 ms (resumed)`. A core that was already answering logs nothing. Slow wakes can now be read from a deployment's function logs.
  - jazz-wasm@2.0.0-beta.2
  - jazz-rn@2.0.0-beta.2

## 2.0.0-beta.1

### Patch Changes

- be7e23e: Rust on Android: `DeviceKey::load_or_create(path)` creates the key. Until now it failed there with `Permission denied`, because Android denies apps the hard link it used. It now renames the key into place under a lock, so callers creating it at once still get one key. This leaves an empty `.<file name>.lock` beside the key. Other platforms are unchanged.
- 1a7e215: Native sessions on Android: restoring or creating a device account takes the lock a first launch creates `device.key` under, so a first launch in another process can't replace the key just kept. A process frozen while holding that lock fails the other's operation after 5 seconds, leaving the kept key, instead of stalling it and `close`. Other platforms are unchanged.
- f08489f: Persistent storage works on Android in `jazz-kotlin-android`. Until now every `Jazz.open` with `Storage.Persistent` failed there with `IO error: try_lock_shared() not supported` (alpha.66 to beta.0): Rust's standard library has no file locks on Android, so the store's lock now calls `flock` itself there.
- 8826a71: Kotlin `upsert` takes an optional `tier`, like `insert` and `update`: with `WriteTier.Global` it returns once the sync server accepted the write. jazz-ffi gains `upsert_at` (the C ABI's `upsert` already took `"tier"`; it is documented now), and an upsert at a tier returns the row as written, so an accepted write is no longer reported as refused when someone deletes or hides the row before the server's answer arrives.
- 8e76cdf: A handle acting for a user (`for_user`) no longer reaches the backend client's session. Signing out on one used to sign out the backend client, which then stopped renewing its token for every user. In Rust, `sign_out` on such a handle fails with `Error::Unsupported` and `session()` is `None`. Through jazz-ffi (Go, Swift, Kotlin, C), reading or watching the session, `refresh`, `link` and `signOut` fail with kind `notSupported`. Call them on the handle `for_user` was called on.
- 9e365d9: **Fix (Go, experimental):** `FileStore` no longer loses a device account's key. An empty or blank key file, or a link to a missing one, is now an error from `Open` and is left as it is, where it was replaced by a new account's key; delete the file to start as a new account. Saves replace the file whole, so a crash can't leave it empty and its directory must be writable; saving an empty key is refused. Openers racing to create the account all act as the one that was kept (on file systems with hard links).
- b42ddcb: **Rust, Swift and Go: opening a device session no longer replaces the device account's kept key.** Affected: 2.0.0-alpha.66 to 2.0.0-beta.0. `JazzSession::open` with `Initial::Device`, and jazz-ffi sessions with `"initial": "device"` (Go's, and Swift's `JazzSession`, which starts that way without a bearer), wrote a new account's key over `device.key` when the kept account couldn't be opened for a config error (a plain-http server URL, for example) or its key file didn't parse or couldn't be read. The app went on as a new guest, without the original account and its unsynced writes. Kotlin has no session API and isn't affected: its apps keep the key themselves.

  - A new account is made only when no key is kept (no key file). Any other failure leaves the file as it is and is the snapshot's `error`, with status `error`: fix the cause and `retry`, or open again.
  - Sessions opened at once on a first launch keep one key, where the file system has hard links.
  - `create_device_account` still replaces a kept key, readable or not, but only once the new account signed in. `retry` after a failed create is for the same new account, rather than making another.

  Upgrading doesn't undo an earlier replacement. The replaced key itself can't be recovered unless it was exported or backed up (`restore_device_account` then brings the account back). The account's local store isn't deleted: it stays in `<dir>/<account id>/`, unsynced writes included, so don't delete that directory. An account that was linked to a signed-in user opens again when that user signs in. For another, the app's operator may be able to link it to a signed-in user.

- 4d96030: Kotlin: a call cancelled while it starts no longer leaks what it was starting. A `Jazz.open` cancelled while it opens closes that app (it used to keep the store open, so a later `deleteClientStorage()` was refused until the process ended), a `transaction` cancelled while it begins rolls back, a streaming write cancelled while it begins aborts its upload, and a `mutationErrors` collection cancelled while it starts stops watching. The KDoc now says when cancelling a transaction or a streaming write doesn't undo it.
- 6598e04: **Breaking (Kotlin, experimental):** from beta.1, `jazz-kotlin` and `jazz-kotlin-android` aren't published to Maven Central. Until they're in a Maven repository of our own, install the jar or AAR from the GitHub release, check it against `SHA256SUMS-languages`, and declare `kotlinx-serialization-json` 1.9.0, `kotlinx-coroutines-core` 1.10.2 and JNA 5.17.0 (`@aar` on Android) yourself: see [Upgrading from beta.0 to beta.1](https://jazz.tools/docs/operating/backups-and-upgrades#upgrading-from-beta0-to-beta1). Versions already on Maven Central stay there.
- a3edd8d: Kotlin: the `jazz-kotlin` sources jar holds sources only (it used to pack every platform's native library, about 54 MB a release); `Jazz.session` can't be cast to a `MutableStateFlow`; and a `deleteClientStorage()` that fails after the app has stopped ends its watches, with the session reading `SignedOut`. `signOut()` and `close()` do the same when they throw, and still rethrow. A delete refused because another app of the same process holds the store still leaves the app open.
- 88817f0: **Behaviour change (Rust, Swift, Kotlin, Go, C):** one app at a time can have a persistent store open. Opening a `dataDir` that another app has open, in the same process or another, now fails with `StoreHeld` (`refused` in the bindings). Two apps on one store never worked: writes failed with "database is locked", a client's sync stopped until it was reopened, and both could mint the same transaction id. Share the one handle, or give each app its own directory. An open that follows a close, sign-out or last drop in the same process waits up to 5 seconds for it. A failed open and every `shutdown` now return with the store released, and `deleteClientStorage` keeps the store locked until it is gone.
- 8fc147e: A session follows its client signing out by itself (Rust's `JazzSession` and, through jazz-ffi, Go, Swift and C). When the app's bearer named no one at a renewal or refresh, the client stopped but the session stayed `ready`, and signing the same user in again kept the stopped client. Now the session reads `signed-out` with a new `clientEpoch`, its old handles fail `replaced`, and `refresh` opens a working client for the same user.
- 5027d31: A handle from a session (`JazzSession::jazz()`, jazz-ffi's `session.jazz()`, Go's `Session` DB) refuses `sign_out` and `link` (`Error::Unsupported`, kind `notSupported`) and stays open. They used to sign out or change the client's user behind the session's back, leaving the session `ready` on a client that no longer worked. Use the session's `sign_out` and `link_device_account`.
- 746c97a: Each end user of a persistent store directory now has a store of their own: Rust (`Storage::Dir`), Swift, Kotlin, Go and C (`dataDir`). Before, every user of one directory shared one store, so a user who signed in after another saw that user's data, and the earlier user's unsent writes were uploaded under the next user's identity.

  - **Where:** an end user's store, and a scoped backend client's, is now in `<dir>/<account id>/`, as `JazzSession` already kept them. An app without a user, the app's backend and trusted backend clients keep theirs in the directory itself.
  - **Upgrading: sync first.** A store an earlier version kept in the directory itself is left as it is, never read or deleted. A signed-in user who upgrades opens a new store and gets their synced data from the server, but writes that store hadn't uploaded stay behind in the old one. Before upgrading, wait for sync (`wait_for_sync`, `waitForSync`), or accept that those writes are lost. The old store's files can be deleted afterwards.
  - **An app without a user** refuses a store in its directory that a signed-in user wrote (`Error::Refused`, kind `refused`): open it as that user, or delete it. One with only its own writes opens as before.
  - **Fixed:** a user who signed in on a directory another user had used could have their own writes refused ("commit names a node another identity writes as"), because the two shared one client id.

- 2a36b6e: Jazz for Swift: `transaction` and `serializableTransaction` can be called from main-actor code, such as a SwiftUI view or view model. Their closures run on the caller's actor; in Swift 6 these calls used to fail to compile ("sending value of non-Sendable type … risks causing data races").
- 52ba46e: `vercel()` on a beta release candidate (`2.0.0-beta.N-rc.M`), or on a candidate numbered `N.K-rc.M`, downloads its core from that candidate's GitHub release. It used to look on npm, where release candidates aren't published.
  - jazz-wasm@2.0.0-beta.1
  - jazz-rn@2.0.0-beta.1

## 2.0.0-beta.0

### Minor Changes

- 66d14ae: **Breaking:** the throwing stubs for the auth APIs alpha.61 removed are gone, as planned: they were kept for one release so a bundler named the right replacement. Importing one of these names now fails at build time ("not exported") instead of throwing `JAZZ_API_REMOVED` when called: `useJazzAuth`, `useJazzSessionOwner`, `useAccountState`, `createAccountState`, `createJazzSessionState`, `accountState`, `createAccountManager`, `AccountManager`, `createDb`, `createJazzApp`, `exportLocalFirstSecret`, `useLocalFirstAuth`, `createUseLocalFirstAuth`, `LocalFirstAuth`, `BrowserAuthSecretStore`, `ExpoAuthSecretStore`, `expoAuthSecretStore`, `JazzSessionProvider`, `JazzSvelteProvider` and `acceptLocalFirstAuth` (backend). What replaced each is listed in [Upgrading from alpha.60](https://jazz.tools/docs/operating/backups-and-upgrades#upgrading-from-alpha60).

  Errors and docs that named the account manager's `loginWithBackend` or `linkWithBackend` now name the session's `refresh()` and `linkDeviceAccount()`.

### Patch Changes

- 1263401: **Breaking:** the alpha.64 schema, permissions and migrations DSL names, kept since alpha.65 as stubs that threw `JAZZ_API_REMOVED`, are no longer exported. Importing one is now a bundler/TypeScript "not exported" error, and `jazz-tools/permissions` is no longer a package subpath. To convert an alpha.64 or alpha.65 app, run `npx jazz-tools@2.0.0-alpha.70 upgrade` before moving to beta.0 (see [Upgrading from alpha.70 to beta.0](https://jazz.tools/docs/operating/backups-and-upgrades#upgrading-from-alpha70-to-beta0)).

  | Removed                                                                                                                                   | Use instead                                                                                                                                             |
  | ----------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
  | `defineApp`, `schema.defineApp`                                                                                                           | `s.defineSchema({ … })` in `schema.ts`; runtime code imports `app` from `./jazz.generated`                                                              |
  | `defineSliceableApp`, `schema.defineSliceableApp`                                                                                         | none: slicing is gone; use `s.defineSchema({ … })`                                                                                                      |
  | root `defineSchema`                                                                                                                       | `s.defineSchema` (`import { schema as s } from "jazz-tools"`)                                                                                           |
  | root `table`                                                                                                                              | `s.table(columns, relations)`                                                                                                                           |
  | `definePermissions`, `schema.definePermissions`, `jazz-tools/permissions` (`definePermissions`, `anyOf`, `allOf`, `createSessionContext`) | the defined schema's own `definePermissions`, `anyOf`, `allOf`, `session` (`const { definePermissions } = schema`), compiled to `jazz.permissions.json` |
  | root `anyOf`, `allOf`                                                                                                                     | the defined schema's own `anyOf` / `allOf`                                                                                                              |
  | root `defineMigration`, `renameTableFrom`                                                                                                 | `m.defineMigration`, `m.renameTableFrom` (`import { migration as m } from "jazz-tools"`)                                                                |
  | `schemaToWasm`                                                                                                                            | none: `jazz.generated.ts` embeds the compiled schema                                                                                                    |
  | `schema` / `migration` from `jazz-tools/react-native`                                                                                     | none: author `schema.ts` against `jazz-tools`; runtime code imports `./jazz.generated`                                                                  |

- 776ef11: **Breaking:** the alpha.68 rename aliases are removed. Use the names they pointed to:

  | Removed                                          | Use instead                                           |
  | ------------------------------------------------ | ----------------------------------------------------- |
  | `db.getLocalFirstIdentityProof(options)`         | `db.getDeviceAccountProof(options)` (same options)    |
  | type `LocalFirstGuest` from `jazz-tools/backend` | type `DeviceAccountsAnswer` from `jazz-tools/backend` |

- 8ebb505: **Breaking (Rust):** the deprecated `local_first` aliases from alpha.68 are removed. Use the `device_account` names instead:

  - `jazz_types::identity::LOCAL_FIRST_ISSUER` → `DEVICE_ACCOUNT_ISSUER`
  - `AuthorSubject::LOCAL_FIRST_ISSUER` → `AuthorSubject::DEVICE_ACCOUNT_ISSUER`
  - `identity::sign_local_first_challenge` → `sign_device_account_challenge`
  - `identity::verify_local_first_challenge` → `verify_device_account_challenge`
  - `account_registry::local_first_account_id` → `device_account_id`
  - `Binding::admit_local_first_session` → `Binding::admit_device_account_session`
  - `Binding::admitted_local_first_accounts` (testing) → `Binding::admitted_device_accounts`
  - `jazz_server` `LOCAL_FIRST_JWT_ISSUER` → `DEVICE_ACCOUNT_JWT_ISSUER`
  - `jazz_server` `admit_local_first_jwt` → `admit_device_account_jwt`
  - `jazz_server` `LOCAL_FIRST_AUDIENCE_HEADER` → `DEVICE_ACCOUNT_AUDIENCE_HEADER`
  - `jazz_server` `local_first_audience` → `device_account_audience`
  - `jazz_server` `local_first_founding_app` → `device_account_founding_app`

  Only the Rust names change. The issuer `urn:jazz:local-first`, the `X-Jazz-Local-First-Audience` header, the `local_first_audience` prelude field, the HTTP error codes and the JS API are unchanged.

- 4f2344f: **Breaking:** the schema-summary endpoint `GET /apps/<appId>/schemas` no longer returns the `hashes` field, deprecated since alpha.54. Read the hashes from `schemas` instead (`schemas[].hash`, next to `schemas[].publishedAt`). `fetchSchemaHashes` still returns `hashes`, now taken from `schemas`. Against a server older than alpha.54, which sends only `hashes`, `fetchSchemaHashes` now returns no schemas. Scripts that call the endpoint directly and read `hashes` need to switch to `schemas`.
- ebfa3db: **Breaking:** `jazz-tools upgrade` and its alpha.65 → alpha.66 codemods are removed. `npx jazz-tools upgrade` now exits 1 with a pointer to the upgrade guide (https://jazz.tools/docs/operating/backups-and-upgrades#upgrading-from-alpha70-to-beta0); an app still on alpha.65 or older can run `npx jazz-tools@2.0.0-alpha.70 upgrade` first, then follow the guide. The `jazz-tools validate` → "renamed to `generate` in alpha.65" message is gone too: `validate` is now an unknown command. Errors that pointed at `npx jazz-tools upgrade` (an app with `jazz.app.json` but no `schema.ts`, an alpha.64 `schema.ts`, a `permissions.ts` without a `permissions` export) now name `npx jazz-tools@2.0.0-alpha.70 upgrade` and the guide.
- 2533bd7: **Breaking:** the permission-session hooks deprecated in alpha.66 are removed. `useSession()` (React, React Native, Expo, Vue, Solid) and Svelte's `getSession()` are no longer exported. Read the session's user from the session hook instead:

  | Removed                                    | Use instead                                              |
  | ------------------------------------------ | -------------------------------------------------------- |
  | React / React Native / Expo `useSession()` | `useJazzSession().user`                                  |
  | Vue `useSession()`                         | `useJazzSession().snapshot.value.user`                   |
  | Solid `useSession()`                       | `useJazzSession().snapshot().user`                       |
  | Svelte `getSession().current`              | `const session = getJazzSession()`, then `$session.user` |

  On the user, `session.user` is `user.accountId`; `identity` and `claims` keep their names; `session.authMode` is `user.kind` (`"backend"` or `"device"`), with `user === null` for an anonymous reader. The Svelte "used outside a provider" error now reads `getDb must be used within <JazzProvider> or <JazzSvelteClientProvider>`.
  - jazz-wasm@2.0.0-beta.0
  - jazz-rn@2.0.0-beta.0

## 2.0.0-alpha.70

### Patch Changes

- 9389dc4: Initialize a server database and publish its first schema deployment in one transaction on the real store. A rejected first deployment leaves existing tables unchanged and can be retried with a corrected schema; validation no longer opens a scratch SQLite database.
- 9e98f4e: **Native clients (Rust, Swift, Kotlin) open without waiting for the server, as the web client does.** Opening a client with a server used to wait for the first connection attempt: up to about 5 s, or up to about 20 s with the HTTP-stream fallback. Now it returns once the local store is open, local-first reads are served from it at once, and the link connects in the background. A refusal from the server now shows up the same way however fast it comes: as the link's status (`upstream_status`, `sync_status`) and `auth_refusals`. Before, a refusal within the handshake deadline failed the open and a slower one did not. Waits on the server (`wait_for_sync`, `GlobalServer` durability) now fail with a connection error once the link has stopped for good (stopped, or refused a credential that can't be renewed), instead of staying pending. A refusal a new token can fix still holds them until the token is updated. Checks this side makes itself still fail the open: a missing transport, a `backend_session` without `bundle`, and the backend sign-in.
- f393bab: Add `db.getPendingUploadRows(table)` and `db.onPendingUploadRowsChange(table, listener)`: the ids of a table's rows with a write the server has neither accepted nor refused yet, so an app can show "not sent yet" beside a row. In Node and React Native this includes writes recovered from local storage after a restart. `null` means the runtime cannot tell (no client yet, or a native build without the report), never "none pending".
- 7681047: Raise the minimum supported Node.js version from 22.12 to 22.18.
- 7ea5229: React Native: `db.getAuthState().error`, and the sync status's `link.authReason`, now clear when the sync server admits the app's connection again after refusing its credential, as they already did in the browser. Before, an earlier refusal's reason could linger after a reconnect.
- a1d7b75: Allow Jazz to share SQLite databases with unrelated application tables. Discover owned tables from the schema catalogue, reject object-name collisions, and continue refusing unsupported Jazz and legacy Groove storage formats without changing them. Initialize Jazz tables, indexes, triggers and the format stamp transactionally, so a rejected open leaves no new Jazz objects behind. Storage and wire encodings are unchanged.
- e761c96: A transaction staged at the server that inserts a row and then updates it is no longer refused by the update's permission check (`update.new` / WITH CHECK) when that check compares the row with its committed version. The row isn't committed yet, so its insert decides it, on the state the transaction leaves it in, as it already did when a local-first client committed and uploaded the same writes.
- c62735c: `vercel()`: a backend no longer stops the core Sandbox session it has just woken. When the core is stopped and waking it takes longer than the 10 s handshake timeout, the reconnects that give up while they wait no longer count as connections that "never reached the core". A wake that brings up a new session also starts that count afresh. Before, those reconnects counted against the session, so the first connection to the woken core that didn't open in time made the instance stop the session it had just woken and wake it again. With every warm instance doing the same, backends could keep failing long after the core was back, until a redeploy (#6028).
- Updated dependencies [f393bab]
- Updated dependencies [5376af3]
  - jazz-rn@2.0.0-alpha.70
  - jazz-wasm@2.0.0-alpha.70

## 2.0.0-alpha.69

### Patch Changes

- b4bb4b9: A Jazz core on a Cloudflare Durable Object can keep large values in R2. Bind an R2 bucket to the core's Worker as `JAZZ_BLOBS`, now the recommended setup: the bytes of large values then live in the bucket, under `jazz/<app id>/` (or `JAZZ_BLOBS_PREFIX`), and the object's SQLite keeps only their index. Every upload carries the chunk's SHA-256, so R2 rejects a corrupted one. A failed upload keeps the value in SQLite and is retried with backoff. The first core to use a prefix claims it, and any other core there is refused: its `/ready` answers 503 and names the owning app. A core that already holds large values in SQLite moves them to the bucket once the binding is added, and from then on refuses to start without the binding. Without the binding nothing changes. The `s3()` docs now say it reaches R2 only through R2's S3 API from a native server.
- Updated dependencies [b4bb4b9]
  - jazz-wasm@2.0.0-alpha.69
  - jazz-rn@2.0.0-alpha.69

## 2.0.0-alpha.68

### Minor Changes

- e59525e: Subscriptions now have a bounded backlog. If a subscriber falls more than 10000 changed rows behind (the default), its undelivered changes are replaced by one update of the current result, so its memory no longer grows without limit. A subscriber that keeps up is never affected, even by one large write such as a bulk import.
  - **TypeScript:** the update has `reason: "backlog"` in `onUpdate`'s second argument. Set the limit with `subscriptionBacklogRows` in the client config, or per query with `backlogRows`. It must be at least 1 and cannot be turned off. React Native ignores `subscriptionBacklogRows` for now; per-query `backlogRows` still applies there.
  - **Rust:** `Db::set_subscription_backlog_limit` and `ReadOpts::with_backlog_rows` set the limit. The `jazz::tools` and `jazz-app` subscription streams now hold at most 16 items; past that, the backlog waits in the core.
  - **Breaking changes in public Rust types:**
    - `SubscriptionEvent::Delta` has a new `coalesced` field, so exhaustive matches on it need `..` or the field.
    - `OrderedRowDelta`, `jazz_app::Delta` and `ReadOpts` have new fields (`coalesced`, `coalesced` and `backlog_rows`), so code that builds them with struct literals needs to set them or use `..Default::default()`.

### Patch Changes

- d6bd761: `allowedTo.*` inside an `exists` (its conditions, a `.hop`, a relation's `.where` or a relation query) is now refused up front instead of by the engine at load: TypeScript rejects it, `definePermissions` throws "`allowedTo.read(…)` inside `exists` is not supported yet: repeat the other table's read rule there instead (e.g. share it as a helper function)" at the `allowedTo` call, and `jazz.permissions.json`'s reader refuses it naming the rule (`tables.profiles.read`) and pointing at the `allowedTo`. `not allowedTo.*` (directly or through `anyOf` / `allOf` / `not`), which the engine refused too, is refused the same way with "`not allowedTo.read(…)` is not supported yet". A policy the engine refuses when the schema compiles is now reported at its own rule (`jazz.permissions.json: tables.profiles.read: …`, and its line in schema.ts) rather than at a table an `exists` in it reads (`$.members.policies…`); the engine's own error paths for a condition inside an `exists`, a reverse inheritance's source policy (`InheritsReferencing`) and an expanded forward inheritance's parent policy (`Inherits`) now name the table whose policy holds the `exists` or the inheritance, instead of the table the refused condition is on.
- 000fe04: **Query core: text prefix and suffix predicates.** `Predicate::StartsWith`/`EndsWith` (and `RelationPredicate::StartsWith`/`EndsWith`) match text bytewise on UTF-8, case-sensitive, NULL never matching. On a non-text column the query is refused. They are appended to both predicate enums, so every existing query keeps its bytes. They are not supported in permission policies: a policy built through the Rust API that uses one is refused when the schema compiles.

  A new optional wire feature, `FEATURE_TEXT_AFFIX_PREDICATES` (`1 << 13`), negotiates them in the `Hello`; the protocol version stays 6. Browser (wasm) clients advertise it. Over a link without it (an older server, which could not decode them and would drop the link), a read using them is refused with "not supported yet by this server", and a serializable commit whose reads use them gets a rejected fate. Neither is sent. The native relay's host-carried upstream does not report its features yet, so it refuses them too. The TypeScript query API does not expose them yet.

- 1aeee68: `createJazz` runs in a Cloudflare Worker (experimental): under the `workerd` condition, `jazz-tools/backend` runs on jazz-wasm instead of jazz-napi. `jazzBackend(...)` makes a Durable Object class that runs your `createJazz` and your own routes, `routeToJazzBackend` forwards a Worker's requests to it, and `durableObjects({ binding: env.JAZZ, secret })` reaches a `JazzCore` Durable Object in the same Worker. See "Run your backend in the Worker too" on the Cloudflare Durable Objects page.

  Backend requests to a core (`remote()`, `vercel()`, `durableObjects()`) refuse a redirect with `the Jazz core at <url> answered with a redirect` instead of fetch's own error: they use `redirect: "manual"` now, since Cloudflare Workers don't support `"error"`. They still never follow one.

- 2a4dcd7: **Breaking:** a device account's auth mode is now `"device-account"` (was `"local-first"`), everywhere it shows: `session.authMode` in policies, `Session.authMode`, `getAuthState().authMode` and `session.authMode`, `useAuthState().authMode`, and `createPolicyTestApp().as({ authMode })`. TypeScript flags comparisons with `"local-first"`; plain-JS code such as `authMode !== "local-first"` stops matching without an error, so search your app for it.

  A permissions file or `schema.ts` rule that compares `session.authMode` with `"local-first"` is now refused with an error naming `"device-account"`. Without the error, `session.authMode != 'local-first'` would start letting device accounts in. Replace `'local-first'` with `'device-account'` and redeploy. A rule that was published before you upgrade and still has `"local-first"` fails closed. Every query its policy guards then fails for every user, signed-in users included, until you redeploy.

  **Jazz Cloud:** upgrade your app's core (`apps upgrade`) and redeploy your backend with this version together. While they run different versions, `eq(session.authMode, …)` and `ne(session.authMode, …)` mean different things on each side: with a newer backend and an older core, `ne(session.authMode, 'device-account')` lets guests in. To stay correct during a staggered upgrade, test the issuer instead, which both versions read the same way: `eq(session.identity.issuer, 'urn:jazz:local-first')`.

  `AccountAuthError` codes are renamed: `local_first_account_required` is now `device_account_required`, `local_first_recovery_unavailable` is now `device_account_recovery_unavailable`, and `local_first_restore_unavailable` is now `device_account_restore_unavailable`. Code that matches `error.code` against the old strings stops matching without an error.

  Device-account JWTs (issuer `urn:jazz:local-first`) and local storage stay as they were, so devices keep their data.

- f60996d: **Device account names.** `db.getDeviceAccountProof()` is the new name of `db.getLocalFirstIdentityProof()`, and `DeviceAccountsAnswer` (from `jazz-tools/backend`, what `acceptDeviceAccounts` returns) the new name of `LocalFirstGuest`. The old names still work and are deprecated. `jazz-tools apps auth set` takes `--allow-device-accounts`; `--allow-local-first-auth` still works. Error messages, warnings and CLI output say "device account" where they said "local-first guest", "local-first secret" or "local-first auth".
- 94e3149: **Breaking (Rust):** the device-account (formerly "local-first auth") APIs use `device_account` names: `AuthAdmissionConfig.allow_device_accounts`, `AdmissionSource::DeviceAccountJwt`, `admit_device_account_jwt`, `sign_device_account_challenge` / `verify_device_account_challenge`, `device_account_audience` / `device_account_founding_app`, `Binding::admit_device_account_session`, `device_account_id`, `AccountCommand::FoundDeviceAccount`, and the `DEVICE_ACCOUNT_ISSUER`, `DEVICE_ACCOUNT_JWT_ISSUER` and `DEVICE_ACCOUNT_AUDIENCE_HEADER` constants. The old function and constant names stay as deprecated aliases for one release; the renamed field and enum variants have none. Wire formats, signed values, HTTP error codes and the JS API are unchanged.
- 74e2eec: Releases no longer ship the alpha.59 exporter and importer. To move a self-hosted alpha.59 server's data, use `jazz-alpha59-alpha60-export-<platform>` and `jazz-alpha59-alpha60-import-<platform>` from the [v2.0.0-alpha.65 release](https://github.com/garden-co/jazz/releases/tag/v2.0.0-alpha.65), then upgrade from alpha.65 as usual. The `jazz-tools alpha59-alpha60` subcommand of the native CLI and the `jazz-alpha59-alpha60-dump` crate are gone. `jazz-tools migrate-alpha59` now points to the alpha.65 assets.
- 0be1045: Set `lifecycle: "hibernate"` on `durableObjects()` to let an idle Jazz core sleep while Cloudflare keeps its WebSockets open. Live subscriptions resume on wake.
- a4f1a2e: New entry, `jazz-tools/durable-object` (workerd only): the Worker side of the `durableObjects()` store. Export `JazzCore` from your Worker and forward requests with `routeJazzRequest`; the bindings are `JAZZ` (a SQLite-backed Durable Object namespace of class `JazzCore`) and `JAZZ_CORE_SECRET`. The Worker's one object is the app: it keeps the app's data and its id. See the new "Cloudflare Durable Objects" deployment page. Experimental.
- 16dcfcc: New store, `durableObjects({ url, secret })` (experimental): `createJazz` reaches a Jazz core running in a Cloudflare Durable Object, in a Worker you deploy, the way `remote()` reaches a sync server. `secret` is the Worker's `JAZZ_CORE_SECRET` (at least 32 characters, the same across deployments); the core keeps its own app id, and browsers keep talking only to your backend. `url` must be `https://`, except for localhost.
- efad94c: Query operators on JSON and bytes columns are now checked by the engine when a query is prepared, for every client (TS, thin client, Swift/Kotlin/Go), in its filters and `orderBy`, includes, union arms and a union's `orderBy`, hop seeds and nested joins, `gather` start and step filters, flat joins and history reads (aggregates aren't checked yet). JSON and bytes columns refuse `gt`, `gte`, `lt` and `lte` and can't be used in `orderBy`; JSON columns also refuse `contains`. Other column types keep everything the engine supports, and bytes columns keep `contains`, which TS used to refuse.

  What TS code sees:
  - An `include` ordered by a JSON or bytes column is now refused, as it already was at the root.
  - `db.subscribe(...)` with a refused operator no longer throws synchronously: the error reaches the subscription's `onError` with code `query`, so a `try`/`catch` around `subscribe` won't catch it. `db.all(...)` rejects with code `query`.
  - The message changed, for example from `JSON column "meta" only supports eq/ne/in/isNull operators.` to `Query: JSON column "meta" does not support "gt"; use eq, ne, in, notIn, isNull or isNotNull`.
  - Swift/Kotlin/Go and thin-client queries that compared JSON as text or bytes as blobs are now refused.

- 4cf6dde: **`forReqUser` now acts as a device account.** When `authenticate` returns `acceptDeviceAccounts(request)` and the request carries the account's proof from `db.getDeviceAccountProof()` as `Authorization: Bearer`, `jazz.forReqUser(request)` returns a database scoped to that device account, under your permissions, as its own sync is. Before, it threw `signed_out` for every device account. Anyone can make a device account: if a route relied on `forReqUser` throwing to mean "a real user is signed in", check `accountFor(request)` (which still answers `null` for device accounts) or your own session instead.

  `withAttribution` and `accountFor` keep answering as before for device accounts (`signed_out` and `null`) unless you pass `{ deviceAccounts: true }`. A proof is checked as a sync connection's is (signature, expiry, audience, and a key a link revoked), and a bad one throws `invalid_device_proof` or `device_account_revoked`. `db.getDeviceAccountProof()` now also answers on a Db opened by a session (`createJazzClient`, a provider), where it returned `null`.

- 9c5113a: Give `Db` and the native runtime a lifecycle phase that only moves forward. A graceful shutdown that can't sync its writes (an offline sign-out) now leaves the tab's worker connection recovering, so the Db it leaves open keeps working; once a Db's teardown starts it stays closed, and operations on it fail with an explicit error naming its phase. On React Native, `close()` after `deleteClientStorage()` now really tears the runtime down and releases its native handle.
- ffa2905: Cancel outstanding HTTP stream sends when the session closes and suppress errors from those retired requests.
- 1cf035a: Post the first frame a local-first tab or its worker queues to the other side of their port right away, instead of after the work in progress (such as the re-render a write triggers), so other clients see local writes sooner.
- 6969dc0: Clients retry a server error code they don't recognise instead of stopping, and the thin client stops on errors that cannot succeed by retrying.
- 6e64798: A browser session that can't open its local-first client now says why instead of quietly running thin. When the loaded `.wasm` doesn't match this jazz-tools build (a stale asset, a cache, mixed package versions), the console warning names the WASM fingerprint mismatch with both fingerprints and what to do. The session snapshot also gets a new `localFirstUnavailable` field (`{ reason: "wasm-mismatch" | "load-failed", message, expectedFingerprint?, actualFingerprint?, error }`), cleared once an upgrade succeeds. The fingerprint check now throws `NativeArtifactMismatchError`, which is exported.
- b2ec80e: After a deploy that changes the schema, the newer build now takes the browser's local-first store, and tabs of the previous build reload. Jazz orders builds by the schema history each one ships. A build whose history contains the other's came later.
  - **When a newer build's tab opens**, the shared worker tells the older build's tabs. Each one stops taking writes (new writes, queries and transaction commits throw until it reloads), makes the writes it already took durable, lets go of the store and reloads. A tab that hasn't let go after 5 seconds is closed as a crashed tab would be: what it had already handed to the shared worker is kept, and what it hadn't sent is lost. The newer tab then opens the store with its schema.
  - **When a tab of an older build opens while a newer build has the store**, it reloads itself. If it loads the same build again (a CDN still serving it, or a rollback to the previous build, which Jazz orders as older), it doesn't reload again in that tab's session: it waits.
  - **To choose when an old tab reloads** (for example after a "new version available" notice), pass the new `createJazzClient` option `onNewerBuild: (reload) => …`.
  - **Builds Jazz can't order** (unrelated histories, or one that ships none) still wait for each other, as with `held-by-another-tab`.

- 75c882d: An optional include whose filter or `orderBy` names a column the related table doesn't have is now refused when the query is prepared, as a required include already was, rather than at the first read that finds a parent row (or never).
- 0ca1eab: A background tab whose refused connection couldn't reach your backend for a moment (a network error, a restart) no longer signs out on the retry. The retry is asked as the refused check it replaces, so the tab still waits for focus, as it does when the first answer arrives.
- 2261dc4: An app's relations resolve the same way in `jazz-tools validate`, backends, Swift/Kotlin/Go and TS. `jazz.app.json` is now also refused when a relation is named `__proto__`, `constructor` or `prototype`, as TS already refused it. Swift/Kotlin/Go now refuse to open an app whose relations don't resolve (for example, a reverse relation that doesn't reverse a forward one pointing back), before opening anything, instead of dropping or misreading that relation; nothing else about opening changes.
- 37949e5: Don't follow redirects for backend core requests: an HTTP request from a `remote()` or `vercel()` backend to its core no longer follows a redirect, and fails instead.
- 2091955: Rust: remove `CatalogueChange::activate` (a catalogue change now only puts rows and admits versions; a server already refused it), and the unused runtime schema-activation stubs from `jazz::db::Db` (`activate_catalogue_schema_for_test`, `author_schema_lineage_publication`, `publish_schema_with_lens`, `activate_schema_at_revision`) and the unused `protocol::CurrentWriteSchema`. A deployment's schema is installed when its store opens; no stored or wire bytes change.
- 3fd73e3: Rust: remove `Db::activate_schema` and `Db::activate_schema_with_lenses`. A store installs its schema when it opens (core ships with its backend); use `Db::admit_schema_with_lenses` to admit a version while running, and reopen the store under it to make it current. Opening a store along the app's lenses now renumbers enum tags to the new declaration order and refuses a version that drops a branch column, as activation did; the renumbering happens when a version is installed, so a store that opened along lenses before keeps its earlier numbering until its next install. Opening without lenses refuses a branch column whose type changed. No stored or wire bytes change.
- a58dd33: `jazz.revokeUser` now ends a user's sessions on every backend instance, not only on the one that runs it. On serverless hosts (Vercel and the like) the sign-out handler usually runs on a different instance from the user's sockets and HTTP streams. The revocation is now recorded at the core, which closes the user's live sessions on any instance, idle ones included. It also refuses sessions that any instance admits later on an `authenticate` answer from before the call, such as a sign-in still in flight or an HTTP stream's reused answer. A sign-in that starts after the call works as before. `revokeUser` still resolves with the number of sessions it ended on the calling instance.

  **Upgrade the core before backends to get cross-instance revocation.** A newer backend in front of an older core warns once and ends only its own instance's sessions, as before. An older backend in front of a newer core is unaffected.
  - **Rollback:** an older core opens the same store. The revocation marks live in a new table (`_jazz_host_account_session_revocations`) that an older core never reads. After a rollback, recorded revocations stop applying, and sessions on other instances end at their `expiresAt` again.
  - **Clients:** no client changes. The backend ends a revoked session with the same refused close it already sends for `revokeUser`, so every client that handles that close today handles this one.

- 3b8886b: A tab whose session `jazz.revokeUser` ended now signs out in the background too, not only once it is in view again: as a visible tab, at the second signed-out answer from your backend (after `onSignedOut`). A refusal for a retired account identity counts as revoked too. Other refusals in a background tab still wait for focus, and a tab admitted again forgets the earlier reason. While refused, `db.getSyncStatus().link` says why: `{ state: "offline", reason: "auth", authReason: "revoked" }`. Writes made meanwhile stay pending, so an app can stop taking edits from there. A thin client now reads the refusal of an admitted session as one (before, it reconnected and was refused for a missing credential).
- 11548eb: Fix the React Native build: shared session code no longer imports the generated WASM/NAPI fingerprints (which React Native builds don't emit) to recognise a WASM mismatch. `NativeArtifactMismatchError` now lives in its own dependency-free module.
- ec02f9c: **Rust: a write refused before it leaves the client carries TypeScript's `code`.** `jazz::tools::JazzClient` now returns `JazzError::WriteRejected { code, reason }` instead of `JazzError::Write(..)` when the core refuses a write synchronously, and `jazz-app-support` returns `Error::WriteRejected`. `code` is TS's, and `reason` is the core's detail. This is the same variant a rejected durable wait returns, so one match handles a refusal wherever it is decided. It covers:
  - **writes** (`insert`, `update`, `upsert`, `restore`, `delete` and their transaction forms) whose input or target the core's validation refuses, for example an insert reusing an id already in use: code `write_rejected` (or `permission_denied` for a policy refusal decided synchronously).
  - **transactions** (`begin_*`, `commit_transaction`, `rollback_transaction`) that hit a local transaction conflict: code `transaction_conflict`.

  Input the Rust client checks itself before calling the core, such as an unknown column or a missing required column, is still `JazzError::Write`.

  **Breaking:** code that matched these refusals as `JazzError::Write(message)` still compiles but no longer matches them: match on `WriteRejected { code, .. }` instead.

- 417ac44: **Breaking (Rust): the low-level `Db` callback transaction API is removed.** `Db::transaction(…)`, `Db::transaction_for_identity(…)` and `MergeableTx` are gone. Open a transaction handle with `Db::mergeable_tx()` (or `Db::mergeable_tx_for_identity(author)`), write through it, and finish with `tx.commit().await`; dropping it uncommitted discards its writes. Other `Db` calls made while a handle is open no longer join its commit. `Held::callback_transaction` is removed too. The `jazz-app` `jazz.transaction(…)` API is unchanged.
- e49a9e9: `s3()` blob stores now use the AWS credentials the host attaches, so self-hosted backends on ECS, Fargate, EKS Pod Identity, Lambda and EC2 need no static keys: after `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` and `AWS_ROLE_ARN` with `AWS_WEB_IDENTITY_TOKEN_FILE`, the backend tries the container credentials endpoint (`AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` / `_FULL_URI`) and then the EC2 instance profile (IMDSv2), refreshing the keys before they expire. Static keys now take precedence over `AWS_ROLE_ARN` when both are set, as in the AWS SDKs (a `vercel()` core still always assumes its role). When no credentials are found, the error names every source tried.
- 2a8ca74: After a deploy that changes the schema, a local-first tab of the new build now waits for a tab of the previous build that still has the store open, instead of stopping for good. Before, it showed `{ state: "offline", reason: "stopped", retrying: false }` with no error. It only retried on the next explicit call, so it stayed stopped even after the old tab closed (#6100). Now it shows `connecting` and retries on its own. After 30 seconds it reports `held-by-another-tab`, and waits fail with a `StoreHeldByAnotherTabError` saying that another build's tab holds the store and to reload the tab that runs the older build (which may be this one). It joins within up to 30 seconds of that tab reloading or closing (its retries back off). This is the same handling a tab already gets while another sign-in holds the store. A store refused for any other configuration (another worker asset, protocol or storage format) still fails visibly.
- 2775049: The server (`jazz-tools server`) now bounds the output it holds for clients that fall behind. A session closed for this gets a retryable `Backpressure` error, then reconnects and resumes. That happens in three cases:
  - **One session holds too much.** A session may hold at most 256 MiB of output its socket hasn't written yet (`JAZZ_SESSION_BACKLOG_MAX_BYTES`). After one result bigger than that, a session may hold that result plus 64 MiB until it has drained; then the 256 MiB bound applies again. The floor stays 64 MiB (`JAZZ_SESSION_BACKLOG_BYTES`).
  - **A client reads too slowly.** While its output waits, a client must read at least 1 KiB/s on average (`JAZZ_SLOW_READER_MIN_BYTES_PER_SEC`). Below that rate for `JAZZ_SLOW_READER_TIMEOUT_SECS` (default 120), its session is closed. Progress counts in raw bytes written to its socket, so a slow link moving a large message is still reading. A client that trickles a few bytes a second to keep a connection open is closed like one that stopped.
  - **All sessions together hold too much.** `JAZZ_EGRESS_BUDGET_BYTES` is a best-effort budget, not a hard cap. Past it, sessions that have been below the minimum read rate for `JAZZ_EGRESS_STALL_GRACE_SECS` (default 10) are closed, biggest first. Sessions reading faster are left alone, so the total can exceed the budget by what they hold; each of those is still capped per session. The default budget is a quarter of the memory limit, or 2 GiB without one.

  The writer's own queue counts toward these bounds. Kernel socket buffers don't. These settings apply to `jazz-tools server`; a server started through the Node bindings uses the defaults.

- b8548e1: **Breaking (small):** `<JazzProvider>`'s `error` view receives the same `{ error, recovery, retry }` in every framework (the new `JazzSessionErrorViewProps` type). `error` is always set, `recovery` says what `retry()` does (`"action"`: repeat the operation that failed; `"session"`: reopen the signed-in account), and this `retry()` never rejects: a new failure shows in the error view again, so `onClick={retry}` is safe. For the rest of the session (its `user`, `signOut()`, ...), call `useJazzSession()` (Svelte: `getJazzSession()`) inside the view.

  ### Migrating a custom error view
  - **Solid:** `error={(error, retry) => …}` becomes `error={({ error, retry }) => …}`.
  - **Svelte:** `{#snippet error(error, retry)}` becomes `{#snippet error({ error, retry })}`.
  - **React, React Native, Expo:** `error={(state) => …}` receives `{ error, recovery, retry }` instead of the whole `useJazzSession()` result. Views that read only `state.error` and `state.retry()` keep working (and `state.error` is no longer optional). Views that read anything else from `state` call `useJazzSession()` inside the view instead.
  - **Vue:** the `#error` slot gains `recovery`, and its `error` is always set. Nothing to change.

- 8da6150: Fix guest sign-ups failing with `invalid_link_challenge` on `vercel()` (and `remote()` with a `backendCredential`) when the link challenge and the link reach two function instances (jazz#5553). A backend without the app's secret now derives its link-challenge and session-renewal keys from a per-app key the core hands its trusted backend, fetched once on first use, so every instance shares them.

  Core: new admin route `GET /apps/{id}/admin/backend-signing-key` (admin secret, or a backend credential stating admin access). A core with a configured admin secret derives the key from it; a core that trusts a workload generates it once and keeps it in the app's store (new host table `_jazz_host_backend_signing_key`), so it survives core restarts. Durable Object cores derive it from their core secret. Behind an older core without the route, each backend instance keeps its own keys as before and warns once to upgrade the core.

- 241df88: A `sqlite({ path })` store and a self-hosted server's data dir now keep their identity inside `jazz.sqlite`: the app id, the store's own id, and where its large values live. `jazz.sqlite` alone is now the whole store, so a copy or restore of it is the same store, for the same app, with the same chunks. The `app-id`, `store-id` and `blob-store` files stay beside it as copies each start rewrites, so an earlier release opened on the directory keeps the same identity; a copy that disagrees with `jazz.sqlite` is refused, not chosen. The Inspector's `inspect-token-secret` stays a file of its own (readable by its owner only) and never enters `jazz.sqlite`. To open a copy next to the original (a staging copy of a backup), run `npx jazz-tools store detach <path>` on the stopped copy: it gets its own store id and agent-token secret instead of claiming the original's chunks. **New refusal:** a store keeps the app it was first opened for, so a self-hosted server started with a different `--app-id` on an existing data dir now refuses to start instead of serving that data as another app; `npx jazz-tools store set-app-id <path> <app id>` changes it, and the error says so.
- 8be5fe9: Open a store's schema in one transaction. Creating its tables, indexes and enum tags committed (and synced to disk) once per statement, so opening or deploying a schema with a few hundred tables took tens of seconds on a busy disk; it is now one commit, and a failed statement leaves no half-created schema.
- ac0c674: A client syncing over the HTTP stream now goes `offline: auth` when its session is refused (for example after `jazz.revokeUser`), as a socket client does, so its session asks the backend and signs a revoked user out. Before, it read the stream's close as a dropped connection and kept reopening streams the backend refused, staying `connecting`.
- e6f5e4f: Live subscriptions no longer share a result across claim sources. A query that follows an identity's claims registry and the same query carrying fixed request claims for that identity could share one live result while their claims matched, so a later registry change left one of them wrong (a revoked row kept, or a fixed-claims row dropped). A result recomputed after a claims change is also now found by what it currently reads, so a new subscriber can't join a result that no longer matches its own claims.
- 8c5f399: A read policy whose `EXISTS` matches the read row on several columns (`kind = this.kind AND space = this.space`) now ships replicas only the rows equal on all of them, and follows later writes to just those rows. Before, it followed every row sharing the first column, so a client could load and watch every space of the same kind. Each column is matched by value, enum columns included, and the server stops watching these rows once no subscription relies on them.
- a920f4e: A live subscription now keeps reporting the last result the server confirmed (at its tier) while the connection is down, instead of reporting it unsettled on some updates and not others. Treat a result as current when it is confirmed and the link is up. Each new connection, including a transport swapped in without a disconnect, starts every read over, so an answer or refusal from an earlier connection no longer carries over. After a reconnect, the client also drops policy support rows the reader lost access to while offline, including rows deleted meanwhile, such as a deleted membership that still granted local reads (#5097).
- a97d58b: Fix a browser tab's serializable transaction hanging on its second read when several reads follow each other behind the shared worker: the tab now asks for the tick that sends each next read.
- b8da3f9: A browser tab's upgrade from its thin client to the local-first one no longer loses a transaction committed just before it: the thin client waits for a commit whose staged writes the server is still answering, instead of closing under it with "the thin runtime is closed".
- e21f558: Thin clients get their first results sooner. The schema and the app's live queries now go out right behind the connection's hello, without waiting for the server's hello or for the schema's answer. The first results arrive one round trip after the socket opens instead of three. At 40 ms RTT, a StagePlan thin reload's first result came 89 ms sooner. The server already read a connection's messages only after admitting it, and then in order. SPEC §8.1.2 now states that as part of the protocol, with server tests that pin it.

  Mixed versions: every wire-v6 server (alpha.60 and later) serves thin clients. Older servers speak wire v3 and refuse the client's hello before reading anything after it, so frames sent ahead never reach them.

- ec3d598: A thin client's transactions served in the app's backend no longer fail with `store_opened_without_migrations` when the app ships migrations: the backend opens each thin session's replica with the app's migrations.
- 8062518: A thin client's transactions now run in the app's backend when it connects through it (`createJazz`), which sends each finished transaction to the server when it commits, instead of the server holding it open while it is staged. The server checks the transaction as a whole, so the order of its writes no longer matters for a thin client, as for a local-first one. A staged write the backend refuses fails the whole transaction, and a commit the server doesn't confirm within 30 seconds fails with `ThinCommitOutcomeUnknownError`: it may have applied.
- 32496e1: A server that refuses a credential tells browser, Node and thin clients why (expired, missing, invalid, disabled or revoked) in the error itself, instead of the client reading it from the message.
- 664d9e3: Breaking: `vercel()` takes a required `region`, the Vercel region its cores' Sandboxes run in and their Drives keep the data in. It used to default to `iad1`, a lasting choice made implicitly: a core's region is fixed when it is created. `vercel()` without `region` throws when it is called, so `next dev` reports it too, with the fix to copy. The region isn't taken from the function's `VERCEL_REGION` or the project's settings, which would let whichever deployment creates a core first pick its region.

  ```ts
  vercel({
    namespace: ({ environment, branch }) =>
      environment === "production" ? "production" : perBranch(branch),
    region: "iad1",
  });
  ```

  Migration: add `region: "iad1"`, where earlier versions created every core. Sandbox and Drive names don't depend on the region, so your existing cores and their data stay as they are.

  **Fixed:** a `region` that didn't match an existing core was silently ignored (the Sandbox is found by name, and `region` only applied when creating it). It now throws, naming the core's region, since moving a core to another region isn't supported yet (https://github.com/garden-co/jazz/issues/5441); the same holds for a core's Drive left in another region. The backend also warns once per process when the function runs in another region (`VERCEL_REGION`) than its core, since every request then crosses regions. `s3()` checks its bucket's region against the configured `region` instead of `iad1`.

- c6a866f: `vercel()` no longer reads a failed lookup of its core as a missing core. Only a "not found" answer from Vercel now makes it create a core; any other failure (a 503, a network error) is retried until the wake gives up, and then reported. Before, one failed lookup of an existing core with a different `region` configured asked Vercel for a Drive in that region, before the region check could refuse it. An existing Drive's region is now also checked before `vercel()` asks for one.
- 3c24abe: Browser tabs that sync through the shared worker now all see its upstream link the same way, including tabs opened or reloaded later. The worker keeps its link state, its current upstream failure and any refused sign-in as one value, and sends it to each tab when the tab attaches and again whenever it changes. So when a recreated server store refuses the worker's link with `AuthorityChangedError`, every tab's `global` waits and `db.waitForSync()` fail with it, instead of waiting forever in tabs that attached after the refusal. Their writes stay pending and upload if the app recovers (for example after `db.deleteClientStorage()`). A tab also no longer keeps a stale auth error once the worker reconnects, so an offline sign-out is again told apart correctly from a refused one.
- Updated dependencies [47af91a]
- Updated dependencies [fc76843]
  - jazz-wasm@2.0.0-alpha.68
  - jazz-rn@2.0.0-alpha.68

## 2.0.0-alpha.67

### Patch Changes

- c98be7c: Sync support now follows rows correlated on enum columns by variant. This covers a read policy's `EXISTS`, array subqueries and junction joins, whether the enum is compared with another enum column, a text column or itself. Previously, the lookup compared the outer row's variant name with the column's stored tags and found nothing, so a relay or client could lack the rows a policy or relation rests on.
- 1774412: The update and delete policy checks that judge the rows a transaction acts on now read committed state wherever the transaction is decided, so their outcome no longer depends on the order of the transaction's writes.
  - jazz-wasm@2.0.0-alpha.67
  - jazz-rn@2.0.0-alpha.67

## 2.0.0-alpha.66

### Minor Changes

- 7160afe: ### Upgrading from alpha.65: run `jazz-tools upgrade` and review the diff

  Breaking: alpha.66 gives the schema a cleaner home and permissions a much leaner DSL. Each app defines its tables, permissions and migrations in one `schema.ts`, in every language, and one command, `npx jazz-tools generate`, turns it into readable `jazz.app.json` / `jazz.permissions.json` files and typed bindings for TypeScript, Rust, Go, Swift and Kotlin. The table, column and migration builders are the ones you know from alpha.65; how the schema is mounted (`defineApp`) and how permissions are written change. `jazz-tools upgrade` converts an alpha.65 app for you and checks that its schema hashes and bundle id stay the same.

  **`schema.ts`** (beside the app's manifest: package.json, Cargo.toml, go.mod, Package.swift or build.gradle):

  ```ts
  import { schema as s } from "jazz-tools";

  export const schema = s.defineSchema({
    chats: s.table({ isPublic: s.boolean() }, { membersViaChat: s.reverse("chatMembers", "chat") }),
    chatMembers: s.table(
      { chatId: s.uuid(), userId: s.uuid() },
      { chat: s.rel("chats", "chatId") },
    ),
  });

  const { definePermissions, exists, session, anyOf } = schema;
  const isMember = (chatId: s.Uuid) => exists.chatMembers({ chatId, userId: session.user });

  export const permissions = definePermissions({
    chats: { read: (chat) => anyOf({ isPublic: true }, isMember(chat.id)) },
    chatMembers: {
      read: (m) => isMember(m.chatId),
      insert: { userId: session.user },
    },
  });
  ```

  - **Permissions** use a new, much shorter DSL on the schema: per table `read`, `insert`, `update` (or `updateIf` + `updateTo`, where `updateTo: (row, old) => …` can compare with the old row) and `delete`; conditions are objects (`{ col: v }`, arrays mean `in`), `exists.<table>({…})`, `row.<relation>.where({…})`, `allowedTo.<op>(row.<relation>)`, `anyOf`/`allOf`/`not`, comparison helpers and `session`. Helpers are plain functions. Every table must be listed (`{}` denies everything), an operation left out is denied, and types check tables, columns, values, relations and rule keys. It covers the whole expression grammar of `jazz.permissions.json`. A separate `permissions.ts` exporting `permissions` still works; both at once is refused.
  - **`generate`** (renamed from `validate`, which now fails naming it) loads `schema.ts` and writes `jazz.app.json` and `jazz.permissions.json`, then the bindings: `jazz.generated.ts`, or Rust, Go, Swift or Kotlin bindings, detected from the manifest beside `schema.ts` (`--lang` overrides). Commit them all. `generate --check` (for CI) writes nothing and fails when anything is stale. Writing needs `npx`, so Node, in every language; the standalone Rust `jazz-tools` binary only runs `generate --check`.
  - **The JSON files are generated.** They carry a versioned `$schema` (`https://jazz.tools/schemas/jazz.app.v1.json`, `…/jazz.permissions.v1.json`) and a `$generated` digest. `generate` refuses to overwrite a file edited by hand, or one it didn't write, unless given `--force`. Backends and other languages read them: `createJazz({ app, permissions })` with `app` from `./jazz.generated` and `import permissions from "./jazz.permissions.json" with { type: "json" }`.
  - **Migrations** live in `migrations/*.ts` (`m.defineMigration`, as in alpha.64) with tool-written snapshots in `migrations/snapshots/`, and become `history` and `migrations` in `jazz.app.json`. After a schema change `generate` asks for `npx jazz-tools migrations create --name <name>`; resolve each `TODO` it writes. There is no `migrations/index.ts`.
  - **Computed fields and transforms** are declared in `schema.ts` (`s.computed(type, ["from", …])` among the columns, `.transform(name, viewType)`) and implemented in `jazz.computed.ts`.
  - **Runtime code** imports `app` and the row types from `./jazz.generated`; nothing imports `schema.ts` at runtime.
  - **Better Auth:** the adapter's generator writes `schema-better-auth/schema.ts` exporting `tables` and `permissions`, which `schema.ts` spreads.
  - **Tests:** `createPolicyTestApp`, `startTestJazz`, `deploy` and backend clients take the generated `app` and permissions file; `jazz-tools/testing` adds `testApp(appJson)` and `testPermissions(app, permissionsJson)` for apps a test defines inline.

  **Upgrade:** run `npx jazz-tools@2.0.0-alpha.66 upgrade` in each app _before_ bumping `jazz-tools`, then review the diff. It first checks with your installed alpha.65 (or .64) that the committed JSON is fresh, then:
  - rewrites `schema.ts` from `defineApp(schema, { migrations })` to `export const schema = s.defineSchema({ … })`, keeping your comments;
  - prints the permissions from the committed `jazz.permissions.json` into `schema.ts` in the new DSL (or a separate `permissions.ts` when the old one was large), factoring repeated checks into named helpers and keeping the old file's named constants;
  - converts Better Auth's module to export `tables` and `permissions`;
  - rewrites imports of `./schema` to `./jazz.generated`, `app.slice(…)` to `app`, and `validate` to `generate` in package.json scripts;
  - deletes `migrations/index.ts` (stubs and snapshots stay);
  - runs `generate`, and checks that the schema hashes and bundle id are unchanged. Otherwise it puts every file back and refuses.

  Upgrade refuses, before writing anything, an app with computed columns or transforms (move those into `schema.ts` by hand), a policy that reads `process.env` and compiled to a bare `true`, and what alpha.65's own `validate --check` refuses. Other environment reads are listed under "Left for you".

  **Removed:** `defineApp` and `{ migrations }` mounting, schema slicing (`defineSliceableApp`, `app.slice(…)`), the callback permissions DSL (`definePermissions(app, ({ policy }) => …)`, root-level `anyOf`/`allOf`/`createSessionContext`), `migrations/index.ts`, `schemaToWasm`, `validate --strict-provenance` and `migrations create --fromHash/--toHash/--migrations-dir`. Removed names throw `JAZZ_API_REMOVED` errors naming their replacement and pointing at `jazz-tools upgrade`. See "Upgrading from alpha.65" in the docs.

  jazz-napi exports Jazz's code generator and loaders (`generate`, `compileApp`, `schemaSourceHash`, `migrationsCreate`, `validateBindings`, `loadBackendApp`) and the generated-file writer `writeAppFiles` with `verifyGenerated`.

- 0e1cfe9: Removed enum-with-payload columns, which no store could hold yet ([#5758](https://github.com/garden-co/jazz/issues/5758)). Enums are lists of case names (`{ "enum": ["a", "b"] }`); a `jazz.app.json` whose current tables declare cases with fields is refused, naming the column. A schema version from alpha.64 or earlier that declared one still reads in a store's history and in an app's `history` and migrations, so such stores open and such apps can migrate away from it.

### Patch Changes

- d2bb287: `$acceptedAt` in history reads is now always the time the server accepted a version, taken from the version's position on the server. Before, it copied `$updatedAt`, so a write that set `updatedAt` explicitly (a backfill or an import) was listed at that time, and history ordered by `$acceptedAt` didn't end with the current row. `$updatedAt` still keeps the time you set.

  **Apps imported from alpha.59:** the importer replays each version with its original `updatedAt`. Those versions now show `$acceptedAt` as the time the import wrote them, and their original times remain in `$updatedAt`. Only pre-release development stores from before alpha.60 hold positions that aren't server clock times; their `$acceptedAt` is wrong, and they aren't supported.

- 88911fd: **`jazz.app.json` and `jazz.permissions.json` are versioned by `$schema`; `format` is gone.** Each file now starts with a required `$schema` that names its JSON Schema and so its version: `https://jazz.tools/schemas/jazz.app.v1.json` and `https://jazz.tools/schemas/jazz.permissions.v1.json`. Jazz refuses a file written by a newer version and asks you to upgrade. A file without `$schema` is refused with a hint to run `jazz-tools generate`. Files written before alpha.66 carry `"format": 1` and an unversioned `$schema`; they still load as version 1. `jazz-tools upgrade` writes the new form, and `createJazz` takes both forms. The old JSON Schema URLs keep working in editors.
- 0bc5388: Trusted backend clients check their permissions against the main backend's ([jazz#5808](https://github.com/garden-co/jazz/issues/5808)). `createJazz` now answers a trusted backend client's admission with the bundle it pins the client to (`X-Jazz-Bundle`). A `createJazzClient` opened with a `jazz.permissions.json` compares that with the bundle its own app and permissions make, and `client.forUser(...)` throws (`code: "bundle_mismatch"`, naming both bundle ids) on a mismatch. Before, a stale or laxer permissions file silently widened what a user's reads returned. The client's own system reads and writes are unaffected. Against an older main backend, or when the client is opened with compiled engine policies, nothing is checked, as before.
- e4f2989: Better Auth adapter: `sortBy`, `limit` and `offset` now run in the query engine (byte order for text, declaration order for enums), instead of sorting every match in JavaScript. `where` shapes the engine cannot answer (OR connectors, case-insensitive matches, operators a column does not support) now throw `UnsupportedBetterAuthQueryError` instead of loading the whole table. `starts_with`/`ends_with` keep working.
- 72d98e3: Generated bindings in every language (`jazz.generated.ts`, `src/jazz_app.rs`, `JazzApp.swift`, `JazzApp.kt`, `jazz_app.go`) now say "Edit schema.ts and run `npx jazz-tools generate`" instead of "Regenerate it after changing jazz.app.json". Bindings with the old header stay current for `generate --check`; the next `generate` rewrites them.
- a64a646: An edit to `jazz.app.json` that only adds or changes single-column indexes no longer needs a migration: `jazz-tools generate` regenerates the bindings instead of refusing with "the schema changed since the last version", and `jazz-tools migrations create` writes nothing and says "only single-column indexes changed: no migration needed". A single-column index changes the schema's hash but not its version or its rows. A composite index is part of the version, so it still needs `migrations create`, which writes an empty step.
- b05d375: `jazz-tools generate` now parenthesises an array whose element is a union. An array of an enum (`{ "array": { "enum": ["low", "high"] } }`) used to be typed `"low" | "high"[]` in `jazz.generated.ts`, which TypeScript reads as "low, or an array of highs". It is now `("low" | "high")[]`. `generate` leaves bindings whose `source` still matches `jazz.app.json` as they are, so an app with such a column picks the fix up by deleting `jazz.generated.ts` and running `jazz-tools generate`.
- d150ea6: - Relation policies with a plain literal in a hop condition or relation filter (for example `exists shares(todo = this.id).todoRow(name = 'x')`, or the DSL's `.hop("todoRow", { name: "x" })`) now deploy. `jazz-tools validate` and the dev server already accepted them; publishing refused them.
  - A plain literal in a relation policy now compares as the column's type: UUID-shaped text compared with a text column is text, and UUID text in any spelling (hyphenated, plain hex or braced) compared with a UUID column is a UUID. Before, policy evaluation in SQL decided by the text's shape, so on a mismatch `=` matched no row and `!=` matched every row.
  - React Native: the native relay reports a refused credential with its classified reason (`expired`, `missing`, `invalid`, `disabled` or `revoked`) instead of the server's message, so the client no longer re-reads the server's wording to decide whether to renew.
- 492dd55: Client-side checks now match the Rust core:
  - Writing a `Date` before 1970 to a timestamp column throws ("dates before 1970 are not supported") instead of storing a far-future time.
  - UUIDs must be hyphenated `8-4-4-4-12` or 32 plain hex digits; text with dashes elsewhere is refused.
  - Table columns named like the store's own row columns (`rid`, `_branch`, `_clock`, `_writer`, `_state`, `_base`, `_touched`, `_partition`) or starting with `__jazz_aggregate_` are refused when the schema is defined, not first when it compiles.
  - React Native: a native lifecycle or encode failure no longer turns the pending-upload count off for the session (it reported 0 from then on, so sign-out skipped the unconfirmed-writes warning). Native errors carry the relay status as `error.code`.

- 27edc93: **Core: reads through a branch view inside a mergeable transaction** ([jazz#5806](https://github.com/garden-co/jazz/issues/5806)). A transaction read with a branch view (`branch`/`base`) used to ignore the view and read every branch-local row as stored. In a mergeable transaction it now composes the head over its live or frozen base, over the transaction's staged writes, as outside one. Serializable transactions read through branch views too, and their commits are validated through the view (see the serializable branch read notes). A snapshot read in any transaction is refused with "not supported yet".
- 93e9738: **Core: serializable transactions read through branch views, in a store without a server** ([jazz#5806](https://github.com/garden-co/jazz/issues/5806)). A serializable read with a branch view records the rows of its view: the head's, or the base's rows it inherits. Its commit conflicts when any of them changed, including when a head row now hides a base row. Writes to other branches don't conflict, and neither do later writes to a frozen base. A server validates such a commit the same way, over a link that negotiated `FEATURE_SERIALIZABLE_BRANCH_READS`.
- cb8e5b2: **Sync: serializable transactions that read through a branch view commit to a server** ([jazz#5806](https://github.com/garden-co/jazz/issues/5806)). Each read in such a commit carries its branch view, and the server validates the read through that view. A new optional wire feature, `FEATURE_SERIALIZABLE_BRANCH_READS` (`1 << 12`), negotiates this in the `Hello`, and the protocol version stays 6:
  - A commit whose reads all went through the root view is encoded exactly as before.
  - A commit with a branch read is made like any serializable commit, offline included. It is only sent over a link that negotiated the feature. On another link (an older server), it is refused with "not supported yet by this server" instead of being validated against the wrong rows.

  Pending commits keep their reads' views across restarts, in a new `_jazz_pending_read_views` table. The table is created when a commit first needs it, so opening an existing store leaves its file unchanged. The Rust native transport, the native relay, and the napi and wasm `connectUpstreamWithSession` pass on the features they negotiated.

- 00fef6b: FFI (Swift/Kotlin/Go) queries: `{"op": "isNull", "value": false}` now means "is not null", as in TS; it used to mean "is null". `notIn`, `eq: null` and `ne: null` work as in TS. `gt`/`gte`/`lt`/`lte`/`contains` with `null` and `isNotNull: false` are refused.
- 7ad4953: Running a `jazz-tools` command in a directory with `jazz.app.json` but no `schema.ts` no longer points apps in other languages at the standalone `jazz-tools` binary. It now says that `npx jazz-tools upgrade` converts an alpha.65 app in any language, and that from alpha.66 every language edits `schema.ts` beside its manifest and runs `npx jazz-tools generate`.
- 677158e: One session hook: `useJazzSession()` (Svelte `getJazzSession()`). Its `user` is the user your permissions see as `session`, so the permission-session hooks are deprecated. They still work in this release, and warn once in development:

  | Deprecated                                 | Use instead                                                                       |
  | ------------------------------------------ | --------------------------------------------------------------------------------- |
  | React / React Native / Expo `useSession()` | `useJazzSession().user`                                                           |
  | Vue `useSession()`                         | `useJazzSession().snapshot.value.user`                                            |
  | Solid `useSession()`                       | `useJazzSession().snapshot().user`                                                |
  | Svelte `getSession().current`              | `getJazzSession()`, then `$session.user`                                          |
  | `session.user`                             | `user.accountId`                                                                  |
  | `session.identity`, `session.claims`       | `user.identity`, `user.claims`                                                    |
  | `session.authMode`                         | `user.kind` (`"backend"` or `"device"`); `user` is `null` for an anonymous reader |

  `useJazzSession()` now also works under `<JazzClientProvider client>` (Svelte `<JazzSvelteClientProvider client>`), for a client you opened yourself. There it's `ready` with that client's user, and its session operations (`signOut()`, `refresh()`, …) reject, naming why: the client has no session to sign in or out. This holds when it's nested inside a `<JazzProvider>` too: its children read their own client, never the enclosing session (before, they read the enclosing session, and `signOut()` signed it out).

- dbffe8c: **`forUser` handles for the same user keep their own claims on writes.** A transaction opened from a handle acting for a user (`forSession`/`forUser` in TypeScript, `for_session`/`for_user` in Rust) is now checked with the claims its writes were staged with. Before, it took the claims registered for that user when it committed, so another handle for the same user with different claims could change them in between. Single writes outside a transaction already carried their own claims.
- ce04b09: `npx jazz-tools generate [--check]` and `migrations create` pick the app's languages and write its bindings with the same code as the `jazz-tools` binary (jazz-codegen's `project`, through the new jazz-napi `generateForDir` and `migrationsCreateForDir`). An app whose directory has a `Package.swift`, Gradle build or `go.mod` no longer gets a `jazz.generated.ts` from the npm CLI. Where nothing names a language, the npm CLI still assumes TypeScript. A TS app's `jazz.app.json` may sit in `src/` or `src/lib/` below its `package.json`. A `Cargo.toml` makes an app a Rust one for the npm CLI as for the binary only when it's a `[package]` that depends on `jazz-app-support` (also under another name, with `package = "jazz-app-support"`), so a workspace or unrelated `Cargo.toml` beside `jazz.app.json` no longer adds `src/jazz_app.rs`, and a bare `Cargo.toml` with no bindings committed now fails asking for `--lang`. Pass `--lang rust` (or `--lang ts`) to choose explicitly.
- 59f3841: `jazz-tools generate` and `jazz-tools migrations create` write only from `schema.ts`. An app with `jazz.app.json` but no `schema.ts` is refused with "TS is the source in alpha.66: this app has jazz.app.json but no schema.ts. Run `npx jazz-tools upgrade` to write schema.ts from it (it keeps the schema hashes and bundle id), then edit schema.ts beside your app's manifest (package.json, Cargo.toml, go.mod, Package.swift, build.gradle, …) and run `npx jazz-tools generate`." The standalone `jazz-tools` binary (Rust) no longer writes at all: its `generate` and `migrations create` refuse and point to `npx jazz-tools …`, while its `generate --check` still checks committed files and bindings.

  `jazz-tools upgrade` now converts a JSON-only app whose columns use `transforms`: the first snapshot it writes no longer fails with "no transform … in the top-level `transforms`" (snapshots hold stored types, so transforms are left out of them, as they are of the schema hash).

- f7c6fd8: `jazz-tools generate` (without `--check`) now also rewrites bindings that this version of Jazz generates differently from the committed ones, so a generator fix reaches an app whose `jazz.app.json` didn't change; you no longer need to delete `jazz.generated.ts` first. `jazz.generated.ts` records a digest of the generator's output on its second line (`// Bindings format 1. Output <hex>. …`), so a module a formatter reformatted is still kept as it is. `generate --check` is unchanged: it checks the bindings' source and format, so upgrading Jazz doesn't fail CI by itself. Other languages' bindings are rewritten when their text differs.
- 2fd13a5: The Go module (`jazz-go/v2`) connects as a backend client of your main backend's `/jazz`: `jazz.Credential` opens with a machine's OIDC token, `db.BackendClient` says whether it is trusted or scoped, a trusted client acts for a user with `db.ForUser`, and `db.Shutdown(ctx)` uploads queued writes before closing.
- 98b3018: `jazz-tools generate` writes Go bindings (`jazzapp/jazz_app.go`) beside a `go.mod` that requires `github.com/garden-co/jazz/packages/jazz-go/v2`, or with `--lang go`. The Go module (`jazz-go/v2`, no cgo) opens an app locally or as an end user through the main backend's `/jazz`.
- b4beeb6: Go: `ForUser` on a trusted backend client whose `Config.Permissions` isn't the bundle the main backend serves fails with `jazz.ErrBundleMismatch` (`Error.OwnBundle`, `Error.ServedBundle`), as TS's `bundle_mismatch`.
- ea36afd: Go: `Relation.Select(cols…)` includes only some of the related rows' columns (as TS's `include({ project: app.projects.select("name") })`), and a `jazz.Select` struct may have a field for an included relation.
- 1dbe694: The Go module (`jazz-go/v2`) has TS's client lifecycle: `jazz.Mergeable()` transactions (TS's default), `db.Disconnect` / `db.Reconnect`, `db.DeleteClientStorage`, and `db.OnMutationError` for refused writes nothing waited on.
- 2ed2fab: The Go module (`jazz-go/v2`) has `jazz.OpenSession`, a session that follows who is signed in, as TS's `JazzSession`: `Session.DB` for the user signed in now, `Watch` for its changes, and sign-in flows (`SignOut`, `Refresh`, `CreateDeviceAccount`, `RestoreDeviceAccount`, `LinkDeviceAccount`, `ExportDeviceKey`). New errors `jazz.ErrReplaced` and `jazz.ErrNoUser`.
- af9c62a: Go: `db.Tx(ctx, fn)` is now a mergeable transaction by default, as TypeScript's `db.transaction` (its writes merge with concurrent ones, and its commit never fails with `jazz.ErrConflict`). Pass `jazz.Serializable()` for a serializable transaction, as `db.serializableTransaction`; `jazz.Mergeable()` stays, as an explicit no-op.
- e9d751a: `jazz.app.json` declares computed fields (`"computed": { "<field>": { "type", "from" } }` per table) and transforms (top-level `"transforms": { "<name>": { "stored", "view" } }`, named by a column's `"transform"`), replacing `tsOnly`. A file written before alpha.66 with `tsOnly` or `slices` loads with a warning that they are ignored.

  Loaders now refuse, naming the JSON path:
  - a `"TODO: …"` placeholder left in `migrations`, a computed field's type or a transform's types;
  - a relation named like a column of its table, or `id` (as the TS DSL refused);

  A history version no chain of migrations connects to the current tables gets the implied identity step when its rows pass unchanged (index, merge-strategy or column-order changes, which earlier versions wrote no migration for); any other loads with a warning, and generating bindings refuses it.

  The expression grammar reads `session.identity` (the exact login: `$createdBy.identity = session.identity`), and a `select` or `order by` list inside `recursive(…)` no longer runs into the next field, so the writer reads back the Gather policies it prints.

  New `jazz-codegen` crate: typed bindings generated from `jazz.app.json` (`jazz.generated.ts`, embedding the compiled schema so runtimes never parse the readable file), and `migrations create` in Rust: it moves the version the committed bindings were generated from into `history` and writes the migration, leaving `"TODO: …"` where only the author can decide. jazz-napi exposes `generate`, `compileApp`, `schemaSourceHash`, `migrationsCreate`, `validateBindings` and `loadBackendApp`; `loadAppArtifact` also returns the permissions, the deployment body and warnings. The `jazz-tools` binary gains `generate [--check]` and `migrations create --name`, so apps without Node need nothing else.

- 9ed3ad2: jazz-ffi opens backend clients: a Go or Rust machine syncing through the app's main backend with its own token (`"auth": {"credential": true}`), trusted or scoped as that backend decides, with `for_user` on trusted clients (`jazz_for_user`) and closing that first drains queued writes (`shutdown_within`, `jazz_close_within`). New error kinds under contract 2: `noAccount` and `unsynced`.
- 8243dc5: jazz-ffi reports a trusted backend client's `for_user` refused for a permissions bundle the main backend doesn't serve as its own error kind, `bundleMismatch` (contract 2, with `own` and `served`; `refused` before), as TS's `code: "bundle_mismatch"`.
- f02649f: jazz-ffi gains TS's lifecycle calls. Mergeable transactions (`begin_mergeable`, C `txBegin {"serializable": false}`), `disconnect` / `reconnect`, `deleteClientStorage`, and a `mutationErrors` watch reporting the writes the server refused that nothing waited on (TS's `onMutationError`).
- 6caf068: **Native bindings core (`jazz-ffi`): Swift, Kotlin (UniFFI) and Go (C ABI) over `jazz-app-support`.**
  - A JSON-in/JSON-out layer over `jazz-app-support` for languages other than Rust and TS: open an app from its `jazz.app.json` (as a local client, or as a backend acting as a session user), read with queries, insert/update/delete, and subscribe to deltas. UniFFI (pinned `=0.32.2`) generates the Swift and Kotlin sources; Go links a hand-written C ABI (`crates/jazz-ffi/include/jazz_ffi.h`).
  - Contract v2 (additive; v1 stays valid): `include` (nested related rows) and `select` in queries, transactions (`JazzHandle.begin()` / C `txBegin`, `txCommit`, `txRollback`) whose reads see their own writes, read and durability tiers, `waitForSync`, and with `"contract": 2` in the open config the error kinds `permission`, `notSupported` and `conflict`.
  - **Breaking when you regenerate Swift or Kotlin bindings:** `JazzError` gains the variants `Permission`, `NotSupported` and `Conflict`, so an exhaustive Swift `switch` or Kotlin `when` over it needs those cases or a default. `catch` clauses are unaffected, and hosts without `"contract": 2` never receive them.
  - **Breaking for Swift and Kotlin listeners:** `SubscriptionListener.on_error` takes `(kind, message)` (`kind` as the C ABI's error kinds: `closed`, `refused`, `io`, and with contract 2 `permission`, `notSupported`, `conflict`) instead of `(message)`; implementations must adopt the new signature.
  - `select` may read part of a large value (`{"column", "from", "to", "units"}` or `{"column", "at"}`). Beside `"*"`, the other `select` entries are now checked too: an unknown column next to `"*"` is refused, and so is a column named both whole and in part.
  - Not supported yet (refused by name): connecting as an end user with a JWT, device accounts and sessions, mergeable-text edits, streamed files.

- 5a24538: jazz-ffi subscription deltas carry each result's key: `$key` on added and updated rows, and `removedKeys` beside `removed`. Live unions that match a row in several arms now apply each occurrence on its own, and history subscriptions, no longer refused, deliver each accepted version as its own result. Hosts keyed by `id` keep working.
- 6021245: jazz-ffi sessions: a `Session` (C `jazz_session_*`) over jazz-app's `JazzSession` follows who is signed in (the app's bearer, a device account, or no one) and hands out a handle for that user, which fails `Replaced` once the user changes. Snapshots as TS's, a session watch, device accounts, sign-out and retry. New contract 2 error kinds: `replaced` and `noUser`.
- 0073d31: BREAKING CHANGE: Deployments refuse JSON column schemas that use a JSON Schema feature the browser can't check yet. These are `$dynamicRef`/`$dynamicAnchor`, draft 6/7 `contentMediaType`, the `idn-email`, `idn-hostname`, `iri` and `iri-reference` formats in drafts 4–7, and a few regex constructs in `pattern`/`patternProperties`: possessive quantifiers, `(?i)` anywhere but at the start of a pattern, the `x` flag, and Unicode class names spelled differently from JS (such as `\p{greek}`). Browser clients already refused such schemas; now every runtime treats them the same. The error names the column, the feature and where it sits in the schema.

  The check runs on every deploy's target schema, so an app whose deployed schema already uses one of these features can't redeploy at all (not even a permissions-only change) until it replaces the feature. This only affects apps without browser clients, since browsers could never open such a schema. Stores whose schema already uses one still open and sync.

- e8211d8: `jazz-tools generate` (npm and the Rust CLI) writes Kotlin bindings (`src/main/kotlin/JazzApp.kt`) for an app whose `build.gradle.kts` beside `jazz.app.json` depends on `jazz-kotlin`, or with `--lang kotlin`.
- a3a6b5e: `jazz-tools generate` finds a Kotlin app by a Groovy `build.gradle` as well as a `build.gradle.kts`, and by a dependency on `tools.jazz:jazz-kotlin-android` as well as `tools.jazz:jazz-kotlin` (single or double quotes).
- 1a3cf6a: Kotlin: `jazz.transaction { }` is mergeable by default, like TypeScript's (`serializable = true` for a transaction whose conflicting commit throws). Also: `disconnect()` / `reconnect()`, `deleteClientStorage()`, and `mutationErrors`, a Flow of writes the server refused that nobody waited on.
- 0ce7ae1: jazz-kotlin and jazz-kotlin-android can publish to Maven Central as `tools.jazz:jazz-kotlin` and `tools.jazz:jazz-kotlin-android`, signed, at jazz-tools' version ("Publish jazz-kotlin", dry run first). Their Gradle builds now read that version from jazz-tools' `package.json` instead of hard-coding it.
- 4a8231d: jazz-kotlin: `signOut()` leaves `session` reading `SignedOut`, even when jazz-ffi ends the session watch before it delivers the final `signedOut` state.
- 3cdfe06: jazz-kotlin: text positions are UTF-16 code units (Kotlin's `String` indices) by default. `Edits.splice(column, from, to, …)` splices a text column in UTF-16 without naming the units, as `Column.range` already reads; `SpliceUnits.Utf8` and `SpliceUnits.Bytes` stay available.
- 12b1cb6: Native clients and the native relay classify a server's connection errors the same way as the web client.
- ceb389a: - A `jazz.permissions.json` policy that reads a computed field is now refused with a message saying so (`` `priority` is a computed field, which isn't stored, so a permission can't read it``), as the TS DSL's message did. That includes a relation's `outer.` column.
  - `jazz.app.json` now refuses a relation over a column whose `references` names another table: before, it loaded, and the first query including the relation failed.
  - `insert` now returns an omitted `bigint` column's default as a `bigint`, as reads do. Before, it was the default's decimal string.
- 42c0f9c: `migrations create` now decides whether a schema change needs a migration with the same rule a deployment uses (Rust's `schemasAreCompatible`, exported from jazz-napi). Adding enum variants or adding `branchBy` to a table now writes a migration with no steps instead of only a snapshot; before, deploying such a change over a store on the earlier version failed with "disconnected roots". A project that already recorded such a change as a snapshot only, before this release, still has no migration between those two snapshots: `migrations create` diffs against the latest snapshot only, so it won't write that one.
- 0c965af: `migrations create` now takes a stub's steps from the Rust diff (`migrationDiff` in jazz-napi) that `jazz.app.json`'s `migrations create` uses: table renames, possible column renames, defaults and refusals are decided once. Moving a kept column's reference to another table is now refused with the alternative, instead of writing a stub that a deploy refuses. A table whose rows pass unchanged gets a comment naming what changed (`// Rows pass unchanged: only branchBy changed.`). Removing a column from `branchBy` or changing a branch column's default is now refused at `migrations create`, as a deployment refuses it, instead of writing a stub no deploy accepts.
- 76bc5f1: Rust: `jazz::tools::deployment::published::client_migrations_module`, which read a `migrations/index.ts` from Rust, is removed with that module (alpha.66 keeps an app's history and migrations in `jazz.app.json`). Load the file with `jazz::tools::deployment::artifact::load_client`, or lower the compiled schema generated bindings embed with `published::lowered_client_migrations`. `artifact::client_migrations` is removed too; use `load_client`.

  `jazz-napi` adds `schemaHash(engineSchemaJson)`, the engine's hash of a schema (not `schemaSourceHash`, which hashes the `jazz.app.json` file). The app-file loaders also refuse:
  - a migration that moves a kept column's reference to another table (one that follows a table the same migration renames is fine);
  - an index naming a column the table doesn't have, or a computed field.

- 2c616d8: `jazz.permissions.json` refuses `maxDepth` on `allowedTo` along a reverse relation (`allowedTo.read(<reverse relation>, maxDepth: n)` or `allowedTo.read(via t.col, maxDepth: n)`), as the TS DSL did, instead of accepting a bound the engine then dropped. It also caps a recursive relation's `maxDepth` at 64, as the DSL's `gather` did.
- 077b28f: React Native: `pendingUploads` (and the upload status) now count writes the relay store recovered after an app restart. Previously a new foreground answered from its own, initially empty, store only and reported 0 pending uploads while unconfirmed writes were still waiting to sync.
- c13fe23: **Rust: the generated bindings re-export `jazz-app-support`.** `src/jazz_app.rs` now starts with `pub use ::jazz_app_support::*;`, so app code names everything through one module: `jazz_app::Jazz`, `jazz_app::Config`, `jazz_app::Result`, `use jazz_app::{Jazz, Todo, todos};`. The bindings' own items win where a name is the same (a table `errors` is still `jazz_app::Error`; the crate's stays `jazz_app_support::Error`). Existing bindings keep working; the next `npx jazz-tools generate` adds the line. `jazz_app_support::Result` now defaults its error (`Result<T, E = Error>`), so std's two-parameter `Result<(), String>` still works where the bindings or the crate are glob-imported. The bindings format is unchanged.
- 0d1f22f: **Rust: reads made for a user evaluate with that handle's own claims.** Reads through a session-scoped client (`JazzClient::for_session`, and `jazz-app-support`'s `for_user` built on it) now carry their session's claims with each read, as the TypeScript runtime's do. Several handles acting for the same user with different claims each read by their own. Writes carry their claims as before.
- 1cf4cc0: **Breaking (Rust): subscription deltas carry a `key`; history reads can be subscribed to in `jazz-app-support`.**

  Subscribe to history reads, as in TypeScript. `jazz.subscribe(todos::history().id(id))` streams each accepted version as a row of its own, and new versions arrive as they are accepted. Subscription deltas now name the result they change with `key` (on `Added`, `Updated` and `Removed`), and `Rows::apply` applies them by key. A live union that holds a row once per matching arm now keeps each occurrence right.

  Migration: `Added`, `Updated` and `Removed` gain a `pub key: ResultKey` (re-exported as `jazz_app_support::ResultKey`) and are now `#[non_exhaustive]`. Destructure them with `..` (`Added { row, .. }`); they are delivered by subscriptions and not built by callers.

- f3a76d4: **Rust: `order_by`, `limit` and `offset` before a `hop_to` apply to the rows it reaches**, as in TypeScript, where a query has one order and window applied to the rows it ends on. `jazz-app-support` used to refuse them with `Error::Unsupported`.
- 687e0d4: **Rust: hopTo, gather, union, includeDeleted and history in `jazz-app-support`.** A typed query now covers the rest of the TypeScript client's query forms.
  - **Hops.** `todos::query().filter(...).hop_to(todos::project_relation())` yields a `Query<Project>`: the rows a forward relation references, or, for a reverse relation, the rows that reference them. Hops chain. Filters, order and window after a hop apply to the rows it reached.
  - **Gather.** `todos::query().id(leaf).gather(todos::parent_relation(), 10)` reads the rows a forward relation reaches recursively, up to a depth, seeded by the query's filters. `Step::via(edge_from, edge_to)` steps through an edge table, and `Step::filter` narrows the rows a step goes through.
  - **Union.** `Query::union([a, b])` (or `Query::union_named` with labels) reads several queries of the same table. Like TypeScript's `union`, it takes only `order_by`, `limit` and `offset`.
  - **Deleted rows.** `.include_deleted()` reads deleted rows too. `jazz_app_support::deleted_at()` is the column that tells them apart.
  - **History.** Each table module has `history()`, a `Query<Version<Row>>` over the row's accepted versions. Each `Version` holds the row, the `transaction_id` that wrote it and when the authority accepted it (`accepted_at`). `.accepted(range)` and `.order_by_accepted_at(...)` filter and order versions by acceptance time. Subscribing to history is not supported yet.
  - **By name.** `jazz_app_support::untyped::Query` builds the same queries from table and column names (`Table`, `Hop`, `GatherStep`), for bindings in other languages. The typed `Query<T>` wraps it, and `untyped::transaction_id` and `untyped::accepted_at` decode history metadata.
  - Combinations TypeScript refuses (modifiers on a union, `include` after `gather`) fail with `Error::Unsupported`. `Query::into_untyped` now returns a `Result`.

  Rust bindings move to format 4, which adds `history()` and reserves it as a function name. Regenerate them with `jazz-tools generate`.

- 5fc7019: **Rust (`jazz-app-support`): the HTTP stream fallback.** A Rust client of an app's main backend (a backend client, or a user signing in through its `/jazz`) now falls back from the WebSocket to the backend's HTTP stream, as TypeScript clients do, on hosts that can't upgrade sockets:
  - **When it switches:** a socket that fails before opening asks the backend. A `createJazz` backend that can't upgrade sockets says so, and the client switches at once. If the backend says it upgrades sockets but 3 in a row fail anyway (2 that get no answer), something in between doesn't pass upgrades on, and the client switches then.
  - **How long:** the switch lasts while the client runs. A stream refused before it opens switches back to sockets.
  - **Idle sessions:** an idle stream session isn't given up after the socket's 45 s of silence, since a backend sends nothing on an idle stream.
  - **Credentials:** each stream request carries the bearer the session connected with. When the client renews its bearer (at 80% of the token's life), it replaces the stream session with a new one carrying the fresh bearer, as it reconnects a socket. A new session at each renewal is expected, not a dropped link.
  - **Other failures:** a socket that fails for any other reason fails as before.

- 6812de2: **Rust: includes and select in `jazz-app-support`.** A typed query now includes related rows and reads partial rows, as `.include(...)`, `requireIncludes` and `.select(...)` do in TypeScript.
  - **Includes.** `todos::query().include(todos::project_relation())` yields `(Todo, Option<Project>)` per row. A reverse relation includes a `Vec<U>`. Each further `include` adds a tuple element, up to eight. `.require()` works as TypeScript's `requireIncludes` does. On a forward relation whose column is not null, it includes the row itself (`(Todo, Project)`) and keeps only the rows whose referenced row is there. On a nullable one, the include stays an `Option` and every row is kept. Generated bindings mark nullable relations as `One<T, U, Nullable>`.
  - **Array relations.** A relation over a `uuid[]` column is generated as `Refs<T, U>` and includes a `Vec<U>`. `.require()` on a not-null one keeps only the rows whose every referenced row is there, and `referencing(id)` filters by a referenced row.
  - **Shaping an include.** `relation.with(query)` filters, orders, limits, offsets, selects or nests the included rows, for example `projects::todos_via_project().with(todos::query().filter(...).include(todos::parent_relation()))`.
  - **Select.** `todos::query().select((todos::title(), todos::done()))` yields `jazz_app_support::Partial<Todo, (String, bool)>`, which holds the row's id and the selected values in order. A single column yields its value. A transformed column is selected as its stored value, as columns are typed everywhere in Rust, unlike TypeScript, which gives the view value.
  - **Everywhere a query goes.** `all`, `one` and `subscribe` take these queries, and `Rows` keeps subscribed rows with includes in order.

  Rust bindings move to format 3, which adds `Table::COLUMNS`. Regenerate them with `jazz-tools generate`.

- 595164d: **Rust: permission advice.** `jazz.can_read::<X>(id)`, `can_insert(NewX::new(…))`, `can_update(id, XUpdate { … })` and `can_delete::<X>(id)` ask the server whether this user may do that, without doing it, like TS's `canRead`, `canInsert`, `canUpdate` and `canDelete`. They return `Advice::Allowed`, `Denied` or `Unknown` (`Unknown` when no server can say). The answers come from `JazzClient::permission_advice`.
- 1153a7a: **Rust (`jazz-app-support`): a server serving another history is reported as `authority-changed`, as TypeScript reports it.** This happens when the server's store was recreated, or it's another app's server.
  - **What the client does:** it stops syncing with that server. `jazz.sync_status()` reports `Offline { reason: AuthorityChanged, retrying: false }` and `last_error: AuthorityChanged`, serialized as `"authority-changed"`.
  - **Local data:** local reads and writes keep working, and unsynced writes are kept. Nothing is reset automatically.
  - **Resyncing with the new server:** delete the local store and open the client again.
  - **Before:** the link stayed up while nothing synced over it.

  In the `jazz` crate, `JazzClient::upstream_refusal()` says why the database stopped the link.

- 444e021: **Rust (`jazz-app-support`): a trusted backend client acts for users only when its permissions match the ones its main backend serves.**
  - **Why it matters:** the reads of users it acts for (`for_user`) are evaluated by the client, against the `jazz.permissions.json` it was opened with. A stale or laxer copy would widen what they return.
  - **What changes:** when the main backend names the bundle it serves (`X-Jazz-Bundle` on `backend/admit`), a client opened with different permissions fails `for_user` with `Error::BundleMismatch { own, served }` (TypeScript's `bundle_mismatch`).
  - **Unaffected:** its own system reads and writes.

- 95de331: **Rust (`jazz-app-support`): backend clients.** A trusted machine can now sync with an app through its main backend's `/jazz`, as TypeScript's `createJazzClient({ serverUrl, credential })` does.
  - **Opening:** `Config::new(app_id).server("https://my-app.com/jazz").credential(provider)` opens as a backend client. It needs the app's `jazz.permissions.json`, as `createJazzClient` takes `permissions`. `provider` gives a fresh machine credential, such as an OIDC workload token, for every connection and request.
  - **Trusted or scoped:** the main backend's `backendClients` (`trustWorkload`) decides, and `jazz.backend_client()` reports which.
    - A trusted client acts as the system.
    - A scoped client acts as its one user.
    - A credential trusted as neither fails with `Error::Refused`.
  - **Acting for a user:** `jazz.for_user(user_id, claims)` on a trusted client returns a handle that reads and writes as that user, under their permissions. It never creates an account:
    - a user with none fails with `Error::NoAccount`;
    - an identity the main backend refuses fails with `Error::Refused`.
  - **Closing:** `jazz.close(timeout)` waits for queued writes to reach the backend, then stops (`CLOSE_TIMEOUT` is 10 s). With an in-memory store, writes that never arrived are lost, and it fails with `Error::Unsynced { pending }`. `Duration::ZERO` closes at once and accepts that loss.

- ce9b7f7: **Rust: a branch option on reads.** `ReadOptions::branch(view)` reads through a branch view, as TS's per-call `branch` and `base` query options: `jazz.all_with_options(query, ReadOptions::default().branch(Branch::from("draft").over("main")))`, and the same for `subscribe_with_options`. A frozen base (`over_snapshot`) and the other read options combine with it.

  **Changed:** `OnBranch::all`, `one`, `get` and `subscribe` (from `Jazz::on_branch`) now read at the client's default tier, the same one `Jazz::all` and `Jazz::subscribe` use. On a backend or backend client that means the server's answer (`Remote`), where they used to read local data first. `all_with(query, tier)` and `subscribe_with(query, tier)` still read at the tier you give them.

- 399e817: **Rust: branch reads in mergeable transactions.** With the core fix, `tx.on_branch(view)` in `Jazz::transaction` reads through the branch view too, staged writes included, so its `get`, `all`, `upsert` and `restore` work. In `serializable_transaction` a branch read is still refused (jazz#5806), and `upsert`/`restore` through a branch fail before staging.
- 53f8fa8: **Rust: branches and drafts.** `jazz.on_branch(view)` gives a handle that reads and writes through a branch view, as TS's `branch` and `base` options: `jazz.on_branch(Branch::from("draft").over("main"))`. Its `all`, `one`, `get` and `subscribe` see the head's rows, falling back to the base's; its `update`, `upsert` and `delete` land in the head, copying an inherited row first; `insert` and `restore` land in the head too. A `Branch` is a scalar for a schema with one branch column (`Branch::from("draft")`), or qualified: `Branch::by(documents::workspace_id(), ws).and(documents::branch_id(), id)`.

  `jazz.capture_snapshot()` returns a `Snapshot` for a frozen base (`Branch::over_snapshot(base, snapshot)`), stored as TS's `serializeSnapshotRef` string with `to_persisted` / `from_persisted`. `Transaction::on_branch(view)` writes into branches inside a transaction.

  `JazzClient` gains `on_branch(head, base)`, `branch_selector`, `branch_columns` and `capture_snapshot`. Not supported yet through a branch: reads inside a transaction, streaming inserts and byte-range reads; they fail with an error.

- 39d6f5a: **Rust (`jazz-app-support`): reads that name no tier now read as TypeScript's do.** This applies to `jazz.all`, `one`, `get` and `subscribe`.
  - **A backend, or a backend client opened with `Config::credential`:** reads the server's answer (`ReadTier::Remote`), as TypeScript does in a server runtime. Before, a backend client never saw rows other clients had written unless it asked for `ReadTier::Remote` itself.
  - **An end user's client (`Config::user`):** reads local data first, and its first load waits up to `DEFAULT_FIRST_LOAD_REMOTE_WAIT` (5 s) for the server, as TypeScript's browser and React Native clients do.
  - **No server:** reads stay local.

  `ReadOptions` that name no tier follow the same defaults. `all_with(query, tier)` and `subscribe_with(query, tier)` still read exactly at the tier they name. Reads inside a transaction stay local. To get the old behaviour, call `all_with(query, ReadTier::LocalFirst)`.

- a8a3ab1: **Rust: `delete_client_storage()` leaves nothing behind on unix.** It used to leave an empty `jazz.lock` in the store directory; on Linux and macOS it now removes it last, while still holding it, as TS's `deleteClientStorage` leaves nothing. An app that opened the lock file just before then takes its lock again on the current file, so the guard against deleting a store another process has open still holds. On Windows the lock file stays, as before.
- 9bbb871: **Rust (`jazz-app-support`): end-user clients, signed in with a device account or the app's bearer.**
  - **Connecting:** an end user's client opens with `Config::new(app_id).server("https://app.example/jazz").user(auth)`. It syncs through the app backend's `createJazz` endpoint, as a browser does.
  - **Device accounts:** `Auth::Device(DeviceKey::generate()?)`, or `DeviceKey::load_or_create(path)` on a host without a keychain.
    - The key is the account. It reads and writes as `jazz-auth-v1:…`, the same form as TypeScript's `exportDeviceKey`.
    - The client mints its self-signed tokens and renews them itself.
  - **Bearer:** `Auth::bearer(|reason: TokenReason| async move { Ok(my_auth.token(reason.is_fresh()).await) })`.
    - The backend's `authenticate` names the user from the token.
    - The provider is asked again before a JWT expires (`Renew`), and for a new token when the backend refuses one (`Expired`) or on `refresh()` (`Refresh`).
    - When it returns `None`, the user is signed out.
  - **Session:** `jazz.session()` gives the state (`SignedIn`, `Expired` or `SignedOut`) and a stream of its changes, plus `refresh()`. `jazz.sign_out()` signs the user out.
  - **Sync status:** `jazz.sync_status()` and `jazz.sync_changes()` report `LocalOnly`, `Connecting`, `Connected` or `Offline { reason, retrying }`.

  A `Config::server` without `backend` or `user` is now a configuration error.

- f6fb77d: **Rust (`jazz-app-support`): the native `/jazz` endpoint is unstable, behind the off-by-default `unstable-endpoint` feature. It is not part of alpha.66 and will ship in a later release.**

  The endpoint includes `Endpoint`, `serve_socket`, the `axum` router, `for_user` and `backend-link`. Its code stays in the tree and is tested in CI with the feature on, but the default build doesn't export it. Run an app's main backend with TS `createJazz`; from Rust, connect as a client.

- c2433d3: **Rust: a user's handle leaves the shared client's lifecycle alone.** On a handle from `Endpoint::for_user`, `disconnect()`, `reconnect()`, `mutation_errors()` and `delete_client_storage()` now fail with `Error::Unsupported`: the handle shares the backend's trusted client with every user, so they would move its link for all of them, show every user's refusals, or (for `delete_client_storage`) report success having done nothing. Call them on the backend's own handle.
- 311fbc3: **Rust (`jazz-app-support`): `JazzSession`, a user-following session, as TypeScript's `JazzSession`.**
  - **Opening:** `JazzSession::open(files, SessionConfig::new(app_id).server(url).storage(..).bearer(provider))`.
  - **Following the app's backend:** the session follows the user the app's bearer names. Call `refresh()` when the app's own auth changes.
    - The same user keeps the same `Jazz`.
    - Another user gets their own, and the old one fails with `Error::Replaced`; its subscriptions end.
    - No user signs out a backend user, but keeps a device guest.
    - A user who has no account yet, while a guest is signed in, gets the guest linked to them, keeping its data (`link_guest`, on by default, as TypeScript's `linkGuest`). A link the backend refuses for good signs them in on their own account instead, once. With `link_guest(false)`, the guest stays for the app to link with `link_device_account`.
  - **Device accounts:** `create_device_account`, `restore_device_account(key)`, `reopen_device_account`, `link_device_account` and `export_device_key`.
  - **State and lifecycle** (status strings as TypeScript's: `signed-out`):
    - `snapshot()` and `changes()` give the status (`starting | ready | signed-out | transitioning | error | closed`), the user, a `clientEpoch`, and a failed operation's `error` and `recovery`.
    - `jazz()` gives the signed-in user's `Jazz`, or `Error::NoUser { status }`.
    - Also `sign_out`, `retry` and `close`.
  - **Storage:** with `Storage::Dir(dir)`, each account's store lives in `dir/<account id>/`, and the device key in `dir/device.key`.
  - **Runtime:** every operation runs on the session's own runtime, so it can be called from any executor.

- bf17da6: **Rust: large values.**
  - **`jazz.insert_streaming(new, column, chunks)`**, **`update_streaming(id, update, column, chunks)`** and **`upsert_streaming(id, new, column, chunks)`** write a bytes or text column from an async `Stream` of chunks, like TS's `insertStreaming`. Each chunk is stored as it arrives, between the client's other calls, so the value is never held whole. A failing stream abandons the upload with `Error::Upload`.
  - **`jazz.splice(id, column, Page, splices)`** and **`jazz.json_set(id, column, edits)`** (and `tx.splice` / `tx.json_set`) edit bytes, text and json cells in place, like TS's `update(…, { applyDiffs })`.
  - **`JazzClient` streaming uploads:** `begin_streaming_upload`, `push_streaming_upload`, `finish_streaming_upload` and `abort_streaming_upload` drive the core's resumable uploads.
  - **Not supported yet:** streaming inside a transaction, and edits combined with whole-column replacements in one update.

- 91cd2a3: **Rust: mutation errors, disconnect/reconnect, deleting client storage, text anchors.**
  - **`jazz.mutation_errors()`:** a `Stream` of the writes the server refused that no durable wait handled, like TS's `onMutationError`. Refusals that arrived before the first listener are delivered to it (the last 1024). Each stream holds up to 1024 unread refusals; drops are logged with `tracing::warn!`.
  - **`jazz.disconnect()` / `jazz.reconnect()`:** leave the server and resume sync, as TS's `disconnect`/`reconnect` do. Local reads and writes go on while disconnected. Without a server both do nothing.
  - **`jazz.delete_client_storage()`:** stops the client and deletes its local store, like TS's `deleteClientStorage`. While another open app has the same store directory (in this process, or another one through a `jazz.lock` file lock) it fails with `Error::StoreHeld`, as TS refuses with `StoreHeldByAnotherTabError`.
  - **`jazz_app_support::text`:** re-exports `jazz-text`'s anchors and ranges, like TS's `db.textAnchors()`.
  - **`JazzClient`:** gains `disconnect` and `reconnect`. `MutationError` serializes (camelCase, `transaction` as its string id).

- c3d338e: **Rust (`jazz-app-support`): link a device account to the user's own sign-in.** `session.link(bearer)` carries a device account over to the user the app's backend names from `bearer`, so the account and its data move with them. It works as TypeScript's `linkDeviceAccount` does, through the `backend-link` challenge.
- 5a4aa8e: **Rust (`jazz-app-support`): a link the app's backend refuses for good now fails with `Error::Refused`.** That covers a user who already has another account. It used to be `Error::Server`, which hosts retry as a network failure. A bearer that names no one is still `Error::SignedOut`.
- 96ea2e7: **Breaking (Rust): `jazz.transaction(…)` is now mergeable, as TS's `transaction` is.** Where you relied on the commit being refused when something it read changed, switch to `jazz.serializable_transaction(…)`.
  - **`jazz.transaction(…)` is now mergeable,** like TS's `transaction`. Its writes commit together, each merging with concurrent writes, and its reads see local data together with its own staged writes.
  - **`jazz.serializable_transaction(…)`** is TS's `serializableTransaction`. The server refuses its commit when anything it read or wrote changed in the meantime.
  - **`JazzClient::begin_mergeable_transaction`** sits beside `begin_transaction`, which stays serializable.

- 89a7885: **Rust: transactions driven call by call.** `jazz.begin_transaction()` and `begin_serializable_transaction()` return an `OpenTransaction`, like TS's `beginTransaction` / `beginSerializableTransaction`. It's a `Send` handle with `insert`, `update`, `upsert`, `delete`, `restore`, `all`, `one`, `get`, `commit` and `rollback`, and dropping it uncommitted rolls it back.
- 0ac5c8e: **Rust (`jazz-app-support`): more typed queries, and new rows take their required columns.**
  - **Comparisons** take whatever converts into the column's type: `todos::title().eq("milk")`, and `todos::priority().gte(3)` on a nullable column.
  - **New filters:** text and array columns have `contains`; nullable columns have `is_not_null`.
  - **Built-in columns:** `jazz_app_support::id()`, `created_at()` and `updated_at()` (and each table module's `id()`) work in filters and `order_by`.
  - **Panics:** a call that panics fails with `Error::Panicked`, and the client keeps running.

  **Breaking for generated Rust bindings (format 2):**
  - **`NewX`** derives `Default` only when every column may be left out, so a required column is never filled in silently. `NewX::new(…)` takes the required columns: `NewTodo { description, ..NewTodo::new(title, false) }`.
  - **Module functions:** a column named `query` or `id` gets `query_column()` / `id_column()` in its table module.
  - **`is_in`** takes anything whose items convert into the column's type. An empty literal (`is_in([])`, `is_in(Vec::new())`), or an `.eq(x.into())`, now needs a type annotation.
  - **Regenerating:** run `npx jazz-tools generate` to update `src/jazz_app.rs`.

  A `Cargo.toml` now marks a Rust app only when the crate depends on `jazz-app-support` in `[dependencies]` (or a target's dependencies). Workspace, dev- and build-dependencies don't count.

  The docs gain a Rust Backend setup page, and Rust tabs on the reading and writing pages.

- f554fce: **Rust: read options.** `jazz.all_with_options(query, ReadOptions)` and `subscribe_with_options(query, ReadOptions)` cover TS's query options:
  - `ReadOptions::tier(…)`;
  - `wait_for_remote(Duration)` (TS's `firstLoadRemoteWaitMs`);
  - `splices(column)` (TS's `splices`), so a subscription's `Updated` carries a column's changes as `splices`.

  `ReadOptions::wait_for_remote` is for local-first reads. Combined with `tier(Remote)` it is refused, and so is a `Remote` read on an app with no server, instead of hanging. **Breaking:** `Updated` gains a `splices` field and is now `#[non_exhaustive]`, so match it with `..`.

- 43e8bf0: **Rust: partial reads of large values.** `query.part(column, ValuePart::…)` reads a column only in part, like TS's partial select. That covers a byte range of a bytes column, a UTF-8 or UTF-16 range of a text one, or the subtree at a JSON pointer of a json one. Only the chunks the part covers are read. A column a computed field is computed from is read whole, so the computed field stays right, as TS re-reads it in full. A part inside an include's query reads the included rows' column in part. Generated bindings also allow `unused_variables`, so a table with computed fields and no transforms compiles under `-D warnings`.
- b4a760c: **Rust: serializable transactions read back their writes through a branch.** In `serializable_transaction`, `tx.on_branch(view)`'s `upsert`, `restore` and `restore_with` now return the row as it reads through the view, as they already do in a mergeable transaction. Before, they were refused before staging.
- 0bc77ba: **Rust: streaming uploads inside a transaction.**
  - **`tx.insert_streaming` / `update_streaming` / `upsert_streaming`** on `Transaction` and `OpenTransaction` stream a bytes or text column into a row staged in the transaction, as TS's `tx.insertStreaming` does. The row commits with the transaction and rolls back with it; an upload dropped mid-stream is aborted and leaves the transaction usable.
  - **`JazzClient::begin_streaming_upload`** now works on a transaction's client: `finish_streaming_upload` stages the row in that transaction (returning no commit id) instead of refusing.

- d6d60c5: **Rust (`jazz-app-support`): sync status matches TypeScript's `SyncStatus`.**
  - **Fields:** `jazz.sync_status()` now reports `pending_uploads`, `oldest_pending_at`, `rejected`, `last_error` and `synced` alongside `link`, and serializes them the same way TypeScript does.
  - **Link:** it reads as `Connecting` while a dropped link retries, until an outage is published, so a short blip never shows as offline. `link.state` is `local-only`, `connecting`, `connected` or `offline`, and `Offline.reason` is `network`, `auth`, `stopped` or `disconnected` (kebab-case, as in TypeScript).

- 991244c: **Rust: mergeable text editing.**
  - **`jazz.edit_text(id, tasks::notes(), edited_from, text)`** (and `tx.edit_text` in a transaction) sets a text column as an edit of the value its writer saw, as TS's `update(…, { editedFrom })` does. On a `"merge": "text"` column, the edit is merged over changes the writer hadn't seen.
  - **`JazzClient::update_with_edits`** applies a row update together with large-value edits: text edits, splices and JSON sets.

- e8c1bdf: **Rust: in-place edits together with other column changes.**
  - **`jazz.update_edited(id, update, Edits::new().edited_from(tasks::notes(), shown))`** applies the update's text columns named with `edited_from` as edits of the values given, and its other columns as plain sets, in one row update, as TS's `update(table, id, data, { editedFrom })` does.
  - **`Edits::splice`** and **`Edits::json_set`** add splices and json sets to the same update, as TS's `applyDiffs` does. A column can't be both set and diffed.
  - Also on `Transaction` and `OpenTransaction`.

- 89510f0: **Rust (`jazz-app-support`): durability, upsert, restore and transactions that read.**
  - **`jazz.durable(DurabilityTier::GlobalServer)`** gives a handle whose writes (`insert`, `update`, `delete`, `upsert`, `restore`, `transaction`) return only once the server accepted them, and fail if it refused them. Without a server, they are refused before anything is written.
  - **`jazz.wait_for_sync()`** waits until every write committed so far reached the server and fails if the server rejected one, like TS's `waitForSync` (`JazzClient::wait_for_sync`).
  - **`jazz.upsert(id, NewX::new(…))`** writes a row with a chosen id, or replaces its columns.
  - **`jazz.restore::<X>(id)`** brings a deleted row back, and **`restore_with(id, NewX::new(…))`** brings it back with new values (the full row, like TS's `restore(table, id, data)`). Each returns the row.
  - **Breaking: `jazz.transaction` takes an async closure,** `|tx| async move { … }`, so the body can read with `tx.all`, `tx.one` and `tx.get` as the transaction sees the data. `Transaction` gains `upsert`, `restore` and `restore_with`, which return the row. A body that panics rolls back and fails with `Error::Panicked`.
  - A write's future runs to its end on the client's thread: dropping it doesn't cancel the write.

- eb8bc44: **Rust: a typed client for a Jazz app, opened from its files.** The new `jazz-app-support` crate opens an app from its `jazz.app.json`. `jazz-tools generate` now also writes Rust bindings, `src/jazz_app.rs`, when a `Cargo.toml` sits beside `jazz.app.json`. It writes them from `jazz_codegen::rust`, and `jazz_codegen::rust::build()` generates them from a `build.rs` instead.
  - **The bindings.** Per table there is a row struct, a new-row struct and an update struct, and a module of typed columns, relations and queries. A `Computed` trait declares the app's computed fields and transforms. `open(config)` returns a `Send + Clone` `jazz_app_support::Jazz` that can sit in an Axum router's state.
  - **The API.** Typed `all`, `one`, `get`, `insert`, `update` and `delete`, transactions, and `subscribe`, which returns a `futures::Stream` of typed deltas.
  - **Backends.** Opened as the app's backend (`Config::backend`), it publishes the app's permissions bundle at startup with the admin secret, as `createJazz` does. It then admits the user it acts as with the backend secret, and pins that session to the bundle.
  - **Not supported yet.** Connecting to a server as an end user (JWT), includes and reads inside transactions are refused with "not supported yet".

  `examples/todo-server-rs` uses the new crate: it no longer needs `JAZZ_BUNDLE`, `schema.ts` or the `jazz-tools schema compile` shell-out, and it takes `JAZZ_ADMIN_SECRET`.

- eb8bc44: **Breaking (Rust `jazz` crate):** rows delivered by `JazzClient` subscriptions (`jazz::tools::Row`) now always carry their decoded `fields`, not only with the `testing` feature. As a result, `Row` no longer implements `Eq` (it is still `PartialEq`), and code that builds a `Row` with a struct literal must set `fields` (or use `Row::new`).
- f139f23: **Rust: `select` reads a transformed column as viewed.** In `jazz-app-support`, selecting a column with a transform now yields its view value through the app's transform, as a full row and TypeScript do. For example, `tasks::query().select(tasks::due_at())` yields the `String` the `isoDate` transform makes, where it used to yield the stored `Timestamp`. Conditions still compare the stored value. Generated bindings type such a column `Column<Task, Option<Timestamp>, DueAtView>`, where `DueAtView` is a generated `jazz_app_support::Pick`. Regenerate bindings that declare transforms with `jazz-tools generate`.
- 2c7f46d: **Rust: reads made for a user also apply the user's read policy to related rows and to reads inside a transaction.** For a session-scoped client (`JazzClient::for_session`, and `jazz-app-support`'s `for_user`):
  - a local one-shot read with array relations nests only the related rows that user may read, as their subscriptions do;
  - a read inside a transaction opened from that client reads as that user, with that handle's claims.

  This matches the TypeScript runtime.

- 7685683: **Rust: text offsets are UTF-8 bytes (`str` indices) throughout `jazz-app-support`.**
  - **Splices:** `Page::text(from..to)` and `Splice::text(at, delete, "…")` build UTF-8 pages and splices for `jazz.splice`, `tx.splice` and `Edits::splice`. A UTF-8 offset inside a code point is now refused with the new `Error::TextOffset` instead of a generic write error (the core refuses it for every host, reading only the bytes at the splice's ends). `Page::TextUtf16` stays for interop.
  - **Partial reads:** `ValuePart::text(from..to)` (and `ValuePart::bytes`) build a UTF-8 (byte) range for `Query::part`; `ValuePart::TextUtf16` stays for interop.
  - **Subscription splices:** `ValueSplice::at`/`delete` are UTF-8 bytes on text columns, documented as the Rust fields; `at_utf16`/`delete_utf16` are for UTF-16 hosts.
  - **Text anchors:** `Anchor::capture_utf8`/`resolve_utf8` and `Range::capture_utf8`/`resolve_utf8` take and return UTF-8 byte offsets, refusing an offset inside a code point with `NotCharBoundary`. The anchors are the same as the UTF-16 ones, so they are shared with TypeScript clients.

- f357519: **Rust: a rejected write carries TypeScript's `code` and `reason`.** In `jazz-app-support`, a durable write, a transaction, or `wait_for_sync` that the server rejects now fails with `Error::WriteRejected { code, reason, .. }` (like TS's `PersistedWriteRejectedError`). Each `MutationError` also has `code` and `reason` (like TS's `MutationErrorEvent`). The codes are TS's, so a program can match on them: `permission_denied`, `serialization_conflict`, `transaction_conflict`, `client_clock_too_far_ahead`, and `write_rejected` for any other rejection.

  **Breaking:**
  - `jazz::tools::JazzError` is now `#[non_exhaustive]` and has a new `WriteRejected { code, reason }` variant: a `match` on it needs a wildcard arm.
  - A policy or conflict rejection from `JazzClient::wait_for_transaction` or `wait_for_sync` is now `JazzError::WriteRejected` (in `jazz-app-support`, `Error::WriteRejected`) instead of `JazzError::Sync(..)` / `JazzError::Write(..)`, and its message reads `Write rejected (permission_denied): …`. Code that matched the old variant or message, such as `Sync(message) if message.ends_with("authorization_denied")`, still compiles but no longer matches: match on `WriteRejected { code, .. }` instead.
  - `jazz::tools::MutationError` has new public fields `code` and `reason` and is now `#[non_exhaustive]`: it can no longer be built with a struct literal or destructured without `..` outside `jazz`.

- 6d62bb5: New `startJazzClient(config)`: opens a Jazz session and returns it at once, while it starts (`status: "starting"`), so an app without a framework provider can show a loading screen and a failed-to-start screen from the session's own state. A failed start leaves the session in `error` (the cause in `snapshot.error`) and `retry()` starts it again; unlike `createJazzClient`, it doesn't close the session, so call `close()` when you are done. Available in the browser, React Native and Expo entries, and works with `<JazzProvider session>`. `createJazzClient` is unchanged: it resolves once the session started and rejects on a failed start.

  Fix: a `retry()` called from a session observer the moment a failed start shows (for example an app that retries on its own) now starts again; before, it got the failed attempt back.

- e92344a: jazz-codegen gains a Swift back end (`JazzApp.swift`, not yet available from `jazz-tools generate`): a `Codable` row struct, insert and patch structs and a typed query builder per table. Computed fields and transforms are refused as not supported in Swift yet.
- 876c3b0: `jazz-tools generate` writes Swift bindings (`JazzApp.swift`) for an app whose `Package.swift` beside `jazz.app.json` depends on Jazz (the `jazz-swift` package), or with `--lang swift`. See the Swift setup page for the Jazz Swift package and what's not supported yet.
- 8e279be: Jazz for Swift follows TS's lifecycle: `transaction` is mergeable (its commit merges with concurrent writes and is never a conflict), with `serializableTransaction` for the serializable kind; `disconnect()` and `reconnect()`; `deleteClientStorage()`; and `mutationErrors`, a stream of the writes the server refused that nothing waited on (TS's `onMutationError`).

  **Behaviour change:** `transaction` was serializable and is now mergeable, as everywhere: concurrent transactions on the same rows both commit instead of one throwing `JazzError.conflict`. Use `serializableTransaction` for the old semantics.

- b3cd2ff: Jazz for Swift: every call is plain `throws` instead of `throws(JazzError)`, since Swift 6.1 (Xcode 16) crashes compiling callers of typed-throws async functions. What a call throws is still a `JazzError`, but callers that relied on the typed error now need `catch let error as JazzError`.
- ec3ab79: Jazz for Swift: sessions as TS's React layer. `JazzApp.session(appId:serverUrl:bearer:…)` (generated) makes a session that opens in the background; `session.client()` waits while the session starts and returns the signed-in user's client (`.noUser` when no one is), and `session.clients` follows each user, with `nil` on sign-out (TS's `followDb`). In SwiftUI, `JazzRoot(session) { … } signedOut: { … }` (TS's `<JazzProvider>`) shows your views with the signed-in user's client, `@JazzAll(query)` is a live query (`useAll`), and `@Environment(\.jazz)` / `@Environment(\.jazzSession)` are `useDb` / `useJazzSession`.
- e8e799d: Jazz for Swift has `JazzSession`, as TS's: it follows who is signed in (a device account, your sign-in's bearer token, or no one), hands out a `Client` per user (`client()`, the same until `clientEpoch` changes), and has `snapshots`, `refresh()`, the device-account calls, `signOut()`, `retry()` and `close()`. `JazzError` gains `.replaced` (a client kept past a change of user) and `.noUser` (no one signed in); code switching over every `JazzError` case needs the two new cases.
- 04f29f3: **Breaking:** `JazzText`'s `Int` (UTF-16) overloads of `insert(_:at:)`, `delete(_:)` and `replace(_:with:)` are removed. Jazz for Swift: `JazzText` edits take Swift's own positions. `insert(_:at:)`, `delete(_:)` and `replace(_:with:)` take `String.Index` / `Range<String.Index>` of `current`; `replace(_:with:)` also takes an `NSRange` (UTF-16, as `UITextView` gives it), and `replace(utf16:with:)` raw UTF-16 offsets; UTF-16 positions may split a character (a backspace removing one combining mark) and are refused only inside a surrogate pair. Pass `current`'s indices, or an `NSRange`.
- ef21bb9: Transactions read through branch views ([jazz#5806](https://github.com/garden-co/jazz/issues/5806)). Inside a mergeable or serializable transaction, `tx.all` / `tx.one` with `branch` / `base` read the draft over its base, live or frozen (`base: [branch, snapshot]`), including the transaction's own staged writes. Before, such a read silently ignored the branch and returned rows outside the requested view.

  A serializable transaction's commit is validated through the views it read, so a change under them is a `serialization_conflict`. It commits locally, offline included. It is only sent over a link that negotiated `FEATURE_SERIALIZABLE_BRANCH_READS` with the server. Against an older server, the client refuses it (`write_rejected`) before sending, instead of having it validated against the wrong rows.

- 4fbb2ed: Unnamed `union([...])` arms are labelled once, in Rust (`jazz.union-arm-label.v2`), so TypeScript, Rust and FFI clients give the same union the same shape id. TypeScript no longer hashes arms itself; Rust's `Query::union` and FFI unions no longer number arms and refuse two identical unnamed arms (name them with `union({...})`, `Query::union_named` or an FFI arm `"label"`). Shape ids of unnamed unions change once.

  Upgrade thin servers before clients: a new client's unnamed union labels are refused by older servers.

- d5c4896: `db.waitForSync()` now rejects when a write committed before the call was refused, even if the refusal arrived before the call and later writes were accepted. Before, it resolved in that case, because it only waited for the writes still pending when called (jazz#5728). Each refusal is reported once, and one that the write's own `wait({ tier: "global" })` already reported isn't reported again. A refusal goes only to its writer's wait: on a backend, a `forReqUser` or `forSession` Db's `waitForSync()` reports that user's refusals and the backend's own `db` reports its own (before, a backend Db's `waitForSync()` didn't wait at all). Graceful shutdown doesn't fail on a refusal that settled before it. The same fix applies to Rust's `jazz.wait_for_sync()`.
- Updated dependencies [492dd55]
  - jazz-rn@2.0.0-alpha.66
  - jazz-wasm@2.0.0-alpha.66

## 2.0.0-alpha.65

### Patch Changes

- dc52930: Jazz Cloud is deprecated for new apps: use your own backend (Vercel or self-hosted). Existing Jazz Cloud apps keep running.
- 6c85d5c: `db.transaction(callback)` whose callback writes nothing, such as a cleanup that finds nothing to clean up, no longer throws "empty mergeable transaction has no committed unit". The transaction is rolled back, as there's nothing to commit, and the result resolves with the callback's value; its `wait()` resolves at once. Committing an empty mergeable transaction by hand (`beginTransaction()` … `commit()`) still refuses, as before.
- dded95e: A component that returns to a cached query whose resubscription fails right away now gets its error callback once instead of twice.
- 5811cee: Harden backend socket admission in `createJazz`.
- d9bc3bf: A subscription that joins a shared live result while it waits for large-value chunks now waits with it and opens on the current rows, instead of opening on the rows from before the change.
- c3ef03b: Server: a Backend or Admin websocket no longer busy-loops if the account registry stops, and an account websocket then closes with a retryable `NotReady` error.
- 44cbed0: A framework subscription (`useAll` and friends) that was rejected now subscribes again when the sync link connects again, for example after `db.reconnect()`, instead of keeping the error for as long as the component stays mounted.
- 6b1f304: A partial selection (`select({ body: { from, to } })`, and `{ fromUtf8, toUtf8 }` or a bytes range) now clamps its range to the value's current length instead of failing with "value range is out of bounds": a range that starts past the end reads as an empty string or empty bytes, one that runs past it reads what the value still covers. A subscription over a range therefore survives the value shrinking below it and follows the value as it grows again; one-shot reads of the same query clamp alike. Inverted ranges, ranges that split a code point or surrogate pair, the native `Db::read_value_range`, and `applyDiffs` pages still fail explicitly.
- 212ee17: `vercel()`: a core that ran a release candidate now moves to the final release. Core versions compared release candidates wrongly: `2.0.0-alpha.64` didn't count as newer than `2.0.0-alpha.64-rc.1`, and `alpha.100-rc.1` didn't count as newer than `alpha.99-rc.1`. So a Drive that once ran an rc kept running it after the release was deployed. The backend and the core's start script now agree that a `-rc.N` sorts before the release it is a candidate for.
  - jazz-wasm@2.0.0-alpha.65
  - jazz-rn@2.0.0-alpha.65

## 2.0.0-alpha.64

### Patch Changes

- 50402da: A local-first tab in Chrome's back/forward cache no longer holds the store. When the user navigates away and Chrome keeps the page, the tab lets go of its two Web Locks (its liveness lock and its store's) and detaches from the shared worker. When the user goes back, it takes them again and reconnects, keeping its in-memory state and any writes the worker hadn't seen. Before, Chrome cached the tab with its locks held, so the worker still counted it as open: a tab under another sign-in waited for it until it reported the store held, and the cached tab was dropped from the cache whenever another tab wrote. If the store was wiped, deleted, reset or cleared while the tab was cached (another tab signed out as the last tab out, called `deleteClientStorage()`, or the user cleared site data), the tab reloads when the user goes back. A tab with an operation or a write still waiting on the worker keeps its connection and its locks. Firefox still doesn't cache local-first tabs: it caches no page connected to a SharedWorker that holds a lock.
- b8b8166: A local-first tab coming back from Chrome's back/forward cache to a store that was wiped or reset meanwhile never reconnects to it, even when it can't reload because it already reloaded for an invalidation moments before. Its reads and writes that need the worker fail with an error asking to reload the page, instead of writing into the new store.
- a2b39a0: The browser WASM is smaller: its SQLite no longer includes FTS5, R-Tree, the session extension, or diagnostic virtual tables. Jazz uses none of them. Raw SQL in the browser that uses FTS5, `rtree`, `dbstat` or `sqlite_offset()` now fails with SQLite's "no such module" or "no such function" error.
- eb9fedc: Session claims now compare as the type of what they meet, the same way in every policy form (a row's own column, `exists.where`, relation-style `exists(...)`, claim lists and `contains`) and in query filters:
  - A string claim matches a uuid column (or `id`, or a uuid literal) by the uuid it spells, in any spelling the uuid parser accepts.
  - A uuid-shaped claim matches a text column by its exact text.
  - An Integer or BigInt column accepts a canonical decimal string (`"42"`, not `"042"`) as well as a number. Timestamps take numbers only.
  - A claim the column can't hold matches nothing.

  Before, some of these combinations silently granted nothing. Note what changes for negated or `!=` policies: a claim that used to compare as unequal and grant can now compare as equal (or as unmatched) and deny. For example, `not(...)` around a uuid-shaped claim compared with a text column, or a `"042"` claim compared with an int column.

  Provider claims that are uuid-shaped strings now reach host code as strings rather than uuid values.

- 29ad0ee: Ship the browser broker worker minified. Bundlers that serve `dist/worker/jazz-broker-worker.js` as it is, such as Next.js with Turbopack, now load about 114 KB gzip instead of 174 KB.
- fa8f899: A page load no longer signs its local-first token two or three times in plain JS. The account manager mints a root's token at most once and reuses it for the restore, the account it founds and every connection. It keeps the token next to the root in the account selection store, so a reload within the first half of the token's hour signs nothing. Ed25519 signing in JS (the thin client, and the browser's account manager in local-first too) also uses a 4-bit base-point window instead of noble's 8-bit one, whose 4096-point table cost ~40 ms on the first signature of every load. The token is unchanged: the same claims, issuer, audience and 1 h lifetime.
- 0c71c41: Vite builds (and webpack 5 builds, which emit the same asset) no longer contain an unused, unminified copy of the browser broker worker (174 KB gzip in `dist/`). With `runtimeSources.wasmUrl` and `wasmVersion` but no `brokerWorkerUrl`, the page now starts the worker its bundler built; the version still keeps each deployment's tabs in their own worker. Without a bundler, also set `brokerWorkerUrl` or `baseUrl` so the worker script URL is versioned too.
- f90f29b: Paging with `offset` no longer re-downloads every row above the page. When a new subscription opens, the server leaves out rows the client already keeps current through another of its live subscriptions (such as the previous page, whose rows the next page's read covers), so each next page ships only its own rows.
- 4339a52: A query no component uses any more (a page you navigated away from) no longer stays subscribed for 30 seconds. After one second unused, it stops being re-evaluated and refreshed on every write, but keeps its last result for the rest of the 30 seconds. Navigating back still shows those rows at once while the query resubscribes and catches up. A Suspense read that is still waiting for its first result stays subscribed until it gets one.
- d23bb32: Let bundlers drop the parts of jazz-tools an app doesn't use. `schema` is now an ES namespace, so a client that never calls `schema.definePermissions` no longer ships the permissions DSL, and `package.json` declares `sideEffects`. `schema` has the same members as before. It is a module namespace object now, frozen and without a prototype: `vi.spyOn(schema, …)` / `jest.spyOn(schema, …)`, `schema.hasOwnProperty(…)` and assigning to its members throw. Spy on or wrap your own functions instead, and use `Object.hasOwn(schema, …)`.
- 0943163: Fix serializable transactions that read an aggregate (`count`, `sum`, `avg`, `min`, `max`, grouped or not) committing even after the aggregate changed. A "book if under capacity" transaction could overbook under concurrent bookings. The read set now records each aggregate group with its values, so a changed value, or a group that appears or disappears, makes the commit conflict.

  **Upgrade servers (and Jazz Cloud) before clients.** The server accepts only value-checked aggregate reads. Until a client upgrades, its serializable transactions that read an aggregate now conflict on every commit instead of committing unchecked. A client on this release talking to an older server sees the same: its aggregate reads conflict until the server upgrades.

- bad7ef6: A serializable transaction no longer misses a conflict on a row its own staged write brought into a `limit`, `offset` or `one()` read. For example: mark job A done, take the next queued job with `one()`, get B, claim B. Before, the read was recorded as `[A]`, so a concurrent claim of B went undetected and B could be claimed twice. Now the read is recorded, and checked by the server, with its window widened by the number of rows the transaction wrote to that table (and started earlier when it has an offset), so it covers every row the staged writes could have moved into it. Relation windows widen the same way. A windowed read whose rows depend on other rows the transaction wrote (a join, a required include or relation, or a read policy that reads other rows) now fails with a "not supported in serializable transactions yet" error instead of committing unchecked.
- b8e2a6d: Keep slow-query reports to a readable size. A report line now shows the first 40 steps of the query plan, with the count of the rest, and the first 2,000 characters of the SQL, with its length. A policy that expanded into thousands of `UNION ALL` branches used to make a single `console.warn` line tens of megabytes long. `createPolicyTestApp` and `startTestJazz` now take `slowQueryThresholdMs` for their test clients (`0` turns the slow-query log off).
- fc9f530: `streamAuthReuseSeconds` now takes effect on a hot reload (a later `createJazz` for the same store), for open HTTP stream sessions too, as `sessionTtlSeconds` does.
- cdc6529: HTTP stream sessions no longer run the app's `authenticate` on every send. A send whose headers match the last one `authenticate` admitted reuses that answer, for at most `streamAuthReuseSeconds` (a new `createJazz` option, default 60) and never past its `expiresAt`. Only headers that proxies, hosts and tracing set per request are left out of that match; `Cookie`, `Authorization` and identity-proxy headers always count. `revokeUser` still ends a session at once. A sign-out or ban that skips `revokeUser`, a revoked scoped backend credential, or a revocation that reaches a stream on another instance now cuts off the stream within that window, rather than on its next send. Pass `streamAuthReuseSeconds: 0` if your `authenticate` must run on every request. WebSocket sessions hold until `expiresAt`, as before. This cuts a thin BigLabel save, five sends in a row, from five `getSession` lookups to one.
- 4890eea: A page's copy of the stream-endpoint memory now keeps IndexedDB's answer for each endpoint, "stream" or "no stream". An endpoint with nothing kept, for example because storage is full, is looked up in IndexedDB as before. A page with full Web Storage no longer fails a socket on every load on hosts that can't upgrade sockets. A page also no longer misses an endpoint that only IndexedDB knows, such as one learned before an upgrade or by a worker. Its "no stream" answer is re-checked every 10 minutes, and expired entries are removed.
- 0d65d5c: A page now opens its socket without first looking its endpoint up in IndexedDB. The memory of backends that serve the HTTP stream instead of sockets now keeps a copy in the page's Web Storage, which the page reads at once. A thin client's socket opens 10–20 ms sooner on every load. Workers still use IndexedDB.
- 071be8d: The standalone `jazz-server` (and any server built with its `ServerBuilder` and served from a listener) no longer closes a WebSocket as idle while a large message is still arriving. Its 60 s idle timeout now counts any bytes from the client, not only whole messages, so a multi-MB upload on a slow uplink completes instead of being closed and resent in a loop. A client that sends nothing, or stops partway through a message, is still closed. Sockets carried by an embedding `createJazz` host (Node `ws`, Vercel, the HTTP stream) are unchanged and still judge idleness per whole message. Reported and diagnosed by Xelson.
  - jazz-wasm@2.0.0-alpha.64
  - jazz-rn@2.0.0-alpha.64

## 2.0.0-alpha.63

### Patch Changes

- cb1ed6d: Roll back callback transactions when their future is cancelled or their callback
  panics, releasing the SQLite writer lock and preventing cancelled writes from
  leaking into subsequent transactions.
- e8dc3a1: `compositeIndex` in TypeScript schemas now accepts the provenance timestamps `$createdAt` and `$updatedAt`, as the Rust schema builder already does, so a list's newest page (`where({ roomId }).orderBy("$createdAt", "desc").limit(n)`) is served from an index instead of sorting the whole list: `s.table({...}).compositeIndex(["roomId", "$createdAt"])`.
- 26d4824: Live queries now refresh when the executing user's registered claims change, even if the prepared query carries claims for a different user. Matching explicit claims, including an explicitly empty scope, remain fixed.
- 3af9bab: The Inspector's IN / NOT IN filter splits Text, Enum and other non-JSON values on every comma again, so a stray quote or bracket (`O"Neil, Smith`) no longer stops the split. JSON and array values still split only on commas outside strings and brackets.
- 50de7ab: The Inspector overlay's Subscriptions page no longer says "No active subscriptions" when it simply can't see them. A page's Db records subscriptions only from the moment the Inspector is mounted (or from the start with `devMode: true` in its client config), so the page now says which ones it lists, and that listing earlier ones is not supported yet. An empty result from the filters says so separately.
- 58d9c70: Deploying permissions, publishing a bundle and `jazz-tools validate` now refuse an `exists` nested inside another `exists` that refers to the checked row's columns, with an explicit "not supported in policies yet" error that names the policy path and points to relations (`hopTo`) instead. The engine didn't agree on which row such a reference names. The TypeScript permissions DSL can't produce this shape, so no app built with it is affected. A store that already holds such a policy still opens and serves it as before.
- 4fc8f35: Fix a 2.0.0-alpha.62 slowdown in nested includes with a limit or offset, such as a room list with each room's newest message. Each parent's page is now read from the relation's index and stops at the page's end, instead of reading every child of every parent and keeping the first few. BandChat's room list over 100 rooms opens in about 4 ms again, down from about 600 ms.
- 74e06c0: `createJazzClient` from `jazz-tools/client` works on Node, Deno, Bun and CLIs without a `store`: where there is no browser storage (localStorage with Web Locks), the session keeps its selection in memory for the process, which is all a user your backend names (`bearer`) needs, so `createJazzClient({ serverUrl, bearer })` no longer throws "createAccountManager requires an AccountStore outside the browser". A device account on such a host (`initial: "device"`, `createDeviceAccount()`, `restoreDeviceAccount()`, `reopenDeviceAccount()`, `serverUrl: null`) still needs a `store` to keep its key, and is refused with a `DeviceAccountNeedsStoreError` naming that option. Store errors on browsers without localStorage or Web Locks, and on bare React Native, now name the `store` option of `createJazzClient`.
- e8c2883: `jazz-tools validate` and `migrations create` now also write two readable JSON files beside `schema.ts`: `jazz.app.json` (your tables, their relations and the schema history your app ships) and `jazz.permissions.json` (your current permissions, read only by backends). Nothing else changes: your app keeps running from `schema.ts`, `permissions.ts` and `migrations/index.ts`. Commit both files; other languages, such as Rust's `jazz::tools::deployment::artifact::load`, read them. Keep formatters off them.

  `validate --check` also fails when either file is missing or out of date. `createJazz` refuses to start when the committed files no longer match your TypeScript, naming the file to regenerate with `npx jazz-tools validate`. A project without the files starts as before, and an app the files can't describe yet gets a warning. Policy expressions in the files read like SQL; see https://jazz.tools/docs/reference/app-files.

- 7ddf57f: Missing-policy warnings from `jazz-tools validate` and deploys now say what the missing grant denies, that your backend isn't checked when it acts as the system (so a table only your backend writes is fine), and how to declare that on purpose with `.never()` instead of adding an allow rule to silence the warning. The Declarative Permissions page gains a short section on tables only your backend writes.
- 4663f48: Svelte: `JazzProvider` no longer remounts the app when the session republishes its snapshot with the same client. The in-place local-first upgrade (`client: () => import("jazz-tools/local-first")` without `localFirst: "now"`) publishes one, and the remount reset component state such as a half-typed form (#5459).
- f0cd402: `vercel()`: a backend whose connections stop reaching its core recovers on its own. When the core's Sandbox answers `/health` but connections to the core keep ending without opening (hung or refused before they reach it), the instance now stops that Sandbox session after 20 s, and the next request wakes a fresh one. Before, it reconnected to the same session until the session ended, and its failed attempts kept that session awake.
- Updated dependencies [687f9b8]
- Updated dependencies [9e594cc]
  - jazz-rn@2.0.0-alpha.63
  - jazz-wasm@2.0.0-alpha.63

## 2.0.0-alpha.62

### Minor Changes

- 924cd20: Breaking: the Better Auth adapter now targets Better Auth 1.7.22, and the optional `better-auth` peer range is `~1.7.22` instead of an exact pin, so later 1.7.x security patches install without a jazz-tools release. Better Auth 1.7.16 fixed the advisories published on 3 November 2026 (revoked sessions staying valid, unverified phone numbers and OAuth emails treated as verified, email OTP and email-change flaws, and more); the previous pin, `1.7.1`, is affected by them.

  Upgrading changes the auth schema. Do these in order, and finish them before the new Better Auth version serves traffic:
  1. **Duplicate accounts: only in rare setups.** The adapter now enforces that `better_auth_account` is unique on `(providerId, accountId)` (Better Auth 1.7.3 dropped the `(issuer, accountId)` index it used to declare). Duplicate `(providerId, accountId)` rows can only exist in rare setups, where one OIDC `providerId` was used with several issuers under Better Auth 1.7.0–1.7.2. If Better Auth writes to accounts (token refreshes, password changes, account links) fail with `Unique constraint violated` after upgrading, reach out to us rather than deleting rows yourself.
  2. **Upgrade** `better-auth` to `1.7.22` (or a later 1.7.x) and `jazz-tools`.
  3. **Regenerate the auth tables** with `npx auth@latest generate --config ./auth-generate.ts --output ./schema-better-auth/schema.ts --yes`. The `better_auth_account` table loses its required `issuer` column.
  4. **Write the migration** with `npx jazz-tools migrations create --name remove-better-auth-issuer`. In the generated file, give the dropped column a backwards default, `issuer: m.drop.string({ backwardsDefault: "" })`, then run `npx jazz-tools validate` to update `migrations/index.ts`.
  5. **Deploy the backend with the new schema and migration** in the same release that switches Better Auth version; `createJazz` publishes them when it starts. Better Auth 1.7.3 and later cannot create accounts against the old schema, because `issuer` is still required there, so sign-ups and account links fail until the migration is published.

  The adapter helps you catch missed steps. It refuses to start while your schema still requires `better_auth_account.issuer`, with an error that links to these steps, and on the first account write it logs any `(providerId, accountId)` pairs shared by more than one row.

  Existing `issuer` values stay stored. The empty backwards default only fills `issuer` for rows that new code creates when an older schema reads them; it does not reconstruct an issuer and does not make downgrading Better Auth safe. The Better Auth examples ship this migration.

- 756f5d9: Allow recursive permission relations to filter their initial seed rows with an optional fifth argument to seeded_by. Existing four-argument calls keep their behaviour, and filters remain combined with the original session identity condition.
- de2be0a: Add `refresh(request, next)` to `createJazz`: middleware for apps whose sessions need refreshing (short access tokens, single-use refresh tokens, as with WorkOS, Supabase or Auth0). Jazz runs it on the one ordinary request a browser makes to ask who is signed in, one window at a time, so the rotated cookie can be set on its response.

  Browser sync sessions on the app's cookie are now renewed in place before their `expiresAt`: the browser makes that request, and its answer carries a short-lived signed ticket that extends the open socket instead of reconnecting. A renewal that fails falls back to reconnecting at the expiry, as before. Returning the access token's `exp` from `authenticate` is now cheap, so a sign-out reaches open sessions within one access token's lifetime. Tickets are signed with a key derived from the app's secret; with `vercel()`, or `remote()` without a `secret`, each instance signs with its own random key, so a renewal that reaches another instance falls back to reconnecting. Older clients and servers keep reconnecting at the expiry, and bearer-token clients are unchanged.

### Patch Changes

- 867e9de: Docs: `acceptDeviceAccounts` says it gates device-account sync only. Linking a device account to a user who signs up (`linkDeviceAccount()`) is authorised by the backend's sign-in plus the device key's proof, so it works even when an app doesn't accept device accounts for sync.
- fa50023: The error for an `authenticate` answer without a `userId` names the answer's shape (its keys and the types of its values), never the values themselves, so a token or session returned by mistake doesn't end up in logs.
- dc933c0: When your backend's `authenticate` throws or rejects (for example Better Auth without `BETTER_AUTH_SECRET`), a Jazz route now answers `500 authenticate_failed` (`Cache-Control: no-store`) and logs `createJazz: your authenticate threw…` with your error, once per request, instead of rejecting the request handler. On Vercel that rejection surfaced as an `unhandledRejection` that crashed the function. A sync socket whose sign-in hits a throwing `authenticate` logs the same error and closes so the client retries. `forReqUser`, `withAttribution` and `accountFor` still reject with your error, unchanged.
- eb80d15: On a server, `db.onMutationError` now receives only rejections of writes made through that `Db` (backend-wide dbs such as `jazz.db`, which all write as the backend, share theirs). Before, every listener on the backend saw every user's rejections, so a handler on one user's `jazz.forReqUser()` db could be told about another user's rejected write. A per-request handler can now forward what it receives to its requester. Rejections Jazz can't trace to the `Db` that made them (writes made while no listener was registered, or in-flight writes settled after a restart) go only to `jazz.db`, never to a per-request db. A listener on `jazz.db` no longer sees rejections of writes made through `forReqUser()` or `withAttribution()` dbs: register on those dbs to handle them.
- 76321ee: `createJazz` now answers a signed-out `POST …/accounts/backend-user` (the probe a session sends to ask your backend who is signed in) with `200` and `{ "user": null }` (`Cache-Control: no-store`) instead of `401 signed_out`, so a signed-out or guest page load no longer logs a red 4xx in devtools. Clients read both answers as signed out, so alpha.60/61 clients keep working against this backend and this client keeps working against older ones. `backend-sign-in`, `backend-link` and `backend-link/challenge` still answer `401 signed_out`. If you call `backend-user` yourself, or alert on its 401s, read a 200 without `identity` as signed out; backends that count 4xx responses will see fewer of them.
- 48d8b5b: A browser `createJazzClient` whose startup fails (the backend unreachable while it opens, a refused configuration, a local-first client that doesn't load) no longer leaves its cross-tab `BroadcastChannel` open. The session's channel to other tabs now opens only while its backend watch listens, so a provider that retries a failed start doesn't leak one channel, with its listener, per attempt.
- feee3e5: Reject a migration that adds a table already present in the complete published
  source schema, even when its partial source witness omits that table. Legitimate
  new tables and untouched omitted tables keep their existing behaviour.

  Resolve partial migration witnesses against their canonical published endpoints.
  A direct deployment with no published bundle may use the sole published graph
  tip; ambiguous sources require an explicit hash. Historical migrations retain
  their own endpoints rather than inheriting the requested deployment head.

- 49d4e7e: `clearOnSignOut` in the browser: one explicit lifecycle for each account's local store (#5250). The behaviour you rely on is unchanged: the last tab out wipes, a tab still signed in never loses data, and the warning counts every tab's unsynced writes. Three things change:
  - **No background retry.** A store left behind by a tab that closed while signed in is wiped when another open page becomes visible or its session changes, or on the next page load, once the backend confirms twice that the user is signed out. Before, a signed-out page retried every 15 seconds.
  - **Guest data is no longer left behind for good.** If a guest's tab closes without signing out, its data stays as long as the device keeps the guest's key, and is wiped once the key is gone (the guest was linked to a user).
  - **A wipe a crash interrupts is finished** before that account's data opens again, so a half-deleted store is never read.

  A wipe no longer opens a client for the signed-out user: `jazz-tools/local-first` deletes the store through its worker.

- 10dcf1f: `createJazz` names the problem when schema.ts or permissions.ts reaches an ESM backend as a CommonJS `{ default }` wrapper (for example from an Expo app's root, a package without `"type": "module"`), instead of failing with "permissions.ts defines permissions for unknown table(s): default" or "Invalid schema source". The error says to move the files into a folder with a package.json of `{"type": "module"}`. A real table named `default` keeps working.
- 7390fbf: **Breaking:** a core no longer has its own switch for local-first guests (device accounts). Which guests sync is decided only by the app's `createJazz` `authenticate` returning `acceptDeviceAccounts(request)`, and a core admits only the sockets its backend opens. Before, a core could refuse every guest while the app accepted them (`serveCore` and `jazz-tools server` with `NODE_ENV=production` did unless told otherwise), which left guests offline. Removed with it:
  - `jazz-tools server` no longer takes `--allow-local-first-auth`. It refuses to start with `JAZZ_ALLOW_LOCAL_FIRST_AUTH` set to a false value, since a core can no longer turn guests away itself; a true value is ignored.
  - `serveCore()`, `JazzCore.open()` and `JazzServer.start()` (jazz-napi) refuse an `allowLocalFirstAuth` option as unknown, and `startLocalJazzServer()` / `startTestJazz({ coreOptions })` no longer take it.
  - Rust: `AuthConfig` has no `allow_local_first_auth` field, `ServerBuilder::with_local_first_auth` and the test server's `without_local_first_auth` are gone.

  Jazz Cloud's per-app setting (`jazz-tools apps auth set --allow-local-first-auth`) is unchanged. A backend still says clearly when a core refuses guests (an older one, or a Cloud app with them off): linking answers `local_first_auth_disabled`, not that the user already has an account.

- 6a36e52: Decode typed payload enum rows, including nested enum values, instead of returning
  undefined. Refuse values that do not match the declared enum case or field count.
- 922ce4a: Signing out of a device account now means what it says (E7):
  - **The key is kept.** The session stays signed out, across reloads too. `initial: "device"` creates a new device account only on a device that keeps none and where no one signed out. Before, a reload after `signOut()` started a brand-new device account with no data.
  - **New `session.reopenDeviceAccount()`.** It signs back in as the kept device account (the most recent, if several), with its id and its data.
  - **`exportDeviceKey()` works while signed out.** It exports the kept key, and throws a `NoKeptDeviceAccountError` when there is none.
  - **`clearOnSignOut` forgets the key on sign-out** and wipes the account's data, so nothing on the device can reopen it.

  `createDeviceAccount()` still starts a fresh device account.

- 6f51d07: jazz-tools server: the diagnostics listener's bearer token is now compared in constant time, like the admin and backend secrets, so response timing doesn't reveal how much of a guessed token matched.
- 376e047: A migration can now add variants to an enum column (or an array of enums), at the end of its list. `jazz-tools migrations create` writes a stub with nothing to fill in, and `validate` and deploys accept it. Clients still on the older schema read a row holding the new variant with its name as it is; their own writes are still checked against their own variants. Renaming or removing an enum variant is still refused, now naming the variant, and so is reordering the list or adding a variant before its end, which would change how existing rows sort.
- dab165f: React Native and Expo sessions signed in through an app's backend that authenticates by bearer, not cookie, now ask the backend who is signed in with the app's bearer, as sign-in already did. Before, that check went without it and never got an answer. Thanks to Xelson for this fix.
- 38cd49a: Expo: the local-first web client runs on Expo web once the Metro config is wrapped in `withJazz` from the new `jazz-tools/expo/metro`; before, its Wasm request was a 404.
- 61e2e69: Fix Jazz's local-first client on Expo web, which always failed with "needs Expo's require.unstable_resolveWorker" (alpha.62 release candidates). Expo resolves that call at build time, so the property never exists at runtime, and a check for it rejected every Expo web bundle. Jazz now only makes the call, and names the setup only when the call itself fails.
- 07430a8: Live queries re-run less often when a table their read policies check changes. A membership policy like `chat_members.exists.where({ chatId: chat.id, userId: session.user_id })` now wakes a subscription only for membership rows that are (or were) the reader's own, or that change a column the policy reads, instead of on every membership write. People and other tables read through `INHERITS` wake only when a column their policy reads changes. Grants and revocations still show at once. On a 100-person chat server, a membership write re-runs about 6 room lists instead of all 100. Policies the analysis cannot bound (relation `exists(...)` with joined hops, update or delete stamps, recursive inheritance) and branch views keep re-running on every write to the tables they read.
- d611ae5: Live queries with relations (includes) re-run far less often. A write to a table that a subscription reads only through optional relations now re-runs it only when the written row is in its result at that level, or the row's old or new link names a parent the result holds. On a 100-member chat server, a read-mark write re-runs the 5 chat lists that show the message instead of all 100. Self-relations (`messages.where({ chatId }).include({ replyToMessage })`) keep their `chatId` key, so a message in one chat no longer re-runs every open thread. Shapes the filter cannot decide (a read policy that reads the table, a required relation, an offset window, a link that is not a reference) still re-run in full.

  Fixed: a relation whose table's read policy reads another table (for example messages readable to chat members) now refreshes when that table changes, such as when a member joins.

- 1c9f487: When a client loses a cached row (access lost, a listing evicts it, or it needs the row resent whole), only the open subscriptions that held that row now lose their resume point. Before, every saved resume point was dropped, so the next reconnect reloaded every query in full.
- 5c91d0a: An `s3()` blob store with static keys now checks the bucket at startup and stops the server with a clear error when the bucket refuses for good: wrong keys, a missing bucket, a policy that forbids the prefix, or a prefix that another store owns. Before, uploads seemed to succeed while nothing ever reached the bucket, and nothing was logged. A bucket that is down or does not answer delays startup by at most 3 seconds, then the server starts and the store retries in the background. Keys assumed from a workload identity are not checked at startup.

  A Jazz server running inside a Node process (`createJazz` with its own core, `sqlite()` storage, or `jazz-tools` serve) now prints its warnings and errors to stderr; a served core also prints its info logs. Before, they went nowhere unless a telemetry collector was configured. `RUST_LOG` replaces the default filter.

- 5596f30: The Inspector's agent approval page names the app by the host it is served at (with its app id beside it), instead of only by its app id.
- 0f8542d: `jazz-tools inspect whoami` (and the MCP `whoami`) now also answers `clientAppId`: the id this app's browser clients name it by in their sync URLs (`/jazz/apps/<clientAppId>/…`). A browser derives it from the URL it syncs with, and the backend maps it to the store's `appId`, which is why the two differ.
- 16616a6: The Inspector can now explain why a user can or can't read each row. `explain` (the Inspector's **Explain why** on a linked query viewed as a user, `jazz-tools inspect explain '<query>' --as <user>`, and the MCP `explain` tool) lists every row the query matches with the backend's authority, whether the user may read it, and which clause of the table's read policy allowed it. Clauses are the parts of the policy's top-level `or`, shown as text such as `owner = session.user`. It used to answer "not supported yet".
- e634415: The Inspector's data grid now shows who created and last changed each row (`$createdBy`, `$updatedBy`) by default, as its last columns after the row's own columns and the provenance timestamps. They can still be hidden under Customize columns, and a saved column choice is kept.
- 51327a4: The Inspector no longer hides rows that hold a large value. A value whose JSON is over 32 KB (a photo, a long text, a big JSON document) is summarized in Inspector answers as `{"$large": {kind, size, preview}}`, so `query` lists its row and `get` finds it, and the data grid shows it as "‹large bytes value, 5.2 MB›" (not editable there). `get` with `column` answers the value itself (CLI: `--column`, with `--from` and `--to` for part of a bytes or text value, at most 512 KB or 256K characters per part; MCP: `column`, `from`, `to`). A part reads only that part from the store. A row that exists is never answered as none, even when it alone is larger than an answer carries.
- b0bf470: Inspector polish:
  - An agent token's label (what it asked access for) now shows in `whoami` and in every audit event and default audit line of that token.
  - A token's lifetime is checked before anyone approves it. `inspect login --ttl` and MCP `request_access` refuse less than a minute, and the approval page refuses more than the app issues: `whoami` now tells it `maxTokenTtlSeconds`.
  - The MCP server's `write` tool types each op (`kind`: `insert`, `update` or `delete`, with the fields each needs), and its `query` argument documents its `where` operators, `select`, `orderBy`, `limit` and `offset`.
  - A write op without a known `kind` is refused with an error that names the `kind` field.

- a2b863f: Viewing as a user in the Inspector: Enter now applies the "View as user" and "with claims" fields, the address bar keeps whom you view as (`#as=…&claims=…`, so a copied address opens the same view), and the Data Explorer shows the backend's warning text, not only the "no claims" badge.
- 49f3d28: `jazz-tools inspect` without a token, against an app whose `inspect` hook refuses it, now says there's no token and to run `jazz-tools inspect login` (the MCP server: to call `request_access`), instead of only "the app's inspect hook refused this request".
- 75aaf60: When `fromJWT` can't fetch its JWKS (the identity provider is down, answers with an error, or doesn't answer within 30 seconds), createJazz now answers sign-in requests with 503 and `Retry-After: 5`. Before, it answered 500 `authenticate_failed`. Clients retry and stay signed in, as before. The backend log now names the unreachable JWKS URL, instead of saying your `authenticate` threw and needs fixing. A JWKS URL that answers with something that isn't a JWKS is still a setup error: 500, logged as before.
- 50c62b5: Fix an edit to a large value (`s.bytes()`, long text) being refused with `WriteRejected` ("names no version of its row the writer may read") when the writer was granted access after the row's last write and another write landed first. The edit now lands over the newer version like any concurrent edit. A version counts as readable when the writer could read it at some point while it was current, judged by the server's own history. Versions superseded before the grant stay unreadable.
- d363b13: Keep transport-state observers registered before lazy client creation attached
  when the client becomes available. Preserve cancellation before and after binding
  so closed observers cannot receive later connection or recovery notifications.
- 945a1e7: Sign link challenges with a key that is secret to the server on every store. With `vercel()`, and with `remote()` reached through a backend credential, they were signed with a key not secret to the server. Now each instance uses a key of its own there, and `remote({ secret })` derives it from the app's secret.
- ec4d431: `startLocalJazzServer({ schema: app, permissions })` now publishes an app that ships migrations (`defineApp(schema, { migrations })`) the way `createJazz` does, with every schema version and lens it ships. Before, the test server took the app's current schema as its first version, so the app's own `createJazz` then failed with "deployment cannot replace the runtime genesis schema", and clients opening with the app's lenses refused queries. Apps without migrations start as before. Combining such an app with `trustedWorkload` throws an explicit "not supported yet" error.
- a27b038: Keep rejected remote Markdown changes available to retry, and base subsequent ProseMirror edits on the value the editor actually accepted.
- 086fb84: Use each Markdown sync plugin’s configured writers when an editor reuses a document with a different plugin.
- 2b680a9: The Inspector MCP server no longer ignores an `as` given as an object. `as` takes a user id or `{ userId, claims }` (the HTTP API's shape), on every tool that runs as a user. Anything else (an empty or unknown-field object, a number, `null`, an empty string, claims given twice) is refused with an error. It used to be dropped, so the call ran with the backend's authority and answered every row.
- c054e1c: Schema-history errors now say what led there and what to do, instead of "is not supported yet". A deploy refused because the store's first schema version differs from the app's names both versions by the short hashes `jazz-tools` prints, and names the ways out. A store opened without the app's migrations names the usual causes (`{ migrations: "none" }`, a stale `migrations/index.ts`, React Native before alpha.61) and the fix. In development (`NODE_ENV=development`), a Jazz route whose store can't open now answers 503 with the reason, and the browser logs it once, instead of the reason showing only in the server log.
- 18c5664: `jazz-tools validate` and `migrations create` now say when `schema.ts` doesn't import `./migrations` (an app still on `{ migrations: "none" }`), so `migrations/index.ts` isn't written and the app ships none of its migrations. The first-snapshot advice says plainly to run `migrations create` once now, and `migrations create` says whether the stub has steps to fill in.
- ee19ac8: Report scheduled core-tick failures on connected runtimes through the existing
  terminal transport error path without also throwing them as uncaught exceptions.
  Recheck queued work before running it and preserve terminal foreground
  retirement and fatal diagnostics without transport.

  A failed core tick now surfaces as a `CoreTickFailedError` with the stable code
  `core_tick_failed` (detect it with `isCoreTickFailedError`), whose `cause` is
  the native error with its core `code`. Because the failure belongs to the core
  rather than to one connection, it is still published when it happens while a
  reconnect replaces the connection the tick began on, instead of being dropped
  as stale.

- 4905695: Read nested includes a level at a time. Each relation of a query now reads the children of all of that level's parent rows in one statement, with each parent's own order, offset and limit, instead of one statement per parent row. A 100-message page with nested people re-runs in a handful of statements rather than hundreds.
- 5374f8a: Make nested includes cheaper to read and to keep live. Within one read, each relation's SQL is now built once and only the parent value is rebound, and each relation's rows are read once per distinct parent value. A write to a table that a live query includes, such as a presence stamp on a profile shown under every message, no longer rebuilds and re-runs the child query for every parent row.
- 56b3e92: Update live results with a forward include when the included row changes through a nullable reference.
- 8696c9f: Sync status now reads `offline` (reason `network`) when the server takes the connection but never answers it, for example a dev proxy holding the WebSocket upgrade for a backend that is down. A connection attempt now gives up when the server's hello hasn't arrived within 10 s, so the link retries and reports the outage. Before, it read `connecting` for as long as the attempt hung.
- 1324b9b: A writer now keeps the rows it inserts into a table it cannot read (a write-only insert), and the delete/restore commits after them, as a cold copy once the authority accepts them, including after a later refused edit. Previously the writer's replica dropped them on acceptance. A covering remote read still reconciles that copy away, and a live read of the table still evicts the row so its result keeps matching the authority's. A write that moves a row out of its writer's read scope still evicts the row, with or without a live read, as does another writer's version superseding it. A refused write refreshes the rows its writer may read and no longer evicts the ones it may not.
- 4b82cf9: Tabs of one signed-in user past the server's connection cap per user no longer evict each other in a reconnect loop. The server never evicts a live connection: past the cap it evicts only a connection that has gone silent for longer than a keepalive, and otherwise refuses the new connection with a retryable error. The client backs off, `getSyncStatus().lastError` names the cap, and the tab joins once another one closes. The cap goes from 16 to 128 per user and can be set with `--max-connections-per-user` (`JAZZ_MAX_CONNECTIONS_PER_USER`).
- 3896dc5: The server no longer evicts a user's open tabs when several of them connect at once. The cap on WebSocket connections per signed-in user goes from 4 to 16, so thin-client tabs (one socket each) and several devices fit. Past the cap, the server now evicts the connection it heard from least recently, such as a half-open socket left by a reconnect, instead of the oldest live one.
- d3225cd: Node runtimes now read all their subscriptions in one native call per pump instead of one call per subscription. With many live queries, the main thread spends far less time checking subscriptions that have nothing new. A subscription whose update fails to encode still fails alone, and now receives the events that came before the failure.
- 6effc83: On hosts that can't upgrade sync sockets (`next dev`, `next start`, a fetch handler), the browser console no longer shows errors that only look like failures:
  - Once a backend has said it serves the HTTP stream instead (426 + `x-jazz-stream`), new pages, tabs and workers go straight to the stream for that endpoint for an hour, instead of failing a WebSocket first.
  - Ending a stream session on sign-out no longer gets a 403, 404 or 410: the client ends the session on the backend before letting its response go, and the backend lets the stream's own client end it once signed out (not someone signed in as another user), and answers 204 for a session that already ended.

- 3aef197: A client or browser worker now refuses a credential refresh or reconnect whose credential is for a different user than the one it already connected as. Before, such a refresh reconnected the store upstream as the other user, so one user's local replica synced under another's identity. The refusal is an error with reason `identity_mismatch`. Renewing the credential for the same user works as before.
- 9ab51e6: BREAKING CHANGE: `createJazz` refuses an app defined with `s.defineApp(schema, { migrations: "none" })` when its store keeps data (`sqlite()`, `vercel()` or `remote()`). Such an app ships no schema history, so the store could not follow its first schema change and would refuse the app. `createJazz` now throws when it is called, with an error that names the fix. `memory()` stores and the helpers in `jazz-tools/testing` still take `"none"`.

  To upgrade, ship your migrations: add `import { migrations } from "./migrations"` to `schema.ts` and pass `{ migrations }` to `defineApp`, then run `npx jazz-tools migrations create`. It records `schema.ts` as the app's first version and generates `migrations/index.ts`. Commit the `migrations/` directory with your schema.

- f852e05: A whitespace-only backend secret (`"  "`, a stray newline: usually an environment variable that is set but blank) is now refused up front with `invalid_backend_secret: backendSecret is only whitespace…`, by `createJazzContext` and by a Node `createJazzClient` opened with `initial: { backendSecret }`, instead of being sent to the server and failing later as a refused connection. Any other non-empty secret is still passed on unchanged.
- ac96b34: A qualified key in a policy's `where(...)` can now name one of the table's relations (`where({ "author.uid": me })`), not only the table a relation leads to. When a table name is ambiguous, or a qualifier matches nothing, the error now lists the table's relations and the keys to write instead.

  **Possibly breaking:** a qualifier that is the name of a relation to one table and also the name of a table another relation leads to used to resolve as that table. It now fails with an error naming both; rename the relation or use an explicit relation. A relation named after the table it leads to (for example `todos: s.reverse("todos", ...)`) still resolves as before.

  Correlating a column of a table joined past the first table of an `exists` on anything but its join key now fails with an error that names the column and says the shape isn't supported in policies yet, instead of "nested outer correlation must use its join key".

- 06697f8: A subscription that a browser SharedWorker or React Native worker answered from its local store now reports when the server has confirmed its result. Before, it stayed at local durability for its whole lifetime.
- aa15ae0: A local-first subscription from a tab behind a browser SharedWorker or React Native worker now opens from the worker's local store at once, as `durability-tiers` documents. Before, it waited for the server's answer, with no time limit, while the worker's server link was up or connecting. This covers both `firstLoadRemoteWaitMs: 0` and a plain `tier: "local-first"` read, which reach the worker as the same read; reads with a non-zero first-load wait, and remote reads, still wait for the server. Thanks to Xelson for the fix.
- 4039611: A remote query in a browser tab (or any foreground over a worker or native relay) no longer hangs when its relay refuses the server, for example after the server's store was recreated (`authority_changed`), when the relay cannot mirror the server's catalogue, or when the relay's store holds writes made before it ever synced. The tab's `tier: "remote"` subscriptions now fail with the relay's refusal. In Node and the browser, a subscription the core rejects keeps the core error `code`: a changed authority fails with an `AuthorityChangedError` (detect it with `isAuthorityChangedError`), for subscriptions held directly as well as relayed ones. On React Native the refusal's code does not reach JavaScript yet (#5268): a refused remote subscription fails with a plain error, and the link stops with the refusal's reason as before. Local-first queries are not failed: they keep reading the worker's store, as when there is no server. A failed remote subscription stays failed: after `db.reconnect()` (or a store reset), open your `tier: "remote"` subscriptions again, for example by remounting the components that hold them. A `tier: "remote"` one-shot read on a refused link now fails with the refusal at once instead of waiting out its coverage budget.
- ba6e823: A read issued right after a large burst of writes no longer times out while the server is still working through them. The server answers a read after the writes made before it, so a backend's first `jazz.db` read after 50,000 inserts waited for all of them, and could fail with "Timed out waiting for query coverage". Two changes fix this. The server now applies a burst of one writer's commits in time linear in its size: matching the rows it sends back to the writer's commits had cost N² comparisons. A read's 15 s coverage budget also restarts each time one of the writes made before it settles, so it fails only when the server stops making progress, not because the server is busy. Writes made after the read don't restart it, and a read waits at most 150 s in total.
- f6d7839: Fix required includes (`requireIncludes`) admitting a row whose required related row the reader can't see: the row came back with an empty relation. Required relations now count only related rows the reader may read and that meet their own nested requirements, so such a row is left out, as it is when the related row doesn't exist.
- 2792555: Subscriptions and one-shot reads with a `limit` or `offset` now resume after a reconnect or reload like other reads: the server sends only the rows that changed or entered the window, instead of the whole window again.
- 9d979e0: `jazz.revokeUser(userId)` now also refuses a sync session that was still signing in when it ran (a tab reconnecting, or re-authenticating at its `expiresAt`). Before, such a session could be admitted on an `authenticate` answer read before the app ended the user's auth session, and stay connected as the revoked user, uploading their writes, until its `expiresAt`.
- 60bf425: React Native users signed in through the app's backend recover after their bearer expires: reconnecting a native worker whose credential the sync server refused first asks the app for its current bearer and hands it to the worker, instead of retrying with the expired one. Asking is bounded, so a bearer that never answers can't hold later reconnects. Thanks to Xelson for this fix.
- 3e1622a: React Native now tells a relay's refused upstream apart by its error code, as Node and browser clients do. When the server serves another authority history than the device's store, the client reports an `AuthorityChangedError` and the link reads `{ state: "offline", reason: "authority-changed" }`, not a bare "stopped". This raises the native relay ABI to 6, so ship a new native build with this release.
- 83ecc46: A React Native relay whose database refuses its upstream (for example, it cannot mirror the server's catalogue) now stops that connection and reports the refusal as a non-retrying upstream failure, with a warning in the log, instead of keeping a socket open that never syncs and reporting nothing.
- 1a0d90a: React Native devices whose store alpha.60 opened without the app's migrations recover. When the server refuses such a store (the new `store_opened_without_migrations` error code), a store holding no unsynced writes is rebuilt and syncs again from the server, with nothing for the app to do. One that does hold writes is kept, and `db.deleteClientStorage()` (which before did nothing on React Native) now deletes the account's native store, keeping the account, so the app can reset it; that drops those writes. See "Upgrading from alpha.60" in the docs.

  On React Native, `clearOnSignOut` and `logout({ wipeData: true })` now really delete the signed-out account's local store too (before, they did nothing there), closing every client of that account in the app first. Unsynced writes, and refused writes kept for retry, go with it.

- 94889ac: `RUST_LOG` now sets the level of any target it names in `createJazz` servers and the `jazz-tools` CLI. `RUST_LOG=jazz=debug` used to stay at info, because the built-in `jazz=info` default overrode it.
- 32d4b41: `select(...)` now accepts column names and partial selections in any order, for example `select("title", { content: { from: 0, to: 100 } })` or several range objects, and keeps every range. Selecting one column both by name and with a range, or with two ranges, now throws instead of silently picking one.
- f429353: Apply a serializable transaction wait's `timeoutMs` to a commit that has not returned its transaction ID yet, so a stalled commit no longer outlasts the timeout. A commit that fails still surfaces its own error unchanged.
- 3bebf9b: Writes no longer carry the device's clock as an explicit `$updatedAt`. The server stamps each write when it accepts it, so an edit made offline gets the `$updatedAt` and `$acceptedAt` of when it synced, history ordered by `$acceptedAt` ends with the current row, and a device whose clock runs fast is no longer refused with `client_clock_too_far_ahead`. Writes that pass `updatedAt` explicitly keep that time.
- 27ceef8: The session snapshot has a `localFirst` field: whether its client reads and writes through a local store (`client.db.isLocalFirst()`). The session publishes a new snapshot when it upgrades a thin client to local-first in place, so apps can show "offline support ready", or notice they are still thin, by subscribing instead of polling `db.isLocalFirst()`.
- 15e7586: In browsers, the `[jazz] slow query` warning is now one short line: the query's table, timings and index hint. Its query plan and SQL go to `console.debug` (DevTools' "Verbose" level) instead of `console.warn`, so end users no longer see them. Servers still log the full line.
- 038cbfd: Stop SQLite from re-preparing every cached read on each run. Rebinding a `LIMIT ?` parameter expired the statement, so live queries were parsed and planned again whenever they re-ran. Every engine connection now enables SQLite's query planner stability guarantee.
- 3ce9bc8: Opening a backend-authenticated session with no account on the device (`createJazzClient` in the browser, React Native and Expo) now waits at most 5 seconds for the backend's first answer about who is signed in, instead of up to the 30-second auth request deadline. A slower backend (cold-starting or hung) opens the session `signed-out`; the check keeps running, and the user is signed in when the answer arrives.
- c02f413: In the browser, `logLevel: "debug"` now logs sync traffic in the page's and the worker's consoles: each message between a tab, its worker and the server (its kind, the read it is about, what it carries and its size), and each subscription delivery with whether and how it settled. Native hosts don't map `logLevel` to these logs yet: a Jazz server started from Node reads `RUST_LOG` (`RUST_LOG=jazz::sync=debug`), and Node and React Native clients don't print them.
- dc8c94d: Thin clients now resend a write lost with its connection for at most 10 minutes after it was first sent. If no server answers within that window, the write ends as `outcome_unknown` instead of waiting to go out again, even while the client is offline. The authority no longer keeps the resend record of such a client's thin writes to latest-only tables forever: it drops it an hour after recording it, so storage stops growing with every such write. Thin writes to tables with history keep their record, which is also their history. Thin clients from earlier releases, which resend without a time limit, keep their records too, so a late resend from them is still applied only once. While servers are upgraded one by one, a thin write resent through a server on the other version can be applied twice: upgrade every server of an app together, or accept that for the rollout.
- e974262: Staging many writes in one transaction now costs time proportional to the number of writes: drawing a row id for a staged insert and repeating a session's unchanged claims no longer undo the transaction's applied writes, which made each write replay every earlier one (1,600 inserts took ~10 s, now ~0.2 s).
- 4d6f815: Keep a transaction's reads inside its lifetime. Reads run in the order they were started, see the writes staged before them, and share one serializable snapshot. Committing while a read started through the transaction is still pending now fails with a `not_observed` error and ends the transaction without publishing it, instead of publishing before the read answered. Await every transaction read before committing.
- 41f1d34: Apps that don't install the optional `ws` package build and run again under Turbopack (`next dev` and `next build` with Next 16): jazz-tools now loads `ws` with a literal import inside `try`, which Turbopack leaves to fail at runtime, where only the features that need `ws` notice (on Vercel, `next()` logs once and clients use the HTTP stream). Before, Turbopack failed every route that imported jazz-tools with "Module not found: Can't resolve 'ws'".
- 0012fc2: The app backend's sync route (`createJazz`) now reports a credential the client sent but that doesn't verify there (a JWT it can't verify, a malformed token, a backend client credential that doesn't match) as `invalid`, not `missing`: `db.getAuthState().error` and the session's auth status say `invalid`. A request with no credential still reports `missing`. A token with no signature refused by the Jazz server is reported as `invalid` too (its refusal message no longer says "missing").
- 6405515: `jazz-tools validate` no longer ends every unchanged-schema run with "Permission-only changes do not create schema hashes or require migrations."; it now says that schema.ts matches its latest snapshot and that permission changes never need a migration. `migrations create` no longer prints the note after generating a stub for a schema change, where it read as a diagnosis of that change. Thanks to @tobiaslins for reporting it (#4773).
- 42df91c: `vercel()` and `remote()`: the backend's own connection to the core opens only once the core's side has. On `vercel()`, a connection that fails before it opens (the core is stopping or restarting, or Vercel's router refuses the upgrade) is tried again once the core is awake, within the wake deadline. A backend read made while the core restarts, such as an auth adapter's during sign-in, now waits for the core instead of failing with `websocket closed (code=1006, reason=connection to the core failed)`.
- c09769c: `vercel()`: concurrent first requests on a cold deploy all open the store. An instance that loses the race to create the core's Sandbox ("A sandbox with the name … already exists") now waits for the winner's Sandbox, resuming it if needed, within the wake deadline, instead of failing its request with a 503.
- 57cbfd5: Breaking: `vercel()` takes a required `namespace`, which replaces `name`. A deployment's core is the Sandbox `jazz-<project>-<namespace>`. `namespace` is a string, or a function of the deployment's `{ environment, branch }`, where `environment` is `production`, `preview` or a custom environment's slug. `vercel()` without one throws when it is called, so `next dev` reports it too, and the error lists the usual choices:

  ```ts
  vercel({ namespace: ({ environment }) => environment }); // one core per Vercel environment
  vercel({
    namespace: ({ environment, branch }) =>
      environment === "production" ? "production" : perBranch(branch),
  }); // production's core and one per preview branch
  ```

  Migration: earlier versions created production's core and one core per preview branch by default. The second choice, with `perBranch` from `jazz-tools/backend`, keeps those exact Sandbox and Drive names, so your existing cores and their data stay as they are. `vercel({ name })` now throws, saying how to migrate. A name of the form `jazz-<project>-<rest>` becomes `namespace: "<rest>"`, where `<project>` is the project id lowercased with each run of other characters as `-` (`prj_AbC1` is `prj-abc1`). With the project id known, the error names the exact namespace. A name of any other form (`myapp-core`, uppercase letters, the raw `prj_…` id) can no longer be reached, and the error says so. Its data stays on that Sandbox and its Drive, but this version opens another core. If that affects you, open an issue (https://github.com/garden-co/jazz/issues/new): a small API, or a one-off rename of the Sandbox and Drive, can follow. A plain string namespace is one core for every environment, and only the environment that deploys first can use it, so give production and previews namespaces of their own. A preview without a Git branch (deployed from the CLI outside a Git checkout, or through the API) has no `perBranch` namespace, so return one of your own for it, e.g. `perBranch(branch) || "cli-previews"`. A namespace that is empty, or too long for Vercel's 128-character Sandbox names after the `jazz-<project>-` prefix, is refused with an error that says so. **Fixed:** on earlier versions, per-branch preview cores of branches whose slug is longer than about 4 characters failed when their Drive was created: Vercel caps Drive names at 64 characters, and the Drive was `<core name>-data`. A Drive name that would be longer is now shortened deterministically (the core name's first part and a hash of the whole), so those previews work. Every core whose Drive could be created before keeps its Drive name.

  Each store now logs one line, once per process, saying what it opened: `jazz: store vercel namespace "production" (core jazz-prj-…-production)`, `jazz: store sqlite at .jazz/local`, `jazz: store memory …` or `jazz: store remote at <url> (app <id>)`.

- 73a3e2e: The `vercel()` core's start script no longer writes "/proc/<pid>/cmdline: No such file or directory" to the Sandbox's `/data/server.log` on a Drive's first start or after the Sandbox stopped.
- 118d618: A session transition (sign in, sign out, user switch, `reauthenticate()`, close) no longer waits forever for a `<JazzProvider>` view that never acknowledges it, such as one suspended behind React Suspense. After 5 seconds the session moves on without that view, warns naming it, and doesn't wait for it again until it renders the session again.
- d90d3e6: Fix writes and queries failing under `vite dev` on Vite 6 and 7 with `optimizeDeps: { exclude: ["jazz-wasm"] }`. The local-first client started, but every insert and query then failed with `CompileError: WebAssembly.instantiate(): expected magic word 00 61 73 6d`. The dev server had pre-bundled Jazz's browser worker too, so the worker loaded index.html as its WASM. Jazz now asks the dev server for the worker as a worker entry, which it serves from the package's own files.
- 0d98759: The local-first client now starts under `vite dev` on Vite 6 and 7 with the documented `optimizeDeps: { exclude: ["jazz-wasm"] }`. Those versions pre-bundle jazz-tools and pointed its browser worker at a path the dev server answered with index.html, so the client stayed thin unless `jazz-tools` was excluded too. When Jazz runs from Vite's dependency pre-bundle, it now has the dev server load the worker from the `jazz-tools` package. Keeping `jazz-tools` in `optimizeDeps.exclude` still works. Other bundlers and production builds are unchanged.
- fec8eb9: A page that sets its own `window.__jazz` no longer breaks Jazz's auth flows. Before, the browser session refused it (`window.__jazz is reserved for Jazz`), so `linkDeviceAccount()` and the upgrade to local-first failed on such a page. Jazz now leaves the app's global as it is, warns once on the console, and works without its page handle (`window.__jazz.status()`, `waitForSync()`, `clearStorage()`); rename your own global to get the handle back.
- Updated dependencies [56b3e92]
- Updated dependencies [1324b9b]
- Updated dependencies [3e1622a]
- Updated dependencies [83ecc46]
- Updated dependencies [1a0d90a]
- Updated dependencies [4d6f815]
  - jazz-wasm@2.0.0-alpha.62
  - jazz-rn@2.0.0-alpha.62

## 2.0.0-alpha.61

### Minor Changes

- 5883219: **One session object for auth, and device accounts.** Now that your backend decides who is signed in, a client has one auth object: the **session**. `createAccountManager`, account handles and the second session type are gone from the public API.
  - `createJazzClient(config)` resolves to a `JazzSession` once it started. `<JazzProvider config={…}>` (or `session={…}`) owns or shows one in React, React Native, Expo, Vue, Solid and Svelte, and `useJazzSession()` (Svelte: `getJazzSession()`) reads it anywhere below, including the `signedOut`, `loading` and `error` views.
  - `session.db` is the signed-in user's Db. It throws, naming the status, while there is none; read it again after a sign-in or sign-out (a Db kept from before throws `DbReplacedError`).
  - **Device accounts** are accounts whose key lives on the device: how an app lets people start as guests, and a local-first friendly way to sign in that works offline. `createDeviceAccount()`, `linkDeviceAccount()` (keep its data when the user signs up), `exportDeviceKey()` / `restoreDeviceAccount(key)`, and `initial: "device"`. On the backend, `acceptDeviceAccounts` (was `acceptLocalFirstAuth`).
  - `localFirst: "now"` (with the `client` loader) opens the local-first client straight away, on a first visit too, for apps that must work offline from the first render or use `db.transaction`. The default, `"background"`, keeps starting thin and upgrading in the background. This replaces opening a local-first Db yourself with an account.
  - `snapshot.user` is `{ accountId, kind: "device" | "backend", identity: { issuer, subject }, claims }` for whoever is signed in (a device account too), or `null`.
  - A failed operation that leaves the client usable keeps the session `ready`, with `error` and `recovery` set. `status: "error"` now means there is no usable client. `retry()` repeats the failed operation (`recovery: "action"`) or reopens the account (`"session"`).

  Migration:

  | Before (alpha.60)                                                                                         | Now                                                                                                                                          |
  | --------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
  | `createAccountManager(config)` + `createDb({ ...config, account })`                                       | `const session = await createJazzClient({ ...config, initial: "device" }); session.db`                                                       |
  | `createJazzApp(config)`                                                                                   | `<JazzProvider config={config}>`, or `await createJazzClient(config)`                                                                        |
  | `<JazzProvider serverUrl="/jazz" …>` (config as props)                                                    | `<JazzProvider config={{ serverUrl: "/jazz", … }}>`                                                                                          |
  | `<JazzProvider config={{ …, account }}>`, `JazzSvelteProvider`                                            | `<JazzProvider config={…}>` (no `account`); a client you opened: `<JazzClientProvider client>` (Svelte: `<JazzSvelteClientProvider client>`) |
  | `<JazzSessionProvider session={s}>`                                                                       | `<JazzProvider session={s}>`                                                                                                                 |
  | `fallback` (session providers)                                                                            | `loading`, `signedOut`, `error`                                                                                                              |
  | `useJazzAuth()`, `useJazzSessionOwner()`                                                                  | `useJazzSession()` (Svelte: `getJazzSession()`)                                                                                              |
  | `session.reauthenticate()`, `loginWithBackend()`                                                          | `session.refresh()`                                                                                                                          |
  | `session.logout()` / `dispose()`                                                                          | `session.signOut()` / `close()`                                                                                                              |
  | `createLocalFirst()`                                                                                      | `createDeviceAccount()`                                                                                                                      |
  | `restoreLocalFirst(secret)`                                                                               | `restoreDeviceAccount(key)`                                                                                                                  |
  | `linkWithBackend()`                                                                                       | `linkDeviceAccount()`                                                                                                                        |
  | `exportLocalFirstSecret(snapshot.account)`                                                                | `session.exportDeviceKey()`                                                                                                                  |
  | `initial: "local-first"`                                                                                  | `initial: "device"`                                                                                                                          |
  | `linkGuestOnSignUp`                                                                                       | `linkDeviceAccountOnSignUp`                                                                                                                  |
  | `snapshot.account?.id`                                                                                    | `snapshot.user?.accountId`                                                                                                                   |
  | `user.id` (your backend's user id)                                                                        | `user.identity.subject`                                                                                                                      |
  | `sessionActions.createLocalFirst()` etc.                                                                  | the same operations on the session itself                                                                                                    |
  | `useLocalFirstAuth`, `LocalFirstAuth`, `BrowserAuthSecretStore`, `ExpoAuthSecretStore`, `AuthSecretStore` | device accounts on the session (`exportDeviceKey`, `restoreDeviceAccount`)                                                                   |
  | `useAccountState`, `accountState`, `createAccountState`                                                   | `useJazzSession()` / `getJazzSession()`                                                                                                      |
  | `acceptLocalFirstAuth` (backend)                                                                          | `acceptDeviceAccounts`                                                                                                                       |
  | `createDb` (`jazz-tools`, `jazz-tools/react-native`)                                                      | `createJazzClient(...)` then `session.db`                                                                                                    |
  | `Jazz.layer({ …, account })` (`jazz-tools/effect`)                                                        | `Jazz.layer(config)` opens a session (pass `initial: "device"`), or `Jazz.layerDb(session.db)`                                               |

  `<JazzProvider>` refuses the old shapes (config as its own props, `fallback`, a config with an `account`) with an error that names the new one. This also fixes a client config without `serverUrl` meaning `"/jazz"` in the account manager but "local" in the Db (#5113): there is one config now, resolved in one place.

- 319a724: Breaking: the framework providers no longer try to open the Inspector overlay in development, and their `autoAttachDevTools` prop is gone. That auto-attach only ran when the removed Jazz bundler plugins had set `VITE_JAZZ_INSPECTOR` or `NEXT_PUBLIC_JAZZ_INSPECTOR`, so since alpha.60 it never did anything. TypeScript now rejects the prop, and at runtime React's and Solid's `JazzProvider` and `JazzSessionProvider`, Solid's `JazzClientProvider`, Svelte's `JazzProvider` and `JazzSvelteProvider`, and Vue's `JazzProvider`, `JazzClientProvider` and `JazzSessionProvider` throw when it is set: remove it. To show the overlay, call `mountInspector(db)` from `jazz-tools/inspector` in development.

### Patch Changes

- 71f9e5d: Fix the server spending CPU exponential in the policy depth when a read policy has several `exists` arms that lead back to the same tables. Each row read walked the whole tree of arms, about 11,000 policy checks per row for a policy with three arms on two tables. Each table and depth is now followed once, so the work per row grows with the rows its read rests on, not with the number of arms to the power of the depth.
- a48358c: The local-first client now fails at once with a `BrowserWorkerScriptLoadError` when its browser worker script doesn't load, instead of staying thin after a silent 10 s timeout. The error names the cause: under `vite dev` on Vite 6 and 7, pre-bundled jazz-tools points the worker at a path the dev server answers with index.html. To fix that, add `"jazz-tools"` to `optimizeDeps.exclude` next to `"jazz-wasm"`, or upgrade to Vite 8. For a `runtimeSources` worker URL, the error says what the server answered (for example, an HTML page).
- 149279c: `clearOnSignOut` in the browser no longer wipes a store another tab still has open. Tabs of one account share its local storage: a sign-out now closes this tab's client and wipes only once no other tab has the account open, so a tab that signs out of Jazz while another tab is still signed in (offline, say) leaves that tab its data and unsynced writes, and the last tab to sign out wipes. A tab following a sign-out from another tab no longer races that tab's wipe and ends in an error. The wipe's warning now counts every unsynced write it removes, whichever tab made it.

  Also, `db.deleteClientStorage()` no longer fails with "incompatible persistent browser configuration" when the `Db` hasn't read or written yet, or when another tab holds the store under another sign-in (a guest who signed up in this tab): it waits for that tab to follow or close, and fails with a `StoreHeldByAnotherTabError` after 30 seconds.

- fe5f003: With `clearOnSignOut`, a tab still open as a device account (a guest) that another tab linked to a newly signed-up user now signs out once that user signs out, and wipes its storage as a sign-out does, instead of staying open as their account until it reloads. It notices through the account store's `storage` event and on its next backend check.
- ed7f16d: A browser tab whose shared-worker connection failed now closes that connection and lets go of its page lock as soon as the failure is seen, so the worker no longer counts the dead connection as a live tab until the page goes away. A tab that reported `held-by-another-tab` and is then refused for another reason (for example an older deploy's schema) now reports that refusal instead of still showing `held-by-another-tab` (an unresponsive worker on a retry doesn't clear it). The `StoreHeldByAnotherTabError` docs now say that a failed wait doesn't resume when the tab joins: its writes still go through, so call `wait()` again then.

  `linkDeviceAccount()` without a device account to link (signed out, or already signed in through the backend) now rejects with an `AccountAuthError` with code `local_first_account_required` and a message that points to `refresh()`, instead of "Linking requires a logged-in account". The `DbReplacedError` message now tells React users to read the Db with `useDb()` instead of keeping an earlier one.

- 2f1404c: Viewing data as a user in the Inspector, `jazz-tools inspect --as` and the MCP server's `as` can now include that user's session claims, so policies that read `session.claims` answer as they would for that user. Use `--claims '<json>'` in the CLI, `claims` in MCP tools, and the "with claims" field in the Inspector (deep links carry them too). Without claims a view-as runs as a session with none, which used to give empty or refused answers silently; now, when the app's permissions read claims, the answer carries a `warning` and the Inspector shows "no claims".
- 8e1e314: `jazz-tools inspect login` now waits for the person to approve. It used to exit right after printing the approval URL, so the browser's hand-back to the terminal was refused and no token was stored.
- e9c02a3: The Inspector page now answers at `<basePath>/inspect` as well as `<basePath>/inspect/`, instead of redirecting to the slash. Next.js redirects `/jazz/inspect/` to `/jazz/inspect` by default, so the two redirects looped forever and the Inspector was unreachable in a default Next.js app.
- 00f2efc: The Inspector UI now works on Vercel. The backend read the UI's files from disk next to its own code, and Next.js's output file tracing never copied them, so a deployed app answered "This jazz-tools build has no Inspector UI" at `/jazz/inspect/`, which also took out the agent approval page. jazz-tools now carries the UI as a module the backend imports, so it ships wherever the code does.
- 509960a: Inspect and change an app's data through its own backend. A new `inspect` hook on `createJazz` decides who may do so. It grants unlimited access to every row, so gate it with your hosting provider's login or an SSO proxy in production. The backend serves the Inspector at `<basePath>/inspect/` and a JSON API at `<basePath>/inspect/api`. Agents use `jazz-tools inspect` or `jazz-tools inspect mcp` with a token a person approves in the browser. Every answer links to the Inspector, open on the same rows. `db.getSyncStatus()` now also says since when the oldest write has waited (`oldestPendingAt`), how many writes the server rejected (`rejected`), and the latest rejection or link failure with its time (`lastError`). In a browser, `window.__jazz.status()` and `window.__jazz.waitForSync()` report the same for the page. For a local-first page, `mountInspector(db)` from `jazz-tools/inspector` docks an Inspector of the page's own Db, loaded from `<basePath>/inspect/embedded.html` on the same origin.
- 969a659: Fix large values (`s.bytes()`, long text) never arriving on a local-first client for a row it may read only through a grant made after the row's last write, such as a share row in an `exists` policy. The server checked the chunks against the policy as of the row's version, when no grant existed yet. It now serves the row's current version to anyone who may read the row now. Earlier versions are still checked as of their own position, and losing access still takes effect at once.
- ee3a7d8: `acceptDeviceAccounts` is recognised when another copy of `jazz-tools/backend` made it (Next dev evaluates the backend per route, and `createJazz` shares one Jazz per store across copies), so guests no longer get 500s once a second route loads. An `authenticate` answer that is neither `null`, `acceptDeviceAccounts(request)` nor `{ userId: string }` now fails with an error that says so, instead of a 422 "missing field `subject`" from the core.
- 0536736: `createPolicyTestApp` now publishes the schema versions and migrations the app ships, as `createJazz` does, so policy tests keep working after an app's first migration instead of failing with "stores otherwise than its upstream".
- 857c33e: **Breaking (alpha):** `createJazz`'s `authenticate` must return `expiresAt` with the user: when that answer stops holding, in Unix seconds (your session's expiry, or its token's `exp`). `fromJWT` returns the token's `exp`. A missing, non-finite or millisecond `expiresAt` throws an `AuthenticateExpiresAtError` naming the fix. `recheckSeconds` is removed (passing it throws): Jazz no longer replays the opening request from a timer, outside your framework's request scope.

  Instead, a sync connection lasts until its `expiresAt`, and at most `sessionTtlSeconds` (one hour by default), so a sign-out elsewhere, a ban or a changed role reaches open connections within that. Shortly before then, the server asks the client to connect again, and `authenticate` runs on that new request with the client's current cookies, so `cookies()`, `withAuth()` and `auth()` work. For the same user the client swaps connections without the app seeing any change. Changed claims take effect on the new connection, and a user no longer signed in is refused and signed out. `jazz.revokeUser(userId)` ends a user's open connections on this instance at once, for sign-out handlers and session-revoked webhooks. Device accounts (guests) are let in anew every `sessionTtlSeconds`.

  In the browser, the windows of one browser ask your backend who is signed in one at a time and share the answer. Before, several windows waking at once could race a single-use refresh token in auth middleware and lose the session. The docs now say to keep auth middleware off Jazz's routes. `createJazzClient({ onSignedOut })` is called before a confirmed sign-out; returning `"keep"` stays signed in.

  A sign-in or sign-out that fails while its client still works (offline, a storage wipe the worker couldn't start) now leaves the session `ready` with that client and the error, instead of `error` with no client. A sign-out whose teardown already began still ends `signed-out`.

- 85c04cb: React Native subscriptions receive rows whose large values the native relay fetches from the server. Chunks that arrive at a relay serving sessions now trigger the tick's second serving pass, so the subscriptions that waited on them get their delta in the same tick instead of waiting for one that a relay ticking on demand never runs.
- 46b93cf: A visible tab whose sync connection is refused (after `jazz.revokeUser`, or a credential the server no longer accepts) now signs its user out at the second signed-out answer from your backend, about two seconds after the first, instead of waiting another 30 seconds. Until then its sync status reads `offline: auth`. `onSignedOut` is still asked first, and a background tab still waits for focus before signing out.

  A thin client signing out while the server refuses its sign-in no longer hangs in `transitioning` when it has a write waiting to upload. Waiting for writes before the sign-out now fails as soon as the server refuses the sign-in, since nothing renews the credential of a client that is stopping. The sign-out then goes through and logs how many writes it dropped, and those writes end with `ThinRequestNotSentError`, whose message says the server refused the sign-in (not a timeout). `db.waitForSync()` still waits through a refusal, since the app may sign the user in again.

  The same holds when a session moves on from a refused client in other ways: signing a user in again, switching users, or replacing the client no longer fails or leaves the old client open because its writes can't upload. Jazz stops it and logs how many writes it dropped (or kept on the device).

- 5be4fd9: Fix React Native clients reading no rows from a server with schema history. The native relay opened its store from the current schema alone, so it stored columns under different names than the server. It now receives the migrations the app ships, as Node and browser clients do. This raises the native relay ABI to 5, so a JavaScript bundle needs a native build from the same release.
- 499b1b4: Session fixes from the alpha.61 adopter round:
  - `createJazzClient()` without a config, and a config option it doesn't take (`auth`, `guest`, a typo), are refused by name, listing the options it takes; for likely old names the error says what replaced them. Before, a missing config failed with `Cannot read properties of undefined (reading 'appId')` and unknown options were ignored.
  - When the backend's `authenticate` names a user without a valid `expiresAt`, the browser now gets the code `authenticate_expires_at_missing` and a client error naming the fix (also logged once on the console), instead of a bare 500 reported as "Jazz could not ask your backend who is signed in". The response carries nothing of what `authenticate` returned; the backend log keeps the detail.
  - `<JazzProvider>` (React, React Native, Expo, Vue, Solid, Svelte) renders a `closed` view, nothing by default, once its session is closed, instead of its `loading` view forever.
  - `window.__jazz` is reserved for Jazz's page handle. A `window.__jazz` the app set itself is refused by name when the session starts (and when a Db opens), instead of failing at the local-first upgrade with "Cannot add property clearStorage, object is not extensible".
  - `session.refresh()` that can't ask the backend both rejects and shows the failure on the snapshot (a usable client stays `ready`, with `error` and `recovery: "action"`); now documented and covered through the real backend-user path.
  - For one release, the names alpha.61 removed are exported as stubs that throw when used, naming the replacement (`[JAZZ_API_REMOVED]`), instead of a bundler's guess at a similar name: `useJazzAuth`, `useJazzSessionOwner`, `useAccountState`, `accountState`, `createAccountState`, `createJazzSessionState`, `createAccountManager`, `AccountManager`, `createDb`, `createJazzApp`, `exportLocalFirstSecret`, `useLocalFirstAuth`, `createUseLocalFirstAuth`, `LocalFirstAuth`, `BrowserAuthSecretStore`, `ExpoAuthSecretStore`, `expoAuthSecretStore`, `JazzSessionProvider`, `JazzSvelteProvider` and `acceptLocalFirstAuth`, each from the entry points that exported it in alpha.60. Editors show them as `@deprecated`, with the replacement, and a call with arguments doesn't type-check (one without still does). They are not working aliases.
  - Jazz Classic errors (`JAZZ_CLASSIC_API_REMOVED`) name the Jazz 2 place to start where there is one: `useAll` / `useOne` for `useCoState`, the session (`useJazzSession()`) for `useAccount`, `<JazzProvider config>` for the Classic providers, tables for `co` / `CoMap`, and so on.

- 1446310: A streaming write (`insertStreaming`, `updateStreaming`, `upsertStreaming`) still in flight when the thin client upgrades to local-first now finishes on the thin runtime before that runtime stops, and its value lands intact. Before, the upgrade closed the thin runtime under the stream, which failed with `ThinConnectionLostError: the thin runtime is closed`. A shutdown the app asks for afterwards (a sign-out, an account switch, a close) is never held by such a stream: the stream is cut off and fails with a `ThinConnectionLostError` that says why and that the value was not written.
- b84d7c7: `vercel()` store: device-account guests (`initial: "device"`) now sync. The Sandbox core ran with local-first auth off, so it refused every guest (`offline`, reason `auth`, not retrying), and a guest's sign-up then failed to link with a `link_refused` that blamed the user for having another account. The core now admits guests, still only those your `authenticate` lets in with `acceptDeviceAccounts`. A core started by an older version is restarted by the first deployment of this one. If a core still refuses guests, the backend logs why (once), and linking fails with `local_first_auth_disabled` (retried later; the guest and its data stay on the device). A send to an HTTP stream session that has already ended is answered `410 stream session ended: <reason>`, no longer with a 404 suggesting sticky routing.
- 630d967: `vercel()` store: a request that reaches a core while it stops or restarts no longer fails. When Vercel's router answers for the Sandbox itself (`x-vercel-error`, e.g. `SANDBOX_NOT_LISTENING`), the request never reached the core: the backend wakes the core (health check included) and sends it once more. This covers the backend's own requests too, such as the schema fetch while the store opens. A dropped connection to the core makes the next request check the core again, instead of trusting it for up to 10 s. The "no Blob store is connected" warning is now logged once per process, not once per Next.js route that opens Jazz.
- cd66c32: `jazz.next()` on Vercel without the optional `ws` package now logs one clear error at startup ("next() on Vercel needs the ws package: npm install ws") and answers sync sockets with the HTTP stream signal (426 + `x-jazz-stream`) instead of a 500 per upgrade, so clients switch to the HTTP stream at once. A Node backend client (`createJazzClient({ credential })`) now falls back to its main backend's HTTP stream the way a browser does, and a socket that fails otherwise reports its upgrade's HTTP status (e.g. "answered with HTTP 500") instead of a bare "websocket transport error".
- Updated dependencies [5be4fd9]
- Updated dependencies [328c080]
  - jazz-rn@2.0.0-alpha.61
  - jazz-wasm@2.0.0-alpha.61

## 2.0.0-alpha.60

### Major Changes

- 79b143e: Rename exclusive transactions to serializable transactions. `db.exclusiveTransaction(...)` is now `db.serializableTransaction(...)`, `db.beginExclusiveTransaction()` is now `db.beginSerializableTransaction()`, the Effect `jazz.exclusiveTransaction` is now `jazz.serializableTransaction`, `ExclusiveWriteResult` and `ExclusiveWriteHandle` are now `SerializableWriteResult` and `SerializableWriteHandle`, and the transaction kind `"exclusive"` is now `"serializable"`. A conflict rejection now has the code `"serialization_conflict"` instead of `"exclusive_conflict"`. The error for reads that are not supported yet now says "is not supported in serializable transactions yet". In Rust, `Db::exclusive_tx` is now `Db::serializable_tx`, and `ExclusiveTx`, `ExclusiveTxOps` and `ExclusiveTxRef` are now `SerializableTx`, `SerializableTxOps` and `SerializableTxRef`. The core Rust names follow: `TxKind::Exclusive` is now `TxKind::Serializable`, `RejectionReason::ExclusiveConflict` is now `RejectionReason::SerializationConflict`, `node::Error::UnsupportedExclusiveRead` is now `node::Error::UnsupportedSerializableRead`, `open_exclusive*` and `commit_exclusive*` are now `open_serializable*` and `commit_serializable*`, `Snapshot::exclusive_base` is now `Snapshot::serializable_base`, and `ViewCompleteExclusiveCoverage` is now `ViewCompleteSerializableCoverage`. The raw `writeState` JSON from the napi, wasm and React Native bindings now spells the conflict fate `SerializationConflict` instead of `ExclusiveConflict`. Only the names changed: validation, conflicts, and stored and synced data are the same, and the old names have no alias.

### Minor Changes

- c6cf029: Breaking: a client session takes no `appId`, and passing one now throws. The app id belongs to your backend's store (`remote({ appId })`, or the id a `sqlite()`, `memory()` or `vercel()` store keeps), and a browser or app client is scoped by its `serverUrl`. `createJazzClient`, `createJazzApp`, the framework providers (including Vue's `JazzProvider`, which drops its `appId` prop) and the React Native and Expo sessions now refuse one with an error that says where it goes. An app whose local-first users were created under an app id keeps them with `scope: "<that app id>"`; `useLocalFirstAuth` takes `scope` in place of `appId` too. The hero examples read `JAZZ_APP_ID` on the server only, and the examples E2E gate sets that instead of a public `<prefix>JAZZ_APP_ID`.
- 869a0da: Add optional `dependsOn` declarations to column transforms. Read callbacks receive stored dependency values; write callbacks receive app-facing dependency values, with missing values fetched automatically. Selections keep their public shape, and subscriptions recompute when dependencies change.

  Transform callback or dependency lookup failures prevent an explicit transaction from committing, even if the application catches the error. A caught synchronous input validation error before staging does not, by itself, invalidate the transaction.

- 1e46bc8: `createJazz` refuses local-first guests unless your `authenticate` lets them in. Return `acceptLocalFirstAuth(request)` (from `jazz-tools/backend`) for the signed-out requests you want guests to make:

  ```ts
  authenticate: async (request) => {
    const session = await auth.api.getSession({ headers: request.headers });
    return session ? { userId: session.user.id } : acceptLocalFirstAuth(request);
  },
  ```

  An app with no sign-in, where every browser is a guest, passes `authenticate: acceptLocalFirstAuth`. A refused guest's sync session fails as an auth failure, and its data stays on the device. An open guest session ends once `authenticate` stops accepting guests, at the next `recheckSeconds` check. A request that `authenticate` names as a user is that user's, never a guest's. `startTestJazz` keeps letting guests in; pass `guests: false` to test the refusal.

- 5d3b5cf: Backend writes no longer create accounts implicitly. A user gets an account from a client sign-in, a guest link, or the new `jazz.createAccountFor(userId)`. `forReqUser` and `withAttribution` throw `NoJazzAccountError` (code `no_account`) for a user without one, and `accountFor` returns null. In Effect, `JazzBackend.forReqUser` / `withAttribution` fail with `JazzNoAccount`, and `JazzBackend` gains `createAccountFor`. A browser whose remembered user has lost their account on the core (a reset dev store) signs them in again instead of retrying sync forever.
- b4f6576: Add `s.computed(callback)` alongside relationships in `s.table`'s second argument for virtual, read-only columns with inferred row types and automatically discovered dependencies. Computed fields use app-facing values, work in selected reads, includes, relationship hops, transactions and subscriptions, and add no stored columns. Existing `.transform({ from, to })` columns remain stored and writable.

### Patch Changes

- 06f7918: A client scoped to an alpha.59 app (`createJazzClient({ scope: "<alpha.59 app id>" })`, or `<JazzProvider scope="…">`) now finds each local-first guest's alpha.59 account on its device by itself, so guests keep their accounts after the upgrade. The alpha.59 entry is left in place, so a rollback still finds it.
- ac1e701: Self-hosted alpha.59 servers can move their data to this release. Download `jazz-alpha59-alpha60-export-<platform>` and `jazz-alpha59-alpha60-import-<platform>` (Linux x64/arm64, macOS arm64) from this release's GitHub assets, checked against `jazz-alpha59-alpha60-export.sha256` and `jazz-alpha59-alpha60-import.sha256`, and export the stopped server's data dir with the exporter, then run `jazz-alpha59-alpha60-import import --dump <dump> --data-dir <new dir> --app-id <app id>` and `jazz-alpha59-alpha60-import verify` with the same flags. The import keeps every row with its authors and timestamps, the accounts, and the active schema and permissions, and links each user's existing identity to the `createJazz` identity their backend will use, so returning users keep their accounts. Permissions that use alpha.59's `session.user.account` and `session.user.identity` come over as `session.user` and `session.identity`. `--app-id` must be the app id the alpha.59 server ran as, spelled exactly as it was.
- 6828000: The Jazz server now reads the query indexes of stored tables from storage by key and keeps only a bounded cache of them in memory, instead of holding every indexed row. The cache's budget is a quarter of the container memory limit (or `JAZZ_QUERY_CACHE_BUDGET_BYTES`). When resident memory passes 80% of the limit, the budget steps down gradually, and queries read more rows from storage. It stops lowering when that does not free memory, and grows back once memory frees up. Set `JAZZ_STORED_ARRANGEMENTS=0` to hold the indexes in memory as before. Clients are unchanged and keep holding their indexes.
- 4eb7492: `jazz.attach(server)` no longer opens the store, so a main backend whose `remote()` core is down at start keeps running instead of crashing on a bare "fetch failed". Until the core is reachable, Jazz routes and sync sockets answer 503, the server log names the core's URL, and the next use after the backoff tries again. `attach()` takes the server types Hono's `serve()` returns (an HTTP/2 server without HTTP/1 is refused with an error, since it has no WebSocket upgrades), and Jazz's sync sockets no longer reach the server's other upgrade listeners, which kept a custom Next.js server from syncing over WebSockets.
- 1c9f250: Auth state now reports a revoked account identity as its own `"revoked"` failure reason. Accounts no longer try to renew a revoked identity; they stay unauthenticated so the app can sign the user out.
- d0262b9: A client whose server's store was recreated (a deleted dev data directory, a restarted in-memory server, a new environment behind the same URL) no longer stays silently stuck. The core refuses that server with a typed `authority_changed` error: `db.getSyncStatus().link` becomes `{ state: "offline", reason: "authority-changed" }`, remote subscriptions end with it, and `wait({ tier: "global" })` and `waitForSync()` fail fast with an `AuthorityChangedError` (detect it with `isAuthorityChangedError`) instead of hanging. Offline writes are kept locally and are no longer uploaded into the new server's history. Nothing is reset automatically: call `db.deleteClientStorage()` (or delete the client's data directory in Node) to sync with the new server. Servers now mint their authority namespace when the store is opened, so a backup taken before any client connected restores to the same authority.

  Any upstream link the core refuses now stops sync instead of keeping a socket open that nothing syncs over: besides a changed authority, this covers a stranded store and a server catalogue this client cannot mirror (for example a column type mismatch). Those show as `{ state: "offline", reason: "stopped" }` and are retried only by `db.reconnect()`.

  A client that reconnects with unsynced writes now uploads them after the server's welcome instead of with its join, which costs one extra round trip.

  This is verified for clients that hold the server link themselves (Node and the core). In the browser, where tabs sync through a shared worker, the tab path is unverified: a tab's `global` waits are not yet told about a refusal its worker received and may keep waiting.

  Rust: `jazz::db::ErrorCode` has a new variant, `AuthorityChanged`, so exhaustive `match`es on `ErrorCode` need a new arm.

- fbab0f6: `createJazz` with a `remote()` store now waits for a hibernated Jazz Cloud app to wake instead of failing its start with `Backend admission failed (503)` or a timeout. Admission retries gateway and not-ready answers (`502`, `503`, `504`), network failures and stalled attempts with jittered backoff, honouring `Retry-After`, for up to three minutes (the cloud gateway's own hold); any other answer, such as `401` for a wrong secret, still fails at once, as does a malformed server URL or secret. Backend clients that connect to your main backend with a `credential` wait the same way.
- 224fae1: A backend client's `session.close()` (from `createJazzClient` in `jazz-tools/backend`) now uploads the writes it holds before it closes. Before, a script that inserted rows and then closed exited cleanly with none of them on the server. It waits up to 10 seconds, or as long as `close({ timeoutMs })` says; `timeoutMs: 0` closes at once. It stops waiting early when the server refused this client or it is offline for good. Writes still not uploaded then are handled by the driver: a `persistent` driver keeps them and uploads them when the client opens again, so `close()` only warns. With the `memory` driver they are lost, so `close()` still closes, then rejects with an error that says how many writes were lost and why (with `timeoutMs: 0` it warns instead). Writes the server rejects are reported as before. `process.exit()` with writes still pending still loses them, so close the session or await `db.waitForSync()` first.
- f4d0340: A trusted backend client can act for a user: `client.forUser(userId)` on a `createJazzClient` from `jazz-tools/backend`, opened with a credential the main backend trusts as `"backend"`, returns the database as that user, like the main backend's `jazz.forReqUser(request)`. Writes carry the user's identity and are checked against their permissions. A user with no account yet gets a `NoJazzAccountError`.
- 2b457ce: createJazz: backend clients. A machine outside your main backend can sync through its `/jazz` with its platform's OIDC token. List each trusted workload in `backendClients` with `trustWorkload({ issuer, audience, claims, as })`. With `as: "backend"` it is a trusted machine and syncs with the main backend's authority. With a function from the token's claims to a user it is a scoped machine and acts as that user, with that user's permissions. In Node, pass the token, or a function that returns a fresh one, as `createJazzClient({ credential })`: the session opens as whatever the main backend trusts the token as. createJazz no longer forwards a request's `Authorization` header to the core.
- 4d0e355: **Breaking:** your app's backend runs Jazz with `createJazz`, which holds the core's secrets and asks your `authenticate` who each request is. The Node path that connected to a core directly with its backend secret is gone:
  - **`createJazzClient` from `jazz-tools/backend`** refuses `initial: { backendSecret }`, pointing to `createJazz`. It stays for backend clients, which connect to your main backend with a `credential` (see Backend clients). The browser and React Native `createJazzClient` no longer accept a backend secret as `initial` either; `initial` is `"local-first"` or `"signed-out"`.
  - **External JWT verification in Node.** `createJazzClient` no longer takes `jwksUrl`, `jwtPublicKey`, `jwtIssuer` or `jwtAudience`, and refuses them as not supported; the `BackendJwtPublicKey` type and `resolveRequestSession` are no longer exported. Verify your identity provider's tokens in `createJazz`'s `authenticate` with `fromJWT({ jwksUrl, issuer, audience })`, and `jazz.forReqUser(request)` acts as the user it names. Local-first guests' bearer tokens are still verified.
  - **`jazz-tools/effect/backend`.** `JazzBackend.layer` takes `createJazz`'s options (or use `JazzBackend.layerJazz(jazz)` for a Jazz you already created); `forReqUser` and `forCurrentReqUser` act as the user your `authenticate` names. `JazzBackend.forAccount` is gone.

    The rest of the Effect backend service changed with it: `JazzBackendService.session`, `.client` and `withAttributionForRequest` are removed; `withAttribution` takes a `Request`; `JazzBackend.fromSession`/`layerSession` are now `fromJazz`/`layerJazz`; `forReqUser` and `forCurrentReqUser` take only a `Request` (no `RequestLike` or options); `BackendRequestOptions` and `BackendRequestAuthConfig` are no longer exported.

  - **`becomeBackend` is removed** from sessions (all frameworks' session actions), from `AccountManager`, and `"becomeBackend"` from `JazzSessionOperation` and `AccountOperation`. A process becomes your app's backend only by running `createJazz`.

- a57a924: `remote()` takes one secret: `remote({ url, secret })`, the app's admin secret, replaces `remote({ url, adminSecret, backendSecret })`. Or pass `remote({ url, backendCredential })`, a function `createJazz` calls for each request and socket, such as one that returns your platform's OIDC token for a sync server started with `--trusted-workload-*`. The backend presents the credential in `X-Jazz-Backend-Credential` on every request and WebSocket upgrade to the core and states the access it needs in `X-Jazz-Backend-Access`. A browser's sync session reaches the core only after the backend admits its prelude, so a guest's session never gets more than its own token grants.

  jazz-tools server: a server with an admin secret also accepts it as `X-Jazz-Backend-Credential`, with the access stated in `X-Jazz-Backend-Access` (`backend` or `admin`). Secrets a request or prelude offers itself don't count next to a credential. Requests without a credential work as before. Backend access through the credential works even on a server with no backend secret configured.

  Upgrade the sync server first. A backend on this jazz-tools version presents the credential on every request, and a sync server older than this release refuses those requests. Jazz Cloud is upgraded before this jazz-tools release ships.

- 7b4967f: A backend's own `jazz.db` no longer loses its link when the backend does a burst of synchronous work right after the link opens. Inserting 20,000 rows in a loop held the event loop for several seconds, so the link's handshake missed the server's 2 s deadline and the first read after the inserts failed with "websocket closed". The link from `jazz.db` to the server in the same process now has no handshake deadline; links from the network keep it.
- 02aee10: A session that follows the app's backend (`createJazzClient` in the browser, React Native and Expo, and `JazzProvider` with `serverUrl`) no longer reports `signed-out` before the backend has answered who is signed in. With no account on the device, it now waits for that first answer, so a returning user goes from loading straight to ready instead of briefly seeing the app's `signedOut` screen on every page load or app launch.
- 18a2880: Keep a browser or native session's published states consistent while it follows your backend. A device now remembers the user your backend signed in (their account, identity and claims, never a credential) and reopens them on reload, offline too, instead of starting a fresh guest with `initial: "local-first"` each time; their claims refresh when the backend's first answer differs. Switching from one backend user to another is one transition, with no `signed-out` in between. A sign-out confirmation only signs out the account the check started with, so an app that continued as a guest meanwhile keeps it. A 404 from the backend-user route is retried with backoff and stops the watch only when it persists, and `reauthenticate()` rejects instead of resolving once the watch has stopped, including after the session's `close()`. With `clearOnSignOut` the device never remembers the backend user, so a shared device doesn't reopen the last user's account while the backend is unreachable.
- 0172c08: A backend now stops on SIGTERM or SIGINT while browsers are connected. Hosts shut down by closing their server and waiting for the connections it still serves (`next start`, an Effect runtime, `server.close()` in your own handler), and Jazz's sync sockets and HTTP streams stayed open until the browsers left: the old process lingered, kept its `sqlite()` store locked, and the restarted one refused to open it. On those signals every open `createJazz` now closes, ending its clients' sockets and streams with "server shutting down" so they reconnect to the next instance. When nothing else handles the signal, the process then stops as it would have; otherwise your handler decides. `jazz.close()` now also ends HTTP stream responses and accepted sockets itself, instead of leaving them to the client.
- 77ff655: Clearer backend store docs and errors, from adopter feedback. `vercel()` now says first that it is meant for dev too (outside a deployment it runs `local`, by default `sqlite({ path: ".jazz/local" })`); `sqlite()` states its one-process lock (`<path>/jazz.lock`) and its refusal on serverless hosts; and `Jazz.next()` shows the catch-all route file. On Vercel the serverless refusal points to `vercel()`.
- 697d44e: A chunk I/O batch that fetched the wrong object for a node now counts that fetch as failed, so the host backs off as it does for the fetch lane.
- 56c8214: A blob dir is claimed exclusively by one data dir (also on file systems without hard links), blob dir paths resolve symlinks, and `jazz-tools server` locks its data dir with the same lock embedded cores take.
- b1f61ba: Reads of large values in a network blob store (S3 or Vercel Blob) no longer wait behind uploads. The leaves a read needs are fetched beside the upload batch that is out, so a read no longer waits for megabytes of uploads to land, or for the backoff after a failed put. Each leaf is fetched only once, even while an upload batch and the fetches beside it are both out, and when fetches fail they back off as uploads do, while uploads carry on.
- 1cbfaa6: A blob store that fails no longer leaves clients waiting: subscriptions that need its large values are refused with the store's error, and a client's request for large-value chunks is answered once the store answers again, on the same connection. An S3 read denied with AccessDenied is now a storage error that names the missing permission, instead of being reported as data loss, and a large value whose leaf went missing is read again as soon as the leaf is back, with no restart.
- 78a6ac5: A `vercel()` core claims its Blob store or S3 bucket for its Vercel environment, and a core of another environment is refused there: connect a separate store to production and to previews. The server takes the environment with `--blobs-environment`.
- 4575633: Fix branch-view reads so a head row that an older schema cannot show still hides the base row, and so tables whose branch column is an enum read back their branch values instead of failing with a type error.
- c4d4f0e: Keep branch-view subscriptions in their view across sync. A client's live subscription through a branch view now gets that view's own result from the server, its limit and ordering included, instead of every branch's matching rows. A view over a frozen base keeps its head live from the server. Writes to branches a view does not read no longer re-run its subscriptions. The server also sends the draft's version of each base row the view's query matches, so rows the draft changed or deleted are masked even when another read brought their base version. When the draft changes a row so that you may no longer read it, the row is hidden in the draft view instead of showing the main version it replaced, and it reappears once you may read the draft's version again.

  Each existing live branch-view subscription opens fresh once after upgrading, as its stored resume point is now keyed by its view too.

- 08d0147: Browser clients no longer name an app id. A client's local data, local-first secret, guest proofs and founder account are scoped by the endpoint it syncs with, and `serverUrl` defaults to `"/jazz"`, the app's own backend. The backend checks a guest's proof against its own endpoint URL and vouches for it to the core, so `appId` now lives only in `createJazz` and `remote()`.

  Upgrading: a browser that drops `appId` without passing `scope` starts with a new local-first identity and a new local database. An app with existing local-first users replaces `appId: "…"` with `scope: "…"` (the same value) to keep their local-first identities and accounts. Local stores written by alpha.59 still have to be deleted and resynced (see the upgrading-from-alpha-59 note). Behind a proxy that changes the host or path browsers use, set `createJazz({ publicUrl })` to that URL.

- 3cd02fd: Detect unresponsive browser storage workers while mutations await local durability or when a page resumes, and automatically replace failed worker connections while preserving queued transactions. Recovery works offline and retains the original write handles.
- f69a08a: A `schema.ts` and `permissions.ts` that import each other no longer fail `jazz-tools validate` and `migrations create` with a bare "Cannot convert undefined or null to object". `definePermissions` says the import is circular and how to break it, and a schema that fails to load names the file being loaded.
- 7089d18: `createJazz`'s `recheckSeconds` now compares a signed-in user's claims too, not just their user id. When `authenticate` names the same user with different claims (a role changed), their open sync sessions end with "authenticate again" and the client reconnects with the new claims, so policies stop applying the old ones within `recheckSeconds` (60 s by default) rather than at `sessionTtlSeconds` (an hour). Claims compare as JSON with object keys sorted; return claims that only change when the user's access does.
- cf74001: With `clearOnSignOut`, a guest who signs up no longer leaves their guest signing root on the device. Before, the root stayed in browser storage after the sign-up and the sign-out, so the next person on a shared device could reopen that account with `restoreLocalFirst` and see the user's data. Jazz now forgets a guest's root as soon as the backend links it to a user, since the backend signs that user in from then on. The account store also keeps a short list of the accounts it forgot (account ids, never keys), so another tab that still had the guest open cannot write the root back. Restoring the root on purpose with `restoreLocalFirst` takes it off that list.

  A guest who never signs up keeps their root, which is the only key to their account. So does a device without `clearOnSignOut`. A copy of the root the app saved itself, for example from `exportLocalFirstSecret`, is the app's to delete. Tabs running an older Jazz version don't know the list: their next write drops it, after which they, and tabs on this version that still hold the root, can write it back until they reload. `guestKeyAfterLink: "revoke"` on the backend still also retires the key on the server.

- c95c1f6: Node, Deno, Bun and CLI hosts can sign in through the app's backend with the app's own token: pass `bearer` to `createJazzClient` (or `createAccountManager`) from `jazz-tools/client`. It is sent as `Authorization: Bearer` on sign-in, on Jazz's checks of who is signed in, and on every sync connection, thin and local-first, so the backend's `authenticate` reads it there. Not supported yet in a browser, where the backend's cookie names the user.
- a6a6bb4: Report a write the server refuses because the client clock is too far ahead with the `client_clock_too_far_ahead` rejection code instead of the generic `write_rejected`.
- ced6c4c: Browser and React Native reads that name no tier now wait up to 5 s for the server on their first load while online (`firstLoadRemoteWaitMs: 5000`), so a one-shot read no longer returns a stale cache. Pass `tier: "local-first"` or `firstLoadRemoteWaitMs: 0` to show local data at once. Servers and Node still default to `"remote"`.
- a64a9fe: `createJazzClient({ fetch })` opens again: the sign-in `fetch` (and the account `store`) stay with the account manager instead of reaching the client's configuration, where `db.getConfig()` threw `DataCloneError`.
- 836ab14: Browser and React Native clients follow the user your backend names: your backend's `authenticate` is the only source of who is signed in. Jazz asks your backend on start, when the page or app returns to the foreground and when another tab signs in or out; there a signed-out answer signs out only once a second answer agrees. After your own sign-in, sign-up, sign-out or account switch, call `reauthenticate()` (from `useJazzAuth()`, on a session, or on `createJazzApp`'s app) once your session cookie or bearer is fresh: Jazz asks your backend and follows its answer at once. `useJazzAuth()` exposes that answer as `user` (`{ id, issuer, claims }`, or `null` for a guest or no one). **Breaking:** the client no longer takes the user from the app: the providers' `user` and `auth` props, `backendAuth()`, `betterAuth()`, `authForUser()`, `JazzAuth`, `setUser()`, `connectAuthProvider()`, `connectBetterAuth()`, `useBetterAuth()` and `useAuthProvider()` are removed; call `reauthenticate()` instead. It rejects when your backend can't be asked or following it fails, and retries a session left in error for the same user. `user.claims` are as of sign-in: reauthenticating as the same user doesn't update them. Apps start signed out until your backend names a user; local-first guests are opt-in with `initial="local-first"` (previously the providers' default). Signing out, or switching to another user, closes that account's client; in browsers, `clearOnSignOut` wipes its local storage for shared devices, after waiting up to 5 seconds for pending writes to upload (not yet supported in React Native). `createJazz` re-runs `authenticate` every `recheckSeconds` (default 60) and ends a sync connection whose user it no longer names. The client reconnects with fresh cookies; if no one is signed in, that reconnect fails as an auth failure and the client stops retrying, reconnecting with backoff while the backend still names the same user. A refusal alone never signs anyone out: that waits for a check after focus, or 30 seconds later on a visible page.
- 4753e73: **Breaking:** clients no longer sign in to Jazz with a JWT. Sign-in goes through the app's backend: `createJazz({ authenticate })` reads the app's own session, and the framework bindings follow the user it names (call `reauthenticate()` after your own sign-in or sign-out). A local-first guest keeps its data by calling `accounts.linkWithBackend()` after signing in. The `jwtAuth` helpers are removed, and `registerJWT`, `loginJWT` and `loginOrRegisterJWT` are internal (test fixtures only) and no longer supported for apps. The sync server verifies no user JWTs either (see the core-admits-only-its-backend changeset).

  ### Migrating an app that signs in with a JWT
  1. Add `createJazz` to your backend (`src/lib/jazz.server.ts`) with your schema, permissions and store (`remote({ url, appId, secret })` with your app id and its admin secret to keep using Jazz Cloud or your own sync server), and an `authenticate(request)` that reads your auth library's session and returns `{ userId, claims }`.
  2. Mount it at `/jazz` (Next.js: `app/jazz/[...path]/route.ts` exporting `GET`, `POST` and `DELETE` from `jazz.next()`; Hono and other fetch hosts: `jazz.handle`; Node: `nodeHandler` + `attach`).
  3. In the browser, set `serverUrl="/jazz"`, remove the JWT auth, and call `reauthenticate()` from `useJazzAuth()` after your auth library signs in or out (apps start signed out; pass `initial="local-first"` for local-first guests). Remove the code that minted or fetched Jazz JWTs, and the sync server's JWKS settings.
  4. Keep `JAZZ_ADMIN_SECRET` on the server only; the backend no longer needs `BACKEND_SECRET`.
     **Returning JWT users:** their accounts belong to the identity (your JWT's issuer, its `sub`), while `createJazz` names a user `jazz:backend` with your `userId`. The alpha.59 import (`jazz-alpha59-alpha60-import import`, a binary on the release's GitHub page) links the two on the same account by default, so an `authenticate` that returns the old `sub` as `userId` (as `fromJWT()` does) opens the user's old account. Local-first guests are not affected.
  5. A page served from another origin than the backend must be listed in `createJazz({ allowedOrigins })`.

- e7fefc5: `next start` now stops on SIGTERM while browsers are connected. Next waits for its keep-alive connections, and a browser re-opening its sync stream to the closed Jazz kept one busy, so the process stayed up with its port bound and logged "this Jazz was closed" on every retry. Once a Jazz has closed, its routes and sync sockets answer 503 with `Connection: close` (on HTTP/1; HTTP/2 has no such header) and log nothing, so the connection ends and the browser reconnects to the next instance. A store that can't open keeps its connections.
- e7e7263: A server keeps the sessions it ends, with why, only for a host that tracks them, so a host that never takes them no longer accumulates them.
- 221c524: Add `jazz-tools login`, `logout`, `whoami`, `teams` and `apps` commands to manage Jazz Cloud with your dashboard account (WorkOS device login and short-lived tokens) instead of per-app admin secrets. Every command supports `--json`.
- ef60e40: Keep a new Cloud CLI login intact when an older logout finishes. Logout now removes and revokes the same captured session, including when its access token needs refreshing.
- 0aec19c: Fix live combined aggregate subscriptions missing changes when the first aggregate value stays unchanged. Complete summaries now identify replacements without changing group occurrences or limiting large multi-output summaries.
- cdaaf4d: Every sync upstream now tells its clients the position the whole connection is settled through, in a new `ConnectionSettled` message after a tick's rows, settles and fates. A read's settle speaks for that read alone, so an upstream may settle reads at different positions; what a client knows of its upstream moves only by the connection's position. This prepares the client for sharded upstreams and changes nothing a client reads from an unsharded server.
- 4a3c64c: `loginWithBackend()` and `linkWithBackend()` now refuse outside a browser page or worker (Node, Deno, a CLI), on `jazz-tools/client`, `jazz-tools/thin` and the root `createAccountManager`, with an error that says bearer sign-in is supported on React Native (`bearer` on `createAccountManager` from `jazz-tools/react-native` or `jazz-tools/expo`). Before, a bearer added through the `fetch` option signed the user in, but the sync connection carried no identity: the session reported ready, global waits never settled, and "Account auth refresh failed" was logged every few seconds. A user the backend signed in no longer runs that token refresh at all, so a browser whose backend session lapses stops logging it too.
- c04380b: **Breaking:** a sync server (core) admits only its app's backend. Browsers, React Native apps and other clients sync through the app's `createJazz` handler (`serverUrl: "/jazz"` or the backend's `/jazz` URL); a client that connects straight to a core is refused with "this core admits only its app's backend". Local-first guests keep working: the backend relays their proofs. Removed with it:
  - **Server JWT verification.** `jazz-tools server` no longer takes `--jwks-url`, `--jwt-public-key`, `--jwt-issuer`, `--jwt-audience`, `--auth-cookie-name` or `--trust-proxy`, and refuses to start while their `JAZZ_*` environment variables are set, naming them. `JazzServer.start()` (jazz-napi) rejects `jwksUrl`, `jwtIssuer` and `jwtAudience` (and any other unknown option) instead of ignoring them; `JazzCore.open()` no longer takes `jwtPublicKey` and the other JWT options. `startLocalJazzServer()` drops its `jwksUrl`, `jwtIssuer` and `jwtAudience` options. The `JAZZ_JWKS_CACHE_TTL_SECS` and `JAZZ_JWKS_MAX_STALE_SECS` variables are gone. Trusted workloads (`--trusted-workload-*`) still verify their OIDC tokens.
  - **Public account routes.** `/apps/:id/accounts/register`, `login`, `login-or-register` and `found-local-first` are gone. The backend vouches for its users at `/apps/:id/admin/accounts/*` with its backend secret (or admin secret), which `createJazz` does for you.
  - **Test helpers.** jazz-napi no longer exports `TestJwtIssuer`. `startTestJwtIssuer().jwtForUser()` is now async and its default claims are `{}` (it was `{ role: "user" }`); pass the claims a test needs.
  - **Cloud CLI.** `jazz-tools apps auth set` takes only `--allow-local-first-auth`; `--jwks-url`, `--jwt-issuer`, `--jwt-audience`, `--jwt-public-key` and `--jwt-public-key-file` are refused as not supported.

  ### Migrating
  - A web or React Native app: add `createJazz` to your backend with `remote({ url, appId, secret })` (your sync server, your app id and its admin secret), mount it at `/jazz`, and point the client's `serverUrl` there. Sign users in with your backend's own session (`authenticate`), as the client-signs-in-through-backend changeset describes.
  - A Rust or other native service that held a user JWT: it is the app's backend now. Give it the core's backend secret and state the user it acts for (`AppContext { backend_secret, backend_session: Some(Session::new("jazz:backend", user_id)), .. }`), after resolving that user's account at `/admin/accounts/login-or-register`. `examples/todo-server-rs` shows this.
  - Drop `--jwks-url` and the other JWT settings from your sync server's command line and environment; it fails to start while they are set.

- fbbb242: Core errors from the WASM binding, NAPI promise rejections and React Native now carry their stable reason name as `error.reason` (for example `authorization_denied`), and rejected writes are classified by it instead of by their message. The `causality_violation` and `cascade_rejected` rejection codes, which the SQLite engine never produces, are gone, and the Better Auth adapter no longer retries `cascade_rejected`.
- 8a254de: Add a shared core mutation-admission fence so hosts can stop application writes
  while draining committed uploads, authority receipts and storage cleanup.
- 085d18d: A Jazz core now serves only sessions pinned to a published permissions bundle. Every user session it governs is governed by the bundle the app's backend pinned it to, never by permissions activated on the core, so a core refuses a stated session without a bundle even before the app published one. `createJazz` already pins every session it opens, so apps on `createJazz` need no change. The refusal arrives as a terminal auth failure (`AuthFailed`, no retry) instead of a retryable internal error, and so does a session pinned to a bundle the core never published (a mistyped or foreign bundle id), so the client reports it instead of retrying forever.

  Rust: `AppContext` gains `bundle`, the hex id of the published bundle a `backend_session` is pinned to; the client sends it in its socket prelude. A Rust backend that acts for a user sets it to the bundle the app published. A permissions change reaches a session when it reconnects pinned to the new bundle.

  Fixed: a subscription pinned to a bundle kept that bundle's permissions only until the schema changed; it was then re-run under the core's own permissions.

- 5577483: **Breaking:** `createJazzSession` is now `createJazzClient`, for frontend clients (browser, React Native, Expo) and backend clients alike, and `JazzSessionConfig` is now `JazzClientConfig`. The low-level `createJazzClient` that opened a client for an `AccountHandle` is no longer exported: `createJazzClient` (or your framework's provider) owns every client's account lifecycle.

  Everything left from connecting to a Jazz core directly is gone. Your backend runs Jazz with `createJazz`, which holds the core's secrets:
  - The Node client (`jazz-tools/backend`) has no `forReqUser`, `forAccount`, `withAttribution` or `withAttributionForRequest`. Use `jazz.forReqUser(request)` and `jazz.withAttribution(request)` on your `createJazz`, which ask your `authenticate` who the user is.
  - The Node client no longer takes `allowLocalFirstAuth` (it only governed those request scopes), and `BackendContextConfig` is no longer exported. A Jazz core's own `allowLocalFirstAuth` setting is unchanged.
  - `initial` on a Node client is `"local-first"` or left out.

- 78ff38d: createJazz no longer takes an `appId`. `remote({ url, appId, secret })` names the app the remote core serves. `sqlite()` generates an app id on first start and keeps it in `<path>/app-id`, `vercel()` keeps its id on the core's Drive, and `memory()` makes a fresh one. None of them takes an `appId`, and passing one throws: an alpha.59 app's id reaches a new store through `jazz-alpha59-alpha60-import import --app-id`, which writes it to `<path>/app-id`. `jazz.appId` is the id the core runs as. Passing `appId` to createJazz now fails with an error saying where it moved.
- 5818eec: New `db.isLocalFirst()` tells whether a `Db` reads and writes through a local store yet: true for a local-first `Db`, and for a thin one once the session has upgraded it in place.
- a92cebf: BREAKING CHANGE: `s.defineApp` and `s.defineSliceableApp` now take the app's migrations as a second argument, and throw without it. `jazz-tools validate` writes them to `migrations/index.ts` beside `schema.ts`, even while the app has one schema version. Clients use them to store every version exactly as the server does, so they no longer rename stored columns when they sync.

  To upgrade, run `jazz-tools validate`, then pass the generated module to your app:

  ```ts
  import { migrations } from "./migrations";

  export const app = s.defineApp(schema, { migrations });
  ```

  Commit `migrations/index.ts` with your schema. Apps that are never deployed, such as a throwaway test app, can pass `{ migrations: "none" }`. Tests that define their schemas in code can build the module with `appMigrations` from `jazz-tools/testing`. A client whose schema version is missing from its migrations refuses to open and tells you to regenerate them. Rust apps load the same module with `jazz::tools::deployment::published::client_migrations_module`.

- ab06af5: Add `$deletedAt` and `$deletedBy` as optional projection, filter, and sort columns after `.includeDeleted()`. They return the winning deletion's authored timestamp as a `Date` and author as a `RowAuthor`, or `null` for live and restored rows. History versions share the logical row's current deletion timestamp and author.

  Filters on `isNull`, `eq: null` and `ne: null` now become null checks for every column type before any type-specific handling. Author columns such as `$createdBy` previously threw on `eq: null`; they now match rows whose author is null.

  `$deletedAt` and `$deletedBy` are rejected in flat joins: `.includeDeleted()` widens only the root query, so joined sources have no deletion metadata.

  The query compiler now treats `$createdAt` and `$updatedAt` like other ordered scalar columns: a join on either can drive an indexed lookup, and an equality on either against a query parameter becomes a binding-route key instead of a residual predicate. Results are unchanged. Structured author columns stay predicates.

- a75a345: Deployments no longer activate permissions on the core. The `/admin/deploy` route is removed: `/admin/bundles` publishes a deployment's schemas, migrations and permissions as a bundle that sessions are pinned to, and makes nothing current. `deploy()` from `jazz-tools/dev` and `jazz-tools/testing` publishes the same way and returns the bundle's id as `bundle`. A new deployment's target no longer has to be reachable from an active schema; its history must still have a single root, so backends on sibling branches serve side by side.

  `GET /admin/bundles` lists every published bundle with its write schema and permissions, and `fetchPublishedBundles()` from `jazz-tools` reads it. The standalone Inspector shows the permissions of the latest bundle published for the schema it inspects.

  `createJazzClient()` from `jazz-tools/backend` takes `bundle`, the id `deploy()` returned. A backend that acts for its users without `createJazz` must pass it: an unpinned backend link can no longer act for a user, only as itself.

- 651b4a4: The store's own row columns now have descriptive names: `_branch`, `_clock`, `_writer`, `_state`, `_base`, `_touched`, and `_partition` reserved for sharded deployments. An app column can no longer take any of these names.
- e4c338d: A server that cannot serve a message a client sent now ends that link with an error the client does not retry, instead of asking it to reconnect and resend the same message forever. A client waiting for a write to reach the server no longer spins while inbound frames wait for the next pump pass, which could starve its timers and exhaust the heap.
- 6b6a0f9: Name each new stored column after the schema version that introduces it, as `name~` and a short hash, instead of in the order a store admits versions. An offline client now stores its schema's new columns where the server does, even when the server admitted another version adding a column of the same name first, so its pending writes no longer have to be moved when it syncs.
- 5ed3cf6: `serverUrl: null` now keeps Jazz on this device only, as documented. It used to fall back to the same-origin `/jazz` endpoint. A device-only session opens the local-first client on a local-first account straight away, so it needs `client: () => import("jazz-tools/local-first")`. It never contacts a backend: `loginWithBackend()` and `linkWithBackend()` fail with a clear error, and a signed-out start is refused, because nothing could ever sign it in. The same holds in the React Native and Expo sessions.
- 662d9ed: Keep core ticks running while a foreground lease handoff drains started native work. The handoff closed the runtime before reading its transaction-time high-water, which stopped all core ticks; a native future that held the node lock until a tick completed its host continuation then never released it, so the handoff, and the client shutdown behind it, waited forever. Mutation admission still closes at the start of the handoff.
- f19f657: Browser account contexts now start their SharedWorker, and ask it to fetch, compile and instantiate its WASM, while the page is still loading its own runtime and resolving the account's credential, instead of only after both finish. Instantiation runs wasm-bindgen's start function, which only installs the panic hook. The worker still admits its durable owner before opening storage or configuring tracing, and an early lease is only adopted for the exact root it was acquired for; any other is returned before the replacement is acquired. URL-addressed WASM assets served as `application/wasm` are now compiled with `WebAssembly.compileStreaming` as they download. Any other content type, or a runtime without streaming compilation, falls back to the buffered load and its magic-byte check.
- 8bee608: An app on its own store (`createJazz` with `sqlite()`) can now follow the migrations docs without a Jazz server. The first `jazz-tools migrations create` with no snapshot and no `--server-url` snapshots `schema.ts` as the project's first version, as the docs describe. `migrations create` now also updates `migrations/index.ts`, so a new migration ships without another `validate`. `validate` says when `schema.ts` changed since the latest snapshot, instead of the permission-only note. The "disconnected roots" deploy error now says how to connect the versions.
- 3441d34: Add `createJazz` to `jazz-tools/backend`: Jazz runs inside your backend's process with `sqlite({ path })` or `memory()` (or in front of a sync server elsewhere, such as Jazz Cloud, with `remote({ url, secret })`, the app's admin secret), serves sync and sign-in same-origin under `/jazz`, and applies the schema, migrations and permissions from code when it opens, with no separate server or deploy step. Mount it with `jazz.handle`, `jazz.next()` (WebSocket on Vercel through `@vercel/functions`) or `jazz.nodeHandler` plus `jazz.attach` (`ws`). Browsers connect with `serverUrl: "/jazz"` and `session.loginWithBackend()`: the backend's `authenticate` names the user on sign-in and on every sync connection, so the browser holds no Jazz credential, and `jazz.linkIdentity` links a guest's or second sign-in method's identity to an existing account. Browsers fall back to an HTTP stream when a `createJazz` host can't upgrade sockets (it answers the socket path with 426); stream sessions live in the process that opened them, so they need a single backend instance or sticky routing. Requests from another origin than the backend's own, or one in `allowedOrigins`, are refused.

  **Breaking for custom auth integrations:** `JazzSessionActions` now requires `loginWithBackend`. The `auth` prop and its `JazzAuth` descriptors are removed from every `JazzProvider` (and `createJazzApp`): your backend's `authenticate` decides who is signed in, and the app calls `reauthenticate()` after its own sign-in or sign-out.

- 17747fc: Store enum columns, and arrays of them, as small integers that each store
  assigns locally. Reads, writes, filters and sync still use variant names.
  Sorting by an enum column now follows the schema's declaration order instead
  of alphabetical order, and adding or reordering variants makes a new schema
  version.

  Schema version ids now count enum variants, so every schema with an enum
  column gets a new id. Peers on earlier builds name those schemas by their
  old ids: in a mixed fleet using enums, clients and servers stop syncing
  (writes are refused as made under an undeployed schema version) until
  everyone upgrades.

- 9eafb84: Fix a client keeping rows after it lost read access to them. Two cases: a row the client wrote itself, when another client's write took its access in the same server tick, came back after the server evicted it; and rows the client held when it reconnected were not evicted when a write (its own offline write included) took its access while no live query listed them.
- a355b8e: `jazz-tools/expo`: `createJazzClient` and `<JazzProvider>` accept `bearer` in their types, like `jazz-tools/react-native`. It already reached the account manager at runtime, but TypeScript rejected it.
- 7ad9414: `jazz-tools/expo` exports `useSyncStatus` and `useAccountState` (and the `SyncStatus` and `LinkStatus` types), like `jazz-tools/react-native`.
- 7b07ed1: The Expo web target now fails with a clear error instead of `TypeError: Cannot read properties of undefined (reading 'get')`: `jazz-tools/react-native` and `jazz-tools/expo` run only in iOS and Android builds, and the error (`REACT_NATIVE_WEB_UNSUPPORTED_ERROR`) points web at the browser client from `jazz-tools/react`. `<JazzProvider>` and `<JazzSessionProvider config>` also log a startup failure with `console.error`, so an app without an `error` or `fallback` view no longer shows a blank screen with nothing in the console.
- 0a4f091: Faster sync: a server reads the rows it ships or drops, their history versions and flat-join rows in chunks instead of one statement per row. A client reads what it holds of a message's rows at once, and reuses each table's insert and author codes while it stores them. A server no longer ships stale columns after a table gains one.
- bc4200e: `jazz.forRequest(request)` is now `jazz.forReqUser(request)`: it hands back a `Db` that reads and writes as the request's user. In `jazz-tools/effect/backend`, `JazzBackend.forRequest` and `JazzBackend.forCurrentRequest` are now `JazzBackend.forReqUser` and `JazzBackend.forCurrentReqUser`. The old names are gone, with no alias.
- 77c8387: `fromJWT()` from `jazz-tools/backend` is a ready-made `authenticate` for `createJazz` that signs users in with JWTs from an identity provider (WorkOS, Auth0, Clerk, any OIDC issuer). It verifies the signature (`jwksUrl` or `publicKey`), `issuer`, `audience` (required; `false` opts out for issuers that are specific to one app) and expiry (`exp` is required; `exp` and `nbf` allow 60 seconds of clock skew, set by `clockToleranceSeconds`). It names the user by `sub` and passes the token's other claims to policies as `session.claims`. A request without a token, or with one that does not verify, is signed out.
- d6df812: `gather({ start })` now seeds the gather with only the rows `start` (or an earlier `where`) matches. Before, the seed filter was dropped and every row of the table seeded the gather, so `start` and `maxDepth` looked ignored.
- e9f7f16: A write's `wait({ tier: "global" })` and a serializable transaction's `wait()` now stay pending through network outages and reconnects instead of rejecting once the client reports the outage. They settle when the server acknowledges the write. They reject when the client stops trying to reach the server: a protocol error, closing the client, a disabled or revoked account, or any refused credential that nothing renews. An account's refresh cycle (and an owned local-first token) renews an expired credential, so its waits outlast the refresh; a client with a static token or a backend secret rejects them, and fails its remote subscriptions, as before. If an account's renewal never succeeds, its waits stay pending until a timeout or shutdown. Pass `timeoutMs` (up to 2147483647) to bound a wait: it then rejects with the new `WriteWaitTimeoutError` (`code: "timeout"`), and the write stays queued. React Native now treats a refused credential the same way as the web. Remote reads still fail during an outage.
- 9bc99be: A Global write wait in a browser tab running over its worker no longer rejects when the sync server refuses a renewable credential (an expired sign-in) or the link has an outage. It stays pending and resolves once the write reaches the server after re-login or reconnect, as documented. Before, it failed after about 60 ms with "session missing: not signed in" while the write stayed queued, so an app that retried wrote it twice. Remote reads still fail fast.
- ff0d69b: Fix grouped aggregate results using opaque identities for default ordering and explicit-order ties. Reads and live subscriptions now use logical group keys before pagination, while preserving group occurrence identities and explicit sort directions.
- b6aeaf2: A local-first guest who signs up keeps its data however the session notices the sign-in. Asking the backend who is signed in (`backend-user`) no longer creates the user's account, and when the user has none yet the session links the guest to them instead of signing them in. Before, the session's own check on start, on focus or after `reauthenticate()` gave the new user an account first, and the guest's `linkWithBackend()` was then refused for good.

  If the backend refuses that link, the session signs the user in to their own account instead and doesn't try the link again, and on shared devices `linkGuestOnSignUp: false` turns the automatic link off. Two tabs linking the same guest at once now both succeed when the backend revokes guest keys after a link.

- fd66e44: A local-first guest now syncs its writes even when its browser also sends a signed-in user's cookie. That happens when the user signs up and the guest reconnects before it links to them. Before, `createJazz` refused the guest's socket in that case, so linking failed or the guest's writes were lost.
- 9afb466: `StoreHeldByAnotherTabError` now says to close or reload the other tab, and that reloading the waiting tab before it joins loses its unsynced writes. Its old wording ("close or reload it") read as "reload this tab", which loses them. `session.restoreLocalFirst()` with a malformed secret (or none) now rejects without shutting the current client down, so the session goes on as it was instead of ending in the error state.
- d09159b: Query and subscribe to previous row versions through `app.$history.table` in TypeScript or `history.tableName` in Rust.

  History queries support filtering, projection, ordering, pagination, and local-first and remote reads and subscriptions, fetching missing history from upstream when needed. Historical content is transformed through schema lenses to the requested schema.

  Each version exposes `$acceptedAt` as a JavaScript `Date` and `$transactionId` as a `TxId`, alongside the usual opt-in attribution columns (`$createdAt`, `$createdBy`, `$updatedAt`, `$updatedBy`). Server authorization follows access to the current row.

  **Upgrade note:** history is available for every table, with no opt-in. Anyone who can currently read a row in a branch can read all retained versions of that row in that branch, including versions written while they had no read access. Review your read policies before upgrading if earlier versions of a row may hold content its current readers should not see.

  History tables are read-only and require a bounded `id` constraint. They cannot be filtered by `$transactionId` or used on either side of `.include()`, `.hopTo()`, or `.gather()`. Only accepted content versions appear: pending writes and deletion-only events do not add history rows. Deleted rows' content history can be queried with `.includeDeleted()`. History is currently indexed only by row ID.

  **Breaking wire change:** `SupportingRow` now includes an `is_current` flag, allowing queries to combine a current table and its history without treating historical versions as current rows.

  **Breaking wire and binding change:** `ResultKey` moves to version 2. A v2 key starts with byte `2`. After its union-arm records it carries one transaction flag byte per source occurrence: first the root, then each joined source in order. A flag of `1` is followed by that source version's `tx_time` (u64, big-endian) and `tx_node` (16 bytes); a flag of `0` marks a current source. Version 1 keys are rejected. `OutputOccurrenceId` now serializes as its `ResultKey` bytes instead of the old postcard `(root, joined)` pair, and the typed-row result member variant is removed. These keys are not persisted.

- 87b178a: Every server now numbers commit positions from a hybrid clock (wall-clock milliseconds plus a counter) instead of counting up by one, so an unsharded server runs the same code as one shard of a sharded deployment. Positions, write receipts' sequence numbers and `$transactionId` values are therefore large and not dense. They still only increase, and an existing store continues above what it numbered.
- bbfd7be: A Rust host can run a store's chunk-store I/O itself: with `DbConfig::with_host_chunk_io()`, `Db::tick` never waits on the chunk store, and the host takes each batch with `Db::take_chunk_io`, runs it with `ChunkIo::run` wherever it likes and applies the outcome with `Db::finish_chunk_io`. A network store then can't stall a synchronous tick.
- 3fb28e5: Large local-first uploads over the HTTP stream (a `createJazz` backend whose host can't upgrade sockets, such as `next start`) now complete. A session that received more than its 8 MiB ingress budget at once was dropped, and the upload started over on every reconnect, so a 100 MB file never arrived. The core now stops reading a session until its engine has taken earlier messages, and the backend passes that pace back to the client: an HTTP stream send is answered once the core has room for it, a socket is paused meanwhile (custom hosts handing sockets to `acceptSocket` can implement the optional `pause`/`resume`), and each HTTP stream send carries at most 4 MB. A client that keeps sending far past what the server takes, over a transport that can't be paused, still has its session ended.
- c5b21fb: `createJazz` names users `(jazz:backend, userId)` instead of `(jazz:app:<appId>, userId)`: a core admits only its own app's backend, so the issuer needs no app id. Pages that tell backend-signed-in accounts from local-first guests compare `account.identity.issuer` with `"jazz:backend"`. The alpha.59 import links returning users' old accounts to `(jazz:backend, sub)`, and keeps the alpha.59 app id in the new store's `app-id` file, so `sqlite({ path })` runs as that app, and its guests keep their accounts, without the app naming the id. A bucket or Blob store's default prefix is now `jazz/<store id>/`.
- 70f3002: Support `.includeDeleted()` in subscriptions for regular and history tables, with both local-first and remote reads. Subscriptions retain deleted rows' content, receive restoration updates, and fetch deleted content from upstream when needed. Server read permissions still apply.

  **Breaking wire change:** subscription registrations now carry `ReadViewSpec.include_deleted`. Include-deleted subscriptions have separate coverage keys; existing coverage keys and stored row/version formats are unchanged.

  Include-deleted subscriptions of regular tables accept the current source and snapshots (which transaction reads use), and reject branch views with a "not supported yet" error. Plain one-shot include-deleted reads still accept only the current source. History queries are unaffected.

  **Breaking Rust API change:** `ReadOpts.include_deleted` is removed. Rust callers now set the flag on the read view: `ReadOpts { read_view: ReadViewSpec { include_deleted: true, ..Default::default() }, ..Default::default() }`.

- a2249c0: A browser app whose IndexedDB runs out of storage space no longer loses writes or corrupts its local store. Before, every write still reported saved past the quota; then rows went missing, or the store reopened as "database disk image is malformed". Now the local store always holds a whole committed state: writes IndexedDB could not take stay in memory, keep syncing, and are saved once a retry succeeds. While saving fails, a write's `wait({ tier: "local" })` in a tab rejects with an error with code `storage` that names the cause, and opening a store with no room at all fails with that code too. A tab's local wait now resolves only once the write is in IndexedDB, about 1–2 ms later than before.
- 80794a1: Reads of rows that inherit read access from a parent (`allowedTo.read("...")`) now also bring along the rows the parent's own read policy checks, such as a `policy.shares.exists` membership. A freshly started backend, or a client that had never read the parent's table, used to return no rows for such a read until it had read those tables directly.
- 7e1ec5d: Destructuring the removed `isCreator` in `definePermissions` now fails with an error that names its replacement. An unsupported permission condition now names the rule it was passed to (such as `policy.todos.allowRead.where`) and what it got.
- b98f2d3: Local-first tokens are now minted and verified in TypeScript by a self-contained local-first auth module inside jazz-tools instead of by the browser and Node native runtimes (React Native still mints natively, with identical output). They are byte-identical to the tokens minted before, so existing local-first identities are unaffected. `ttlSeconds` for local-first tokens and identity proofs must now be a positive integer; 0 or a fraction throws instead of being coerced. `jazz-tools/passphrase` and `jazz-tools/passkey-backup` now come from that module.
- fad4bfe: JSON columns are now checked against their declared schema on every write path, in the engine itself: local inserts, updates and upserts, transaction writes, and writes the server applies for a client. Values large enough to be stored in chunks are checked whole, like any other. A value that does not match, or text that is not JSON, is refused with a `WriteRejected` error that names the column. Only values a write authors are checked: moving a row between branches carries its stored values as they are, even if the column's schema has been tightened since they were written.
- 793b3b1: A token signed with a key the cached JWKS lacks keeps failing (so the client retries) for as long as the identity provider is unreachable, instead of being signed out during the refresh cooldown. Only a JWKS refresh that succeeds refuses an unknown key. While that refresh cools down (up to 30 seconds), a token with a bad signature on a known key also gets a server error rather than a 401.
- a9d47ad: `fromJWT` documents how it caches a `jwksUrl`: for up to five minutes, refetched at most every 30 seconds for a token naming an unknown key. Publish a new key in your JWKS before your issuer signs with it.
- 4daf4a9: A large query answer no longer breaks the connection for good. An answer too large for one frame travels in parts, and the client read each part's marker byte as the start of a message, so a part whose next byte was 0 failed with "postcard u64 is not minimally encoded". The link then closed for good, and every later query on that database failed the same way until the process restarted (a large `offset` with `orderBy` on a 30,000-row table, on the backend's `jazz.db` and in browsers alike). The client now tells frames apart by their first byte, the way the Rust client does.
- 8f840ed: Queries no longer read the content of `string`, `bytes` and `json` values over 64 KB. Such a value now compares by identity: `eq`, `ne` and `in` never match it against a literal of 64 KB or less, a filter literal over 64 KB is rejected as not supported yet, and two columns, joins and `group by` treat two such values as equal only when they are the same stored value. `contains` and range filters (`gt`, `gte`, `lt`, `lte`) never match it, against a literal or another column, and in ascending order it sorts before every shorter value, in no meaningful order among other long values. Values of 64 KB or less filter and sort exactly as before. Reads still return the full value. In exchange, every query is plain SQL that never writes, and indexes on large-capable columns no longer carry a hidden sort-key column.
- 54763e3: Add pluggable chunk stores for large values: `DbConfig::with_chunk_store` moves the bytes of settled large-value leaves out of the SQLite file into a directory (`FileChunkStore`) or any asynchronous byte store, while their metadata keeps committing with the rows. Stores without a chunk store are unchanged.
- a771608: A table can declare `.history("latest")` to keep only each row's latest version, for rows overwritten often whose past is worthless, such as editor presence. Such a table can't be read through `history`, at a snapshot or in a serializable transaction, and can't use `branchBy`, text-merging columns or values large enough to be chunked. Switching an existing table to latest-only drops its history for good, so the first `createJazz` deployment that does it must pass `allowDroppingHistory: true`. Each write prunes by the schema its client runs, so rolling back to a full-history version stops the pruning; what was dropped stays gone.
- 51433d4: `createJazz` is synchronous and opens nothing when called, so a module can export `const jazz = createJazz({ ... })` and `export const { GET, POST, DELETE } = jazz.next()` at its top level, with no `await`, `globalThis` cache or wrapper. The store opens on first use: a request, a `jazz.db` call, `forReqUser`, `withAttribution`, `accountFor`, `linkIdentity`, or `await jazz.ready()` (which resolves to the Jazz, to fail at startup or to read `appId`). `jazz.appId` is known once the store has opened, and throws before.

  A process runs one Jazz per store (a `sqlite()` directory, a `vercel()` core): a later `createJazz` for it, as a dev server's hot reload or another module graph makes, returns the same Jazz and applies that call's app, permissions and options on its next use. Store settings that would need another core are refused while it is open; a credential hook is not such a setting, so the open store calls the latest call's. A reload that leaves the app and permissions as they were (equal ones rebuilt by a hot reload included) keeps the backend's session; one that publishes another bundle keeps the old session open a minute longer for the writes and `forReqUser` dbs still using it. Each `remote()` and `memory()` store stays its own.

  `jazz.db` works before the store opens: writes return at once (an insert's row, id included) and apply in order as it opens, reads wait for it, and subscriptions start then. A SQLite directory another process holds still refuses to open, and now says that is what happened.

  `jazz.db` holds at most 10,000 writes before the store opens, and a socket held meanwhile closes (1013) past 4 MiB. A failed open is tried again after a backoff (1s, doubling to 30s) rather than on every request, or at once by a later `createJazz`. `jazz.close()` applies the writes made before it, even while the store is still opening, and waits at most 30s for that open; from the close on, `jazz.db` throws. A `createJazz` for the store while it closes opens once the close has let go of it.

- 2ab8220: Migrations written before schema hashes moved to SHA-256 no longer apply. `jazz-tools validate` now moves them to `migrations/legacy/` and renames old-hash snapshots to their current hash, and the app runs on `schema.ts` as it is. createJazz publishes the generated `migrations/index.ts`, which never includes them. `jazz-tools validate --check` moves nothing and fails while any remain, for CI.
- cb4027c: Make staging many rows in one transaction linear instead of quadratic: a 10k-row in-memory batch write is about 4× faster.
- 91c9644: When the backend refuses to link a guest because the signed-in user already has an account (most often from another device), `linkWithBackend()` now says so and tells the app to call `loginWithBackend()` instead. The error keeps its `link_refused` code, and the guest stays signed in.
- 2dd0b70: After the background upgrade to the local-first client, local-first reads show the rows the app wrote while it was still on the thin client. Before, `db.all(table, { tier: "local-first" })` could miss the app's own write for a few seconds, even after the write's global wait resolved. Slow-query reports only suggest an index when the slow run scanned or sorted at least 1,000 rows.
- 89cdf50: **Breaking:** reads now have exactly two tiers, `ReadTier.LocalFirst` (`"local-first"`) and `ReadTier.Remote` (`"remote"`). A local-first read can wait a bounded time for the server on its initial load with the new `firstLoadRemoteWaitMs` option (`0` shows local data at once; see the client-default-first-load-wait changeset for the browser and React Native default):

  ```ts
  db.subscribe(app.todos, onRows, {
    tier: ReadTier.LocalFirst,
    firstLoadRemoteWaitMs: 2_000,
  });
  ```

  While the client is online, a subscription's first callback or a one-shot read waits up to that long for the server's answer and shows it; if the server has not answered in time, it shows local data. It never waits offline, without a server, after `db.disconnect()`, or once the connection drops. Later changes behave as for any local-first read. Rust clients get the same through `JazzClient::query_local_first` and `JazzClient::subscribe_local_first`.

  Removed read tiers now throw with a migration message:
  - `ReadTier.LocalFirstUnlessEmpty` (`"local-first-unless-empty"`, Rust `ReadTier::LocalFirstUnlessEmpty`): use `ReadTier.LocalFirst` with `firstLoadRemoteWaitMs`. Unlike the old tier, the wait also applies when the cache already has rows, but never lasts longer than the timeout.
  - The read names `"local"` and `"global"`: use `"local-first"` and `"remote"`. A one-shot `"remote"` read still sees your earlier writes, but a `"remote"` subscription shows your pending writes only once the server confirms them, where a `"global"` subscription showed them at once.

  Outside the browser, a client with a server now reads `"remote"` by default, where it used to read `"global"`. A one-shot remote read is answered after your earlier writes are uploaded, so it still sees them. This doesn't yet hold across a reconnect (#3863). This also fixes rows that briefly disappeared from a subscription when the server acknowledged the writes that created them, which only happened with the old `"global"` read.

  TypeScript rejects `firstLoadRemoteWaitMs` on a `"remote"` read; `tier` selects which options a read accepts.

  Write waits now accept only `"local"` and `"global"`. The deprecated `"edge"` overload is removed from TypeScript, and `wait({ tier: "edge" })` rejects at runtime with a `TypeError` instead of warning and waiting for `"global"`. Use `wait({ tier: "global" })` for server confirmation. The error rejects only the wait: the write was already applied, so wait on the existing handle with a valid tier rather than retrying the write. The durability semantics of `"local"` and `"global"` are unchanged.

- 1c3604c: Add `jazz-tools migrations graph <appId>` to visualize the migration graph.
- e1f8aff: When two migration paths between the same schema versions give different results, the refusal now names the table and column and how the paths differ (for example `for `todos.priority`, one path adds it with default 0 and the other adds it with default 1`), with the versions as `migrations/snapshots` names them, instead of two chains of full hashes. `jazz-tools validate` now refuses such paths, two different migrations between the same versions, and a snapshot whose contents don't match its hash, as a deploy does.
- 3601848: Allow migrations to rename tables that have relationships, including self-references and simultaneous reference-column renames. Preserve relationship targets through explicit table renames while continuing to reject changes to a different referenced table.
- 503a2d9: `jazz-tools migrations create` now refuses a schema change that keeps a column's name but changes its optionality or type, with a "not supported yet" error naming the column. Before, it wrote a migration stub that could not typecheck. A JSON column's schema and an enum column's variants count as part of its type: changing either on a kept column is refused too, since no migration step can change a column in place. To keep the values, add the new column under another name, copy the values into it from your backend, and drop the old column in a later release.
- 9f5b7ab: `jazz-tools migrations create` no longer writes add and drop steps for a column that may have been renamed. When an added column has the same type as a removed one, the stub leaves both without a step and a TODO that names the choice: `m.renameFrom("old")` keeps the values; `m.add` and `m.drop` start the column empty. `jazz-tools validate` refuses the file until the TODO's column has a step. Before, renaming an optional column silently made every value read null after deploy.
- 52a7995: Migrations get `m.add.uuid({ default })` and `m.drop.uuid({ backwardsDefault })` for a plain `s.uuid()` column. `jazz-tools migrations create` now writes them for such a column, instead of `m.ref("TODO_TABLE", ...)`, which named no real table and still validated and deployed. A column that references a table keeps `m.add.ref("table", ...)`.
- 3ca94c7: A column a migration adds with a default now gets that default on a local-first device that heard about the new version from the server while an older tab was still open. Before, the device's existing rows read `null` for that column even after reloading onto the new version, while a fresh device read the default. The sync server now sends each added column's default with the catalogue. A device that already added such a column as `null` keeps it that way until its local store is cleared.
- 9977b52: Fix authorised reads when one account claim is compared with both nullable ownership and required membership UUID columns. Finalise parameter types before checking predicates so anchored exact-base aliases consistently require the strongest UUID carrier in every comparison order and after canonical revalidation. Nullable-only groups retain nullable bindings, contradictory null checks reject consistently, and membership, containment and checked literal inference retain their operator-specific semantics.
- b21d332: A Node client no longer hangs when its upstream connection is established while a local read is suspended between evaluation turns. Synchronous binding calls now advance suspended reads instead of spinning on the state those reads hold.
- 7e56c40: React Native: when the server refuses a session's bearer (for example one that expired while the app was in the background), the native socket no longer retries it forever. It stops and reports the refusal, which reaches the app as an auth failure. The account then renews its token and reconnects, instead of the app crashing on an uncaught tick error. Other connection refusals (TLS, a proxy refusing the upgrade) are still retried.

  An account now renews on any refused credential, including one the server calls invalid, as after a signing key rotation. It does not renew when the app has that auth mode disabled, since a new token cannot fix that. A renewal that hands back an already-expired token renews again, under the usual backoff.

- f2a817e: React Native: a refused credential no longer fails the native foreground's ticks. The native socket stops and reports the refusal as connection state, the same way the web socket path does, so local reads and writes keep working while the app renews its token, and the renewed token reconnects.
- d54110a: React Native: a native upstream connection that fails for a reason other than the credential (TLS behind a captive portal, a proxy refusing the upgrade) no longer crashes release builds. The failure is reported as connection state, as on the web: the remote link shows as unavailable, local reads and writes keep working, and the link recovers when the connection does.
- 586d2df: New permissions reach every session at once. When a backend publishes a permissions bundle the core has not seen, the core ends every session pinned to another bundle with a retryable close (`NotReady`, retry later). Each client reconnects through whichever backend serves it now and is pinned again by that backend. This applies to every deployment of the app: a preview or canary deployment that publishes new permissions reconnects the sessions of all other deployments too, and they pin themselves to their own bundle again. Publishing a bundle the core already has ends no one: a cold start, a deployment that publishes the same permissions as another, or a rollback to an earlier bundle. Unpinned links (the system's, an admin's) are never ended. Schema-only changes still reach sessions through lenses, without a reconnect.

  There is no revocation list. To retire permissions that grant too much, deploy fixed ones and delete every deployment that still serves the old ones, including older production and preview deployments that are still reachable.

- 5ea793f: The core no longer keeps a current permissions head: every session is governed by the bundle it pins.
  - `GET /admin/permissions` and `fetchStoredPermissions()` are removed, along with the `StoredPermissionsResponse` and `StoredPermissionsHead` types. List bundles with `GET /admin/bundles` and `fetchPublishedBundles()`. `FetchStoredPermissionsOptions` is renamed `FetchPublishedBundlesOptions`.
  - Deploying admits a deployment's schemas (the first one included) without making any of them current, and a core no longer re-applies a stored head on startup. A server refuses a catalogue change that would make a schema current.
  - The `permissions_head_missing` rejection reason is removed: no write waits for a permissions head any more; a client meeting it from an older core treats it as an unknown rejection reason.
  - Rust: `prepare_catalogue_change` no longer takes a `revision`.
  - The migration graph (`GET /admin/migrations/graph`, `fetchMigrationGraph()`) reports `latestBundleSchemaHash`, the schema of the bundle published last, in place of `activeSchemaHash`. Bundles are stamped in publication order, so a bundle published in the same millisecond as another still sorts after it, and publishing an existing bundle again does not make it the latest. `jazz-tools migrations create` without a local snapshot uses that schema as its baseline, and the graph marks it "(latest bundle)". `fetchMigrationGraph()` still reads an older core's `activeSchemaHash`.

- 6d7aba2: The `jazz-tools server` and `jazz-tools create` commands are removed, and the package no longer ships native binaries. Jazz runs inside your backend: `createJazz({ store: sqlite({ path }) })` serves sync from your own server and `createJazz({ store: remote({ url, appId, secret }) })` uses Jazz Cloud. Start a project with `npm create jazz`. The CLI keeps `validate`, `schema compile`, `migrations create` and `migrations graph`, and the removed commands say what replaced them.
- abb6902: A device keeps writing when its account signs in another way. A local-first guest who signs up through the app's backend, or an account that later signs in under another issuer or a linked identity, keeps writing from the same device without "commit names a node another identity writes as" refusals. The node moves to the account's newest signed-in principal; a local-first guest key never takes a node back, so a leaked guest key can't write as a signed-up device.
- 676fed7: `jazz.nodeHandler` passes requests for the app's own routes on without touching their body, so mounting it after a body parser such as `express.json()` no longer turns every other POST into a 500 ("Response body object should not be disturbed or locked"). A request for a Jazz route whose body another handler already read now fails with an error that says to mount `jazz.nodeHandler` before body parsers; a buffer left by `express.raw()` is used as the body.
- e432352: Fix nullable group keys having different public representations in aggregate reads and subscriptions. One-shot reads now preserve NULL group keys and use the same logical result types as snapshots and live updates.

  Fix live aggregates losing nullable groups when their source rows change. Updates now find the indexed group using the same nullable key encoding, preserving counts, sums and group identity.

- a1ce928: An offline write that a tightened deployment refuses is now reported. Waiting for a write at the `local` tier no longer counts as handling a rejection that arrives after the wait resolved, so `onMutationError` fires when the authority later refuses it and the row reverts. A later write built on the refused one now fails with the refused write's cause, for example "the write was built on a write the authority rejected (permission denied: …)", instead of a bare "built on a write the authority rejected".
- 918c609: A `sqlite()` store is shared again between `next build` output and code Node runs unbundled (`next dev`, a `tsx` seed script, a custom server's own `createJazz`), for an app with migrations. Next's server build can load `jazz-tools` twice: once for the module that defines the app, once for the one that opens the store. The migrations `defineApp` records were private to the first copy, so the second opened the app without them, as though its current schema were its first. The store then refused one runtime or the other: "it was opened without the app's lenses into it" or "deployment cannot replace the runtime genesis schema". The app's schema now carries its migrations itself, so every copy reads them.
- 4d27968: Relation queries and relation-backed policies now share one relation IR and one lowering, so a relation means the same thing in both.

  Some permission policies that used to compile while silently ignoring part of their condition, and so granted more access than written, are now rejected when the schema is loaded. These shapes can be built with the `jazz-tools` permission builders:
  - Chaining `.where()` or `.join()` after `gather(...)` (or after a hop from it) so that the access rows are tied to the protected row a second time, for example `.where({ resource: todo.id, grant_role: todo.ownerId })`, or so that a joined relation itself filters on the protected row.
  - Filtering the rows a gather reaches while keying them on a column of the protected row, for example `.where({ id: todo.teamId, archived: false })`. That filter used to be checked against the protected row instead of the team. Put such filters in the gather's `start` or `step` instead.

  Policies built only from the supported single-correlation shape, such as `reachable.hopTo(...).where({ resource: row.id, grant_role: "viewer" })`, are unaffected.

  Hand-written relation IR changes:
  - Policies accept unbounded (`Fixpoint`) gathers.
  - Queries accept the scalar recursive step and seed hops that policies already accepted.
  - In queries, `= null` and `!= null` now test nullness, as the `jazz-tools` builders already emit them.
  - Both reject ordering comparisons against null.
  - A joined gather step may only project columns of its output row, named by scope.
  - A gather seed hop must name the hop target's `id` by scope.
  - Policies now reject, instead of silently dropping:
    - a row correlation (`= RowId(Outer)`) under `Or`, `Not` or an enum payload;
    - gather seed or edge filters that correlate with the protected row, and frontier row reads outside a gather step;
    - access rows correlated with the protected row more than once, correlated below their join, or joined to further tables;
    - a relation join on more than one equality, including inside a legacy `Exists` condition;
    - a correlation more than one join below the correlated root.

- 7cc229d: Text merge columns can now be optional: `s.string().optional().merge("text")` (and `"markdown"` or `"html"`) no longer throws. Concurrent additions to a `null` column are all kept, the earlier write first, as over an empty string. A write that sets the column to `null`, or a write that lands on a `null` someone else set meanwhile, is not merged: the later write wins the whole value.
- b2f42a9: Release private prepared query graphs when retained server subscriptions close. Clean up cancelled or rejected live binding admissions, including projected queries, without leaving orphaned bindings or disturbing other subscribers.
- 3efb401: Offline writes waiting to upload are now stored in tables shaped like the rows they write, with one row per written cell holding a plain SQLite value, instead of as encoded sync messages. A future change to the sync protocol no longer strands writes a user made offline before upgrading.
- a7472af: `createJazz` no longer makes its permissions current on the core when it boots. It publishes them as a bundle, addressed by its content, and the core governs every session that backend opens or relays (browser sockets, guests, and its own `forReqUser` writes) by that bundle alone. Two deployments of an app on one core now each serve their sessions by their own permissions, so a newer instance booting no longer takes over an older one's sessions, and a rollback is publishing the older bundle again. Upgrade the sync server before the app: an older server publishes no bundle, and `createJazz` refuses to start against it.
- 4e81ee8: Each live result reads as of the position its own read is settled through, and a one-shot read as of the connection's, whenever the local store holds newer versions from others. Against a sharded upstream a result then never shows part of a commit its read has not settled. Your own writes always show. Nothing changes against an unsharded server.
- 0f93fc8: Validate a createJazz session's serializable reads by its permissions bundle, so serializable transactions no longer always fail with a serialization conflict when the store's own permissions differ from the bundle's.
- df13889: Reject hand-written relation policies whose `Gather` the permission engine would have lowered to broader access than the relation describes: a Gather on the right side of a join, column frontier or dedupe keys, recursive or seed hops that are not an inner join onto the target row id, a step that projects anything but the target row id, and a seed keyed by a claim comparison other than equality. Policies built with the `jazz-tools` permission builder never produce these shapes. A stored schema containing one now fails to compile when it is published or loaded, with an "is not supported in policies yet" error, instead of granting the wider access.
- 702264f: Uploading a large value no longer blocks the JavaScript thread for seconds. Encoding each outgoing 1 MB piece took about 90 ms, so a 100 MB upload froze a Node backend's event loop (or a browser tab) for around 10 seconds. Large byte strings are now copied whole, which takes a few milliseconds.
- e6bdb4d: A write made through a schema version the server has not deployed yet is no longer lost in silence. Offline it stays pending and uploads under its version once the server has it; if the server still lacks that version when the write syncs, the server refuses it with the new reason `schema_version_not_deployed` (code `write_rejected`), which points to an app released ahead of its schema. A store that wrote before it became a replica now keeps those rows and refuses its upstream with an explicit error, rather than losing them on its first connect.
- 519e1e7: A write built on another write that the server rejected is now rejected too, with the new reason `predecessor_rejected` (code `write_rejected`). Before, it was applied over the server's row and brought back the values of the rejected write. This includes a delete made after a rejected edit of the same row: retry it once the row shows the server's version.

  App columns can no longer be named `rid`, `_branch`, `_clock`, `_writer`, `_state`, `_base`, `_touched` or `_partition`: those names are taken by the store's own row columns.

- ed15adf: Add `jazz-tools/prosemirror`: keep a ProseMirror editor in step with a markdown text column. `toMarkdown` writes a document as canonical markdown with a map between editor positions and markdown offsets, and `markdownSync` with `applyMarkdown` writes local changes as whole values and applies merged values as the smallest change, keeping the cursor on its text.
- 9d815b3: `jazz-tools/prosemirror` adds overlays and selection presence: comments, highlights and collaborators' carets and selections are stored as text anchors and ranges and drawn as decorations, never written into the markdown. Each one follows its text through merged values, and comes back orphaned when its text is gone or drifted when it should be stored again.
- c510fd6: Expose `db.captureSnapshot()` and typed, versioned snapshot references for frozen branch bases. Add persistence helpers, explicit unavailable-history checks, native foreground capture support, and a maintained example covering restoration and draft edits.

  Existing compatible React Native builds continue to support existing operations. Only snapshot capture requires an updated native build; older builds report `UnsupportedSnapshotError` when capture is called.

  Open frozen subscriptions retain their captured base values through later writes and transaction fate changes. Reopening still requires the captured history to remain available.

  The TypeScript `snapshot` option now requires a `SnapshotRef` string. Replace hand-built snapshot field objects with `db.captureSnapshot()` or restore a saved string with `parseSnapshotRef()`; field objects passed to this option now throw `SnapshotRefFormatError`.

- 8d1692f: Query hooks now return the `db` handle next to their data, so a component that reads and writes needs one hook instead of two: `const { data: todos = [], db } = useAll(app.todos.where({ done: false }))`. This covers `useAll` and `useOne` in React, React Native, Expo, Vue and Solid, and the `QuerySubscription` / `QuerySubscriptionOne` classes in Svelte (`todos.db`). The React suspense hooks change shape to match: `useAllSuspense` and `useOneSuspense` return `{ data, db }` instead of the bare rows, so `const todos = useAllSuspense(query)` becomes `const { data: todos, db } = useAllSuspense(query)`. Vue's `useAllSuspense` / `useOneSuspense` gain `db` too. `useDb()` and `getDb()` stay for components that only write.
- 5a12685: Clearer errors for three easy React mistakes: `<JazzProvider serverUrl=…>` given a `fallback` prop now says to use `loading` (before, sign-in failed with "could not be cloned"); `useJazzSession()` under `<JazzProvider>` now points to `useJazzAuth()`; and a destructured `const { upgradeToLocalFirst } = db` now throws instead of resolving without upgrading.
- cb10f67: A client that reconnects after its connection to the server drops no longer fails with a `channel credit sequence mismatch`. Server messages the dropped connection had received but not yet processed are now discarded instead of being fed into the new connection.
- 1b67ead: A reconnecting client no longer sends frames produced for the dropped connection on the new one, which could fail the reconnected link with a channel credit sequence mismatch.
- 73afcef: A server now tells a client from 2.0.0-alpha.59 or earlier to upgrade, with an `unsupported_protocol_version` error that client can read. Before, the old client failed with "websocket received semantic frame before server hello", because the server's error frame used a newer layout.
- ee9ebd0: `createJazzClient` now refuses an option that holds a function or class, such as a `WebSocket` class, as soon as it is called. Before, the option reached the client's config and broke later, in the first sign-in, with "could not be cloned". No client option takes one; the client uses the platform's own WebSocket.
- adb7c8b: Reads over many rows whose relation-backed read policy refers to the row only by its id (an access edge naming the row, possibly reached through a recursive group closure) now evaluate that policy once per read instead of once per row. A first sync over many rows inheriting such a policy through their parent reads several times faster on the server. Write checks and rechecks of a few rows keep the per-row form, which seeks only that row's grants.
- 8a4345e: A tab keeps receiving updates to its own row through its worker after another user writes a version of that row on another branch that the tab may not read.
- 1b87158: A relay (a browser worker or a native relay) now refuses a session of another identity with the error reason `identity_mismatch`. The browser worker admits each tab as the author the tab connected with, and refuses one whose author is not its own. Before, it relayed such a tab's writes under its own identity, so the server attributed them to the worker's user. Tabs signed in as the worker's own user are unaffected.
- 7944b3f: Fix device relays that tick only when frames arrive (such as the React Native native relay) holding back what the server sent: a foreground's subscription now opens, and live changes arrive, in the relay tick that receives them instead of waiting for an unrelated later tick.
- 5fbb377: A browser tab served through a SharedWorker reads each live result as of its own upstream read's settle, the way a direct client does, and hears each move of the upstream's position even when no rows changed.
- 600c9fc: A `remote()` backend now reconnects after its core restarts. While the core was down, a reconnect attempt failed with only a socket error and never a close, so the backend waited on it forever: requests that needed the core hung, and `close()` had to wait out its sync timeout. Failed attempts now end, and the backend keeps retrying until the core is back.
- a7b8e1f: Fix remote reads and subscriptions asked right after a burst of writes sometimes missing those writes (most visibly in nested relations): the read now always reaches the server after the client's earlier commits. While the server's large-value upload limit holds a client's write back, that client's reads of the tables it writes (or whose permissions depend on them) wait for the upload to be admitted; its other reads are still served right away.
- 9eed461: A remote-tier subscription no longer stops for good when the sync server is unreachable for longer than 7.5 seconds. The client keeps reconnecting, and the subscription picks up changes again once the server is back.
- 9b077ff: Remove `jazz-tools deploy`. createJazz publishes your schema, its permissions and its migrations when your backend starts, so deploying the backend is the deployment. Running `jazz-tools deploy` now exits with an error that says so. `jazz-tools migrations create` and `migrations graph` are unchanged.
- d396059: Remove the `policy.<table>.managedByCreator()` and `isCreator` permission shorthands. Write the creator condition explicitly as `{ $createdBy: session.user }` on each rule instead, for example `policy.todos.allowRead.where({ $createdBy: session.user })`.
- 9515f60: **Breaking:** Removed `defaultDurabilityTier`. Reads default to `"local-first"` in browsers and React Native, and without a configured server; other environments with a server default to `"remote"`. Set `tier` on individual reads to override this behavior.

  Also removed, as part of the same cleanup:
  - The `tier` option on Node clients (`createJazzClient`). A backend that set `tier: "local"` with a `serverUrl` used to read local-first; it now reads `"remote"` by default and waits on the server. Pass `tier: "local-first"` on reads that should not wait.
  - The `clientId`, `runtimeSources` and `tier` fields of the TypeScript `AppContext` config. The client `runtimeSources` option is unchanged.
  - The `sqliteStorage` option on React Native `createDb()` (`ReactNativeDbConfig`). It was always rejected; storage is owned by the native runtime.
  - The React Native exports `UnimplementedSqliteStorageDriver`, `ReactNativeSqliteConnection`, `ReactNativeSqliteStorageDriver`, `ReactNativeSqliteTransaction`, `REACT_NATIVE_SQLITE_STORAGE_REJECTED_ERROR` and `REACT_NATIVE_SQLITE_STORAGE_UNIMPLEMENTED_ERROR`.
  - The `--jazz-bin` flag of `jazz-tools validate`. It had no effect.

  TypeScript reports the removed options. Plain JavaScript ignores them silently, so remove them from your config.

- 7dcde2b: Breaking: remove the dev plugins. `jazz-tools/dev/next` (`withJazz`), `jazz-tools/dev/vite` (`jazzPlugin`), `jazz-tools/dev/sveltekit` and `jazz-tools/dev/expo` are gone, along with the managed dev server, schema watcher and env-file loading they ran. Jazz runs inside your own backend through `createJazz`, so there is no separate dev server to start. What's left is plain bundler config:
  - Next.js: `serverExternalPackages: ["jazz-napi"]`.
  - Vite, for the local-first client: `optimizeDeps: { exclude: ["jazz-wasm"] }`, with `jazz-wasm` as a direct dependency of your app (the plugin used to alias it for pnpm's strict layout).

  `jazz-tools/dev` and `jazz-tools/testing` keep `startLocalJazzServer` and `deploy()` for tests and fixtures.

- 4109163: Fix writes to a table or column a migration added being rejected with "value does not match type U64" once a SQLite core reopens (a dev-server restart, or a Vercel Sandbox core waking after its idle stop). A reopened core now knows every stored column by the type its schema version declared, not only the columns of the schema it reopens under.
- ad9ede6: The background upgrade from the thin client to the local-first client now happens in place. The session keeps its client and `Db`, and that `Db` hands its live queries, listeners and writes to the local-first one. Apps that kept the `Db` in a variable keep working. Framework providers no longer remount their tree (Vue, Svelte, Solid), so component state and half-typed input survive. React queries don't drop back to loading either.

  Signing in, signing out and switching accounts still give the session a new `Db`. The old one now ends its live queries with a `DbReplacedError`, and throws it on writes, `subscribe` and `onMutationError`, instead of going silent. The error says to read the current `Db` from `session.getSnapshot().client` inside `session.subscribe(...)`.

- c0f7b49: Stop a durable replica from reusing transaction ids after its file reopens without commits it already uploaded (a browser tab or worker killed before IndexedDB persisted them, power loss, or a restored backup). The authority deduplicated the new commit as a resend and the write was silently lost; file-backed replicas now number their commits no lower than their wall clock.
- a7809ed: `JazzBackend.forCurrentReqUser()` (`jazz-tools/effect/backend`) no longer takes the request body from the handler it wraps. It handed `authenticate` the whole request, body stream included, and on some effect versions (4.0.0-rc.118) that consumed the body, so a handler's `HttpServerRequest.schemaBodyJson` then failed. `authenticate` now gets the request's method, URL and headers, which is all it needs to decide who is signed in; the body stays for the handler.
- ef16565: Reserve the column name `_partition` for the partition sharded deployments store each row under: a schema can no longer declare an app column named `_partition`.
- 971bf7f: A reopened app reads the rows it kept as of the last position its server settled, and keeps naming its own writes accepted past that position, until the server settles again.
- 6ec4760: Restoring a row a client has not loaded now fails with the same `not_observed` error as updating one ("... is not loaded locally; read or subscribe to the row before updating it"), instead of claiming the row does not exist.
- 94b0641: Restore five guarantees from before the SQLite port:
  - A transaction's write policies are checked against everything the transaction writes.
  - Permission advice answers can no longer resolve a different request.
  - The Rust client reports a fatal sync error instead of stalling.
  - A later schema version can add a `branchBy` column that has a default.
  - A store keeps a refused transaction's payload until its host has reported the refusal.

- 087fbdd: Clients now resume their subscriptions from where they last settled when they reconnect, instead of being sent every row again, including sessions pinned to a permissions bundle (every `createJazz` client) and sessions with claims. The server names each session's read context in its `Welcome`: a digest of the bundle it is pinned to and its claims. The client stamps each stored watermark with that digest, and the server resumes only when the reconnecting session has the same one. Under another bundle or other claims the read opens fresh, so rows the new permissions hide are evicted and rows they newly allow arrive. Claims that change with every token, such as `iat` or `exp`, make every reconnect open fresh. `Read` and `Welcome` change layout on the wire, so clients and servers from before and after this change can't decode each other's messages and must upgrade together.
- 2925d33: React Native: `write.wait()` no longer fails with "undefined is not a function". React Native's `AbortSignal` polyfill lacks `throwIfAborted()` and abort reasons, which write waits rely on; Jazz now adds them where they are missing.
- 14c8e93: Large values can live in an S3-compatible bucket: `sqlite({ blobs: s3() })`, `vercel({ blobs: s3() })`, or `jazz-tools server --blobs s3`. On Vercel, connect an AWS S3 bucket to the project through the Marketplace: the core reads `S3_BUCKET_NAME`, `AWS_REGION` and `AWS_ROLE_ARN`, and assumes that role with the function's own OIDC token, so you set no keys. Elsewhere it uses `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (or `AWS_ROLE_ARN` with `AWS_WEB_IDENTITY_TOKEN_FILE`). `s3({ endpoint })` reaches R2 or MinIO. Every chunk is put with its SHA-256, so the bucket rejects a corrupted upload. Bucket I/O runs beside the core's sync loop, so a slow bucket never stalls sync. A core warns when its bucket is in a different region from its Vercel region. A store on `"sqlite"` may move to `s3()`. Any other move is refused as not supported yet.
- ad480be: The `s3()` blob store now works out its bucket's region. On Vercel, `AWS_REGION` is set to the function's own region unless the project sets it, so a bucket in another region used to fail every request. Now, when the bucket answers that it is in another region, the core signs for that region from then on and logs a warning suggesting you set the region explicitly.
- c754b08: Several people typing at the same spot of a text-merge column now keep every character. Once their keystrokes had merged into one word, the next keystroke merged that word whole and dropped one person's letters; the same happened for numbers and for a word someone typed a space into. Core can merge such concurrent edits differently than before; upgrade every Core of a deployment together.
- f5ef995: Fix every session being refused with "permissions bundle … is published, but this store never admitted its write schema" after a deploy that only adds an index or changes a column default. The core now builds the new index, and serves sessions pinned to either deployment's bundle, before and after a restart; each writes with its own schema's defaults.
- 5d53912: Fix numeric ordering and equality for scalar float literals in query comparisons, including negative values and signed zero.
- e11c8df: Store and sync every row version at one ordered position instead of a (node, seq) pair. Unsettled writes now order last-writer-wins by their commits' hybrid clocks, so a worker and its tabs agree on concurrent edits even without a server. An explicit write time is recorded as `$updatedAt` but no longer orders the write, and a peer's clock is counted no more than 500 ms ahead of this store's own and never shifts the `$createdAt`/`$updatedAt` this store stamps. A tab that reconnects to a different or wiped worker drops the old worker's unsettled writes. A worker without a server keeps its tabs' writes pending until a server is added, and a serializable transaction waits for that server instead of being validated by the worker.
- 44d107b: Derive schema and inline permissions from one module evaluation. Without a separate permissions file, schema module side effects now run once per load, while independent loads remain isolated.
- c9d5de6: A backend's `forReqUser`/`forSession` read now returns rows the user can read through an `exists` policy on another table without that table having been read first: replicas receive the rows a correlated `exists` read policy rests on, as they already did for `allowedTo.read` parents. A reconnecting client no longer receives such rows again when it already holds them.
- a02d892: Reuse graph output descriptors within one permission proof to avoid repeated analysis of shared inputs, while preserving validation errors and keeping reuse scoped to immutable graphs and database state.
- 9267930: `reachable_via(...).seeded_by(...)` now takes a session reference, such as `session.user` or `session.claims["sub"]`, instead of a raw claim name. A string such as `"sub"` used to build a policy that the schema load rejected; it now throws when the policy is defined.
- 73ff2ce: Fix the server spending CPU exponential in the policy depth to sync a table whose read policy consults its own table, such as "members of a workspace read its members". In BandBook, the fourth member to join a workspace took about a minute of server CPU; it now takes milliseconds.
- 4c48833: BREAKING CHANGE: Separate schema and migration namespaces; remove the combined `col` export.

  ```ts
  import { schema as s, migration as m } from "jazz-tools";
  ```

  - Replace `col` column builders with `s` (e.g. `col.int()` → `s.int()`).
  - Move `add`, `drop`, and `renameFrom` calls from `s` or `col` to `m`.
  - Replace `s.defineMigration` and `s.renameTableFrom` with `m.defineMigration` and `m.renameTableFrom`.

  Schema and permission helpers stay under `s`. Migration behavior and serialized formats are unchanged.

  Rewrite existing files in `migrations/` too, including already-deployed ones: `jazz-tools validate`, `jazz-tools migrations graph` and `deploy()` load the whole migration chain, and a file that still uses the old builders now fails with `Failed to load migration <file>` and a pointer to `migration as m`.

- 2a7c8ab: Keep the Jazz server inside its memory limit under load. The server now caps live WebSocket connections (default 1024, `--max-connections` / `JAZZ_MAX_CONNECTIONS`) and answers further upgrades with `503` and `Retry-After`, closes connections that send nothing for 60 seconds, and sizes one shared storage cache from the container's memory limit (`--memory-limit-bytes` / `JAZZ_MEMORY_LIMIT_BYTES` to override) instead of giving each internal store its own 256 MiB cache.
- 59dd3a5: A Jazz server keeps each app's rows, schema catalogue and accounts in one SQLite file, `jazz.sqlite`, in its data directory.
- 90e0a42: A row one subscription stops listing now stays on the device while another live subscription still holds it, whether as a result row or as a row it pulls in through an include, a nested array, a join, a gather edge, a policy input, or a union arm. Previously, after a reconnect, a row could disappear from a subscription that still needed it, because the server would not send it again. The server now tells the client which rows each live read holds, using a new `Holds` sync message sent with each read's opening and whenever that changes. The client drops a row only when no live read holds it. This adds a message to the wire, so clients and servers must upgrade together.
- 3e97129: Breaking: `session.user` is now the account, and `session.identity` is the exact login (`{ issuer, subject }`). This holds in permissions and on the client session (`useSession()`, `useAuthState()`, `db.getAuthState().session`).
  - `{ $createdBy: session.user }` matches rows written through any identity linked to the account, including alpha.59 rows whose author was imported with an account. `{ "$createdBy.identity": session.identity }` matches only the exact login.
  - Replace `session.user.account` with `session.user`, and `session.user.identity` with `session.identity`. The old forms throw an error that names the replacement. A mismatched comparison, such as `$createdBy` with `session.identity`, is refused when the schema compiles and names the forms that compare.
  - An accountless session (an anonymous reader) has `session.user === null`, so `{ $createdBy: session.user }` matches no row for it.
  - `{ $createdBy: session.user }` used to match only the exact login that wrote the row. It now matches the whole account; if you relied on the exact login, switch to `{ "$createdBy.identity": session.identity }`.
  - Redeploy your permissions together with the upgrade. A stored permissions bundle that still uses `session.user.account` or `session.user.identity` no longer compiles on the new server, so reads and writes under it fail until the new permissions are published.

- d9a4cbc: Settling many pending writes no longer slows down with the number of writes still pending. Before, every write the server settled replayed every other pending write, so a backend inserting 20,000 rows took minutes to settle them, and a read issued right after the inserts failed with "Timed out waiting for query coverage". A settled write now replays only the pending writes that share its rows, so settling 5,000 inserts takes about 2 s instead of 160 s, and the inserts themselves run several times faster. The speedup applies to writes on different rows: writes that all touch one shared row (a counter every write bumps, say) still replay together. A pending write through a branch view now also shows the base branch's new version as soon as it arrives.
- 51d24f9: Jazz now uses SHA-256 wherever it used BLAKE3. RFC 9562 UUIDv5 ids (account, app and object ids) are unchanged. Large-value chunk nodes are identified by plain SHA-256 over their encoding, so object stores such as S3 and R2 can verify direct client uploads against the node hash, and JavaScript can compute Jazz's content hashes and derived ids with WebCrypto. Schema hashes change too, so `jazz-tools validate` rewrites the hashes in your generated `migrations/index.ts`.
- b542178: Share a maintained subscription's output tables instead of copying them on every update, and borrow table schemas during query validation instead of cloning them on every lookup. This removes a large share of the schema copying a client does while it syncs a schema with many tables.
- 0af778a: Local-first auth hooks for React, Vue, Svelte and Solid now share one controller per secret store. Consumers of the same store share a single secret load, and a consumer that mounts later no longer reloads the secret. `login` and `signOut` reload every consumer even when saving or clearing the secret fails. A synchronous secret-store throw is reported as an auth error. Vue and Svelte warn once per distinct load failure.
- e32ee34: Servers now share one compiled query graph between subscribers of the same query. Previously every connected subscriber got a private copy, so server memory grew by a full query graph per open subscription. Each subscriber still sees only the rows its own permissions allow. Subscriptions whose query parameters differ, for example a chat id, still get separate graphs for now (#4017), and so do queries whose graph cannot yet keep subscribers apart, such as a count over rows with per-user permissions.
- 1d2632a: Reuse template expansion and binding isolation for shared inputs across the terminal outputs of one query, preserving permission checks and session isolation.
- 699ab44: Every client now reconnects to its server the same way: React Native and the Rust client back off with jitter (100 ms up to 5 s) and report an outage after 7.5 s, as the web and Node runtimes already did. The Rust client no longer retries a refused token; it waits for a new one, which `JazzClient::update_auth_token` provides.
- 625ca5e: Signing in works behind a host's JSON body parser. The browser asked the backend who is signed in with an empty POST typed `application/json`: Fastify refused it with 400 (`FST_ERR_CTP_EMPTY_JSON_BODY`), and `express.json()` mounted before `jazz.nodeHandler` swallowed it, so Jazz answered 500 and the browser stayed signed out. Requests without a body no longer carry a JSON content type. `nodeHandler` serves an empty body a parser already read, and a JSON body `express.json()` parsed (linking a guest sends one) as that JSON. A Jazz request whose body another parser took in another form still fails, now with the code `request_body_already_read`, which the client reports instead of a bare server error.
- 51cfde5: Signing out no longer fails once the server refuses this user's sign-in, and neither does being signed out by the backend. That covers a backend session that ended, an expired credential, and another user who signed in through the app. Before, a user whose session ended with a write still on the device was stuck on "Graceful shutdown could not synchronize pending writes; the context remains open", through Retry, sign-out and reloads, with no way back to sign-in. When another user signed in on a local-first browser without signing out first, every tab was stuck on that error instead of switching to them. Jazz now signs out (or switches) and warns about the refused writes. A persistent client keeps them on this device and uploads them when that account signs in again. A client that keeps nothing says it dropped them. An expired credential counts as refused: sign out after renewing it if its writes must reach the server first. A sign-out during an outage still fails, so the app can retry once the writes can upload. With `clearOnSignOut`, a sign-out now also warns how many writes that hadn't reached the server its wipe removed.
- 2a74594: `jazz.forReqUser(request)` and `jazz.withAttribution(request)` on a request that `authenticate` names no user for now throw a `RequestAuthenticationError` with `code: "signed_out"`, so `isRequestAuthenticationError(error)` maps it to a 401. They threw a plain `Error` before, which the documented mapping turned into a 500. An `authenticate` that throws still passes its own error through. In `jazz-tools/effect/backend`, the `JazzError`'s `cause` is that error, so a handler can tell a signed-out request from `authenticate` failing.
- 66fa2ac: A local-first guest who signs up in one tab while another tab is open no longer has the tab they signed up in stop syncing. That tab's new client was refused by the shared worker, which the other tab still held as the guest. It ended `offline` (`stopped`), read nothing, and its writes never uploaded. Now it shows `connecting` and joins once the other tab follows the sign-up, or goes away: the worker now notices a tab whose page closed, crashed or was discarded without closing its client, and lets go of what it held. Queries, waits and writes made in the meantime go on once it joins; writes stay in that tab's memory until then, so a reload before it joins still loses them.

  If the other tab doesn't let go within 30 seconds (it is frozen in the background, or runs a build that doesn't follow sign-ups), the tab reports `{ state: "offline", reason: "held-by-another-tab", retrying: true }` and fails what waits for the store with a `StoreHeldByAnotherTabError` (check with `isStoreHeldByAnotherTabError`), so the app can ask the user to close or reload the other tab. It keeps trying in the background and joins as soon as it can. Any other configuration a worker refuses, such as an older deploy's schema in another tab, still fails visibly.

- 8dfebc7: A web or Node client now notices a connection that went silently dead, such as a half-open TCP link or a stalled proxy, and reconnects. Before, it kept showing `connected` (or a thin client stayed `connecting`) while nothing arrived and pending writes never landed, until the page was reloaded. The server now sends these clients a small heartbeat with its keepalive ping every 20 seconds, and a client that hears nothing at all for two minutes drops the link and reconnects. Clients on the native transport (React Native, and backends using `remote()`) don't have this yet.
- b0ff14b: `linkWithBackend()` no longer sends the guest's sync token. The client asks the backend for a challenge that names the signed-in user and expires after two minutes, and signs it with its local-first key. The core links on each proof once. A leaked, unexpired guest token can no longer link the guest's account to someone else. The local-first auth module gains `signChallenge` and `verifyChallenge`.

  `createJazz({ guestKeyAfterLink: "revoke" })` retires the guest's local-first key once it links, so only the signed-in user opens the account from then on. The default, `"keep"`, leaves the key usable as today.

- 5ee8ead: Jazz now logs slow queries on every host: the server, browser tabs and workers, React Native, Node backends, and the Rust client. Each warning names the app and one query shape that held the database for 50 ms or more, with how often it ran, how long it took in all, how many rows it scanned, SQLite's query plan, and which index would likely make it fast. The first slow shape is reported at once, later ones at most every 10 seconds. JavaScript clients write it with `console.warn`; the server and the Rust client write it with `tracing`. Change the threshold with `slowQueryThresholdMs` in the client config (or `JazzClient::set_slow_query_threshold` in Rust, `JAZZ_SLOW_QUERY_MS` on the server); `0` turns the log off.
- d32a042: A sync server no longer holds unbounded output for a client that reads slowly or stops reading. Once what earlier ticks queued for a session and the client has not read passes twice the session's biggest single tick (at least 64 MiB), the server closes the session with `Backpressure` and asks the client to retry later, instead of growing until the process runs out of memory. One tick's output, such as a large first result, is always sent whole.
- c8d47ff: Store a pending upload a row per op instead of as one encoded message, so a
  store with a small value limit (a Durable Object's 2 MiB) can keep commits
  that travel in several sync frames. Refused commits kept for retry store
  their ops the same way.
- 68dd540: Jazz stores and queries data in SQLite on every platform: a SQLite file on Node, React Native and the server, and a SQLite file on IndexedDB in the browser. Local stores written by alpha.59 and earlier (native, native relay, Core and browser) are refused with `UnsupportedStorageCodecs` (`unsupported_storage_codecs`) and left unchanged. See the upgrading-from-alpha-59 changeset for what to do with them.
- ff66014: Large values' bytes can live outside the SQLite file. `sqlite({ path, blobs })` takes `files({ dir? })` (the default, one file per chunk in `<path>/blobs`) or `"sqlite"` (inside the database file, not recommended). The sync server takes `--blobs files|sqlite` (default `files`) and `--blobs-dir`. Rows and the chunk index stay in the database; bytes move out on later ticks, so an existing store moves its large values out by itself. A store keeps its blob store after that: switching back to `"sqlite"` or to another directory is refused as not supported yet. The `vercel()` store's Sandbox core keeps large values in SQLite until it gets a network blob store.
- 10e2c3b: Keep a pending transaction read at the writes staged when it began, even when later writes arrive before the authority replies. The final commit still includes all staged writes.
- b22d0a9: A transaction whose permission checks read many of the rows it writes (for example a long chain of rows that each reference the one before) no longer fails on a Durable Object SQLite store with "variable number must be between ?1 and ?100". The check now passes those rows as one parameter.
- b91cb28: Preserve optional storage-format identifiers when rebuilding storage refusal
  errors from bindings or worker messages. Keep the original error unchanged when
  its codec lists are incomplete or its format identifier is malformed.
- cf4080e: Give every table and column a stable identity derived from the authority's
  stored names, mirrored to replicas in the sync catalogue. A replica refuses
  an upstream that belongs to another app, and a column that is dropped and
  added back keeps its identity and values only if its type is unchanged.
- 793a601: Abort failed streaming uploads without waiting for application source cleanup.
  Release browser reader locks and request unfinished iterator cleanup while
  preserving the original upload or source error.
- d7d686c: A browser behind a proxy that never answers WebSocket upgrades now syncs. Examples are `vite preview` without `ws`, or a fetch-based proxy in a framework's server hooks. Before, the socket stayed connecting forever, so the HTTP stream fallback never started and nothing synced. Now a socket that hasn't opened after 10 s counts as failed. If the backend answers plain requests and says it upgrades sockets, two such hangs in a row switch the page to the HTTP stream, with a console warning that says why. It takes two because a scale-to-zero host can hold the first upgrade after idle while it starts.
- 137a57f: A browser on a backend that upgrades sync sockets (`attach()`) now falls back to the HTTP stream when it sits behind something that doesn't pass WebSocket upgrades on, such as `vite preview` with `ws: false`, a framework's fetch proxy, or some PaaS edges. Before, it retried the socket forever and writes never synced, with no error. After three sockets in a row fail while the backend itself answers, it switches to the stream for as long as the page stays open, and logs a warning that says why. A backend that is down or restarting in between starts the count again. If the backend refuses the page's origin (a proxy that rewrites the Host header), the client says so once and stays on the socket, because the stream would be refused too.
- 761cdba: Transactions now take `insertStreaming`, `updateStreaming` and `upsertStreaming`: the streamed value is staged in the transaction and commits or rolls back with it, in local-first, React Native and thin clients alike. A streamed value is held for its transaction for the store's staging max age (10 minutes by default); a transaction left open longer is refused at commit with `streaming upload expired`.
- 4bd3309: Keep streamed uploads bound to their original database, schema and target column. Reclaim abandoned uploads during normal maintenance while preserving live streams and committed values. Cleanup waits until an open transaction ends, so rollback cannot lose an abandoned upload’s reclamation request.
- c584159: Subscriptions can deliver a `string` or `bytes` column's changes as splices: name the columns in the `splices` query option and read them from `onUpdate(rows, { splices })`. On a range select the splices are relative to the selected window. Columns of other types, transformed columns, and range-selected columns that a computed field reads are refused as not supported yet. The React Native native relay ABI is now 4, so the JavaScript bundle and native build must match.
- e678a03: Fix `useAllSuspense` and `useOneSuspense` reporting a hook-order change (and a recoverable concurrent-render error) when their first result arrives before React yields.
- beb79c4: A sign-out or a switch to another user no longer warns about refused writes when the previous user left none behind.
- bec88ce: A serializable commit refused before it is sent is reported as serializable. A server that cannot send to a session now records why for its host before closing it. Pending uploads stored in another layout are refused as an unsupported storage format, and a settled upload's stored rows are removed in one statement.
- 803a188: Add a sync status API. `db.getSyncStatus()` returns the upstream connection (`local-only`, `connecting`, `connected`, or `offline` with a reason) and how many committed transactions the server has not accepted or rejected yet, plus a `synced` flag. `db.onSyncStatusChange(listener)` reports changes, and `db.waitForSync({ timeoutMs })` resolves once every earlier write reached the server, waiting through outages like a `global` write wait. In the browser, both count only the current tab's own writes.

  The frameworks get the same status: `useSyncStatus()` for React, React Native, Solid and Vue, `syncStatus()` for Svelte, and a `syncStatus` stream plus `waitForSync` in the Effect layer.

- 2691885: Fix a browser tab that could rarely stop hearing from its shared worker right after it connected, which left its queries and waits hanging. The worker watches a lock each tab holds for as long as its page lives, so it notices a tab that went away. It could ask for that lock before the tab held it, get it at once, and drop the live tab. A tab now names its lock to the worker only once it holds it.

  Also, a backend watch that keeps getting 404s now stops after exactly its third answer. It had compared the clock with its retry waits, and a 1 ms disagreement between them could add one more retry.

- c63b143: Fix a browser tab's write failing with a storage error ("UNIQUE constraint failed") after its worker shared another tab's unconfirmed change to the same row, and keep a tab's own unconfirmed inserts its own while its worker uploads them.
- d73ddff: Add `db.textAnchors()`: capture cursors, selections and comments on a text value as plain `{ before, after }` anchors and `{ before, matched, after }` ranges, and find them again in later values with a confidence and an ambiguity flag. Tools and LLMs can write them from the current value alone. `jazz-tools/prosemirror` adds `captureAnchor`, `resolveAnchor`, `captureRange` and `resolveRange` for editor positions. Browser, Node and React Native runtimes support them.
- 6013e92: Two people typing into one text-merge column at once no longer lose characters. `db.update` takes `editedFrom: { column: value }`, the value an editor last showed or wrote; when a merged value reached the local store before the editor showed it, the write is merged over that value instead of undoing it. `markdownSync`'s `onChange` now receives `{ editedFrom }` as its second argument; pass it on: `onChange: (body, { editedFrom }) => db.update(app.notes, id, { body }, { editedFrom: { body: editedFrom } })`. Merges also keep both sides' letters when two people type into the same word. `editedFrom` is not supported yet in branch views or on columns with a transform, and throws there. Because of the in-word merge, Core can merge the same concurrent edits differently than before (`cat` edited to `cart` and to `cast` now gives `carst`); upgrade every Core of a deployment together.
- 4b94368: New `textFieldSync` in `jazz-tools/text-field` keeps a plain `<textarea>` or `<input>` in step with a text merge column. It writes each change with `editedFrom`, and applies merged values as a change, so the cursor stays where it was and no keystroke is lost when several people type at once. The `<textarea>` snippet in the collaborative text editing recipe used to lose characters and move the cursor to the end; it now uses `textFieldSync`, with an uncontrolled field (`defaultValue`).
- a638a1c: Typing into a long text document now costs a few hundred bytes per keystroke on the wire and in history, not a copy of the document. A whole value written over a chunked one is stored as the splice that makes it, a text merge on the server is written the same way, and text columns with a `text`, `markdown` or `html` merge strategy are chunked from 4 KB instead of 64 KB. Filters and sorting do not read those columns' values over 4 KB, as for other values over 64 KB.
- ee4de47: Add opt-in text merging for string columns: `s.string().merge("text")`, `.merge("markdown")` or `.merge("html")`. The column still stores a plain string (large values included), and concurrent edits to it merge instead of the last write winning. Disjoint edits all survive, an offline chain of edits merges each one over what its writer saw, and where two writes replace the same span the later one wins. A write built on an edit the server rejected is rejected too. Markdown and HTML merges keep delimiters, link targets, tags and entities whole, but are not tree-aware yet. A schema naming a merge strategy this version does not know is now refused by name.
- 95e49a9: When a text merge runs past its work budget and the later write stands as sent, the server now logs a warning that names the app, the table, the row and the column, because a concurrent edit has left the current text (history keeps it). Until now this happened silently.
- 5b2ee4c: Text merge columns now keep an edit with its paragraph, list item or sentence when someone else moves that block at the same time, line up renumbered lists by their words, keep a trailing newline at the end, and never leave an unmatched tag in HTML columns.

  Known limitation: when two people move the same section to different places at once, the section ends up once but a stray `## .` is left where it was (#4646).

- d95da94: Browser apps now start on the thin client: `<JazzProvider>` (and the Vue, Svelte and Solid providers, through `createJazzClient`) opens a thin client unless told otherwise, so the first load fetches no WASM, worker or local storage. Pass `client={() => import("jazz-tools/local-first")}` to upgrade to the local-first client in the background once the page has loaded, or call `useDb().upgradeToLocalFirst(() => import("jazz-tools/local-first"))` to upgrade on demand. A browser that upgraded an account before opens it local-first straight away, so it works offline. `jazz-tools/react` (and the other framework entries) no longer import the local-first client statically; `createAccountManager` and a provider given an explicit `config` load it on first use. The browser account store behind `createAccountManager` from `jazz-tools/thin` now needs Web Locks, as the local-first one already did, and throws without them; outside a browser with Web Locks, pass an atomic `store`.
- d697c53: Add `jazz-tools/thin`, a thin client that asks the server for query results instead of syncing a local replica: no WASM, worker or local storage, the same `Db` API, and self-signed sign-in in plain JavaScript. Writes, transactions, branch and snapshot views and large-value streaming all run on the server. Offline writes are not supported in thin mode yet, and a transaction open when the connection drops (including the reconnect a credential renewal takes) fails with `ThinTransactionLostError` instead of committing.
- 6245efe: After the in-place upgrade to local-first (under a Jazz provider or `createJazzClient`), a read the app made on the thin client while the server was down no longer stays with the thin client, which waits for its own unanswered writes. The local-first client takes the read over. A `local-first` tier read answers from what that client has. A read at the remote tier still waits for the server, now through the local-first client.

  On the thin client, a write that may have reached the server before the client stopped for good now fails as having an unknown outcome, not as rejected. A write that never reached the server, whether the client closed or stopped for good, fails with `ThinRequestNotSentError`. A mutation-error listener reports it with code `not_sent`, not `outcome_unknown`.

  The standalone `upgradeToLocalFirst` from `jazz-tools/thin` now returns even while the thin client waits for the server to answer its writes. A read on the old thin `Db` that never reached the server fails with `ThinRequestNotSentError`, now exported from `jazz-tools/thin`, so it can be made again on the new `Db`. Shutting the new `Db` down also closes the old thin runtime.

- 0d2c69b: A thin client connected again with a different server URL or credential now ends any write that is waiting to be resent as `outcome_unknown`, as `updateAuth` already does, instead of resending it as someone else. An open connection bound to the old credential is also replaced: before, `connect()` kept it.
- fb5c8fa: A thin client whose server can't serve its schema (a bundle built against a schema that isn't deployed) now fails its reads and writes with the server's error instead of leaving them pending forever. A `db.all()` or `db.one()` that was running on the thin client when the session upgraded to local-first now gets its answer from the local-first client instead of rejecting with "the thin runtime is closed". Other one-shot calls cut off by the upgrade still reject.
- 6693496: Thin clients read and write rows holding values over 2 MiB (up to 32 MiB per request or result): such a request or result now travels in parts instead of overflowing one frame and closing the connection. A result over 32 MiB fails only its own query with a `TooLarge` error, and a write that large is refused before it is sent (use `insertStreaming` / `updateStreaming`); the connection and other queries carry on.
- 86c6718: The thin client (`jazz-tools/client` before its local-first upgrade) now reports its link in `getSyncStatus()`: connected, offline after a sustained outage, and offline with reason `"auth"` when the server refuses its sign-in. Before, it always said "connecting", so a browser whose user lost their account on the core (a reset dev store, a restore, a new core) never signed in again: its writes hung and "Account auth refresh failed" repeated, even after a reload. It now signs the user in again, as documented.
- e19eaab: A thin client reading a large value whose bytes live only in an `s3()` (or other network) blob store, for example after the server restarted, no longer hangs the server. Before, the read waited for a fetch the busy server could never finish, and every later request timed out until a restart. Now the request waits while the server fetches the bytes in the background, then answers; other clients are served meanwhile, even when the bucket is slow or down. If the bucket fails, the read answers with the storage error instead of waiting, and later reads fail fast until the server's retry backoff ends. Reads inside a transaction and large-value writes go the same way.
- e15fe09: Thin clients now report a core error's stable snake_case code (`transaction_conflict`, `storage`, ...) as `error.code`, the same code a local-first client reports. Before, a thin client got the Rust variant name (`TransactionConflict`), so code that retried on `transaction_conflict` missed a thin client's serializable conflict.
- a0b962f: Thin clients (the default) can write text edits again: `db.update(..., { editedFrom })` and `applyDiffs` splices on large values no longer fail with `NotObserved: large-value cell is not observed`. The server read the cell under its own schema instead of the session's published permissions, so every row looked unreadable.
- 159c666: A thin (server-first) client no longer loses a write when its connection drops before the server answers. Before, such a write ended as `outcome_unknown`: it may or may not have been saved, and the app couldn't tell. Now each write carries the client's own id for it, and the client sends unanswered writes again, in order, once it reconnects. The server recognises a write it already made, through any server of the same core, and answers with the first outcome instead of writing it twice. So a resent update never undoes someone else's later change. An explicit `disconnect()`, a credential change (`updateAuth`), large-value updates, and streams still end unanswered writes as `outcome_unknown`.
- a9bad76: Reject attempts to commit a serializable transaction through the mergeable
  commit API. A mismatched commit discards its staged writes instead of bypassing
  serializable conflict checks.
- 03b6333: Make LocalOnly transaction reads return from local data without waiting for the
  server. Keep the snapshot fixed after that read, including when a later read
  requests remote coverage.
- d1e4540: jazz-tools server: `--trusted-workload-issuer/-audience/-subject` makes a server trust one OIDC workload (for example a Vercel function) instead of shared secrets. Every request and WebSocket upgrade must carry its token in `X-Jazz-Backend-Credential`; the backend states its access (`backend` or `admin`) in `X-Jazz-Backend-Access`, and secrets a request or prelude carries itself are ignored.
- 1fc7344: Programmatic `deploy()` (from `jazz-tools/dev` and `jazz-tools/testing`) accepts historical `schemas` and multiple `migrations`, so apps can publish concurrent migrations from separate branches. It publishes the schemas and migrations passed to it that the server lacks, and its result lists the `changed` and `published` schemas and migrations instead of a single migration and permissions.
- 113b65f: Preserve each UNION arm's ordering, offset and limit before applying the outer
  UNION page. Automatic arm labels distinguish windowed seeds with a versioned
  canonical preimage while retaining labels for unmodified seeds.
- d9750c2: A JSON column's `uniqueItems` check now treats 0 and -0.0 as equal in arrays of any length, natively and in the browser. Before, native arrays of more than 15 items were checked with a randomly seeded hash, so the verdict on such an array could change from run to run.
- cb7cbc3: Dropping a Rust client subscription stream now unsubscribes right away, ahead of whatever the client sends next on the same connection, instead of on the next tick. Before, a write landing in between could still reach the dropped subscription's local store.

  `SubscriptionStream` is no longer `Send`: it now holds a handle back to its client, which is single-threaded already, so receive it on the client's thread.

- cab488a: A browser that opens with the server unreachable (a first visit offline, an outage) now still upgrades from the thin client to local-first. Before, the upgrade read the app's live queries from the server first, failed, and left the app on the thin client for the rest of the page's life: a guest's writes stayed in memory, didn't show in its queries, and were lost on reload. The upgrade now waits for those reads only while the server answers, and doesn't wait for the thin client's unanswered writes either: they upload in the background once the server is back. Writes made after the upgrade go to the local store. Writes made on the thin client before it still live only in memory until the server answers them, and a reload before then loses them.
- 144326e: ### Upgrading from alpha.59

  alpha.60 is a breaking release for every app. Upgrade in this order:
  1. **Sync server first.** An alpha.60 sync server (core) speaks wire protocol v6 and admits only its app's backend, so alpha.59 clients can't reach it, and `createJazz` refuses to start against an older core. Plan one cutover per app, and ship the new backend and clients with it, because both change. Clients can't sync from the moment the alpha.59 server stops until the new backend and client bundle are live, so plan for that downtime, and let clients finish syncing first: writes still queued in alpha.59 browsers are not carried over. On Jazz Cloud you start the upgrade yourself, when your new backend and clients are ready to ship; we don't move your app for you. On your own server, stop it, move its data dir with the alpha59-alpha60 importer, and drop the JWT flags and their `JAZZ_*` variables (see core-admits-only-its-backend). Download the `jazz-alpha59-alpha60-export` and `jazz-alpha59-alpha60-import` binaries for your platform from this release's GitHub assets, export the old data dir with the exporter, then run `jazz-alpha59-alpha60-import import` and `jazz-alpha59-alpha60-import verify` before your backend first starts on the new dir (see alpha59-migration and the Backups & Upgrades docs page). The import checks the result against what alpha.59 reads, and links each user's old identity to `(jazz:backend, sub)`, so returning users keep their accounts when your `authenticate` answers with their old `sub`. Later releases keep the importer, so you can upgrade from alpha.59 whenever you're ready.
  2. **Your backend.** Add `createJazz` with `remote({ url, appId, secret })` (or `sqlite({ path })` on the imported data dir) and an `authenticate` that reads your app's own session (an app that signed users in with a JWT can use `fromJWT()`, which answers with the token's `sub`), and mount it at `/jazz` (see client-signs-in-through-backend). If your app has local-first guests, return `acceptLocalFirstAuth(request)` from `authenticate` for them, or the backend refuses them (see local-first-guests-opt-in). Other machines that used `createJazzSession` call `createJazzClient` now. Your backend now publishes the schema, permissions and migrations when it starts. `jazz-tools deploy` and the dev plugins are gone, and so are the starters: `npm create jazz` now prints a brief for your coding agent instead of scaffolding an app.
  3. **Your schema.** Import `schema as s` and `migration as m` instead of `col`, add `import { migrations } from "./migrations"` and pass them to `s.defineApp(schema, { migrations })`, then run `jazz-tools validate`, which writes `migrations/index.ts`. `defineApp` throws without migrations, so add the import before running the CLI.
  4. **Your clients.** Drop `appId` from browser clients (pass `scope` with the old value to keep existing local-first identities). Point `serverUrl` at your backend (`"/jazz"` by default) and remove JWT auth. Browser and React Native apps, the Node and WASM bindings and the React Native native build all move together: the native relay ABI is now 4, so a JavaScript bundle and a native build from different releases refuse each other.

  Local data on devices doesn't carry over. Opening a local store written by alpha.59 throws `UnsupportedStorageCodecsError` (match it with `isUnsupportedStorageCodecsError`) and leaves the store unchanged. Delete it, and the client resyncs from the server. Writes that were still waiting to upload when a device upgraded are lost, so let clients sync before you cut over.

- 473b1d7: Keep receiving acknowledgements and flow-control credits while the outgoing queue is full, so large write backlogs can finish syncing instead of stalling indefinitely.
- 7babede: `jazz-tools validate` now runs the checks a deploy runs on each migration, so a migration whose steps a deploy would refuse fails `validate` instead, before it ships. How the migrations join into one history is still checked at deploy, against the versions the store already runs. The refusal names the table and each column that doesn't come out as the schema says, and how (for example `"body" comes out optional but is required`), instead of "lens operations do not reproduce target columns".
- 5cf8292: `jazz-tools validate` now refuses a migration that still has a step its generated stub left to fill in, naming the file and line, instead of passing it to fail at deploy. Generated stubs fill a required column they add or drop from its declared `.default()`, so they leave such a step only where no default is declared. Policy and schema errors now read in schema terms: comparing `session.user` with a string column says it is the account's id and belongs in an `s.uuid()` column, and a join on a column that isn't declared as a reference says which table it should reference and how to declare it with `s.rel(...)`.
- 3ca94c7: `jazz-tools validate` now handles a project upgraded from alpha.59. It moves alpha.59's migrations to `migrations/legacy/` before loading anything, where it used to crash on their old migration DSL. It also moves snapshots that no remaining migration reaches to `migrations/legacy/snapshots/`, which fixes `createJazz`'s "disconnected roots" error after the upgrade. When no snapshot matches `schema.ts`, it keeps the newest one and tells you to run `jazz-tools migrations create` before the app starts.
- 760c30c: `vercel()` now refuses, at start, a Blob store that another environment's core already claimed: `createJazz` fails with "Blob store … serves the production environment, not preview; connect a separate Blob store to each environment". Before, a preview core given production's store started, acknowledged writes, and only logged a warning while it retried uploading their large values. A store connected through the API or CLI is connected to every environment, so give each environment its own.
- 45c3984: A `vercel()` core now keeps large values in the project's Vercel Blob store by default once one is connected (when `BLOB_STORE_ID` is set; a connection with only `BLOB_READ_WRITE_TOKEN` keeps SQLite). You can also choose it with `vercel({ blobs: vercelBlob() })`, or run `jazz-tools server --blobs vercel-blob`. Browsers send and fetch large values through the app's `/jazz` route as before. The core writes and reads the blobs itself, using the function's own OIDC token, which reaches it with each request. The Sandbox holds only the store's id. Blobs are private. Each one sits under `jazz/<store id>/` (claimed by one core) and is checked against its SHA-256 when read, because Vercel Blob keeps no checksum. A core without a Blob store keeps large values in its SQLite file and says how to connect one. It moves to the Blob store as soon as one is connected. `s3()` remains for buckets.
- d0f7053: Backend fixes under Next.js bundlers:
  - An app on `sqlite()` no longer needs `@vercel/sandbox` installed. Before, `next dev` and `next build` with Turbopack failed every `/jazz` request with "Can't resolve '@vercel/sandbox'".
  - `vercel()` finds its own version in a deployed function built with webpack (Next 15). Before, every request failed with "Cannot find module 'jazz-tools/package.json'".

- 0527e6d: vercel(): the Sandbox core now runs on the Node addon (`@garden-co/jazz-napi-linux-x64-gnu`) through its new `serveCore`, with the same connection and memory limits and graceful drain as before, instead of the `jazz-tools server` executable. `coreTarballUrl` overrides where the Sandbox downloads that addon from.
- b1768ee: On Vercel, `jazz.next()` now closes each sync WebSocket (1012, reconnect) shortly before its function's deadline, the route's `maxDuration`, preferring a moment with no traffic. Vercel ends the socket at that deadline and stops answering on it about 15 s before it closes; clients used to sit through that stall, and requests sent in it were lost. Now they reconnect at once.
- 31841a8: vercel() store fixes:
  - It now works when the app is built with webpack (Next 15). Before, every request failed with "Received an instance of URL".
  - A core that can't start is reported with the reason, for example a failed download from `coreTarballUrl`. When retrying can't help, such as a 404, its Sandbox is stopped so retries don't keep it awake. A temporary failure is retried as before.
  - A preview deployment without a Git branch, such as a CLI deploy outside a Git checkout or a deploy through the API, now fails to open and asks for `name`. Before, all such previews silently shared one core.

- a97cfcb: `vercel()` store: the function's Vercel OIDC token is the core's only credential. The core in the Sandbox admits only tokens naming the workload (team, project and environment) its first start pinned, keeps no secrets on its Drive (only the app id and that pin), and a deployment of another environment refuses to start or retarget it. Preview branches share one workload. `startLocalJazzServer` takes `trustedWorkload` for testing such a core.
- 9988640: Add the `vercel()` store for `createJazz`: the app's core runs in a persistent Vercel Sandbox in your own Vercel project, created on first use, woken on demand and stopped when idle. It authenticates with the function's OIDC token, so it needs no Jazz env vars, and runs a local SQLite core outside Vercel deployments.
- dea5aaa: A visible browser tab now notices when its shared worker dies, for example when another tab crashes, even if the tab has nothing pending. Before, such a tab stayed "connecting" until it wrote something, was hidden and shown again, or was reloaded, and the writes the dead worker still held waited for that too. Visible tabs now check the worker every 30 seconds and reopen it when it doesn't answer; hidden tabs still rest until they are shown.
- 2dbaa39: Vue's `<JazzProvider>` now takes its options in kebab-case as Vue templates write them. Before, `:clear-on-sign-out="true"` reached the session as `clear-on-sign-out` and was ignored, so signing out kept the account's local data. `clear-on-sign-out` and `link-guest-on-sign-up` are now declared props (a bare attribute counts as true), and any other attribute is camelized before it reaches the client.
- faa7249: Read the foreground transaction-time high-water asynchronously in the browser runtime. The synchronous WASM call blocked on the node lock while the lock holder waited for the JS event loop, so closing a foreground runtime could spin at full CPU instead of completing.
- 733ca26: A browser session now tries again on its own when a network blip, a timeout or a 5xx fails its check with your backend, or the sign-in that follows the check. It backs off from 2 seconds up to a minute. Before, the session stayed on the failure, often the error screen, until the page regained focus, so background tabs stayed broken.
- 31ba674: With `clearOnSignOut` and the local-first client (`client`), Jazz now also wipes a backend user's local replica when the page never saw them sign out. That covers a sign-out on your server, or another user signing in, followed by a reload. Before, the replica stayed in the browser's storage. On the next page load, once your backend names someone else or no one (asked twice, a couple of seconds apart), Jazz wipes it, unless another tab still has it open. This covers replicas opened from this version on.
- f211f68: With `clearOnSignOut`, a user signed out while no page of theirs was open (a server-side logout, or a switch to another user before a reload) is now wiped from IndexedDB on the next load. Before, the wipe reported success and left their local-first replica in place, because `deleteClientStorage()` on a browser Db that had not yet read or written did nothing.
- 89be08c: A `vercel()` core no longer goes on using an expired OIDC token for its blob store. It keeps the freshest verified token, and once that token expires it reports the expiry instead of sending the stale token. When a fresh token arrives, any blob store work that had backed off after failing starts again straight away instead of waiting up to a minute.
- a743d5b: Permission checks on writes now look up the rows their policies refer to through indexes instead of scanning the whole table. Before, each check read every row of each table its policy refers to, other apps' and tenants' rows included, so a write cost server CPU in proportion to everything stored. In BigLabel with 15,897 labels, one edit took 575 ms of server CPU.
- f4f4e37: Write denials are consistent wherever they are decided, and reveal less about whether a row exists. On the server, and on a backend with a local-only store, an update or delete a session may not make is refused with the same message whether the row is hidden from the session, deleted while hidden from it, or doesn't exist. An upsert can't hide this fully: on a row that doesn't exist it inserts, so it is refused only where the row exists. On a backend connected to Jazz Cloud, Cloud decides, and such an update is always refused with the same code, `permission_denied`, though not always with the same message or at the same time: a row the backend holds deleted is refused at once, a row it holds is staged and its `wait()` rejects with Cloud's refusal, and a row it doesn't hold is read from the server first (for up to 10 seconds) and then its `wait()` rejects. A write denied at once, as it is staged (on a local-only store, or a row the backend holds deleted), now throws an error with `code: "permission_denied"`, the code a rejected `wait()` carries, so one check handles both. `TestDb.expectDenied` now counts a write denied at once, and fails with "expected the write to be denied, but it was accepted" when it isn't denied.
- e61fd5b: Reject write-receipt waits on a different database node, even when its local
  sequence number matches. Receipts remain usable through schema views and after
  reopening their original durable node.
- Updated dependencies [0aec19c]
- Updated dependencies [fbbb242]
- Updated dependencies [ab06af5]
- Updated dependencies [ff0d69b]
- Updated dependencies [d09159b]
- Updated dependencies [70f3002]
- Updated dependencies [74f37fc]
- Updated dependencies [3ca94c7]
- Updated dependencies [7e56c40]
- Updated dependencies [f2a817e]
- Updated dependencies [6f292f9]
- Updated dependencies [d54110a]
- Updated dependencies [e432352]
- Updated dependencies [c510fd6]
- Updated dependencies [79b143e]
- Updated dependencies [ecb2595]
- Updated dependencies [68dd540]
- Updated dependencies [c584159]
- Updated dependencies [144326e]
- Updated dependencies [faa7249]
  - jazz-wasm@2.0.0-alpha.60
  - jazz-rn@2.0.0-alpha.60

## 2.0.0-alpha.59

### Patch Changes

- d06d76d: Name the table, row and versions that disagreed when a subscription's supporting-set transition is rejected, so an out-of-sync live query can be traced to the row that caused it.
- b420950: Deliver backend mutation errors to `db.onMutationError`, including rejections settled during startup replay before a listener was attached (bounded, with a dropped-count report), release listeners of dropped or shut-down backend `Db`s, and give wait rejections the same readable `reason` text as mutation-error events instead of Rust debug output.
- dd73564: Bound one-shot UUID page reads before policy evaluation, so a limited read no longer authorizes every candidate row first.
- 05dcbeb: The browser WASM is about 12% smaller (6.3 MB instead of 7.3 MB gzipped): JSON column schemas are now checked by a small JavaScript validator instead of a Rust one compiled into the WASM. A few rarely used JSON Schema features (`$dynamicRef`, draft-07 `contentMediaType`, and the `idn-email`, `idn-hostname`, `iri` and `iri-reference` formats) are reported as not supported in the browser yet, as are a few regular expression constructs the browser cannot match the same way (inline flags other than a leading `(?i)`, the `x` flag, possessive quantifiers, and a counted repetition directly after another quantifier). Code that loads `jazz-wasm` directly instead of through `jazz-tools` must call `setJsonSchemaValidator` before opening a database whose JSON columns declare a schema.
- f4431f0: Fix a client that stops syncing after it receives a streamed large value it did not have yet. When the value's content arrived while later updates that reference it were still being applied, the client could wait forever and stop sending and receiving until the page was reloaded.
- 846a02d: Keep clients that honour flow control inside the server's inbound frame budget, so fast imports are no longer disconnected with a backpressure error.
- 1002485: Prove writes allowed by `inherits`, join or `reachable` write policies from the sync server's own storage, without keeping a view of every row the policy matches for the life of the writer's connection.
- 28001f8: Exclusive transactions that were still waiting for the server when the app restarted now replay with their original read evidence, so they are accepted instead of being rejected as `exclusive_conflict`. A transaction whose data really changed meanwhile is still rejected, and transactions written by older versions still behave as before.
- 51bbac0: Fix browser subscriptions that silently stopped delivering while a backend rapidly rewrote rows next to a large (chunked) value. Persisting a publication now keeps driving the query work that owns an in-flight chunk install, so the SharedWorker no longer deadlocks on IndexedDB's write gate, and direct query openings no longer take over the runtime owner's wake-up for suspended cold work.
- 4131d0d: Keep subscriptions that select only small columns fast beside large values: a listing no longer downloads, or waits for, the large columns it does not select, so a client joining next to a multi-megabyte file sees its rows promptly.
- 617dd85: Local-first clients now keep their connection for as long as they run. Token refreshes keep working after the first one, a client whose token has expired renews it and reconnects on its own, and an account context that fails to refresh logs the error and tries again.
- 1db0aaf: Reject non-finite numeric schema defaults before JSON serialization can silently convert them to `null`.
- 05cb615: Nullable columns with ordinary filter operators now expose `isNull` in TypeScript filters, including scalar, byte, and array columns. Byte and array `isNull` conditions lower without attempting to convert the boolean flag as a column value.
- 36d7f66: Keep local writes visible while a query waits for large-value bytes from the server. A write no longer waits for another query's first result that is stuck on an attachment fetch, for example while offline. That query restarts after the write and keeps its pending fetch.
- 2916d59: Fix duplicate and lost query results when a write arrives while an earlier write is still waiting for large-value content. The later write now sees the earlier write's finished query state. Before, a joined row could be reported twice, and a reference from the later write could be dropped.
- c9dd40e: Permission advice for reads, deletes and the `using` clause of updates now proves only the target row instead of re-evaluating the policy across the table, which makes permissioned writes on large tables much faster.
- 9a6d63a: Compile policies that are an AND of ORs without expanding every combination: a policy like `(a OR b) AND (c OR d) AND …` is now checked as one union per OR instead of one branch per combination, so compile time grows with the number of ORs rather than doubling with each one.
- 2abbd81: Compile write-policy support views with many policy branches faster: lowering no longer copies the table schema (with every policy branch) into each step, derives the parameter domain once per query instead of once per branch, and derives each graph node's output fields once. Chains of policy `exists` joins now carry only the columns later joins and the result read, instead of every column of every joined table.
- d1b3a7d: Stage inspector overlay assets before replacing the published copy, preserving the existing overlay if staging or promotion fails.
- 734117f: Lower a sync server's peak memory while it serves a large query to a fresh client. The first result is no longer copied before it is sent, is encoded once at its exact size, and no longer holds oversized query buffers.
- a0fa680: Clients now reconnect with backoff when the server ends a connection because it is overloaded or still starting, and resend their pending writes. Previously browser and Node clients stopped syncing until the app called `reconnect()`.
- 25db6a0: `resolveRequestSession` now throws a `RequestAuthenticationError` (exported from `jazz-tools/backend`, with `isRequestAuthenticationError` to match it across bundled copies) when the request's credential is missing, malformed, unverifiable, expired, for another issuer or audience, signed with an algorithm the configured `jwtPublicKey` does not support, or refused by the account registry with one of its rejection codes. Server-side failures, such as an unusable `jwksUrl` or `jwtPublicKey`, a JWKS or registry outage, a registry answer without a rejection code (such as a bare 404 for a wrong app id or registry URL), or a malformed registry answer, stay plain errors, so routes can answer 401 only for the former. A JWKS refresh that fails after a bad signature is now reported as the fetch failure instead of as an invalid JWT. The configured `jwtPublicKey` is now imported once for every algorithm it supports.
- 708c0f9: Retry a first server connection that fails at the network layer, so a local-first client opened while offline syncs its writes once the network returns. A server URL that cannot be reached now reports its transport error after 7.5 s of retrying instead of immediately.
- 8175adf: Prove writes allowed by row-only write policies without hydrating every row the policy matches, so a sync server's memory no longer grows with each accepted client write.
- fdc9143: A permission policy's `exists` now sees the rows the same transaction inserts or updates when the server checks it. Creating a row and the rows whose permissions depend on it in one `db.transaction(...)` or exclusive transaction is accepted instead of rejected with `permission_denied`. A committed row the transaction deletes still satisfies `exists`; a row the transaction both inserts and deletes, and writes from other transactions that are not accepted yet, never do. Every write must also pass against the state the whole transaction leaves behind, so a transaction that removes the access one of its own writes relies on is rejected. A transaction whose rows mostly depend on each other, and whose checks would read more than 262,144 of its own rows, is rejected with `write_rejected` and a reason ending in "is not supported yet"; imports that rest on existing rows are checked once per row.
- 71e871a: The Linux `jazz-tools server` binary samples its heap: `GET /debug/pprof/heap` (admin secret, or the new token-protected `--diagnostics-listen` listener) returns a pprof profile of in-use memory with function names and the binary's build ID. `JAZZ_HEAP_PROFILE_SAMPLE_BYTES` changes the mean bytes between samples (512 KiB by default); `0` turns sampling off, and the route then answers `404`.
- 2aad1da: Compile a session's write-support views only over the policy alternatives its claims can satisfy, which cuts first-write latency for role-guarded policies.
- c216596: A backend `update()` inside `forRequest`/`forSession` on a row this backend instance has not loaded yet (for example right after a restart with an empty data dir) now fails with a clear `not_observed` error ("... row ... is not loaded locally; read or subscribe to the row before updating it") instead of the misleading "read policy denied UPDATE ... requires read permission on the target row". Rows the backend holds but the session may not read are still denied as before.
- 7cf2f21: Fix the browser runtime stalling forever under webpack 5 (for example `next dev --webpack`). The broker SharedWorker was constructed from two separate `new SharedWorker(new URL(...))` call sites, so webpack emitted two worker chunks and the foreground lease and the runtime connection ended up in different SharedWorker realms: the runtime worker never loaded WASM or opened its WebSocket, and queries stayed pending. Both now go through a single construction site, so every bundler emits one broker worker.
- a4880f7: Keep read-your-writes for Global reads during large-value uploads: a Global read now waits until the local writes it depends on (writes to the tables it reads, including a streamed row itself) have gone out to the server, and fails with an explicit error if one of those uploads fails. Reads of other tables are not delayed, and the wait no longer counts against the read's coverage timeout.
- 4b9dffe: `tx.update(..., { applyDiffs })` now works inside mergeable and exclusive transactions. Diffs address the transaction's own view of the row, so repeated appends compose, and each one rewrites only the pages it touches, so streaming into a long text value in transactions stays cheap as it grows.
- eaceec7: Transactions now read other nodes' unsynced writes that plain reads already return, including a previous node's writes after a runtime reopens as a new node.
- 6b03d94: Let Next.js apps import `jazz-tools/backend` statically under Turbopack when `jazz-napi` is a workspace link. Turbopack ignores `serverExternalPackages` for packages that resolve outside `node_modules`, so `withJazz` now aliases a workspace-linked `jazz-napi` to a module that loads it through Node at runtime.
- Updated dependencies [d06d76d]
- Updated dependencies [d16b569]
- Updated dependencies [05dcbeb]
- Updated dependencies [c93763e]
- Updated dependencies [36d7f66]
- Updated dependencies [6eebb2c]
- Updated dependencies [bb22c51]
  - jazz-wasm@2.0.0-alpha.59
  - jazz-rn@2.0.0-alpha.59

## 2.0.0-alpha.58

### Patch Changes

- dbd893b: Reads inside transactions on a `Db` from `withAttribution` or `withAttributionForRequest` now use the backend authority that the attributed `Db` reads and writes with. They no longer fail with "open transaction identity does not match its bound identity", so the invite-link recipe works as written.
- 238d0b8: A local read's background refresh can no longer break the server connection when it fails (for example on a query-coverage timeout). Pending global waits on that client no longer fail with the refresh's error, and the client still reconnects after a later network drop instead of staying offline.
- 26119fe: Report already-connected migrations as skipped with their schema hashes without implying a migration was published or skipping the deploy.
- 25c1bb2: Resolve plain-record request authorization headers case-insensitively and reject conflicting case variants.
- 21ba9d5: Reduce memory use and CPU time when reading large values by checking each stored chunk's canonical encoding in place instead of rebuilding a temporary copy of it.
- 2d1d32e: Speed up reading large values (files, long text and JSON) by no longer re-hashing chunk bytes that the chunk provider has already verified.
- b7cdad1: Compile policies that reuse subgraphs faster: lowering walks each shared subgraph once instead of once per path to it.
- 0fc1c89: Closing a transport while an operation on the same runtime is suspended no longer aborts the process. The connection is detached on the next tick instead.
- 3e4f819: Fix writes failing with `graph field not found: __jazz_claim_typed…` when permissions are published with `deploy` and an insert checks a table whose read policy compares a session claim. Deployed permissions now behave like the same permissions supplied at server startup.
- fbd68bd: Document the explicit `s.rel` / `s.reverse` relation API in the `jazz-tools` README, list every starter and the `--hosting` values in the `create-jazz` README, and make `PolicyTestApp.seed` throw a descriptive error when its callback returns something other than a write result.
- aef96a5: Add Effect v4 bindings: `jazz-tools/effect` provides Jazz as an Effect service with live queries as Streams and transactions that commit or roll back with their effect, and `jazz-tools/effect/backend` provides it per request on Node backends.
- 3a378d3: Queries that compare an array column with an empty array literal are now accepted by query validation.
- 46f8ccc: Inserting a row with every column omitted (for example `db.insert(table, {})`) now creates the row with null values when the table has at least one optional non-JSON column, instead of failing with "mergeable commits must carry content cells". Tables whose only columns are optional JSON still can't take such an insert; it now fails with an explicit error until optional JSON columns can store null.
- 7723921: An exclusive transaction that reads with `include()` or a join no longer times out with `not_observed` (or hangs in the browser) when the related table has a read policy that uses the session, such as a `$createdBy` owner check or access inherited from another table.
- 84e23fe: Exclusive transactions that read through a join, an include or a related list now record only the related rows they could have used. They no longer download every related row the reader can see, and a write to an unrelated row in the related table no longer makes them conflict.

  Reads whose related rows can't be narrowed this way (lookup joins, flat joins, unions, recursive traversals, inherited access, or deleted rows together with related rows) now fail inside an exclusive transaction with an error such as "Reading a flat join of `invites` with `members` is not supported in exclusive transactions yet", instead of reading the whole related table.

- f572ab0: Exclusive transactions no longer act on stale data. The server now checks an exclusive transaction against the rows it actually read, including counts and other aggregates, and rejects the commit with `exclusive_conflict` if any of them was deleted or changed, or if a row now matches one of its queries that it did not see (for example someone else's redemption of a single-use invite). A revoked invite can no longer be redeemed.

  Exclusive transactions can now be prepared offline: reads answer from local data, the commit is stored locally, and the server accepts it once it syncs if everything the transaction read still holds.

  **Upgrade clients and backends that use exclusive transactions.** Only alpha.58 clients send the row records the server checks, so a backend that redeems invites, like the invite links recipe, is protected only once it runs alpha.58. An exclusive transaction from an older client is rejected with `exclusive_conflict`, on every attempt until the client is upgraded, whenever one of its reads (a query, a read by id, a table read or a count) matches rows on the server, and whenever it updates or upserts a row in a table that holds other rows the writer can read. An older client's read is checked only against rows that still exist, so a read of a row that was deleted since, such as a revoked invite, can still commit. Inserts and deletes without reads still commit.

  Exclusive conflicts rely on the writing client reporting its reads, so they are not a security boundary. Enforce rules every writer must follow in permission policies, or write on your backend.

- 1ee1150: A live subscription waiting on cold storage no longer keeps graph garbage collection pending, so later polls stop repeating collection work that cannot reclaim anything.
- bdba078: Fix session reads with recursive or gather permission policies failing with "graph contains a dependency cycle" in release builds (NAPI and WASM) when one query input is reached through two paths.
- 6f3f432: `include()` now delivers rows whose nullable JSON column (`s.json().optional()`) is unset. Previously the read timed out with "Timed out waiting for query coverage" and subscriptions never called back, in both include directions.
- c01f504: Inspector `IN` / `NOT IN` filters split values only on top-level commas, so JSON values that contain commas are kept intact.
- 94552bc: Make appending to or editing a large text or bytes value cost proportional to the edit rather than the whole value, by validating only the new part of a locally derived value and no longer rebuilding the value to find the row's current version.
- 2a2dfeb: In-memory databases now honour their storage's eager read retry setting, which lets a read that yields once be re-polled in the same turn.
- ef56954: Fix `jazz-tools migrations create` recovering a stale lock by taking a live one. When several generators ran against the same migrations directory, one could mistake a freshly acquired lock for the dead owner it had just read, move it aside and fail with "Quarantined migration lock owner did not match", letting two generators run at once. Stale-lock recovery now only ever removes the exact lock instance it observed.
- f04f7d2: Disable Nagle (TCP_NODELAY) on native Node and React Native client WebSocket connections so small sync frames are not delayed by the server's delayed ACK.
- 94e3090: Keep native client relay ticks recoverable after temporary socket closure and HTTP connection failures (408, 425, 429, 500, 502, 503, 504), as well as hostname-resolution failures or TLS EOF without `close_notify`. Authentication, malformed protocol, certificate, and unclassified I/O failures remain terminal.
- 99e2dab: Errors thrown from the native Jazz runtime now carry a stable `code` (for example `not_observed`); in the browser they are now `Error` objects instead of bare strings. Messages are unchanged. React Native: the native relay ABI moves to 2, so a JavaScript-only (OTA) update to this release needs a new native build; a mismatched build fails at startup with "new native development/release build required".
- 22ec02f: A server pump failure while a native read is waiting now surfaces as a transport error instead of an unhandled promise rejection that could crash Node.
- 3296dfd: Retained hydration memo lookup and lifecycle cleanup now use a node-scoped key index, avoiding scans across unrelated cached memo entries. Memo reuse, invalidation, eviction, and byte accounting are unchanged.
- 08605c7: Writing a value to an optional JSON column (`s.json().optional()`) from TypeScript now works. Previously every insert or update that set such a column failed with `value does not match type Internal(InternalValueType(StoredScalar(Json)))`. Writing `null` to it is still tracked in #2733.
- b1d93bf: Writes into large ordered subscriptions no longer slow down as the result grows: snapshot positions now update incrementally instead of being rebuilt on every change.
- ce8372d: Permission policies can compare an optional column with a required column of the same type inside `exists.where(...)` (for example an optional invite code against a required one). Publishing such policies no longer fails with `OperandTypeMismatch`; a `null` value still never matches.

  [PR #3732](https://github.com/garden-co/jazz/pull/3732).

- 028a292: Maintained subscriptions that look up a row by id on a table used by permission policies now read that row directly instead of scanning the table.
- 6a88729: `createPolicyTestApp().as()` can now act as a local-first guest: pass `authMode: "local-first"` without an `issuer` and the test app acts with a real self-signed local-first identity and its founding account, admitted the same way `forRequest()` admits local-first clients. Sessions with an explicit external `issuer` keep their existing behaviour. `testApp.accountFor(session)` returns that account. A missing author issuer or subject now fails with a clear error instead of a `TypeError`.
- c127b57: Variable-length array fields in stored records now reject offset tables whose arithmetic would overflow, instead of wrapping. Encoded bytes are unchanged.
- 8b0ed75: Keep large-value chunk installs progressing while a durable relay writes its repair ledger, so a relay no longer stalls when a ledger write waits on a chunk install that holds the storage writer.
- 60696e8: Node and React Native dev runtimes no longer fail to reopen local storage when a schema adds tables: reopening a RocksDB or SQLite store to add column families now keeps the store's codec profile instead of failing the pinned-profile check.
- 230e2d5: Session-scoped writes on a backend (`forSession()`, `forRequest()`, and `createPolicyTestApp`) no longer abort the process with "reentered a suspended operation" when they overlap an earlier write that is still in flight, such as two concurrent upserts of the same row. The session's claims now wait behind the earlier write and take effect in the order the writes were made.
- 9cb0889: Skip rewriting storage when a sync server re-delivers an already-applied acceptance receipt for a complete mergeable transaction, making reconnects with many settled writes cheaper.
- 9c45b8b: Fix `db.transaction` updates on rows that hold a large text or bytes value in another column. Updating one column inside a transaction no longer fails with "callers must author logical scalar values, not physical large descriptors"; untouched large values are kept unchanged, and reads inside the transaction see the update.
- f125333: Report a local exclusive transaction conflict as a `PersistedWriteRejectedError` with code `transaction_conflict`, instead of a plain `Error`, so apps can handle it with the same `instanceof` check as an authority rejection.
- e3e5766: Updating a row that this client has not loaded yet now fails with a clear `not_observed` error ("... is not loaded locally; read or subscribe to the row before updating it") instead of a misleading "read policy denied UPDATE ... requires read permission on the target row", which was reported even when the table's read rule is `always()`. Rows the policy genuinely hides are still denied.
- d883cf4: In the browser, loading Jazz no longer fetches and decodes the same WASM file again when the account manager and the database both initialize it.
- 20666e3: Reject an unknown `wait({ tier })` value (for example a typo from plain JavaScript) with a clear `TypeError` that says the write was already applied, instead of a native "unknown durability tier" rejection that looks like a rejected write.
- Updated dependencies [6318998]
- Updated dependencies [94e3090]
  - jazz-rn@2.0.0-alpha.58
  - jazz-wasm@2.0.0-alpha.58

## 2.0.0-alpha.57

### Patch Changes

- d506141: Resolve a stored version's writer node in constant time instead of scanning every node the server has seen. Servers with many client nodes no longer slow down per write or open in quadratic time.
- 146859d: Commits, ingest validation and row reads no longer copy a table's schema, including its policy definitions, for each row they touch. Results are unchanged.
- 6b2cba3: Wire the Inspector overlay into the SvelteKit development integration and dispose managed runtime state when the plugin closes. The SvelteKit and Vite dev plugins now keep the managed Jazz server running across Vite dev-server restarts (`.env` or `vite.config.ts` changes), and stop it only when the last dev server closes.
- dbbdd23: Preserve managed development-server storage and auth options, and add a `server.host` option that binds and advertises an explicitly configured IP address (for example a LAN IP reachable from an Expo device).
- 54b7172: Serialize automatic local-first startup so first-visit browser identity adoption converges on one durable root across tabs.
- 163799e: Make subscription deltas cheaper in the JS client: large removals in one delta, long-running windows (the per-delta cost no longer grows over time), subscriptions with `include(...)`, first-load result keys and native row decoding. Each delta also records an undo log instead of snapshotting the whole result, and the ordered-id index stays lazy during runs of sequential changes; the deltas delivered to listeners are unchanged. `decodeNativeRow(...).valuesByColumn.get(name)` now returns the same object as the matching entry in `values`.
- 5cc6c78: Queries are compiled once per shape and bound to their parameters, so many subscriptions of the same query with different parameters reuse one compiled program and plan. Opening each extra subscription is much cheaper, and inserts and updates do less work.
- 1f58c62: Use declared composite indexes for Global-tier reads. With an `(owner, rank)` index, a page filtered by `owner` and ordered by `rank` with a `limit` reads only about `limit + 1` index entries and checks deletions for those candidates only, falling back to the ordinary read when it cannot prove the page complete. A first result that filters both columns of a two-column composite reads that index prefix. Results are unchanged, Local-tier reads keep their current path, and schemas without a composite index take none of the new paths.
- 163799e: Declare ordered multi-column indexes with `s.table({...}).compositeIndex(["owner", "rank"])` in TypeScript or `TableSchemaBuilder::composite_index` in Rust. An index needs at least two distinct declared columns, and `bytea` columns cannot be indexed. The index is stored and backfilled when the schema is published through the usual migration. Declaring a composite index changes the schema id and needs a server on this version: `deploy` and `pushSchema` stop with `SchemaHashMismatchError` against an older server, which will already have stored the schema without the index; no migrations or permissions are published. A store that uses composite indexes cannot go back to an earlier version. Schemas without a composite index keep byte-identical ids and hashes.
- 3245522: Finding a row's current version now walks its edit history once instead of once per version, so reading or committing a row that has been edited many times (such as a counter or balance) no longer slows down quadratically with its history. Results are unchanged.
- 163799e: Fix a self-hosted Core server in dynamic-schema mode crashing on every restart with `opened schema is absent from the durable catalogue`. This happened when the newest schema was published without a lens, or its lens bridge failed. The server now reopens with the newest schema its store already holds and never admits the unbridged schema.
- fb46c59: Opening many subscriptions at once, such as a whole dashboard, no longer recompiles queries whose compiled programs were evicted before their installers ran, and the engine classifies each query node's aggregate dependencies once instead of walking its ancestors every time. Results are unchanged.
- 5b43547: Mark `wait({ tier: "edge" })` as deprecated in the TypeScript types instead of rejecting it at compile time. It still waits for `"global"`, and editors now point to `"global"` as the replacement.
- 17e4b95: Each runtime tick no longer scans all cached evaluation and operator state, so a small write stays cheap as the number of live queries and cached results grows. Results are unchanged.
- cf5f6c3: In an exclusive transaction, `insert` with an explicit row id is now create-only: it rejects with `WriteRejected` instead of replacing a row that already exists, is deleted, or was already written for that table earlier in the same transaction. Use `upsert` (or `update`) to overwrite. An insert over a row hidden from the caller by read policy returns the same error as an `upsert` over it, so the rejection does not reveal that the row exists.
- e90238f: Avoid rejecting exclusive single-table predicate reads when unrelated local writes leave their result unchanged. Matching local or remote phantoms still reject, and relational, whole-table and aggregate reads retain their existing conservative local conflict checks.
- 163799e: Answer first one-shot reads with fewer row loads: point joins by an exact id use the junction's foreign-key index, root and join equality filters are pushed into indexes, and two equality filters intersect their index keys before rows are loaded. Live subscriptions are unchanged.
- 8cb386f: Apply small subscription deltas row by row in the Vue, Svelte and Solid adapters instead of re-merging the whole result list, so untouched rows keep their object identity and receive no reactive writes. Frames with many changes still reconcile the whole list in one pass. The exported `applyDelta` no longer repairs a target array that was edited outside Jazz; call `reconcileArray(target, all)` for a full repair.
- e868cad: A Global wait or read issued right after a short server outage no longer rejects with a stale "websocket closed" error while the client is about to reconnect. The outage is now published only when a reconnect attempt fails after the link has been down for 7.5 s, and retries run at up to 1 s intervals until then.
- f12b131: Fix intermittent browser startup failures with `IDBTree page … exceeds the configured page size` (PageTooLarge). When an IndexedDB B-tree page holding entries of very different sizes overflowed, it was split by entry count, which could leave one half still too large. Pages now split at a byte-balanced boundary where both halves fit. The IndexedDB storage format is unchanged.
- 8cb386f: Fix a browser write cancelled while its IndexedDB commit was pending (for example by a torn-down page or a cancelled task). Reads could return the unsaved rows, and every later write failed until the page reloaded. Storage now reloads from IndexedDB on the next operation, so only writes IndexedDB confirmed are visible and later writes work normally. The IndexedDB page format is unchanged.
- 163799e: Speed up IndexedDB storage. A cold scan in a fresh tab or worker reads one IndexedDB batch per tree level instead of one per page, and large write batches edit pages they already own in place instead of copying them. The page format is unchanged.
- 163799e: In the browser, reads of data already in memory no longer wait while a write commits to IndexedDB. Outside a transaction they return the last committed state: the in-flight write becomes visible once its commit succeeds, and a failed commit never does. Inside a transaction, reads still see the transaction's own writes. Reads that need data not yet in memory still wait for the commit. The IndexedDB page format is unchanged.
- 7edab06: Queries that join through a link table with a two-column composite index on that table (for example `[linkColumn, targetColumn]`) now skip link rows whose target is outside the root's indexed prefix, instead of hydrating every link row first. Results are unchanged.
- a231d2d: Require declared JSON columns for JSON pointer reads, reject noncanonical nested array indices, and preserve demand-driven reads of validated JSON values.
- 98b7b6a: Range reads of large values and queries that project large columns away no longer load whole large values, so their cost no longer grows with value size.
- 17e4b95: Opening a subscription over a table's rows now takes time linear in the number of rows instead of quadratic. Results are unchanged.
- f9612e2: **Breaking:** replace `ReadTier.RemoteIfPossible` (`"remote-if-possible"`) with `ReadTier.LocalFirstUnlessEmpty` (`"local-first-unless-empty"`).

  The new tier serves local-first results immediately and keeps syncing, like `ReadTier.LocalFirst`. The only difference is an empty local result: while the server is reachable, or its first connection is still being set up, the first delivery waits for the server's first answer instead of showing an empty state. A fresh device therefore opens on synced data, and a device with cached data opens instantly.

  The gate lives in the core database, so browser, Node, React Native and Rust clients share one behavior. It never waits on a server it cannot reach. An empty result is delivered at once when no server is configured, after `db.disconnect()`, while the connection is down or retrying, or when the connection attempt fails. It is also delivered when the connection drops during the wait, or five seconds after a connection attempt started if it has not come up. Queries with an `offset` read the server's page whenever the server can answer, because a partly synced cache would apply the offset to the wrong rows. When the server cannot answer, they show the cached page.

  `ReadTier.RemoteIfPossible` and `"remote-if-possible"` are removed, in TypeScript and in Rust (`ReadTier::RemoteIfPossible`); passing the old name throws an error. It waited for the server whenever the app had not called `db.disconnect()`, so a dropped or never-established connection left it waiting, or failing, instead of showing local data. Switch to `ReadTier.LocalFirstUnlessEmpty`, or to `ReadTier.Remote` for server-confirmed results.

- fb46c59: Local-tier client subscriptions of the same query with different parameters now share one prepared query shape once a second binding opens, so each write is evaluated once for all of them instead of once per subscription. A lone subscription, or reopening the same binding, keeps its own plan as before. Results are unchanged.
- a0c4679: Keep driving a Node client tick that yields between evaluation turns instead of dropping it. A fresh subscription whose first result was a few MB (for example 100 rows of 60 KB) previously never delivered any rows and reported no error.
- fb46c59: Fix the native Rust `JazzClient` panicking with `synchronous node operation … reentered a suspended operation` when a query, subscription or transaction read started while the client was waiting on storage or large-value chunks. It now waits for that operation to yield and then runs. The NAPI, WASM and React Native bindings were not affected.
- 18544b1: Fix the React Native relay dropping outbound sync messages when its socket was backpressured. Unsent messages now stay queued in order and are retried, and the socket worker keeps running instead of stopping.
- 8af99ba: Fix one-shot reads (`db.all`, `db.one`) without includes that order by a column they don't `select`: rows now come back in that column's order instead of row-id order, including for `limit`/`offset` pages. Subscriptions were already ordered correctly. Reads with `.include(...)` still ignore such an ordering (#3503).
- 67c0fca: Fix includes ordered (or sliced) by a column that is not selected. Such reads previously failed locally with `graph output descriptors do not match`, and remote reads and subscriptions were rejected by the server and never settled.
- 3d691af: A write to a table read by an ordered subscription (`orderBy`) no longer costs time proportional to the whole ordered result. The engine now tracks row positions only for outputs that can use them. Results are unchanged.
- 2a30ac5: Fix a server failing to sync a subscription over roughly 100k rows with `semantic message exceeds routed payload limit`. When a view update would exceed the 256 MiB message limit, the server now leaves some row bodies out and the client fetches them before applying the update in one piece. Updates under the limit are sent unchanged.
- d5abed2: Keep reconnecting to the sync server after an outage of any length. Previously, clients gave up after 10 failed attempts (about 8 seconds) and never synced again until the page was reloaded or the process restarted. They now retry indefinitely with capped, jittered exponential backoff, and queued writes sync once the server is back. Global reads and waits still reject once the server has been unreachable for about 8 seconds, and they work again after the reconnect.
- c9ca602: Relation queries whose projection renames or narrows columns now return exactly the projected columns under the requested aliases, with each source column's type and nullability, on both one-shot and live reads, instead of whole source rows. Queries whose projection is the table's full column set (as `hopTo(...)` and payload `match` queries produce) keep returning ordinary rows and keep supporting `include(...)` and `select(...)`. Combining `include(...)` or `select(...)` with a renaming or narrowing projection, ordering a `union(...)` by a column outside its output table or by `$createdBy`/`$updatedBy`, and using an internal name (`row_uuid`, `tx_time`, `tx_node_id`, or a `$`, `_app_`, `__`, `left.` or `right.` prefix) as an output alias in a renaming projection or in any `union(...)`, including a `union(...)` over a table with such a column, are now rejected with a clear error.
- d3d8ba5: Remove server edges. Clients connect to Core, which authorizes reads and writes and confirms global durability. Browser workers and native local persistence relays remain supported, as do local queries and optimistic writes.

  For applications using the old durability options:
  - Replace write waits using `{ tier: "edge" }` with `{ tier: "global" }` when the write must reach the server. Keep `{ tier: "local" }` for local persistence.
  - Use `ReadTier.Remote` for reads that need Core confirmation, or `ReadTier.LocalFirst` for immediate local reads.
  - Remove server upstream/edge configuration. A server now runs Core; a connection gateway may still route traffic without running a Jazz database.

  Existing globally confirmed data keeps its storage encoding. Legacy edge durability is interpreted as local persistence. Locally authored edits accepted only by an old edge remain eligible for normal resubmission to Core, with their original authorship and transaction identity; that old acceptance does not bypass current write permissions. Do not clear local databases to migrate.

  For a historical semantic-edge store, an edit can remain pending if Core lacks a parent created by another author or by the old edge. That parent must arrive through an authorized recovery path; reconnecting as the child’s author does not grant authority to upload someone else’s work. Keep the local store intact. Recovery for such shared-edge histories is tracked in [#3242](https://github.com/garden-co/jazz/issues/3242).

- 1100fdc: Handle the tiers removed in alpha.57 at runtime. `wait({ tier: "edge" })` on an already applied write now waits for `"global"` and warns once, instead of rejecting after the write committed (which made retrying callers duplicate rows). `db.all`, `db.one`, `db.subscribe`, transaction reads and `useAll` now reject `"remote-if-possible"` and `"edge"` read tiers with an error naming the replacement, instead of silently running at the default tier.
- 5cc6c78: Fix a client staying on the slower initial-sync flush cadence after a reconnect or resubscribe in which every referenced payload was already stored locally.
- 88f3c46: React Native writes no longer block the JS thread on applying the write, subscription (IVM) evaluation or relay pumping: the native relay owner does that work on its own thread and wakes JS with already-computed results. Write errors now surface the same way on React Native, web and Node. Validation errors, a closed Db and an unknown table throw synchronously. Failures that depend on row state are reported through the write handle: updating, upserting or deleting a row that is already deleted no longer throws on React Native; the returned handle's `wait()` rejects with `row already deleted: <id>`, and `onMutationError` fires if nothing is waiting. Direct writes are bounded at 64 queued per client; when that queue cannot make progress, the call throws a synchronous `backpressure` error and admits nothing. Reads and subscriptions opened after a write in the same turn reflect it.
- 4bd18f2: A root server no longer keeps a copy of every client write in its upload queue for the life of the process. Queued uploads and downstream fates also drain in linear time after a long offline period.
- 5cc6c78: Fix nested data that stopped updating after a subscription delta removed a root row and added it back in the same frame (for example, a joined or `include` result that re-sorted). The client kept the row in the result but dropped its nested state, so later changes to its children were never applied. This also affected alpha.56.
- e0e92a9: Enable TCP_NODELAY on accepted server connections: the standalone `jazz-tools server`, the `jazz-server` loopback WebSocket binary, and the embedded server. This avoids a Nagle/delayed-ACK stall between small multiplexed WebSocket writes, which can add roughly 40ms to remote reads on Linux after the alpha.56 transport update. Wire and storage formats are unchanged.
- 17e4b95: Account-session websocket connections no longer look up the session registry on every incoming message. They re-check only when the registry changes, so servers with many open connections spend much less time per message. Session revocation still takes effect.
- 163799e: Evaluate each uploaded row's write policy once instead of twice when a server admits a client session upload, stop re-encoding and re-validating uploads that were already checked, and open an existing RocksDB store once instead of twice at startup.
- 163799e: Make writes cheaper when many subscriptions share one query shape with different parameters. A write now only evaluates the subscriptions whose parameters it touches, writes to tables no subscription reads no longer scale with the number of live subscriptions, and one-shot queries and unsubscribes no longer walk the whole subscription graph. Attaching another subscription to a query shape that is already live is incremental, so it costs about the same as the first instead of growing with the number of subscriptions already open.
- 75de6bc: Transactional reads and commit validation decide whether a row version is visible from its transaction's global time and fate alone, instead of decoding the whole stored transaction for each past edit. Point reads and commits on frequently edited rows are faster. Results are unchanged.
- 17e4b95: Inserts, queries and subscription refreshes no longer rebuild a table's physical schema and record descriptor each time they build a source graph, which makes seeding and writing to large stores faster. Results are unchanged.
- 515bac3: Fix fresh subscriptions that never delivered a first result once the table held a row with a value over 64 KiB. The client no longer holds its sync turn open for large-value chunks that only that turn can request, and it waits for those chunks before reporting a settled result.
- 5cc6c78: Fix query nodes leaking when a subscription was released while its first results were still loading from storage. A subscription opened on the same data during that window could also lose nodes it still needed. Both now keep exactly the nodes that live subscriptions use.
- ac4c4e1: Servers measure an outgoing sync message's size without encoding it a second time, and fan-out to subscribers no longer copies each update for the last recipient. This mainly saves memory when opening large subscriptions. The wire format is unchanged.
- 839290a: Speed up include-subscription child edits: native bindings hand terminal-operation bytes to JavaScript as `Uint8Array`s, React Native decodes them without a per-byte round trip, and large multi-table sync streams no longer re-decode row descriptors. `jazz-napi`'s `SubscriptionTerminalOperation`, `KeyPathSegment` and terminal edit types now carry keys and values as `Uint8Array` instead of `Array<number>`.
- 146859d: Debug trace environment variables (`JAZZ_COVERED_INPUT_TRACE`, `JAZZ_REHYDRATE_TRACE`, `JAZZ_QUERY_TEMPLATE_TRACE` and `JAZZ_FORCE_SINGLETON_VERSION_CARRIERS`) are now read once per process instead of on every send and delta, so set them before the process starts. Refreshes also match changed storage tables to schema tables without formatting every candidate name.
- 17e4b95: Queries inside a transaction read each table's history once instead of re-scanning every row's history, so each stored version is decoded once rather than three times. Transactional reads and checkouts are noticeably faster. Results are unchanged.
- 17e4b95: Answer update permission advice for tables without an update policy with a point lookup instead of scanning the table. Results are unchanged.
- 258b350: Keep repeated one-shot reads of the same query fast now that subscriptions attach to already-live query shapes. A read that follows an unsubscribe of the same shape no longer runs an extra retraction pass before hydrating, so warm one-shot reads cost about the same as before that change. Results are unchanged.
- b554916: Compressing a small sync message no longer allocates a buffer the size of a full frame, and incoming compressed messages decode straight into their reassembly buffer instead of through temporary copies. The wire format is unchanged.
- Updated dependencies [1f58c62]
- Updated dependencies [163799e]
- Updated dependencies [163799e]
- Updated dependencies [f12b131]
- Updated dependencies [8cb386f]
- Updated dependencies [163799e]
- Updated dependencies [163799e]
- Updated dependencies [d3d8ba5]
- Updated dependencies [163799e]
- Updated dependencies [b554916]
  - jazz-wasm@2.0.0-alpha.57
  - jazz-rn@2.0.0-alpha.57

## 2.0.0-alpha.56

### Patch Changes

- 87ae159: Wake queued publications and fail subsequent writes when an abandoned predecessor breaks publication order, preventing successors from waiting indefinitely.
- 2e227c5: Avoid building a retained ArgMin/ArgMax candidate index for one-shot snapshot probes. Subscription hydration still seeds incremental state, including when a probe populated the shared result cache first.
- 55f5d3b: Fix synchronization failures on optimized ARM64 builds by preserving the correct physical and decoded-message credit classes.
- e43d5c1: Bound account registry and backend JWKS requests, including response bodies, to thirty seconds so stalled authentication cannot indefinitely block session teardown. Failed JWKS downloads remain immediately retryable without extending cached key trust.
- 7f85f30: Fix subscriptions prepared before the first server catalogue arrives retaining temporary table identities. After adopting the server's identities, Jazz now refreshes the affected sync metadata while preserving pending writes and existing local query subscriptions, preventing intermittent permission-scoped reads from being rejected or remaining stuck during startup.
- 05717bd: Order nullable Better Auth sort values consistently while preserving stable pagination.
- 294d130: Preserve Better Auth custom stored-field mappings across adapter reads, sorting, and supported query paths.
- 45fc515: Support bigint branch and base selectors in subscription query keys without collisions or input mutation.
- 7451073: Avoid repeatedly cloning query operators and rediscovering immutable graph dependencies while checking hydrated query results for reuse.
- dcbf905: Allow bounded compression overhead for valid large sync messages while independently enforcing decoded-size and staged encoded-byte limits.
- eab8ef2: Bound latest-record storage lookups to one visible entry instead of collecting the entire matching history prefix, reducing repeated-update cost for rows with deep histories.
- 4d12226: Remove the pluralize-esm dependency. The intermediate bounded automatic naming convention is superseded in this release by explicit table-local relationships: declare forward navigation with `s.rel` and reverse navigation with `s.reverse`; no automatic reverse names or pluralization remain. When changing navigation names, update includes, reverse declarations, relation filters, and permission hops together. Preserve stored column definitions and every column-to-target mapping when converting existing references; an equivalent conversion preserves schema identity and stored data. See the explicit-relationships migration guide in this changelog.
- 26b2972: Release pending read ownership when native, WASM, or React Native consumers cancel or close. Preserve transaction read ordering and defer query coverage cleanup safely while storage work owns the node.
- b825808: Load explicit CLI env files before dispatch and remove their flags from subcommand arguments.
- 8df59fb: Reject missing or malformed values for CLI flags instead of falling back to unrelated arguments.
- af80ba3: Fold uniquely owned join-bucket changes at tick commit, avoiding accumulated history copies on subsequent updates while preserving shared snapshots.
- 60ca5ac: Avoid empty producer-transition allocations and redundant grouping of incremental join-index updates while preserving shared snapshots.
- 818ff95: Use wire protocol v3 for deployment-aware catalogue policy snapshots. Wire v2 peers now fail the handshake explicitly; upgrade clients, native runtimes, and Edge/Core servers together. Hosted clients require a compatible server deployment. Storage formats are unchanged and legacy stored-data upgrade paths remain supported.
- 8beadb3: Avoid redundant dependency-signature lookups while selecting evaluator memo and operator scopes.
- 8f0812e: Document and verify directly inferred relation APIs across includes, required includes, row types, forward/reverse hops, typed app declarations, slices, and separately authored schema/app/permissions modules. No generated relation catalogue is needed.
- b768f0c: Reject nested reference arrays during DSL schema construction.
- 3ab43d3: Treat empty prepared IN predicates as false before late parameter binding.
- 429f643: Reject enum defaults that do not match their declared variants during schema conversion.
- 141dcc9: BREAKING CHANGE: Reads, inserts, updates, and deletes now require explicit policies. When no permissions are defined or a table has no policies, the server rejects writes and returns no data for reads.

  This changes existing behavior: define policies for every table and operation your app needs before upgrading. Optimistic local writes remain possible, but the server will reject writes without a matching permission.

- 326e00f: Jazz now uses explicit table-local relationship declarations instead of inferred relationship names. `s.table(columns, relations)` now requires a relationship map (use `{}` when empty). Store references as `s.uuid()` or UUID arrays, declare forward navigation with `s.rel(targetTable, column)`, and declare reverse navigation with `s.reverse(sourceTable, forwardRelationName)`.

  Jazz no longer adds automatic reverse relationships or derives relationship names from reference-name suffixes and pluralization. Declarations are validated in TypeScript and at runtime, including cross-table targets, reserved names, and conflicting reference targets. Equivalent declarations preserve existing core reference metadata and storage identity. The examples, starters, permissions, and migration tooling now use the explicit API.

  ### Migrating an existing app

  Follow this order when upgrading from alpha.55 to alpha.56:

  Run these commands from the app package directory. The examples assume its schema is in `src`; replace `src` with the actual schema directory in every command. Repeat the checks for each independently defined app schema, keeping separate snapshots.
  1. **Before upgrading Jazz packages**, export the public compiled schema with the existing alpha.55 packages and schema. Keep this file outside the schema directory and preserve it through the upgrade:

     ```sh
     pnpm exec jazz-tools schema export --schema-dir src > schema-before-alpha56.json
     ```

  2. Upgrade the app's Jazz packages together to alpha.56, then convert the whole app to the schema form below. Preserve the underlying schema identity and update query and permission callers together.
  3. Export the converted schema with alpha.56:

     ```sh
     pnpm exec jazz-tools schema export --schema-dir src > schema-after-alpha56.json
     ```

     Run this comparison using Node. It removes only table-local navigation metadata (`relations`), which does not enter storage identity, and checks everything else. It preserves column order, defaults, reference targets, indexes, branch keys, and any other exported metadata; object property order does not matter.

     ```sh
     node --input-type=module <<'NODE'
     import { readFileSync } from "node:fs";
     import { deepStrictEqual } from "node:assert";

     function structure(file) {
       const schema = JSON.parse(readFileSync(file, "utf8"));
       for (const table of Object.values(schema)) delete table.relations;
       return schema;
     }

     deepStrictEqual(
       structure("schema-after-alpha56.json"),
       structure("schema-before-alpha56.json"),
       "Stored schema changed: inspect the conversion before deploying; do not reset data.",
     );
     console.log("Stored schema structure is unchanged.");
     NODE
     ```

     If this comparison fails, stop before deploying and inspect the conversion. Do not remove additional fields to make it pass or reset existing data. If you already upgraded without a snapshot, recover the original schema and alpha.55 package versions in a separate checkout and export there; do not reconstruct the baseline from the converted schema.

  4. Run the app's TypeScript checks (for example, `pnpm exec tsc --noEmit` where that is the app's check command) and `pnpm exec jazz-tools validate --schema-dir src`. Exercise the app's queries and permissions against its existing data before deploying. Republish permissions if you changed their authored traversals. Structural equality does not prove that every query and permission caller is correct.

  Every `s.table` now requires two arguments: stored columns and explicitly named relationships. Pass `{}` when there are no relationships. Replace `s.ref(target)` with `s.uuid()` and move the target information into a forward relationship declaration. **To keep the same schema identity and existing data, preserve every stored column name, modifier, default, optionality, array shape, and reference target.** Add a matching forward relationship for every former reference column, even if no query currently uses it. This conversion needs no data rewrite or database reset.

  Before:

  ```ts
  const schema = s.defineSchema({
    users: s.table({ name: s.string() }),
    posts: s.table({
      title: s.string(),
      authorId: s.ref("users"),
      editorId: s.ref("users").optional(),
      reviewerIds: s.array(s.ref("users")).default([]),
    }),
  });
  ```

  After, with the same schema identity:

  ```ts
  const schema = s.defineSchema({
    posts: s.table(
      {
        title: s.string(),
        authorId: s.uuid(),
        editorId: s.uuid().optional(),
        reviewerIds: s.array(s.uuid()).default([]),
      },
      {
        author: s.rel("users", "authorId"),
        editor: s.rel("users", "editorId"),
        reviewers: s.rel("users", "reviewerIds"),
      },
    ),
    users: s.table(
      { name: s.string() },
      {
        postsViaAuthor: s.reverse("posts", "author"),
        postsViaEditor: s.reverse("posts", "editor"),
        postsViaReviewers: s.reverse("posts", "reviewers"),
      },
    ),
  });
  ```

  The required `authorId`, optional `editorId`, and array `reviewerIds` keep their names and still point to `users`. The array also keeps its `[]` default.
  - Declare a forward relation for **every former reference column**, including references not currently used by an include.
  - Declare reverse relations explicitly if your queries or permissions use them. The second argument to `s.reverse` is the **forward relationship name**, not its UUID column. No reverse navigation is added automatically.
  - You can keep previous navigation names, as above, or choose names such as `authoredPosts`. For example, renaming `author` to `writer` keeps `authorId` unchanged, but requires `s.reverse("posts", "writer")` and `.include({ writer: true })` in place of the old names. Update `hopTo`, relation-based query filters, and permission `hopTo` calls too, including names used in untyped query objects.
  - Relationship names cannot shadow columns, `id`, reserved `$...` fields, or reserved prototype names. If an old include replaced a same-named UUID column, preserve that stored column and choose a distinct relationship name instead.
  - Keep `{}` on tables without relationships, including tables in test fixtures, migration schema witnesses, and dynamically generated schema source. Migration operations such as `s.add.ref(...)` and `s.drop.ref(...)` remain separate APIs; do not mechanically replace those operations.
  - Update schemas shared by browser, server, and React Native consumers. Complete the structural comparison, TypeScript, validation, and app checks above before deploying.

  ### Migrating with an agent

  Point your coding agent at this guide and the release notes, and give it this instruction:

  > Follow the before/after schema export commands and Node comparison in this guide, using the app's actual schema directory. Export with alpha.55 before upgrading, convert the whole app to alpha.56 while preserving stored schema metadata, and update query and permission callers to the declared relationships. Export again and compare, removing only each table's `relations` metadata. Stop before deployment if the comparison fails. Run the app's TypeScript checks, schema validation, and queries and permissions against existing data. Never reset data to make the upgrade pass.

  Have it use the actual app schema directory as described above and check every schema consumer (browser, server, React Native, tests, migration schema witnesses, and generated schema sources). Preserve all column definitions and reference targets, indexes, and branch keys. Update permission traversals together with the declared relationship names. Keep existing stores and pending writes.

  ### Schema identity and existing data

  The underlying mapping, for example `posts.authorId → users`, already participates in schema identity and is used by core query validation and indexing. Both the old `s.ref("users")` and the new `s.rel("users", "authorId")` produce that same mapping.

  An equivalent conversion that preserves column definitions and all reference targets requires no stored-data rewrite or database reset. Keep existing stores and pending writes; do not clear browser data as an upgrade shortcut. Relationship aliases and reverse navigation declarations do not themselves change stored schema identity: renaming `author` to `writer` only changes the authored query API, provided you also update reverse declarations and callers.

  Replacing a former reference with a plain UUID **without** its forward declaration removes reference metadata; changing its target changes that metadata. Those are actual schema changes, not the API-only conversion described here. Do not use a database reset as a migration shortcut or assume an empty migration can retarget references.

  The docs, maintained examples, starter templates, permission examples, and schema-export tooling have been updated to this API. Historical fixture producers pinned to older published packages intentionally retain their original API.

- d682de3: Reuse safe startup ancestry checks and compiled subscription programs across repeated opens.
- dcc8786: Preserve first-result consumer lifetime through shared query hydration, avoiding retained indexes for disposable reads without disturbing live subscriptions.
- b1768f9: Shut down native servers gracefully on SIGINT and release their storage directories for immediate reuse.
- c24cf42: Preserve transport backpressure and failure reporting, and drain pre-handoff messages before requesting fresh authority snapshots so fast confirmations can settle subscriptions safely.
- c82bca7: Maintain ordered ArgMin/ArgMax candidates incrementally instead of rebuilding whole groups on each update, reducing repeated-update costs for deep row histories while preserving deterministic ties and retractions.
- c85fc85: Fix standalone Inspector admin queries returning empty rows for policy-protected tables, including connections routed through Edge to Core.
- 4dae482: Preserve exact BigInt values and explicit null mutations in Inspector while keeping untouched nullable Boolean inserts null.
- Preserve Inspector BYTEA equality filters when restoring queries from a URL by retaining their exact byte values.
- Release Inspector clients after failed setup or unmount, including clients that resolve after setup ends, while preserving ephemeral admin credentials.
- 4b4dccc: Keep Inspector connections usable when persistence fails while removing legacy stored credentials if migration cannot rewrite them.
- 3ab44b2: Build Linux native Node packages on an AL2023-compatible userspace and publish Linux ARM64 GNU bindings alongside x64. Keep native compiler provenance and build caches tied to the selected Linux baseline.
- 8754346: Publish ready local subscription results after storage wakes the query runtime, even when another query has already completed its work. This prevents a cold subscription from remaining loading until an unrelated write.
- 9f036c6: Resolve permission inheritance through declared forward and reverse relationship names. `allowedTo.read/insert/update/delete` now share the relationship namespace used by `hopTo`; `*Referencing` takes a declared forward name on its source table. Raw FK column names and inferred aliases are rejected. Reject unsupported reverse `maxDepth` options instead of silently ignoring them, while preserving existing native authorization and raw policy IR semantics.

  Permission `hopTo` resolves the exact declared name, including leading and trailing whitespace, consistently with query navigation and `allowedTo`.

- 837dd45: Fix live queries using inherited permissions on optional references so successful writes sync and denied writes report authorization errors instead of a terminal layout error.
- 5c76456: Multiplex bounded, prioritized channels over each connection so large uploads and deliveries do not block independent small queries. Compression now retains history per ordered stream, while explicit message dependencies preserve catalogue, session and transaction ordering across streams.

  Run immutable chunk requests and responses independently of suspended database operations, fixing large-value reads that could wait indefinitely (#3164). Retained partial messages have enforced deadlines and bounded memory; a stalled connection cannot prevent other connections from progressing.

  Preserve transaction settlement when an older query delivery is replaced while waiting for missing row bodies. Discarded deliveries retain transaction identity without publishing obsolete rows, and later partial deliveries cannot regress an already-settled transaction.

  This requires the wire v3 client/server update together. It does not change storage encoding.

- 2b81ec5: Yield database owner ticks while a retained operation or external read holds the node lock, and wake the owner when an external read releases it. This prevents stalled owner queues without busy-loop scheduling or losing deferred cleanup.
- a1087ff: Preserve nullable and defaulted payload-enum fields in inferred initialisation values.
- ff6c4b0: Reject unsupported payload-enum query literals and bindings with structured query errors.
- f6af418: Fix permission-scoped inserts and updates of JSON larger than 64 KiB. Policy candidates preserve JSON scalar types without loading large payloads that ownership checks do not inspect.
- ebe9ffd: Borrow compiled evaluator signatures and reuse prepared memo lookup inputs within a node evaluation, preserving live readiness checks.
- 062d00f: Maintain shared join indexes at their producer and consume read-only transitions, avoiding full-bucket publication snapshots and unchanged-row replay in semi/anti-joins.
- 87e87eb: Reject raw storage writes whose supplied key differs from the record primary key before publishing physical or logical changes.
- b2d1588: Recover pending local writes without blocking startup on incomplete or deeply nested causal history.
- bc2e05b: Reject duplicate legacy table declarations during schema validation instead of silently replacing one declaration.
- cca9fa6: Reject user-defined schema columns that use the reserved magic-column namespace.
- b5c1168: Allow ordinary mutations on rows made visible again by a restore. A retained deletion-register history no longer causes a restored row to be rejected as already deleted; rows that remain deleted still reject ordinary writes. This includes deleting a row again after either a standalone or transactional restore, without changing branch-view rules or the stored history format.
- 7f23ca3: Preserve authored schema and physical table identities when validating reads across migrations. Unchanged exclusive reads can commit after a table or column rename, while concurrent matching inserts and ambiguous reused table names still reject.
- 8465b97: Explain schema catalogue HTTP 404 failures with guidance to check the server URL and app ID, and to wait for regional readiness before retrying a newly created Cloud app. Preserve the original HTTP status and single-request behavior; no automatic retries are added.
- 400f09e: Reject reserved schema control names and collisions during generated schema construction.
- 2ce7b6f: Use selective live query hydration for current reads and subscriptions, avoiding full-table work for supported indexed permissioned queries. Preserve validated enum parameter types when retained subscriptions and one-shot reads share a binding source.
- 641e0d9: Require separate schema and permissions inputs for `startLocalJazzServer` and `createJazzSession` from `jazz-tools/backend`. Explicit permissions replace all embedded policies, including when the bundle is empty or omits tables. A local server can still start without a schema for a later `deploy`.

  Remove the `mergePermissionsIntoWasmSchema` export from `jazz-tools/testing`. Pass the schema and permissions separately instead.

- 9261ef7: Scope WebSocket connection limits and admission cleanup to each server instance, preventing independent servers in one process from evicting each other's clients.
- cb3f156: Auto-attach the development inspector when using `JazzSessionProvider`, with an `autoAttachDevTools` opt-out.
- 1319778: Configure matching JWT issuer and audience in Better Auth and hybrid starters so valid provider sessions can log in to Jazz.

  Enable the embedded inspector in Next development through a loopback asset server and a rewrite that preserves application routes. Honor inspector opt-out and leave production configurations unchanged.

- 868947d: Reduce subscription opening work by compiling only the executing local subscription program, preserving its authorization checks.
- b21f0e6: Preserve structural column defaults in generated migration witnesses, including UUID-to-relation migrations. Validate each witness against its own canonical schema, while preserving ordinary default-only metadata changes without row transforms.

  Correct CLI-computed schema hashes to match existing Rust/server identities for defaults, merge strategies, and branch bindings. Stored schema identities and wire formats do not change.

- 41ba644: Drain transaction preparation and outstanding reads before committing, retain deferred failures for later waits, and prevent ordinary mutations from overtaking preparation. Preserve synchronous row results and reject deferred admission after rollback, shutdown, discard, or account changes.
- 99630e1: BREAKING CHANGE: `deploy` is now the single operation for publishing schemas, permissions, and migrations, both through the CLI and programmatically. Deployment now requires explicit permissions and fails before publication when a required migration is missing. Empty permissions remain valid and deny all access. First deployments, unchanged schemas, and compatible transitions do not require a reviewed migration file. The `noVerify` / `--no-verify` bypass is no longer supported.

  Removed the public `pushSchema`, `pushPermissions`, and `pushMigration` exports, the package-root `publishStoredSchema` and `publishStoredPermissions` exports, and the `migrations push` CLI command.

- 7577382: Reject duplicate scalar enum variant names at every schema ingress boundary while preserving distinct case-sensitive names and declaration order.
- a0bf500: Release unused subscriptions after their original cleanup deadline even when updates continue arriving, while preserving subscriptions with active listeners.
- 2c20990: Generate executable identity migrations when existing UUID and UUID-array columns gain explicit relations, preserving stored values and including referenced tables in migration witnesses. Continue rejecting reference removal, retargeting, and unsupported simultaneous column changes.
- 9cb4c40: Reject schema references to undeclared tables and references on non-UUID columns with source-specific diagnostics. References to declared tables may still point to rows that do not exist yet.
- Updated dependencies [9462d65]
  - jazz-rn@2.0.0-alpha.56
  - jazz-wasm@2.0.0-alpha.56

## 2.0.0-alpha.55

### Patch Changes

- 194df87: Fix live synchronization of deleted rows protected by account-based ownership permissions, so other clients remove the deleted row without requiring a reload.
- 5245e76: Preserve the source ordering and duplicate references when hydrating forward array foreign keys, instead of deduplicating and sorting the referenced rows by ID. Support reverse UUID-array correlations in array subqueries.

  [PR #2865](https://github.com/garden-co/jazz/pull/2865).

- c76144e: Persist declared-index updates with their base publication even while a subscription waits for missing content.
- 3c228b4: Avoid copying the complete previous supporting-fact set when receiving a subscription snapshot; only changed peer facts are cloned into the local delta.
- e897992: Build complete subscription supporting-row manifests from borrowed maintained facts without constructing an intermediate owned fact set.
- bf942bf: Reduce validation overhead when reading inline scalar values without changing their storage encoding.
- 9c6c465: Propagate browser worker auth-update failures to readiness and recover them on an explicit reconnect.
- 72fad2f: Avoid full-table reads when staging browser transaction updates, and prevent failed write-merge reads from leaving patches staged for a later commit.
- b082ff8: Reclaim obsolete IndexedDB pages during writes under exclusive ownership, and safely retire browser runtime storage handles during schema changes and reconnects. Existing unused pages are not automatically collected.
- 9d69a5b: Fix browser startup freezing when restoring pending uploads requires a cold IndexedDB read. Recovery now yields to asynchronous storage instead of blocking its callbacks.
- 69e26c2: Reduce browser storage lookup overhead by copying only the requested row value instead of unrelated values in the same page.
- dd491a8: Avoid opening a competing browser worker generation when runtime startup is slow; preserve a bounded initialization deadline and explicit worker handoff.
- f8ace50: Reject intentional WebSocket closes before server hello.
- 2cdb74e: Reject browser reconnect readiness waiters after terminal worker failure.
- 06314ba: Keep native transport credentials mode-exclusive across live auth transitions.
- fa458a8: Serialize native transport retirement before admitting replacements.
- 6fcf012: Reduce CPU work and allocations when validating nested records during local query delivery, without changing storage encoding or accepted values.
- 0ad46d9: Keep catalogue publications equivalent across table declaration order, so persistent clients can reopen after multi-table migrations against a running authority.
- 5245e76: Move subscription result buffering into the Rust core and remove redundant TypeScript query preparation and row caches. Preserve scoped relation reads and wait for complete recursive query results before publishing them. Direct binding consumers must adapt to removal of the Rust–TypeScript `prepareQuery` API.

  [PR #2717](https://github.com/garden-co/jazz/pull/2717).

- 80fe6b1: Add regression coverage for allowed and denied inserts governed by correlated relationship policies, including server validation of optimistic writes.
- 3833c7c: Handle comparisons with null correctly inside correlated relationship policies, and cover allowed and denied deletes under those policies.
- 178a4b8: Add regression coverage for correlated relationship policies on updates and reverse-relationship reads, including allowed and denied operations.
- cc77ea3: Automatically rebuild declared indexes once when opening older local databases, repairing missing or stale entries while preserving primary records and pending unsynced writes.
- a73288a: Stop deferred subscription work from rearming server ticks after activity has ended.
- 05eea99: Fix browser subscriptions remaining stale after a transaction commits with deferred local persistence.
- fe80d90: Reduce the work needed to recover deletion and restore witnesses when delivering locally cached rows to a subscriber, using the existing current-row indexes directly.
- 5245e76: Register mutation waits with the Rust runtime before the upstream connection is ready, so writes made during connection startup can still settle correctly.

  [Implementation](https://github.com/garden-co/jazz/commit/d084613778f01f213490a4b6f1826d8ad0cad118).

- 5b64a9d: Avoid scanning every sibling version in a large transaction when validating an existing exact parent row. Preserve branch, layer, identity and incomplete-parent checks.
- bf79ef4: Keep averages of large finite numbers finite when their intermediate sum overflows, while preserving cancellation, subscription updates and retractions.
- b8a8d0d: Fix updates that could fail to settle after concurrent local writes by stopping redundant merges once only one underlying edit remains.
- 82dd0e6: Fix migration stub generation for bare UUID columns, including nullable UUIDs in newly added tables.
- 42eb629: Keep overlapping subscription hydration pending until earlier shared-node snapshots are installed, avoiding internal subscription failures while those dependencies resolve.
- 5245e76: Copy immutable version-row wire bytes in bulk instead of rebuilding their fields during synchronization, preserving the existing encoded values.

  [PR #2923](https://github.com/garden-co/jazz/pull/2923).

- f93c6e0: Reduce subscription publication work for small changes by tracking changed source facts across drains and retries.
- 5245e76: Keep standalone Node, browser, and React Native subscriptions loading until the first complete local result is ready, avoiding a premature empty snapshot when matching rows are already stored. Browser and React Native foreground databases wait for their persistent worker or relay to supply the initial inputs. Genuinely empty results still finish loading without waiting for server sync, and initialized subscriptions do not return to loading on disconnect. Preserve joined-row identities when resetting subscription inputs.

  [PR #2986](https://github.com/garden-co/jazz/pull/2986).

- b3d67b8: Keep Inspector admin secrets out of persisted connection state, generated configuration, and URL fragments.
- 0afb098: Keep other clients responsive when a loopback WebSocket client is backpressured, while preserving message delivery order.
- 5245e76: Reduce work for maintained query updates by deriving unbounded-window membership from changed records and constructing root-position maps only for outputs that use them. Reuse proven equivalent witness payloads across maintained roles while keeping incompatible executions isolated.

  [PR #2921](https://github.com/garden-co/jazz/pull/2921), [PR #2922](https://github.com/garden-co/jazz/pull/2922), [Witness reuse implementation](https://github.com/garden-co/jazz/commit/611b30c4a8b9d0788a0d39d514b8002da529c48a).

- a54c7e6: Preserve authored transaction identity when a persistent owner relays reads across schema migrations. Old and new schema reads retain original row bytes and authored metadata, and renamed-table witnesses retain their exact branch.
- 020bd39: Support nested correlated relationship checks inside permission policies. Private dependency rows can authorize an operation without becoming readable to the caller.
- d064481: Fix deployment of policies with correlated `exists` clauses nested in boolean branches.
- 22d04ef: Allow persistent clients that missed a published migration while offline to reopen and fetch the new schema catalogue without an application-managed old-schema bootstrap. Preserve cached rows and pending edits, and keep unpublished schemas unavailable.
- 5825187: Recover permissions publication when a schema migration is already durable but missing from the running server. Reject missing or ambiguous lineage before advancing the permissions head, so publication can be retried safely.
- 5f5d279: Improve first sync and sequential writes by maintaining physical supporting rows directly and sending an initial snapshot followed by changes to that set.

  **Sync protocol upgrade:** this release uses wire protocol v2 and cannot sync with v1 peers. Upgrade clients, native runtimes, and self-hosted Edge/Core servers together; hosted clients need a compatible server deployment.

  Subscription membership and resume cursors are now kept in memory. After a process restart, remote reads obtain a fresh supporting snapshot; local-first reads can still use eligible persisted data. Existing subscription caches and cursors are discarded automatically on upgrade, while application rows, transaction history, pending local writes, and the catalogue are preserved. No manual local-storage reset is required.

  Keep pending reads progressing across in-process catalogue rebuilds and cache eviction without reusing invalidated subscription answers. Local-first foreground reads continue to accept a fresh answer from their local owner while offline.

  Fix native foreground reads that could stall when a refreshed subscription needed to fetch a missing row version. Host-admitted native relays now install their session scope and request the matching authenticated upstream link, preserving isolation between sessions and support for reopening existing account databases.

  Bind native permission advice to the admitted foreground identity and claims. Claims changes cancel outdated advice, and server receipt revisions are no longer confused with local claims counters.

- 64a449b: Avoid synchronous transaction preflight reads that can block the host while queued database work holds the owner lock.
- e4460da: Reject null defaults for required columns during schema validation, before publishing the schema.
- 5245e76: Require all non-nullable insert fields, including array fields that previously defaulted to `[]`. Report upsert input validation failures through `onMutationError` and the write handle’s `wait()`; transaction failures are available through `commit().wait()`. Missing upsert fields are validated asynchronously because they may be valid for an update but invalid for a new row.

  [PR #2717](https://github.com/garden-co/jazz/pull/2717).

- b5692a6: Preserve nullable parent correlation keys when required nested includes filter rows, avoiding collector descriptor mismatches without changing required-match eligibility.
- 5245e76: Reject explicit table-level `id` columns in schema definitions, including at TypeScript type-check time. Every table uses its automatically generated UUID `id` as its row identity; remove authored `id` declarations before upgrading.

  [PR #2873](https://github.com/garden-co/jazz/pull/2873).

- b6eda5a: Reuse the complete supporting-row set during subscription publication bookkeeping instead of reconstructing it again.
- 5ebd45f: Reuse vacant server session slots while rejecting stale handles from previous identities.
- 409289a: Deliver local React Native writes to foreground subscriptions immediately and refresh policy-dependent subscriptions when membership data changes.
- 681f5c9: Rebuild catalogue runtimes safely while query hydration or auxiliary chunk reads are pending, and defer catalogue ingress until in-flight publications settle.
- 3026901: Keep replacement subscriptions live across catalogue rebuilds by scoping Groove subscription handles to their creating runtime.
- 2359534: Avoid repeatedly reading transaction status for writes already acknowledged locally while waiting for server confirmation, improving offline bulk-write performance.
- 13e96f8: Compare incoming supporting snapshots as sorted vectors without building temporary fact trees.
- a26a596: Reduce cold-load and large-transaction overhead by avoiding repeated ancestry scans, record conversions, and unused query payloads. Preserve complete subscription results when recursive evaluation or data hydration resumes across runtime turns.

  Check subscription completeness against its typed schema view, including views registered on an initially empty owner.

  Keep provisional enum registries coherent when adopting the authority catalogue, preserving offline enum values and preventing provenance failures on subsequent reopen.

- 678c2ed: Reduce transaction-status polling cost by reading fate and durability fields without decoding unrelated transaction payloads. Preserve pending-persistence and rejection checks.
- 5245e76: Support permission policies with `EXISTS` checks that do not reference the outer row, such as checking whether the current user has an admin grant. Empty grant sets deny access, multiple matching grants do not duplicate results, and removing the last grant revokes existing subscriptions.

  [PR #2880](https://github.com/garden-co/jazz/pull/2880).

- Updated dependencies [5245e76]
- Updated dependencies [060083d]
  - jazz-wasm@2.0.0-alpha.55
  - jazz-rn@2.0.0-alpha.55

## 2.0.0-alpha.54

### Patch Changes

- bc70549: Jazz now runs on Groove, a new low-level database engine built around incremental view maintenance. It shares work between similar query subscriptions and provides a foundation for improving correctness and performance. This release remains an alpha: please report anything that breaks or feels slow.

  ### Breaking storage change

  Alpha.54 changes the storage format without automatic migration from alpha.53. If you have existing production data, contact us for migration help before upgrading. For a fresh start, create a new Jazz Cloud app, or use the alpha.54 CLI with fresh server storage when self-hosting. Future storage-format changes will include automatic migration.

  ### Four major changes

  **Simpler read tiers.** Choose `local-first` for immediate local results with background sync; `remote-if-possible` for remotely confirmed state when online, local fallback when offline, and immediate local writes; or `remote` for remotely confirmed state only, including confirmation of local writes before they appear.

  **Clearer account lifecycle.** Configure your account and client once with `createJazzSession`. The session manages auth transitions, graceful shutdown and client replacement. Framework adapters expose that state without app-owned lifecycle plumbing. External authentication can use `loginOrRegisterJWT`; explicit linking remains available for attaching a fresh external identity to an existing account. Backends use the same session API with `initial: { backendSecret }` or `becomeBackend({ backendSecret })`.

  **Build-your-own branching.** Define branched table views with `branchBy` columns and explicit head/base view options. Branch identifiers can be strings or references to your own branch table, letting your app define branch metadata, workflows and row-level permissions.

  **Large values are ordinary columns.** Store files and streams in `s.bytes()`, large JSON documents in `s.json()`, and text in `s.string()`. Read complete values or stream supported ranges and JSON subpaths; update them with byte patches, appends, JSON edits or string splices. Content-based chunking in a Prolly Tree makes these operations efficient while retaining ordinary column permissions and query semantics. JSON and rich-text merge strategies are planned for a later release.

  ### API migration checklist
  - Replace `Db.subscribeAll` with `Db.subscribe` for complete current results.
  - React and React Native `useAll` now return `{ data, isLoading, error }`; `useAllSuspense` still returns rows.
  - Replace `localUpdates` and `propagation` options with read-tier selection.
  - Move account/client lifecycle handling to `createJazzSession` and the framework adapters. Linking happens outside contexts; the session gracefully shuts down the old client and syncs pending writes before replacing it.
  - `$createdBy` and `$updatedBy` are non-null `{ account, identity: { issuer, subject } }` values. Use `.account` for ownership comparisons. SYSTEM authorship uses a reserved account and issuer, with the originating node as subject.
  - Direct `jazz-wasm` consumers must await `acceptSubscriber` and `acceptSubscriberWithSelfSignedProof`.

  ### Reliability improvements

  This release also improves browser and React Native persistence, offline recovery and reconnect behavior; query correctness across relations, aggregates, branches and permissions; and authentication and framework lifecycles. It includes fixes for large JSON relation values, native runtime packaging and generated starter apps.

- Updated dependencies [bc70549]
  - jazz-wasm@2.0.0-alpha.54
  - jazz-rn@2.0.0-alpha.54

## 2.0.0-alpha.53

### Major Changes

- 891b264: BREAKING CHANGE: make `jazz-tools/dev` and `jazz-tools/testing` catalogue deploy helpers accept schema, permissions, and migrations JavaScript objects directly instead of project file paths.

### Patch Changes

- f072cb0: feat: the localStorage key used by React's `useLocalFirstAuth` helper is now configurable, to support multiple Jazz apps on the same origin
- 397f84d: Add `Db.disconnect()` and `Db.reconnect()` for temporarily pausing and resuming sync without shutting down local storage.
- 9bee23f: The postMessage "devtools protocol" bridge and the separate browser-extension/devtools build are deleted now that the inspector overlay talks to the data layer through its own worker connection: `attachDevTools`, `createExtensionJazzClient`, `createEmbeddedJazzClient`, and the `DevToolsAttachment` type are no longer exported.
- 27f9ced: Add an in-app inspector overlay to the Jazz dev plugins. During development the Vite, SvelteKit, and Next plugins now mount a floating toggle (or press `Alt+Shift+J`) that opens the embedded Jazz inspector docked at the bottom of your app — no separate window or setup. It's on by default whenever the dev plugin is in use and is dropped entirely from production builds. `jazz-inspector` now ships as a dependency of `jazz-tools`, so it no longer needs to be installed separately.
- 2d5f287: The embedded inspector overlay now connects to the data layer through its **own worker connection** instead of the postMessage "devtools protocol" bridge. The overlay reads the host app's connection config from a same-origin `window.__jazzInspectorHost` handle and **joins the host's local store** — it reuses the host's IndexedDB namespace, broker SharedWorker URL, and identity, so it sees the host's actual local data (including unsynced local-only rows) and works offline; no `serverUrl` is required. It receives the host's active subscriptions via a one-way push for Live Query.
- bc74a87: Avoid firing a duplicate immediate tick for auto-committed direct writes. Insert, update, upsert, delete, and restore ticked both inside `commit_batch` and unconditionally afterwards; the follow-up tick now only fires when the write does not auto-seal, halving scheduler pressure during bursts of bare writes.
- 42e77fd: Allow `createDb({ driver: { type: "memory" } })` to create a standalone in-memory database without connecting to a sync server.
- Updated dependencies [bc74a87]
  - jazz-rn@2.0.0-alpha.53
  - jazz-wasm@2.0.0-alpha.53

## 2.0.0-alpha.52

### Patch Changes

- 6284805: The browser broker SharedWorker is now shipped as self-contained, bundled ESM. It was previously unbundled with bare `../runtime/*.js` imports, and because its `new SharedWorker(...)` call is indirected past bundler worker-detection, Turbopack, webpack and Vite copied it verbatim and its imports 404'd on load — crashing every Jazz app under `next dev` / `next build` and `vite build` with "Browser broker SharedWorker failed to start". (`vite dev` masked it.) Fixing it in the package build covers all frameworks.
  </content>
- 97751b0: Make `db.one(...)` execute with a root query limit of one instead of fetching every matching row and discarding all but the first.
- a9c0cf4: Fix `deleteClientStorage()` hanging forever when called on a persistent browser Db before any table or query has been used.
- 57d2eb6: Add a `merge("g-set")` strategy for non-nullable array columns. Concurrent writes converge to the grow-only union of every replica's elements, deduplicated and sorted into a canonical, byte-identical order, so an element written by one replica is never dropped by a concurrent write that never saw it.
- fc12a85: Removed `TestingServer` and `pushSchemaCatalogue` from `jazz-tools/testing` exports and consolidated `startLocalJazzServer` and `deploy` as the canonical way of starting a Jazz sync server and publishing schema changes.
- a454f75: Add a `jazz.server.active_websockets` OpenTelemetry gauge reporting the server's current inbound WebSocket connection count. It is exported over OTLP only when the crate is built with the `otel` feature and `OTEL_EXPORTER_OTLP_ENDPOINT` is set; builds without the feature are unaffected.
- 03dcdbb: Add a `jazz-tools/shared` entry point exposing the framework-agnostic utilities the React, Svelte and Vue bindings use to turn a live query into a reactive, in-place-updated result set: `applyDelta`, `reconcileArray`, `RowChangeKind`, and the supporting types (`SubscriptionDelta`, `RowDelta`, `QueryBuilder`, `QueryOptions`, and the orchestrator's `SubscriptionsOrchestrator` / `CacheEntryHandle` / `UseAllState` shapes). The in-repo bindings now consume this shared surface so an external author can build their own binding (e.g. a signals-based `useAllSignal`) on the same utilities.

  This is an advanced, use-at-your-own-risk surface — the internals our framework bindings are built on, surfaced for reuse. It is not covered by semver; the orchestrator/cache-entry/delta shapes may change between releases, so pin a version if you depend on it.

- 6c17100: Route persistent browser runtimes through a SharedWorker broker so tabs for the same Jazz app share one IndexedDB-backed leader runtime instead of each opening independent storage handles. The broker coordinates leader promotion, follower message ports, schema compatibility, visibility hints, storage resets, and failover after tab or worker crashes, preserving pending local writes while the durable path reconnects.

  **Breaking change — browser support:** persistent browser mode now requires `SharedWorker`, `MessageChannel`, and Web Locks support. Browsers or embedded webviews missing those capabilities will reject `createDb()`/`createJazzClient()` startup for persistent storage instead of using the previous BroadcastChannel tab-election path. Use a supported browser runtime for persistent local storage, or switch to the memory driver with a `serverUrl` in unsupported environments.

- f958471: Add first-class Solid support in `jazz-tools`, including `createSolidJazzClient`, `JazzProvider`, `useAll`, and `useLocalFirstAuth`, plus Solid-specific build/test configuration and lifecycle/auth/query coverage.
- Updated dependencies [ec543e3]
- Updated dependencies [6c17100]
  - jazz-wasm@2.0.0-alpha.52
  - jazz-rn@2.0.0-alpha.52

## 2.0.0-alpha.51

### Minor Changes

- 4a10478: Expose programmatic catalogue publication helpers from `jazz-tools/dev`.

  `jazz-tools/dev` now exports `pushSchema`, `pushPermissions`, `pushMigration`, and `deploy` so tools can publish schema, permissions, migrations, and full deployments without going through the CLI. The existing `pushSchemaCatalogue` compatibility path remains available.

### Patch Changes

- 4831e63: Avoid cloning the entire per-object sent-batch set when syncing. The forwarding walk and the server and client queue paths cloned the whole `sent_batch_ids` set just to test membership of a single batch. Since that set grows with a row's history, forwarding a frequently-updated ("hot") row did work proportional to its accumulated history on every update. Membership is now checked by borrow, so forwarding is independent of how much history has already been sent.
- 1670073: Fix a `batched_tick` deadlock that left React Native apps spinning at 100% CPU when a server-side query subscription was deferred waiting for its catalogue/schema.
  - `jazz-tools`: `RuntimeCore::batched_tick` now drains parked sync messages before deciding whether to reschedule, so a `CatalogueEntryUpdated` that arrives while a subscription is parked actually unblocks it instead of sitting in the parked queue forever. Progressless ticks no longer re-arm the scheduler, breaking the reschedule hot loop.
  - `jazz-rn`: `request_batched_tick` is now deferred off the JS thread (mirroring `schedule_mutation_error_delivery` and `NapiScheduler`) so the JS callback can't synchronously re-enter `batched_tick` and starve `setInterval` / rendering.

- b11d29b: Reject an oversized LZ4 frame on the pre-authentication WebSocket handshake before decompressing it, closing an unauthenticated decompression-bomb that could exhaust server memory. The inbound WebSocket message-size limit is also pinned explicitly.
- 7c8b790: Deduplicate Jazz clients per config so a single page runs one runtime per identity. Previously the Svelte and Vue bindings created an independent runtime for every `createJazzClient` call, so mounting several components for the same identity in one page produced coexisting runtimes in the shared WASM heap; abruptly tearing one down during active sync could corrupt the others' heap and surface as a `memory access out of bounds` trap. Client lifecycle now goes through a shared, refcounted, `Map`-keyed registry used by the React, Svelte, and Vue bindings (replacing the React binding's single-slot cache, which could not hold two distinct configs at once). Clients with the same config share one runtime; distinct identities (e.g. two principals on one screen) keep their own.
- 6c97d33: Fix a permissions race where a permissions head arriving before its bundle would flip the client into Enforcing mode without an authorization schema, causing local writes against every table to fail with `policy denied` until the bundle arrived. The mode now only flips when the bundle is applied.
- baa6494: Support `in` filters for id, enum, string, and reference columns, including empty `in` lists returning no rows.
- 7568ce7: Export `RowRefValue` and `SessionRefValue` types so user-defined helpers inside `definePermissions(...)` callbacks can be typed against row and session references.
- 76693c8: Export `resolveRequestSession` from `jazz-tools/backend` so RPC handlers can derive Jazz sessions from request bearer JWTs without manual decoding.
- 7d5ab71: Fix a crash when syncing a row with a long edit history. Forwarding a row's parent batches to a server walked the history recursively, so a row with a deep history chain (a few hundred edits is enough on a browser worker's stack) could overflow the stack — surfacing as "memory access out of bounds" on the client and out-of-memory on the server. The walk is now iterative and visits each parent batch at most once.
- 8421937: Fix update permission policies that compare `id` inside `EXISTS` checks.
- 88168eb: Add `includeDeleted()` to TS query builders for reading soft-deleted rows.
- 8cf401c: The inspector link logged on server startup no longer embeds the admin secret in the URL. If an admin secret is configured, a follow-up log line prompts you to enter it manually in the inspector.
- aea994f: The server now logs a prominent warning when local-first auth is silently auto-enabled because `NODE_ENV` is not set to `"production"`. Deployments that forget to set `NODE_ENV=production` will see the warning rather than running wide open with no indication.
- feea722: `withJazz` no longer adds `jazz-tools` to Next.js `serverExternalPackages`. Externalising it caused the SSR worker and the user's "use client" components to load separate React instances, so the SSR dispatcher was missing on jazz-tools' copy and `useSyncExternalStore` failed with `Cannot read properties of null` when prerendering pages like `/_not-found`. `jazz-napi` stays external (native binary); jazz-tools is now bundled.
- 6f7a83f: Fix an owner `db.update` of a backend-created row hard-deleting the row instead of updating it on persistent-storage clients. A client write can no longer downgrade a batch the server has already accepted, so the row survives and the update applies.
- daec2e2: `getSession()` (Svelte) and `useSession()` (Vue) now return reactive handles that track auth changes without destroying the provider.
  - **Svelte**: `getSession()` returns `{ current: Session | null }` — read `.current` in templates, `$derived`, or `$effect` and it updates automatically on login/logout.
  - **Vue**: `useSession()` returns `ComputedRef<Session | null>` — bind `.value` in templates or computed properties and it stays in sync via `triggerRef`.

- 56f7539: Bound the reconnect-storm amplification on the server's WebSocket path: enforce a per-`client_id` connection cap (4) with evict-oldest semantics so a single client_id cannot pin unbounded fan-out memory, and time out pre-handshake sockets after 10s so an unauthenticated peer cannot park resources without sending the `AuthHandshake` frame. Evicted clients receive a `RateLimited` error frame followed by a policy close.
- d0b2440: Rename the public Db callback scope types from `DbTransactionScope` / `DbBatchScope` to `TransactionScope` / `BatchScope`.
- 5c76bfc: Add soft-deleted row restoration with `db.restore(...)`.
- 7ab5830: jazz-tools server now has built-in support for OTEL
- 791e5e2: Stop the inert "memory access out of bounds" WASM trap from surfacing as an uncaught error when a page is reloaded or closed while two or more Jazz clients share the tab. Each client's WebSocket transport is abandoned mid-navigation and the dying page's WASM heap traps; the runtime now swallows that one specific trap inside the `pagehide` teardown window (on both the main thread and the worker), so it no longer reaches the console or the app's error handlers. A genuine out-of-bounds error during normal operation still surfaces.
- 5c76bfc: `db.update(...)` now fails when trying to update deleted rows, similarly to insert and delete.
- 03a71b2: Fix a cluster of `useAll` / `QuerySubscription` correctness and parity bugs across the React, Svelte and Vue bindings and the shared subscriptions orchestrator.
  - **Orchestrator:** New render-safe `computeKey()` / `peekState()` reads back the React rewrite. Subscription-setup failures no longer surface as unhandled promise rejections for callback-only consumers. On a session change, a settled entry is reset to `pending` and its listeners are told to clear, so a previous session's rows are dropped on logout/login rather than served until the new subscription's first delta.
  - **React:** `useAll` is rewritten on `useSyncExternalStore` with a `getServerSnapshot` path. Reads are render-safe (no subscription opened during render), an inline `app.todos.where(...)` no longer does render-phase work, SSR reads a seeded snapshot synchronously without a layout-effect warning, and a pending suspense query now suspends on its real entry promise (opened during render) instead of one a suspended effect could never resolve, while a not-yet-supplied query still suspends so the boundary shows its fallback. The JWT refresh is now deduped at the client level, so a second provider or a remount cannot double-fire it, and the refresh latch times out so a hung `onJWTExpired` can no longer wedge auth and silently drop every later expiry.
  - **Svelte:** `QuerySubscription` returns its unsubscribe directly from the effect (no shared mutable field to drop), drops `onDestroy` so it works inside `$effect.root` / `.svelte.ts`, always starts `current` as `undefined`.
  - **Vue (BREAKING):** `useAll` now returns `{ data, error, loading }` refs instead of a bare `Ref<T[] | undefined>`, so a failed query is distinguishable from loading or empty. Adds a Suspense-compatible `useAllSuspense`. Migrate `const todos = useAll(...)` to `const { data: todos } = useAll(...)`.
  - **Docs:** the `subscribeAll` JSDoc example uses `change.item` and the now-exported `RowChangeKind.Added` (the old `change.row` / `change.kind === 0` yielded `undefined`), and `SubscriptionDelta.all`'s freshly-allocated-per-delta contract is documented with a pointer to `applyDelta` / `reconcileArray`.

- Updated dependencies [1670073]
- Updated dependencies [6f7a83f]
- Updated dependencies [5c76bfc]
- Updated dependencies [791e5e2]
- Updated dependencies [5c76bfc]
  - jazz-rn@2.0.0-alpha.51
  - jazz-wasm@2.0.0-alpha.51

## 2.0.0-alpha.50

### Patch Changes

- 4fe985d: Fix the `jazz-tools` CLI silently exiting 0 without running any command when `dist/cli.js` is invoked through a pnpm symlink. `isMainModule()` now compares the realpaths of both `process.argv[1]` and `import.meta.url`, so the symlinked package path resolves and the CLI dispatches as expected.
- f463ae9: Drop Node.js 20 support. Minimum is now Node.js 22.12 (Jod LTS). `engines.node` is set to `>=22.12` on `jazz-tools` and `create-jazz`; consumers on Node 20 will see an `EBADENGINE` warning (npm/pnpm) or a hard install failure (Yarn).
- e00b73c: `Query.hopTo("relation")` now infers the destination table's row type instead of carrying the source table's type through. Consumers extracting the row type via `s.RowOf<>` (or any other consumer of the query builder's row type) now see the destination shape.
- c599e10: Fix the MCP server crashing with `ERR_UNKNOWN_BUILTIN_MODULE` on Node.js < 22 (and non-Node runtimes). The text-search fallback used when `node:sqlite` is unavailable no longer transitively imports `node:sqlite`: the pure MDX parsing helpers now live in a sqlite-free module, so the fallback loads and serves docs instead of failing. The fallback also emits a loud deprecation warning, since Node.js < 22 is no longer supported.
- e49cf4c: Moves write error propagation fully into the Rust runtime
- 5c0ef8f: Export `tracing` events as OpenTelemetry logs over OTLP, correlated with traces via the active span's `trace_id`/`span_id`. The CLI now keys both trace and log export off `OTEL_EXPORTER_OTLP_ENDPOINT`; the `JAZZ_OTEL=1` opt-in and the stdout span-exporter fallback are removed. Stdout continues to emit human-readable text logs.
- 8546306: Added reactive local-first auth helpers for Svelte and Vue, matching `useLocalFirstAuth` in `jazz-tools/react`:
  - **Svelte:** new `LocalFirstAuth` reactive class in `jazz-tools/svelte`. Exposes `secret`, `isLoading`, `login`, and `signOut`; the secret store is read inside `$effect`, so SvelteKit server renders never touch `localStorage`.
  - **Vue:** new `useLocalFirstAuth()` composable in `jazz-tools/vue`. Returns `Ref<string | null>` and `Ref<boolean>` for the secret/loading state plus async `login`/`signOut`; gated on `typeof window` so SSR setup never touches `localStorage`.

  In both frameworks `login`/`signOut` notify every live instance backed by the same store, and a `console.warn` surfaces secret-store failures that previously fell through silently. `BrowserAuthSecretStore` now also throws a clearer error when used outside a browser environment, with `localStorage` resolved lazily so server-side imports of the module-level singleton don't break.

  Note for anyone copying the documented Svelte backup/restore snippets: their signatures changed to take a `LocalFirstAuth` instance (e.g. `createRecoveryPhraseRestore(auth)` returning a callback) so they can call `auth.login()` directly instead of `BrowserAuthSecretStore.saveSecret()` + `location.reload()`.

- c5722fb: `jazzSvelteKit` now starts the managed Jazz dev server and populates `PUBLIC_JAZZ_APP_ID` / `PUBLIC_JAZZ_SERVER_URL` from an `enforce: "pre"` Vite `config` hook, before SvelteKit's `vite-plugin-sveltekit-setup` captures env into `$env/dynamic/public`. The previous approach set these in `configureServer` — after SvelteKit had already frozen its env — and recovered by triggering a fire-and-forget dev-server restart. On a freshly scaffolded starter the first paint reliably rendered with `PUBLIC_JAZZ_SERVER_URL` undefined, and recovery was race-dependent. The restart is removed entirely; the dynamically allocated server URL is now correct on the first request for both cold and warm starts, matching how the Next.js plugin awaits `runtime.initialize()` during config resolution. Plugin order in `vite.config.ts` is no longer load-bearing.
- d86c537: Fix: reject stale transactional writes when the authority sees that a sealed transaction's staged row parents no longer match the current visible row frontier.
- Updated dependencies [e49cf4c]
  - jazz-wasm@2.0.0-alpha.50
  - jazz-rn@2.0.0-alpha.50

## 2.0.0-alpha.49

### Patch Changes

- 24607e1: Disable cold-start replay of persisted rejected batch fates so runtimes no longer surface stale mutation errors or retract visible rows from stored rejection records on startup.
  - jazz-wasm@2.0.0-alpha.49
  - jazz-rn@2.0.0-alpha.49

## 2.0.0-alpha.48

### Patch Changes

- b0a7b14: Fix current runtimes reading stored data written by alpha.46 when tables use the default index configuration.
  - jazz-wasm@2.0.0-alpha.48
  - jazz-rn@2.0.0-alpha.48

## 2.0.0-alpha.47

### Minor Changes

- 3d7e00f: Add edge upstream sync support for self-hosted Jazz servers.

  `jazz-tools server` can now run as an edge when configured with an upstream core URL and peer secret, and the DevServer/testing APIs expose matching upstream and peer-secret options for integration coverage.

### Patch Changes

- 2156a27: Replace replayable batch settlements with whole-batch `BatchFate` sync semantics and remove visible-member manifests from the client-facing fate shape. Successful fate now applies by batch id to locally known rows, avoiding repeated per-row member decoding during subscription settlement.
- 7f7b5da: Add rollback and scoped read support to explicit batches. `DirectBatch`/`DbDirectBatch` now expose `rollback()`, and batch handles can read their own local writes before commit through `DirectBatch.query(...)` and `DbDirectBatch.all(...)`/`one(...)`.
- 6352c68: Make sync batch settlements the durability source of truth, including batch-level rejection fate, settlement-based visibility, transport batching, and more reliable offline replay after reconnect.
- 411d0a0: Updated BetterAuth adapter query-support rules: timestamp columns now support `ne`, `null` filters are only allowed for nullable columns, and `ne null` remains rejected for references and `id`.
- fa3b607: Fix loss of reactivity for query subscriptions with deeply-nested includes. Subscriptions built from depth-2+ `via` include chains (`org.include({ todoViaOrg: { user_checkViaTodo: true } })`) now correctly receive deltas when a row at the bottom of the chain is inserted, updated, or deleted. Previously only the immediate child table was tracked as a dependency of the outer subscription, so mutations further down the chain were silently missed.
- 729effd: Add opt-in development telemetry export for Jazz runtimes and local dev servers. WASM runtimes now buffer spans and logs in Rust only when telemetry is enabled, notify JavaScript through a coalesced drain subscription, and lazy-load client-side OpenTelemetry exporters only after a collector URL is configured.
- 9942d24: Drop the `fetch` polyfill from `jazz-tools/expo`.

  Nothing in jazz-tools consumes a streaming `response.body`, sync runs over WebSocket, and every fetch call site uses buffered methods like `.json()`/`.text()`. The `expo/fetch` swap (and its accompanying `fetchSpecCompliant` URL/Request coercion) was working around `expo/fetch`'s string-only native bridge, but with `expo/fetch` gone, RN's default fetch — which is `whatwg-fetch` under the hood — already accepts URL and Request inputs natively. Better-auth's URL-input path therefore works without the wrapper.

  The `ReadableStream` polyfill stays — it's still consumed by `runtime/file-storage.ts` for the chunked-file API, which Hermes can't service without it.

- 22e5263: Drop no-op `Headers`/`Request`/`Response` polyfills from `jazz-tools/expo`.

  These were imported from `react-native/Libraries/Network/fetch`, which just re-exports `global.*` — so each polyfill collapsed to `globalThis.X = globalThis.X` at best, and to `globalThis.X = undefined` if the polyfill module evaluated before RN installed its networking globals. The latter case broke any consumer that touched `Headers.prototype` (e.g. Clerk's `new Headers(...)` in `fapiClient`), which surfaced as `TypeError: Cannot read property 'prototype' of undefined`. The `fetch` and `ReadableStream` polyfills, which do real work, are kept.

- 37299e9: Keep transaction and direct-batch writes isolated from ordinary indexed queries until commit, while still letting batch-scoped reads see their own staged inserts, updates, and deletes.
- c392b08: Persist authoritative direct batch fate when a server accepts sealed client-originated direct batches, preventing reconnect replays from being answered as missing.
- 30b55f4: Fix IndexedDB-backed storage reads so coalesced disk reads stop at the current file length instead of reading past EOF after uncheckpointed growth.
- 2ea35d5: Fix query subscription sync by preserving local-first auth mode through binary payloads.
- 8962e44: Fix query planning so multiple conditions on the same column are combined correctly, preserving accurate results for same-column where clauses.
- bf27d80: Fix reverse and nested relation includes that selected provenance magic columns such as `$createdAt` and `$updatedAt`.

  Included relation rows now remain present when those magic timestamp columns are selected, instead of resolving as missing, null, or empty because subquery row descriptors dropped non-physical magic columns.

- 5427303: Fix queries with reverse relations that select permission magic columns such as `$canRead`, `$canEdit`, and `$canDelete`.

  Included rows now preserve those permission values for reverse, nested, and recursive relation results instead of dropping the subquery table dependency needed to compute them.

- cd6c2b9: `jazzSvelteKit` from `jazz-tools/dev/sveltekit` now accepts the full Vite `ssr.external` shape (`true | string[]`). Previously the inline parameter type only allowed `string[]`, so `defineConfig({ plugins: [jazzSvelteKit()] })` failed to typecheck under `strict: true`. The `true` sentinel is preserved verbatim to keep externalise-everything semantics.
- 19dc2c4: **Breaking change — action required for Expo / React Native users:** you must now install `jazz-rn` as a direct dependency in every Expo / React Native project (e.g. `npm install jazz-rn` / `pnpm add jazz-rn` / `yarn add jazz-rn`). It used to be pulled in transitively through `jazz-tools`, but is now an optional peer dependency, so it will no longer be installed for you. Web/Node apps are unaffected (jazz-wasm continues to be bundled internally). If `jazz-rn` is missing at runtime, the new `loadJazzRn` loader surfaces an explicit install hint instead of a generic module-resolution error.
- e9bb115: Compress WebSocket transport frame payloads with LZ4 by default.
- 576531d: `ManagedDevRuntime` no longer throws when a prior in-process run leaves `*_JAZZ_SERVER_URL` set in `process.env`. The env var on its own is now treated as our own persisted value and ignored in favour of spinning up a fresh local server. The plugin still takes the "connect to an external server" path when the caller explicitly supplies an `adminSecret` option or sets `JAZZ_ADMIN_SECRET`. This makes Vite HMR restarts and repeated test runs work without stale-state errors.
- fee4160: Switch native targets to `mimalloc` as the global allocator. The `jazz-tools` CLI server binary and the `jazz-napi` Node native module now run on `mimalloc` (via `mimalloc-safe` for napi, the napi-rs–maintained fork). Yields ~~12–26% throughput on alloc-heavy database paths (insert/update/observer) on Linux and macOS without API changes. Bundle-size impact is negligible (~~+43 KB gzipped on the napi `.node`).
- 7f34895: Auto-reload the browser when the schema changes in a Next.js app.
  `withJazz` writes the live schema hash into a generated module that the
  React provider depends on, so Turbopack and Webpack reload the page
  whenever the schema is pushed — no consumer-side wiring required.
- e5c83ea: Keep dev plugins running when the initial schema auto-push cannot reach a configured remote Jazz server. The plugins now warn and continue with the configured app and server URL, while still failing on schema, auth, or server rejections.
- 670f797: fix: prevent null field updates from getting lost on sync
- 1d1bdc7: Skip catalogue replay from clients that are not authenticated with catalogue publish authority, avoiding harmless `CatalogueWriteDenied` sync errors.
- 5b1d352: Stop server row replay from sending local durability acknowledgements back upstream, and ignore client-sent durability acknowledgements as authoritative server state.
- 5752bde: Add React Native anonymous auth support. `jazz-tools` now mints anonymous JWTs through the React Native runtime module when no auth credentials are provided, and `jazz-rn` exposes the matching native `mintAnonymousToken` binding.
- 15b347d: `jazz-rn`: `query` is now `async` and no longer blocks the React Native JS thread on one-shot reads.

  The native uniffi export used `block_on` on the JS thread, so any `db.all(...)` that needed a later `batched_tick` to settle (e.g. queries that wait on server-sourced data or parked sync messages) could deadlock — the JS thread was blocked, so the `batched_tick` callback could never fire to fulfil the query future. The export is now `async fn` and uniffi-bindgen-react-native generates a Promise-returning JSI call, polled off the JS thread. `JazzRnRuntimeAdapter.query` now `await`s the binding before parsing.

- fe0c43a: Move the dedicated-worker bridge orchestration (init handshake, peer routing, lifecycle hints, shutdown handshake, outbox routing, server-payload forwarding) out of TypeScript and into Rust (`crates/jazz-wasm`). `JsSyncSender` and the `onSyncMessageToSend` WASM API are gone; the runtime now posts directly to the worker via `worker.postMessage`. The TypeScript `WorkerBridge` is a thin adapter over the Rust-owned `WasmWorkerBridge`; `jazz-worker.ts` is reduced to a WASM-bootstrap shim. Public `Db` API and the on-the-wire structured-clone protocol shape are unchanged.
- 181a66f: Modifies `createPolicyTestApp` to receive an app and permission objects instead of the schema's dir.
- 92fbdf9: Persist sealed batch manifests and batch fates instead of replayable local batch records. Batch waits and mutation-error replay now read `BatchFate` directly, and sync no longer rebuilds local batch membership one row at a time.
- e336d8d: Modify the permission tests API to make `expectAllowed`/`expectDenied` side-effect free.
- 57a21cd: Fix `s.timestamp()` row output inference so timestamp columns are typed as `Date` instead of `Date | number`.

  Numeric timestamp defaults remain accepted, but inserted and queried rows now match the runtime shape and infer timestamp values as JavaScript `Date` objects.

- a523693: Add `rollback()` to transaction handles. Calling rollback closes the transaction without committing it, so later writes, reads, commits, or rollbacks on the same transaction fail.
- Updated dependencies [2156a27]
- Updated dependencies [6352c68]
- Updated dependencies [fa3b607]
- Updated dependencies [729effd]
- Updated dependencies [e9bb115]
- Updated dependencies [5752bde]
- Updated dependencies [15b347d]
- Updated dependencies [92fbdf9]
  - jazz-wasm@2.0.0-alpha.47
  - jazz-rn@2.0.0-alpha.47

## 2.0.0-alpha.46

### Patch Changes

- f528f1a: Send direct-batch durability confirmations once per sealed batch instead of once per row.
- 76a3b89: Filter replayed batch settlement members to each receiving client's scope.
  - jazz-wasm@2.0.0-alpha.46
  - jazz-rn@2.0.0-alpha.46

## 2.0.0-alpha.45

### Patch Changes

- 38cfc0e: Improve local write performance by skipping idle subscription recompilation, reducing local batch member sorting, and reusing prepared schema insert alignment.
- 8fd0db9: Gate tiered browser subscriptions so the first callback is held until the worker bridge has replayed the settled server snapshot instead of exposing an empty transient snapshot.
- 2ee98be: Add sync protocol version checks to the WebSocket handshake so incompatible clients and servers fail with an explicit update prompt.
- 7b01f3f: Improve local insert performance by reusing prepared write context through row-history application and caching catalogue row descriptors for repeated same-schema writes.
- 3a6251b: Avoid duplicate server subscription authorization checks when computing authorized sync scope.

  Thanks, Tobi!

- a065e63: Skip settling clean query subscriptions when no graph, visibility, or local-update state changed.

  Thanks, Tobi!

- 75aa36b: Add `window.__jazz.shutdown(namespace?)` for awaiting Jazz client teardown (worker termination + IndexedDB lock release). Useful in browser tests that mount and unmount apps between cases. `Db.shutdown()` is now idempotent — concurrent or repeated calls share the same in-flight promise — so the new API plays cleanly alongside framework-driven cleanup (e.g. JazzProvider unmount).
- Updated dependencies [8fd0db9]
- Updated dependencies [2ee98be]
  - jazz-wasm@2.0.0-alpha.45
  - jazz-rn@2.0.0-alpha.45

## 2.0.0-alpha.44

### Patch Changes

- e5c9441: Memoize runtime schema cache keys by schema object identity so repeated writes do not reserialize the full schema on every `Db.getClient` lookup.
- 53a4d4c: Optimize paginated query settling while preserving authorized sync scope for offset/limit queries.
  - jazz-wasm@2.0.0-alpha.44
  - jazz-rn@2.0.0-alpha.44

## 2.0.0-alpha.43

### Patch Changes

- bca70a5: - Transactions and batches no longer require a table when being created. The schema is determined by the first CRUD operation performed inside the transaction.
  - Add new `Db.transaction` and `Db.batch` methods. These methods receive a callback as parameter and commit automatically once the callback finishes running. They are preferred over their `beginTransaction`/`beginBatch` counterparts.
- 51cbb09: Fix `jazz-tools/expo` fetch polyfill rejecting URL and Request inputs.

  `expo/fetch`'s native bridge only accepts a string for the first argument, so calling `fetch(new URL(...))` or `fetch(new Request(...))` — both valid per the WHATWG spec, and the form better-auth's client uses — failed with "The 2nd argument cannot be cast to type URL". The polyfill now normalises URL and Request inputs to a string URL plus a merged init (including the request body) before delegating to `expo/fetch`.

- b092cec: The `jazz-tools` CLI now loads `.env` from the working directory at startup, so `deploy` and other commands pick up `JAZZ_ADMIN_SECRET`, `JAZZ_SERVER_URL` (and framework-prefixed equivalents) from the same dotenv file your app uses. Pass `--env-file <path>` (repeatable) to load from a specific file — useful for staging/production splits like `--env-file .env.staging`. Real environment variables still take precedence.
- e71f3f0: Fix `jazzPlugin()` (`jazz-tools/dev/vite`) so its return type matches Vite's `Plugin`. The `config` hook's parameter previously typed `ssr.external` as `string[] | undefined`, but Vite's `UserConfig` allows `true | string[] | undefined` (`true` = externalize everything), causing `TS2769` in consumer `vite.config.ts` files. Widen the param and preserve `external: true` when the user already opts into it.
- bb60ab4: Fix MaterializeNode passing an empty table name to the row loader, which caused old-branch rows to be silently dropped after a schema migration on storage backends that resolve rows by locator. Apps with persistent local data from a previous schema would see all their old rows disappear from query results until a fresh sync.
- c1c873f: Speed up per-row history lookups in `MemoryStorage` by nesting the history map by `row_id`, so reads scale with the row's own history rather than the table size.
- 3a9726e: Trigger a Vite full-reload from the Jazz Vite and SvelteKit dev plugins
  whenever the schema watcher successfully pushes an updated schema, so the
  browser picks up the new schema without a manual refresh.
- 31c9562: Remove the unused `insertDurable` / `insertDurableWithSession` / `updateDurable` / `updateDurableWithSession` / `deleteDurable` / `deleteDurableWithSession` methods from the `Runtime` interface and from the jazz-napi, jazz-wasm, and React Native runtime adapters. These were superseded by the `insert(...).wait({ tier })` / `update(...).wait({ tier })` / `delete(...).wait({ tier })` API and had no remaining callers.
- 826d1bc: Fix `getLocalFirstIdentityProof` on React Native by minting the proof token through `jazz-rn` instead of the (unavailable) WASM module, restoring the local-first → upgrade-to-account sign-up flow on RN.
- 3e2564a: Queue unsent parent row batches before child row batches when syncing to servers. This keeps server-side permission checks from evaluating updates before their prior row content has arrived.
- fafdd2c: Align batch and transaction writes with the simple write API by supporting custom insert ids and upserts.
  - jazz-wasm@2.0.0-alpha.43
  - jazz-rn@2.0.0-alpha.43

## 2.0.0-alpha.42

### Patch Changes

- 3ebf45c: Deduplicate permissions bundle publishes when content is unchanged.

  `publish_permissions_bundle` now short-circuits when the proposed `schema_hash` and `permissions` are identical to the current head, mirroring the content-addressed dedup that schemas already enjoy. Repeated identical publishes no longer bump the version, allocate a new bundle object id, or rewrite the catalogue entry. Optimistic concurrency via `expected_parent_bundle_object_id` still rejects stale parents.

- 02b0f64: Allow cookie-backed WebSocket auth between loopback hosts on different ports.
  This keeps cookie auth same-origin by default, but treats `localhost`,
  `*.localhost`, `127.0.0.1`, and `::1` as trusted local development peers.
  - jazz-wasm@2.0.0-alpha.42
  - jazz-rn@2.0.0-alpha.42

## 2.0.0-alpha.41

### Patch Changes

- 7ed02fc: Add `schema.defineSliceableApp(schema).slice(...)` for deriving smaller typed app surfaces backed by one complete runtime schema.
- 6585b53: Add transformed columns to the TypeScript schema DSL.

  Column definers like `s.string()`, `s.boolean()`, and `s.int()` now support `.transform({ from, to })`, allowing apps to expose a transformed TypeScript value while storing the underlying column's normal SQL type. Transforms apply on rows returned from reads and subscriptions, and in reverse before inserts and updates.
  - jazz-wasm@2.0.0-alpha.41
  - jazz-rn@2.0.0-alpha.41

## 2.0.0-alpha.40

### Patch Changes

- bca35a7: Use output schema from JSON standard schema for the stored schema of `json` columns
- 3e9780a: `jazz-tools` CLI now accepts framework-prefixed env vars (`PUBLIC_`, `VITE_`, `NEXT_PUBLIC_`, `EXPO_PUBLIC_`) as fallbacks for `JAZZ_SERVER_URL` and `JAZZ_APP_ID`, matching the names the SvelteKit, Vite, Next.js and Expo plugins already write. `JAZZ_ADMIN_SECRET` remains unprefixed.
- 72e8727: Docs/example: document the correct Expo setup for `jazz-tools`.

  `jazz-tools` emits `import.meta.url` from its runtime, so Expo apps must enable `unstable_transformImportMeta` in `babel-preset-expo` or Hermes fails to parse the bundle. `@expo/metro-config` only auto-detects `.babelrc`, `.babelrc.js`, and `babel.config.js` — `.cjs`/`.mjs` variants are silently ignored, and `config.transformer.extendsBabelConfigPath` is a no-op on Expo's pipeline. The Expo install docs and the `todo-client-localfirst-expo` example now use a plain CJS `babel.config.js` with `unstable_transformImportMeta: true`, drop the stray `.babelrc` shim, and stop declaring `"type": "module"`. `metro.config.mjs` stays ESM so it can top-level `await withJazz(...)`.

- 4f017af: Honor the root `adminSecret` option in `ManagedDevRuntime` (used by the `vite`, `next`, `sveltekit`, and `expo` dev plugins). The managed local-server branch previously read only `server.adminSecret` and silently fell back to a random `jazz-dev-XXXXXXXX` when the root option was set; it now falls through to root `adminSecret`, mirroring the precedence already used for `appId`. The startup banner also surfaces the resolved admin secret, and the Expo plugin now logs the inspector link the same way `vite` and `next` do.
- c882c89: Fix `$createdAt` and `$updatedAt` provenance magic columns in `jazz-tools` so they round-trip as real JavaScript dates instead of far-future timestamps.

  Queries now convert JS millisecond `Date` and numeric filter values to the internal provenance timestamp format consistently, so selecting and filtering on those magic columns uses the same time scale.

- 19ab5c4: Fix JazzProvider re-initialising when an inline config object is passed on every render. The useEffect dep array previously included `config` (the object reference); it now uses `configKey` (the JSON-stringified value) so that structurally identical config objects no longer trigger a cleanup→reacquire cycle.
- c5f0807: Wrap React `use` inside `JazzClientProvider` so it remains compatible with React 18 while preserving behavior on newer React versions.
- 0103d1c: Fix the SvelteKit dev plugin so the first-ever cold start no longer needs a manual restart. The plugin now triggers a Vite restart immediately after allocating a fresh app ID, so SvelteKit's `$env/*` capture re-reads the now-populated `.env` on the second pass. Plugin order in `vite.config.ts` is no longer load-bearing.
- 9329dbe: `jazzPlugin` now adds `jazz-napi` to `ssr.external` so that SSR builds on Vite-based frameworks (e.g. SvelteKit) don't attempt to bundle the native add-on. Also tightens error handling in `persistAppIdToEnv` to only swallow `ENOENT`; other I/O errors now propagate correctly.
- 3ea24ed: Fixed the flood of ws messages by stop forwarding client-origin `RowBatchStateChanged` acknowledgements to other subscribers. This keeps per-client row-batch durability bookkeeping local to the server/client pair and avoids leaking `BatchSettlement` echoes to unrelated WebSocket clients.
- ff2eb8a: Preserve column defaults and counter merge strategies when loading typed-app schemas through the CLI schema loader, keeping the AST and wasm schema round-trip lossless for fields both representations support.
- acc7d89: Fix native WebSocket TLS handshakes failing on mobile (Expo/React Native) when the OS root certificate store is empty or unavailable, by falling back to bundled `webpki` roots only when no native roots are loaded.
- f0260e0: Prevent TokioScheduler task pileup under contention.

  `schedule_batched_tick` used to clear the debounce flag at the start of the spawned task, before acquiring the core lock. When the lock was held, every caller arriving during that window saw `scheduled=false` and spawned another task, piling up behind the same mutex. The flag is now cleared after the lock is acquired, immediately before `batched_tick` runs, capping the pending queue at one tick while preserving the lost-wakeup fix.

- bee22ff: `QuerySubscription` in the Svelte bindings now accepts a getter for both the query and the options, e.g. `new QuerySubscription(() => filter ? app.todos.where({ title: { contains: filter } }) : undefined)`. Reactive reads inside the getter are tracked, so the subscription re-runs when its dependencies change. The bare-value forms continue to work unchanged.
- 402d104: `jazzPlugin` and `jazzSvelteKit` now alias `jazz-wasm` to an absolute path resolved from `jazz-tools`'s own install location. This removes the need for Vite/SvelteKit consumers on pnpm to add `jazz-wasm` as a direct dependency just to work around pnpm's strict-isolation layout.
  - jazz-wasm@2.0.0-alpha.40
  - jazz-rn@2.0.0-alpha.40

## 2.0.0-alpha.39

### Patch Changes

- 94bd2b8: Update Jazz server URL in generated starter apps to https://v2.sync.jazz.tools/.
- 2a3545c: Stop replaying upstream-confirmed rows to the server on reconnect. The client's full-storage sync now skips rows whose `confirmed_tier` is already above the node's own tier, so a user-role client no longer re-pushes subscription-delivered rows it never authored. Previously these replays were rejected by row-level update policies (e.g. "Update denied by USING policy — cannot see old row") on every reconnect.
  - jazz-wasm@2.0.0-alpha.39
  - jazz-rn@2.0.0-alpha.39

## 2.0.0-alpha.38

### Patch Changes

- a4453e0: `jazzPlugin` and `jazzSvelteKit` now inject `worker.format: "es"` and `optimizeDeps.exclude: ["jazz-wasm"]` via a Vite `config` hook. Consumers no longer need to set these manually in their `vite.config.ts`.
  - jazz-wasm@2.0.0-alpha.38
  - jazz-rn@2.0.0-alpha.38

## 2.0.0-alpha.37

### Patch Changes

- c825970: Re-apply stored Rejected batch settlements on runtime startup so that a crash between persisting a rejection and deleting its visible row no longer causes the lingering row to flash into queries on reload before being retracted.
- a4b83ea: `jazz-tools deploy` now warns about tables that have no explicit permission policy, matching the behaviour of `jazz-tools validate`.
- f8981c6: Fix `jazz-tools deploy` so apps without a `permissions.ts` file still publish their structural schema. The CLI now skips the permissions publish step instead of failing when no current permissions are defined.
- 751eff9: Fall back to ephemeral in-memory storage when IndexedDB is blocked by a SecurityError (Firefox private browsing, Safari private mode). Jazz now initialises successfully without persistence instead of failing to load entirely.
- 961361c: Treat reconnect row-history replay as idempotent only when the incoming row exactly matches the stored history member. This avoids spuriously reclassifying replayed inserts as updates on insert-only tables while still allowing same-batch corrections to propagate their final payload.
- 0fc5388: Add `jazz-tools schema hash` command to print the short hash of the current `schema.ts` without hitting the server or writing a local snapshot.
- efa67bf: Admin-secret clients now bypass local row-policy enforcement so writes still reach the sync server, where permissions are actually checked.
- fd3bd95: `Transaction.commit()` now returns a write handle, which allows waiting for ack from a given durability tier
  - jazz-wasm@2.0.0-alpha.37
  - jazz-rn@2.0.0-alpha.37

## 2.0.0-alpha.36

### Patch Changes

- Cache runtime schema lookups across query paths and surface unhandled rejected mutations through targeted batch-id queues instead of rescanning every retained local batch record. This also brings the React Native runtime onto the same rejected-batch helper surface as WASM and N-API.
- 8bb9fbc: Allow caller-supplied row ids to use any valid UUID and rely on explicit row metadata for created-at semantics.
- 3578b10: Stop persisting and rehydrating a bogus empty schema on dynamic-schema servers.

  `SchemaManager::new_server` leaves the context uninitialized with a sentinel hash. Runtime construction then called `ensure_current_schema_persisted`, writing a placeholder `catalogue_schema` row whose content hashed to the empty-schema digest. On rehydrate that hash surfaced as an "unreachable schema hash" in every connection diagnostics call. The persist path now no-ops while uninitialized, and `process_catalogue_update` ignores empty schemas for forward-compatibility with sqlite files written by the pre-fix server.

- 34e9ca4: Add a browser `window.__jazz.clearStorage()` helper for framework clients, and move the FAQ to a top-level docs page with updated storage-reset guidance.
- Updated dependencies
- Updated dependencies [8bb9fbc]
  - jazz-wasm@2.0.0-alpha.36
  - jazz-rn@2.0.0-alpha.36

## 2.0.0-alpha.35

### Minor Changes

- 9067b0c: Add static external JWT verification alongside JWKS-based verification in `jazz-tools`.

  The Rust server CLI now accepts `--jwt-public-key` / `JAZZ_JWT_PUBLIC_KEY`, and the TypeScript backend `createJazzContext(...)` path now accepts `jwtPublicKey`. Both server entrypoints reject configs that set both `jwksUrl` and the new static-key option at the same time.

### Patch Changes

- 4d67804: Promote `authMode` to a first-class typed field, add anonymous auth, and overhaul the React provider.
  - **`Session.authMode`** is now `"external" | "local-first" | "anonymous"`, derived from the JWT `iss` claim instead of an opaque string in `claims`. The permissions DSL exposes `session.authMode` and supports `session.where({ authMode })`.
  - **Anonymous auth**: when `DbConfig` has neither `secret` nor `jwtToken`, the client mints an ephemeral token. Anonymous sessions can read but are structurally denied writes (checked before policy evaluation); failures surface as `AnonymousWriteDeniedError` on the client.
  - **`DbConfig` flattened**: `auth: { localFirstSecret }` → `secret`.
  - **`AuthState` flattened**: `{ authMode, session, error? }` — no more `status` / `transport` union.
  - **React provider**: `JazzProvider` uses Suspense + `React.use()`; new `onJWTExpired` prop serializes refresh calls and replaces custom sync-wrapper components. New `useAuthState()` and `useLocalFirstAuth()` hooks. Context carries only `{ client }`.
  - **Identity module**: `mint_local_first_token` / `verify_local_first_identity_proof` → `mint_jazz_self_signed_token` / `verify_jazz_self_signed_proof`, taking an explicit issuer.

- 75756a6: Standardize BatchId JSON values on hex strings across Jazz write-context bindings.

  Batch write contexts now accept the TypeScript wire shape used by current clients, including lowercase `batch_mode` values and string `batch_id` values, and reject the old array-style BatchId JSON representation.

- e5a3189: Add schema-level per-column merge strategies to `jazz-tools`.

  Columns now default to MRCA-relative per-column LWW, and non-nullable integer columns can opt into `merge("counter")` to merge concurrent snapshots by summing their MRCA-relative deltas. Merge strategy is schema metadata, so different schema versions can resolve the same conflicting history differently without rewriting stored rows.

- 772ce14: Require a published permissions head before session-scoped writes can rely on backend authority. Persisted writes against enforcing backends without a current permissions head now reject explicitly with `permissions_head_missing`, and synced-query tests now publish permissions before expecting backend-visible rows or cross-schema authorization results. Session-scoped queries still withhold authoritative remote scope before a permissions head exists, but explicit query/subscription rejection is deferred for now.
- 947f362: Simplify external JWT identity: `session.user_id` is now the JWT `sub` claim verbatim. The `jazz_principal_id` claim, the `external_identities` server mapping, and the hashed `external:…` fallback are removed. External providers must emit the desired Jazz user id as `sub` directly (e.g. via `getSubject: ({ user }) => user.id`). Also fixes `authMode` resolution in the policy evaluator and preserves `AnonymousWriteDeniedError` through the runtime write path.
- caad318: Modify write APIs to return a `WriteHandle`, which allows callers to wait for a given durability tier to acknowledge the write or reject it. Also introduces a global `onMutationError` handler to receive errors that aren't explicitly handled with `WriteHandle.wait`.
- 45be93a: `jazz-tools` now routes its sync, schema, permissions, migration, and introspection requests under app-scoped server paths like `/apps/<appId>/...` instead of relying on a configurable `serverPathPrefix`. Server-backed CLI commands now take `<appId>` when resolving those endpoints.
- Updated dependencies [4d67804]
- Updated dependencies [75756a6]
- Updated dependencies [947f362]
- Updated dependencies [caad318]
  - jazz-wasm@2.0.0-alpha.35
  - jazz-rn@2.0.0-alpha.35

## 2.0.0-alpha.34

### Patch Changes

- 0585935: Fix IndexedDB B-tree page splitting for large index keys by choosing split points based on encoded page size instead of entry count. This prevents synced inserts with many near-threshold JSON index values from failing with leaf or internal split fit errors.
- 213288a: Bind qualified `where(...)` filters on hopped permission relations to the relation's actual joined scope so correlated `exists(...)` closures over gathered team grants evaluate correctly at runtime.
- 66dc47a: Direct write conflicts now resolve with MRCA-based per-column LWW for visible merge previews and merge-on-write rebases, including accepted transactional rows.

  Visible rows also persist compact winner provenance ordinals so tier-aware reads can reuse merged previews without re-walking row history when tiers have already converged.
  - jazz-wasm@2.0.0-alpha.34
  - jazz-rn@2.0.0-alpha.34

## 2.0.0-alpha.33

### Patch Changes

- jazz-wasm@2.0.0-alpha.33
- jazz-rn@2.0.0-alpha.33

## 2.0.0-alpha.32

### Patch Changes

- 2d10b2e: Include the failing index column in synced insert index-update error logs so IndexedDB-backed index failures are easier to diagnose.
  - jazz-wasm@2.0.0-alpha.32
  - jazz-rn@2.0.0-alpha.32

## 2.0.0-alpha.31

### Patch Changes

- ea68566: Isolate browser-local Jazz persistence by default across users and app scopes.

  `createDb()` now derives the default browser persistent namespace from both `appId` and the resolved authenticated principal when no explicit `dbName` is provided, preventing one user from reopening another user's IndexedDB-backed local cache. `BrowserAuthSecretStore` also now accepts scope hints like `appId`, `userId`, and `sessionId` so browser apps can avoid sharing one global local-first identity secret across unrelated sessions.

- 44b90c0: Fix misleading schema-mismatch recovery guidance during client/server handshakes.

  The transport handshake now sends the client's declared structural schema hash separately from the catalogue-state digest, so server-side connection diagnostics only suggest migrations for real schema hashes that the CLI can resolve.

- 50e46c0: Add HttpOnly cookie auth support to `jazz-tools` with a mirrored browser
  `cookieSession` for local permission evaluation. Servers can now accept JWT auth
  from a configured auth cookie, and cookie-backed websocket handshakes are
  restricted to same-origin requests.
- fd98d6e: Add coordinated browser logout and storage wipe support so follower tabs can trigger an IndexedDB reset through the elected leader, stale fallback namespaces are removed, and `db.logout({ wipeData: true })` clears browser state before the next session starts.
- 09e16b4: Support recursive gather seeds built from composed same-table relations, including hop-based and unioned permission closures.
- 2e8e918: Cap oversized secondary index keys to a 5 KiB budget so large text values still use the truncate-and-hash encoding without producing IndexedDB index entries that can overflow B-tree page splits.
- 05649ae: Add a new `deploy` CLI command to upload the current schema and permissions to the server. Replaces the existing `permissions push` command.
- 80a0360: Add `updatedAt` overrides to `insert`, `update`, and `upsert` mutation options in `jazz-tools`.

  The same override is available on the durable variants, so callers can stamp `$updatedAt` explicitly on a per-write basis without changing attribution or session scoping.

- 11921e6: Use static `new URL(...)` import for worker when no explicit runtime sources are configured, allowing bundlers (Turbopack, webpack, Vite) to detect and co-bundle the worker script and its WASM dependency automatically.

  Also passes a computed `fallbackWasmUrl` in the worker init message so non-bundled (static HTML) deployments still receive an explicit WASM path as a last resort if `wasmModule.default()` fails.

- Updated dependencies [09e16b4]
  - jazz-wasm@2.0.0-alpha.31
  - jazz-rn@2.0.0-alpha.31

## 2.0.0-alpha.30

### Patch Changes

- 848e94d: Replace HTTP `/sync` + SSE `/events` with a single Rust-owned WebSocket `/ws` transport, and wire JWT rotation and server-side auth rejection end-to-end across all bindings.

  **Transport rewrite**
  - New `TransportManager` in `jazz-tools` owns the WebSocket connection, framing (4-byte big-endian length + JSON), reconnect with exponential backoff, periodic heartbeat, and a `TransportControl` channel that observes `Shutdown` / `UpdateAuth` in every phase (connect, backoff, handshake, connected). Dropped `TransportHandle` triggers an implicit shutdown.
  - New `install_transport` helper on `RuntimeCore` centralises the boilerplate (create manager → seed catalogue state hash → register handle → spawn) so all four bindings converge on one code path.
  - `NativeWsStream` (tokio-tungstenite + rustls) and `WasmWsStream` (ws_stream_wasm) implement the shared `StreamAdapter` trait.

  **Auth refresh**
  - `JazzClient.updateAuthToken(jwt)` now pushes the refreshed credentials into the live transport via `runtime.updateAuth`, which routes through `TransportControl::UpdateAuth` and triggers a reconnect with the new auth. Previously the call only mutated local context.
  - `ConnectSyncRuntimeOptions.onAuthFailure` is now wired to `runtime.onAuthFailure` and fires whenever the server rejects the WS handshake with `Unauthorized`. NAPI exposes a `ThreadsafeFunction`-based callback; React Native exposes a UniFFI `callback_interface`; WASM keeps its existing `Function` callback.
  - The worker posts `auth-failed` back to the main thread when `runtime.updateAuth` throws, and supports `update-auth` / `disconnect-upstream` / `reconnect-upstream` messages from the bridge.

  **Bindings**
  - WASM, NAPI, and React Native all now expose `connect`, `disconnect`, `update_auth`, `on_auth_failure`.
  - React Native: `JazzRnRuntimeAdapter` forwards `updateAuth` and `onAuthFailure` to the UniFFI binding (previously missing — auth refresh was a silent no-op on RN).
  - `JazzClient.updateAuthToken` carries `admin_secret` and `backend_secret` forward from context (previously the serialised payload only included `jwt_token`, silently erasing privileged credentials on every refresh).

  **Breaking changes**
  - `POST /sync` and `GET /events` HTTP routes are deleted; external callers receive 404. Use the WebSocket `/ws` route via `runtime.connect(url, authJson)`.
  - `RuntimeCore<S, Sch, Sy>` is now `RuntimeCore<S, Sch>` — the `SyncSender` generic parameter has been removed.
  - `NapiSyncSender` and `RnSyncSender` are removed; bindings use `runtime.connect` instead.
  - `TokioRuntime::new` no longer takes the trailing `SyncSender` argument.
  - Cargo features `transport` and `transport-http` are removed; transport types are default-on, and `transport-websocket` enables the WS implementation.

  **Tests**
  - Inline `TransportManager` tests cover shutdown and `update_auth` in every phase (connect / backoff / handshake / connected).
  - Re-enabled two previously-`#[ignore]`d sync-reliability tests after fixing a debounce-flag race in `TokioScheduler::schedule_batched_tick`.
  - Integration tests migrated from `/events` to `/ws`.
  - New TS coverage: `client.test.ts` (onAuthFailure wiring + secret preservation), `napi.auth-failure.test.ts` (E2E against real NAPI + server), `db.transport.test.ts`, `url.test.ts`, `db.auth-refresh.worker.test.ts` (browser worker round-trip), RN adapter tests for `updateAuth` / `onAuthFailure`.

- e346057: Fix React Native cold-start on offline and unblock initial subscriptions when the transport can't reach the server.
  - `jazz-rn` now regenerates its UniFFI bindings for the `insert` / `insert_with_session` signatures introduced with the caller-supplied UUIDv7 APIs, so the native library and JS adapter agree at startup and Jazz initializes in the app.
  - `jazz-rn` now calls `rehydrate_schema_manager_from_catalogue` after opening SQLite, matching the WASM runtime, so offline cold-starts can decode previously-persisted rows against their original schema/permissions history.
  - `jazz-tools` bounds the "hold remote query frontier while transport connects" wait so a never-completing transport no longer stalls first subscription delivery forever. Pending servers now clear on a new `TransportInbound::ConnectFailed` event (fired from the connect/handshake error paths in both tokio and wasm run loops), with a 2s safety-net timeout for hung connects. The frontier hold also re-evaluates live at settle time so offline or hung first-connect cases release immediately once pending clears.

  No public-API break. RowPolicyMode selection, persisted-row wire format, and transport handshake semantics are unchanged.

- b8581ad: The standalone inspector now shows each table's currently published sync-server permissions alongside its stored schema, making it easier to verify the rules your server is actively enforcing.
- Updated dependencies [5c80e4d]
- Updated dependencies [848e94d]
- Updated dependencies [e346057]
  - jazz-wasm@2.0.0-alpha.30
  - jazz-rn@2.0.0-alpha.30

## 2.0.0-alpha.29

### Patch Changes

- 58ace62: Add external UUIDv7 create APIs and id-based upsert APIs across the Rust and TypeScript client surfaces.
- Updated dependencies [58ace62]
  - jazz-wasm@2.0.0-alpha.29
  - jazz-rn@2.0.0-alpha.29

## 2.0.0-alpha.28

### Minor Changes

- f6d18f8: Add BIP39 recovery phrase for local-first identity, exposed at the new `jazz-tools/passphrase` subpath. `RecoveryPhrase.fromSecret` / `RecoveryPhrase.toSecret` encode and decode the 32-byte local-first auth secret as a 24-word English mnemonic, with structured `RecoveryPhraseError` codes and forgiving whitespace/case normalization. Also fixes a latent cache bug in `BrowserAuthSecretStore` and `ExpoAuthSecretStore` where `saveSecret` did not invalidate `cachedPromise`, so a restore after `getOrCreateSecret` would silently keep the pre-restore secret.

### Patch Changes

- 6b2ceff: Reduce migration workflow churn for schema changes that do not require row transforms.

  `jazz-tools migrations create` and `jazz-tools migrations push` now treat default-only and column-order-only schema hash changes as compatible transitions that do not need a reviewed migration file, while still requiring reviewed migrations for incompatible changes like nullability or reference updates. The CLI also now accepts reviewed migration modules that load through CommonJS-style nested `default` exports.

- 6afc27e: Fix row-level policies that reference a row's own `id`, including claim checks like `id IN @session.claims.editable_doc_ids`, so write permissions evaluate against the row `ObjectId` even when the table has no explicit `id` column.
- 9b45ec5: Adopt the new row-permission strategy across client and server runtimes. Local clients that only have a structural schema stay permissive for offline reads and writes, while runtimes with current permissions and sync servers enforce deny-by-default row access for session-scoped reads, inserts, updates, and deletes.
- 234b138: Added `jazzSvelteKit()` Vite plugin (`jazz-tools/dev/sveltekit`) for SvelteKit and Vite+Svelte projects. Starts an embedded Jazz dev server, publishes and watches the schema, and injects `PUBLIC_JAZZ_APP_ID`/`PUBLIC_JAZZ_SERVER_URL` into the Vite env. Supports three modes: embedded local server (default), connect to an explicit URL via `server: "https://…"`, or connect to a server already described in `PUBLIC_JAZZ_SERVER_URL`. Defaults `schemaDir` to `src/lib/` to match SvelteKit conventions.
- e752ae2: Remove demo auth, anonymous auth, and synthetic users. The only valid auth modes are now local-first (Ed25519 JWT) and external (JWKS JWT). Add Expo support for local-first auth secret generation via expo-crypto.
- 4792880: Verify bearer JWTs inside backend `createJazzContext(...).forRequest()` / `withAttributionForRequest()`, add backend `jwksUrl` and `allowSelfSigned` config, and share JWT-to-session mapping with the runtime session helpers. These request-scoped backend helpers are now async so callers can await self-signed or JWKS-backed verification.
- Updated dependencies [9b45ec5]
  - jazz-wasm@2.0.0-alpha.28
  - jazz-rn@2.0.0-alpha.28

## 2.0.0-alpha.27

### Patch Changes

- d872a4d: `allowedTo` now accepts bare relation names (e.g. `"project"`) in addition to full FK column names (`"projectId"`).
- cfaed19: Fix enum literals in nested policies

  Nested relation-backed permission filters now serialize enum literals as tagged runtime values instead of raw strings, so publishing permissions and loading them into `createJazzContext(...)` works for cases like `grant_role: "viewer"`.

- 1fb1395: Add `From<T>` impls on `Value` for common types and a `row_input!` macro for ergonomic `HashMap<String, Value>` construction.
- 463098a: Ship the new unified row-history storage engine across Jazz runtimes.

  Relational rows, query visibility, and sync replay now go through the same storage-backed path instead of mixing durable state with older in-memory cache layers. In practice this makes local persistence and sync behavior more consistent across browser, Node, and native runtimes, especially around cold start, reconnect, and large local datasets.

- Updated dependencies [463098a]
  - jazz-wasm@2.0.0-alpha.27
  - jazz-rn@2.0.0-alpha.27

## 2.0.0-alpha.26

### Patch Changes

- 15ce77e: Fix large global query and subscription snapshots dropping rows by sequencing sync delivery and delaying `QuerySettled` tier unlocks until earlier sync updates have been applied.
- 5a2adfd: Fix `state_referenced_locally` compiler warnings in Svelte components by moving prop reads into reactive contexts.
- 8be5761: Add `AddTable`, `RemoveTable` and `RenameTable` migrations
- 75b30a9: feat: enhance inspector with inline editings, resizeable panels and a shiny new grid
- 75b30a9: Fix the inspector data grid freezing the browser tab when paging or sorting, and improve diagnostics around pending query transitions.
- 9968d2f: Fix `createPolicyTestApp(...)` so policy test helpers no longer hard-code Vitest's `expect`.

  Callers now pass the `expect` function explicitly, which keeps `jazz-tools/testing` policy assertions working when the test harness provides its own assertion context.

- 6bb5d9f: Add a `runtimeSources` client config API for explicit Wasm and worker bootstrap across browser and edge-style runtimes, including `baseUrl`, `wasmUrl`, `workerUrl`, `wasmSource`, and `wasmModule` overrides exported from the runtime and framework entrypoints.
- d302911: Allow `QuerySubscription` (Svelte) and `useAll` (Vue) to accept `undefined` queries, matching the React `useAll` behaviour. When `undefined` is passed, the subscription returns `undefined` without subscribing.
- 4d57125: Fix schema comparison in `permissions push` CLI command
- Updated dependencies [a1cb9d5]
  - jazz-rn@2.0.0-alpha.26
  - jazz-wasm@2.0.0-alpha.26

## 2.0.0-alpha.25

### Patch Changes

- 30df2b4: Fix browser worker reconnect after network loss when offline `local`-tier writes were queued locally.

  The worker now aborts its stale upstream events stream before scheduling reconnect after sync POST failures, which lets later writes promote normally once network access returns. This also adds browser regression coverage for the split-context reconnect case where one client stays online while another writes offline and reconnects.
  - jazz-wasm@2.0.0-alpha.25
  - jazz-rn@2.0.0-alpha.25

## 2.0.0-alpha.24

### Patch Changes

- 08f10b9: CLI schema resolution now accepts apps that keep `schema.ts` and `permissions.ts` in `src/` as well as the app root.

  The legacy `--schema-dir ./schema` shim is no longer supported. Point CLI commands at the app root instead, where Jazz will resolve `schema.ts` from either the root or `src/`.
  - jazz-wasm@2.0.0-alpha.24
  - jazz-rn@2.0.0-alpha.24

## 2.0.0-alpha.23

### Patch Changes

- d1d19a5: Allow development-mode clients to auto-publish the current structural schema from `schema.ts` without an admin secret, while keeping non-schema catalogue writes admin-only. Improve `jazz-tools --help` and the docs so the CLI and publishing workflow more clearly explain when schema auto-push is enough versus when to run `permissions push` or `migrations push`.
- a41135e: Self-hosted servers now clean up disconnected client state after a configurable TTL, while deferring cleanup for clients that still have unprocessed inbox entries.
- 8b16d59: Replace Fjall with RocksDB as the default persistent storage engine for server, Node.js client, and CLI.

  **BREAKING:** Server data stored with Fjall is not compatible — existing servers must start from a clean data directory.

- b5193ad: Add World Tour Vue 3 example app demonstrating schema, permissions, live queries, file handling, and co-located component data access.
  - jazz-wasm@2.0.0-alpha.23
  - jazz-rn@2.0.0-alpha.23

## 2.0.0-alpha.22

### Patch Changes

- dedab8f: Add authorship-based edit metadata for row writes across the runtime and bindings.

  Rows now expose `$createdBy`, `$createdAt`, `$updatedBy`, and `$updatedAt` magic columns in queries and permissions, and backend contexts can override stamped authorship with `withAttribution(...)`, `withAttributionForSession(...)`, and `withAttributionForRequest(...)`.

- 568aa27: Add reconcileArray for granular Svelte and Vue reactivity in onDelta callbacks
- 6aca383: Fix a sync-server permission bypass where replicated soft deletes could skip `DELETE` policy evaluation.

  User writes received as `ObjectUpdated` payloads now inspect delete metadata before the sync permission check is queued. Soft-delete commits are classified as `DELETE` operations instead of `UPDATE`, so replicated row deletions correctly use delete policies and are rejected when the client lacks delete access.

- 4d53497: Self-hosted server now supports JWKS key rotation without a restart. Keys are cached with a configurable TTL (5 minutes by default, override with `JAZZ_JWKS_CACHE_TTL_SECS`) and automatically refetched when a JWT arrives with an unknown key ID or a signature mismatch. A 10-second cooldown prevents forced refreshes from being abused as a DoS vector. If the JWKS endpoint goes down, the server continues validating against the stale cached keyset.
- fd7ecd0: Schema authoring no longer has a build/codegen step. Apps now define their schema directly in TypeScript with the namespaced API (`import { schema as s } from "jazz-tools"`), and `jazz-tools validate` is just an optional local preflight check.

  Current `permissions.ts` is now separate from the structural schema and migration lifecycle, instead of being versioned as part of schema identity.

  Runtime permission enforcement now follows the latest published permissions head independently of client schema hashes, with learned schemas, migration lenses, and permissions rehydrated from the local catalogue on restart.

- 3bd07c5: Improve React Native runtime error reporting by normalizing UniFFI bridge failures into standard `Error` objects with stable `name`, `message`, `cause`, and `tag` metadata.

  Thanks [Schniz](https://github.com/Schniz)!

- 195db76: Add rune-based Svelte test infrastructure with real $state/$effect verification
- 113a73d: `jazz-tools server` now logs a ready-to-open inspector URL on startup using `https://jazz2-inspector.vercel.app/` with `url`, `appId`, and `adminSecret` encoded in the hash fragment.
- Updated dependencies [dedab8f]
- Updated dependencies [fd7ecd0]
  - jazz-wasm@2.0.0-alpha.22
  - jazz-rn@2.0.0-alpha.22

## 2.0.0-alpha.21

### Patch Changes

- 52b737b: Fix server-side row insert permission evaluation
- 65adab0: Add utils to simplify testing permissions
- eb31a76: Fix mixed `select("*", "$canDelete")` projections so permission introspection columns can be combined with wildcard row selection, including nested include projections, and document the supported query shape.
- 51094d9: Fix catalogue sync so clients receive shared catalogue updates correctly, and skip resending the catalogue on reconnect when the client and server are already aligned.
- 695862b: Allow TypeScript `update(...)` and `updateDurable(...)` calls to clear nullable fields with `null`.

  Passing `undefined` still leaves a field unchanged, and required fields still reject `null`.

- 47a9aae: Align the Vue and Svelte bindings more closely with React: Vue `useAll` now accepts `QueryOptions` and re-exports `DurabilityTier`/`QueryOptions`, while Svelte query subscriptions now use the shared subscription orchestrator, surface async subscription errors, and export `createExtensionJazzClient` and `attachDevTools` for extension tooling.
- 62406d3: Use separate fields for foreign key columns and resolved references
- Updated dependencies [477c43c]
  - jazz-rn@2.0.0-alpha.21
  - jazz-wasm@2.0.0-alpha.21

## 2.0.0-alpha.20

### Patch Changes

- 9f4d4d9: Bound oversized index keys by keeping as much real value prefix as fits in the durable key and appending a length plus hash overflow trailer.

  This keeps large indexed string and JSON equality lookups working without exceeding storage key limits, while preserving prefix-based ordering instead of collapsing oversized values to a pure hash ordering. Large `array(ref(...))` values also continue to support exact array equality and per-member reference indexing.

- Updated dependencies [9f4d4d9]
  - jazz-wasm@2.0.0-alpha.20
  - jazz-rn@2.0.0-alpha.20

## 2.0.0-alpha.19

### Patch Changes

- f2c10a1: Simplify `jazz-tools/backend` to expose only the high-level `Db` and `createJazzContext` APIs. `JazzContext` no longer exposes a low-level `client()` escape hatch, and the backend entrypoint no longer re-exports low-level runtime client and transport internals.
- 4015614: Add `.requireIncludes()` option to query builders to avoid loading rows if any of their included references are missing
- ecb2db8: Add high-level `Db` helpers for chunked browser file storage:
  `createFileFromBlob(...)`, `createFileFromStream(...)`, `loadFileAsBlob(...)`,
  and `loadFileAsStream(...)`.

  Document the conventional `files` / `file_parts` schema, permission setup, and
  blob/stream usage on the new Files & Blobs docs page.
  - jazz-wasm@2.0.0-alpha.19
  - jazz-rn@2.0.0-alpha.19

## 2.0.0-alpha.18

### Patch Changes

- ca2b0b0: Fix generated `schema/app.ts` query builder class fields for Expo compatibility by replacing `declare readonly` phantom fields with `readonly ...!:`.

  Expo's Babel pipeline rejects `declare` class fields without Flow-specific options, causing generated schemas to fail compilation in React Native apps. This change keeps the same type inference intent and does not change runtime behavior.

- 33bc53f: Fail indexed writes cleanly when an indexed value would exceed the storage key limit instead of panicking in native storage.

  Oversized indexed inserts and updates now return a normal mutation error to JS callers, and local updates can recover rows that were previously left in a partial index state by older panic-driven failures.

- d9261b7: Move Jazz client creation into the default React and React Native `JazzProvider` so Strict Mode remounts do not trigger extra startup delays, while still exposing `JazzClientProvider` for apps that need to supply their own client instance.

  Existing IndexedDB stores created by older builds are not checksum-compatible with this change and will need to be recreated after upgrading.

- Updated dependencies [33bc53f]
- Updated dependencies [83f4f5d]
  - jazz-wasm@2.0.0-alpha.18
  - jazz-rn@2.0.0-alpha.18

## 2.0.0-alpha.17

### Patch Changes

- 9002dde: Fix `jazz build` not regenerating `app.ts` on subsequent builds.

  The bin entry point was treating the TypeScript schema build as a one-time bootstrap step, skipping it whenever `current.sql` already existed. Removed the guard so `app.ts` and `current.sql` are always regenerated when `current.ts` is present.

- 6672f98: Remove local write-time foreign-key existence checks so inserts and updates no longer fail just because a referenced row has not been synced into the active query set yet.
- bb10f1c: Add a shared `jazz-tools/expo/polyfills` entrypoint for Expo apps and ensure published `jazz-rn` packages include the generated C++ bindings required for native builds.
  - jazz-wasm@2.0.0-alpha.17

## 2.0.0-alpha.16

### Patch Changes

- f81ecab: Fix backend N-API timestamp writes when `Timestamp` values arrive from TypeScript as JS numbers.

  `createJazzContext(...)` and other backend N-API mutation paths now accept integral epoch-millisecond timestamp payloads produced by the TS value converter, instead of rejecting modern dates as floating-point values during Rust deserialization.

- 30d2f08: Batch server-bound `/sync` payloads created in the same microtask into a single ordered request.
  - jazz-wasm@2.0.0-alpha.16

## 2.0.0-alpha.15

### Patch Changes

- 5684a18: Normalize schema manager table columns before hashing sorting by name.

  This makes logically equivalent schemas produce the same schema hash even when their column declarations are ordered differently.

- 6664ee5: Use the derived local anonymous/demo session for `JazzClient` query and subscription permission checks when no JWT is configured.
- 8877b8b: Fix runtime schema-order compatibility after sorted table columns.

  `Db` mutations and query transforms now tolerate runtime schemas returned as `Map`s, and low-level `JazzClient` create/query/subscribe APIs preserve the declared schema column order expected by generated bindings and app code.

- ac3a73e: Fix Rust schema-order compatibility when runtime table columns are sorted differently from the declared app schema, including `JazzClient` create/query flows and `SchemaManager` inserts.
- f9812d7: Fix lens SQL parsing for `TIMESTAMP` defaults so numeric defaults like `DEFAULT 0` are coerced to timestamp values instead of integers.

  This resolves type mismatches when applying migrations that add timestamp columns with numeric defaults, and adds regression coverage for `TIMESTAMP DEFAULT 0`.

- 4871b02: Switch the native persistent storage engine from SurrealKV to Fjall for the CLI, NAPI bindings, and React Native bindings.

  Native local data now lives in Fjall-backed stores and uses `.fjall` database paths by default.

- 4fff7e9: Improve type inference for `include` and `select` in TS queries
- e32e6a9: Fix backend N-API sync regression where outbound messages were dropped before they reached the server.

  `createJazzContext(...).asBackend()` now accepts the real nested N-API sync callback shape used by published alpha builds, so backend query subscriptions and other upstream sync traffic can leave the local runtime again.

- 971f8cf: Add `$canRead`, `$canEdit`, and `$canDelete` permission introspection magic columns to queries, and reserve the `$` column prefix for system magic fields.
- bb39e15: Modify inserts to return the inserted row instead of just the id
- 8571fdb: Make query optional in `useAll` to support conditionally running queries when inputs are missing
- 9accce0: `QuerySubscription` in the Svelte bindings now accepts an options object as its second argument (e.g. `{ tier: 'edge' }`), matching the React `useAll` API. The previous bare-string form is removed.
- 78e074f: Split the local-first insert APIs in `jazz-tools`.
  - `db.insert(...)` now applies the write immediately and returns the inserted row synchronously.
  - `db.insertDurable(...)` waits for the requested durability tier before resolving.

- 4fd041c: Split the local-first update/delete APIs in `jazz-tools`.
  - `db.update(...)` and `db.delete(...)` now apply immediately and return `void`.
  - `db.updateDurable(...)` and `db.deleteDurable(...)` wait for the requested durability tier before resolving.
  - `db.deleteFrom(...)` has been renamed to `db.delete(...)`.

- Add Vue bindings and a `jazz-tools/vue` entrypoint, with matching docs and example coverage.
- Updated dependencies [bb39e15]
  - jazz-wasm@2.0.0-alpha.15

## 2.0.0-alpha.14

### Patch Changes

- ad29f43: fix query sync provenance for paginated, nested subquery, and recursive subscriptions
- a4da52d: Wait for the initial server event stream handshake before returning from `JazzClient::connect`, preventing `EdgeServer` settled queries from racing the connection after server restart.
- 78092d3: Add support for `EXISTS (SELECT FROM <table> WHERE <expr>)` in SQL policy expressions.
- 78092d3: Fix `@session.__jazz_outer_row.id` not resolving inside EXISTS subquery policies. Previously the outer row's UUID was silently treated as an unresolvable column, causing all EXISTS policy checks to evaluate to false on the server.
- dc25263: Fix: sync server now falls back to the server-established session when a `QuerySubscription` payload omits one.

  Demo and anonymous auth clients sent `session: None` in subscription payloads, causing all their queries to return empty results after the payload-session change in #147. The server now prefers the session it validated from auth headers during the SSE handshake, falling back to the payload only for fully unauthenticated clients. Payload sessions that differ from the server-established session are ignored and a warning is logged.

- 2943587: Fix a race condition in `subscribe_internal` where the callback could be called before it was registered.
- a952d98: Fix missing `id` fields on rows returned from included array subqueries, including nested relation results.
- ec0ff2d: Add a built-in MCP server (`npx jazz-tools mcp`) that exposes Jazz documentation as tools for AI assistants. Supports full-text search via SQLite FTS5 (Node 22.13+) with a plain-text fallback for older runtimes.
- 2f5ccba: Add an in-memory storage driver across the Jazz JS, WASM, NAPI, and React Native runtimes.

  Backend contexts can now opt into memory-backed runtimes without local persistence, and runtime driver-mode coverage was expanded to exercise the new in-memory path.

- 49307fa: Quote keyword and non-bare identifiers when emitting frozen schema and lens SQL from Rust so round-tripping generated SQL continues to parse.
- Updated dependencies [2f5ccba]
  - jazz-wasm@2.0.0-alpha.14

## 2.0.0-alpha.13

### Patch Changes

- ff4ccb3: Support quoted SQL identifiers in `jazz-tools` schema parsing/generation, including reserved keyword column names like `"table"`.
  - jazz-wasm@2.0.0-alpha.13

## 2.0.0-alpha.12

### Patch Changes

- 8bcde79: Harden runtime sync outbox handling across WASM/RN and NAPI callback contracts by typing both callback shapes, routing both through a shared normalizer, and adding conformance tests that assert identical `/sync` behavior.
  - jazz-wasm@2.0.0-alpha.12

## 2.0.0-alpha.11

### Patch Changes

- 969a139: Overhauled durability APIs to use a single `DurabilityTier` model across reads and writes.
  - Reads now take `{ tier, localUpdates }`, where `localUpdates` defaults to `"immediate"` so local writes are reflected right away even when waiting for a more remote durability tier.
  - Writes now use the base methods with optional `{ tier }` and environment-aware defaults (`"worker"` for clients, `"edge"` for backend contexts).
  - Renamed the top tier from `"core"` to `"global"` for clearer semantics.
  - Added multi-tier node identity support so single-node deployments (like CLI and cloud-server today) can acknowledge both `"edge"` and `"global"`.

- 98ba0f9: Fixed array subquery incremental updates so parent row fields stay correct. Previously, when related rows changed after subscribing, update payloads could return corrupted parent values (for example, garbled `id` or `name`).
- 48053ac: fix(codegen): generate DROP COLUMN statements for all affected tables in multi-table migrations
- debd2c3: Add `asBackend()` for server-side Jazz clients using backend-secret auth, and enforce backend-role limits so backend sync can write row data but cannot write schema/permissions catalogue entries.
- a955504: Allow backend `JazzClient` and `SessionClient` query/subscribe calls to consume generated query builders directly. Query-builder payloads with `_schema` are now translated automatically to runtime query JSON (`relation_ir`), so backend code can call `context.forRequest(...).query(app.todos.where(...))` without manual `translateQuery(...)`.
  - jazz-wasm@2.0.0-alpha.11

## 2.0.0-alpha.10

### Patch Changes

- b058893: fix `jazz-tools build` bootstrap behavior by routing through the TypeScript schema CLI when `schema/current.ts` exists and `schema/current.sql` is missing
- ddf7756: Tighten generated query helper and include types for stronger inference and stricter contracts.

  This preserves include-aware returned row types by keeping `QueryBuilder<...WithIncludes<I>>` / `_rowType` aligned with selected includes, narrows generated `*Include` relation flags to `true` (instead of `boolean`), tightens `gather(...)` step callback typing, avoids optional-include selector collapse to `never` in nested array includes, and removes unnecessary `unknown` casts in generated include helpers.
  - jazz-wasm@2.0.0-alpha.10

## 2.0.0-alpha.9

### Patch Changes

- eef9942: Fix WebAssembly fetch behavior in Next.js runtimes.
  - jazz-wasm@2.0.0-alpha.9

## 2.0.0-alpha.8

### Patch Changes

- 401db01: fix cold load of object history
- d1f17a9: fix: ensure query subgraphs share branch and schema context of parent graph
- 4775a79: Add a high-level server-side `createJazzContext` API in `jazz-tools/backend` with lazy runtime setup from generated app DSL objects, plus request/session-scoped helpers (`forRequest`, `forSession`) and lifecycle helpers (`flush`, `shutdown`).
  - jazz-wasm@2.0.0-alpha.8

## 2.0.0-alpha.7

### Patch Changes

- Add Expo support.
- 6b19ea3: Add support for JSON columns.
- 47dbdba: Added Svelte support.
  - jazz-wasm@2.0.0-alpha.7
