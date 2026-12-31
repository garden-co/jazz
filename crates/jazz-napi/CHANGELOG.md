# jazz-napi

## 2.0.0-beta.13

## 2.0.0-beta.12

### Patch Changes

- ffb7004: A live query now keeps all of a session's own rows when another session of the same account is open with different claims. Before, rows the session had just written could be missing from its live query, and from later reads of the same query.
- 3e1f430: One-shot reads from a session with claims now resume from where the client last settled, as subscriptions already do, instead of the server sending every row again. Every server session carries claims (an empty set when `authenticate` returns none), so before this change no one-shot read resumed, and an app's reopen re-downloaded rows it already held, such as each encrypted space's root row read by the background key pass. A read still resumes only when the session's bundle and claims are the same as when the client last settled; under other claims it opens fresh.

  After upgrading the server, each client re-downloads its data once on its next sync, as a fresh client would. Later syncs resume as before.

- 5fb1d57: Reads in a serializable transaction after its first one now resume from where the client last settled, instead of the server sending every row again. Before this change only a transaction's first read resumed: the reads after it run at the transaction's snapshot, and those always opened fresh, so a reopen re-downloaded rows the client already held, such as the account rows each encrypted space's background key pass reads. A read at a snapshot resumes only from where an earlier read at a snapshot settled, at or before its own snapshot, under the same identity, bundle and claims, and only while nothing its access depends on has changed since; otherwise it opens fresh.

## 2.0.0-beta.11

### Minor Changes

- d2f8181: A closed database now reports `error.code === "closed"` (was `storage`, or `GenericFailure` from napi). This covers a call made after `close()`/`shutdown()`, a write refused by a closing database ("database is closing or closed"), and a wait the close ended, such as a pending `wait({ tier: "global" })` ("database is closed"). The TypeScript runtime's own "runtime is closed" errors, a closed backend client and a closed `createJazz` handle carry the same code, so callers can tell "ended by close, write kept" apart from a real storage failure. Thin clients also see it: a request a closing server refuses now answers `"closed"` (was `"storage"`). On React Native, a call into a closed foreground runtime, or into the native runtime after its teardown, throws with `code: "closed"` too (it had no code). Messages are unchanged apart from the code name in a native error's prefix (`Closed: …`). Rust: `ErrorCode::Closed` (`"closed"`); the sync wire still carries it as `storage`, so peers that predate it are unaffected.
- ffa0456: Encrypted text merges are on. The `e2ee-text-merge` gate is gone: no flag or build feature is needed. The `e2ee-text-merge` cargo feature is kept as a no-op, so builds that name it still compile. This replaces the earlier notes that said encrypted text merges were behind the `e2ee-text-merge` gate, off by default.

  What it does: a `text`, `markdown` or `html` merge strategy now works on an encrypted `string` column. Concurrent edits, offline ones included, merge on your users' devices as they would on a plain text column, and the server never sees the text. A device saves the merged value so others read it without merging again. A cell whose merge isn't known yet reads as `merge-pending`. `editedFrom` edits the merged value. Devices report `merge-fallback`, `merge-mismatch`, `merge-resolution-refused` and `merge-resolution-unreadable`, and `mergeResolutionMetrics` shows how saving merges is going. Every build advertises `FEATURE_ENCRYPTED_TEXT_MERGE`, still negotiated per link.

  Roll an encrypted text column out in order:

  1. Upgrade your servers and relays: a client of an app with an encrypted text column refuses to connect to one that doesn't support encrypted text.
  2. Release your app's clients on this version.
  3. Deploy the column once clients on an older Jazz are gone (mobile users may not update for a while). From then on, an older client can't open the app at all, since it can't read the schema. This can't be undone: the app keeps the `__e2ee_merge_resolutions` system table the column adds, even if you drop the column.

  See the [Encrypted text](https://jazz.tools/docs/e2ee/text) docs.

### Patch Changes

- e73ce77: A Node or Bun process no longer aborts at exit (SIGABRT, exit code 134) when a write wait such as `insert(...).wait({ tier: "global" })` is still pending as its database closes. Closing a database now ends the waits still pending on it: such a wait (in practice a `global` one the server hasn't accepted yet) rejects with the native error "database is closed" (code `storage`) instead of never settling, and the closed database is released at once instead of at thread exit. Code that catches the TS adapter's "Wait for transaction failed: native runtime is closed" for a wait made before close sees this error instead. Writes that were made are kept and sync on the next open. Dropping a database during thread teardown no longer touches already-destroyed thread-local state either.

## 2.0.0-beta.10

## 2.0.0-beta.9

## 2.0.0-beta.8

### Patch Changes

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

## 2.0.0-beta.7

### Patch Changes

- 3e2fc93: Native clients and the server now use reqwest 0.13. They trust the same certificate authorities as before: native clients trust the operating system's roots that parse beside the webpki roots, and still open when the OS store is empty, missing or holds nothing usable; the server trusts the webpki roots. A Rust program that also depends on a crate turning on reqwest 0.12's native-roots feature (such as rivetkit) no longer changes which roots Jazz's clients trust or makes them fail to build.

## 2.0.0-beta.6

### Patch Changes

- 131e72e: **Breaking:** the experimental `jazz-tools/e2ee`, `jazz-tools/e2ee/browser` and `jazz-tools/e2ee/native` crypto entry points are removed ahead of end-to-end encryption's Rust implementation, which every binding will share. They were published in jazz-tools 2.0.0-alpha.60 through alpha.66 but never documented or supported. `jazz-napi` drops the libsodium functions behind them (`e2eeSodium*`, `E2eeSodiumStream`) and its `libsodium-sys-stable` dependency, and `libsodium` and `libsodium-wrappers` are no longer development dependencies of jazz-tools.

## 2.0.0-beta.5

## 2.0.0-beta.4

### Patch Changes

- a898ebb: A Vercel Function using `jazz-tools/backend` fits Vercel's 250 MB limit again: `jazz-napi` no longer bundles every platform's binary; npm installs only yours. If it's missing (optional dependencies omitted, or `node_modules` created on another platform), the error names the `@garden-co/jazz-napi-<platform>` package to install.

## 2.0.0-beta.3

## 2.0.0-beta.2

## 2.0.0-beta.1

## 2.0.0-beta.0

## 2.0.0-alpha.70

### Patch Changes

- f393bab: Add `db.getPendingUploadRows(table)` and `db.onPendingUploadRowsChange(table, listener)`: the ids of a table's rows with a write the server has neither accepted nor refused yet, so an app can show "not sent yet" beside a row. In Node and React Native this includes writes recovered from local storage after a restart. `null` means the runtime cannot tell (no client yet, or a native build without the report), never "none pending".

## 2.0.0-alpha.69

## 2.0.0-alpha.68

### Patch Changes

- 47af91a: Mergeable transaction reads now fetch as reads outside a transaction do.
  A cold foreground loads them from its durable local relay, even while its
  server is offline, and a Remote read waits for the server, on any client.
  Branch-view reads fetch too, including over a frozen base the foreground has
  not synced yet. Preserve staged writes, cancellation and mergeable conflict
  semantics instead of returning an empty foreground cache. Inside a
  transaction, a Remote read still shows other writers' unsettled rows, as a
  serializable read does. These reads now go through the same synced query-shape
  check as reads outside a transaction, so a shape the relay cannot answer is
  refused there too.
- a58dd33: `jazz.revokeUser` now ends a user's sessions on every backend instance, not only on the one that runs it. On serverless hosts (Vercel and the like) the sign-out handler usually runs on a different instance from the user's sockets and HTTP streams. The revocation is now recorded at the core, which closes the user's live sessions on any instance, idle ones included. It also refuses sessions that any instance admits later on an `authenticate` answer from before the call, such as a sign-in still in flight or an HTTP stream's reused answer. A sign-in that starts after the call works as before. `revokeUser` still resolves with the number of sessions it ended on the calling instance.

  **Upgrade the core before backends to get cross-instance revocation.** A newer backend in front of an older core warns once and ends only its own instance's sessions, as before. An older backend in front of a newer core is unaffected.
  - **Rollback:** an older core opens the same store. The revocation marks live in a new table (`_jazz_host_account_session_revocations`) that an older core never reads. After a rollback, recorded revocations stop applying, and sessions on other instances end at their `expiresAt` again.
  - **Clients:** no client changes. The backend ends a revoked session with the same refused close it already sends for `revokeUser`, so every client that handles that close today handles this one.

- 241df88: A `sqlite({ path })` store and a self-hosted server's data dir now keep their identity inside `jazz.sqlite`: the app id, the store's own id, and where its large values live. `jazz.sqlite` alone is now the whole store, so a copy or restore of it is the same store, for the same app, with the same chunks. The `app-id`, `store-id` and `blob-store` files stay beside it as copies each start rewrites, so an earlier release opened on the directory keeps the same identity; a copy that disagrees with `jazz.sqlite` is refused, not chosen. The Inspector's `inspect-token-secret` stays a file of its own (readable by its owner only) and never enters `jazz.sqlite`. To open a copy next to the original (a staging copy of a backup), run `npx jazz-tools store detach <path>` on the stopped copy: it gets its own store id and agent-token secret instead of claiming the original's chunks. **New refusal:** a store keeps the app it was first opened for, so a self-hosted server started with a different `--app-id` on an existing data dir now refuses to start instead of serving that data as another app; `npx jazz-tools store set-app-id <path> <app id>` changes it, and the error says so.

## 2.0.0-alpha.67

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

### Patch Changes

- d5c4896: `db.waitForSync()` now rejects when a write committed before the call was refused, even if the refusal arrived before the call and later writes were accepted. Before, it resolved in that case, because it only waited for the writes still pending when called (jazz#5728). Each refusal is reported once, and one that the write's own `wait({ tier: "global" })` already reported isn't reported again. A refusal goes only to its writer's wait: on a backend, a `forReqUser` or `forSession` Db's `waitForSync()` reports that user's refusals and the backend's own `db` reports its own (before, a backend Db's `waitForSync()` didn't wait at all). Graceful shutdown doesn't fail on a refusal that settled before it. The same fix applies to Rust's `jazz.wait_for_sync()`.

## 2.0.0-alpha.65

### Patch Changes

- c3ef03b: Server: a Backend or Admin websocket no longer busy-loops if the account registry stops, and an account websocket then closes with a retryable `NotReady` error.

## 2.0.0-alpha.64

## 2.0.0-alpha.63

## 2.0.0-alpha.62

### Patch Changes

- 7390fbf: **Breaking:** a core no longer has its own switch for local-first guests (device accounts). Which guests sync is decided only by the app's `createJazz` `authenticate` returning `acceptDeviceAccounts(request)`, and a core admits only the sockets its backend opens. Before, a core could refuse every guest while the app accepted them (`serveCore` and `jazz-tools server` with `NODE_ENV=production` did unless told otherwise), which left guests offline. Removed with it:
  - `jazz-tools server` no longer takes `--allow-local-first-auth`. It refuses to start with `JAZZ_ALLOW_LOCAL_FIRST_AUTH` set to a false value, since a core can no longer turn guests away itself; a true value is ignored.
  - `serveCore()`, `JazzCore.open()` and `JazzServer.start()` (jazz-napi) refuse an `allowLocalFirstAuth` option as unknown, and `startLocalJazzServer()` / `startTestJazz({ coreOptions })` no longer take it.
  - Rust: `AuthConfig` has no `allow_local_first_auth` field, `ServerBuilder::with_local_first_auth` and the test server's `without_local_first_auth` are gone.

  Jazz Cloud's per-app setting (`jazz-tools apps auth set --allow-local-first-auth`) is unchanged. A backend still says clearly when a core refuses guests (an older one, or a Cloud app with them off): linking answers `local_first_auth_disabled`, not that the user already has an account.

- 56b3e92: Update live results with a forward include when the included row changes through a nullable reference.
- 1324b9b: A writer now keeps the rows it inserts into a table it cannot read (a write-only insert), and the delete/restore commits after them, as a cold copy once the authority accepts them, including after a later refused edit. Previously the writer's replica dropped them on acceptance. A covering remote read still reconciles that copy away, and a live read of the table still evicts the row so its result keeps matching the authority's. A write that moves a row out of its writer's read scope still evicts the row, with or without a live read, as does another writer's version superseding it. A refused write refreshes the rows its writer may read and no longer evicts the ones it may not.
- d3225cd: Node runtimes now read all their subscriptions in one native call per pump instead of one call per subscription. With many live queries, the main thread spends far less time checking subscriptions that have nothing new. A subscription whose update fails to encode still fails alone, and now receives the events that came before the failure.
- 4d6f815: Keep a transaction's reads inside its lifetime. Reads run in the order they were started, see the writes staged before them, and share one serializable snapshot. Committing while a read started through the transaction is still pending now fails with a `not_observed` error and ends the transaction without publishing it, instead of publishing before the read answered. Await every transaction read before committing.

## 2.0.0-alpha.61

## 2.0.0-alpha.60

### Major Changes

- 79b143e: Rename exclusive transactions to serializable transactions. `db.exclusiveTransaction(...)` is now `db.serializableTransaction(...)`, `db.beginExclusiveTransaction()` is now `db.beginSerializableTransaction()`, the Effect `jazz.exclusiveTransaction` is now `jazz.serializableTransaction`, `ExclusiveWriteResult` and `ExclusiveWriteHandle` are now `SerializableWriteResult` and `SerializableWriteHandle`, and the transaction kind `"exclusive"` is now `"serializable"`. A conflict rejection now has the code `"serialization_conflict"` instead of `"exclusive_conflict"`. The error for reads that are not supported yet now says "is not supported in serializable transactions yet". In Rust, `Db::exclusive_tx` is now `Db::serializable_tx`, and `ExclusiveTx`, `ExclusiveTxOps` and `ExclusiveTxRef` are now `SerializableTx`, `SerializableTxOps` and `SerializableTxRef`. The core Rust names follow: `TxKind::Exclusive` is now `TxKind::Serializable`, `RejectionReason::ExclusiveConflict` is now `RejectionReason::SerializationConflict`, `node::Error::UnsupportedExclusiveRead` is now `node::Error::UnsupportedSerializableRead`, `open_exclusive*` and `commit_exclusive*` are now `open_serializable*` and `commit_serializable*`, `Snapshot::exclusive_base` is now `Snapshot::serializable_base`, and `ViewCompleteExclusiveCoverage` is now `ViewCompleteSerializableCoverage`. The raw `writeState` JSON from the napi, wasm and React Native bindings now spells the conflict fate `SerializationConflict` instead of `ExclusiveConflict`. Only the names changed: validation, conflicts, and stored and synced data are the same, and the old names have no alias.

### Patch Changes

- 7b4967f: A backend's own `jazz.db` no longer loses its link when the backend does a burst of synchronous work right after the link opens. Inserting 20,000 rows in a loop held the event loop for several seconds, so the link's handshake missed the server's 2 s deadline and the first read after the inserts failed with "websocket closed". The link from `jazz.db` to the server in the same process now has no handshake deadline; links from the network keep it.
- 77ff655: Clearer backend store docs and errors, from adopter feedback. `vercel()` now says first that it is meant for dev too (outside a deployment it runs `local`, by default `sqlite({ path: ".jazz/local" })`); `sqlite()` states its one-process lock (`<path>/jazz.lock`) and its refusal on serverless hosts; and `Jazz.next()` shows the catch-all route file. On Vercel the serverless refusal points to `vercel()`.
- 56c8214: A blob dir is claimed exclusively by one data dir (also on file systems without hard links), blob dir paths resolve symlinks, and `jazz-tools server` locks its data dir with the same lock embedded cores take.
- 0aec19c: Fix live combined aggregate subscriptions missing changes when the first aggregate value stays unchanged. Complete summaries now identify replacements without changing group occurrences or limiting large multi-output summaries.
- c04380b: **Breaking:** a sync server (core) admits only its app's backend. Browsers, React Native apps and other clients sync through the app's `createJazz` handler (`serverUrl: "/jazz"` or the backend's `/jazz` URL); a client that connects straight to a core is refused with "this core admits only its app's backend". Local-first guests keep working: the backend relays their proofs. Removed with it:
  - **Server JWT verification.** `jazz-tools server` no longer takes `--jwks-url`, `--jwt-public-key`, `--jwt-issuer`, `--jwt-audience`, `--auth-cookie-name` or `--trust-proxy`, and refuses to start while their `JAZZ_*` environment variables are set, naming them. `JazzServer.start()` (jazz-napi) rejects `jwksUrl`, `jwtIssuer` and `jwtAudience` (and any other unknown option) instead of ignoring them; `JazzCore.open()` no longer takes `jwtPublicKey` and the other JWT options. `startLocalJazzServer()` drops its `jwksUrl`, `jwtIssuer` and `jwtAudience` options. The `JAZZ_JWKS_CACHE_TTL_SECS` and `JAZZ_JWKS_MAX_STALE_SECS` variables are gone. Trusted workloads (`--trusted-workload-*`) still verify their OIDC tokens.
  - **Public account routes.** `/apps/:id/accounts/register`, `login`, `login-or-register` and `found-local-first` are gone. The backend vouches for its users at `/apps/:id/admin/accounts/*` with its backend secret (or admin secret), which `createJazz` does for you.
  - **Test helpers.** jazz-napi no longer exports `TestJwtIssuer`. `startTestJwtIssuer().jwtForUser()` is now async and its default claims are `{}` (it was `{ role: "user" }`); pass the claims a test needs.
  - **Cloud CLI.** `jazz-tools apps auth set` takes only `--allow-local-first-auth`; `--jwks-url`, `--jwt-issuer`, `--jwt-audience`, `--jwt-public-key` and `--jwt-public-key-file` are refused as not supported.

  ### Migrating
  - A web or React Native app: add `createJazz` to your backend with `remote({ url, appId, secret })` (your sync server, your app id and its admin secret), mount it at `/jazz`, and point the client's `serverUrl` there. Sign users in with your backend's own session (`authenticate`), as the client-signs-in-through-backend changeset describes.
  - A Rust or other native service that held a user JWT: it is the app's backend now. Give it the core's backend secret and state the user it acts for (`AppContext { backend_secret, backend_session: Some(Session::new("jazz:backend", user_id)), .. }`), after resolving that user's account at `/admin/accounts/login-or-register`. `examples/todo-server-rs` shows this.
  - Drop `--jwks-url` and the other JWT settings from your sync server's command line and environment; it fails to start while they are set.

- 085d18d: A Jazz core now serves only sessions pinned to a published permissions bundle. Every user session it governs is governed by the bundle the app's backend pinned it to, never by permissions activated on the core, so a core refuses a stated session without a bundle even before the app published one. `createJazz` already pins every session it opens, so apps on `createJazz` need no change. The refusal arrives as a terminal auth failure (`AuthFailed`, no retry) instead of a retryable internal error, and so does a session pinned to a bundle the core never published (a mistyped or foreign bundle id), so the client reports it instead of retrying forever.

  Rust: `AppContext` gains `bundle`, the hex id of the published bundle a `backend_session` is pinned to; the client sends it in its socket prelude. A Rust backend that acts for a user sets it to the bundle the app published. A permissions change reaches a session when it reconnects pinned to the new bundle.

  Fixed: a subscription pinned to a bundle kept that bundle's permissions only until the schema changed; it was then re-run under the core's own permissions.

- ab06af5: Add `$deletedAt` and `$deletedBy` as optional projection, filter, and sort columns after `.includeDeleted()`. They return the winning deletion's authored timestamp as a `Date` and author as a `RowAuthor`, or `null` for live and restored rows. History versions share the logical row's current deletion timestamp and author.

  Filters on `isNull`, `eq: null` and `ne: null` now become null checks for every column type before any type-specific handling. Author columns such as `$createdBy` previously threw on `eq: null`; they now match rows whose author is null.

  `$deletedAt` and `$deletedBy` are rejected in flat joins: `.includeDeleted()` widens only the root query, so joined sources have no deletion metadata.

  The query compiler now treats `$createdAt` and `$updatedAt` like other ordered scalar columns: a join on either can drive an indexed lookup, and an equality on either against a query parameter becomes a binding-route key instead of a residual predicate. Results are unchanged. Structured author columns stay predicates.

- a75a345: Deployments no longer activate permissions on the core. The `/admin/deploy` route is removed: `/admin/bundles` publishes a deployment's schemas, migrations and permissions as a bundle that sessions are pinned to, and makes nothing current. `deploy()` from `jazz-tools/dev` and `jazz-tools/testing` publishes the same way and returns the bundle's id as `bundle`. A new deployment's target no longer has to be reachable from an active schema; its history must still have a single root, so backends on sibling branches serve side by side.

  `GET /admin/bundles` lists every published bundle with its write schema and permissions, and `fetchPublishedBundles()` from `jazz-tools` reads it. The standalone Inspector shows the permissions of the latest bundle published for the schema it inspects.

  `createJazzClient()` from `jazz-tools/backend` takes `bundle`, the id `deploy()` returned. A backend that acts for its users without `createJazz` must pass it: an unpinned backend link can no longer act for a user, only as itself.

- 3441d34: Add `createJazz` to `jazz-tools/backend`: Jazz runs inside your backend's process with `sqlite({ path })` or `memory()` (or in front of a sync server elsewhere, such as Jazz Cloud, with `remote({ url, secret })`, the app's admin secret), serves sync and sign-in same-origin under `/jazz`, and applies the schema, migrations and permissions from code when it opens, with no separate server or deploy step. Mount it with `jazz.handle`, `jazz.next()` (WebSocket on Vercel through `@vercel/functions`) or `jazz.nodeHandler` plus `jazz.attach` (`ws`). Browsers connect with `serverUrl: "/jazz"` and `session.loginWithBackend()`: the backend's `authenticate` names the user on sign-in and on every sync connection, so the browser holds no Jazz credential, and `jazz.linkIdentity` links a guest's or second sign-in method's identity to an existing account. Browsers fall back to an HTTP stream when a `createJazz` host can't upgrade sockets (it answers the socket path with 426); stream sessions live in the process that opened them, so they need a single backend instance or sticky routing. Requests from another origin than the backend's own, or one in `allowedOrigins`, are refused.

  **Breaking for custom auth integrations:** `JazzSessionActions` now requires `loginWithBackend`. The `auth` prop and its `JazzAuth` descriptors are removed from every `JazzProvider` (and `createJazzApp`): your backend's `authenticate` decides who is signed in, and the app calls `reauthenticate()` after its own sign-in or sign-out.

- ff0d69b: Fix grouped aggregate results using opaque identities for default ordering and explicit-order ties. Reads and live subscriptions now use logical group keys before pagination, while preserving group occurrence identities and explicit sort directions.
- d09159b: Query and subscribe to previous row versions through `app.$history.table` in TypeScript or `history.tableName` in Rust.

  History queries support filtering, projection, ordering, pagination, and local-first and remote reads and subscriptions, fetching missing history from upstream when needed. Historical content is transformed through schema lenses to the requested schema.

  Each version exposes `$acceptedAt` as a JavaScript `Date` and `$transactionId` as a `TxId`, alongside the usual opt-in attribution columns (`$createdAt`, `$createdBy`, `$updatedAt`, `$updatedBy`). Server authorization follows access to the current row.

  **Upgrade note:** history is available for every table, with no opt-in. Anyone who can currently read a row in a branch can read all retained versions of that row in that branch, including versions written while they had no read access. Review your read policies before upgrading if earlier versions of a row may hold content its current readers should not see.

  History tables are read-only and require a bounded `id` constraint. They cannot be filtered by `$transactionId` or used on either side of `.include()`, `.hopTo()`, or `.gather()`. Only accepted content versions appear: pending writes and deletion-only events do not add history rows. Deleted rows' content history can be queried with `.includeDeleted()`. History is currently indexed only by row ID.

  **Breaking wire change:** `SupportingRow` now includes an `is_current` flag, allowing queries to combine a current table and its history without treating historical versions as current rows.

  **Breaking wire and binding change:** `ResultKey` moves to version 2. A v2 key starts with byte `2`. After its union-arm records it carries one transaction flag byte per source occurrence: first the root, then each joined source in order. A flag of `1` is followed by that source version's `tx_time` (u64, big-endian) and `tx_node` (16 bytes); a flag of `0` marks a current source. Version 1 keys are rejected. `OutputOccurrenceId` now serializes as its `ResultKey` bytes instead of the old postcard `(root, joined)` pair, and the typed-row result member variant is removed. These keys are not persisted.

- c5b21fb: `createJazz` names users `(jazz:backend, userId)` instead of `(jazz:app:<appId>, userId)`: a core admits only its own app's backend, so the issuer needs no app id. Pages that tell backend-signed-in accounts from local-first guests compare `account.identity.issuer` with `"jazz:backend"`. The alpha.59 import links returning users' old accounts to `(jazz:backend, sub)`, and keeps the alpha.59 app id in the new store's `app-id` file, so `sqlite({ path })` runs as that app, and its guests keep their accounts, without the app naming the id. A bucket or Blob store's default prefix is now `jazz/<store id>/`.
- 70f3002: Support `.includeDeleted()` in subscriptions for regular and history tables, with both local-first and remote reads. Subscriptions retain deleted rows' content, receive restoration updates, and fetch deleted content from upstream when needed. Server read permissions still apply.

  **Breaking wire change:** subscription registrations now carry `ReadViewSpec.include_deleted`. Include-deleted subscriptions have separate coverage keys; existing coverage keys and stored row/version formats are unchanged.

  Include-deleted subscriptions of regular tables accept the current source and snapshots (which transaction reads use), and reject branch views with a "not supported yet" error. Plain one-shot include-deleted reads still accept only the current source. History queries are unaffected.

  **Breaking Rust API change:** `ReadOpts.include_deleted` is removed. Rust callers now set the flag on the read view: `ReadOpts { read_view: ReadViewSpec { include_deleted: true, ..Default::default() }, ..Default::default() }`.

- 51433d4: `createJazz` is synchronous and opens nothing when called, so a module can export `const jazz = createJazz({ ... })` and `export const { GET, POST, DELETE } = jazz.next()` at its top level, with no `await`, `globalThis` cache or wrapper. The store opens on first use: a request, a `jazz.db` call, `forReqUser`, `withAttribution`, `accountFor`, `linkIdentity`, or `await jazz.ready()` (which resolves to the Jazz, to fail at startup or to read `appId`). `jazz.appId` is known once the store has opened, and throws before.

  A process runs one Jazz per store (a `sqlite()` directory, a `vercel()` core): a later `createJazz` for it, as a dev server's hot reload or another module graph makes, returns the same Jazz and applies that call's app, permissions and options on its next use. Store settings that would need another core are refused while it is open; a credential hook is not such a setting, so the open store calls the latest call's. A reload that leaves the app and permissions as they were (equal ones rebuilt by a hot reload included) keeps the backend's session; one that publishes another bundle keeps the old session open a minute longer for the writes and `forReqUser` dbs still using it. Each `remote()` and `memory()` store stays its own.

  `jazz.db` works before the store opens: writes return at once (an insert's row, id included) and apply in order as it opens, reads wait for it, and subscriptions start then. A SQLite directory another process holds still refuses to open, and now says that is what happened.

  `jazz.db` holds at most 10,000 writes before the store opens, and a socket held meanwhile closes (1013) past 4 MiB. A failed open is tried again after a backoff (1s, doubling to 30s) rather than on every request, or at once by a later `createJazz`. `jazz.close()` applies the writes made before it, even while the store is still opening, and waits at most 30s for that open; from the close on, `jazz.db` throws. A `createJazz` for the store while it closes opens once the close has let go of it.

- 3ca94c7: A column a migration adds with a default now gets that default on a local-first device that heard about the new version from the server while an older tab was still open. Before, the device's existing rows read `null` for that column even after reloading onto the new version, while a fresh device read the default. The sync server now sends each added column's default with the catalogue. A device that already added such a column as `null` keeps it that way until its local store is cleared.
- 4a2d716: Refuse symlinks, directories and foreign SQLite or RocksDB store files inside
  a native database root before SQLite opens it. Existing SQLite files,
  recognised regular sidecars and unrelated regular files such as `.DS_Store`
  remain supported; refused roots retain their existing contents.
- e432352: Fix nullable group keys having different public representations in aggregate reads and subscriptions. One-shot reads now preserve NULL group keys and use the same logical result types as snapshots and live updates.

  Fix live aggregates losing nullable groups when their source rows change. Updates now find the indexed group using the same nullable key encoding, preserving counts, sums and group identity.

- 3efb401: Offline writes waiting to upload are now stored in tables shaped like the rows they write, with one row per written cell holding a plain SQLite value, instead of as encoded sync messages. A future change to the sync protocol no longer strands writes a user made offline before upgrading.
- a7472af: `createJazz` no longer makes its permissions current on the core when it boots. It publishes them as a bundle, addressed by its content, and the core governs every session that backend opens or relays (browser sockets, guests, and its own `forReqUser` writes) by that bundle alone. Two deployments of an app on one core now each serve their sessions by their own permissions, so a newer instance booting no longer takes over an older one's sessions, and a rollback is publishing the older bundle again. Upgrade the sync server before the app: an older server publishes no bundle, and `createJazz` refuses to start against it.
- c510fd6: Expose `db.captureSnapshot()` and typed, versioned snapshot references for frozen branch bases. Add persistence helpers, explicit unavailable-history checks, native foreground capture support, and a maintained example covering restoration and draft edits.

  Existing compatible React Native builds continue to support existing operations. Only snapshot capture requires an updated native build; older builds report `UnsupportedSnapshotError` when capture is called.

  Open frozen subscriptions retain their captured base values through later writes and transaction fate changes. Reopening still requires the captured history to remain available.

  The TypeScript `snapshot` option now requires a `SnapshotRef` string. Replace hand-built snapshot field objects with `db.captureSnapshot()` or restore a saved string with `parseSnapshotRef()`; field objects passed to this option now throw `SnapshotRefFormatError`.

- 087fbdd: Clients now resume their subscriptions from where they last settled when they reconnect, instead of being sent every row again, including sessions pinned to a permissions bundle (every `createJazz` client) and sessions with claims. The server names each session's read context in its `Welcome`: a digest of the bundle it is pinned to and its claims. The client stamps each stored watermark with that digest, and the server resumes only when the reconnecting session has the same one. Under another bundle or other claims the read opens fresh, so rows the new permissions hide are evicted and rows they newly allow arrive. Claims that change with every token, such as `iat` or `exp`, make every reconnect open fresh. `Read` and `Welcome` change layout on the wire, so clients and servers from before and after this change can't decode each other's messages and must upgrade together.
- 14c8e93: Large values can live in an S3-compatible bucket: `sqlite({ blobs: s3() })`, `vercel({ blobs: s3() })`, or `jazz-tools server --blobs s3`. On Vercel, connect an AWS S3 bucket to the project through the Marketplace: the core reads `S3_BUCKET_NAME`, `AWS_REGION` and `AWS_ROLE_ARN`, and assumes that role with the function's own OIDC token, so you set no keys. Elsewhere it uses `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (or `AWS_ROLE_ARN` with `AWS_WEB_IDENTITY_TOKEN_FILE`). `s3({ endpoint })` reaches R2 or MinIO. Every chunk is put with its SHA-256, so the bucket rejects a corrupted upload. Bucket I/O runs beside the core's sync loop, so a slow bucket never stalls sync. A core warns when its bucket is in a different region from its Vercel region. A store on `"sqlite"` may move to `s3()`. Any other move is refused as not supported yet.
- 90e0a42: A row one subscription stops listing now stays on the device while another live subscription still holds it, whether as a result row or as a row it pulls in through an include, a nested array, a join, a gather edge, a policy input, or a union arm. Previously, after a reconnect, a row could disappear from a subscription that still needed it, because the server would not send it again. The server now tells the client which rows each live read holds, using a new `Holds` sync message sent with each read's opening and whenever that changes. The client drops a row only when no live read holds it. This adds a message to the wire, so clients and servers must upgrade together.
- 8dfebc7: A web or Node client now notices a connection that went silently dead, such as a half-open TCP link or a stalled proxy, and reconnects. Before, it kept showing `connected` (or a thin client stayed `connecting`) while nothing arrived and pending writes never landed, until the page was reloaded. The server now sends these clients a small heartbeat with its keepalive ping every 20 seconds, and a client that hears nothing at all for two minutes drops the link and reconnects. Clients on the native transport (React Native, and backends using `remote()`) don't have this yet.
- d32a042: A sync server no longer holds unbounded output for a client that reads slowly or stops reading. Once what earlier ticks queued for a session and the client has not read passes twice the session's biggest single tick (at least 64 MiB), the server closes the session with `Backpressure` and asks the client to retry later, instead of growing until the process runs out of memory. One tick's output, such as a large first result, is always sent whole.
- 68dd540: Jazz stores and queries data in SQLite on every platform: a SQLite file on Node, React Native and the server, and a SQLite file on IndexedDB in the browser. Local stores written by alpha.59 and earlier (native, native relay, Core and browser) are refused with `UnsupportedStorageCodecs` (`unsupported_storage_codecs`) and left unchanged. See the upgrading-from-alpha-59 changeset for what to do with them.
- ff66014: Large values' bytes can live outside the SQLite file. `sqlite({ path, blobs })` takes `files({ dir? })` (the default, one file per chunk in `<path>/blobs`) or `"sqlite"` (inside the database file, not recommended). The sync server takes `--blobs files|sqlite` (default `files`) and `--blobs-dir`. Rows and the chunk index stay in the database; bytes move out on later ticks, so an existing store moves its large values out by itself. A store keeps its blob store after that: switching back to `"sqlite"` or to another directory is refused as not supported yet. The `vercel()` store's Sandbox core keeps large values in SQLite until it gets a network blob store.
- 159c666: A thin (server-first) client no longer loses a write when its connection drops before the server answers. Before, such a write ended as `outcome_unknown`: it may or may not have been saved, and the app couldn't tell. Now each write carries the client's own id for it, and the client sends unanswered writes again, in order, once it reconnects. The server recognises a write it already made, through any server of the same core, and answers with the first outcome instead of writing it twice. So a resent update never undoes someone else's later change. An explicit `disconnect()`, a credential change (`updateAuth`), large-value updates, and streams still end unanswered writes as `outcome_unknown`.
- 144326e: ### Upgrading from alpha.59

  alpha.60 is a breaking release for every app. Upgrade in this order:
  1. **Sync server first.** An alpha.60 sync server (core) speaks wire protocol v6 and admits only its app's backend, so alpha.59 clients can't reach it, and `createJazz` refuses to start against an older core. Plan one cutover per app, and ship the new backend and clients with it, because both change. Clients can't sync from the moment the alpha.59 server stops until the new backend and client bundle are live, so plan for that downtime, and let clients finish syncing first: writes still queued in alpha.59 browsers are not carried over. On Jazz Cloud you start the upgrade yourself, when your new backend and clients are ready to ship; we don't move your app for you. On your own server, stop it, move its data dir with the alpha59-alpha60 importer, and drop the JWT flags and their `JAZZ_*` variables (see core-admits-only-its-backend). Download the `jazz-alpha59-alpha60-export` and `jazz-alpha59-alpha60-import` binaries for your platform from this release's GitHub assets, export the old data dir with the exporter, then run `jazz-alpha59-alpha60-import import` and `jazz-alpha59-alpha60-import verify` before your backend first starts on the new dir (see alpha59-migration and the Backups & Upgrades docs page). The import checks the result against what alpha.59 reads, and links each user's old identity to `(jazz:backend, sub)`, so returning users keep their accounts when your `authenticate` answers with their old `sub`. Later releases keep the importer, so you can upgrade from alpha.59 whenever you're ready.
  2. **Your backend.** Add `createJazz` with `remote({ url, appId, secret })` (or `sqlite({ path })` on the imported data dir) and an `authenticate` that reads your app's own session (an app that signed users in with a JWT can use `fromJWT()`, which answers with the token's `sub`), and mount it at `/jazz` (see client-signs-in-through-backend). If your app has local-first guests, return `acceptLocalFirstAuth(request)` from `authenticate` for them, or the backend refuses them (see local-first-guests-opt-in). Other machines that used `createJazzSession` call `createJazzClient` now. Your backend now publishes the schema, permissions and migrations when it starts. `jazz-tools deploy` and the dev plugins are gone, and so are the starters: `npm create jazz` now prints a brief for your coding agent instead of scaffolding an app.
  3. **Your schema.** Import `schema as s` and `migration as m` instead of `col`, add `import { migrations } from "./migrations"` and pass them to `s.defineApp(schema, { migrations })`, then run `jazz-tools validate`, which writes `migrations/index.ts`. `defineApp` throws without migrations, so add the import before running the CLI.
  4. **Your clients.** Drop `appId` from browser clients (pass `scope` with the old value to keep existing local-first identities). Point `serverUrl` at your backend (`"/jazz"` by default) and remove JWT auth. Browser and React Native apps, the Node and WASM bindings and the React Native native build all move together: the native relay ABI is now 4, so a JavaScript bundle and a native build from different releases refuse each other.

  Local data on devices doesn't carry over. Opening a local store written by alpha.59 throws `UnsupportedStorageCodecsError` (match it with `isUnsupportedStorageCodecsError`) and leaves the store unchanged. Delete it, and the client resyncs from the server. Writes that were still waiting to upload when a device upgraded are lost, so let clients sync before you cut over.

- 0527e6d: vercel(): the Sandbox core now runs on the Node addon (`@garden-co/jazz-napi-linux-x64-gnu`) through its new `serveCore`, with the same connection and memory limits and graceful drain as before, instead of the `jazz-tools server` executable. `coreTarballUrl` overrides where the Sandbox downloads that addon from.
- a97cfcb: `vercel()` store: the function's Vercel OIDC token is the core's only credential. The core in the Sandbox admits only tokens naming the workload (team, project and environment) its first start pinned, keeps no secrets on its Drive (only the app id and that pin), and a deployment of another environment refuses to start or retarget it. Preview branches share one workload. `startLocalJazzServer` takes `trustedWorkload` for testing such a core.

## 2.0.0-alpha.59

### Patch Changes

- d06d76d: Name the table, row and versions that disagreed when a subscription's supporting-set transition is rejected, so an out-of-sync live query can be traced to the row that caused it.
- 36d7f66: Keep local writes visible while a query waits for large-value bytes from the server. A write no longer waits for another query's first result that is stuck on an attachment fetch, for example while offline. That query restarts after the write and keeps its pending fetch.

## 2.0.0-alpha.58

### Patch Changes

- 94e3090: Keep native client relay ticks recoverable after temporary socket closure and HTTP connection failures (408, 425, 429, 500, 502, 503, 504), as well as hostname-resolution failures or TLS EOF without `close_notify`. Authentication, malformed protocol, certificate, and unclassified I/O failures remain terminal.

## 2.0.0-alpha.57

### Patch Changes

- dbbdd23: Preserve managed development-server storage and auth options, and add a `server.host` option that binds and advertises an explicitly configured IP address (for example a LAN IP reachable from an Expo device).
- 1f58c62: Use declared composite indexes for Global-tier reads. With an `(owner, rank)` index, a page filtered by `owner` and ordered by `rank` with a `limit` reads only about `limit + 1` index entries and checks deletions for those candidates only, falling back to the ordinary read when it cannot prove the page complete. A first result that filters both columns of a two-column composite reads that index prefix. Results are unchanged, Local-tier reads keep their current path, and schemas without a composite index take none of the new paths.
- 163799e: Declare ordered multi-column indexes with `s.table({...}).compositeIndex(["owner", "rank"])` in TypeScript or `TableSchemaBuilder::composite_index` in Rust. An index needs at least two distinct declared columns, and `bytea` columns cannot be indexed. The index is stored and backfilled when the schema is published through the usual migration. Declaring a composite index changes the schema id and needs a server on this version: `deploy` and `pushSchema` stop with `SchemaHashMismatchError` against an older server, which will already have stored the schema without the index; no migrations or permissions are published. A store that uses composite indexes cannot go back to an earlier version. Schemas without a composite index keep byte-identical ids and hashes.
- 163799e: Answer first one-shot reads with fewer row loads: point joins by an exact id use the junction's foreign-key index, root and join equality filters are pushed into indexes, and two equality filters intersect their index keys before rows are loaded. Live subscriptions are unchanged.
- a0c4679: Keep driving a Node client tick that yields between evaluation turns instead of dropping it. A fresh subscription whose first result was a few MB (for example 100 rows of 60 KB) previously never delivered any rows and reported no error.
- b351be0: Remove `'Edge'` from the `SubscriptionDeltaEvent.tier` type. The runtime has not produced an Edge tier since the server edge was removed, so subscription events now type their tier as `'None' | 'Local' | 'Global'`.
- d3d8ba5: Remove server edges. Clients connect to Core, which authorizes reads and writes and confirms global durability. Browser workers and native local persistence relays remain supported, as do local queries and optimistic writes.

  For applications using the old durability options:
  - Replace write waits using `{ tier: "edge" }` with `{ tier: "global" }` when the write must reach the server. Keep `{ tier: "local" }` for local persistence.
  - Use `ReadTier.Remote` for reads that need Core confirmation, or `ReadTier.LocalFirst` for immediate local reads.
  - Remove server upstream/edge configuration. A server now runs Core; a connection gateway may still route traffic without running a Jazz database.

  Existing globally confirmed data keeps its storage encoding. Legacy edge durability is interpreted as local persistence. Locally authored edits accepted only by an old edge remain eligible for normal resubmission to Core, with their original authorship and transaction identity; that old acceptance does not bypass current write permissions. Do not clear local databases to migrate.

  For a historical semantic-edge store, an edit can remain pending if Core lacks a parent created by another author or by the old edge. That parent must arrive through an authorized recovery path; reconnecting as the child’s author does not grant authority to upload someone else’s work. Keep the local store intact. Recovery for such shared-edge histories is tracked in [#3242](https://github.com/garden-co/jazz/issues/3242).

- 163799e: Make writes cheaper when many subscriptions share one query shape with different parameters. A write now only evaluates the subscriptions whose parameters it touches, writes to tables no subscription reads no longer scale with the number of live subscriptions, and one-shot queries and unsubscribes no longer walk the whole subscription graph. Attaching another subscription to a query shape that is already live is incremental, so it costs about the same as the first instead of growing with the number of subscriptions already open.
- 839290a: Speed up include-subscription child edits: native bindings hand terminal-operation bytes to JavaScript as `Uint8Array`s, React Native decodes them without a per-byte round trip, and large multi-table sync streams no longer re-decode row descriptors. `jazz-napi`'s `SubscriptionTerminalOperation`, `KeyPathSegment` and terminal edit types now carry keys and values as `Uint8Array` instead of `Array<number>`.

## 2.0.0-alpha.56

### Patch Changes

- 3ab44b2: Build Linux native Node packages on an AL2023-compatible userspace and publish Linux ARM64 GNU bindings alongside x64. Keep native compiler provenance and build caches tied to the selected Linux baseline.
- eb031db: Preserve native loader error causes and codes, and distinguish incompatible installed binaries from missing artifacts in startup diagnostics.

## 2.0.0-alpha.55

### Patch Changes

- cc12a09: Return embedded server listener bind failures as NAPI errors.
- 5245e76: Move subscription result buffering into the Rust core and remove redundant TypeScript query preparation and row caches. Preserve scoped relation reads and wait for complete recursive query results before publishing them. Direct binding consumers must adapt to removal of the Rust–TypeScript `prepareQuery` API.

  [PR #2717](https://github.com/garden-co/jazz/pull/2717).

- 3ce5515: Coalesce queued Node subscription-startup wake callbacks to avoid redundant native ticks while preserving synchronous local write echoes.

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

## 2.0.0-alpha.53

## 2.0.0-alpha.52

### Patch Changes

- fc12a85: Removed `TestingServer` and `pushSchemaCatalogue` from `jazz-tools/testing` exports and consolidated `startLocalJazzServer` and `deploy` as the canonical way of starting a Jazz sync server and publishing schema changes.

## 2.0.0-alpha.51

### Patch Changes

- b11d29b: Reject an oversized LZ4 frame on the pre-authentication WebSocket handshake before decompressing it, closing an unauthenticated decompression-bomb that could exhaust server memory. The inbound WebSocket message-size limit is also pinned explicitly.
- 6f7a83f: Fix an owner `db.update` of a backend-created row hard-deleting the row instead of updating it on persistent-storage clients. A client write can no longer downgrade a batch the server has already accepted, so the row survives and the update applies.
- 5c76bfc: Add soft-deleted row restoration with `db.restore(...)`.
- 5c76bfc: `db.update(...)` now fails when trying to update deleted rows, similarly to insert and delete.

## 2.0.0-alpha.50

### Patch Changes

- 640f169: Publish a Windows x64 (MSVC) native binding (`@garden-co/jazz-napi-win32-x64-msvc`) alongside the existing Linux and macOS bindings.
- e49cf4c: Moves write error propagation fully into the Rust runtime

## 2.0.0-alpha.49

### Patch Changes

- 24607e1: Disable cold-start replay of persisted rejected batch fates so runtimes no longer surface stale mutation errors or retract visible rows from stored rejection records on startup.

## 2.0.0-alpha.48

### Patch Changes

- b0a7b14: Fix current runtimes reading stored data written by alpha.46 when tables use the default index configuration.

## 2.0.0-alpha.47

### Patch Changes

- 2156a27: Replace replayable batch settlements with whole-batch `BatchFate` sync semantics and remove visible-member manifests from the client-facing fate shape. Successful fate now applies by batch id to locally known rows, avoiding repeated per-row member decoding during subscription settlement.
- 6352c68: Make sync batch settlements the durability source of truth, including batch-level rejection fate, settlement-based visibility, transport batching, and more reliable offline replay after reconnect.
- fa3b607: Fix loss of reactivity for query subscriptions with deeply-nested includes. Subscriptions built from depth-2+ `via` include chains (`org.include({ todoViaOrg: { user_checkViaTodo: true } })`) now correctly receive deltas when a row at the bottom of the chain is inserted, updated, or deleted. Previously only the immediate child table was tracked as a dependency of the outer subscription, so mutations further down the chain were silently missed.
- 729effd: Add opt-in development telemetry export for Jazz runtimes and local dev servers. WASM runtimes now buffer spans and logs in Rust only when telemetry is enabled, notify JavaScript through a coalesced drain subscription, and lazy-load client-side OpenTelemetry exporters only after a collector URL is configured.
- 3d7e00f: Add edge upstream sync support for self-hosted Jazz servers.

  `jazz-tools server` can now run as an edge when configured with an upstream core URL and peer secret, and the DevServer/testing APIs expose matching upstream and peer-secret options for integration coverage.

- e9bb115: Compress WebSocket transport frame payloads with LZ4 by default.
- fee4160: Switch native targets to `mimalloc` as the global allocator. The `jazz-tools` CLI server binary and the `jazz-napi` Node native module now run on `mimalloc` (via `mimalloc-safe` for napi, the napi-rs–maintained fork). Yields ~~12–26% throughput on alloc-heavy database paths (insert/update/observer) on Linux and macOS without API changes. Bundle-size impact is negligible (~~+43 KB gzipped on the napi `.node`).
- 92fbdf9: Persist sealed batch manifests and batch fates instead of replayable local batch records. Batch waits and mutation-error replay now read `BatchFate` directly, and sync no longer rebuilds local batch membership one row at a time.

## 2.0.0-alpha.46

## 2.0.0-alpha.45

### Patch Changes

- 2ee98be: Add sync protocol version checks to the WebSocket handshake so incompatible clients and servers fail with an explicit update prompt.

## 2.0.0-alpha.44

## 2.0.0-alpha.43

## 2.0.0-alpha.42

## 2.0.0-alpha.41

## 2.0.0-alpha.40

## 2.0.0-alpha.39

## 2.0.0-alpha.38

## 2.0.0-alpha.37

## 2.0.0-alpha.36

### Patch Changes

- Cache runtime schema lookups across query paths and surface unhandled rejected mutations through targeted batch-id queues instead of rescanning every retained local batch record. This also brings the React Native runtime onto the same rejected-batch helper surface as WASM and N-API.
- 8bb9fbc: Allow caller-supplied row ids to use any valid UUID and rely on explicit row metadata for created-at semantics.

## 2.0.0-alpha.35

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

- 947f362: Simplify external JWT identity: `session.user_id` is now the JWT `sub` claim verbatim. The `jazz_principal_id` claim, the `external_identities` server mapping, and the hashed `external:…` fallback are removed. External providers must emit the desired Jazz user id as `sub` directly (e.g. via `getSubject: ({ user }) => user.id`). Also fixes `authMode` resolution in the policy evaluator and preserves `AnonymousWriteDeniedError` through the runtime write path.
- caad318: Modify write APIs to return a `WriteHandle`, which allows callers to wait for a given durability tier to acknowledge the write or reject it. Also introduces a global `onMutationError` handler to receive errors that aren't explicitly handled with `WriteHandle.wait`.

## 2.0.0-alpha.34

## 2.0.0-alpha.33

### Patch Changes

- ae47629: Publish a fresh alpha after the previous alpha release partially succeeded and npm refused to republish an existing platform package version.

## 2.0.0-alpha.32

## 2.0.0-alpha.31

### Patch Changes

- 09e16b4: Support recursive gather seeds built from composed same-table relations, including hop-based and unioned permission closures.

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

## 2.0.0-alpha.29

### Patch Changes

- 58ace62: Add external UUIDv7 create APIs and id-based upsert APIs across the Rust and TypeScript client surfaces.

## 2.0.0-alpha.28

### Patch Changes

- 9b45ec5: Adopt the new row-permission strategy across client and server runtimes. Local clients that only have a structural schema stay permissive for offline reads and writes, while runtimes with current permissions and sync servers enforce deny-by-default row access for session-scoped reads, inserts, updates, and deletes.

## 2.0.0-alpha.27

### Patch Changes

- 463098a: Ship the new unified row-history storage engine across Jazz runtimes.

  Relational rows, query visibility, and sync replay now go through the same storage-backed path instead of mixing durable state with older in-memory cache layers. In practice this makes local persistence and sync behavior more consistent across browser, Node, and native runtimes, especially around cold start, reconnect, and large local datasets.

## 2.0.0-alpha.26

### Patch Changes

- 15ce77e: Fix large global query and subscription snapshots dropping rows by sequencing sync delivery and delaying `QuerySettled` tier unlocks until earlier sync updates have been applied.

## 2.0.0-alpha.25

## 2.0.0-alpha.24

## 2.0.0-alpha.23

### Patch Changes

- 8b16d59: Replace Fjall with RocksDB as the default persistent storage engine for server, Node.js client, and CLI.

  **BREAKING:** Server data stored with Fjall is not compatible — existing servers must start from a clean data directory.

## 2.0.0-alpha.22

### Patch Changes

- dedab8f: Add authorship-based edit metadata for row writes across the runtime and bindings.

  Rows now expose `$createdBy`, `$createdAt`, `$updatedBy`, and `$updatedAt` magic columns in queries and permissions, and backend contexts can override stamped authorship with `withAttribution(...)`, `withAttributionForSession(...)`, and `withAttributionForRequest(...)`.

- fd7ecd0: Schema authoring no longer has a build/codegen step. Apps now define their schema directly in TypeScript with the namespaced API (`import { schema as s } from "jazz-tools"`), and `jazz-tools validate` is just an optional local preflight check.

  Current `permissions.ts` is now separate from the structural schema and migration lifecycle, instead of being versioned as part of schema identity.

  Runtime permission enforcement now follows the latest published permissions head independently of client schema hashes, with learned schemas, migration lenses, and permissions rehydrated from the local catalogue on restart.

## 2.0.0-alpha.21

## 2.0.0-alpha.20

### Patch Changes

- 9f4d4d9: Bound oversized index keys by keeping as much real value prefix as fits in the durable key and appending a length plus hash overflow trailer.

  This keeps large indexed string and JSON equality lookups working without exceeding storage key limits, while preserving prefix-based ordering instead of collapsing oversized values to a pure hash ordering. Large `array(ref(...))` values also continue to support exact array equality and per-member reference indexing.

## 2.0.0-alpha.19

### Patch Changes

- 1cf799c: Configure `jazz-napi` to generate scoped `@garden-co/*` native package names at the source and publish the generated loader from release builds.

## 2.0.0-alpha.18

### Patch Changes

- 33bc53f: Fail indexed writes cleanly when an indexed value would exceed the storage key limit instead of panicking in native storage.

  Oversized indexed inserts and updates now return a normal mutation error to JS callers, and local updates can recover rows that were previously left in a partial index state by older panic-driven failures.

## 2.0.0-alpha.17

### Patch Changes

- 94ef47c: Restore scoped `@garden-co/*` native binding package resolution in the published N-API loader after the recent generated loader regression.

## 2.0.0-alpha.16

### Patch Changes

- b2899b1: Fix the published N-API loader so packaged Jazz backend builds resolve scoped `@garden-co/*` native binding packages on every platform fallback path.

## 2.0.0-alpha.15

### Patch Changes

- 4871b02: Switch the native persistent storage engine from SurrealKV to Fjall for the CLI, NAPI bindings, and React Native bindings.

  Native local data now lives in Fjall-backed stores and uses `.fjall` database paths by default.

- bb39e15: Modify inserts to return the inserted row instead of just the id

## 2.0.0-alpha.14

### Patch Changes

- 2f5ccba: Add an in-memory storage driver across the Jazz JS, WASM, NAPI, and React Native runtimes.

  Backend contexts can now opt into memory-backed runtimes without local persistence, and runtime driver-mode coverage was expanded to exercise the new in-memory path.

## 2.0.0-alpha.13

## 2.0.0-alpha.12

## 2.0.0-alpha.11

## 2.0.0-alpha.10

## 2.0.0-alpha.9

## 2.0.0-alpha.8

## 2.0.0-alpha.7

### Patch Changes

- 8090ccd: Use scoped `@garden-co/*` platform package names for published N-API binaries.
- 6b19ea3: Add support for JSON columns.
