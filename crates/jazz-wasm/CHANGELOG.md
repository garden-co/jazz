# jazz-wasm

## 2.0.0-beta.13

## 2.0.0-beta.12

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

- c292cae: The local-first client now picks one of two Wasm builds from your schema. An app without end-to-end encryption loads a smaller build, about 24% smaller gzipped. An app whose schema uses encryption loads the full build, as before. The page and its worker load the same build, and a store written under one build opens under the other.

  Your build output contains both `.wasm` files, but a browser fetches only one. If a service worker precaches every `.wasm`, cache only `jazz_wasm_plain_bg` (without encryption) or `jazz_wasm_bg` (with it). An app that sets `runtimeSources.wasmUrl`, `baseUrl`, `wasmSource`, `wasmModule` or `brokerWorkerUrl` keeps the full build.

## 2.0.0-beta.7

## 2.0.0-beta.6

## 2.0.0-beta.5

## 2.0.0-beta.4

## 2.0.0-beta.3

### Patch Changes

- 96254bb: Cloudflare: run your backend and its Jazz core in one Worker with `jazzWorker` (from the new `jazz-tools/cloudflare`), two Durable Object bindings and no secrets. `durableObjects({ binding: env.JAZZ })` no longer needs `secret`: without `JAZZ_CORE_SECRET`, the core makes its own secret on its first start and hands it to the backend over Workers RPC, which only code holding the binding can call. A Worker that sets `JAZZ_CORE_SECRET` keeps using it. The Cloudflare docs page now shows the one-Worker setup.

## 2.0.0-beta.2

## 2.0.0-beta.1

## 2.0.0-beta.0

## 2.0.0-alpha.70

### Patch Changes

- f393bab: Add `db.getPendingUploadRows(table)` and `db.onPendingUploadRowsChange(table, listener)`: the ids of a table's rows with a write the server has neither accepted nor refused yet, so an app can show "not sent yet" beside a row. In Node and React Native this includes writes recovered from local storage after a restart. `null` means the runtime cannot tell (no client yet, or a native build without the report), never "none pending".

## 2.0.0-alpha.69

### Patch Changes

- b4bb4b9: A Jazz core on a Cloudflare Durable Object can keep large values in R2. Bind an R2 bucket to the core's Worker as `JAZZ_BLOBS`, now the recommended setup: the bytes of large values then live in the bucket, under `jazz/<app id>/` (or `JAZZ_BLOBS_PREFIX`), and the object's SQLite keeps only their index. Every upload carries the chunk's SHA-256, so R2 rejects a corrupted one. A failed upload keeps the value in SQLite and is retried with backoff. The first core to use a prefix claims it, and any other core there is refused: its `/ready` answers 503 and names the owning app. A core that already holds large values in SQLite moves them to the bucket once the binding is added, and from then on refuses to start without the binding. Without the binding nothing changes. The `s3()` docs now say it reaches R2 only through R2's S3 API from a native server.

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
- fc76843: The browser build no longer carries what only a backend's `createJazz` uses (about 300 KB gzip less for every browser). A backend in a Cloudflare Worker now runs on jazz-wasm's own backend build, `jazz-wasm/backend`, which `jazz-tools/backend` picks under the `workerd` condition: nothing changes for apps.

## 2.0.0-alpha.67

## 2.0.0-alpha.66

## 2.0.0-alpha.65

## 2.0.0-alpha.64

## 2.0.0-alpha.63

## 2.0.0-alpha.62

### Patch Changes

- 56b3e92: Update live results with a forward include when the included row changes through a nullable reference.
- 1324b9b: A writer now keeps the rows it inserts into a table it cannot read (a write-only insert), and the delete/restore commits after them, as a cold copy once the authority accepts them, including after a later refused edit. Previously the writer's replica dropped them on acceptance. A covering remote read still reconciles that copy away, and a live read of the table still evicts the row so its result keeps matching the authority's. A write that moves a row out of its writer's read scope still evicts the row, with or without a live read, as does another writer's version superseding it. A refused write refreshes the rows its writer may read and no longer evicts the ones it may not.
- 4d6f815: Keep a transaction's reads inside its lifetime. Reads run in the order they were started, see the writes staged before them, and share one serializable snapshot. Committing while a read started through the transaction is still pending now fails with a `not_observed` error and ends the transaction without publishing it, instead of publishing before the read answered. Await every transaction read before committing.

## 2.0.0-alpha.61

## 2.0.0-alpha.60

### Major Changes

- 79b143e: Rename exclusive transactions to serializable transactions. `db.exclusiveTransaction(...)` is now `db.serializableTransaction(...)`, `db.beginExclusiveTransaction()` is now `db.beginSerializableTransaction()`, the Effect `jazz.exclusiveTransaction` is now `jazz.serializableTransaction`, `ExclusiveWriteResult` and `ExclusiveWriteHandle` are now `SerializableWriteResult` and `SerializableWriteHandle`, and the transaction kind `"exclusive"` is now `"serializable"`. A conflict rejection now has the code `"serialization_conflict"` instead of `"exclusive_conflict"`. The error for reads that are not supported yet now says "is not supported in serializable transactions yet". In Rust, `Db::exclusive_tx` is now `Db::serializable_tx`, and `ExclusiveTx`, `ExclusiveTxOps` and `ExclusiveTxRef` are now `SerializableTx`, `SerializableTxOps` and `SerializableTxRef`. The core Rust names follow: `TxKind::Exclusive` is now `TxKind::Serializable`, `RejectionReason::ExclusiveConflict` is now `RejectionReason::SerializationConflict`, `node::Error::UnsupportedExclusiveRead` is now `node::Error::UnsupportedSerializableRead`, `open_exclusive*` and `commit_exclusive*` are now `open_serializable*` and `commit_serializable*`, `Snapshot::exclusive_base` is now `Snapshot::serializable_base`, and `ViewCompleteExclusiveCoverage` is now `ViewCompleteSerializableCoverage`. The raw `writeState` JSON from the napi, wasm and React Native bindings now spells the conflict fate `SerializationConflict` instead of `ExclusiveConflict`. Only the names changed: validation, conflicts, and stored and synced data are the same, and the old names have no alias.

### Patch Changes

- 0aec19c: Fix live combined aggregate subscriptions missing changes when the first aggregate value stays unchanged. Complete summaries now identify replacements without changing group occurrences or limiting large multi-output summaries.
- ab06af5: Add `$deletedAt` and `$deletedBy` as optional projection, filter, and sort columns after `.includeDeleted()`. They return the winning deletion's authored timestamp as a `Date` and author as a `RowAuthor`, or `null` for live and restored rows. History versions share the logical row's current deletion timestamp and author.

  Filters on `isNull`, `eq: null` and `ne: null` now become null checks for every column type before any type-specific handling. Author columns such as `$createdBy` previously threw on `eq: null`; they now match rows whose author is null.

  `$deletedAt` and `$deletedBy` are rejected in flat joins: `.includeDeleted()` widens only the root query, so joined sources have no deletion metadata.

  The query compiler now treats `$createdAt` and `$updatedAt` like other ordered scalar columns: a join on either can drive an indexed lookup, and an equality on either against a query parameter becomes a binding-route key instead of a residual predicate. Results are unchanged. Structured author columns stay predicates.

- ff0d69b: Fix grouped aggregate results using opaque identities for default ordering and explicit-order ties. Reads and live subscriptions now use logical group keys before pagination, while preserving group occurrence identities and explicit sort directions.
- d09159b: Query and subscribe to previous row versions through `app.$history.table` in TypeScript or `history.tableName` in Rust.

  History queries support filtering, projection, ordering, pagination, and local-first and remote reads and subscriptions, fetching missing history from upstream when needed. Historical content is transformed through schema lenses to the requested schema.

  Each version exposes `$acceptedAt` as a JavaScript `Date` and `$transactionId` as a `TxId`, alongside the usual opt-in attribution columns (`$createdAt`, `$createdBy`, `$updatedAt`, `$updatedBy`). Server authorization follows access to the current row.

  **Upgrade note:** history is available for every table, with no opt-in. Anyone who can currently read a row in a branch can read all retained versions of that row in that branch, including versions written while they had no read access. Review your read policies before upgrading if earlier versions of a row may hold content its current readers should not see.

  History tables are read-only and require a bounded `id` constraint. They cannot be filtered by `$transactionId` or used on either side of `.include()`, `.hopTo()`, or `.gather()`. Only accepted content versions appear: pending writes and deletion-only events do not add history rows. Deleted rows' content history can be queried with `.includeDeleted()`. History is currently indexed only by row ID.

  **Breaking wire change:** `SupportingRow` now includes an `is_current` flag, allowing queries to combine a current table and its history without treating historical versions as current rows.

  **Breaking wire and binding change:** `ResultKey` moves to version 2. A v2 key starts with byte `2`. After its union-arm records it carries one transaction flag byte per source occurrence: first the root, then each joined source in order. A flag of `1` is followed by that source version's `tx_time` (u64, big-endian) and `tx_node` (16 bytes); a flag of `0` marks a current source. Version 1 keys are rejected. `OutputOccurrenceId` now serializes as its `ResultKey` bytes instead of the old postcard `(root, joined)` pair, and the typed-row result member variant is removed. These keys are not persisted.

- 70f3002: Support `.includeDeleted()` in subscriptions for regular and history tables, with both local-first and remote reads. Subscriptions retain deleted rows' content, receive restoration updates, and fetch deleted content from upstream when needed. Server read permissions still apply.

  **Breaking wire change:** subscription registrations now carry `ReadViewSpec.include_deleted`. Include-deleted subscriptions have separate coverage keys; existing coverage keys and stored row/version formats are unchanged.

  Include-deleted subscriptions of regular tables accept the current source and snapshots (which transaction reads use), and reject branch views with a "not supported yet" error. Plain one-shot include-deleted reads still accept only the current source. History queries are unaffected.

  **Breaking Rust API change:** `ReadOpts.include_deleted` is removed. Rust callers now set the flag on the read view: `ReadOpts { read_view: ReadViewSpec { include_deleted: true, ..Default::default() }, ..Default::default() }`.

- 3ca94c7: A column a migration adds with a default now gets that default on a local-first device that heard about the new version from the server while an older tab was still open. Before, the device's existing rows read `null` for that column even after reloading onto the new version, while a fresh device read the default. The sync server now sends each added column's default with the catalogue. A device that already added such a column as `null` keeps it that way until its local store is cleared.
- e432352: Fix nullable group keys having different public representations in aggregate reads and subscriptions. One-shot reads now preserve NULL group keys and use the same logical result types as snapshots and live updates.

  Fix live aggregates losing nullable groups when their source rows change. Updates now find the indexed group using the same nullable key encoding, preserving counts, sums and group identity.

- c510fd6: Expose `db.captureSnapshot()` and typed, versioned snapshot references for frozen branch bases. Add persistence helpers, explicit unavailable-history checks, native foreground capture support, and a maintained example covering restoration and draft edits.

  Existing compatible React Native builds continue to support existing operations. Only snapshot capture requires an updated native build; older builds report `UnsupportedSnapshotError` when capture is called.

  Open frozen subscriptions retain their captured base values through later writes and transaction fate changes. Reopening still requires the captured history to remain available.

  The TypeScript `snapshot` option now requires a `SnapshotRef` string. Replace hand-built snapshot field objects with `db.captureSnapshot()` or restore a saved string with `parseSnapshotRef()`; field objects passed to this option now throw `SnapshotRefFormatError`.

- ecb2595: Shrink the browser WASM by about 13% gzip: release builds optimise the engine for size, drop the random mangling hash from kept function names and let wasm-opt fold pointer offsets. IndexedDB reads can be up to 7% slower; writes are unaffected.
- 68dd540: Jazz stores and queries data in SQLite on every platform: a SQLite file on Node, React Native and the server, and a SQLite file on IndexedDB in the browser. Local stores written by alpha.59 and earlier (native, native relay, Core and browser) are refused with `UnsupportedStorageCodecs` (`unsupported_storage_codecs`) and left unchanged. See the upgrading-from-alpha-59 changeset for what to do with them.
- 144326e: ### Upgrading from alpha.59

  alpha.60 is a breaking release for every app. Upgrade in this order:
  1. **Sync server first.** An alpha.60 sync server (core) speaks wire protocol v6 and admits only its app's backend, so alpha.59 clients can't reach it, and `createJazz` refuses to start against an older core. Plan one cutover per app, and ship the new backend and clients with it, because both change. Clients can't sync from the moment the alpha.59 server stops until the new backend and client bundle are live, so plan for that downtime, and let clients finish syncing first: writes still queued in alpha.59 browsers are not carried over. On Jazz Cloud you start the upgrade yourself, when your new backend and clients are ready to ship; we don't move your app for you. On your own server, stop it, move its data dir with the alpha59-alpha60 importer, and drop the JWT flags and their `JAZZ_*` variables (see core-admits-only-its-backend). Download the `jazz-alpha59-alpha60-export` and `jazz-alpha59-alpha60-import` binaries for your platform from this release's GitHub assets, export the old data dir with the exporter, then run `jazz-alpha59-alpha60-import import` and `jazz-alpha59-alpha60-import verify` before your backend first starts on the new dir (see alpha59-migration and the Backups & Upgrades docs page). The import checks the result against what alpha.59 reads, and links each user's old identity to `(jazz:backend, sub)`, so returning users keep their accounts when your `authenticate` answers with their old `sub`. Later releases keep the importer, so you can upgrade from alpha.59 whenever you're ready.
  2. **Your backend.** Add `createJazz` with `remote({ url, appId, secret })` (or `sqlite({ path })` on the imported data dir) and an `authenticate` that reads your app's own session (an app that signed users in with a JWT can use `fromJWT()`, which answers with the token's `sub`), and mount it at `/jazz` (see client-signs-in-through-backend). If your app has local-first guests, return `acceptLocalFirstAuth(request)` from `authenticate` for them, or the backend refuses them (see local-first-guests-opt-in). Other machines that used `createJazzSession` call `createJazzClient` now. Your backend now publishes the schema, permissions and migrations when it starts. `jazz-tools deploy` and the dev plugins are gone, and so are the starters: `npm create jazz` now prints a brief for your coding agent instead of scaffolding an app.
  3. **Your schema.** Import `schema as s` and `migration as m` instead of `col`, add `import { migrations } from "./migrations"` and pass them to `s.defineApp(schema, { migrations })`, then run `jazz-tools validate`, which writes `migrations/index.ts`. `defineApp` throws without migrations, so add the import before running the CLI.
  4. **Your clients.** Drop `appId` from browser clients (pass `scope` with the old value to keep existing local-first identities). Point `serverUrl` at your backend (`"/jazz"` by default) and remove JWT auth. Browser and React Native apps, the Node and WASM bindings and the React Native native build all move together: the native relay ABI is now 4, so a JavaScript bundle and a native build from different releases refuse each other.

  Local data on devices doesn't carry over. Opening a local store written by alpha.59 throws `UnsupportedStorageCodecsError` (match it with `isUnsupportedStorageCodecsError`) and leaves the store unchanged. Delete it, and the client resyncs from the server. Writes that were still waiting to upload when a device upgraded are lost, so let clients sync before you cut over.

- faa7249: Read the foreground transaction-time high-water asynchronously in the browser runtime. The synchronous WASM call blocked on the node lock while the lock holder waited for the JS event loop, so closing a foreground runtime could spin at full CPU instead of completing.

## 2.0.0-alpha.59

### Patch Changes

- d06d76d: Name the table, row and versions that disagreed when a subscription's supporting-set transition is rejected, so an out-of-sync live query can be traced to the row that caused it.
- d16b569: The browser WASM is now about 28% smaller (7.1 MB instead of 9.2 MB gzipped), and it compiles and opens faster, with no slowdown in reads or writes.
- 05dcbeb: The browser WASM is about 12% smaller (6.3 MB instead of 7.3 MB gzipped): JSON column schemas are now checked by a small JavaScript validator instead of a Rust one compiled into the WASM. A few rarely used JSON Schema features (`$dynamicRef`, draft-07 `contentMediaType`, and the `idn-email`, `idn-hostname`, `iri` and `iri-reference` formats) are reported as not supported in the browser yet, as are a few regular expression constructs the browser cannot match the same way (inline flags other than a leading `(?i)`, the `x` flag, possessive quantifiers, and a counted repetition directly after another quantifier). Code that loads `jazz-wasm` directly instead of through `jazz-tools` must call `setJsonSchemaValidator` before opening a database whose JSON columns declare a schema.
- 36d7f66: Keep local writes visible while a query waits for large-value bytes from the server. A write no longer waits for another query's first result that is stuck on an attachment fetch, for example while offline. That query restarts after the write and keeps its pending fetch.
- bb22c51: Reserve an 8 MiB stack for the WebAssembly module, matching native builds, so deeply nested queries no longer overflow the stack in development builds.

## 2.0.0-alpha.58

## 2.0.0-alpha.57

### Patch Changes

- 1f58c62: Use declared composite indexes for Global-tier reads. With an `(owner, rank)` index, a page filtered by `owner` and ordered by `rank` with a `limit` reads only about `limit + 1` index entries and checks deletions for those candidates only, falling back to the ordinary read when it cannot prove the page complete. A first result that filters both columns of a two-column composite reads that index prefix. Results are unchanged, Local-tier reads keep their current path, and schemas without a composite index take none of the new paths.
- 163799e: Declare ordered multi-column indexes with `s.table({...}).compositeIndex(["owner", "rank"])` in TypeScript or `TableSchemaBuilder::composite_index` in Rust. An index needs at least two distinct declared columns, and `bytea` columns cannot be indexed. The index is stored and backfilled when the schema is published through the usual migration. Declaring a composite index changes the schema id and needs a server on this version: `deploy` and `pushSchema` stop with `SchemaHashMismatchError` against an older server, which will already have stored the schema without the index; no migrations or permissions are published. A store that uses composite indexes cannot go back to an earlier version. Schemas without a composite index keep byte-identical ids and hashes.
- 163799e: Answer first one-shot reads with fewer row loads: point joins by an exact id use the junction's foreign-key index, root and join equality filters are pushed into indexes, and two equality filters intersect their index keys before rows are loaded. Live subscriptions are unchanged.
- f12b131: Fix intermittent browser startup failures with `IDBTree page … exceeds the configured page size` (PageTooLarge). When an IndexedDB B-tree page holding entries of very different sizes overflowed, it was split by entry count, which could leave one half still too large. Pages now split at a byte-balanced boundary where both halves fit. The IndexedDB storage format is unchanged.
- 8cb386f: Fix a browser write cancelled while its IndexedDB commit was pending (for example by a torn-down page or a cancelled task). Reads could return the unsaved rows, and every later write failed until the page reloaded. Storage now reloads from IndexedDB on the next operation, so only writes IndexedDB confirmed are visible and later writes work normally. The IndexedDB page format is unchanged.
- 163799e: Speed up IndexedDB storage. A cold scan in a fresh tab or worker reads one IndexedDB batch per tree level instead of one per page, and large write batches edit pages they already own in place instead of copying them. The page format is unchanged.
- 163799e: In the browser, reads of data already in memory no longer wait while a write commits to IndexedDB. Outside a transaction they return the last committed state: the in-flight write becomes visible once its commit succeeds, and a failed commit never does. Inside a transaction, reads still see the transaction's own writes. Reads that need data not yet in memory still wait for the commit. The IndexedDB page format is unchanged.
- d3d8ba5: Remove server edges. Clients connect to Core, which authorizes reads and writes and confirms global durability. Browser workers and native local persistence relays remain supported, as do local queries and optimistic writes.

  For applications using the old durability options:
  - Replace write waits using `{ tier: "edge" }` with `{ tier: "global" }` when the write must reach the server. Keep `{ tier: "local" }` for local persistence.
  - Use `ReadTier.Remote` for reads that need Core confirmation, or `ReadTier.LocalFirst` for immediate local reads.
  - Remove server upstream/edge configuration. A server now runs Core; a connection gateway may still route traffic without running a Jazz database.

  Existing globally confirmed data keeps its storage encoding. Legacy edge durability is interpreted as local persistence. Locally authored edits accepted only by an old edge remain eligible for normal resubmission to Core, with their original authorship and transaction identity; that old acceptance does not bypass current write permissions. Do not clear local databases to migrate.

  For a historical semantic-edge store, an edit can remain pending if Core lacks a parent created by another author or by the old edge. That parent must arrive through an authorized recovery path; reconnecting as the child’s author does not grant authority to upload someone else’s work. Keep the local store intact. Recovery for such shared-edge histories is tracked in [#3242](https://github.com/garden-co/jazz/issues/3242).

- 163799e: Make writes cheaper when many subscriptions share one query shape with different parameters. A write now only evaluates the subscriptions whose parameters it touches, writes to tables no subscription reads no longer scale with the number of live subscriptions, and one-shot queries and unsubscribes no longer walk the whole subscription graph. Attaching another subscription to a query shape that is already live is incremental, so it costs about the same as the first instead of growing with the number of subscriptions already open.

## 2.0.0-alpha.56

## 2.0.0-alpha.55

### Patch Changes

- 5245e76: Move subscription result buffering into the Rust core and remove redundant TypeScript query preparation and row caches. Preserve scoped relation reads and wait for complete recursive query results before publishing them. Direct binding consumers must adapt to removal of the Rust–TypeScript `prepareQuery` API.

  [PR #2717](https://github.com/garden-co/jazz/pull/2717).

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

- ec543e3: Improve browser OPFS B-tree persistence performance with append-only WAL flushes, raw-page tree descents, pinned-aware cache eviction, and deferred page checksums.
- 6c17100: Route persistent browser runtimes through a SharedWorker broker so tabs for the same Jazz app share one OPFS-backed leader runtime instead of each opening independent storage handles. The broker coordinates leader promotion, follower message ports, schema compatibility, visibility hints, storage resets, and failover after tab or worker crashes, preserving pending local writes while the durable path reconnects.

  **Breaking change — browser support:** persistent browser mode now requires `SharedWorker`, `MessageChannel`, and Web Locks support. Browsers or embedded webviews missing those capabilities will reject `createDb()`/`createJazzClient()` startup for persistent storage instead of using the previous BroadcastChannel tab-election path. Use a supported browser runtime for persistent local storage, or switch to the memory driver with a `serverUrl` in unsupported environments.

## 2.0.0-alpha.51

### Patch Changes

- 6f7a83f: Fix an owner `db.update` of a backend-created row hard-deleting the row instead of updating it on persistent-storage clients. A client write can no longer downgrade a batch the server has already accepted, so the row survives and the update applies.
- 5c76bfc: Add soft-deleted row restoration with `db.restore(...)`.
- 791e5e2: Stop the inert "memory access out of bounds" WASM trap from surfacing as an uncaught error when a page is reloaded or closed while two or more Jazz clients share the tab. Each client's WebSocket transport is abandoned mid-navigation and the dying page's WASM heap traps; the runtime now swallows that one specific trap inside the `pagehide` teardown window (on both the main thread and the worker), so it no longer reaches the console or the app's error handlers. A genuine out-of-bounds error during normal operation still surfaces.
- 5c76bfc: `db.update(...)` now fails when trying to update deleted rows, similarly to insert and delete.

## 2.0.0-alpha.50

### Patch Changes

- e49cf4c: Moves write error propagation fully into the Rust runtime

## 2.0.0-alpha.49

## 2.0.0-alpha.48

## 2.0.0-alpha.47

### Patch Changes

- 2156a27: Replace replayable batch settlements with whole-batch `BatchFate` sync semantics and remove visible-member manifests from the client-facing fate shape. Successful fate now applies by batch id to locally known rows, avoiding repeated per-row member decoding during subscription settlement.
- 6352c68: Make sync batch settlements the durability source of truth, including batch-level rejection fate, settlement-based visibility, transport batching, and more reliable offline replay after reconnect.
- fa3b607: Fix loss of reactivity for query subscriptions with deeply-nested includes. Subscriptions built from depth-2+ `via` include chains (`org.include({ todoViaOrg: { user_checkViaTodo: true } })`) now correctly receive deltas when a row at the bottom of the chain is inserted, updated, or deleted. Previously only the immediate child table was tracked as a dependency of the outer subscription, so mutations further down the chain were silently missed.
- 729effd: Add opt-in development telemetry export for Jazz runtimes and local dev servers. WASM runtimes now buffer spans and logs in Rust only when telemetry is enabled, notify JavaScript through a coalesced drain subscription, and lazy-load client-side OpenTelemetry exporters only after a collector URL is configured.
- e9bb115: Compress WebSocket transport frame payloads with LZ4 by default.
- 92fbdf9: Persist sealed batch manifests and batch fates instead of replayable local batch records. Batch waits and mutation-error replay now read `BatchFate` directly, and sync no longer rebuilds local batch membership one row at a time.

## 2.0.0-alpha.46

## 2.0.0-alpha.45

### Patch Changes

- 8fd0db9: Gate tiered browser subscriptions so the first callback is held until the worker bridge has replayed the settled server snapshot instead of exposing an empty transient snapshot.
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

## 2.0.0-alpha.32

## 2.0.0-alpha.31

### Patch Changes

- 09e16b4: Support recursive gather seeds built from composed same-table relations, including hop-based and unioned permission closures.

## 2.0.0-alpha.30

### Patch Changes

- 5c80e4d: Declare `"type": "module"` in `package.json` so Node treats the ESM output from `wasm-pack --target web` as ESM without content-sniffing. Fixes `ERR_REQUIRE_CYCLE_MODULE` when the `jazz-tools` CLI runs under an ESM loader hook (e.g. `tsx`) installed over a flat npm/npx/bunx node_modules layout.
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

## 2.0.0-alpha.25

## 2.0.0-alpha.24

## 2.0.0-alpha.23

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

## 2.0.0-alpha.18

### Patch Changes

- 33bc53f: Fail indexed writes cleanly when an indexed value would exceed the storage key limit instead of panicking in native storage.

  Oversized indexed inserts and updates now return a normal mutation error to JS callers, and local updates can recover rows that were previously left in a partial index state by older panic-driven failures.

- 83f4f5d: Use xxHash-based checksums for `opfs-btree` pages and superblocks to reduce checksum overhead in persistent browser storage.

  Existing OPFS stores created by older builds are not checksum-compatible with this change and will need to be recreated after upgrading.

## 2.0.0-alpha.17

## 2.0.0-alpha.16

## 2.0.0-alpha.15

### Patch Changes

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
