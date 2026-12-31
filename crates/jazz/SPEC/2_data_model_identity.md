# jazz — Specification · 2. Data model & identity

## Overview

This chapter defines the logical shape of jazz data: the schema model, the
identities that name durable objects, the layout of rows and row versions, and
the lowering from application schema to groove storage. It is limited to
_identity and shape_. Transaction semantics (ch. 3), history and merging
(ch. 4), reads (ch. 5), authorization (ch. 7), sync (ch. 8), schema evolution
(ch. 10), and branch views (ch. 11) all build on the
names defined here, but their behavior is specified in those chapters.

Invariant digest:

- `INV-CLASS-1`: Column-class shipping principle: upstream-decided mutable state and node-local derived state MUST NOT be shipped as replicated row payload.
- `INV-DATA-1`: Stable UUID wire identity fields MUST use the UUID newtypes (`NodeUuid`, `RowUuid`, `SchemaVersionId`, `MigrationLensId`) as exactly 16 canonical bytes, whose lexicographic byte order is their ordering; `RowAuthor` MUST use its non-null account/identity native record; node-local alias and intern types MUST NOT be part of wire identity.
- `INV-DATA-2`: `NodeAlias` and `SchemaVersionAlias` MUST be node-local storage aliases allocated in `jazz_nodes` and `jazz_schema_versions`; all egress from stored rows MUST resolve aliases back to `NodeUuid` and `SchemaVersionId`.
- `INV-DATA-3`: Persisted system authors MUST use the reserved nil account UUID, `urn:jazz:system` issuer, and originating node UUID subject; this provenance MUST NOT grant the internal SYSTEM policy-bypass capability, and external admission MUST reject the reserved account and issuer.
- `INV-DATA-4`: `TxTime` MUST encode physical milliseconds in the high 46 bits and a logical counter in the low 18 bits. Its unsigned packed order is its canonical ordering. Its internal allocator MUST advance the physical component on logical exhaustion and return a typed overflow only after exhausting the final packed value.
- `INV-DATA-5`: A `TxId` MUST identify a transaction as `(time: TxTime, node: NodeUuid)`; each concurrently transaction-issuing runtime MUST hold one exclusive `NodeUuid` before it mints; every node a host mints for a runtime, pooled or not, MUST be a random version-4 UUID (RFC 9562) (stable configured nodes are exempt: a persistent store's deterministic node and a server's fixed authority node; nodes an earlier build pooled are reused as they are), and a pooled node may be reissued only after an explicit clean handoff durably records that runtime's complete minted high-water; a failed, dropped, or otherwise uncertain lease is permanently retired. Stored transaction rows MUST use primary key `(time, node_id)` where `node_id` is the local alias for the wire `NodeUuid`.
- `INV-DATA-6`: `SchemaVersionId` MUST be UUIDv5 over `JazzSchema::canonical_bytes()` in namespace `SCHEMA_VERSION_NAMESPACE`.
- `INV-DATA-7`: Canonical schema identity MUST change when a column's `MergeStrategy` changes.
- `INV-DATA-9`: A declared `MergeStrategy::Counter` MUST be accepted only on non-nullable integer columns. Public `Integer` and `BigInt` columns lower to `I32` and `I64`; internal schemas may use `U8`, `U16`, `U32`, `U64`, `I32`, or `I64`.
- `INV-DATA-11`: A merge strategy declaration MUST name an existing user column of the containing `TableSchema`.
- `INV-DATA-12`: A table read or write policy, when present, MUST name the table it is attached to and MUST validate against the complete `JazzSchema`.
- `INV-DATA-14`: History storage MUST preserve each content version's row identity, transaction identity, schema identity, parent set, and user cells.
- `INV-DATA-15`: Deletion-register storage MUST preserve each deletion version's row identity, transaction identity, schema identity, parent set, and deletion event.
- `INV-DATA-16`: The wire row descriptor for replicated row payloads MUST include only `row_uuid`, the row provenance cells, nullable `_deletion`, and nullable `user_{col}` cells, inside the `JVRR` version-3 envelope; it MUST NOT carry `parents`, and receiver-local currentness and authority-state columns MUST be excluded.
- `INV-DATA-17`: A stored row version MUST belong to exactly one physical layer: content with user cells or deletion-register state with `_deletion` and no user cells.
- `INV-DATA-18`: Derived global-current storage MUST identify the per-layer winner by row and preserve the content fields needed for global current reads.
- `INV-DATA-19`: The global change stream MUST retain enough table, row, layer, and sequence information to reconstruct global as-of reads.
- `INV-DATA-20`: Schema lowering MUST provide storage for metadata, transaction outcomes, row-version layers, globally accepted current state, and change history.
- `INV-DATA-21`: Deletion/register history MUST be one schema-independent immutable relation shared by every stable `PhysicalTableId`; its identity MUST include `(physical_table_id, branch_key, row_uuid, tx_time, tx_node_id)` so a row UUID never collides across logical tables or branch-key branch-local rows.
- `INV-DATA-22`: A per-lineage derived current row MUST carry the independently selected content winner and deletion winner/event, an explicit visibility bit, and projected content cells. It is node-local derived state, never replicated payload.
- `INV-DATA-23`: Transaction/version receipts MUST have one canonical byte spelling: fixed record-field positions and discriminants, canonical native author records and UUID/HLC encodings, strictly ordered parent `TxId`s, and no malformed, trailing, or alternate postcard encoding.

## Details

### 2.1 Column classes (the principle that drives sync)

Sync behavior is determined by what kind of state a stored column represents.
Every stored column belongs to exactly one of three classes, and that class
_mechanically_ determines how the value is shipped and who may write it. The
sync protocol (ch. 8) derives behavior from these classes rather than
special-casing individual columns:

- **replicated-immutable** — `row_uuid`, `tx_id`, `parents`, the user columns,
  `made_by`, read sets, snapshots. Written once by the author, never mutated.
- **upstream-decided mutable state** — `fate`, `global_time`, `rejection_reason`
  (ch. 3). Written only by the fate authority, distributed as fate messages.
- **node-local derived state** — observed durability, local currency (computed by
  groove `arg_max_by`), and the core-written global-current rows / change
  streams. Recomputed or rewritten from accepted state on each node.

The load-bearing consequence is that only replicated-immutable columns are ever
shipped as row payload (`INV-CLASS-1`). Fate is shipped as fate messages, and
node-local derived state is never shipped.

### 2.2 Identity types

Cross-node identity is stable because durable object names are wire-stable UUID
newtypes (`ids.rs`): `NodeUuid`, `RowUuid`, `SchemaVersionId`,
`MigrationLensId`, and
`TxId { time: TxTime, node: NodeUuid }`. Global settlement ordering uses the
distinct packed HLC newtype `GlobalTime` (ch. 3–4). A transaction id combines a
packed hybrid logical clock (`TxTime`,
physical milliseconds plus a logical counter) with the writing node; the
transaction is identified and tie-broken by both values (`INV-DATA-5`). Node
identity is neither an app, account, author, database-name, nor worker-name
derivation. Two independent durable replicas may share all of those logical
values but must still use distinct durable-owner nodes, because equal HLC times
would otherwise name the same transaction. A durable replica loads its node
before minting and retains it across reopen so recovery and at-least-once
delivery can recognize its own transactions.

A foreground runtime is a separate live transaction issuer, even when it is
paired with a durable relay. Its host gives it an exclusive foreground-node
lease before its first write. The lease starts with either a new random
version-4 UUID node and zero high-water or a node returned by a prior _clean_ handoff together with the
exact HLC high-water reported by that runtime's native core. The runtime must
seed its HLC at or above that high-water, and the high-water includes every
minted transaction, including one later rolled back or never submitted. On
clean shutdown the host first closes mutation admission and drains any
already-started synchronous, asynchronous, and streaming write work; only then
may it capture the native/Wasm high-water. It atomically persists
`max(previous durable floor, captured high-water)` while the lease is still
active before making the node reusable. A failed readout, failed persistence,
crash, forced shutdown, or lost peer is an uncertain termination: the node is
retired permanently. High-waters are canonical packed-HLC `u64`s; hosts reject
out-of-range receipts rather than allowing a persisted value to poison a later
native open. There is no lease expiry, central transaction minting, fencing
generation, or range allocation in this model. The
`AuthorSubject` records stable account ownership and the exact acting principal.
Its whole-structure in-memory intern is never durable or portable. Persisted
system authors use the nil account UUID, `urn:jazz:system`, and originating node
UUID subject. Only the separate trusted `AuthorSubject::SYSTEM` capability
bypasses policies (ch. 7, `INV-DATA-3`); decoding provenance cannot create it.

Hosts mediate this contract rather than making a relay mint transaction ids.
The browser's durable SharedWorker owns the foreground-lease pool for its
physical IndexedDB replica and gives each attached tab a separate lease over a
dedicated port. A persistent Node foreground owner keeps its pool under the
current working directory, namespaced by app, environment, and auth scope;
serializable state as a per-node O_EXCL active claim plus a separate durable
per-node reusable high-water receipt. A claimant creates its active claim
before reading a reusable receipt; it never deletes or reclaims an unknown
active claim. A clean handoff fsyncs the replacement receipt, fsyncs its
directory, removes only its own active claim, and fsyncs that directory again.
Thus a crash before claim removal permanently quarantines that node; even a
random allocation collision with a reusable receipt must inherit that receipt's
floor. Explicit memory-mode runtimes deliberately
create no filesystem lease state and receive a fresh in-memory node instead.
Those are host adapters for the same lease contract, not alternate TxId
formats or durability semantics.

Storage may use compact local aliases without changing the wire identity model.
Each node interns `NodeUuid` and `SchemaVersionId` to local `u64` aliases
(`NodeAlias`, `SchemaVersionAlias`). The boundary is strict: aliases are
node-local, never appear on the wire, and every value leaving stored rows for
the wire resolves its alias back to the corresponding `NodeUuid` or
`SchemaVersionId` (`INV-DATA-1`, `INV-DATA-2`). Aliases are rebuilt on recovery.
The exact `TxTime` bit-packing and the reserved system provenance values are in §2.7. Alias
mappings are durable prerequisites: the mapping is atomically persisted before
any dependent row bytes, retained while any durable reference can reach it, and
is never guessed, reassigned, hashed, compared semantically, included in public
provenance, or sent across a node boundary. Missing, malformed, or colliding
mappings fail closed before decode or mutation. Different replicas may assign
different local aliases to the same global identity.

### 2.3 Application schema

An application schema declares the logical tables, columns, references, access
policies, indexes, and merge behavior that jazz stores. In the reference model,
the schema is a `JazzSchema { tables: Vec<TableSchema> }`; each table carries
`name`, `columns`, `references`, `read_policy`, `write_policy`,
`indexed_columns`, and `merge_strategies`. User columns lower into storage under
a `user_` prefix. A missing nullable user cell means the row version did not set
that column.

Every table exposes an automatically generated UUID `id`. The table-column
name `id` is reserved: schema compilation rejects explicit declarations,
including UUID and nullable declarations. Queries, joins, projections, and
ordering resolve `id` to the physical row UUID.

The default merge strategy is column last-writer-wins by HLC
(`MergeStrategy::Lww`). A counter declaration is accepted only on a non-nullable
integer column (`INV-DATA-9`), and a text-merging declaration (`Text`,
`Markdown`, `Html`) only on a string column, nullable or not (`INV-HIST-24`). A
schema naming a merge strategy this build does not know is refused by name. Public `Integer` and `BigInt` columns lower to
`I32` and `I64`; lower-level runtime schemas also support the unsigned fixed-width
integer representations.

**Implementation status.** The reference implementation currently provides
`MergeStrategy::Counter` as its non-LWW built-in strategy. Public-schema
conversion validates this constraint before installing the runtime schema.

_Further invariants._ `INV-DATA-11` — a merge-strategy declaration names an
existing user column. `INV-DATA-12` — a table policy validates against the whole
schema.

### 2.3.1 Ordinary-value baseline

`string` and `bytes` are ordinary column values with ordinary Jazz row history.
The current core has no specialized Text/Blob large-value type, edit API,
materialized value handle, content store, extent/chunk protocol traffic, or
large-value query source. Sync transports only ordinary commit, schema, query,
and subscription data. A future large-value design is tracked in
[#1757](https://github.com/garden-co/jazz/issues/1757); it must be introduced as
new semantics rather than inferred from this baseline.

### 2.4 Schema identity is content-addressed

Schema identity is derived from schema content so independently observed copies
of the same storage shape name the same version, while any storage-shape change
names a different version. A `SchemaVersionId` is
`Uuid::new_v5(SCHEMA_VERSION_NAMESPACE, JazzSchema::canonical_bytes())`
(`INV-DATA-6`), domain-tagged `"jazz-schema-v1-large-value-kinds"`. The
canonical bytes cover sorted tables, names, columns in declared order, types,
merge strategy, references, and `branch_by`. A schema in which some table
declares a composite index is instead domain-tagged
`"jazz-schema-v2-composite-indexes"`, and each table's encoding then ends with
its composite indexes: a `u64` count, then per index in canonical order
(lexicographic over UTF-8 column-name bytes) a `u64` column count and each
length-prefixed column name. Every schema without a composite index keeps its
frozen v1 bytes and id; a distinct domain tag, rather than an optional trailing
section, keeps the encoding injective. Adding or removing a composite index is
therefore a new schema version that goes through ordinary catalogue lineage
publication (ch. 10), which backfills the new index for existing rows; it is
never a silent in-place respelling of the stored schema.
`crates/jazz/tests/composite_indexes.rs` pins a plain and two composite ids.
A schema with a latest-only table (ch. 4 §4.9) is encoded under its own
domain tag, `jazz-schema-latest-only-tables`: a `u64` count and each such
table's length-prefixed name in name order, then the bytes the schema would
have without it. A retention change is therefore a version of its own, which
a store admits like any other, and a write prunes by the version it was
written under; every schema that keeps full history keeps its id. The
compatibility id leaves retention out, as it leaves out merge strategies: it
does not change how a row is stored, so such versions share stored names and
join by an empty lens. The public structural `SchemaHash` covers `history`
only when a table is latest-only, likewise.

A table's sharding rule is part of the public structural `SchemaHash` and not
of the version id or the compatibility id. The rule says where rows are kept,
not what a row holds, so versions that differ only in rules are one version, as
with defaults and single-column indexes. A release that predates rules
(v2.0.0-beta.11 and earlier) ignores the declaration, computes the same
`SchemaVersionId`, and so reads such a schema and keeps its columns; an id that
covered the rule would make it skip the version and store rows without the
columns the version added. Its public hash still differs, and a server checks
the hash of every definition it stores when it starts. So a server on such a
release refuses a store in which a schema with a rule was ever deployed.

When at least one table declares sharding, the public schema hash input begins
with a `jazz-sharding-v1` prefix. Encode the tag as a string, then a count of
declared tables. For each table in UTF-8 name order, encode its name and one
byte. A root uses byte 0. A routed table uses byte 1 followed by its column name
and root table name. Counts and string byte lengths are big-endian u64 values.
Strings use UTF-8. The previous encoding follows unchanged.

Without declarations the prefix and JSON field are absent, so unsharded schemas
retain their exact hashes, and every schema its version id. Changing only a
rule still takes a migration, since the public hash changes. The deployment
records the new definition under its own hash and admits no new version. The
sync catalogue holds one definition per version, the first admitted; a client
takes the rule from the schema it opens with. Each definition stores its rule
under `tables.<name>.sharding`, including in snapshots and deployment schemas.
A migration records the routing change but does not move data between shards.

Preview builds before v2.0.0-beta.12 counted the rules into the version id too.
A store one of them wrote with a sharded schema is refused on open with an
error that says so, and is left as it was.
`crates/jazz/tests/sharding_version_ids.rs` pins the ids v2.0.0-beta.11
computes for schemas with and without rules.

The canonical bytes deliberately do **not** include read/write
policies: policies are runtime/catalogue metadata attached to a storage schema
version, so publishing permissions for the same tables can refresh authorization
without creating a second physical storage partition. Changing any storage-shape
input yields a new `SchemaVersionId`. This content-addressing is what lets
multiple storage schema versions coexist (ch. 10).

Column-type encoding is recursive and tag-discriminated. This exact byte layout is
shared by the Rust and TypeScript structural hashers and is covered by their
cross-runtime corpus. The corpus has a unique fixture hash for every portable
column-type tag, top-level nullability, and representative recursively nested
Array, Row and Enum shapes; a change to any encoded schema
component yields a different schema identity.

_Further invariants._ `INV-DATA-7` — `SchemaVersionId` changes when a column's
merge strategy changes. `INV-DATA-8` — every portable column type is part of
structural schema identity. (Enums whose cases carry fields were removed in
2.0.0-alpha.65, before any store could hold them; see jazz#5758. Their type
tags 13 and 15 stay unused.)

### 2.5 Rows, versions, and layers

Rows have stable identity across history. A `RowUuid` names the logical row and
is shared by every historical version of that row. A **row version** is
identified by the row, the writing transaction, and the layer; versions form a
DAG through `parents` (ch. 4 specifies domination and merging). A stored version
belongs to exactly one layer (`INV-DATA-17`). Content versions live in the
resolved `PhysicalTableId`'s history table and carry user cells under their
`SchemaVersionAlias` descriptor. Deletion-register versions live in the one
schema-independent deletion history relation and carry a non-null `_deletion`
with no user cells. The record names the stable `PhysicalTableId` of its content
lineage, rather than a logical table name or schema version. `PhysicalTableId`
is allocated once when a table lineage is created and retained through
compatible schema changes, including table renames; a dropped lineage is never
silently reused. Its full branch-local row identity also contains the canonical
branch key declared by ch. 11, so content and deletion events for one
application object in different tuples remain independent. This permits exactly
one sparse immutable deletion history across the database without cross-table or
cross-branch-key row-UUID collisions (`INV-DATA-21`).

The replicated wire payload for a version (`VersionRecord`) is exactly the
replicated-immutable fields (§2.1): `row_uuid`, the provenance cells, a nullable
`_deletion`, and nullable `user_{col}` cells, carried in the `JVRR` version-3
row blob (SPEC 16) and followed by the record's `authored_columns`, its
`base` (SPEC 4 §4.6) and its `counter_signs` (SPEC 4 §4.3).
Wire protocol v6 removed `parents`; a version-1 blob is rejected. Receiver-local currency and
authority-state columns are excluded (`INV-DATA-16`). Mixed-version _sync_ is
owned by ch. 8 / ch. 10.

**Implementation status.** The reference codec currently requires sender and
receiver row descriptors to match exactly. Compatibility across differing
descriptors is not yet a settled contract; see the open question below.

### 2.6 Storage lowering

Storage lowering gives catalogue and system state a fixed Groove representation
(`JazzSchema::lower_to_groove()`, `INV-DATA-20`). Durable schema-version mappings
then add one set of application layer tables per `PhysicalTableId`, with Groove
schema variants selected by `SchemaVersionAlias`. The fixed schema includes
node/schema/catalogue metadata, transaction/audit tables, the append-only
`jazz_global_changes` stream, and maintained-query state. The exact table set,
primary keys, and indexes are the
reference in §2.7.

### 2.7 Reference implementation: identity encoding & storage lowering

This section records the current reference implementation's identity and storage
layout. It is useful for implementers and debugging, but exact table names,
primary keys, and indexes are not the portable data-model contract. The layout
is covered by `schema::storage_lowering_declares_system_columns_by_shape`.

**Identity encoding.** Every UUID identity is exactly its 16 canonical bytes;
lexicographic byte order is the physical and semantic order. `TxTime` and the
authority-assigned `GlobalTime` use the same packed HLC representation: physical milliseconds in the high 46 bits
and a logical counter in the low 18. It can represent Unix milliseconds through
approximately year 4200 and 262,144 ordered positions per millisecond. On
logical exhaustion it advances physical time by one millisecond; only the final
packed position returns a typed clock-overflow (`INV-DATA-4`). Their unsigned
packed order is the canonical storage order. `TxTime` remains
an opaque ordering/version field: public row provenance exposes only physical
Unix milliseconds. UUID object identities retain their newtype encodings;
row authors use the native structured record
`{ account: UUID, identity: { issuer: String, subject: String } }`.
System rows use account `00000000-0000-0000-0000-000000000000`, issuer
`urn:jazz:system`, and the originating node UUID as subject. The internal
SYSTEM capability is not persisted as a row author. Node-local aliases live in `jazz_nodes` /
`jazz_schema_versions` and are rebuilt from those tables on recovery.

### 2.7.1 Settled history layout and canonical receipts

**Linear-history storage boundary (2026-09-29).** A node root that holds row
history (Core, relay and client stores on every adapter) declares the codec
family `jazz.history-version-current.v4` in its storage manifest, in addition
to the shared Jazz epoch-one profile. That family is the linear row-state
layout: one history record per accepted transaction holding the row state after
Core's merge, keyed `(branch_key, row_uuid, seq, tx_time, tx_node_id)` where
`seq` is the transaction's accepted `GlobalTime`, with no secondary index.
Pending records (a node's own uploads, and foreign writes a relay holds before
their fate) live in the same table with the same record layout and `seq = 0`,
so they sort before every accepted write of the row and are found by their
`(tx_time, tx_node_id)`; the batch that stores an accepted fate moves each of
the transaction's pending records to its key at the transaction's seq, and a
rejected fate deletes them. A history record ends, after `authored_columns` and the `counter_signs` bytes of a
patch's counter ops (SPEC 4 §4.3), with `seq`, the write's `base_seq` and
`base_pending` (SPEC 4 §4.6). Beside them: a
global-current record per row with `global_time` (the row's seq) and index
`by_seq (branch_key, global_time, row_uuid)`; an ahead overlay keyed
`(branch_key, row_uuid)`; and `_deletion` as an
ordinary nullable cell. No row state carries a timestamp used for merging.
The history images of one transaction are found through that transaction's
`jazz_tx_touched_rows` list (§2.8), not through an index: fate replay, relay
forwarding and settlement read the listed `(table, branch, row)` keys at
the transaction's seq (from its `jazz_transactions` record) and its
`(tx_time, tx_node_id)`, or at `seq = 0` while it has no accepted fate. Once
the list is released at settlement (§2.8), every reader already knows the row
it wants (a result member, a witness, a resent copy) and reads that one key. "The row at seq `S`" and "the row's writes after `S`" are a point read
and a range read of history (SPEC 4 §4.6). Recovery takes the transaction-clock
high-water mark from the last `jazz_transactions` key. Every history image,
global-current record and ahead-overlay record stores all four provenance
fields. An image takes `updated_by` from the write it applies, so it is the
author of the row's latest applied write (SPEC 4 §4.6). `created_by` and
`updated_by` are interned columns (Groove SPEC 2, "Interned columns and
dictionaries", codec family `groove.dictionary.v1`): each stores a 4-byte code
into the node-local `authors` dictionary, whose entries are the canonical
`RowAuthor` record bytes, so an image spends 5 bytes on its two authors
however long they are (the 1-byte nullable `updated_by` that omitted the
transaction's own author is gone with them). Inside the node the code is
the author: reads, IVM sources, queries and policies carry codes, and a policy
or projection that needs the author's fields (`$createdBy.account`) resolves
the code through the dictionary. Codes never leave the node: wire versions,
query results and every public row carry the full `RowAuthor`, resolved at
that egress. It has no `parents`, no
register tables, no shared deletion history, no `jazz_merge_heads`, no
`jazz_global_changes` and no parked parent edges. A root written by the DAG
layout (`jazz.history-version-current.v1`, alpha.54 to alpha.57) or by the
unreleased v2 (history and ahead-current `by_tx` indexes, no touched-row list)
or v3 (a `jazz_transactions.touched_rows` column) row layouts lacks the v4
family (v4 itself is unreleased, and its history key and merge fields
changed in place before release, without a new codec ID), so opening it fails at the manifest check, before any record is
decoded, with the typed `groove::storage::Error::UnsupportedStorageCodecs`,
which names the codec IDs the root lacks and the ones this build does not know.
There is no migration: whether old stores are refused, discarded and resynced,
or converted is an open question below. Auxiliary roots that hold no row
history (the server's account registry and catalogue-entry store) keep the
epoch-one profile unchanged. The paragraphs of this section and §2.8 that still
describe `parents`, the deletion register tables and `jazz_global_changes`
specify the retired v1 layout.

**Compact durable-index layout (alpha.60).** Node roots also declare Groove's
`groove.durable-index.v2` (Groove SPEC 2, "Durable index layout"): every index
entry of `by_seq`, `by_global_time` and the fk/user indexes is keyed by
a numeric index id plus the index columns written once, with only the primary-key
columns the index lacks after a `ff` separator, and an empty value. The branch
key is encoded once per entry (12 bytes for `01 00000000`). A node root from
alpha.58 or alpha.59 lacks the family and is refused at the manifest check with
the same typed error.

The authoritative identity of one immutable row version is exactly
`(PhysicalTableId, BranchKey, RowUuid, Layer, TxId)`. `Layer` is either content
or deletion; it is part of the identity even though a deletion is physically
stored in the shared deletion table. `PhysicalTableId` is a local storage
coordinate only, while `BranchKey`, `RowUuid`, and `TxId` retain their canonical
portable meanings. A parent is only a `TxId` within that same enclosing
table/branch/row/layer coordinate. Parent lists are strictly sorted and unique;
cross-coordinate parents are rejected rather than inferred or re-routed.
When a child arrives before its parent, the pending receipt durably carries the
child's full expected coordinate alongside that `TxId`; arrival of a
multi-version parent satisfies it only by an exact coordinate match. A
different row, branch, table, or layer rejects the pending child rather than
leaving an unconstrained causal edge behind. A deliberately partial
view-scoped transaction receipt is not proof of mismatch. This includes an
already-accepted partial child: its durable constraint survives reopen and
remains while parent fragments are incomplete. A complete parent receipt is
preflighted against the assembled existing and incoming versions before any of
that completion is persisted. An exact match clears the constraint for an
already-accepted child; a mismatch is a typed connection/repair error and does
not rewrite that child's immutable accepted fate. Pending children retain the
edge so the ordinary rejection-cascade machinery settles them after the parent
becomes complete. These preflight and post-persistence rules apply identically
to ordinary ingest, initial-reset bulk loading, and coalesced receiver batches;
bulk loading is not a weaker history-admission boundary.

`BranchKey` bytes use the frozen engine-owned codec in SPEC 11: a versioned,
length-delimited, strictly increasing `(column name, canonical typed value
bytes)` sequence, with no duplicate or empty names and no trailing or alternate
bytes accepted on decode. The typed value envelope and Groove payload must each
round-trip canonically. This is the only settled branch-key representation used
in history primary keys, shared deletion keys, current/index prefixes, reopen,
and rebuild; legacy serde/postcard shapes are never guessed. The first frozen
physical current-index identity is `by_physical_user_v1_<PhysicalColumnId>`;
its key starts with the canonical `BranchKey` followed by its user key. There
is no predecessor current-index layout decoder or migration path.

Accepted transactions, immutable version rows, and their atomically persisted
fate/durability are authority state. Current winners, visibility rows, global
change/index rows, and materialized views are derived accelerators: they are
discardable and must rebuild from accepted immutable history. Rejected foreign
versions never enter that history; an origin's retry payload belongs to a
separate local retry store. Tests pin the canonical branch bytes and rejection
of unordered, duplicate, and trailing forms in
`protocol::tests::branch_key_canonical_bytes_are_exact_and_reject_noncanonical_forms`;
branch-view, deletion, concurrent-winner, and recovery suites are the
accepted/reopen/rebuild receipts for the same coordinate.

**Lowered tables.** `lower_to_groove()` produces:

- _metadata_ — `jazz_nodes`, `jazz_schema_versions` (including durable physical
  and branch mappings), and `jazz_catalogue` (including the required active
  schema selection);
- _transaction/audit_ — `jazz_transactions` keyed `(time, node_id)`, with
  `jazz_pending_transactions` and `jazz_tx_provenance` beside it,
  `jazz_history_horizon`, and `jazz_rejected_transactions` (§2.8). Both open
  stages also declare the `authors` Groove dictionary (§2.8, `made_by`) that
  every stored author column is interned into;
- _per physical lineage_ — `jazz_physical_{id}_history`, keyed by
  `(branch_key, row_uuid, seq, tx_time, tx_node_id)` (`seq = 0` while pending), plus a per-lineage combined derived current
  row per exact branch key. The database has exactly one
  `jazz_deletion_history`, keyed by `(physical_table_id, branch_key,
  row_uuid, tx_time, tx_node_id)` and with a seek/index prefix
  `(physical_table_id, branch_key, row_uuid)`. The
  deletion record's `schema_version` is retained provenance, not a storage
  partition. Content rows use `schema_version` as a Groove descriptor
  discriminator, while deletion history uses a stable system descriptor
  (`INV-DATA-14`, `INV-DATA-15`, `INV-DATA-18`, `INV-DATA-21`);
- _change stream_ — the append-only `jazz_global_changes`, keyed
  `(physical_table_id, row_uuid, layer, global_time)` with physical-table and
  global-time indexes (`INV-DATA-19`);

### 2.8 Frozen transaction, version, and receipt layout

This is the epoch-1 layout decision for the canonical transaction/version
facts. It applies to the node's Groove records and to their replicated postcard
receipts. There is no alpha compatibility decoder or migration for an older
layout: malformed, trailing, and non-canonical bytes fail closed
(`INV-DATA-23`). Backend database/WAL files remain adapter-private, as specified
by Groove's storage epoch; this section freezes logical record and transport
bytes, not RocksDB SSTs, SQLite pages, or IndexedDB implementation files.

**Transaction record (`jazz.tx-record.v2`).** `jazz_transactions` holds only
what a node needs for as long as it keeps a transaction, so fate, seq and
durability reads never load anything that grows with the transaction or that
matters only while it is pending. Its fields are, in order: `(time: TxTime,
node_id: NodeAlias, kind, flags: U8, n_total_writes: U32, made_by: RowAuthor
interned into `authors`, fate,
global_time: Nullable<U64>, durability, user_metadata: Nullable<String>,
rejection: Nullable<jazz_rejection_reason>, permission_subject: Nullable<AuthorSubject>)`, keyed
`(time, node_id)` with the `by_global_time` index.
`TxKind` is `Mergeable=0`, `Serializable=1`; fate is `Pending=0`, `Accepted=1`,
`Rejected=2`; durability is `None=0`, `Local=1`, `Global=2` in
`jazz.transaction-durability.v2` (ch. 9); rejection reasons are
`ClientClockTooFarAhead=0`, `AuthorizationDenied=1`, `SerializationConflict=2`,
`CausalityViolation=3`, `Cascade=4`, and `MalformedCommit=5`.

- `flags` bit 0 says the stored `n_total_writes` is view-redacted; it is
  cleared when a complete payload arrives. Bit 1 says a `jazz_tx_provenance`
  record exists. Bit 2 says the permission subject is the author, and
  `permission_subject` is then null. Other bits are reserved and refused on
  read.
- `permission_subject` is the identity the writes were authorized as when it
  is not the author. Replayed and relayed units carry it, so a settled
  transaction keeps it; a set bit 2 with a non-null field is refused.
- `made_by` (here and in `jazz_rejected_transactions`) is an interned column:
  the record stores a 4-byte code into the node-local `authors` Groove
  dictionary (`groove.dictionary.v1`), whose entry is the canonical
  `RowAuthor` record bytes. The node interns the author when it writes the
  record; Groove allocates the code and writes a new entry
  in the same storage write as the first record that uses it; an entry never
  changes, and a code without an entry is corrupt storage, refused at open.
  Every read sees the full author, and codes never leave the node: receipts
  carry the full author.
- `rejection` is non-null exactly when fate is `Rejected`. Rejection reasons
  use a Groove payload enum: cases 0–3 have empty payloads; `Cascade` has one
  required `root: Tuple<U64, Uuid>`, and `MalformedCommit` has one required
  `message: String` (an empty message is allowed). Any other spelling is
  refused. The retry store `jazz_rejected_transactions` uses the same enum,
  required, with fields `(time, node_id, kind, made_by, rejection_reason,
  user_metadata)`.

This layout is covered by the `jazz.node-storage.v2` root profile (with
`groove.dictionary.v1` for the interned authors). Roots written with an
earlier layout lack those profile markers and are refused at manifest
admission, without migration or a physical epoch/wire bump.

Fate/global time and durability remain separate lattice observations:
accepted/global uses an authority `GlobalTime`, rejection has no global winner,
and a receiver never infers one from durability alone. A malformed or stale
receipt that happens to carry a global-time field with a rejection still cannot
make that transaction a content or deletion winner (ch. 3).

**Provenance record.** A transaction with `contribution_merge` provenance has
one `jazz_tx_provenance` record keyed like its transaction record, holding the
non-nullable provenance record. It is written once, in the batch that inserts
the transaction record, and read only when flag bit 1 is set; a set flag
without the record is corrupt storage. Provenance grows with the
transaction's branch writes, so the transaction record stays the same size
whatever the write count.

**Pending record.** An unsettled transaction (no global time and not
rejected) may have one `jazz_pending_transactions` record keyed like its
transaction record: `(time, node_id, base_snapshot, row_read_set,
absent_read_set, predicate_read_set)`, the last four nullable bytes holding
its serializable read evidence. It exists only when one of those fields is
non-null, and the batch that records the transaction's seq or rejection
deletes it. A settled transaction therefore keeps no read evidence; a stored
copy without it still matches a redelivery that carries it.

**History horizon.** `jazz_history_horizon` holds at most one record, `(id: U8
= 0, horizon: U64)`: the seq at or below which this store's history was
truncated. This release never truncates and refuses to open a store whose
horizon is not 0 (`TruncatedHistoryUnsupported`), so a later release can
start truncating without another layout change.

**Touched-row list.** The history rows this node stored for a transaction
are listed in the node-local table `jazz_tx_touched_rows`, one record per
transaction keyed `(tx_time: U64, tx_node_id: U64)` with the field
`touched_rows: Array<{physical_table_id: U64, branch_key: Bytes, row_uuids:
Array<Uuid>}>`, grouped by physical table and branch in ascending order with
strictly ascending, unique row UUIDs per group; empty groups and any other
order are rejected at decode. It is never part of the transaction record,
which is the transaction's replicated identity and is compared with incoming
copies, and never part of a receipt: the list differs between nodes and grows
as history arrives. It is written only when a node batch is applied, which
first adds every history row marked since the previous apply to its
transaction's list, extending what is stored; it does not depend on the
transaction record existing yet. It is a superset: a listed row whose
history image was never written or was later evicted is skipped on read, and
rejection deletes the list together with the rejected images. It costs about
16 bytes per row plus about 20 bytes per group and is read only to list the
transaction's versions, which reads every listed row anyway, so pending
history stays findable by transaction until its fate arrives without a
per-version index.

The list is released, that is deleted, by the node batch whose staged
`jazz_transactions` record shows a complete mergeable transaction accepted at
a seq (`kind = Mergeable`, `fate = Accepted`, `global_time` set, view-scoped
flag clear), provided every listed row is on the default branch. Nothing
re-sequences, rejects or completes such a transaction, so nothing needs to
enumerate its versions: a later reader knows the row it wants and reads the
exact key `(default branch, row, seq, tx_time, tx_node_id)` in the physical
table it names, and a resent or re-delivered copy is compared row for row at
the copy's coordinates, its write count already checked against the stored
record. Asking to list a released transaction's versions is an error
(`TransactionVersionsReleased`), never an empty answer. Serializable transactions
keep the list (complete serializable payloads list every write), as do
view-scoped ones (later fragments extend and settle the rows already held) and
any transaction with a row on another branch (a point read needs the branch).
A history write after the release comes from a re-ingest of the complete
payload, which marks every row again, so the release check always sees the
whole row set and writes no partial list. Releasing changes no record layout:
a store whose settled transactions still have lists reads them as before.

The pending record's four evidence slots hold serializable read evidence in the
`jazz.exclusive-read-evidence.v2` family, and only while it can still be
retransmitted. Serializable snapshot/read/CAS evidence belongs to the immutable
`Transaction` commit-unit payload and authority validation seam. A node that
authored or relays an `Serializable` transaction whose fate is still `Pending`
stores that payload's `base_snapshot`, `row_read_set`, `absent_read_set` and
`predicate_read_set` in these slots, so a unit rebuilt from storage after a
restart (outbox or relay recovery) is byte-for-byte the unit that was
committed. The batch that records a settled fate deletes the pending record;
the slots are not an audit or revalidation log. Every other row, and any
serializable row whose evidence v1 cannot represent, writes all four null, and a
missing snapshot still fails authority validation. Each non-null slot is the
Groove typed-record v1 bytes of one fixed descriptor led by a format byte:
`(format_v1 = 1, owner, global_base, local_base, dots[(time, node)])`,
`(format_v1 = 1, reads[(table, row_uuid, version_time, version_node)])`,
`(format_v1 = 1, reads[(table, row_uuid)])` and
`(format_v2 = 2, reads[(table, shape_id, query, binding_id, bindings,
aggregate_result?)])`, where `query` is the native query Postcard carrier,
`bindings` the canonical `jazz-binding-v0` preimage of `binding_id`, and
`aggregate_result` the canonical `jazz.aggregate-read-result.v1` bytes an
aggregate read observed (null exactly when the shape has no aggregate).
Decoders MUST reject non-canonical bytes, an unknown format byte (including a
v1 predicate-read slot), a missing, malformed or stray aggregate result, a
binding id that does not match its bindings,
read sets without a snapshot, and evidence on a `Mergeable` row, as corrupt
storage. Validation MUST still finish before lowering discards the evidence.
Reopen recovers the resulting fate and immutable versions, and MUST NOT
reconstruct serializable dependencies from parents or user metadata.

The optional audit fields have kind-specific meaning; their shared physical
slots do not make their semantics interchangeable:

- A `Mergeable` transaction carries row-version provenance and causal parent
  dots but has no serializable dependency/read-set contract. Canonical local
  authoring leaves `base_snapshot`, `row_read_set`, `absent_read_set`, and
  `predicate_read_set` null; their shared audit slots do not confer
  serializability if encountered on a mergeable receipt. An authority MUST NOT
  interpret either those values or mergeable parents as compare-and-swap
  evidence. Optional `contribution_merge` is non-causal, field-grained
  calculated-merge provenance, not a read dependency. It may also carry
  versioned branch-view copy evidence: exact target/base coordinates, source
  row, and source content version for a first inherited head overlay. That is
  authority-checked operation provenance, never a parent, history dependency,
  or serializability read.
- An `Serializable` transaction carries its table-bound compare-and-swap evidence:
  `base_snapshot`, point reads `(table, row_uuid, observed TxId)`, absent reads
  `(table, row_uuid)`, and predicate reads `(table, shape_id, canonical query,
  binding_id, binding values)`. The authority compares those dependencies and
  every written row's single parent against global current state. The table is
  part of each dependency identity; the same `RowUuid` in another table is not
  the same read or CAS target. These fields MUST NOT be discarded or inferred
  from version parents while a serializable commit is being validated.

For example, concurrent mergeable edits to `todos/r1` may each name the prior
transaction as provenance and later merge per column; neither asserts that the
prior transaction is still current. By contrast, a serializable update that read
`todos/r1@T1`, proved `todos/r2` absent, and evaluated predicate `P(binding B)`
commits only if `r1` is still at `T1`, `r2` is still absent, and the bound
predicate output is unchanged at authority validation. A write to
`projects/r1` cannot satisfy or conflict with the `todos/r1` dependency merely
because the UUID bytes match.

**Version/provenance record.** Content history positions `0..=9` are
`(branch_key, row_uuid, tx_time, tx_node_alias, schema_version_alias, parents,
created_by, created_at, updated_by, updated_at)`, followed by declared
`user_{column}` cells in application declaration order. The deletion relation
adds `physical_table_id` at position 1 and ends with `_deletion` at position 11;
it has no user cells. The replicated `WireRowRecord` positions are
`(row_uuid, created_by, created_at_ms, updated_by, updated_at_ms,
nullable _deletion, user cells...)` (`JVRR` version 3, as in version 2; version 1 also had
`parents` at position 1). A version is content iff `_deletion` is
null, otherwise it is the deletion/register layer. Parent references are the
strictly increasing lexicographic sequence of `(TxTime, NodeUuid)` pairs;
duplicates and insertion-order spellings are rejected on receipt. This makes a
parent set one deterministic byte sequence while leaving causal DAG semantics
unchanged.

The optional calculated-merge provenance in transaction position 10 has its
own frozen Groove records. `ContributionMergeStorageRecord` is
`(source branch-key bytes, target branch-key bytes, substitutions[])`;
each substitution is `(target coordinate, source dots[])`; each dot is
`(tx_time: u64, tx_node: UUID, coordinate)`; and each coordinate is
`(branch_key bytes, physical_table_id: u64, row_uuid: UUID, merge aspect,
component)`, where merge aspect is `Content=0`, `Deletion=1` and the component
registry is permanently ordered `column=0`, `operation=1`, `register=2`.
Column components contain exactly `physical_column_id: u64`,
operation components contain `(physical_column_id: u64, identity bytes)`, and
the register component has an empty payload. Substitutions and source dots use
their canonical sorted/deduplicated order. These records explain contributed
field origin only; they add neither causal parents nor serializable dependencies.

Derived global-current content positions `0..=10` are `(branch_key, row_uuid,
tx_time, tx_node_alias, schema_version_alias, parents, created_by,
created_at_ms, updated_by, updated_at_ms, nullable global_time)`, followed by
the declared user cells. The deletion-current record appends `_deletion` at
position 11 and has no user cells. `jazz_global_changes` positions `0..=7` are
`(physical_table_id, branch_key, row_uuid, layer bytes, global_time, tx_time,
tx_node_alias, nullable deletion event)`. These current/change records are
derived indexes and replay receipts over immutable history; they MUST be
reproducible from accepted history plus transaction fate and MUST NOT become a
second authored fact format.

**Portable identity and time.** `NodeUuid`, `RowUuid`, and
`SchemaVersionId` are raw canonical 16-byte UUIDs on the wire; local aliases
never escape. Persisted row and transaction authors use the native structured
record `{ account: UUID, identity: { issuer: String, subject: String } }`.
The process-local whole-author intern never escapes. Where a canonical author
text is required by an internal API, its account-bearing spelling is
`[accountUUID, issuer, subject]`; this is not the row payload encoding.
System provenance preserves the originating node through forwarding and reopen;
it is not transport admission or permission authority. Transaction and
global times are unsigned packed HLC `u64`s (46 physical-millisecond bits then
18 logical bits); row provenance emits only physical milliseconds and restores
the logical counter as zero. The authoritative HLC/UUID comparison is also the
winner tie-break order. Content and deletion winners are derived independently;
accepted versions update global-current state, while pending/rejected versions
never become a global winner.

**Current-winner and replay rule.** A row-version receipt is immutable history;
fate and durability updates never rewrite its authored provenance. For each
exact `(physical table lineage, branch key, row UUID)`, content and deletion are
separate winner registers. Only an `Accepted` transaction with an authoritative
`GlobalTime` participates in global-current selection. Within one layer the
candidate wins if it directly names the open winner as a parent; otherwise
concurrent candidates use the greater `(TxTime, NodeUuid)` tuple, with UUID
comparison in canonical wire-byte order. `GlobalTime` establishes authoritative
acceptance/progress, not the row-conflict tie-break. A deletion winner does not
erase content history, and a later restore/delete-register event changes only
deletion visibility. Pending,
rejected, local-only, view-scoped-incomplete, or malformed facts may
be retained for their stated purpose but cannot be promoted into a global
winner by replay or reopen. Replaying an identical receipt is idempotent;
conflicting bytes for an already named transaction/version fail closed.

Worked example: accepted content `C1@G10` and accepted deletion `D1@G11` remain
the independent content and deletion winners, so the row is hidden while `C1`
remains historical truth. An accepted restore `R1@G12` becomes the deletion
register winner and reveals `C1` again unless a later accepted content version
wins the content layer. A concurrent pending content `C2` never displaces `C1`,
even if its local `TxTime` is greater; after an accepted fate assigns `G13`, it
may become the content winner without changing the deletion-register winner.

**Receipt envelope.** Semantic `SyncMessage` and `WireFrame` values serialize
with postcard in declaration/variant order. Both sender and receiver must run
the same fully fallible `VersionRecord` validator before postcard encoding or
before any infallible semantic accessor. That validator decodes the UUID,
parent tuple array, both canonical authors, both timestamps, deletion tag, and
every declared user field; it recreates the complete Groove record and requires
exact raw-byte equality (including full consumption). `created_by` and
`updated_by` must equal the bytes returned by `AuthorSubject::canonical`, not
merely parse to the same JSON value. Outbound immutable records are rejected,
not repaired; sorting/deduplication is permitted only at birth in
`VersionRecord::encode`. A decoder then re-encodes the semantic carrier to
require byte-for-byte postcard equality.
`VersionRecord::new` remains a public untrusted constructor, so every node
semantic ingress repeats whole-carrier validation before accessor-based
filtering, parking, staging, policy evaluation, or mutation. This includes
Core commit authority and local relay paths, local serializable finalization, view and
authorization-view application, and row-version repair. Multi-bundle view and
repair frames are preflighted in full: one bad later receipt leaves no partial
transaction, history, clock, or view mutation.
Consequently it rejects trailing bytes, overlong/alternate varints, invalid
discriminants, malformed UUID/deletion/parent shapes, non-canonical authors,
unsorted or duplicate parents, and malformed carrier runs before storage/replay,
and none of these failures may panic. The hard-coded accepted/global fate receipt
in `wire::tests::transaction_fate_receipt_has_one_canonical_postcard_spelling`
is both semantic-to-bytes and independent bytes-to-semantic coverage; the test's
durability-tag mutation is a planted sensitivity check. Reopen and replay
receipts for accepted, rejected, concurrent content/delete, and view-scoped
payloads remain covered by the cited invariant tests below.

**Explicit non-goals and follow-on #2036 work.** This decision does not promise
mixed-schema wire compatibility, a persisted-storage migration, physical backend
file interchange, a public raw-record API, or a format for open transactions.
The remaining #2036 work is (1) independent golden fixtures for every
transaction/history Groove record rather than the first fate receipt, (2) a
cross-adapter corpus for accepted/rejected/concurrent/delete and view-scoped
reopen/replay, and (3) an adversarial corrupt-store matrix for every retained
transaction/version field. Those are intentionally not claimed complete by this
first layout-freeze slice.

### 2.14 Subsumed table-first row-history notes

The former top-level row-history and row-history-engine notes are now part of
this chapter's model instead of a separate alpha archive. A logical row is
identified by `RowUuid`; application columns and engine-managed metadata are
stored in one flat row/version record; and current reads are served from compact
visible/current state rather than by scanning history. Retained history remains
the source for replay, sync, deletion/restore, and historical reads, while the
visible/current surfaces are derived indexes over that history.

The old alpha wording around reserved `_jazz_*` fields maps to the typed identity
and column-class model here: stable row identity, transaction identity, authorship
or `made_by`, parents, deletion state, durability/fate observations, branch key or
schema context, and implementation metadata are engine-owned facts, not
application columns. Catalogue rows stay on the schema/lens catalogue lane
(ch. 10); they are not ordinary user rows even though they reuse the same storage
and sync machinery.

## Open Questions

- 🔶 [#1758](https://github.com/garden-co/jazz/issues/1758) — Canonical authorship and node identity.
- 🔶 [#1777](https://github.com/garden-co/jazz/issues/1777) — Mixed-version descriptors and visible-row encoding.
- 🔶 [#3281](https://github.com/garden-co/jazz/issues/3281) — Stores written by the DAG history layout (`jazz.history-version-current.v1`) are refused at open. Should Core and relays convert them, and should clients discard and resync (losing unsynced pending writes) instead of surfacing the refusal?
