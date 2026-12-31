# jazz — Specification · 10. Schema evolution: lenses & migrations

## Overview

Multiple schema versions coexist in one database, and migration lenses translate
between them without rewriting history. This is one of jazz's most novel
properties. This chapter defines the catalogue, shared physical storage,
authored-schema writes, and lens-projected reads. It builds on schema
identity (ch. 2), history winner selection (ch. 4), and the catalogue sync lane
(ch. 8).

Invariant digest:

- `INV-LENS-1`: A published `SchemaVersion` MUST have `schema.id == schema.schema.version_id()`; every non-genesis schema MUST be admitted in one catalogue operation with its lineage-defining lens before it is known or writeable.
- `INV-LENS-2`: A published `MigrationLens` MUST have `lens.id == lens.content_id()` and both `lens.source` and `lens.target` MUST be known `SchemaVersionId`s; `content_id()` MUST hash the canonical lens payload, and the durable/wire form MUST reconstruct rather than store that derived id.
- `INV-LENS-3`: Catalogue mutation messages MUST be accepted only from catalogue admin identity and MUST reject non-admin authors.
- `INV-LENS-4`: Every stored content/register history row MUST carry a schema-version alias, and every wire `VersionRecord` MUST expose the full `SchemaVersionId`.
- `INV-LENS-5`: Unknown-schema commit units MUST park without ingesting a transaction and MUST drain when the corresponding `SchemaVersion` catalogue value arrives.
- `INV-LENS-6`: Unknown-schema shape registrations MUST park and MUST register only after the named schema-version catalogue value arrives.
- `INV-LENS-7`: A deployment MUST NOT make any schema or permissions current, and a running store MUST NOT switch its current schema: a deployment admits its schemas and publishes a bundle, and a store's schema is installed when it opens (a legacy server store starts under the permissions revision it recorded; no new revision is written). Sessions write by the bundle they pin to.
- `INV-LENS-8`: Durable catalogue schemas, lenses, the current schema, schema-version aliases, and physical mappings MUST survive node restart; installing an authority snapshot MUST preserve the node-local storage identity of an already-open schema so pre-snapshot local writes remain addressable.
- `INV-LENS-9`: Publishing a non-genesis schema and its lineage-defining lens MUST durably stage the complete ordered bundle, keep it invisible while every physical table and schema variant is registered, then durably activate it before acknowledging or draining parked work; one activation batch MUST replace its durable pending obligation with the schema, lens, physical mapping, and active receipt; reopen MUST resume staged activation idempotently.
- `INV-LENS-10`: New local writes MUST retain the store's current schema as their schema discriminator and resolve storage through that schema's durable physical mapping.
- `INV-LENS-11`: Incoming commit units MUST retain their authored schema discriminator and resolve storage through that schema's durable physical mapping, even when the store's current schema is another one.
- `INV-LENS-12`: Natural lens reads MUST select winners from the shared physical lineage before projecting rows into the requested schema.
- `INV-LENS-13`: Natural lens projection MUST apply supported operations deterministically in both directions and MUST reject unsupported transformations.
- `INV-LENS-14`: For every non-rejected natural lens delta sequence, translating then applying MUST equal applying then translating for all known schema materializations.
- `INV-LENS-15`: `ShapeId` MUST include the authored `SchemaVersionId`; identical canonical query bytes against different schema versions MUST produce different shape ids.
- `INV-LENS-16`: A commit unit MUST NOT be rejected or rewritten solely because its authored schema differs from the current write schema.
- `INV-LENS-17`: TransformColumn MUST be accepted only when its transform key is registered as bijective and canonical-equality-preserving.
- `INV-LENS-19`: Policy evaluation under lenses MUST translate data into the pinned permission evaluation schema and MUST NOT translate policy bundles.
- `INV-LENS-20`: Published physical lineages and authored schema variants MUST NOT be automatically garbage-collected.
- `INV-LENS-21`: A compatible table rename MUST retain its `PhysicalTableId`; deletion history and combined-current state therefore continue under that id without copying, rewriting, or rescanning unrelated lineages.
- `INV-LENS-23`: A store MUST be reopened only by the storage format it was written in (`_jazz_format`); another format, an unstamped or damaged file, or a pre-SQLite store MUST be refused with a typed error, the file left unchanged.
- `INV-LENS-25`: The deploy catalogue MUST be the store's typed catalogue tables (§10.2), written in the same transaction as the admission they describe. A change that fails leaves no rows; nothing is recovered from blobs or replayed on open; permissions revisions a store recorded before are kept and read.
- `INV-LENS-22`: A content version's explicit authored-column presence MUST be stored only as a nullable, strictly increasing array of nonzero local `PhysicalColumnId`s; the exact authored schema/table mapping converts it to or from logical wire names, and malformed or unmapped ids MUST fail before any derived current row is persisted.
- `INV-LENS-24`: A stored table or column name MUST never be reused for another logical column; only a compatible re-addition keeps its predecessor's identity (§10.7).

## Details

### 10.1 The model

Schema evolution is modeled as immutable catalogue data plus explicit
translations between versions. A `SchemaVersion` names one content-addressed
schema snapshot. A `MigrationLens` names a pure, deterministic translation
between two `SchemaVersionId`s, so old and new materializations can coexist while
presenting a coherent view to readers and writers. Incoming commits retain the
schema in which they were authored; translation happens when a read requests a
different schema, not while history is ingested.

Each lens is bidirectional: it defines behavior in **both** directions, forward
for old→new and backward for new→old. A direction may instead be declared as
`RejectSourceDelta`, which refuses that explicit projection rather than
producing a translated value. It does not reject a commit merely because its
authored schema differs from the write pointer (§10.4). Publishing a schema or a
lens **never rewrites existing history**. Rows remain in the version where they
were authored, and translation happens at read time (§10.5).

Identity is content-addressed. `SchemaVersionId = JazzSchema::version_id()`
(ch. 2), and `MigrationLensId = lens.content_id()`. The lens id hashes a
canonical byte encoding of the source id, target id, declared table lenses,
ordered lens ops, and recursively tagged default values. The durable catalogue
and postcard wire form contain that bounded canonical byte blob, not a separate
`MigrationLens.id` field; decoding reconstructs the id from the payload, making
a mismatched durable lens identity unrepresentable (`INV-LENS-1`, `INV-LENS-2`).

### 10.2 The catalogue

#### Catalogue tables (SQLite engine)

A store's catalogue is SQLite rows in the store file, beside the rows they
describe (`crates/jazz/layers/db/src/catalogue.rs` and `names.rs`). There is
no catalogue blob, snapshot or recovery log, and nothing is replayed on open:
what an open needs is read back from its own rows.

| Table                  | Key                     | Holds                                                                                                                                                                                      |
| ---------------------- | ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `_jazz_versions`       | `n`                     | each admitted schema version, in admission order, and on a replica the names digest its authority confirmed (`confirmed`, §10.7)                                                           |
| `_jazz_names`          | `(n, tbl, col)`         | the stored table and column each version's names resolve to                                                                                                                                |
| `_jazz_stored_columns` | `(tbl, col)`            | each stored column's value type and backwards default                                                                                                                                      |
| `_jazz_lens_cells`     | `(tbl, col, since)`     | stored columns a lens fills in rows written by versions that do not name them                                                                                                              |
| `_jazz_schemas`        | public schema hash      | each structural schema (policies cleared) as canonical JSON, the version `n` it was admitted as (`NULL` until admitted) and `published_at`                                                 |
| `_jazz_lenses`         | `(source, target)` hash | each published migration's forward transform as canonical JSON, with `published_at`                                                                                                        |
| `_jazz_permissions`    | `revision`              | every permissions revision: the write schema it selects, its per-table policies (defaults omitted) as canonical JSON, `published_at`, and once activated `activated_seq` and `read_digest` |

Definitions are immutable and stored whole as canonical JSON text (object
keys sorted, no whitespace), so SQL can read them with `json_each`; decisions
about them (admission, publication time, activation) are real columns. A
replica's current permissions revision is the highest; its parent is the one
before it. Every revision is kept. A server's store has no revisions: its
sessions are governed by the bundle they pin (SPEC 8), never by a current
schema.

`Db::apply_catalogue(CatalogueChange { put, admit })` writes new
definition rows and admits versions with their lenses in one savepoint: a
change that fails leaves neither rows nor in-memory state behind. A change
cannot make a schema current: there is no operation that does. A server deploy computes that change from
the stored rows (`prepare_catalogue_change`) and applies it in one
transaction, so a deploy is never half written. A deploy only puts and admits
(the store's first version included); it never activates (`INV-LENS-7`). Admitted versions are
immutable: a deploy that gives an admitted version a new incoming lens is
refused and must publish a new convergent target instead. Lenses are needed
only at admission, because the cells they produce are persisted in
`_jazz_lens_cells`.

On open, a store makes the head revision's write schema (with its policies)
current; with no revision yet (every server store) it opens under the lowest
admitted version, and a store with no catalogue at all under the schema it
was given. The server's
HTTP catalogue index (schema hashes, lenses, permission bundle ids) is
rebuilt from these rows; a permission bundle id is a version 5 UUID over the
bundle's canonical JSON, chained to its parent revision.

The storage format is `jazz::format::STORAGE_FORMAT`; a layout change bumps
it. The pinned corpora `sqlite-storage-v1` and `server-data-dir-v1` read the
current layout back.

Schema evolution is coordinated through the catalogue, which serializes
publication and active schema changes under administrative authority. Catalogue
mutations travel as admin-gated
`SyncMessage::{PublishSchemaWithLens, PublishLens}`
messages with `CatalogueAck` replies; a non-admin author is rejected
(`INV-LENS-3`). `AuthorSubject::SYSTEM` is the catalogue admin.

Exactly one database-wide catalogue sequencer assigns a dense monotone
`CatalogueSeq`. Core owns this sequencer; clients and local relays never assign catalogue
sequence. Authenticated publication requests are evaluated at Core. Catalogue
sequence is an administrative ordering domain, not a Jazz data transaction and
not branch-branch-local row causality. A receiver parks an envelope whose earlier catalogue
sequence or active source schema is missing. The same sequence with different
canonical content is fatal catalogue corruption, not first-arrival wins.
Validation happens before consuming sequence. If a sequenced operation must be
abandoned after assignment, the sequencer emits a replicated tombstone for that
slot so Active/tombstoned catalogue order remains dense.

The database lineage records one durable **genesis schema** at creation. Genesis
is not whichever schema a replica happens to supply at open: a joining replica
must install the durable genesis plus the ordered active catalogue chain before
accepting pointers or data. Genesis's local physical mapping is allocated during
database bootstrap and it is the only schema that has no lineage-defining
parent lens. Every other schema enters the
catalogue through one `PublishSchemaWithLens` bundle. The bundled lens MUST
target the bundled schema and source an already-admitted schema. The bundle
also carries exhaustive, explicit new-table and dropped-table declarations;
those declarations and the lens table endpoints MUST partition the source and
target table sets without duplicates or omissions. A standalone unknown
`PublishSchema` is invalid, and a later standalone `PublishLens` may add a
cross-lens but cannot redefine a schema's physical mapping.

The same ordered catalogue chain is part of a downstream view's reproducible
input closure (ch. 8 §8.4.1). A receiver must not treat a subscription's read
schema as an unproven local label: it parks canonical facts until it has the
active authored schema and every ordered lens needed to project to that read
schema. Catalogue sequence establishes the only permitted projection order;
receiving a later schema or a terminal cache does not authorize skipping a
missing predecessor.

Strict node recovery rejects a caller-supplied schema absent from the durable
catalogue. A partial client replica may first discover an admitted durable schema
and recover under that schema so its authenticated upstream connection can start.
The requested application schema remains unadmitted: reads fail closed and view
registration cannot author its lineage until an authority catalogue supplies it.
An offline or unpublished target therefore cannot silently read using the old
schema. Closing during this interval preserves the old catalogue, local rows,
and pending writes. Recovery does not replace the durable genesis or manufacture
physical mappings from the requested schema. This also applies to persistent
backend replicas opened with complete-history attribution; strict serving-node
opens retain their existing recovery contract. A remote read begun during this
interval waits for the authenticated upstream's first full catalogue snapshot,
then rejects if the requested schema is still absent. The serialized read's
existing coverage deadline also bounds this admission wait. Local reads, retained
prepared-query reads, point reads, subscriptions, and mutation admission do not
fall back to the recovered schema. Cancellation releases the read's wait;
shutdown, upstream failure, and disconnect resolve it with an error. Replacement
connections own a new admission attempt, so late activity from an older
connection cannot resolve that wait. Discovery uses a requested-schema point
lookup, and only a miss needs the genesis-kind prefix and genesis-schema lookup;
ordinary recovery still validates the entire durable catalogue once.

A host-authenticated application session, or relay with one explicitly admitted
session scope, receives the same full application catalogue snapshot before its
first query that ordinary view delivery already sends. This is application-wide
schema/lineage/physical-identity metadata, including policy expressions present
in schema payloads; it does not carry application rows or grant row access.
A generic relay with no admitted session scope gains no eager catalogue delivery.
Authentication, application routing, and source catalogue readiness precede this
announcement. An owner itself awaiting requested-schema admission must also wait
for a validated snapshot from its current upstream before announcing its
recovered catalogue to a downstream foreground; otherwise
it could incorrectly reject that foreground's same requested schema as absent.
A validated snapshot missing the requested schema is still forwarded so the
foreground can reject explicitly. This failed initial admission does not wait
for a future publication on an idle connection; after publication the caller
reconnects or reopens to make a new admission attempt. Transient send backpressure retains the
unannounced snapshot for retry. This eager application-session delivery occurs
only before its first accepted snapshot on a physical connection. Resuming a
cursor clears only its catalogue-announcement marker, so unchanged metadata is
still delivered once and subscription resume state remains intact. Later changes continue
to accompany ordinary view delivery. Idle session ticks do not clone or hash the
full catalogue. Trusted authority/backend links retain continuous propagation.

A joiner with no local lineage
installs the authority's genesis record, then replays the dense Active/tombstone
catalogue chain, then applies pointers and data; it never manufactures genesis
from its preferred client schema.

The pre-sequence request has its own content-addressed identity, distinct from both
`SchemaVersionId` and `MigrationLensId`. Its canonical digest covers catalogue
schema, lens, and the sorted exhaustive new/dropped table declarations, but not
the later assigned `CatalogueSeq`. The sequencer wraps that request in a
committed sequence envelope. An exact envelope replay is idempotent; an exact
request retry is deduplicated before assigning a second slot. A new
`PublishSchemaWithLens` request always rejects a target already reserved by an
earlier request. A separate `PublishLens` operation is the only way to add an
agreeing cross-lens. Reusing a request id, sequence, or target for different
canonical content fails before id allocation, registration, or durable mutation.

A store's current write schema is the one it was opened under (or, for a
server, its genesis; sessions write by the bundle they pin). Core ships with
its backend, so a new deployment's schema, permissions and migrations take
effect when the store opens, never by a runtime switch (`INV-LENS-7`).

A commit unit or shape registration that names an unknown schema version cannot
be interpreted yet, so it **parks** as a catalogue orphan. The orphan drains
only after the complete schema-and-lineage bundle is durable and its Groove
variants are registered (`INV-LENS-5`, `INV-LENS-6`, ch. 8). There is no
partially-known or provisionally writeable schema state.

An incoming parked commit unit is link-delivery state, not a decoded
transaction/history row. If the receiver restarts before its schema lineage is
active, reconnect re-delivers the unchanged canonical commit unit; it parks
again until activation and then ingests/projects exactly once. Restart never
uses the caller schema to decode the unavailable unit, and a retransmit with
the same `tx_id` but different canonical content fails as a conflicting commit
unit.

Child schema bundles whose dependencies are not
Active park durably across reopen. They retry after each activation, in
catalogue order; a transient missing dependency is not a terminal rejection and
never exposes the pointer early.

Activation is a single durable state transition. Its batch removes the pending
lineage envelope while recording the immutable staged payload, schema, lens,
physical mapping, and active sequence receipt. The retained staged payload is
the canonical witness for the active receipt; it is not a live retry queue. A
crash before that batch leaves only retryable pending/staged evidence and no
active receipt, while a crash after it leaves only the complete active bundle.
For example, if an A-authored unit parks
until the A→B publication arrives, the successful activation drains and
projects that unit once. A reconnect that retransmits the same unit after reopen
must observe the already-active lineage and retain one history/current result,
never a second projection or a stale pending activation.

### 10.3 Shared physical storage

This section and its physical-identity manifests describe the retired Groove
engine. On the SQLite engine, versions share stored tables and columns
through `_jazz_names`, and identities are name-based (§10.7).

Physical storage preserves the version under which data was stored. Every stored
content/register row carries a `schema_version` ref, represented locally as a
node-local `SchemaVersionAlias` resolving to the wire `SchemaVersionId`.
Compatible schema versions share the `PhysicalTableId` established by their
published lenses while retaining distinct Groove descriptor variants
(`INV-LENS-4`, ch. 2).

Each physical lineage has one stable Groove field catalogue derived from its
`PhysicalColumnId`s. A content row carries its local `SchemaVersionAlias` as
its descriptor discriminator; the surrounding physical table and that
alias select the row's descriptor. The alias, its schema mapping, and the
descriptor registry are durable local storage state and are recovered before
any payload is decoded. They never appear in a public value or on the wire.
An alias or mapping remains retained while any retained history, current row,
branch-local row, snapshot, or rejected payload can name it.

Every content-history row also has nullable `authored_columns` metadata. When
present, its sole durable spelling is a Groove `Array<U64>` containing strictly
increasing, nonzero local `PhysicalColumnId`s. It is not JSON-in-bytes, a
logical-name payload, or an alternate serialized collection. The same typed
field is copied into derived ahead/global content-current carriers only after
resolving every id through the row's exact authored schema and logical table;
zero, noncanonical order, type mismatch, or an absent mapping fails closed
before the derived write. `None` is the deliberately conservative
legacy/lens-payload fallback: every present cell is treated as authored.

`VersionRecord` remains portable and carries logical authored column names.
Local authoring and incoming wire ingest map those names to the receiving
node's physical ids; exporting a stored row maps the ids back through its
stored schema/table mapping. A compatible `RenameColumn` therefore retains one
physical id while `v1.title` and `v2.name` remain their respective authored
wire names. This epoch intentionally does not accept the former JSON-in-bytes
storage spelling.

Contribution-merge provenance is likewise logical on the transaction/wire
surface, but its durable `jazz_transactions` coordinate is a standard Groove
record with nonzero `physical_table_id: U64` and a permanent component enum:
`column` has tag 0 and the one-field record `{ physical_column_id: U64 }`,
`operation` has tag 1 and `{ physical_column_id: U64, identity: Bytes }`, and
`register` has tag 2 and an empty record. The field order and enum tags are
durable. The storage boundary resolves a logical `(table, column)` to those
local ids when writing and resolves the ids back to the active logical
spellings when reading. Compatible table and column lens renames retain the
same ids; recovery consults retained mappings when the active spelling has
changed.

An operation identity is strategy-owned rather than opaque provenance:
`Counter` uses exactly an empty `identity`, while `GSet` uses exactly the
canonical one-field Groove record `{ element: <the declared array element
type> }`. The receiving node validates the table/column ownership, content
layer, merge strategy, enum tag, payload shape, and canonical identity bytes
at remote admission and again while reopening durable state, before any
derived mutation or resident state. Zero, unknown, ambiguous, malformed,
trailing, or noncanonical contribution payloads fail closed. This is local
storage identity only: API and wire records never expose physical ids or a
private postcard contribution encoding.

Jazz registers a schema variant and every projection needed for its logical
views before activating a catalogue bundle or accepting a row under that
alias. Variant registration is append-only: extending a lineage with a new
descriptor or projection case neither changes the identity or output
descriptor of an existing lowered plan nor resets its active subscriptions.
Each projection case either emits the declared logical row or deliberately
`Ignore`s a variant that cannot supply the projection; an unregistered variant
is a configuration error. This is the only boundary at which opaque physical
variant rows become logical Jazz rows (ch. 14).

Physical secondary indexes are append-only for a lineage. A schema may use an
index only when it declares the corresponding logical index, but dropping that
declaration does not remove the physical index. Adding an index for an
existing physical column registers and backfills it across retained variants
before the schema bundle becomes Active. A variant missing an indexed field
contributes no entry; later compatible variants extend the same physical index
rather than creating a schema-version partition.

Publishing a non-genesis schema first derives its complete physical mapping
from the bundled lineage lens: compatible unchanged/renamed tables and columns
reuse source physical ids; added tables, added/copied columns, and incompatible
column epochs receive fresh ids; dropped entities simply have no target logical
mapping. Schema, lens, local alias, mapping, declarations, and catalogue
sequence are first committed durably with state `Staged`. Staged definitions
are invisible to schema APIs, write-pointer updates, writes, shapes, and commit
admission. Jazz then idempotently builds or rebuilds all physical tables,
indexes, row-layout variants, and projection cases. Only after that succeeds
does a second durable catalogue transaction mark the bundle `Active`. Reopen
resumes activation of staged bundles deterministically before exposing the
node. Only `Active` causes acknowledgement or parked-work drainage
(`INV-LENS-9`). IDs allocated by a staged bundle are never reused, including
after failed activation; this makes retry/reopen registration safe without
rollback exposure. The legacy logical `(table, schema-version)` registry
`jazz_partitions` no longer exists; durable `jazz_schema_versions` mappings are
the complete reopen input.

A valid subscription whose registered shape awaits catalogue activation stays
pending; absence of the active schema is not a permanent query rejection. The
serving connection retains the usage-site handle and its admitted immutable
session snapshot, then resumes ordinary subscription admission when the shape
becomes available. Unsubscribe or connection closure retires that pending
request. Pending requests are bounded by the existing per-peer registration
count and aggregate registration-byte budget; exceeding these bounds is a
protocol error, not silent eviction. Malformed or unsupported shapes still fail
explicitly. For example, Bob's query opened against a schema draft returns no
rows before its lineage lens is activated, then resolves through the same
subscription after activation without requiring Bob to retry it.

`jazz_schema_versions.physical_mapping` is one typed, exact-consumed **v1**
binary payload, not JSON or a Rust-layout serialization. Its v1 payload-enum
introduction ordinal is always a little-endian `u32`, including values below
256; no alternate physical-mapping version or narrow-ordinal compatibility
decoder exists. It canonically orders
logical table names, column names, registry column ids, nested occurrence paths,
and variant fields; malformed UTF-8, duplicate/out-of-order keys, unknown format
versions, truncation, and trailing bytes fail closed at catalogue recovery.
Each immutable publication carries an authority-allocated
`PhysicalIdentityManifest`. `GlobalPhysicalTableId`,
`GlobalPhysicalColumnId`, and `GlobalPhysicalEnumVariantId` are permanent UUID
identities. The authority constructs a publication from the active source
publication plus the proposed schema and lens while replaying every active,
staged, and parked durable manifest as issuance history: mapped entities retain
UUIDs and genuinely new tables, column epochs, and recursive enum variants
receive fresh UUIDs absent from that entire history. There is no separate
allocation protocol or retirement ledger: retained historical schema mappings
and parked/staged publication payloads are the canonical reservation set.
Names, documentation,
structural paths, authored positions, and source order are lookup coordinates,
never identity; same-shaped siblings therefore remain distinct. Canonical
manifest bytes participate in the publication content id and travel in lineage
publications, while the authority snapshot carries the genesis manifest.

An identity is never returned to an allocation pool. A dropped table or column,
an incompatible replacement epoch, and every enum UUID recursively beneath it
are permanently retired: a later new table, column, or enum occurrence MUST
receive a UUID absent from every preceding durable or reserved manifest, not
merely from its immediate source manifest or the currently mapped target paths.
Only the exact compatible mapped coordinate may retain its UUID (including the
shared prefix of its recursive enum occurrences).

A pure rename of a physically compatible column retains its UUID. Any
incompatible epoch (changed value representation, merge strategy, or
non-additive structural shape) MUST receive a fresh `GlobalPhysicalColumnId`;
activation and recovery reject a publication that either changes the former or
reuses the latter. A pending publication whose source has not arrived is still
validated for its exact content id, manifest coverage, UUID uniqueness, and
structural bounds; when the source does arrive, its source-to-target identity
evolution is validated before the pending receipt can stage or activate.

The stored `PhysicalTableId` and `PhysicalColumnId` `u64` values are only
node-local compression aliases below the semantic layer. Nodes may allocate
different aliases or receive publications in different network orders and must
still converge on the same global UUID manifest. Before activation and before
dependent rows can be decoded, Jazz rejects nil UUIDs, duplicate UUIDs, missing
or extra descriptor coverage, and any mapped identity that changes across an
evolution. Durable enum registry vectors bind local tags to permanent enum
variant UUIDs; authored ordinals select entries in a schema but do not identify
them. A binding may retain introducing schema/position solely as ordering and
diagnostic provenance so an established append-only local tag prefix survives
reopen; UUID alone defines equality, descriptor spelling, recursive parent path,
collision detection, and cross-node identity. There is intentionally no legacy JSON reader or in-place migration for
this pre-freeze format.

This freeze covers authority allocation, publication/snapshot transport,
durable physical-mapping encoding, and activation validation. The remaining
#2037 server-catalogue work is operational ownership and rollout of this same
publication contract; it may not introduce a second allocator or a node-local
semantic identity. Lineage retention and compaction preserve the UUID manifest
of every retained publication.

Once activation begins, any registration or Active-marker failure puts the node
in a fail-stop catalogue state: it must not continue serving against the
temporarily installed in-memory schema. Reopen resumes the durable Staged
bundle idempotently and either reaches Active or fails closed again.

Admission validates the entire logical bundle before staging: related source/target
table endpoints are unique and exhaustive with the explicit new/dropped sets;
the ordered ops reproduce each target descriptor exactly; `RenameTable`
payloads agree with their enclosing endpoints; no rename/copy/add collision is
ambiguous; and physical epochs are reused only when representation and merge
semantics are compatible. A publication has no schema-layer byte cap: generic
transport fragmentation carries it atomically across bounded physical frames.
Structural declaration-count, name-length, and operation-count limits are
checked before Groove registration. The initial named limits are
`MAX_SCHEMA_LINEAGE_DECLARATIONS = 4096`,
`MAX_SCHEMA_LINEAGE_NAME_BYTES = 1024`, and
`MAX_SCHEMA_LINEAGE_OPS = 16384`; changing them is a protocol compatibility
decision, not an unreviewed implementation tweak.
Catalogue admin authority comes from the authenticated transport/session
context; the serialized `author` field is provenance and cannot let a forged
client self-declare `SYSTEM` authority.

_Further invariants._ `INV-LENS-8` — durable catalogue schemas, lenses, the
current schema, aliases, and physical mappings survive node restart and
are recovered before the full Groove database is constructed. Aliases are
node-local, while physical UUID identities are global and immutable. When a
client has already opened and written under a schema before receiving an
authority snapshot, snapshot planning preserves its local aliases, verifies and
installs the authority UUID manifest, and reconciles ancestors and descendants
around the local anchor. Pending local rows therefore remain addressable while
cross-node semantic identity converges.

**Union row cases.** Besides one Groove case per schema version (tag = the
schema's local alias), every physical history, global current, ahead current
and ahead shadow table has a **union case** per schema version `G` whose
lineage has columns `G` does not map: tag = `alias(G) | 1 << 31`, fields =
`G`'s own case followed by those columns ("extras"), in physical column id
order. The extras of `G` are the columns of the same physical table mapped by
any schema version ranked no later than `G` in the catalogue: a lineage's
target ranks at its catalogue position and the authority genesis before them
all. Every node replicates that order from its Core, so every node that knows
`G` derives the same extras, fixed once `G` is published; old union cases
never change. Local aliases cannot order them: a client allocates its own
schema's alias first and learns older schemas later. A schema version only
the node knows (not yet published) has no union case. Rejected-version tables
have no union case. A union row reads exactly like a `G` row to code that only
knows `G`.

Core stores each post-image in the union case of the schema version ranked
last among those mapping the table (ch. 4 §4.6, "Across schema versions").
That need not be the write's own schema, nor name the table as the write
does, so a post-image replaces the write's pending record by its physical
row (table, branch, row), not by its name or schema. An extra is
**derived** when the lens path from `G` carries it on from one of `G`'s own
columns (a rename chain or a bijective transform); it stays null, and readers
derive it from `G`'s cell as for any `G` row. Every other extra is
**stored**: a column `G` dropped, a sibling's column, and a copy
(`CopyColumn`) target, which is a column of its own (ch. 4 §4.6) whose
writes a lens from `G` would otherwise overwrite with the source's value.
The lens path is taken through schema versions ranked no later than `G`
only, so the stored set is fixed with `G`'s union case: a later schema with
several predecessors cannot open a shorter route that turns a stored extra
into a derived one (or the reverse) under existing union rows. Reading a
union row as schema `R`, by any read path: a column of `R` that is a stored
extra reads that field (null reads as absent); any other column takes the
`G` → `R` projection.

On the wire a Core image keeps `G`'s cells and descriptor; its stored extras
travel as `UnionExtraCells`, one entry per schema version defining them, each
a record of that schema's authored cells (`_app_<column>`, nullable). The
entries travel inside the row's `JVRR` v3 blob, flagged by its descriptor
head (ch. 16); a row without entries leaves the flag clear and carries
nothing extra. A receiver validates each cell against its schema and
stores the image unchanged, in `G`'s union case: its entries must be exactly
`G`'s stored extras there, as the shared catalogue order guarantees. The image
keeps its identity, so what the receiver serves or compares later is Core's
record. Commit units carry no union cells.

### 10.4 Writes: authored schema variants

New local writes carry the store's current schema as their
Groove discriminator and resolve their table and columns through that schema's
durable physical mapping (`INV-LENS-10`).

Incoming work retains the schema under which it was authored, regardless of the
store's current schema (`INV-LENS-11`). Before ingest, Jazz verifies that every
known authored schema has a local alias, physical mapping, and registered Groove
descriptor variant. A schema-and-lineage bundle normally installs those facts
atomically before the schema becomes Active; the ingest preflight also closes
the provisional catalogue compatibility path. An unknown schema still parks
until its complete lineage arrives (`INV-LENS-5`, `INV-LENS-9`).

Compatible schema versions may share one `PhysicalTableId`, but the stored
schema discriminator remains the authored variant. Ingest does not require a
lens projection, and a pointer mismatch alone is never a rejection or rewrite
condition (`INV-LENS-16`). A `RejectSourceDelta` declaration affects an explicit
projection through that lens, not admission of history authored on either side.

The same physical id is also the deletion-history routing key. A compatible
`RenameTable` preserves it, so old and new logical names resolve to the same
sparse deletion events and combined current row. Adding or incompatibly
replacing a table allocates a new id and cannot observe old deletion events even
if a caller reuses a `RowUuid`; dropped ids remain retained for history and are
never reassigned (`INV-LENS-21`).

A current-write-pointer flip is a core-ordered, monotone catalogue write
(§10.2) and **never invalidates in-flight work**. The pointer selects the schema
for new local authoring; it does not redirect commits another client already
authored under a different Active schema.

### 10.5 Reads: select, then project

Reads begin from storage reality, then project into the requested schema. A read
against schema S resolves its `PhysicalTableId`, selects the combined current
row (or independently selected historical winners at a fixed cut) from that
shared lineage by the **schema-agnostic `(tx_time, node)` ordering first**, and
only then translates the winning cells into S (`INV-LENS-12`, ch. 4).

Natural lens projection applies supported operations deterministically in both
directions and rejects unsupported transformations (`INV-LENS-13`). The shape's
`ShapeId` carries the authored `SchemaVersionId`,
so the same AST against two versions is two shapes (`INV-LENS-15`, ch. 6).

Merge strategies (ch. 4) consume candidate values **after** translation into the
reading schema. Because translation is deterministic, merge determinism is
preserved; counter deltas translate as values like any other column.

When multiple registered lens paths connect two schema versions, lens path
selection is deterministic over the schema-version graph. The chosen path is the
shortest path by lens count. Ties are broken by a stable ordering of candidate
endpoints and lens content ids; publication or storage iteration order must not
affect the chosen path. Schema updates are rare, so this is specified as a
clarity-first graph walk rather than a hot-path optimization. Each step can traverse its
lens forward or backward: B-to-C translation through `A → B` and `A → C` applies
the reverse A-to-B transformation followed by the forward A-to-C transformation.

RLS policy evaluation under lenses uses the permission-evaluation schema pinned
by the node/admin policy bundle. Row data is translated into that schema before
predicates are checked. The policy bundle itself is not lens-translated: column
renames, additions, and drops are applied to the data projection, and the pinned
policy AST is evaluated unchanged against that projection (`INV-LENS-19`).

The correctness contract (the oracle): for every non-rejected natural lens delta
sequence, **translate-then-apply equals apply-then-translate** across all known
schema materializations (`INV-LENS-14`).

**Worked example.** A row is first written under schema `v1`, landing in a
physical history lineage with `schema_version = v1`. Atomically publishing `v2`
with its `v1 ↔ v2` lineage lens maps `v2` to that lineage and registers its
descriptor variant. After the write pointer moves, new local writes use the
`v2` discriminator. An older client's later `v1`-authored commit still uses the
`v1` descriptor variant in that shared lineage (`INV-LENS-11`); neither it nor
the original row is rewritten. A `v2` read scans the physical lineage, selects
the winner first in the authored lineage, and projects the winning authored
variant into `v2`, including when the winner comes from a settled subscription
cache (`INV-LENS-12`). Projection never lets two differently authored versions
compete as `v2` rows, and a receiver may not use an unrelated local `v2` row to
fill a missing `v1` winner witness.

Concretely, suppose `v1.users { id, name, email }` becomes
`v2.people { id, name, email_address }` through an ordered `RenameTable(users,
people)` plus `RenameColumn(email, email_address)` lens. Alice's immutable
`v1` version for `users/u1` remains a `v1`-encoded `VersionRecord`. For Bob's
`v2.people` subscription, the authority sends that authored record with its
`users`, `u1`, `v1`, transaction, branch key, and source identity unchanged, plus
the ordered catalogue/lens closure and any safe membership witness. Bob decodes
the bytes as `v1.users`, applies the two lens operations, then feeds the logical
`v2.people { id: u1, name, email_address }` fact into the local IVM. Bob's
terminal may render a selected `{ name, email_address }` app row, but that row
is not sent as a replacement for Alice's authored version; dropping it and
rerunning the local IVM produces the same result (ch. 8 §8.4.1).

A relay that rebuilds a current-row input from an admitted authority witness
must keep the witness's authored schema alias separate from the logical read
schema. Before publishing a `VersionRecord`, it reloads the immutable history
record at the exact physical table, branch, row, transaction, and layer. A table
rename does not permit first-match lookup across branches: one transaction may
write the same row UUID in two branches. These are runtime identity rules;
they do not introduce a new durable or wire representation.

### 10.6 The lens op surface

The lens operation surface is deliberately small and resolved before it reaches
the core.

**Implementation status.** The current core supports `LensOp::{RenameTable,
RenameColumn, CopyColumn, AddColumn, DropColumn, TransformColumn,
RequireColumn, RejectSourceDelta}`. `RequireColumn` is in §10.11. Natural projection accepts `TransformColumn` only for a
registered transform that declares bijective, canonical-equality-preserving
semantics (`INV-LENS-17`). The current registry contains only the identity/no-op
keys `jazz.identity` and `identity`; `registered_transform_column_identity_is_accepted_and_projected`
and `transform_column_rejects_unregistered_transform_at_publish` cover that
surface. Additional transform keys are status work, not an invariant.

**The core only ever receives resolved lenses**: a draft lens, such as an ambiguous diff where a
drop+add might be a rename, is a product/tooling concept, and the validation tool
refuses unresolved drafts upstream.

Database-local `PhysicalTableId` and `PhysicalColumnId` values never cross
API/wire boundaries; local resolution happens only at the storage boundary.

### 10.7 Stored identities (SQLite engine)

On the SQLite engine the catalogue is the stored names (`_jazz_names`,
`crates/jazz/layers/db/src/names.rs`) and it syncs in `Join`, `Welcome` and
`Catalogue` (ch. 8). There is no second store of identities: a table's
identity, and each column's, is a name-based UUID (RFC 9562 version 5) of
the **authority namespace** and the stored table (and stored column) name.
`Db::table_identity` and `Db::column_identity` return them under a handle's
schema version.

- The authority namespace is 16 random bytes an authority with no upstream
  mints once, when it is opened as the authority, and keeps in `_jazz_meta`.
  Every `Catalogue` carries it. A replica keeps the first one it mirrors and
  refuses an upstream that sends another (another app's authority, or one
  whose store was recreated) with `AuthorityChanged`: its remote reads and
  `Global` waits fail with why and its local reads go on (ch. 8 §8.10,
  `INV-SYNC-54`).
- A version's identities are the authority's only once the authority has
  confirmed that version's names. `Catalogue.confirmed` lists each version
  the sender's authority admitted with the digest of its names, and a
  replica keeps the list in `_jazz_versions.confirmed`. A version stays
  confirmed while its names keep that digest. Until then, and on a store
  that has mirrored no catalogue, a lookup fails with `NotObserved`. A
  replica never mints an identity, and neither does a store marked
  authority that has an upstream.
- A rename lens keeps the stored name, so it keeps the identity.
- Each stored column's value type is kept in `_jazz_stored_columns` when a
  version storing it is first admitted. A column never changes type under
  its stored column; that is refused at admission and at open.
- A column added again without a lens, under a name an earlier version
  stored in its table, continues the stored column that the last such
  version kept it in, and keeps that column's identity, only if its type is
  the recorded one. Otherwise it starts a new stored column, which gives it
  a new identity. A column a lens adds always starts a new stored column,
  because the lens says the source lacks it.
- A new stored column's name is derived, never minted: a column `name`
  that version `v` introduces (a column of a new table, one a lens adds or
  copies, one whose type changed, one added without a lens that continues
  no stored column) is stored as `name~` and the first six hex digits of
  SHA-256 over the length-prefixed parts `"column"`, the 16 bytes of `v`'s
  compatibility id, and `name`. A table a lens adds is stored as `name~`
  and the same hash over `"table"`, `v`'s compatibility id and `name`. The
  compatibility id is the version id of `v` with its columns sorted by
  name and without merge strategies or indexes: versions that differ only
  in those are compatible (deployment connects them with an empty lens),
  share it, and so name what they introduce alike, whichever a store
  admits first. A column or table a version
  keeps from its source (untouched or renamed) keeps the source's stored
  one.
- The app's lenses make the names agree. An app ships its schema versions
  and the lenses between them (`DbConfig::with_migrations`; the JSON a
  deployment publishes, which `jazz-tools generate` and `deploy` write to
  `migrations/index.ts` beside `schema.ts`, and which TypeScript apps pass
  to `defineApp`). A store opening, or viewing, a version it has not
  admitted first admits the versions on a lens path to it, starting at one
  it admitted or at the app's first version, as the authority admitted
  them. Of several lenses into a version, every store, the authority
  included, takes the one from the smallest source version id. A version
  no lens leads into is reached by an empty lens from the smallest
  compatible version one does (or the store admitted). Deployment may
  anchor its empty lens on another member of the compatible group; the
  names agree either way, since compatible versions share a compatibility
  id and an empty lens keeps every name. Along those lenses every store derives the same names, whatever
  else it admitted and in whatever order, so a replica stores a version's
  columns where its authority does without asking, and the authority's
  `Catalogue.confirmed` digest only checks it.
- A fresh in-memory store (a browser tab's) opened with the app's
  `currentVersion` (see §10.10) admits the current version alone, under the
  names, stored columns, lens cells, null defaults (§10.11) and admission
  order that admitting the whole history would leave it. Each other version it _skips_: it keeps that
  version's place and names digest, and lists it among the versions its
  `Join` says it knows, so its upstream does not send it. Before it serves a
  session, a schema view or a migration of a skipped version, or becomes an
  authority, it admits all of them from the app's migrations, checking each
  one's names against its digest. The data is used only if it was computed
  from the very migrations it ships beside, for the version being opened, by
  a build that means the same by it (its `format`); otherwise the store
  opens along the migrations. A store kept in a file never skips a version.
- A version admitted without a lens (a store's first version, or one
  opened without the app's lenses into it) is named against the store's
  current version: a table or column of a name an admitted version stored
  continues it (a column only with its type), and a new table keeps its
  own name where no admitted version stores one. Those names depend on
  what the store admitted before. A replica never renames what it stores:
  if its upstream's catalogue names a version it admitted otherwise, the
  replica refuses that catalogue ("not supported yet"); its remote reads
  say why and its local reads go on.
- Two lineages of one table that share a name collide only if their hashes
  do (one in 2^24 per pair). A store that admits both refuses the second
  with a typed `Schema` error; a store that only admits one cannot tell,
  and its upstream's catalogue then refuses it as above.

This is how the SQLite engine meets `INV-LENS-24`: an identity is never
reused for another column epoch, and only a compatible re-addition keeps its
predecessor's.

### 10.8 Enum tags (SQLite engine)

An enum column (`s.enum(...)`, or an array of one) stores each variant as an
INTEGER **tag**, kept per stored column in `_jazz_enum_tags (tbl, col, tag,
name)` (`crates/jazz/layers/db/src/values.rs`, `EnumTags`). Tags are an
interning optimisation private to each store. Values are variant names
everywhere above SQLite: in writes, commits, row images on the wire, the
catalogue, filters, policies and reads. Only a store's own cells hold tags,
and no other store ever sees one.

- **Every store tags its own variants.** A store tags each variant a version
  declares when it admits the version, before any column is added, so an
  added enum column's DDL default is a tag too. A new name takes the
  column's next tag, one past its highest. A removed variant keeps a tag,
  and every name a version ever declared for the stored column still reads
  back. A name a row carries that no admitted version declares (a removed
  variant, say) is tagged when it is stored. A store's memory of its tags
  follows its file: a savepoint that rolls back puts back the tags it
  interned or renumbered.
- **The current schema's order is tag order.** When a store makes a version
  current (by opening under a version newer than any it admitted), it renumbers each of that version's enum columns so its
  declared variants are tags `0..n` in declaration order and every other
  name follows in its previous tag order, rewriting the column's cells in
  every row version in the same transaction. Appending a variant changes
  no tag. A column added with a default keeps SQLite's `DEFAULT` tag; when
  a renumbering gives that tag to another variant, the store records the
  default by name (`_jazz_enum_defaults`), and a row inserted by a version
  that does not name the column stores that name's tag.
- **On the wire.** Row images carry enum cells as variant names (a JSON
  array of names for an array column); the receiving store stores each as
  its own tag. Two stores may tag a variant differently.
- **Copies and renames.** A rename keeps the stored column, so it keeps the
  tags. A copy lens's column is a stored column with tags of its own: it
  starts with its source's tags, removed variants included, so its cells
  are its source's and it sorts like its source; either may add variants
  later.
- **Order.** `ORDER BY`, `MIN`, `MAX` and range comparisons on an enum
  column follow the declaration order of the query's schema version. For
  the current version that is tag order, which an index on the column
  serves. Another version (an older client during a rollout) reads each
  cell as its rank in its own declaration order, a `CASE` no index serves,
  with names it does not declare after its own. A range compared with a
  name the column never held is refused as a query error. A `GROUP BY` on
  an enum column identifies each group by its variant name, so a
  renumbering keeps group identity.
- **Comparisons.** A variant name compared with an enum column for
  equality (`=`, `IN`, array containment, a policy literal or session
  value) is bound as its tag. Anything else, such as text containment or a comparison with another
  enum column's cells, reads the cell as its name.
- **Type.** `_jazz_stored_columns` records an enum column as an enum
  (whatever its variants), so a stored column never holds both tags and
  another type's values: a column changed between enum and another type is
  handled like any type change (10.7), as a new stored column or a refusal.
  Writes are checked against the writing version's declared variants.
  Enum columns are never large-capable (ch. 19).

Raw SQL (an inspector, a debugging session) reads names by joining
`_jazz_enum_tags` on the stored table, stored column and cell.

### 10.9 Subsumed schema-file and schema-subset notes

The former schema manager and schema file notes are folded into the catalogue
model here. Developer-authored `schema.ts`, `permissions.ts`, and migration/lens
modules are source material for immutable `SchemaVersion` and `MigrationLens`
catalogue entries. CLI validation, dev-server loading, runtime open, and server
conversion must share one executable-schema gate so a schema accepted by one
path is not later rejected by another.

Column defaults are schema metadata but execute at the write origin: omitted
defaulted fields become explicit cells in the committed payload before policy
dry-runs and before sealing. Literal defaults are in scope; dynamic defaults such
as `now()` require a deterministic authority/origin rule before they can be
accepted. Merge-strategy-only changes still change schema identity because they
change future merge behavior.

### 10.10 The app's files (`jazz.app.json`, `jazz.permissions.json`)

An app is described by two readable JSON files beside its `schema.ts`:

- `jazz.app.json`: the app's tables, the relations between them, and its
  schema history. The app and its clients ship it, in every language.
- `jazz.permissions.json`: the current version's permissions. Only backends
  read it, so no client bundle carries the app's policies.

The files are meant to be read by people and agents. From alpha.66 they are
never authored: TypeScript is the only source, and they are generated from
it (see **Generated files** below; in alpha.65 they were the source). In
stage 1 (alpha.63) they are an IR: `jazz-tools generate` and
`jazz-tools migrations create` compile the TS DSL (`schema.ts`,
`permissions.ts`, `migrations/*.ts`) to them through the Rust writer
(`jazz::tools::deployment::artifact::write`), and `validate --check` fails
when the committed files differ from that output. TS apps keep running from
their TS. Other languages read the files with `artifact::load` (backends,
both files) and `artifact::load_client` (clients, `jazz.app.json` alone).
Neither file carries a schema hash or bundle id: loaders compute them.

**Conventions.**

- Plain JSON. Unknown keys are refused at every level, except `$comment`
  (a string, allowed in every object) and a top-level `$generated` (see
  **Generated files** below: ignored on load, but its shape is checked).
  Repeated keys are refused.
- **Versioning.** A required top-level `$schema` names the file's JSON Schema
  and so its version: `https://jazz.tools/schemas/jazz.app.v1.json`, resp.
  `https://jazz.tools/schemas/jazz.permissions.v1.json`. The writer puts it
  first; the reader reads it first, so a file from a newer Jazz
  (`….v2.json`) is refused as such ("written by a newer Jazz") rather than
  for fields this version doesn't know. A file without `$schema` is refused
  with a hint to run `jazz-tools generate`; any other URL is refused.
  There is no `format` field.
- **Legacy files.** Jazz before alpha.66 wrote `"format": 1` and the unversioned
  `https://jazz.tools/schemas/jazz.app.schema.json`, resp.
  `jazz.permissions.schema.json`. A file carrying `"format": 1` and/or the
  unversioned URL still loads, as version 1 (another `format` is refused like
  an unknown version). Any `$schema` next to `"format": 1` is accepted: it
  was only an editor hint then. Tools that write the files whole write the
  versioned form. Both unversioned JSON
  Schemas stay published for editors.
- Column and table names are identifiers: `[A-Za-z_][A-Za-z0-9_]*`.
- Object key order is significant only for `columns` (declared order, which
  the schema hash covers) and `history` (oldest first). The writer lists
  tables by name.
- Tool-written text is canonical: two-space indent, keys in the order this
  section lists them, a value on one line when its line fits in 100
  characters and expanded otherwise, and a trailing newline. Writing the same
  app twice gives the same bytes.

**Generated files.** When TypeScript is an app's source, `npx jazz-tools
generate` writes both files from it, and marks each with a top-level
`$generated`, first after `$schema`:

```json
"$generated": {
  "by": "jazz-tools generate from schema.ts — edit the TypeScript, not this file",
  "sha256": "3fa1c2d9…"
}
```

- `by` is a string for people reading the file: what wrote it.
- `sha256` is 64 lowercase hex characters: the SHA-256 of the file's
  canonical text (the conventions above, as the writer prints it: two-space
  indent, one line when it fits in 100 characters, a trailing newline,
  UTF-8, no BOM) of the file's parsed JSON with the `$generated` member
  removed, the other members in the order the file has them. For a file the
  writer wrote, that is exactly the text it produces without the marker
  (`artifact::write`), so the digest covers the bytes that are tool-written.
- No other key is allowed in it. Loaders ignore it, but refuse a malformed
  one (not an object, a missing or non-string `by`, a `sha256` that isn't 64
  lowercase hex characters, another key).
- `artifact::verify_generated(text)` tells a file with no marker
  (`Unmarked`), one whose digest matches (`Matches`, unchanged since it was
  written, give or take formatting: indent, line ends, a BOM) and one whose
  digest doesn't (`Mismatch`, edited by hand since), so tools can refuse to
  overwrite a hand edit. `artifact::write_generated(input, by)` writes the
  files with the marker, `artifact::mark_generated(text, by)` marks one
  text, and `artifact::rewrite(app, permissions, by?)` checks two readable
  files as `load` does and re-renders them through the writer (keeping
  migration `name`s; dropping `$comment`s), with the marker when asked.
- Only `npx jazz-tools generate` and `npx jazz-tools migrations create`
  write an app's files, bindings and migrations, and only from `schema.ts`
  (in the app's directory, `src/` or `src/lib/`). An app with
  `jazz.app.json` but no `schema.ts` is refused by both, with a pointer to
  alpha.70's `npx jazz-tools@2.0.0-alpha.70 upgrade` (which writes
  `schema.ts` from the files, keeping the schema hashes and bundle id) and
  the upgrade guide: `upgrade` itself was removed in beta.0, and `npx
  jazz-tools upgrade` now only refuses with that pointer. Editing the JSON is not
  a second authoring path. The standalone `jazz-tools` binary can't read
  TypeScript, so it never writes: its `generate` and `migrations create`
  refuse, pointing to `npx jazz-tools …` (or, without `schema.ts`, to
  `upgrade` as above), while `generate --check` (for CI gates) checks the
  committed files, their `$generated` digests (when present) and the
  bindings, and, for an app with `schema.ts`, notes that freshness from the
  TypeScript is `npx jazz-tools generate --check`'s to check.

#### `jazz.app.json`

| Field        | Type                  | Meaning                                                                |
| ------------ | --------------------- | ---------------------------------------------------------------------- |
| `$schema`    | string                | `https://jazz.tools/schemas/jazz.app.v1.json`, read first.             |
| `tables`     | map name → Table      | The current schema: the version the app's code is written against.     |
| `history`    | map version → Version | Optional. Earlier versions the app still ships, by name, oldest first. |
| `migrations` | array of Migration    | Optional. Lenses between versions.                                     |
| `transforms` | map name → Transform  | Optional. Transforms columns name, implemented in every language.      |

**Table** `{columns, relations?, indexes?, branchBy?, history?, computed?}`:

- `columns`: map name → Column, in declared order.
- `relations`: map name → Relation, separate from columns, as in the DSL:
  - `{"rel": "<table>", "column": "<column>"}`: this table's `column` holds
    the id of a row of `table` (`s.rel`). The column is a reference to it.
  - `{"reverse": "<table>", "relation": "<name>"}`: rows of `table` whose
    forward relation `name` points here (`s.reverse`).
- `indexes`: array; a name is a single-column index, an array of names a
  composite index (`compositeIndex`, which may name `$createdAt` and
  `$updatedAt`). When any single names are listed, only those columns get
  single-column indexes (`indexOnly`); otherwise every column does.
- `branchBy`: array of column names.
- `history`: `"latest"` keeps only each row's newest version; absent keeps
  full history.
- `computed`: map name → `{"type": <Column type>, "from": [<column>, …]}`,
  fields computed in code from the listed stored columns of the same table
  (or `id`), in the order the implementation takes them; not stored, so the
  engine schema and its hash don't include them. `type` is a column type
  with an optional `?` and no options. A name may not be a column, a
  relation, `id` or another computed field, and `from` names only stored
  columns. Every language's bindings require an implementation of each
  (in TS, `jazz.computed.ts`; a missing one is a compile error).

**Column** is a type string, or an object when it needs options.

- Type strings: `string`, `int`, `bigint`, `float`, `boolean`, `timestamp`,
  `uuid`, `bytes`; a trailing `?` makes the column optional (`"string?"`).
- Objects carry one type key and options:
  - `{"type": "<scalar>"}`;
  - `{"enum": ["todo", "done"]}` (an object of cases with fields is
    refused: Jazz has no such columns, see jazz#5758);
  - `{"json": <JSON Schema>}` or `{"json": true}` for any JSON;
  - `{"array": <Column type>}`.
  - Options: `"optional": true`, `"default": <Value>`,
    `"merge": "counter" | "g-set" | "text" | "markdown" | "html"`, and
    `"references": "<table>"` for a column that references a table no
    forward relation names (a forward relation's column references its
    table without it; history versions, which carry no relations, use it),
    and `"transform": "<name>"` for a column whose stored value goes
    through a transform of the top-level `transforms` (whose `stored` type
    must be the column's type).
- Values are JSON in the column's type: strings for `string`, enums and
  `uuid`, numbers for `int`/`float`, a decimal string for `bigint`, the
  engine's integer for `timestamp`, milliseconds since the Unix epoch (an ISO
  8601 form is not supported yet),
  base64 for `bytes`, any JSON for `json`, arrays for `array`, and `null`.

**Transform** `{stored, view}`: two column types without `?` or options.
The engine stores `stored`; code reads and writes `view`, converting with
the transform every language implements (in TS, `jazz.computed.ts`). The
column naming it says whether it is optional. A transform is a pure
function of its one column: one that reads other columns (the .63 DSL's
`dependsOn`) is not supported. Permissions can't reference computed or
transformed values: they see the stored columns.

**Version** `{tables, $comment?}`: an earlier schema in the same Table form
(without relations, computed fields or transforms). The writer names a version by its short schema hash,
the first 12 hex characters (`3fa1c2d9e0b4`), as snapshot names end; a
hand-written file may use any name.

**Migration** `{name?, from, to?, createTables?, dropTables?, renameTables?, migrate?}`,
the readable form of `defineMigration`:

- `name`: what `migrations create --name` recorded; the engine ignores it.
- `from`, `to`: version names; `to` absent means the current `tables`.
- `createTables` / `dropTables`: arrays of table names.
- `renameTables`: map new name → old name.
- `migrate`: map table → column → op:
  - `{"add": <Column type>, "default": <Value>}` (`m.add.*`); the type
    carries no `?`, as a lens carries no nullability, and a missing
    `default` is `null`;
  - `{"drop": <Column type>, "backwardsDefault": <Value>}` (`m.drop.*`);
  - `{"renameFrom": "<old>"}` (`m.renameFrom`);
  - `{"require": <Column type>, "default": <Value>}` (`m.require`), which
    makes an optional column required (§10.11). The value can't be
    `null`.

Every migration must pass the lens checks a deployment runs (§10.6).

**TODOs.** A string starting with `TODO:` where the tools write
placeholders (any value in `migrations`, a computed field's `type`, a
transform's `stored` or `view`, or the `json` of such a type) is a
decision `jazz-tools migrations create` (or, before beta.0, `jazz-tools
upgrade`) left to the author. Every loader refuses a file that has one, listing each by JSON path
and text, so a half-written migration never deploys. Elsewhere (a column
default, an enum variant, a JSON Schema's text, a `$comment`) `TODO:` is
plain text.

**Every version leads to the current one.** Each `history` version must be
connected to the current `tables` by a chain of migrations (lenses run both
ways). A version that isn't, but whose rows pass unchanged to a later one
(the same tables and columns, by name, of the same type and optionality;
an enum may gain variants at the end), is joined to the next such version
by the identity step that change implies, as files written before alpha.65
hold them (their `migrations create` wrote no migration for an index,
merge-strategy or column-order change). Any other loads with a warning
(such files are what `jazz-tools validate` wrote before alpha.65 while a
migration was still to be written), and `generate` refuses it, since
bindings must not ship a version clients couldn't open; `migrations create`
writes the migration that connects it.

**Relation names.** A relation may not take the name of a column of its
table, nor `id`, as the TS DSL refused.

**Indexes** name stored columns of their table (a composite index also
`$createdAt` and `$updatedAt`); a computed field isn't stored, so it can't
be indexed.

**References.** A migration may not move a kept column's reference to
another table: its values name rows of the old one (add a new column and
drop this one later). A reference to a table the same migration renames
follows it.

**Files from alpha.63.** A file's `slices` (schema slicing is gone in
alpha.65) and a table's `tsOnly` load with a warning that they are ignored.
Remove `slices`; the fields `tsOnly` held are declared
in `schema.ts` with `s.computed(…)` or `.transform(…)`.

#### `jazz.permissions.json`

| Field     | Type                      | Meaning                                                       |
| --------- | ------------------------- | ------------------------------------------------------------- |
| `$schema` | string                    | `https://jazz.tools/schemas/jazz.permissions.v1.json`, first. |
| `tables`  | map table → TablePolicies | Every key must be a table of `jazz.app.json`'s `tables`.      |

**TablePolicies** `{read?, insert?, update?, delete?}`. An absent operation
is denied, as today.

- `read`, `insert`, `delete`: a Policy. A policy with both sides (a read
  or delete with a check, an insert with `using`), which the DSL doesn't
  write but the engine can hold, is `{"using": Policy, "withCheck": Policy}`.
- `update`: a Policy (the same check before and after), or
  `{"old": Policy, "new": Policy}` (`whereOld` / `whereNew`).

**Policy**, where a policy can appear:

- an expression string (the grammar below);
- `{"anyOf": [Policy, …]}` or `{"allOf": [Policy, …]}` (non-empty);
- `{"$comment": "…", "where": Policy}`, a commented policy.

There is no other form: every policy the engine holds has an expression
string, so every policy a TS app can declare round-trips through this file
as text.

There are no named definitions: a policy says everything it checks. A
`defs` key, which files written by hand for alpha.63–65 could hold, is
refused with a hint to inline each definition or author the app in
`schema.ts`.

**Expressions.** SQL-like, with JSON's double quotes left to the file:
string literals use single quotes, and a name that isn't a plain identifier
(or is a keyword) is quoted with backticks, `` `order` ``.

```ebnf
expr        = disjunction ;
disjunction = conjunction , { "or" , conjunction } ;
conjunction = negation , { "and" , negation } ;
negation    = "not" , negation | atom ;
atom        = "(" , expr , ")" | "true" | "false"
            | ( "anyOf" | "allOf" ) , "(" , [ expr , { "," , expr } ] , ")"
            | exists | allowed | comparison ;

comparison  = operand , ( cmp_op , operand
                        | "in" , ( list | session )
                        | "contains" , operand ) ;
cmp_op      = "=" | "!=" | "<" | "<=" | ">" | ">=" ;
operand     = column | value ;
column      = [ ( "this" | "outer" | name ) , "." ] , ( name | magic ) ;
magic       = ( "$createdBy" | "$updatedBy" | "$deletedBy" ) , [ "." , ( "account" | "identity" ) ]
            | "$createdAt" | "$updatedAt" | "$deletedAt" ;
value       = literal | "null" | session ;
session     = "session" , "." , name , { "." , name } ;
list        = "[" , [ value , { "," , value } ] , "]" ;

literal     = string | number | "true" | "false" | typed ;
typed       = "literal" , "(" , ( string | number | "true" | "false" | "null" ) , ")"
            | ( "int" | "bigint" | "timestamp" ) , "(" , number , ")"
            | "double" , "(" , ( number | string ) , ")"   (* 'NaN', 'inf', '-inf' *)
            | ( "text" | "uuid" | "bytes" | "txid" ) , "(" , string , ")"
            | "bool" , "(" , ( "true" | "false" ) , ")"
            | "array" , "(" , [ typed_arg , { "," , typed_arg } ] , ")"
            | "row" , "(" , ( "uuid" , "(" , string , ")" | "null" ) , { "," , typed_arg } , ")" ;
typed_arg   = typed | "null" ;

exists      = "exists" , source , [ "as" , name ] , "(" , [ conditions ] , ")" ,
              { "." , name , "(" , [ conditions ] , ")" }
            | "exists" , "(" , query , ")" ;
source      = name ;
conditions  = expr , { "," , expr } ;
allowed     = "allowedTo." , ( "read" | "insert" | "update" | "delete" ) , "(" ,
              ( name | "via" , [ name , "." ] , name ) ,
              [ "," , "maxDepth" , ":" , integer ] , ")" ;

(* The relation IR, inside `exists ( … )`. *)
query       = "from" , from_source , { clause } ;
from_source = name , [ "as" , name ] | "(" , query , ")" | union | recursive ;
clause      = [ "left" ] , "join" , from_source ,
                [ "on" , colref , "=" , colref , { "and" , colref , "=" , colref } ]
            | "where" , predicate
            | "select" , ( key , "as" , name , { "," , key , "as" , name } | "(" , ")" )
            | "distinct" , "on" , "(" , [ key , { "," , key } ] , ")"
            | "order" , "by" , ( colref , [ "asc" | "desc" ] ,
                                 { "," , colref , [ "asc" | "desc" ] } | "(" , ")" )
            | "limit" , integer | "offset" , integer ;
union       = "union" , "(" , [ name , ":" , query , { "," , name , ":" , query } ] , ")" ;
recursive   = "recursive" , "(" , "seed" , ":" , query , "," , "step" , ":" , query , "," ,
              "frontier" , ":" , key , "," , "dedupe" , ":" , "(" , [ key , { "," , key } ] , ")" ,
              "," , "maxDepth" , ":" , ( integer | "fixpoint" ) , ")" ;
key         = colref | "id" , "(" , ( "row" | "outer" | "frontier" ) , ")" ;
colref      = [ name , "." ] , name ;

predicate   = p_or ;
p_or        = p_and , { "or" , p_and } ;
p_and       = p_not , { "and" , p_not } ;
p_not       = "not" , p_not | p_atom ;
p_atom      = "(" , predicate , ")" | "true" | "false"
            | ( "anyOf" | "allOf" ) , "(" , [ predicate , { "," , predicate } ] , ")"
            | colref , ( cmp_op , value_ref | "=" , "null" | "!=" , "null"
                       | "in" , "[" , [ value_ref , { "," , value_ref } ] , "]"
                       | "contains" , value_ref
                       | "is" , name , "(" , predicate , ")" ) ;
value_ref   = r_literal | session | "param" , "." , name
            | ( "outer" | "frontier" ) , "." , colref
            | "id" , "(" , ( "row" | "outer" | "frontier" ) , ")" ;
r_literal   = string | number | "true" | "false" | typed | "json" , "(" , string , ")" ;

name        = ident | "`" , { char - "`" | "``" } , "`" ;
ident       = letter , { letter | digit | "_" } ;
string      = "'" , { char - "'" | "''" } , "'" ;
number      = [ "-" ] , digit , { digit } , [ "." , digit , { digit } ] ;
```

Meaning:

- **Scopes.** At the top of a policy, a bare column (or `this.col`, or
  `<table>.col`) names a column of the row being checked. Inside
  `exists t(…)` (or `exists t as a(…)`), a bare column (or `a.col`) names a
  column of `t`, and the checked row is a value: `this.col`, `outer.col` or
  `<table>.col`. In an `exists` inside another `exists`, a condition names
  only its own row's columns: the engine refuses an outer-row reference
  there, and the TS DSL never builds one. The writer refuses such a policy
  with the engine's message ("not supported in policies yet: an `exists`
  inside another `exists` can't refer to the checked row's columns"),
  naming its JSON path, as it refuses an outer-row reference outside any
  `exists`. `session.__jazz_outer_row…` is not a session value: the reader
  refuses it.
- **Session values.** `session.user` (the account: `$createdBy =
  session.user` matches rows written through any identity linked to it),
  `session.identity` (the exact login: `$createdBy.identity =
  session.identity` matches only rows it wrote), `session.claims.<path>`,
  `session.identity.subject`, `session.identity.issuer` and
  `session.authMode`; any other path is refused as a typo.
- **Comparisons.** A comparison compares a column with a value, a column
  with another column (`ownerId = authorId` inside one table is refused, as
  the engine has no such policy; a column of the enclosing row is a value:
  `id = this.chatId`), or a session claim with a literal. `col = null` and
  `col != null` test for null (`not col = null` is the engine's
  `Not(IsNull)`, kept apart from `col != null`), and `col = literal(null)`
  compares with a null value. `col in [v, …]` and `col in session.claims.teams`
  test membership; `col contains v` tests text or an array column.
- **Literals.** A plain literal takes the type of the column it is compared
  with; one that can't (e.g. `'x'` for an `int`, a non-UUID for a `uuid`) is
  refused. Compared with a session claim, `'…'` is text, `1` an int, `1.5` a
  float. A typed literal (`int(5)`, `text('5')`, `uuid('…')`,
  `timestamp(1700000000000)`, `bytes('0aff')`, `array(int(1), int(2))`,
  `row(null, text('a'))`) is exactly that
  value, whatever it is compared with; the writer uses one only where a plain
  literal would read back as another value.
- **`exists`.** `exists t(c₁, c₂, …)` holds when some row of `t` satisfies
  every condition (the engine's `Exists`; one condition is that condition, no
  conditions is `true`, and `allOf(c)` keeps a one-item `And`).
  `exists t(…).rel(…)` hops along `t`'s relation `rel` to the rows it leads to,
  filtered by that hop's conditions (`hopTo`); it is the relation
  `from t join <target> as __hop_0 on … where … select __hop_0.id as id`
  TS builds, and the writer prints a relation of exactly that shape in this
  form, so the `__hop_<i>` names never appear in a file TS wrote. A hop's conditions
  compare its table's columns with values and with the checked row's
  (`this.col`).
  `exists ( query )` is any relation (`ExistsRel`).
- **Relations.** A query reads like SQL, each clause wrapping what comes
  before it in order: `from t as a` is `TableScan`, `join` and `left join` are
  `Join` (an absent `on` joins every pair), `where` is `Filter`, `select` is
  `Project`, `distinct on` is `Distinct`, `order by` is `OrderBy` (`asc` is
  the default), `limit`/`offset` are `Limit`/`Offset`, `union(label: q, …)` is
  `Union` and `recursive(seed: …, step: …, frontier: …, dedupe: (…), maxDepth:
  n | fixpoint)` is `Gather`. In a predicate, a column is `scope.col` or
  `col`; `outer.col` and `frontier.col` are the outer and frontier rows'
  columns, `id(row)`, `id(outer)` and `id(frontier)` their row ids,
  `param.name` a query parameter, `session.…` a session value, and
  `json('…')` a literal JSON value the relation IR holds as is.
- **Inheritance.** `allowedTo.op(rel)` holds when the row relation `rel`
  leads to allows `op`. `allowedTo.op(via col)` names the forward column
  itself and `allowedTo.op(via t.col)` the rows of `t` pointing here, for a
  link no relation names. `maxDepth` bounds recursive chains of forward
  relations; a reverse relation (or `via t.col`) takes none, as the TS DSL
  refused one: the engine checks every row pointing here and refuses
  reverse inheritance cycles when it compiles the schema, so a bound would
  be dropped rather than applied. A recursive relation's `maxDepth` is at
  most 64.
  `allowedTo` is a rule's own check: it is not supported inside an
  `exists` yet (its conditions, a hop's, or a relation's predicate), since
  the engine checks inheritance only on the row a rule is for. The reader
  refuses it there ("`allowedTo.op(…)` inside `exists` is not supported
  yet"), naming the rule and pointing at the `allowedTo`; the TS DSL's
  types and builder refuse it too. Repeat the other table's rule inside
  the `exists` instead. Nor is `allowedTo` supported under `not` (through
  `anyOf` / `allOf` / `not`), since the engine checks inheritance only as
  a grant: the reader refuses it with "`not allowedTo.op(…)` is not
  supported yet", the same way.
- `anyOf(…)` and `allOf(…)` inside an expression are `Or`/`And` of any
  number of items; the writer uses them only for fewer than two.
- Nesting deeper than 64 levels is refused.
- `and` binds tighter than `or`; `not` tighter than both. The writer adds
  parentheses wherever a nested `and`/`or` must stay its own node.

Policies map one to one onto the engine's PolicyExpr (§7): comparisons to
`Cmp`/`SessionCmp`/`IsNull`/`IsNotNull`/`In`/`InList`/`SessionInList`/
`Contains`/`SessionContains`, `exists` to `Exists`/`ExistsRel`, `allowedTo` to
`Inherits`/`InheritsReferencing`, `anyOf`/`or` to `Or`, `allOf`/`and` and
condition lists to `And`, `not` to `Not`. The checked row inside `exists`
(`this.col`, `c.col`, `outer.col`) is the session path
`["__jazz_outer_row", col]` the TS DSL compiles it to. The writer prints top-level `Or`/`And` as `anyOf`/`allOf`
objects and every other policy as one string: the shortest spelling that
reads back as exactly the same policy, and otherwise the explicit spelling
(typed literals, `literal(null)`, `exists ( from … )`, `via`), which always
does.
No policy is refused for its shape: only what a deployment would refuse.

**Errors.** Every refusal names the file, the JSON path and, inside an
expression, the exact span, with a suggestion and a correct example:

```text
jazz.permissions.json: tables.chatMembers.read.anyOf[1]:
  exists chatMembers(chatId = this.chatId, userID = session.user)
                                           ^^^^^^
  unknown column `userID` in chatMembers; did you mean `userId`?
  Grammar: https://jazz.tools/docs/reference/app-files#expressions
```

Names are suggested by edit distance among the columns, tables, relations,
operations or keys in scope; syntax errors (`==`, `"…"` strings, a
missing `and`) add a correct example (`e.g. …`).

**Loading.** `artifact::load(app, permissions)` checks both files: every
reference resolves, every policy compiles against the current schema as a
deployment compiles it, every migration passes its lens checks. It computes
each schema hash and the bundle id. `artifact::load_client(app)` checks the
schemas and migrations alone. `write` runs the same checks, so it never
emits files `load` would refuse, and it reads its output back: if the files
don't reproduce the engine input exactly (schema hashes, lenses,
permissions), it refuses with "not supported … yet" rather than write files
that would publish something else.

**Bindings.** Every language opens the same files (alpha.65 made them the
app's source in every language; from alpha.66 they are generated from
`schema.ts`). `crates/jazz-codegen` generates typed bindings from
`jazz.app.json` (`jazz.generated.ts` in TS), which apps commit. They embed
the file's `source`, `sha256:` and the hex SHA-256 of its canonical text
(the parsed file printed canonically, so reformatting the file leaves it
alone; `artifact::source_hash`), and the compiled app a runtime opens
along: `{current, schemas: [{hash, schema}], migrations}`, the bundle
`load_client` lowers, so no runtime parses the readable file. An app with
migrations also embeds `currentVersion`: what admitting them leaves that the
current version needs, for a fresh in-memory store (§10.7), with a digest
(`of`) of the versions and migrations it was computed from. Their second
line names the bindings format. Bindings are stale when their `source` or
format differs; reformatting them doesn't make them stale, and bindings
that can't be read are regenerated (`--check` refuses them). A backend with
only the bindings loads its permissions against their compiled app
(`artifact::load_backend`), with every check `load` runs.

The bindings also record the version the app last generated against, which
is how `jazz-tools generate` tells edits apart: when the file's versions
don't include the bindings' current schema, `tables` changed without a
migration, and generate refuses
("the schema changed since the last version: run `jazz-tools migrations
create --name <name>`") before it overwrites the only copy of that version.
`migrations create` moves that version into `history` under its short hash
and appends a migration (`name`, `from`, and the steps the diff decides:
tables created, dropped or renamed when a removed table is identical to
exactly one added one; columns added with their default or `null`, dropped
with theirs; enums gaining variants at the end need no step). What only the
author can decide is a `TODO:` string: a required column's value for
existing rows, an added column shaped like a removed one (a rename, or an
add and a drop), what a null of a column made required reads as when it
declares no default, or a table change no step describes. A kept column's
type can't change in place, nor can a required one become optional; both are
refused with the supported alternative.

Fixtures: `crates/jazz/fixtures/app-artifact/`; generated bindings:
`crates/jazz-codegen/tests/apps/`.

### 10.11 Null defaults (SQLite engine)

`RequireColumn{column, default}` makes an optional column required; `column`
is its name in the target. It keeps the stored column and rewrites no row
(`crates/jazz/layers/db/src/null_defaults.rs`). A null stays stored, and each
schema version reads it its own way: a version that declares the column
optional reads null, and one that requires it reads its **null default**.

- **One default per version and stored column.** A `RequireColumn` sets its
  target's. A later version that goes on requiring the column takes its
  source's. Once set, a default never changes, so rows a version has shown
  never read as another value; lenses that would give a version two are
  refused. A deploy that edits a deployed default is refused, naming the
  column and both defaults, and so is an upstream whose catalogue has another
  default for a version than the client's app: the client's remote reads fail
  and say why.
- **Everywhere a version reads the column** it reads
  `IFNULL(column, default)`: values, filters, order, groups, aggregates,
  joins, policies, history and time travel. What an authority sends and what
  wakes a live query compare stored images, so they consider a null under both
  readings. A version's indexes on such a column have a twin over the
  expression (`<table>__nx(…)`), which costs space and write time and stays
  when the app goes back to an earlier version.
- **Writes are as sent.** A version that requires the column can't write null,
  nor create a row without it.
  Editing another column of a row keeps its null; writing the default stores
  the default, for every version.
- **References** read a null as the default row's id, everywhere: includes,
  joins and permissions inherited through the reference. Nothing checks that
  the row exists; until it does, the reference dangles like any other.
- **Plain columns only.** Branch columns, merging columns
  (counters, g-sets, text) and encrypted columns are refused, as is a default
  that is null, NaN, too large to store inline, or not a value of the column
  in every version that would read it. A later version can't give a merge
  strategy to a column it would read by a default.
- **Storage.** `_jazz_null_defaults (tbl, col, since, dflt)`, created with the
  first default. The store stays in storage format 1. An earlier server doesn't
  start on it, as it can't read the lens; see
  `dev/proofs/column-optionality-compatibility.md`.
- **On the wire** (`catalogue-null-default-v1`). The catalogue carries each
  default as a cell whose `source` is `$null-default`. Once the catalogue
  contains a null default, the server MUST refuse new links and end existing
  links without `FEATURE_NULL_DEFAULTS` before serving the changed catalogue
  or any rows. This includes thin links and persists across app rollbacks.
  The refusal is `UnsupportedFeature` with retry `Never` and message prefix
  `update_required:`. Capable clients may still use the optional schema.
- **Not the other way.** A required column can't become optional: versions
  already published would meet nulls in a column they require, under a Jazz
  that hands them to the app.

### Current schema and local schema

A store's current schema is installed when it opens; nothing switches it while
it runs. Core is deployed together with its backend: a deployment's schemas,
lenses and permission bundle ship with the binary, are admitted at startup
(`prepare_catalogue_change`), and sessions write by the bundle they pin. No
production path (deploy, HTTP or admin endpoint, sync) activates a schema,
bumps a revision or switches policies at runtime.

Opening under a version newer than any the store admitted installs it: along
the app's lenses when they lead to it (all or nothing), else named against the
latest admitted version. Either way its declaration order becomes tag order
(§10.8), and a version that drops a branch column of the one it follows is
refused. Opening under an older admitted version (an older client, a server
under its genesis) installs nothing.

Admitting a schema never makes it current, and older clients keep their own
local schema view: a client reads and writes by its version's names through
the lenses (§10.5), whatever schema the backend opened under.

Legacy stores remain readable. `_jazz_permissions` and its `activated_seq` and
`read_digest` columns keep their layout; a server whose store holds a
permissions revision from before this change starts under that revision's
schema and policies, and a subscription resume still opens fresh when it began
at or before the last recorded `activated_seq`. No new revision is activated.

## Open Questions

- 🔶 [#1779](https://github.com/garden-co/jazz/issues/1779) — Lens/catalogue lifecycle, validation, administration, and schema projection.

### Detailed issue context

- **Binding-facing lens facade.** TS/WASM/NAPI should expose published
  schemas, migration lenses, and catalogue acks
  as stable facade operations rather than leaking branch-key storage details. The
  ABI should use opaque `SchemaVersionId`/`MigrationLensId` bytes plus structured
  validation errors and deterministic golden fixtures for natural lens behavior.
- **Catalogue admin set.** `AuthorSubject::SYSTEM` is the catalogue admin; the
  implementation has no broader admin set.
- **Explicit schema-version GC.** `INV-LENS-20` forbids automatic deletion of
  published physical lineages or authored variants. If explicit GC is ever added, what completeness,
  branch-key/history, lens, and audit evidence must authorize it?
- **Multiple-parent schema lineage.** Initial admission has exactly one
  lineage-defining parent. Later cross-lenses may add translation paths but may
  not change physical placement. If a future schema must inherit physical
  identities from multiple independently evolved parents, define an atomic
  multi-parent lineage proof rather than making arrival order authoritative.
- **Catalogue sequence unification.** Schema-lineage activation requires an
  authoritative database-wide monotone catalogue sequence; later ordered
  catalogue mutations should enter the same sequence.
- **`RenameTable` payload.** `RenameTable`'s payload is ignored in favor of
  `TableLens` source/target during evaluation. Decide whether the op should be
  removed or the redundant payload should be validated.
- **Catalogue as a separate lane.** The design distributes the catalogue on a
  lane beside read/write sync; the protocol has the message variants but no
  separate-lane enforcement (ch. 8).
- **Schema-projected source nodes.** Some projected historical/current reads
  still materialize rows inside the source resolver. Decide the
  first-class lowered source-node surface for schema/lens projections so
  projected sources compose with the normal query graph instead of staying as an
  inline resolver path.
- **Shared core-supported schema gate.** Keep CLI publish, dev server schema
  load, native/WASM runtime open, and server conversion on one validator until
  the public schema vocabulary and executable core support converge.
- **Dynamic defaults.** Literal defaults are write-origin expansion; dynamic
  defaults need a deterministic time/source rule and policy ordering before they
  can enter the executable subset.
- **Column metadata.** Arbitrary column metadata can help generated UIs, but
  must be versioned, preserved through lenses, and kept separate from executable
  policy/planner semantics unless explicitly promoted.
- **Lens hardening.** Preserve hidden newer fields under old-client writes,
  make lens-path selection ambiguity-aware, allow corrected or asymmetric
  migrations where safe, and define type-changing migrations.
- **Authored-column presence through lenses.** `INV-HIST-8` distinguishes an
  explicitly authored unchanged cell from materialized inherited context, while
  `INV-LENS-11`/`INV-LENS-14` require old-schema deltas to translate through
  lens paths. Define how authored presence propagates through `RenameColumn`,
  `CopyColumn`, `AddColumn`, `DropColumn`, and `TransformColumn`. Until that
  contract exists, a lens-translated version deliberately marks presence
  unavailable and conservatively treats every present translated payload cell
  as authored; this is not a claim of per-column LWW fidelity across a lens.
