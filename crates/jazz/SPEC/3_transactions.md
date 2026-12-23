# jazz — Specification · 3. Transactions & durability

## Overview

jazz separates the decision to accept a write from the question of how widely
that write has propagated. A transaction is either an eventually consistent
write (`mergeable`) or a serializable write (`serializable`). Its state is tracked
on two independent axes: **fate**, the authority's verdict on the transaction,
and **durability tier**, the extent to which the transaction has settled.

This chapter defines that vocabulary, then specifies the lifecycle shared by
both transaction kinds, the durability model, authority admission, serializable
validation, and rejection handling. It builds on ch. 2 for identity and storage,
and it supplies the transaction rules used by ch. 4 (which versions enter
history) and ch. 8 (the wire protocol).

Invariant digest:

- `INV-TX-1`: A transaction MUST NOT expose `open` writes to ordinary reads or subscriptions before commit.
- `INV-TX-2`: Committing a serializable transaction MUST store the commit locally as `Fate::Pending` with `DurabilityTier::Local` and emit exactly one `SyncMessage::CommitUnit`.
- `INV-TX-3`: A commit unit whose `Transaction.n_total_writes` does not equal the delivered version count MUST be rejected by the fate authority as `RejectionReason::MalformedCommit(...)` and MUST NOT ingest version rows.
- `INV-TX-4`: Duplicate commit units with identical payloads MUST be idempotent and return the already-known fate; duplicate units with conflicting payloads MUST fail as `Error::ConflictingCommitUnit`.
- `INV-TX-5`: Core MUST park a commit unit authored under a schema version it does not yet know, with no fate, seq or visible rows, parking a resent copy only once, and MUST decide it exactly once after that schema arrives. Linear history has no version parents, so a unit has no parent prerequisites.
- `INV-TX-6`: A write MUST carry the base of the row image it was made over (ch. 4 §4.6). Core orders writes by its own seq, never by writer clocks: a write overrides every value accepted before it whatever its clock, and Core does not reject a write because the writer's clock is behind.
- `INV-TX-7`: A commit unit whose `tx_id.time.physical_ms()` exceeds the authority admission clock by more than `SKEW_TOLERANCE_MS` MUST be rejected as `RejectionReason::ClientClockTooFarAhead` and MUST NOT leave visible version rows.
- `INV-TX-8`: When Core rejects a transaction, its effects MUST leave the originating node's local view as soon as the rejection is applied, while the node's other pending writes, including edits to the same row, MUST stay visible and settle by their own fates. Rejection cascades only to writes built on the rejected one (`INV-HIST-20`): no other transaction is rejected because of it.
- `INV-TX-9`: Originating nodes MUST retain rejected local payloads in retry storage and remove the rejected versions from normal history; non-origin authorities MUST NOT retain foreign rejected retry payloads.
- `INV-TX-10`: Applying a fate update MUST NOT move `global_time` backward and MUST update `durability` only monotonically upward.
- `INV-TX-11`: Accepted core commits MUST receive a strictly increasing authority-minted `GlobalTime`; the accepted transaction, global-current maintenance, and core `committed_global_time` MUST become durable atomically before publication, and the fate MUST report `DurabilityTier::Global`.
- `INV-TX-12`: Local durability MUST NOT imply upstream survival; committed local transactions that have not reached an upstream tier MAY be lost if local storage is destroyed.
- `INV-TX-13`: A serializable transaction MUST capture the highest authority-committed `GlobalTime` known to its node as `base_snapshot.global_base`. On a history-complete core this is also the complete local-history frontier; on a partial client it is a remote history coordinate, and cold reads MUST hydrate through the authority at that frozen snapshot.
- `INV-TX-14`: Serializable snapshot reads MUST remain stable after later commits and MUST record the read version (including deletion-register versions when deleted) or an absent read.
- `INV-TX-15`: Reads inside a serializable transaction MUST observe that transaction's own pending writes.
- `INV-TX-16`: Serializable authority validation MUST reject when any recorded row read is no longer the globally current content/deletion read version.
- `INV-TX-17`: Serializable authority validation MUST reject when an absent row read has become globally present.
- `INV-TX-18`: Serializable authority validation MUST reject predicate phantoms against the rows the transaction proved it read: every row the predicate returns now, evaluated as the transaction's permission subject, MUST carry a current row proof in the commit, and a proved row the predicate returned at `base_snapshot.global_base` but no longer returns MUST conflict. An aggregate predicate read MUST carry the canonical `jazz.aggregate-read-result.v1` result it observed and no row proofs for the rows it consumed; the authority MUST re-run the aggregate as the transaction's permission subject and conflict iff the result's bytes differ, and MUST reject an aggregate read with a missing or non-canonical result, or a result on a non-aggregate read, as `MalformedCommit`. A serializable aggregate read after the transaction's first write MUST fail with `UnsupportedSerializableRead`, because the authority's re-run does not include the transaction's own writes. Every non-root source a query reads (joined, included or correlated table) MUST be recorded as a predicate read with a proof for each row the reader can see there: its narrowed read (the source under its own filters, restricted by a reverse join chain to rows correlating with parent rows that pass their own filters up to the root) when the source correlates back to the root through key equalities, otherwise its whole table; tables consulted only by read policies are not recorded.
- `INV-TX-19`: Serializable predicate validation MUST be sensitive to `binding_id`/`binding_values` and MUST use the inline query shape without requiring prior shape registration.
- `INV-TX-20`: Serializable write validation MUST be first-committer-wins against each written row's base (ch. 4 §4.6): Core MUST refuse the commit as `SerializationConflict` when a row it writes has, on the branch key it writes, an accepted version its writer never saw (the write maybe conflicts, `INV-HIST-21`), whatever columns either side authored and whether either is a deletion or restore; a write with no base saw no version. A branch-view write whose writer held no head version also saw, over a live base, only what its base on the base's key names, and over a frozen base the version at the cut. On a latest-only table the newest accepted version MUST be the writer's base or a commit of its own it built on. The check MUST NOT change how a write its writer may not make fails. Such a write MUST NOT reach the text merge. Row and predicate read validation remains against the observed visible content/deletion state (`INV-TX-16/17/18`); a base is not that read precondition.
- `INV-TX-21`: Accepted global transactions MUST maintain per-layer global-current tables/change stream.
- `INV-TX-22`: Downstream incomplete serializable bundles MUST be stored but remain invisible for subscription views whose required serializable payload is incomplete; they MAY become visible for a maintained subscription view once that view's required serializable versions are present, even before all `n_total_writes` versions are known.
- `INV-TX-24`: A caller-generated `OpenTransactionId` MUST name mutable work unchanged across local and worker runtimes, MUST be terminal after commit or rollback, and MUST never be accepted by an API requiring the post-commit `TransactionId`; only successful commit transitions `OpenTransactionId` to `TransactionId`.
- `INV-TX-25`: A `CommitUnit` is one durable-publication boundary: canonical transaction/history rows, current/maintained-view inputs, fate/durability metadata, and ahead-current cleanup MUST become observable together. A failed or ambiguous persistence finalization MUST emit no `FateUpdate`, view/subscription update, or peer broadcast; reopen MUST either recover the entire unit or suppress it. Once persistence has completed, or a local publication has transferred to the node-owned ordered persistence queue, observer refresh failure MUST NOT be reported as commit failure.
- `INV-TX-26`: Client-side mergeable mutation staging MAY validate structure, schema, locally required preimages, and transaction consistency, but MUST NOT reject from a local read- or write-policy evaluation. The fate authority alone issues the definitive authorization verdict from complete admitted policy inputs.

## Details

### 3.1 Vocabulary

Transactions are named, classified, judged, and tracked for durability with the
following terms:

- `TxId { time: TxTime, node: NodeUuid }` (ch. 2) names a transaction.
- `TxKind` is `Mergeable` or `Serializable` (the serializable kind keeps its internal name for now).
- `Fate` is `Pending`, `Accepted`, or `Rejected(RejectionReason)`.
- `DurabilityTier` is `None`, `Local`, or `Global` — separate from fate.
- `OpenTransactionId` is a caller-generated UUIDv7 naming runtime-local mutable work. It
  is used unchanged for synchronous, thread-local, and worker-hosted runtimes.
- `TransactionId` names the immutable commit produced by a successful commit and is the
  only identifier accepted by durability waits. The two are nominally distinct.

### 3.2 Lifecycle and the atomic sync unit

A transaction starts as local work in progress. While it is **`open`**, that
state belongs only to the node performing the work; it is not a stored fate and
is not visible to ordinary reads or subscriptions. Open writes become part of
the sync system only at commit (`INV-TX-1`).

Commit is the boundary that turns the work into a syncable object. Both
transaction kinds sync _only at commit_, as one idempotent
`SyncMessage::CommitUnit { tx, versions }`; the authority answers with
`SyncMessage::FateUpdate { tx_id, fate, global_time, durability }` (ch. 8).
Nothing partial travels upstream, and the core holds no open-transaction state.

Every admitted remote transaction payload advances the receiver's transaction-clock
high-water, including transactions loaded by an optimized bulk snapshot. A
subsequent local commit must sort after those observed transactions even if
the local wall clock lags. Host bindings sample Unix milliseconds when reserving
the committed identity; they must not substitute a process-relative counter.
This reservation rule also applies when transaction staging is still waiting
on asynchronous storage. Per-row provenance timestamps remain separate from
the transaction's HLC and do not substitute for the commit-time clock sample.

The API transition is exactly `commit(OpenTransactionId) -> TransactionId`. Opening rejects
a duplicate live `OpenTransactionId`; commit and rollback consume it, and every later
use fails as a closed or unknown open transaction. `TransactionId` does not exist before a
successful commit. A worker command queue therefore carries complete commands
with the caller's `OpenTransactionId`; it does not allocate or translate a second
worker-local handle.

An empty serializable batch is a valid atomic commit and therefore produces a
`TransactionId`. An empty mergeable transaction has no committed unit in the mergeable
history representation, so commit rejects it explicitly and leaves the
`OpenTransactionId` open for rollback; callers must not receive a fabricated
`TransactionId` for that no-op.

The word "atomic" has two relevant meanings here, and the distinction matters.
Upstream, the commit is atomic because it syncs as one idempotent message and the
authority decides the unit as a whole. Downstream, visibility depends on the
maintained subscription view. Rows from a mergeable transaction may surface
independently. Rows from a serializable transaction are view-atomic: a receiver may
ingest a partial serializable payload, but a subscription result may expose rows from
that transaction only once the payload required for that specific view is
complete. Other versions from the same transaction may arrive later, or never be
visible to that view (`INV-TX-22`, ch. 8). In this chapter, "atomic sync unit"
refers to the upstream property.

The unit is protected by two integrity rules. `Transaction.n_total_writes` must
equal the number of delivered version records; if it does not, the authority
rejects the unit as `MalformedCommit` and ingests no rows (`INV-TX-3`). A
delivered commit unit is idempotent when its payload matches a previous
delivery, in which case the known fate is returned. If the same unit is
redelivered with a different payload, it fails as `ConflictingCommitUnit`
(`INV-TX-4`).

### 3.2.1 Durable publication boundary

`CommitUnit { tx, versions }` is the one atomic boundary for both storage and
publication (`INV-TX-25`). The store may internally stage canonical history,
currency/index state, IVM durable terminals, and fate metadata, but neither an acknowledgement nor a derived/subscription payload may
escape until the required durable boundary completes. A local persistence
relay acknowledges only its own durable boundary; it cannot manufacture a
Core acceptance. A returned `FateUpdate` or `ViewUpdate` is publication, not
speculative progress.

Transaction fate reconciliation is independent of carrier scope: an older
pending fragment cannot downgrade a stored terminal fate or erase its global
time. Settlement covers all locally held versions of that transaction, not
only the incoming fragment. Its fate, accepted global-current effects (or
rejection cleanup), and removal from the ahead-current overlay share one
storage-atomic batch. A failed batch leaves the prior durable state intact;
reopen does not scan settled transaction history to repair the overlay. No
clean-close or consistency marker is required for this invariant. Existing
stores containing leftovers from earlier implementations are not repaired.
An async completion/ack is not a second semantic commit.

The commit result and observer refresh result are distinct after this boundary.
Before persistence completes or ordered publication ownership transfers, failure
returns no committed receipt and no subscription or peer update may escape. Once
either condition holds, the caller receives the committed `TxId`/write receipt
even if resident subscription refresh fails. The refresh failure belongs to the
affected subscription error channel (or to retained node-owned retry work), not
to the already-owned commit. Peer ingest follows the same rule: it retains
publication ownership, preserves ordered post-settlement work, and reports
refresh failure without causing the sender to retry an already-published unit.

### 3.3 Durability is not fate

An accepted local publication's persistence continuation belongs to the runtime,
not to an individual `tick()` waiter. Cancelling a tick does not cancel or
restart that storage operation: later owner turns resume the same continuation
in publication order. Actual failure or abandonment of an already-started
persistence operation remains fail-closed and requires reopening the runtime.

A bounded tick may return while a later queued mutation waits for cold storage.
That later preparation must not prevent an earlier publication's storage write
from progressing; final receipt settlement may still need the shared node lock.
Hosts must retain a wakeup route for storage readiness after the tick returns,
and continue driving owner turns. Durability is established by the write's
durability receipt, not by the number of tick polls or a tick returning ready.

Fate and durability answer different questions. Fate records whether an
authority has accepted or rejected a transaction. Durability records how far the
transaction has settled. Because those questions are independent, the two axes
move independently.

A freshly committed write on a durable local runtime is `Pending`/`Local`. An
in-memory client instead authors it as `Pending`/`None`: the write is immediately available
to local reads, but a `Local` wait remains pending until a durable peer explicitly
returns `Pending`/`Local`. When the global authority accepts it, the transaction
becomes `Accepted`, receives a strictly increasing core-assigned `GlobalTime`,
and reaches `DurabilityTier::Global` (`INV-TX-11`). `GlobalTime` is a packed
authority HLC: 46 bits of physical milliseconds followed by an 18-bit logical
counter. It is ordered and monotone but intentionally not dense. Skipped values
after failed speculative allocation carry no missing-transaction meaning.
The authority uses its own wall-clock sample for both the forward-skew check and
HLC allocation; an uploaded transaction timestamp is never the authority clock.
If all 262,144 values in one physical millisecond are consumed, allocation
advances to the next physical millisecond without wrapping or reusing a value.
Only exhaustion at the packed maximum physical millisecond is a typed failure.

Every node maintains an HLC register separately from its known committed
frontier. The register may advance speculatively. On the core, the accepted
transaction, global-current maintenance, and `committed_global_time` advance
atomically at the durable publication boundary (§3.2.1). A downstream node
advances `committed_global_time` only after it successfully applies a validated,
non-pending receipt from its selected authority. Because only cores are
history-complete, the same value proves complete local history only when paired
with `history_complete`; on a client it is a stable coordinate for remote
snapshot reads. No `+1` gap inference participates in either meaning. Recovery
restores the core cut from durable accepted state and a partial node's known cut
from its durable authority receipts.
Accepted global transactions then maintain the per-layer global-current tables
and change stream (`INV-TX-21`, ch. 4). Crucially, **local durability does not
imply upstream survival**: a committed local transaction that has not reached an
upstream tier can be lost if local storage is destroyed (`INV-TX-12`).

`Global` is therefore not a durability flag in isolation. An application
`Global` wait completes only after it has observed all three parts of authority
settlement for that transaction: `Fate::Accepted`, `DurabilityTier::Global`,
and an authority-assigned `GlobalTime`. Hydration or propagation that supplies
only a `Global` durability claim cannot complete that wait (`INV-API-15`, ch.
13).

_Further invariants._ `INV-TX-10` — applying a fate update never moves
`global_time` backward and raises `durability` only monotonically.

**Implementation status.** The reference implementation enforces this
monotonicity; `fate_regressions::stale_pending_fate_update_cannot_regress_accepted`
exercises a stale pending update after global acceptance.

### 3.4 Mergeable transactions

Mergeable transactions are the eventually consistent write path. They give a
writer atomic commit and read-your-own-writes, but **no serializable isolation**:
concurrent mergeable writes to the same row merge by column LWW (ch. 4).

A client or local persistence relay can acknowledge Local durability, but only
Core accepts or rejects a submitted transaction. A locally persisted write
remains Pending until Core returns its outcome. Core evaluates write policy,
reconciles concurrent heads, and records Global durability with a GlobalTime.
Reconnecting and replaying the same commit returns its existing outcome when
its immutable payload matches; local persistence does not bypass admission.

### 3.5 Serializable transactions

Serializable transactions are the write path with serializable isolation. Each one evaluates
against a fixed `Snapshot { owner, global_base, local_base, dots }`. On a
history-complete core, `global_base` is the core's atomically committed global
time (`INV-TX-13`). A partial client has no node-wide global possession
claim: query freshness is carried by per-binding receipts (ch. 8), and locally
held transactions outside a core base are represented by the snapshot's
owner-local component or explicit dots. `local_base` and `dots`
bound which local, not-yet-global transactions the snapshot also includes.
Together these values define the snapshot's _coverage_: the exact set of
versions it can see. The full snapshot model is ch. 5.

Serializable validation depends on knowing which reads influenced the result,
so a serializable transaction records the read set it relied on. A _shape_ is a
content-addressed query graph, and a _binding_ is its concrete parameter values
(ch. 6); a `PredicateRead` records both so validation can re-run the exact query.
While the transaction is open, a point read records either
`RowRead { table, row_uuid, version }` or `AbsentRead`, and a predicate read
(`tx_query` / `tx_current_rows`) records `PredicateRead { shape_id, shape,
binding_id, binding_values }` carrying the inline shape. Snapshot reads stay
stable after later commits and observe the transaction's own pending writes
(`INV-TX-14`, `INV-TX-15`).
An explicit-id `insert` is create-only in a serializable transaction: it performs
the same authoritative point read as `upsert` (recording the `RowRead` or
`AbsentRead`) and rejects rather than replacing a visible, deleted, or
already-staged target (ch. 13, `INV-API-36`).

Commit closes the serializable transaction and makes its writes syncable.
`commit_serializable` mints the `TxId`, stores the writes locally as
`Pending`/`Local`, and emits one commit unit. Until that point, the writes remain
invisible outside the transaction (`INV-TX-2`).

### 3.6 Authority admission

Fate authority is **structural**. A node acts as fate authority exactly when the
host wires it as Core. Clients and local persistence relays cannot accept a
transaction on Core’s behalf. There is no
row-content inference, topology guess, or ambient `is_authority` flag that turns
ordinary sync receipt into acceptance authority.

Authority admission ensures that a verdict is based on complete inputs and on
the same checks for every commit unit. The fate authority first parks — and does
not decide — any unit authored under a schema version it does not yet know.
A parked unit has no fate, seq or visible rows; a duplicate parked unit parks
only once, and the unit is decided exactly once after its schema arrives
(`INV-TX-5`). Linear history has no version parents, so there are no parent
prerequisites to wait for.

Client-side staging is deliberately not an authorization boundary. It may reject
malformed input, an invalid schema operation, or a mutation whose required local
preimage is unavailable for construction, but it MUST NOT evaluate read or write
policy and turn partial local evidence into a definitive denial. In particular,
an update or existing-row upsert still requires read visibility
(`INV-RLS-20`); that rule is decided by the fate authority against its complete
admitted policy inputs, not by the originating client. Local permission probes
remain non-authoritative advice and return `Unknown` when completeness is not
established (ch. 13, `INV-API-28`).

After prerequisites are present, the authority rejects units that violate
clock-skew limits. Mergeable transactions carry no read set, version parents
or causal dependency graph: a caller that needs "only if I observed X" uses
a serializable transaction and its read set (§3.7).

Core orders accepted writes by the seq it assigns, not by the writer's clock,
and it does not reject a write because the writer's clock is behind: each
accepted write applies over what Core accepted before it (`INV-TX-6`, ch. 4
§4.6). A row version names the image its writer made it over (its base), so
history can tell whether the write was made over the row's latest accepted
image. No clock takes part in a merge. A unit whose `physical_ms` is more than
`SKEW_TOLERANCE_MS` (~30 seconds) ahead of the authority's clock is rejected as
`ClientClockTooFarAhead` (`INV-TX-7`), and no visible version rows remain. Write-policy authorization (ch. 7) and, for serializable units, the
validation of §3.7 follow. Only after those checks pass does the authority
assign a new `GlobalTime` and emit the accept fate.

### 3.7 Serializable validation

Serializability comes from validating the assumptions captured by the
transaction's read set. For a serializable unit, the authority re-checks the
recorded reads against current global state:

- a recorded **row read** must still be the globally-current visible
  content/deletion version, or the unit is rejected as `SerializationConflict`
  (`INV-TX-16`): reading visible content `C` conflicts if a later deletion
  `D` hides `C`, even though `C` remains the content-register winner. This is
  separate from a write's own-layer CAS below and is covered by
  `serializable_row_read_conflicts_when_a_later_delete_hides_the_content`;
- an **absent read** must still be absent (`INV-TX-17`);
- a **predicate read** must not have gained or lost rows relative to what the
  transaction actually read (`INV-TX-18`). A transaction proves each row a
  predicate read returns with a row read. The authority re-runs the shape and
  binding now, as the transaction's permission subject, and rejects when it
  returns a row without a proof (a phantom, or a row that changed into the
  result). A proved row the shape returned at `base_snapshot` but no longer
  returns left the result through another row and also conflicts. The base
  snapshot is not trusted for anything else: a partial client may have read
  offline or from a replica that never held every row below its base, so it
  can prepare a serializable transaction offline and commit it later while its
  reads still hold. An aggregate read records only the result it observed
  (`jazz.aggregate-read-result.v1`: one entry per output group, each the
  group's public output cells as typed Groove values, sorted) and is
  validated by re-running the aggregate as the permission subject and
  comparing results exactly: a rewrite that keeps the result is accepted, and
  a partial client that lacked rows computed another result and conflicts.
  Its joined sources record no narrowed reads. Each source a query reads other than its root
  (joined, included or correlated tables) is recorded as its own predicate
  read with a proof for each row it returns, so a row added there conflicts
  even when a proof from another read covers the root. A source that
  correlates back to the root through key equalities (a join chain, an
  include path, an implicit reference or a correlated array) is recorded as
  its **narrowed read**: that table under its own filters, restricted by a
  reverse join chain to rows that correlate with a parent row passing the
  parent's own filters, up to the root's filters. The narrowed read depends
  only on the query and its binding, and it keeps only conjuncts of the
  original query, so it covers every row the query could have consulted
  there, present or absent. A write elsewhere in that table does not
  conflict. A hop through an array of references correlates by membership:
  the narrowed read then requires, through nested correlated arrays, at
  least one parent row whose array holds the row. Implicit root references
  are sync payload that never decides a query's result, so they record no
  read. A query with any other source (a lookup join, a recursive traversal,
  access inherited from a parent row,
  a read of deleted root rows, or any source of a query with policy
  branches, a flat join or a retained relation tree) fails with an error
  naming the read pattern as not supported in serializable transactions yet;
  it is never recorded as a read of the whole table. When the reader's read policy
  filters a source, its read runs as the reader and proves only the rows it
  can see. A partial node's online serializable read hydrates each source's
  read at its snapshot, so rows it never received do not make the read
  conflict; offline, such a read conflicts if the replica lacks a row the
  reader can see there. The tables a read policy
  consults are not recorded: the authority re-runs every predicate read under
  the reader's policies, so a change there conflicts exactly when it changes
  what the reader sees.
  A client that records no proofs for its predicate
  reads conflicts whenever such a read returns rows at validation. Read-set
  validation protects writers that report their reads; it is not an
  authorization boundary, since a writer that under-reports reads is
  validated against what it reported. Invariants every writer must respect
  belong in permission policies.
- each **write** is first-committer-wins against the row image it was made
  over, its base (ch. 4 §4.6) (`INV-TX-20`). Core checks each row the commit
  writes, on the branch key it writes: every version accepted there before
  the commit must be one the writer saw (the base's version and every one
  before it, down its chain of the writer's own unsettled commits). One it
  never saw makes the write maybe conflicting (`INV-HIST-21`), and the
  commit is refused as `SerializationConflict`, rather than written over the
  version it missed (a plain column) or merged with it (a text-merging
  column): serializable writes never reach the text merge. Content and
  deletion are one history: a delete over an image older than an edit
  conflicts, and so does an update over an image older than a delete. A
  write with no base (an insert, or an upsert or delete of a row the writer
  held no image of) saw no version, so any accepted version of the row
  conflicts; the rejection sends the writer the row, so a retry builds on
  it. A branch-view write whose writer held no head version copied the
  base's row: the head must still have no version, and over a live base
  every version of the base's row must be one its base on the base's key
  names (none without one). A frozen base shows its version at the cut,
  which no later write moves, so only the head is checked. A latest-only
  table keeps only each row's newest version (ch. 4 §4.9), and its history
  is linear, so the check is whole there too: the newest accepted version
  must be the writer's base, or a commit of its own it built on. Having
  built on the newest version means having seen the pruned ones. These
  serializable conflicts are where mergeable writes merge instead (ch. 11
  §11.4): the two differ by design.

  The check runs after the commit's write-policy checks, so a write its
  writer may not make (for example a blind upsert of a row it may not read)
  fails as denied, as before, never as a conflict that would disclose that
  the row exists.

  This is checked in addition to, and separately from, the snapshot check
  (a written row's newest version must be in the snapshot) and the read
  validation above: a replica can hold an image of a row it no longer
  watches while its snapshot, its connection position, moves past another
  writer's edit of the row. For example, bob holds a note "The cat sat."
  and stops watching it, alice changes it to "The black cat sat.", and bob's
  snapshot moves past her edit through an unrelated write. Bob's
  serializable update to "The cat slept." over his image passes the
  snapshot check, but missed alice's version: it is refused, and the note
  stays "The black cat sat.". `serializable_stale_base` covers each write
  (insert, update, upsert in both cases, delete, restore) on the root, on a
  latest-only table, on a branch and through live and frozen views, for a
  plain and a text-merging column.

  On an encrypted text-merging column a merge is recorded as a mark and
  completed later by a client's **resolution** row (E2EE §5.7). Marks and
  resolutions are rows of the system table `__e2ee_merge_resolutions`, not
  versions of the row they name: a row read records a version, and neither
  adds one. So a resolution accepted between a transaction's read and its
  commit never causes a `SerializationConflict`, just as a plaintext merged
  value is fixed when Core accepts the write. This holds for any
  resolution, honest or not: the stored resolution wins, so a wrong one by
  an updater changes the value the transaction read without a version and
  without a conflict, attributed only by the resolution row's `$createdBy`.
  That limit is accepted and auditable (E2EE §5.7, §8). Since serializable
  writes never reach the merge, they never create marks either. A resolution travels in
  a commit of its own and never joins an application transaction, so it
  never adds to a transaction's write set.

_Further invariants._ `INV-TX-19` — predicate validation is sensitive to
`binding_id`/`binding_values` and uses the inline shape without requiring a prior
shape registration on the authority.

Before publication, local validation compares a single-table source-row
predicate's `(RowUuid, TxId)` output at the fixed base snapshot against a
comparison snapshot that also covers newly visible non-rejected transactions,
including local writes without an authority receipt. A row outside the
predicate does not cause a conflict; a matching insert, removal, or changed
output-row version does. For example, a read of `bucket = "destination"`
may commit after an insert into `bucket = "unrelated"`, but must reject
after an insert into `bucket = "destination"`.

This local comparison only advances root-table history. Relational predicates
and degenerate whole-table predicates retain conservative local conflict
detection. A root-table aggregate predicate compares its group identities and
public payloads at the base and comparison snapshots, so an input rewrite that
leaves its result unchanged does not conflict locally either; authority
validation compares the recorded result as described above.

Schema migrations must preserve the physical identity used by these checks.
Predicate validation resolves the recorded shape against its matching retained
schema, rather than interpreting its table names in the current schema alone.
Snapshot rows and their version witnesses must use that same schema mapping.

Point-read and absent-read records carry a table name but no schema ID.
Authority validation accepts that name only when all retained mappings for it
identify the same physical table. This supports unambiguous renames.
An unknown name, or a name reused for a different physical table, rejects the
transaction as `SerializationConflict`; neither case may be treated as evidence
that a row is absent. Supporting ambiguous name reuse would require additional
read-set identity information.

### 3.8 Rejection and cascade

Rejection records the authority's decision without keeping rejected foreign
versions in the normal data path. At an authority that did not author the
versions, rejection is audit-only: the rejected versions do not remain in normal
history or current visibility.

Rejection cascades only along bases. Linear history has no version parents, so
the only transactions that depend on a rejected one are writes built on it,
whose images carried its values: those are rejected too (`predecessor_rejected`,
ch. 4 §4.6), and every other transaction is decided on its own. On the originating node the rejected
transaction's effects leave the local view as soon as the rejection is
applied: the pending overlay is refolded without it, while the node's other
pending writes, including edits to the same row, stay visible and settle by
their own fates (`INV-TX-8`). `RejectionReason::CausalityViolation` and
`RejectionReason::Cascade` remain decodable wire values, but Core no longer
produces them. The **originating** node retains its rejected local payload in the
`RejectedTransaction` / `RejectedVersion` retry stores (so it can retry), while a
non-origin authority does not retain foreign rejected payloads (`INV-TX-9`).

Rehydration deliberately does **not** provide application-notification
continuity. If a persistent worker receives an authority rejection while no
foreground runtime is attached (for example, the user closed the app after a
locally durable optimistic write), a later runtime rehydrates the reconciled
data view with that rejected transaction excluded. It does not receive a
retroactive `onMutationError` callback and therefore cannot reliably show a
belated error toast. A runtime attached when the rejection arrives receives the
ordinary one-shot rejection delivery and may acknowledge it; applications that
need durable user-visible outcomes must record their own domain-level status.

### 3.10 Subsumed batch and replay notes

The former batch specs are now interpreted through this chapter's transaction
vocabulary. The old "direct batch" is the ordinary mergeable commit path:
local work is grouped under one `TxId`, syncs as one commit unit, and receives an
authority fate plus durability observations. The old "transactional batch" maps
to explicit serializable or future authority-decided multi-row work: staged writes
are not ordinary visible state until commit and authority acceptance.

Replayable reconciliation is part of the transaction contract rather than a
separate manager. A client may retransmit a locally-authored committed unit until
it observes the unit's fate; authorities answer idempotently for matching
payloads and reject conflicting reuses of the same transaction id. Pending local
state is preview state only. Rejected outcomes must become explicit write state
that applications can observe and acknowledge through the high-level API
(ch. 13).

Prefix/batch storage planning is treated as substrate design for the same model:
storage may choose prefixes, commit segments, or compact catalogues, but the
public semantics remain transaction identity, fate, durability, and view-scoped
atomicity.

## Open Questions

- 🔶 [#1783](https://github.com/garden-co/jazz/issues/1783) — Transaction facade, authority placement, pending cleanup, and durability wording.
- 🔶 [#1782](https://github.com/garden-co/jazz/issues/1782) — Timestamp sanity and merge/history strategy boundaries.
