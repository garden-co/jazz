# jazz — Specification · 7. Authorization (RLS)

## Overview

jazz authorization is row-level security expressed as queries. Policies describe
which authenticated identities may read or write rows; the fate authority applies
write policy before accepting data, and upstream nodes apply read policy before
shipping data to a peer. This chapter defines the policy model, write
authorization, read narrowing, and policy composition. It builds on queries
(ch. 6) and the transaction/fate machinery (ch. 3).

Invariant digest:

- `INV-API-28`: Permission advice is a three-valued, authority-scoped dry run: only the serving authority may issue definitive Allowed/Denied; client-local, offline, incomplete, not-ready, and timed-out requests yield Unknown. Advice is non-mutating and does not reserve a later mutation; its authenticated request/response exchange exposes no policy evidence and is correlation-, cancellation-, replay-, and dedup-safe.
- `INV-API-29`: A Db is a client: facade writes MUST keep permissionsubject == madeby, and a Db MUST reject any attempt to attribute a write to another author. Cross-author attributio...
- `INV-BVIEW-18`: Read and write policy MUST use ordinary branch columns and the same effective branch view as the operation; missing reference/policy evidence fails closed, and Jazz MUST NOT impose a built-in branch-row existence or lifecycle gate.
- `INV-RLS-1`: A non-system commit unit MUST be rejected with Fate::Rejected(RejectionReason::AuthorizationDenied) and MUST NOT ingest accepted version rows when any version in the u...
- `INV-RLS-2`: AuthorSubject::SYSTEM MUST bypass both read and write policy checks.
- `INV-RLS-3`: Policy::owneronly(table, column) MUST compare the named column to claim("user"), where claim("user") is bound from the authenticated AuthorSubject, not from caller-provided q...
- `INV-RLS-4`: A table policy MUST validate as a query shape rooted at the table that carries the policy.
- `INV-RLS-5`: Downstream view emission for a non-system peer MUST only add result members, program facts, and version bundles whose relevant content/deletion versions pass that peer...
- `INV-RLS-6`: Read-policy revocation MUST remove rows from future settled subscription result sets, and the server MUST evict them so the receiving node drops its local copies (`INV-SYNC-14`). Eviction is coherence, not redaction: it makes no confidentiality promise about data a node already received.
- `INV-RLS-7`: A deletion-register version by a non-system author MUST satisfy the table write policy against the current global content version for that row; if there is no current...
- `INV-RLS-8`: A deletion-register version MUST be readable to a non-system identity only when the row has a global content winner and that content winner satisfies the table read po...
- `INV-RLS-9`: Join-based policies MUST require at least one matching joined
  row that reaches the protected row and whose filters pass for the same
  authenticated identity. Joined rows are read from committed state, except
  that a WITH CHECK clause (insert check, update check) of a write in a commit
  unit reads committed main-branch state overlaid with the unit's other
  inserts, restores and updates: such a row contributes its post-transaction
  content once that row's own write checks pass (until then an inserted or
  restored row is absent and an updated row keeps its committed content). The
  unit's deletes are not overlaid: a committed row the unit deletes stays
  visible as committed, and a row the unit both inserts and deletes never
  counts. The protected row itself, USING clauses and
  read-for-write checks read committed state, and writes of any other
  transaction are never evidence, including other pending transactions on a
  self-finalizing node: committed state is authority-accepted (Global) state
  on every decision path. A unit is accepted only if every WITH CHECK
  clause also passes against the unit's full post-state; a write whose policy
  is monotone in the rows present is re-checked there only when a table it
  reads holds a unit write that replaced a row's earlier content (an update,
  or an insert or restore of a row live before the unit) and was not yet
  grounded when it passed.
- `INV-RLS-10`: Query-driven sync MUST compose the root table read policy into the subscribed query and bind policy claims from server-authenticated identity so a client cannot widen...
- `INV-RLS-11`: Relay peer links MUST have an explicit relay transport capability and no permission subject; client-to-Core peer links MUST use the admitted client AuthorSubject for policy-composed reads.
- `INV-RLS-12`: Serializable transaction view shipping MUST be policy-atomic per recipient and maintained subscription view: a non-system recipient MUST NOT receive a result member or pr...
- `INV-RLS-13`: Snapshot and `as_of` reads MUST pass the read policy at the requested cut. Versions still current MUST also pass the read policy now.
- `INV-RLS-14`: Policy evaluation MUST deny when it cannot determine that a policy predicate is satisfied.
- `INV-RLS-15`: Every omitted operation is denied at the serving authority, including when the table has no policy clauses; anonymous permission subjects remain structurally read-only.
- `INV-RLS-17`: A write whose Transaction.madeby differs from the authenticated permission subject MUST be accepted only via a trusted serving node (a Core Node accepting a Trust...
- `INV-RLS-18`: An uploaded commit unit MUST be authorized under the authenticated link identity: a Session link's madeby MUST equal that identity or be rejected, while a TrustedBacke...
- `INV-RLS-19`: A required include MUST be treated as resolvable for a non-system
  reader only when its target row exists as a current row AND satisfies the target
  table's read policy for that reader; a parent whose required target is missing or
  unreadable MUST be dropped from the result set.
- `INV-RLS-20`: Reads performed to execute a write MUST satisfy the target row's
  read policy; every session-authored update and every upsert of an existing
  target therefore require read permission, while row-id deletes do not.
- `INV-RLS-21`: A policy subplan MUST read its dependency tables as raw policy
  evidence without recursively applying those tables' own read policies, while
  still enforcing the complete outer policy under authenticated claims.
- `INV-RLS-22`: A deletion event's authorization and downstream read eligibility
  MUST resolve its stable physical table lineage back to the logical
  table/schema at the relevant frontier; shared deletion storage MUST NOT widen
  authority across tables.
- `INV-RLS-23`: Jazz derives `session.user` and row authorship from the
  registry-admitted account and exact trusted `(iss, sub)` identity. Admitted
  authors use `{account: UUID, identity: {issuer, subject}}`; accountless
  readers cannot author rows. Provider claims remain below `session.claims`
  and cannot shadow the account or identity. External admission MUST reject
  the reserved system issuer and account. Neither identity component may be
  normalized. Whole-structure intern handles are process-local, never wire,
  storage, query, equality, or ordering values.
- `INV-RLS-25`: External JWT metadata MUST preserve the complete verified JWT
  payload at `session.claims[<name>]`, including registered claims `iss`, `sub`,
  `aud`, `exp`, `nbf`, `iat`, and `jti`, plus every custom top-level claim.
  Jazz MUST NOT require, unwrap, merge, or otherwise specially interpret a
  nested `claims` object; it is ordinary metadata when present. Objects
  (including recursively object-containing arrays) remain visible through the
  structured session surface but are omitted, without rejecting authentication,
  from the non-recursive Groove policy identity.
- `INV-RLS-27`: Every `history.<table>` entry MUST pass the history rule, and the current entry MUST also pass the current read policy. Reading a superseded version of a row or its large values MUST pass the table's history rule (`readHistory`): none, all, or a condition whose every way to pass includes a check of current state. `past` conditions hold at an end of the version's own span and never refer to other history; a writer may still name, as the base of its own edit, a version it could read while it was current.
- `INV-RLS-24`: Client mutation staging MUST NOT issue a definitive read- or write-policy verdict from partial local state. Update/upsert read visibility and write policy are enforced by the fate authority against its complete admitted policy inputs.

## Details

### 7.1 Policies are shapes

Each table may define a read policy and operation-specific write policies. A
policy is an optional `Query` (ch. 6) over the protected row's columns and the
authenticated claims for the peer being evaluated. The stored core shape is
`read_policy: Option<Query>` plus `write_policies: WritePolicies`, with
`insert_check`, `update_using`, `update_check`, and `delete_using` clauses.

`TableSchema::new` defaults every clause to `None`. Such a **policy-free table**
denies ordinary user reads and writes at the serving authority. Every operation
requires an explicit grant. Trusted
backend operations use their explicit SYSTEM capability; client-local optimistic
staging does not grant authority acceptance. An anonymous permission subject
remains structurally read-only regardless of table policy. For
update, either `update_using` or `update_check` declares the update operation;
when both are supplied, both must pass. An absent subclause within an otherwise
declared update contributes no additional check. This rule is enforced by the
fate authority and upstream read emission under the policy-owning schema,
including after schema migration or lens projection (`INV-RLS-15`).

An owner-only policy is the canonical single-subject policy: it selects rows
whose ownership column equals the authenticated subject
(`Policy::owner_only(table, column)` is exactly
`Query::from(table).filter(eq(col(column), claim("user")))`). The
`claim("user")` operand is the canonical authenticated `AuthorSubject`, not
the provider's raw `sub` alone and not a caller-supplied parameter
(`INV-RLS-3`). A policy must validate as a shape rooted at the table that carries
it (`INV-RLS-4`), and `AuthorSubject::SYSTEM` bypasses both read and write checks
(`INV-RLS-2`).

#### Authenticated subjects and provenance

Jazz accounts supply stable ownership without defining application profiles.
An account can admit multiple exact `(iss, sub)` identities, but each identity
can only ever belong to one account. External JWT authentication preserves both
components; local-first identities use the reserved Jazz issuer and key-derived
subject. Linking adds admission and never rewrites existing authorship.

`$createdBy` and `$updatedBy` are non-null native author records:
`{account: UUID, identity: {issuer, subject}}`. `session.user` is the
account UUID and `session.identity` the exact login `{issuer, subject}`.
`$createdBy == session.user` compares the account, so it matches rows written
through any identity linked to it; `$createdBy.identity == session.identity`
compares issuer and subject. The same subject from different issuers remains a
different identity. Other pairings, and operators other than Eq/Ne, are refused
at schema compile with an error naming these forms. Accountless sessions have
a null `session.user` and match no whole author record, never the system
account.
Provider `user` claims remain at `session.claims["user"]`; they cannot shadow
this admitted identity.

System rows use the reserved nil account UUID, `urn:jazz:system`, and the
originating node UUID as subject. That provenance survives forwarding and
reopening, but never grants the internal SYSTEM policy-bypass capability.
Normal local system writes retain their separate trusted permission subject.
Whole-structure interns never enter durable or wire encodings. Whole-author
sorting remains unsupported; applications can order an application profile
field or a supported explicit scalar field instead.

The Jazz-owned issuers `urn:jazz:system`, `urn:jazz:local-first`,
`urn:jazz:static-bearer`, and `urn:jazz:anonymous` are reserved. External JWTs
must carry a non-empty issuer and cannot claim any reserved issuer. Internal
admission paths select the latter three only for their named authentication
modes. The distinguished system subject bypasses policy for
internal authority work; it is not a JWT identity and cannot be forged by
supplying claims (`INV-RLS-23`).

#### External JWT claim shape

External JWTs use the standard flat payload shape. `iss`, `sub`, `aud`, `exp`,
`nbf`, `iat`, and `jti` are registered transport/security claims. The complete
verified payload is exposed by name in public `session.claims`, including those
registered claims plus custom claims, `null`, arrays, and objects. The exact
verified `iss` and `sub` determine `session.user`; no claim can replace either
component or create a second authorship identity. A top-level `claims` key is
not special and remains
`session.claims.claims`; Jazz neither requires it nor flattens it. Core policy
evaluation projects only scalar values and arrays whose members are likewise
representable. Objects, and arrays containing an object at any depth, remain
available to handlers but are omitted from the Groove policy identity; they do
not reject authentication. Recursive object-policy values are not supported
(`INV-RLS-25`).

Claim values use their host JSON representation: JavaScript sessions use normal
`JSON.parse` number semantics, while Rust server sessions retain `serde_json`
values. The public session surface does not provide a cross-runtime
lossless-number wrapper.

For the two self-signed issuers, the signed `jazz_pub_key` verifies the proof
and derives `sub`; that proof material is not copied into `session.claims` as
an application policy input. The client and authority therefore bind the same
registered identity metadata when no custom application claim exists, while
issuer-scoped authorship remains exact.
This proof-versus-policy boundary was settled in
[#2518](https://github.com/garden-co/jazz/issues/2518).

### Local-first identity root format

The local-first identity root is outside Groove, row history, sync, and
`AuthorSubject`. It is exactly 32 CSPRNG bytes. Its only portable storage or
export representation is `jazz-auth-v1:` followed by the canonical unpadded
43-character base64url encoding of those bytes. Decoders reject every other
prefix, alphabet, length, padding, and noncanonical form before the value can
reach token minting. English BIP-39 recovery is a direct 24-word/checksum
encoding of the 256 entropy bits (with NFKD/whitespace-normalized input), not
a PBKDF or passphrase-derived seed.

Browser and Expo secure-store adapters share the same codec; plain React
Native must receive an explicit native secure-store adapter. Their logical key
is a versioned hash of byte-exact canonical JSON `{appId, profile}` and never
embeds a raw external subject, PII, or connection/session identifier.
`backendSecret` is a separate deployment admission credential: it is never
persisted by Jazz or Groove, never accepted by client `DbConfig`, and cannot
alter authorship or storage identity. Changing the root creates a new
local-first author. Future root formats use a new prefix and a verified atomic
key-store migration.

Policy evaluation is **fail-closed**: it denies whenever it cannot determine that
a policy predicate is satisfied (`INV-RLS-14`). With the interpreter removed,
this is enforced during policy compilation and claim binding: unsupported
authorization forms compile to no authorized rows in
`NodeState::policy_filtered_current_source_graph_via_query_engine`, and
`NodeState::program_binding_for_shape_and_policy` calls `prepared_claim_value`,
which refuses an unresolved claim rather than binding it as an allowance. The
compiler currently lowers equality and inequality, membership/containment,
boolean composition, columns, literals, and authenticated,
admission-controlled claims: `Eq`/`Ne`/`In`/`Contains`/`All`/`Any`/`Not` over
column / literal / `claim(...)`. `claim("user")` resolves to the authenticated
`AuthorSubject`; raw claim names are supplied by the trusted
admission/session layer and must not be client-supplied query bindings. Predicate
forms the compiler cannot authorize, such as range and null checks, deny until
explicitly supported.

At the public policy DSL boundary, scalar session-claim checks lower into that
same claim predicate subset. `session.where({ "claims.role": "admin" })` lowers
to claim/literal equality, and `SessionInList { path: ["claims", "role"],
values: [...] }` lowers to a scalar claim membership check equivalent to an
`OR` of claim/literal equality predicates. The core server shell accepts
`session.user`, `session.authMode`, and one-level `session.claims["name"]` paths
for these predicates. Flat `session.someClaim` paths and deeper claim paths are
rejected; non-scalar session predicates remain unsupported at this boundary.

### 7.2 Write authorization

Write policy is an acceptance gate, not a post-acceptance filter. The fate
authority evaluates the relevant operation-specific clause **before acceptance**
for every version in the commit unit. If any version fails, the whole unit is
rejected as
`Fate::Rejected(RejectionReason::AuthorizationDenied)`: it receives no
`global_time`, makes no durability claim, is audit-only, contributes no accepted
rows, and causes descendants to cascade as described in ch. 3 (`INV-RLS-1`).

Before table-policy evaluation, the fate authority rejects a commit whose
effective permission subject uses the reserved `urn:jazz:anonymous` issuer.
This structural gate applies to inserts, updates, and deletes received directly
from an anonymous session or relayed by a serving node. It does not change
trusted-backend authority: persisted `made_by` still requires a non-null account
author or the reserved system account with its originating node UUID. Anonymous
reader identities cannot become persisted authors.

For an insert, `insert_check` is evaluated against the inserted row. For an
update, `update_using` is evaluated against the previous content row and
`update_check` is evaluated against the new content row; if both clauses are
present both must pass. For a delete, `delete_using` is evaluated against the row
being deleted. An omitted insert or delete clause denies; an
update with neither `update_using` nor `update_check` denies; and a missing read
policy emits no rows. Missing clauses never fall back to another operation's
policy.

#### Policy evidence inside a transaction

A transaction reads its own writes and nothing else that is uncommitted, and
its policy checks follow the same rule (`INV-RLS-9`). This holds for mergeable
and serializable commit units alike, and wherever a unit's write policies are
decided: at the fate authority, when a node self-finalizes its own commit, and
in terminal relay admission. Without it, a client that applies a transaction
optimistically through its read-your-writes view would have the authority
reject the same transaction, for example a task inserted together with the show
its insert policy requires.

"Committed" here means authority-accepted: every policy subplan of a unit's
write-policy decision (WITH CHECK, USING and read-for-write alike) reads the
Global tier, the current rows whose transactions the authority has accepted,
never the Local read-your-writes view. This holds on every path that decides a
unit: foreign ingest, a node finalizing its own mergeable or serializable commit
(where the unit is already stored Pending and Local, `INV-TX-2`) and relay
admission. So the candidate never justifies itself through its own pending
rows, a committed row the unit deletes is not hidden by that pending deletion,
and no other still-pending local transaction is evidence. The tier is part of
each decision's own checks, not node state: ordinary policy checks on the same
node read the Local view before, during and after a unit decision, and a
decision that is dropped part-way leaves nothing behind.

A WITH CHECK clause judges the row a write leaves behind, so the rows its policy
joins read are committed main-branch state overlaid, row by row, with the unit's
other inserts, restores and updates:

- the unit's deletes are not overlaid. A committed row the unit deletes stays
  visible as it was committed, so an admission can consume the request that
  justifies it in the same transaction. A row the unit both inserts and deletes
  has no committed state and so never satisfies an `exists`;
- a row the unit inserts, restores or updates shows its post-transaction content
  once every version the unit writes for that row has passed its own write
  checks; until then an inserted or restored row is absent and an updated row
  keeps its committed content;
- the protected row itself is the inline candidate and is never overlaid, so an
  `exists` over the written row's own table still sees that row as committed;
- rows the unit does not name keep their committed state, so another
  transaction's writes are never evidence, even while it is in flight.

A commit unit carries its versions as a canonical set, not in the order the
client made them, so the checks run in two stages:

1. **Grounding.** Every write is checked against the evidence above. A row is
   grounded once every version the unit writes for it has passed, and from the
   next round on it shows its post-transaction content. The first round has
   nothing grounded, and an ungrounded row shows exactly what committed state
   shows, so the first round runs every check on committed state alone, with
   no overlaid rows. A failed write is checked again only when a table its
   policy reads has gained grounded rows. Because a row becomes evidence only
   after its own checks pass, writes cannot justify each other in a cycle. If a
   round grounds no new row while a write still fails, the unit is rejected.
2. **Post-state.** When every write has passed, a write whose passing check
   could have seen a different result in the unit's full post-state is
   checked once more against that post-state: committed rows with all of the
   unit's updates applied and its inserts and restores added, committed rows
   it deletes still visible, rows it inserts and deletes left out, and the
   protected row left out as above. Which writes are re-checked depends on the
   policy:
   - A **monotone** policy (see below) can only grant more as rows are added,
     so grounding an insert or a restore cannot turn its pass into a failure;
     only a write that replaces committed content can: an update, or an
     insert or restore of a row that was live before the unit (the unit
     deleted it first). Such a write is re-checked only when a table its
     policy reads holds a replacing write that was not grounded when the
     write passed.
   - Any other policy is re-checked when a table it reads holds any unit row
     that was not grounded when the write passed.

**Monotonicity assumption.** The fate authority treats a WITH CHECK policy as
monotone in the rows present when it is built only from positive evidence:
existential joins (`exists`, `exists` over relations with inner joins),
reachability, inheritance through a schema whose policies are all monotone,
and row-level filters without `NOT`. A policy is treated as non-monotone, and
keeps the full post-state pass, if any part of it uses `NOT` (on any operand),
a non-inner relation join, an aggregate, or a limit or offset, or anything else
that could grant on the absence of a row. Public schemas express `NOT` around
`exists` (`not exists t(…)`: a row is allowed while no matching row exists), and
such a policy always keeps the full post-state pass, so a unit that inserts the
row a `not exists` looks for refuses its own write. A unit's deletes are not
evidence in the grounding rounds, so a write that passes only once the unit has
deleted a matching row is refused (the safe side); it passes once the delete has
committed.

The unit is accepted exactly when grounding passes every write and every write
passes against the post-state. So no write is accepted on evidence the
transaction itself takes away: demoting my own membership from admin to viewer
in the same transaction as inserting a document that requires admin is
rejected, although the insert's check passes while the demotion is not yet
grounded. Both stages run over the canonical set, so the decision does not
depend on the order in which the client made its writes.

The first round reads no overlaid rows. Later rounds build one overlay per
table and share it among their checks; a check overlays only the tables its
policy reads, and still reads every unit row in those tables. A unit whose
writes depend on each other's rows (a self-dependent chain) therefore costs
time quadratic in its size. The post-state pass does not: its overlay is every
row the unit leaves live but the one under check, so a re-check reaches the
unit's rows through the policy's keys, as it does committed rows, and a write
is re-checked only when a table its policy reads holds a later write that could
take its pass away. The overlaid rows the grounding rounds' checks read are
summed over every check after the first round, and a unit whose checks would
read more than 262,144 of its own rows is rejected instead of being evaluated
at unbounded cost. The
rejection is `MalformedCommit` carrying "Reading more than 262144 rows of a
transaction's own writes in its write-policy checks is not supported yet";
applications receive it as a `write_rejected` rejection with that sentence as
its reason. An import whose rows all rest on committed evidence and whose
policies are monotone is decided in the first round, one check per write, and
is never bounded this way.

USING clauses (`update_using`, `delete_using`) and read-for-write checks judge
the rows the transaction acts on, which are the committed rows, so they read
committed state. Deleting a group together with its memberships is therefore
authorized against the memberships the transaction removes. Branch-local
writes are evaluated in their own branch view and take no overlay.

The overlay only holds rows of the candidate unit, never a table-wide read, and
it changes no wire or storage encoding: it is formed from the versions the unit
already carries.

#### Read-for-write authorization

jazz follows PostgreSQL's rule: **reads require read permission, including reads
performed as part of a write** (`INV-RLS-20`). This is not a rule that write
permission implies read permission. The policy unit is the target **row**: jazz
read policies are row-level rather than column-level, so it does not make a
PostgreSQL-style per-column `SELECT` decision.

Every session-authored update MUST be rejected with an authorization error unless
the session may read the target row through its effective view, whether the input
is a partial patch or a full-row replacement and whether it addresses the root
or a branch view. A full replacement must not bypass this rule: identifying and
versioning its target still depends on that target row. Trusted/internal paths
may inspect the authoritative row as policy evidence, but that implementation
privilege does not make a read-hidden row updateable by a session.

The first physical overlay for a branch-view update or existing-target upsert
has no target-row history predecessor even though it read an inherited source.
Every non-root mergeable branch version has mandatory canonical branch-write
intent (ch. 11), so an omitted or relabelled copy cannot be admitted as an
ordinary insert. Its v1 branch-view copy descriptor is the only additional proof that
may satisfy this rule: the authority re-resolves its exact live or frozen source
and evaluates that source's ordinary read policy. The client does not evaluate
or receive policy support, and the descriptor is not a causal dependency,
serializable read set, or CAS precondition.

An upsert asks whether its target row exists. If there is a current target row,
that is a read and an upsert MUST be rejected unless the writer may read it. If
there is no target row, a table with no read policy may take the insert path; a
table with a row policy MUST deny rather than treating an unreadable target as
absent. Callers that only need to create a row use `insert`. A delete addressed
by row id reads no user data and remains available to a write-only principal,
subject to its delete write policy.

`AuthorSubject::SYSTEM` is reserved here for internal bookkeeping, not for deciding
whether a user read is convenient: causal parent links, index maintenance, and
integrity checks such as `ensure_row_not_deleted` may inspect storage under
system authority. Merging omitted user cells and deciding whether an upsert
target exists are user reads and MUST be evaluated as the writer.

Uploaded commit units are authorized under the **authenticated link identity**,
not under the self-declared `Transaction.made_by`. A normal `Session` link must
upload units whose `made_by` equals that authenticated link identity; otherwise,
the unit is rejected as `AuthorizationDenied`. A `TrustedBackend` link may
upload a unit with `made_by != identity`, but write policy is still evaluated
against the link/backend identity while `made_by` remains provenance
(`INV-RLS-18`; compare the local facade attribution rule, `INV-RLS-17`). A
deletion-register version is authorized against the **current global content
winner** for that row, not against the deletion record; a delete with no current
global content is denied (`INV-RLS-7`).

**Deletes of a deleted row.** Deletes of one row all apply (ch. 4,
`INV-HIST-8`), so the authority accepts the delete of a row an earlier commit
deleted, as a no-op, if the writer's delete policy passes either

- on committed state, against the deleted row's content; or
- on committed state with the commit that deleted the row undone: every row that
  commit wrote is read at the version before it, unless a later commit wrote it
  again. Of two transactions that each delete a project together with its
  memberships, the second is accepted too.

Both use the current policies and claims, not those from when the row was
deleted. Otherwise the delete is denied like that of a missing row. Access that
ended in another commit than the one that deleted the row does not count. If the
row's table or one the policy reads is latest-only (`INV-HIST-27`), only access
now counts. A truncation or erasure (ch. 4 §4.10, §4.11) writes its rows again,
so they count as it left them. An erased row is refused as before.

**Rows on several branches.** A delete, update or upsert that names no branch,
of a row that exists on several, asks the writer for a branch only if the writer
may read the row on one of them (or, for a delete, delete it there). Otherwise
it is denied like a write to a missing row.

Partition-relative writes have no built-in metadata gate. Their complete target
tuple is part of the candidate branch-local row, so ordinary table policy may inspect
the bound branch columns or traverse them to application-owned lifecycle and
membership rows. Missing traversal evidence fails closed, and policy is
evaluated in the operation's effective branch view (ch. 11, `INV-BVIEW-18`).

Authorization deliberately separates authorship from permission identity.
`made_by` is the _author_ attribution and is not necessarily the _permission_
identity: a trusted backend (ch. 9, ch. 13) may authenticate as itself while
attributing a mutation to a user. That **attribution-only** case stores user
authorship while evaluating policy against the backend identity. Four identities
are worth keeping distinct:

| identity                                 | what it is                                                   | used for                                                            |
| ---------------------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------------- |
| `made_by` (author)                       | who a mutation is _attributed_ to (`Transaction.made_by`)    | provenance (`$createdBy`); _not_ necessarily the permission subject |
| authenticated identity (`AuthorSubject`) | who a connection authenticated as                            | the subject read/write policies are evaluated against               |
| attribution-only                         | a trusted backend authed as itself but attributing to a user | author ≠ permission identity (ch. 9, ch. 13)                        |
| `AuthorSubject::SYSTEM`                  | a trusted internal system principal                          | bypasses all policies; never implied by relay transport (§7.3)      |

At the facade boundary, attributed writes are core-only unless `made_by ==
authenticated identity`. This prevents a client from forging another user's
provenance while still allowing a trusted core backend to evaluate policy as
itself and store user attribution (`INV-RLS-17`, `INV-API-29`).

### 7.3 Read narrowing

Read policy is enforced at the point where data leaves an upstream node. For
each peer identity, the upstream node narrows what it emits before producing any
result-row add/remove, version bundle, rehydrate output, or query update
(`INV-RLS-5`). Generic, unbound relay traffic has no permission subject and is
not a user query that can be policy-composed. A scope-isolated client relay
instead forwards an upstream
request with a topology-assigned immutable delegated foreground-session binding;
Core narrows under that admitted binding, not under SYSTEM
and not under claims supplied by the relay. A direct client connection
is narrowed under its admitted `AuthorSubject` (`INV-RLS-11`, ch. 9).

Include modes participate in this narrowing rather than sitting outside it. A
required include — an `Include` with `JoinMode::Inner` or `require: true` — counts
as resolvable for a non-system reader only when the target row both exists as a
current row and passes the target table's read policy for that reader. A parent
row whose required target is missing or unreadable is dropped from the result set,
so required-include membership cannot be used as an existence oracle for a row the
reader may not read. Optional and `Holes` includes keep the parent and withhold the
unreadable target instead (`INV-RLS-5`), and `AuthorSubject::SYSTEM` bypasses the policy
half and resolves on existence alone (`INV-RLS-2`, `INV-RLS-19`).

The security boundary is _upstream emission_, not local storage. Read-policy
revocation removes rows from **future** settled result sets, and the server
evicts them: an honest receiving node drops its copy (`INV-RLS-6`,
`INV-SYNC-14`). A receiving node does not re-filter its own local reads or
subscriptions by policy. Eviction keeps honest replicas coherent with what they
may read; it is not redaction, and the spec makes no post-delivery
confidentiality promise against a node that already received data.

A client relay does not become an authority by retaining an authority-selected
result. A scope-isolated relay may publish retained rows and repair payloads to
an exactly same-scope foreground without re-running policy. For Global
results it must use the exact policy-scoped membership emitted by the authority;
for Local results it uses retained knowledge, including previously delivered
rows that a later authority result removes. A relay serves one auth scope
only, and possession of a cached row is never permission to reveal it to
another scope (ch. 9, `INV-EDGE-21..24`).

effective branch-view reads evaluate ordinary table policy over the effective branch-view
view. Partition columns are normal policy-visible values, including references
to application-owned rows that represent a draft or lifecycle when the schema
chooses that model. Jazz has no privileged branch-existence oracle or mandatory
metadata row (ch. 11, `INV-BVIEW-18`).

### 7.4 Policy composition for query-driven sync

Query-driven sync must preserve row-level security while evaluating subscribed
shapes. It composes the root table's read policy into the subscribed shape and
**binds the policy's claims from the server-authenticated identity, not from
client-supplied binding values**, so a client cannot widen its visibility by
choosing a different claim binding (`INV-RLS-10`).

#### Policy dependency authority

An authorization subplan is one complete policy program, not a collection of
user-visible reads. Every table source it inspects is policy evidence and is
read under raw (`System`) authority. Jazz MUST NOT recursively apply a
dependency table's own read policy while evaluating the outer policy. Doing so
would silently change a declared policy `P` into `P AND dependency-policy`, make
the result depend on unrelated policy declarations, and make mutually
referential policy schemas cyclic.

Raw dependency access does not bypass the outer policy. Jazz still evaluates
every filter, join correlation, policy branch, inheritance edge, reachability
seed and step, and other membership constraint declared by that policy. Claims
are bound from the authenticated identity rather than client-supplied values.
Only rows selected by that complete identity-bound program authorize the
protected operation. Failure to compile, bind, or evaluate any required part of
the policy remains fail-closed.

This authority is scoped to policy evaluation. Ordinary queries and includes
against a dependency table still apply that table's own read policy, and policy
evidence does not become independently deliverable payload. Read and write
policy subplans use the same rule.

**INV-RLS-21.** A read or write policy subplan MUST suspend recursive policy
application for all table sources it evaluates and read them as raw policy
evidence. It MUST nevertheless enforce the complete evaluating policy,
including all filters, joins, authenticated claims, policy branches,
inheritance, and reachability constraints. Raw dependency rows MUST NOT become
user-visible merely because they participated in a policy decision, and any
unsupported or indeterminate policy evaluation MUST deny.

Join policies extend that same identity-bound evaluation across relationships. A
join policy passes when a matching row in the joined table reaches the protected
row and its filters hold under the same identity (`INV-RLS-9`).
Policy joins may carry additional source-row equality correlations beyond their
primary join key; these are part of the same join and must be enforced in direct
evaluation, one-shot reads, and maintained subscription views.

Read and write policies are compiled as small boolean programs over policy
atoms. The current atoms include plain column predicates, `reachable_via`, and
`inherits(parent_col)`. Atoms compose with `AND` and `OR`; the composition is
part of the policy program rather than a post-filter outside the query graph.

`reachable_via` supports two seed forms:

- a literal claim value, the degenerate seed used by earlier policies
- a set-valued keyed lookup, written as `seededBy(seed_table, user_col =
  claim(path), group_col)`

The set-valued form includes same-table seeds. For example, a team table can
seed reachability by projecting its own `id` column from rows where
`identity_key = claim(sub)`. The seed relation is an ordinary closure input. A
grant, revoke, or seed-column update flows through normal IVM deltas and updates
maintained subscriptions without rehydrating the whole view.

The canonical relation IR for a set-valued seed projects both the seed
membership's group key and each filtered recursive edge's parent key as the
scalar `id` frontier. The recursive step does not join the parent key back to
the seed table: a reachable parent need not have its own seed-membership or
output-table row. Seed and edge predicates are evaluated before their projected
keys enter the frontier.

Reachability deduplicates projected keys at every step, so cycles terminate.
`MaxDepth(N)` is a semantic cutoff: the seed is depth zero, rows reached by
exactly `N` edges are included, and an otherwise valid `N + 1` frontier is
excluded without being treated as evaluator non-convergence. Consequently,
`MaxDepth(0)` is seed-only and MUST NOT admit a one-hop authorization grant.
The evaluator's independent fixpoint safety limit may still report genuine
non-convergence. An empty seed is a live maintained relation, not a completed
subscription; later seed grants, revokes, seed-key moves, filtered edge grants,
and edge revokes produce ordinary maintained deltas.

`inherits(parent_col)` is also an atom. A child row is readable when the parent
row referenced by `parent_col` is readable under the parent's composed read
policy. Missing or invisible parents fail closed. Parent-policy changes
propagate to children through ordinary maintained-view deltas.

Child insert authorization through `inherits(parent_col)` uses parent
updateability evaluated against whereOld only. The parent row is not changed by
inserting the child, so parent whereNew/update-check clauses are not evaluated
for that child insert decision.

The TypeScript `allowedTo.read/insert/update/delete(relationName)` helpers resolve
only explicit relationship names declared on the protected table, matching
`hopTo(name)`. A forward name lowers to the existing `Inherits` atom using its
stored reference column; a reverse name lowers to `InheritsReferencing` using
its source table and that source's declared forward reference column. Raw column
names and convention-derived aliases are not accepted by these helpers. The
`raw(...)` IR escape hatch retains its column-based contract. This is authoring
resolution only; it does not change schema, wire, or storage encodings.

`allowedTo.<op>Referencing(sourcePolicy, forwardRelationName)` is the explicit
source-table form of reverse operation inheritance. It requires a named forward
relationship on the source table that targets the protected table. In the
following semantics, `viaColumn` denotes that relationship's stored column.
Reverse operation inheritance grants access to a target row only when there exists at least one
row in the source table whose `viaColumn` references the target row and that
source row is allowed for the same `<op>` operation. It does not fall back to
source read visibility, insert/update policy, ownership, or mere existence of a
referencing row. Nullable references contribute no match; reference arrays use membership. For `deleteReferencing`, the source table's `delete_using`
clause is the authority; if no source delete policy exists, enforcing/server
authorization fails closed.

Forward helpers preserve their existing `maxDepth` semantics. Reverse helpers
reject an explicit `maxDepth`, because the current reverse expansion does not
implement bounded recursion; cyclic reverse expansions are rejected during
schema validation (bounded reverse support is tracked in [#3210](https://github.com/garden-co/jazz/issues/3210)). The global `allowedTo` context constrains typed names to the
app's declared relationships; rule compilation additionally validates the
particular protected table and, for `*Referencing`, the source direction and
target. Update `whereOld` and `whereNew` remain separate row-image checks.

_Further invariants._ `INV-RLS-8` — a deletion-register version is readable to a
non-system identity only when the row has a global content winner that satisfies
the read policy for that identity.
that identity's read policy (ch. 12).

### 7.5 Serializable atomicity and historical reads

Serializable transaction view shipping protects recipients from seeing an incomplete
policy-visible fragment for the maintained subscription view. It is
**policy-atomic per recipient and per view**: a non-system recipient receives a
result member or program fact from a serializable transaction only when every
version required for that view is readable to it (`INV-RLS-12`). Versions
outside that view need not be shipped or readable for the view to advance. This
is distinct from serializability (ch. 3) and from write authorization:
it governs only read/view shipping.

Snapshot and `as_of` reads evaluate read policy **at the requested cut**.
If a version is still current, the reader must also have read access now.
If a later write replaced it, the table's history rule applies instead of
the current read policy (§7.6, `INV-RLS-13`, `INV-RLS-27`). These checks
apply to both one-shot reads and subscriptions to a snapshot.

### 7.6 History access (`readHistory`)

Each table has a history rule, `readHistory`, beside its read policy. It
governs superseded versions and the chunks of their large values (ch. 19).
It also gates the entire `history.<table>` listing. A current entry in that
listing requires both `readHistory` and `read` now. A plain read of the
current row requires only `read` (`INV-RLS-27`).

A history rule is one of:

- **omitted**: the default (below);
- **none** (`false`): no superseded version is readable, and `history.<table>`
  lists no version, current or superseded;
- **all** (`true`): every superseded version is allowed. A current entry
  still requires current read access.
- **a condition**, built from current-state checks and `past` checks:
  - `now: cond` holds when `cond` holds for the row as it stands;
  - `past: cond` holds when `cond` held for the version at an end of the
    span it was current over: its own position, the last position before
    the version that superseded it, or, while it is current, now. These are
    the span ends ch. 19.9 checks; a grant that came and went within the
    span is not seen;
  - `hasCurrentAccess()` is the table's own `read` policy as `now`, and
    `hasHistoricalAccess()` is the same policy as `past`. They name the
    policy, not a copy of it: changing `read` changes what they allow;
  - conditions compose with `allOf` and `anyOf`. `{ now: X, past: Y }` is
    `allOf(X, past Y)`.

The default is `allOf(hasCurrentAccess(), hasHistoricalAccess())`: a reader
sees a version when it may read the row now and could read it while that
version was current, for `history.<table>` rows and their chunks alike (ch.
19.9). `readHistory: hasCurrentAccess()` keeps the earlier default, under
which whoever may read the row now sees all of its history.

Every way a history rule can pass must include a check of current state, so
losing read access to a row takes effect at once for its history too. A
deployment computes whether a rule requires current state: `now: cond` with
`cond` not literally `true`, and `hasCurrentAccess()`, do; `past` and
`hasHistoricalAccess()` do not; `allOf` does when any part does, and `anyOf`
only when every part does. A rule that does not is refused, as is
`hasHistoricalAccess()` on its own. Apps that need history without current
access (an audit, a compliance export) read it with a backend handle, which is
not subject to `readHistory` (`INV-RLS-2`).

History is never a condition of a permission. A deployment refuses:

- a policy that reads a `history.*` table;
- `now`, `past`, `hasCurrentAccess()` or `hasHistoricalAccess()` outside a
  history rule;
- `hasCurrentAccess()`, `hasHistoricalAccess()` or a nested `now` / `past`
  inside a `past`;
- `not` around `hasCurrentAccess()` or `hasHistoricalAccess()`;
- inheriting a history rule (`allowedTo.readHistory` does not exist).

So a history rule is evaluated over current state and, for `past`, the
version's own span; no evaluation recurses into another version's history.

**Reads of the past.** A read as of a snapshot or a pinned position, or
through a frozen branch base, reaches the version of each row current at that
cut. When a later accepted write has superseded it, that version is history:
it is shown only when the table's history rule passes for it as it would in
`history.<table>` (`now` over current state, `past` at its span), on top of
the read policy at the cut. With the rule omitted, that is the default,
`allOf(hasCurrentAccess(), hasHistoricalAccess())`: a reader who has since lost
access to a row reads none of its old versions this way either. The version no
later write superseded needs only the read policy. A frozen base's versions
are judged by the base's own branch. The rule gates only the rows the read
returns: rows a policy reads as evidence (an `exists` over another table, a
relation's read policy) are taken as of the cut, ungated. A resumed read that rebuilds its prior
result as of the position it was served at is not a read of the past: those
versions were current then and read live, so no history rule gates the
rebuild; a read through a frozen base opens afresh instead of resuming.

**Reading versus naming a base.** A history rule governs reading. A writer's
delta base, access proof or inherited merge base (ch. 19.4, ch. 19.9) names a
version as the base of its own edit; the authority accepts that base when the
history rule allows the writer to read it, or when the writer could read it
while it was current (the span check of ch. 19.9 under `read`). The second
case discloses nothing the writer did not already hold, and keeps concurrent
edits of large values working under every history rule: two writers editing
the same version, one of whom lands first, still merge without a retry. A
pull of that version's chunks by anyone else is a read, and follows the rule.

The merge inputs of an encrypted text merge (`FetchMergeInputs`, ch. 8 §8.4)
are bases in the same sense: the versions a mark's refs name, which the
replica merging that mark needs to resolve it. They ship to a reader that may
read each such version at its own position (`read` over that version), under
every history rule, so concurrent encrypted-text edits merge the same whatever
`readHistory` says. They are not a way to list history: only the versions a
mark the reader receives names are sent, never a row's other versions.

The authority checks history rules from its own store. A relay judges by its
own store and its upstream judges again when the relay forwards the read, as
for any read (ch. 19.9); the rule travels in the permissions bundle relays
already hold.

### 7.9 Subsumed provenance and permission notes

The former principal-authorship TODO is now part of this chapter's backlog:
commit provenance must identify the Jazz principal that performed the write, not
a row object id or raw external provider subject. Creator/updater provenance is
kept as explicit row/version metadata so created-by permissions survive later
updates and history truncation. Public policy helpers such as `$createdBy`,
`$createdAt`, `$updatedBy`, and `$updatedAt` are authorization vocabulary only
after they can be lowered and validated through the same fail-closed policy
machinery as ordinary columns.

Application-specific auth-mode gating belongs in permissions rather than
process-global flags. The structural anonymous-write denial is the exception:
anonymous permission subjects are always read-only, while policies may further
distinguish anonymous/local/authenticated/backend/system admission modes through
trusted session claims or first-class admission facts. Client-supplied values
must not widen those facts.

### Local current-row availability record v1

A verified complete current-row evaluation may mark a known cached row
`CurrentUnavailable` without disclosing absence or the cause of denied access.
A readable deletion instead carries ordinary native content and deletion evidence;
it is not converted into an access-loss marker.
Only `ClientLocal` current/default application sources apply this exclusion,
before joins, aggregates, windows, and logical limits, including `includeDeleted`.
The exclusion applies to settled cached inputs before they are combined with
ordinary optimistic pending versions. A draft created before or after the
receipt remains visible through that same pending source; applying denial does
not wait for the draft or start edit-specific retries. The durable denial stays
in place, so rejecting or removing the draft cannot resurrect the settled row.
Settled-only reads still exclude the row. Ahead storage can also contain confirmed versions awaiting cleanup; those
settled versions are excluded by exact version identity while distinct pending
versions continue to participate.
SYSTEM, trusted serving sources, authorization proof evaluation, historical
snapshots, and non-default branch views do not consume the marker. Stored row
content remains intact. A fresh verified `Readable` evaluation readmits the row;
query predicate exclusion and unknown or partial answers do not change it.

`jazz_local_row_availability_v1` is a local native Groove typed record store.
Its key is `(policy_digest: Bytes[32], global_table: UUID, row: UUID)`. The
existing collision-checked authority policy directory binds that digest to the
exact subject and canonical named claims. Its value fields, in order, are
`format_v1: U8 = 1`, `unavailable: Bool`, `core: UUID`, `core_epoch: U64`,
`claims_revision: U64`, `policy_epoch: U64`, `settled_through: U64`, and
`evaluation_seq: U64`. Groove's typed-record v1 codec defines the bytes; there is
no additional opaque serializer. Unknown versions, malformed directory keys,
and zero evaluation sequences fail recovery. Global physical table identity
preserves exclusion across schema projections; changing schema does not clear it.

Both unavailable and readable records persist, retaining ordering after clear
and reopen. Within the same admitted Core epoch, evaluation sequence, claims
revision, durable catalogue sequence, and settled cut cannot decrease. Equal
sequences must identify identical records. A different epoch must be admitted
explicitly by the current route owner; a receipt cannot activate itself. Across
Core identities or epochs only durable catalogue sequence and cut are compared. Neither
claims revisions nor evaluation sequences are comparable across epochs. Recovery
restores no live route admission. A newly admitted different Core is a route
owner decision and still cannot regress the app catalogue sequence or settled cut.

Live authority and mutable-input contexts use the existing authorization-scope
capacity. Admission fails when full and never evicts unavailable records. A
caller may retire input sources only after stopping every graph using that exact
context; this releases its route admission and retains durable receipts for lazy
reinstallation. One verified apply batch is bounded by the existing exact-known
row limit. Callers must stop or park reconciliation on an apply/admission error;
they must not report that exclusion succeeded. Native payload ingestion and
verified route/request correlation precede this internal receipt application.

## Open Questions

- 🔶 [#1758](https://github.com/garden-co/jazz/issues/1758) — Canonical session subject/authorship and provenance.
- 🔶 [#1778](https://github.com/garden-co/jazz/issues/1778) — Admission and binding capability surface.
- 🔶 [#1759](https://github.com/garden-co/jazz/issues/1759) — EXISTS and policy conversion.
- 🔶 [#1760](https://github.com/garden-co/jazz/issues/1760) — Session-claim policy conversion.
- 🔶 [#1761](https://github.com/garden-co/jazz/issues/1761) — Relational read-policy grants.
- 🔶 [#1762](https://github.com/garden-co/jazz/issues/1762) — Write authorization for read-hidden and inherited rows.
- 🔶 [#1763](https://github.com/garden-co/jazz/issues/1763) — Bounded, cycle-safe policy graphs.
- 🔶 [#1779](https://github.com/garden-co/jazz/issues/1779) — Policy replacement across schema evolution.

### Detailed issue context

- **Session/auth model for bindings.** `AuthorSubject` is the runtime
  permission subject and reserved `claim("user")` value, but the product boundary needs
  explicit account/user/session/default identity terminology. Define how
  anonymous/local sessions, authenticated users, trusted backends, system links,
  and attribution-only writes map to `AuthorSubject`, claims, and link roles.
- **Admission API.** Server shells need an admission hook that turns
  connection credentials into a link identity, claims, role, expiry, and optional
  backend trust. This hook must be the only source for policy claim bindings;
  client-supplied query bindings must never widen claims (ch. 8, ch. 13).
- **Admission-controlled claim vocabulary.** `claim("user")` is reserved, and
  arbitrary runtime session claims are supported, but the product boundary still
  needs to define which claims are minted by first-party auth integrations,
  custom admission hooks, trusted backend assertions, and local-only sessions.
- **Direct-evaluation predicate expansion.** Direct policy evaluation now
  supports `In` and `Contains` in addition to equality/inequality and boolean
  composition. Range/null predicates remain fail-closed. Decide whether to add
  direct support for the remaining query predicates or reject them earlier in
  policy-specific validation.
- **Policy replacement across schema evolution.** The current implementation
  selects the active policy-owning schema independently for each operation: a
  newer schema replaces a read, insert, update, or delete policy only when it
  declares the applicable clause; otherwise that operation can continue using
  the preceding active policy definition. Decide whether this is the intended
  migration model, or whether every newly activated schema must instead provide
  a complete replacement policy bundle for every surviving table. A
  policy-complete model must define whether an omitted clause means public,
  inherited, or invalid, and catalogue validation must reject ambiguous partial
  replacements. It must also define what replacement means when a table is
  renamed, split, copied, or dropped: whether the old table's policy disappears,
  remains available only for historical/old-schema operations, or must be
  explicitly mapped or tombstoned by the lineage publication. The decision must
  preserve deterministic authorization for old authored versions, live clients
  on older schemas, historical reads, and operation-specific permission advice.
- ✅ **History visibility rule.** Each table decides with its history rule
  (§7.6, `INV-RLS-27`): from current readability alone (`hasCurrentAccess()`)
  to the read policy at each version's own span (`hasHistoricalAccess()`,
  `past`), always with a check of current state. A table without one keeps
  current-row visibility.
- **Write-denial surfacing to clients.** A permission-denied write currently
  never reaches global durability and `AsyncWriteHandle.wait({ tier })` hangs
  instead of rejecting. Clients need a deterministic rejection signal (analogous
  to `SubscribeRejected` on the read path) so denied writes fail fast. Exposed
  by the auth example denial tests (both auth examples excluded from CI until
  this lands; see `dev/CI_NOTES.md` 2026-07-19).
- ✅ **Session references are explicit.** Policy conversion supports the canonical
  `session.user`, the reserved `session.authMode`, and raw provider values only
  under `session.claims.*`. Former flat identity aliases are not retained.
- **String claim validation.** String claim type mismatches in seeded lookups
  should become loud validation errors instead of depending on runtime
  empty-result behavior.
- **Uncorrelated policy `EXISTS`.** Server-shell policy conversion currently
  rejects an uncorrelated membership predicate when the
  predicate is used from another table and has no equality against the outer row
  (`__jazz_outer_row`). Decide whether intentionally uncorrelated membership
  checks are valid policy atoms, how to bound them, and how to lower them
  without creating accidental whole-table authority scans. Exposed by
  `world-tour`'s band-member policy.
- ✅ **Permission introspection is an authority dry-run API, not magic
  columns.** `$can*` columns cannot express _can-insert_ or richer probes. The
  facade methods (`can_insert`, `can_read`, `can_update`, `can_delete`, ch. 13)
  produce `Allowed`, `Denied`, or `Unknown`; only the serving authority may
  issue a definitive result. A local, offline, incomplete, not-ready, or timed
  out client receives `Unknown`, never a local policy decision. Requests are
  evaluated under the authenticated link identity and return only an opaque
  correlation id plus the advice value, never supporting rows, policy reasons,
  or hidden dependency facts. Advice is non-mutating and does not reserve or
  authorize the ordinary optimistic write that may follow (`INV-API-28`).
- **Safe local permission fail-fast.** A future client-local `Denied` may be
  added only when it is mechanically proven that every fact required for that
  rejection is locally complete (for example, proposed-row or structural facts).
  Missing policy support is never denial proof. Local `Allowed` remains
  forbidden without the serving authority.
- **Policy denial reasons.** Policy clauses should be able to return
  structured denial reasons suitable for client errors without exposing data
  from rows the caller cannot read.
- **Partial schema visibility.** Decide whether schema/catalogue visibility is
  all-or-nothing per app, scoped by policy, or split into public shape metadata
  plus protected implementation details.
- **`NOT(INHERITS)` semantics.** Negative inheritance-style predicates need a
  precise fail-closed meaning before the DSL exposes them.
- **Per-column encryption and authorization.** If encrypted columns are added,
  policy evaluation must define what can be evaluated server-side, what requires
  client-side keys, and how key loss/revocation interacts with read policy.

### Bounded current-row availability pilot

The current-row availability exchange is a mandatory part of wire protocol v1,
subject to ordinary authenticated link admission. Its three semantic variants
(`CurrentRowsRequest`, `CurrentRowsReceipt`, `CurrentRowsCancel`) use the existing
named postcard semantic codec and native `VersionCarrier` record encoding. The
wire-v1 corpus pins their bytes. Local persistence uses the native availability
RecordStore defined above; the wire receipt is not serialized as a durable blob.

A request contains at most 64 distinct known `(current schema, logical table,
global physical table UUID, row UUID)` coordinates. Only the default root view
of an unbranched table is supported. Unknown schema, unsupported scope, missing
Core policy-input capability, and unavailable upstream resolve Unknown, never denial. Physical
row addressing bypasses the public `id` field. The host-only complete-policy-input
capability enables Core minting; history completeness and advertised wire roles
do not enable it.

Core evaluates the exact admitted immutable policy binding and captures its
history cut, policy epoch, claims revision and connection-local evaluation
sequence under one node owner lock. Cut and evaluation sequence have independent
monotonic floors, scoped by Core identity, epoch and exact policy binding. The
sequence is not a subscription's authorization generation. Generic
CurrentUnavailable reveals neither existence, deletion, denial cause, nor a
successor version. Readable includes an authorized deleted-row preimage and its
ordinary deletion-register witness so includeDeleted retains its semantics.
Only requested readable physical rows enter native carriers; transaction siblings
and policy-support rows do not. Receivers validate the complete cardinality,
coordinates and immutable context before normal ingestion. Every Readable
coordinate requires a content-layer witness; deletion-only carriers cannot clear
an unavailable marker. Receivers expose typed
outcomes only after that ingestion succeeds.

A local persistence relay may forward the exchange for its foreground. It
retains a bounded mapping from downstream nonce/connection to fresh upstream
nonce, selected admitted Core link and immutable client policy binding. A
delegated client binding remains client-scoped; SYSTEM is not a fallback.
Receipts are admitted only against the still-selected live upstream mapping.
Disconnect, cancellation and authority handoff invalidate requests;
backpressure preserves unsent ownership. This is a local relay forwarding
contract, not an end-to-end signature protocol. Cached data never authorizes a
relay to mint a definitive outcome.

Raw admitted claims are the wire correlation key. After validation, the owner
installs that immutable claims snapshot and derives the effective local policy
key through the normal query policy path before applying durable/source state.
Default and derived author claims must not be inserted into the raw wire key.
SYSTEM has no local exclusion key and still ingests readable native versions.

Access can be lost because a row changes, a related grant changes, or policy
rules change. These causes share one generic unavailable outcome. An empty
filtered query is not proof of any of them. Offline cached reads remain possible
before confirmation; applying confirmation suppresses future ordinary current
results without promising secure deletion of previously disclosed bytes.

The application owner must drive validated durable/source application to
completion independently of a caller dropping its query/request future, or park
normal reads until consistent recovery. Runtime errors and cancellation must not
silently leave a persisted denial paired with still-visible runtime inputs.
The normative pilot invariants are INV-SYNC-37 through INV-SYNC-43 in chapter 8;
implementation and acceptance progress are tracked in #2660 and its PR, not
inferred from the presence of these building blocks.
