# Proof costs over the cache lifecycle

Research snapshot: 2 December 2026. This reassesses the earlier provisional
Merkle preference using ongoing storage and sync costs, not just cold proof
packets. It is design research; feature implementation remains paused. The
existing isolated evaluation is in `proof-strategy-evaluation.mjs` and its
results JSON. Those results are synthetic Node/OpenSSL and byte calculations,
not Jazz/Rust/WASM/SQLite/network performance.

## Assessment

The lifecycle comparison withdraws the earlier unconditional Merkle recommendation.
Direct tracked-state epochs are the lower-overhead baseline for sparse, stable
and append-heavy best-effort reads. Compact Merkle maps remain a conditional
choice for wide mutable working sets where authority-free witness repair or
keeping many cached facts current justifies the index and update traffic.

The earlier conclusion favoured Merkle too broadly. Compact paths remove the
8 KiB encoding problem, but do not remove authenticated-index maintenance,
proof-cache storage, root churn, repair traffic or failures when repair inputs
are missing. The existing one-change repair case establishes a useful
capability, not its frequency in a busy mesh.

Direct signatures are substantially stronger as a lifecycle candidate when
certificates bind a tracked-state epoch rather than every global accepted
cut. They can reuse certificates across genuinely unrelated writes and can
accept newly registered facts without invalidating the old ones, subject to
the tracking rules below. Their smaller cold packets and simpler issuer state
therefore deserve equal weight alongside Merkle's peer-repair opportunity.

Neither design is a total-cost winner from the existing evaluation alone.
Direct epochs are especially competitive for small hot sets and append-only
growth with stable permissions. Compact Merkle maps are more attractive when
many mutable facts must remain usable across peers, enough current paths or
frontier updates are already available, and issuer signing work is material.

## Preserve the same security claim

The baseline comparison must authenticate exact accepted current facts in a
coherent view. Individually authentic old membership and new document facts
cannot be mixed to invent access. Both designs require expiry checks, remembered
newer-state fences and the ordinary policy evaluator. Neither initial design
proves absent rows or complete query results.

An old coherent view may remain usable until expiry if the remembered-state
rules permit it. This must be the same rule for both designs. It cannot be
used to combine new data from a different state with old permission facts, nor
to ignore an observed revocation. A benchmark which globally rejects old cuts
for one candidate but permits selective old evidence for the other is not
comparing equivalent semantics.

Jazz already requires common-cut accepted ledger evidence and separates it
from pending coordinates. These are existing core guarantees that peer proofs
must preserve, not existing transferable peer authentication.
[Authority assumptions](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L242-L281).

## The stronger direct candidate: a tracked-state epoch

The earlier direct certificate `Fact@C` tied every fact to the global accepted
cut C. That unnecessarily re-signed facts when an unrelated accepted write
advanced C without touching any certified fact.

A fairer candidate is `Fact@E`, where E names an issuer-managed tracked-state
epoch. A shared signed head binds E to the latest accepted cut C and its
observation/expiry times. The head asserts that the certified facts of E still
represent current facts at C. This is a conceptual protocol alternative, not
a shipping encoding or an existing Jazz capability.

Required issuer invariants are:

- Register tracking atomically before issuing a fact certificate.
- Invalidate E transactionally when an already-certified current-epoch fact
  changes, including deletion, visibility or signed provenance changes.
- Do not renew an invalidated E with a new observation time.
- Add a newly certified key to E only if no conflicting certificate for that
  key in E can remain valid. Re-registration cannot hide a prior mutation.
- Keep publication/generation ordering safe across crashes and restoration.

An unrelated untracked write can advance C while E stays fixed. One new signed
head then renews existing certificates. New registration can also keep E if
the preceding invariants hold. This removes a direct-only penalty in the old
unrelated-write model and can avoid Merkle's coverage-root changes on append.

This is not stateless signing. Once a timeless `Fact@E` exists, the issuer
cannot forget its key, allow it to change unobserved, and later renew E. Retiring
a key certified in the current E must invalidate E, or certificate validity
must be bounded by an independently tracked lease. Both choices have costs.
After E has already advanced, a key never re-certified in the new E can be
retired without another invalidation. Certificate cache eviction and tracking
retirement are different operations.

Relevant tracked changes still invalidate the shared epoch. Unchanged facts
needed under the new E require issuer re-attestation, possibly lazily and
coalesced for the bounded facts normal online activity actually uses. The
authority must not sweep and re-sign unrelated tables after every write. It
also must not make an authority call mandatory for every offline peer request.

## Count warm caches, not a proof on every request

Both candidates can cache the signed common head independently. Repeated
requests under that head need a freshness/floor check, rather than a new
signature verification every time. A new or renewed signed head still needs
verification once. A verified-result cache must bind the complete signed input,
issuer and generation; mutable record bytes cannot inherit a cached verdict.

Direct certificates can be cached and reused by `(record commitment, E,
issuer generation)`. The authority can cache each certificate once and share
it among many readers. Renewing a still-current E with the same fact set does
not inherently require signing every fact again. A receiver which already
holds the certificate need not receive it on every request.

A Merkle receiver should not be costed as a permanent independent path per
row. It can share non-default branch nodes, openings and frontier commitments
between records and roots. Cache identity must preserve the node's position
and authenticated meaning, not merely an untrusted hash attached to a row.
Default sparse-tree hashes can be reconstructed rather than stored. Deduplication
can materially reduce storage, but requires indexing, reference ownership,
eviction and cache reconciliation.

With a warm shared head, the incremental authenticator cost is roughly:

- Direct: signatures for the missing fact/epoch certificates, plus references
  or framing. An Ed25519 signature itself is 64 bytes.
- Merkle: missing openings and the missing authenticated path/frontier nodes,
  plus topology/position/framing. A SHA-256 hash itself is 32 bytes.

Neither is the whole packet size. Sender knowledge of the receiver's cache is
not free: include cache hints, acknowledgements, false positives and retry
traffic, or clearly label a perfect-cache-knowledge calculation as a bound.
[Signature size](https://www.rfc-editor.org/rfc/rfc8032.html#section-5.1),
[inclusion proof definition](https://www.rfc-editor.org/rfc/rfc9162.html#section-2.1.3).

## Root churn and repair are sync work

If the Merkle root is unchanged, old paths remain usable under a new eligible
head. If the root changes, a new head alone does not update an old witness.
The receiver needs enough new authenticated hashes to reconstruct that witness.

The isolated evaluation's `repair` helper replaces the sibling at the old/new
record's first divergent key bit. This demonstrates one-change repair. A fuller
shared cache can also use siblings on the shared prefix above that divergence,
so the helper is not the limit of achievable reuse. Equally, a new record's
proof does not reveal the internal updates of every other subtree.

For an unchanged target fact, an available current path can refresh the target's
siblings above their common-prefix divergence and reconstruct the sibling
subtree at that divergence. Changes deeper inside the target-side subtree
still need other current paths or frontier nodes. Several relevant changes
between requests can therefore make one new data proof insufficient. A changed
target must fail verification even if enough hashes arrive.

The actual choices are to receive more current paths with useful records,
receive authenticated proof-only/frontier updates, ask a suitable peer for a
fresh witness, or refuse until evidence becomes available. The first is a
valuable opportunistic case. The others have bandwidth, availability or issuer
work costs that must be included.

Calling changes “unrelated” needs precision:

- Writes outside the tracked fact set need not change R, and need not change
  a correctly designed direct E either.
- Writes to other projects inside a shared tracked map do change R. They can
  invalidate local witnesses despite not changing the user's target records.
- The direct full-fact epoch also changes for a certified fact mutation, but
  it does not transmit a tree delta; it pays issuer re-attestation when the
  next coherent view needs unchanged facts.

Proactively keeping every client's proofs current after every global change
can dominate data traffic. Lazy repair avoids that eager broadcast cost, but
then the warm-path availability assumption must be reduced. Coalescing issuer
publications and refreshing only demanded views is available to both schemes.

## Expiry, retention and garbage collection

Expiry removes eligibility for new peer sharing/admission. It does not require
deleting ordinary stored records, and it does not automatically make every
cached authenticator worthless. A still-current epoch or unchanged root can
be freshly attested later, allowing cached metadata to be reused. Retaining
such metadata is a budgeted cache optimisation, not a new history policy.

Direct issuer storage includes tracking metadata, current epoch/publication
state and the certificate cache. Old certificate-cache entries can be evicted
without invalidating signatures already held by peers. Tracking cannot be
evicted on the same assumption; the lifetime rule above still applies.

Merkle issuer storage includes current authenticated map nodes, tracked facts,
dirty/update state and publication recovery state. A persistent implementation
must reclaim unreachable immutable nodes. It does not inherently need to keep
every old unexpired root and all its nodes: peers can retain their own old
witnesses, and the issuer may choose to issue only current proofs. The current
root and any journal-pinned recovery root still need safe retention.

Merkle receivers can share nodes across retained roots, then reclaim nodes not
reachable from their retained witnesses/frontiers. Every additional retained
root has an index/reference-management cost. Storing only one current root
reduces retention but can discard useful repair or still-eligible old-view
state. Neither “keep everything” nor “expiry deletes everything” is a fair
baseline.

Anti-rollback floors and known-revocation fences are security state, not ordinary
expendable proof-cache entries. Dropping paths or certificates must not clear
those floors. Existing E2EE account floors illustrate monotonic persistent
state, but they are not a complete P2P freshness system.
[Existing floor contract](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L2990-L3023).

## A permission projection is a separate, conditional optimisation

Separating immutable accepted data from fresh access-state projections could
prevent content-only edits from invalidating permission evidence. To be safe,
the compiler must derive every relevant policy field/dependency, including
relation keys, provenance, deletion/visibility, claims/context and deployed
policy revision. Each data version must be bound to the projection against
which access is checked, and access-affecting changes must invalidate it
transactionally. A hand-picked `projectId` or membership list is insufficient
for arbitrary Jazz policies.

This optimisation is available to either candidate. It cannot be counted as
a direct-only improvement. It also must preserve normal version eligibility:
matching today's access columns does not by itself establish that an arbitrary
superseded body is eligible for disclosure. Jazz's pull path checks current
readability and the cited version, including the span in which it was current;
its explicit contract says a version superseded before a grant stays unreadable.
The present lifecycle comparison therefore retains the full-current-fact claim
for both schemes instead of silently adding an archival capability.
[Version-readability contract](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/layers/db/src/sync.rs#L18544-L18665).

## Crossover conditions

| Workload                                      | Direct epoch advantages                                  | Merkle advantages and costs                                                                 |
| --------------------------------------------- | -------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| Repeated reads in a stable view               | Certificates and head reused; no tree                    | Shared paths/head reused; no new proof required if cached                                   |
| Untracked unrelated accepted writes           | E stays fixed; one shared head                           | R stays fixed; one shared head                                                              |
| New tracked append without changing old facts | May keep E and old certificates; sign new facts          | Coverage root changes; new paths/repair needed, but signature amortises a batch             |
| Sparse cold point reads                       | Small fixed certificate overhead                         | More path bytes and map storage, with one head signature                                    |
| Large overlapping batches                     | Certificate signatures remain per fact                   | Multiproofs/shared cache can amortise many paths and signature checks                       |
| Frequent tracked mutations                    | Epoch churn and re-attestation of needed unchanged facts | Map update/GC plus repair traffic; offline repair helps only with sufficient current hashes |
| Many active projects under one root/epoch     | Global invalidation can be broad                         | Unrelated tracked churn can refresh many clients' frontiers; grouping is not free           |
| Expired, otherwise unchanged state            | Reuse after eligible head renewal                        | Reuse after eligible head renewal                                                           |

The decision must include issuer writes and retained metadata, receiver shared
cache sizes, cold/warm/missed-cache traffic, publication frequency, repair hit
rates and actual refusal rates. Primitive timings or a successful one-record
repair do not settle that decision. Until those lifecycle measurements are
included, the earlier unconditional Merkle preference should be treated as
withdrawn, not strengthened by packet compression alone.

This research section adds no product changes or wire/storage contract. The
author inspected source and existing isolated results; no new runtime, browser,
network or production performance test was run for this section.

## Reproducible lifecycle model

The [evaluation](proof-lifecycle-evaluation.mjs) and [recorded results](proof-lifecycle-evaluation-results.json)
compare the stronger tracked-state-epoch direct candidate with a shared Merkle
witness cache. They reuse the original hash model; the repair helper now also
uses current sibling hashes above the divergence point, rather than replacing
only one sibling. No product implementation or network exchange is exercised.

```sh
node dev/p2p/proof-lifecycle-evaluation.mjs /private/tmp/jazz-p2p-proof-comparison/lifecycle-results.json
```

The model has 16,384 tracked facts, a peer holding 1,024 facts, and eight
unchanged cached facts demanded after a coalesced publication. Tracked-edit
cases explicitly edit a fact certified in the current direct epoch, invalidating
that epoch. This is not an assumption that every write invalidates it: edits
to untracked or obsolete-epoch-only facts need not do so. Certificates are
refreshed lazily for demanded facts unless the full-cache column says otherwise.

Data bytes, credentials and channel encryption are excluded equally. Available
new-record paths represent genuinely newer authority-published state reaching
the mesh; their authentication bytes are charged, rather than assumed free.

## Resident proof-cache cost

The logical comparison shares Merkle nodes rather than retaining a complete
independent proof for every cached fact. The serialized snapshot is a compact
space lower bound, but rewriting such a whole blob for every small update is
not an acceptable incremental storage implementation. The indexed sibling
cache is one practical lookup-oriented model, not an optimal schema.

| Cached facts | Direct signatures + epoch references + head | Shared Merkle snapshot | Indexed shared Merkle payload |
| -----------: | ------------------------------------------: | ---------------------: | ----------------------------: |
|            8 |                                       704 B |                3,273 B |                       3,791 B |
|           64 |                                     4,736 B |               18,603 B |                      23,217 B |
|        1,024 |                                    73,856 B |              159,478 B |                     233,309 B |
|        8,192 |                                   589,952 B |              501,428 B |                   1,074,105 B |

Actual SQLite files were also populated using representative metadata-only
schemas with 4 KiB pages. Application rows were excluded. These figures include
the fixture's keys and indexes, but not a finished production layout, copy-on-write
root pinning, reference counts or GC indexes/queues. They are illustrative
SQLite observations, not Jazz storage benchmarks or lower bounds on every
possible Merkle representation.

| Role                            |                                           Direct epoch fixture |  Shared Merkle fixture |
| ------------------------------- | -------------------------------------------------------------: | ---------------------: |
| Peer, 1,024 cached facts        |                                                        128 KiB |                360 KiB |
| Authority, 16,384 tracked facts | 0.70 MiB tracking only; 2.53 MiB with latest-certificate cache | 5.90 MiB current graph |

The authority may keep direct signatures in memory or regenerate them; durable
tracking/epoch state is still required. Merkle still needs a maintained
authenticated index. Neither cache may grow without a reclamation policy.

## Ongoing sync cost

A stable eligible epoch/root needs no authenticator on each repeated read.
A newly needed shared head is 128 bytes in the direct model and 160 bytes in
the Merkle model. This also covers untracked unrelated accepted writes.

The following includes the incoming new-record authenticators and any extra
authentication needed for the eight unchanged cached facts. The cache-aware
Merkle column retains proof shape but replaces matching hashes with cache
references. It requires an agreed cache state; the full-refresh column does
not assume that optimisation. Additional proof material is charged even when
its availability from another peer is not guaranteed.

| Tracked edits since old view | Current new-record paths available | Direct epoch | Cache-aware Merkle | Full Merkle refresh | Cached facts repaired without extra paths |
| ---------------------------: | ---------------------------------: | -----------: | -----------------: | ------------------: | ----------------------------------------: |
|                            1 |                                  1 |        704 B |              296 B |               648 B |                                       8/8 |
|                           16 |                                  1 |        704 B |              862 B |              2974 B |                                       2/8 |
|                           16 |                                  8 |       1152 B |             2297 B |              4537 B |                                       6/8 |
|                          128 |                                  1 |        704 B |             1553 B |              3505 B |                                       0/8 |
|                          128 |                                  8 |       1152 B |             3608 B |              6232 B |                                       1/8 |

For eight append-only registrations without mutation of an already certified
fact, direct certificates plus the new head cost 640 bytes, against 1597
cache-aware Merkle bytes (3133 without cache references). Existing direct
certificates remain eligible, so append-only growth is a genuine direct-epoch
advantage. Merkle coverage changes, although the supplied new paths can repair
the old witnesses in this example.

Keeping the entire 1,024-fact cache fresh is a different workload from serving
eight hot facts. A direct invalidation would need 65,664 bytes to re-attest the
whole cache, including its head. With 16 tracked edits the ideal Merkle frontier
patch lower bound is 735 bytes; with 128 edits it is 4661 bytes. These lower
bounds exclude finding current hashes, cache inventory negotiation, pinned
historical roots and dissemination. They must not be presented as an already
implemented or always obtainable update stream. A direct implementation need
not refresh that whole cache when only eight facts are used.

## Repair availability under intervening changes

Twenty deterministic random-key trials per case measured whether available
current paths cover all changed siblings of an unchanged witness. The predictor
was checked against cryptographic reconstruction for 15 sampled targets. These
are synthetic distributions, not observed Jazz application or project locality.

| Tracked edits | Available current paths | Individual unchanged facts repaired | Complete eight-fact sets repaired |
| ------------: | ----------------------: | ----------------------------------: | --------------------------------: |
|             1 |                       1 |                                100% |                              100% |
|            16 |                       1 |                               8.67% |                                0% |
|            16 |                       8 |                              57.81% |                             4.38% |
|           128 |                       1 |                               1.25% |                                0% |
|           128 |                       8 |                               9.45% |                                0% |

The one-change case overstates general mesh availability. When many changes
intervene, a small number of new paths often cannot update all permission
inputs. Merkle can still obtain further authenticated hashes from eligible
peers, but those reads and bytes are real work. Direct epoch certificates
cannot be minted by peers after invalidation either; a peer must already hold
the new issuer-issued certificate. Neither comparison invents online authority
availability or treats missing proof as a grant.

## Metadata writes, expiry and eviction

A single representative 16-edit publication produced the following SQLite WAL
sizes. This measures the fixture transaction only: not fsync latency, total
filesystem I/O, Jazz write amplification or cross-platform performance. No
claim should be drawn that one production database is faster.

| Peer operation                                  | Direct metadata WAL | Merkle metadata WAL |
| ----------------------------------------------- | ------------------: | ------------------: |
| Renew head only                                 |             4,152 B |             4,152 B |
| Refresh eight hot facts                         |            32,992 B |            20,632 B |
| Refresh entire cached proof set                 |           127,752 B |           123,632 B |
| Evict half of cached facts and unused witnesses |           127,752 B |           358,472 B |

Both head-only updates dirtied one 4 KiB page. Merkle updated more indexed
metadata rows for the sampled hot refresh, but those rows packed into fewer
pages than the eight scattered direct certificates. On eviction, Merkle
deleted shared witnesses only when no retained fact needed them; it deleted
2,821 metadata rows versus 512 direct rows. Neither fixture file shrank
automatically; both left free space for reuse. Real incremental GC must find
unreferenced nodes using bounded bookkeeping, not rescan all cached facts
as this analysis does to construct its oracle deletion set. That bookkeeping
is not included in the fixture's layout.

Expiry invalidates sharing eligibility, not the mathematical hashes or
signatures and not ordinary retained application bytes. Keeping bounded
authenticator caches allows one genuine eligible head to restore reuse when
E/R is unchanged. Clearing every proof at expiry needlessly creates cold-read
traffic. If E/R changed, old material may be insufficient even after a new
head arrives. Anti-rollback/security floors survive ordinary cache eviction.

The direct issuer cannot retire a key certified in its current E and then
keep renewing E: that could resurrect an old signed fact after the key
changes unobserved. It must invalidate E, or enforce a bounded certificate
lease and keep tracking until that lease ends. Leases cap issuer retention
but require new fact signatures after lease expiry; they do not have the same
head-only renewal cost as timeless epoch-bound certificates. Keys whose
certificates were already invalidated by an epoch advance can be retired
without another advance if never certified in the current epoch.

The lifecycle evaluator passes 8 groups, including an explicit unsafe restart
counterexample when tracking is forgotten, correct restoration/invalidation,
expiry reuse, tracking retirement and the accepted-position bound for a newly
registered same-epoch record. Original model checks also pass after the shared
repair helper was strengthened. This is analysis, not a production certificate
issuer, wire parser or durable cache implementation.

## Recommendation after lifecycle accounting

The earlier unconditional choice of Merkle is withdrawn. Its authority-free
repair capability is real, but the original one-change example did not account
for how often a node lacks enough current paths, or what repairing a wide
cache actually costs. Direct epochs remove the earlier penalty from untracked
accepted writes and remain reusable across append-only registrations.

For the agreed best-effort first read path, direct tracked-state epochs are
the lower-overhead baseline to carry into the next whole-path validation.
They trade that simplicity for more refusals after an epoch-invalidating
change when no reachable peer has the newly issued certificates. This is an
availability limitation, not permission to mix old and new states.

Compact Merkle maps remain justified when a wide mutable shared working set
needs to stay peer-servable across changes and enough current frontier material
can be distributed at an acceptable cost. That choice needs an explicit proof
domain and update strategy. A global map with uncharged broadcast updates is
not an acceptable default; a global epoch with eager whole-database re-signing
is not an acceptable direct baseline either. No two-scheme production feature
is proposed by this comparison.

Physical layout, GC/root pinning, actual refusal rates, normal Jazz admission
and Rust/WASM/network performance remain unvalidated. Feature implementation
stays paused.
