# Comparing signed records and compact state proofs

Research snapshot: 2 December 2026. This is a design comparison, not a landed
protocol or a production security assessment. Feature implementation remains
paused. The comparison uses the reviewed Beta 7 source at
`d415f2a323ae0b8c5b131a2b72025ffdb49144a1` and the retained alpha.60 spike at
`b4cbb590852c8f7a0ae10d615937df7ba8658ffa` (`joe/p2p-reads-alpha60`).

The initial comparison below preferred compact Merkle commitments. That
unconditional recommendation is superseded by the [lifecycle comparison](proof-lifecycle-comparison.md),
which adds a stronger direct tracked-state epoch, shared cache storage, update
traffic, repair misses, expiry and eviction. The original measurements remain
a cold-transfer/current-as-of-cut baseline, not a final protocol choice.

## The claim both candidates must establish

An immutable certificate saying “the authority accepted version V” is useful,
but is not equivalent to the spike's current-state proof. For peer permission
evaluation, both candidates must establish that the exact disclosed facts
were current together at a particular accepted authority cut, within the
application's bounded freshness window. They must bind the application,
authority generation and original row provenance. Neither makes a peer's
answer an authoritative or complete query result.

This follows the separation already made by Jazz: E2EE relies on authenticated
authorship, authority policy enforcement and accepted positions at a common
read cut. Its device signatures do not provide transferable proof of those
authority inputs. [Authority assumptions](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L242-L281),
[permission boundary](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L516-L523).

Example: Alice belongs to project P and document D belongs to Q. An atomic
transaction removes Alice from P and moves D into P. Old membership and new
document versions are both accepted, but combining them manufactures an
authorisation that never existed. A collection of accepted-once signatures
does not exclude this combination. Both candidates below require a coherent
accepted view instead. Jazz's existing ledger read likewise rejects evidence
that spans cuts; this is a useful existing invariant, not an existing P2P
implementation. [Ledger read contract](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/layers/db/src/e2ee_ledger.rs#L64-L75).

## Candidate A: direct current-as-of certificates

The authority signs one fact certificate binding a canonical row commitment
and provenance to “current at cut C”. A separate reusable freshness statement
binds C to its observation time, issue/expiry times and issuer generation.
Certificates may be passed across peer hops without another signature.

The row commitment covers the original accepted bytes, including stored E2EE
ciphertext, record identity, branch/version and author/transaction mapping.
Large-value descriptors bind their content roots; individual chunks continue
to use the normal row-bound pull gate. The final encoding must be named and
fixture-pinned before landing; these are conceptual messages, not new wire
bytes.

An Ed25519 signature adds 64 bytes per signed fact, plus binding metadata.
The common freshness statement is shared. The authority can cache each
fact certificate at `(issuer generation, cut, record commitment)`, avoiding
duplicate signing for several readers. [Ed25519 size](https://www.rfc-editor.org/rfc/rfc8032.html#section-5.1).

At the same accepted cut C, expiry can be renewed with one freshness
signature: it is not inherently necessary to re-sign every unchanged fact.
This is valid only when C is still the state the authority is attesting as
current. Reissuing a historical C with a new observation time after the
authority accepted C' would indefinitely refresh stale revoked state.

When the accepted cut advances to C', even a row whose contents did not
change needs a C' current-as-of certificate to participate in the new view.
The receiver cannot infer its continued currency from its old signature.
Bounded, proactive refresh of the facts an online client actually uses is
possible. Re-signing the whole database after each write is not a scalable
fallback; requiring an issuer call for each peer request would defeat the
offline mesh requirement.

A receiver can retain a still-unexpired coherent C while disconnected if its
remembered authority/canonical floors do not forbid it. It cannot combine
that old view with a new record certified only at C'. An extra authenticated
unchanged-fact or change-log mechanism could relax this, but must be counted
as additional protocol and state rather than a free property of signatures.

## Candidate B: a compact authenticated current-fact map

The authority commits tracked current facts into a map and signs its root R,
accepted cut C, generation and freshness fields. A fact is checked by opening
its commitment and reconstructing R from a bounded inclusion path. A batch
proof can share branches among several disclosed facts. Merkle inclusion
authenticates membership under a particular signed root; it does not itself
establish that a root is current. [Merkle inclusion definition](https://www.rfc-editor.org/rfc/rfc9162.html#section-2.1.3).

The retained spike uses all 256 SHA-256 key bits and transmits 256 sibling
hashes: 8,192 bytes per fact, plus a 32-byte private opening and framing. It
also keeps immutable tree nodes, tracked-row metadata, dirty-row tracking and
receiver proof caches. These observations come from the retained primary
source, reproducible with:

```sh
git show b4cbb590852c8f7a0ae10d615937df7ba8658ffa:crates/jazz/SPEC/PEER_READ_FORMAT.md
git show b4cbb590852c8f7a0ae10d615937df7ba8658ffa:crates/jazz/layers/db/src/peer/state.rs
```

That spike commit is a retained local reference and is not included in this
research-only branch. The standalone evaluation scripts below reproduce the
models without requiring the spike checkout.

That full path is an evaluation baseline, not a suitable default for shipping
small rows. A wire-only improvement can omit known empty subtree hashes and
carry a bitmap. The physical tree can also
store only real branch points and leaves, reconstructing unary paths without
changing the original sparse-tree root. That saves node storage but retains
256 virtual levels of hashing. The evaluation below uses that approach, not
a new Patricia hash definition. Its compact proof bytes are an evaluation
encoding, not a production wire contract; any shipping encoding and storage
layout still require versions, canonical decoding and independent fixtures.

If the state root R is unchanged while the accepted cut advances from C to C',
the authority can sign R at C' and all inclusion paths remain valid. When R
changes, witnesses need repair. Newly verified paths can sometimes supply the
changed sibling hashes for an old unchanged fact, so peers can repair and
verify a candidate against R' without getting a new signature for that fact.
This is conditional: an incomplete cache may be unable to repair it, and a
changed or deleted fact must fail verification. It is not a promise that every
cached witness can always be renewed offline.

The authority still needs transactional index maintenance, crash-safe
publication and bounded node reclamation. Receivers need bounded proof
metadata. A compact wire path alone does not solve storage growth or update
write amplification in the old sparse-tree implementation.

## Common security and availability rules

| Case                                                         | Required behaviour in both designs                                                                                                           |
| ------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------- |
| Record bytes, identity, version or provenance altered        | Reject authentication.                                                                                                                       |
| Signed evidence belongs to another app, generation or issuer | Reject; the packet cannot select its own trust root.                                                                                         |
| Permission facts never coexisted                             | Refuse that evidence set rather than mixing individually authentic facts.                                                                    |
| Missing positive permission inputs                           | Retryable unknown; unrelated unproved or pending cache rows cannot fill the gap.                                                             |
| Exact expiry or elapsed freshness window                     | Refuse new peer sharing/admission; retaining bytes does not extend permission.                                                               |
| Known newer revocation/context fence                         | Do not resurrect old permission evidence while its wall-clock expiry is still in the future.                                                 |
| Unseen revocation while isolated                             | Exposure remains bounded by the chosen freshness semantics; neither design supplies instant global revocation.                               |
| Authority is offline                                         | No renewal is invented by peers. Existing eligible evidence can be reused or forwarded.                                                      |
| Newer accepted data arrives from another peer                | Require compatible current-state permission evidence; accepted-once authenticity alone is insufficient.                                      |
| Authority reconnects                                         | Normal authority sync alone advances canonical progress and write fates.                                                                     |
| Publisher storage restored                                   | Prevent reusing old generations/counters for conflicting publications; signatures and roots alone do not detect a fresh receiver's rollback. |

Neither the spike's partial positive map nor direct positive certificates
prove absence, completeness of an arbitrary relation, or completeness of a
query result. The partial map deliberately indexes relevant facts, not every
possible row. Supporting negative policies would require an explicit complete
index/range or absence attestation; arbitrary query-specific authority signing
is outside the mesh design. Unsupported cases continue to fail closed.

Likewise, an account's persisted E2EE floor is useful rollback precedent, but
does not supply expiry, unseen-revocation detection or a floor for all space
state. [Existing account floors](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L2990-L3023).

Stored E2EE cells stay sealed across peer transfer. Neither candidate relies
on the sender possessing a space key or treats that possession as permission.
Large-value chunks must remain reachable through an eligible readable record
version and its cited root, rather than a global hash-fetch interface.
[Existing pull gate](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/layers/db/src/sync.rs#L17674-L17700).

A future split into several authoritative owners needs issuer/generation
bindings per owner. A scalar cut from one authority cannot prove a coherent
cross-owner policy view. Both candidates need the authoritative sharding
contract for that case, or a typed refusal; node-to-node transport is separate
from this accepted-state ordering question.

## Why a signed manifest is not a free third solution

A single signature over a list of current fact commitments amortises signing
without an inclusion path. The receiver must receive the entire signed list:
redacting entries invalidates the signature. Thus bandwidth and verification
grow with every included commitment, even when only one record is requested.

Opaque salted commitments can conceal the contents of undisclosed low-entropy
facts, but the list still exposes its size and costs 32 bytes per entry, plus
openings for disclosed facts. Publishing raw IDs or guessable unsalted hashes
would disclose more than the chosen rows. This matters when Bob's cache
contains records Alice cannot read.

Small, predefined bounded bundles may be a useful batching optimisation.
An app-wide/project-wide manifest can require enumeration of unrelated data;
a query-specific manifest would require authority work for that query.
Unchanged bundles also retain the cut-advancement issue of direct certificates
unless another authenticated version or change mechanism is added. A manifest
therefore needs its own cost accounting; it cannot silently remove both
signing cost and path cost.

## Isolated evaluation and byte accounting

The reproducible model and recorded output are saved alongside this note:

- [Evaluation script](proof-strategy-evaluation.mjs).
- [Recorded synthetic results](proof-strategy-evaluation-results.json).

Run from the repository root:

```sh
node dev/p2p/proof-strategy-evaluation.mjs /private/tmp/jazz-p2p-proof-comparison/results.json
```

This is synthetic Node/OpenSSL analysis, not a Jazz implementation, durable
format, compiled permission-evaluator test or production performance benchmark.
All rows, identities and keys are generated for the model. The sparse-tree
hash domain and 256-level geometry follow the retained spike. Every non-empty
subset of an eight-fact map is checked for multiproof/root equivalence.

The packet comparison includes a common signed freshness header in each
candidate: 128 bytes for direct certificates, 160 bytes including the Merkle
root for the map. A direct fact adds a 64-byte signature. A Merkle fact adds
a 32-byte private opening plus its share of the compact proof. Normal record
bytes/framing, identity credentials and channel encryption are excluded from
both. These totals describe the evaluation encoding, not a final protocol.

The following uses 16,384 tracked facts and deterministic scattered requests.
Facts include application records and permission witnesses; eight facts does
not mean eight application rows with permission evidence excluded. Larger
batches explore amortisation and do not establish an SDK batch-size limit.

| Facts transferred | Direct authentication bytes | Compact Merkle multiproof bytes |
| ----------------: | --------------------------: | ------------------------------: |
|                 1 |                         192 |                             683 |
|                 8 |                         640 |                           3,553 |
|                64 |                       4,224 |                          20,353 |
|               512 |                      32,896 |                          99,173 |
|            16,384 |                   1,048,704 |                         573,598 |

Direct certificates win bytes for the measured small scattered batches. The
compact Merkle packet for one fact is 683 bytes, of which 160 bytes is the
shared checkpoint, rather than an 8 KiB sibling list. A full-map batch favours
the shared proof. The samples are not a worst-case size guarantee or a model
of query locality; proof limits and pathological paths still need bounding.

## Storage and computation

The model keeps only branch points and leaves in the physical tree, while
preserving the old full sparse root. With 16,384 facts it has 32,767 physical
nodes. The sampled one-fact update changes 14 physical nodes and performs
257 hashes. These are in-memory algorithm counts, not SQLite row writes or
file sizes. Persistent indexing, crash recovery, garbage collection, pinned
publication roots and cache eviction are not implemented by this analysis.

Peer storage is also a trade-off. A direct certificate needs its signature
and view reference. The sampled one-fact compact bitmap proof needs 512 bytes
including its opening, before a view reference; the signature itself is 64
bytes. Sharing cached proof nodes/batches may reduce duplication, but the
model does not measure a persistent shared proof cache. The normal row payload
does not need to be duplicated for either scheme.

At first verification, the 16,384-fact eight-item batch uses nine Ed25519
verifications for direct certificates, versus one Ed25519 verification and
2,030 map hashes for the multiproof. Common payload hashing is outside those
counts. Per-fact commitment preparation is also outside these counts. Known
verified heads/facts/subtrees may be cached, so these are cold
authentication counts rather than steady-state request costs.

The local primitive timing sample used v26.14.0, OpenSSL 3.5.9,
on darwin/arm64. Five samples measured 2,000 Ed25519 operations or
100,000 SHA-256 operations each, after warm-up:

| Primitive     | Median microseconds per operation | Sample range  |
| ------------- | --------------------------------: | ------------- |
| ed25519Sign   |                            17.134 | 16.819–19.821 |
| ed25519Verify |                            38.908 | 38.355–42.906 |
| sha256        |                              0.45 | 0.44–0.561    |

These timings exercise Node/OpenSSL and its call overhead, not Jazz's Rust
crypto, WASM, a Durable Object, SQLite or network delivery. They do not establish
an authority-throughput or end-to-end winner. No same-base CodSpeed comparison
or CI-equivalent run was made.

## Renewal and peer-only checks

Both candidates pass the model's same-cut expiry renewal: one fresh signed
statement can renew the same still-current C, without re-signing each fact.

When C advances due to an unrelated accepted write and the tracked root is
unchanged, the old Merkle witness still verifies under the new signed head.
A direct certificate bound to C cannot be relabelled C' by a peer. To serve
that fact at C', the direct candidate needs issuer re-attestation or an
additional authenticated unchanged-state mechanism. It can otherwise continue
to use a still-valid coherent C, subject to remembered state floors.

In the newer-document case, both candidates start with membership evidence
at C. The authority issues the newer document materials at C' before going
offline; the direct candidate gets the new document's C' certificate too.
Authority signing is then explicitly disabled in the model. A peer can use
the new Merkle path to repair the unchanged membership path and verify it
against the already-issued C' root. The old direct membership certificate
cannot establish its currency at C'. Supplying a new membership signature
would make direct verification work, but is exactly the missing issuer work.

Repair is conditional. The model also checks insertion, changed/deleted
membership and multiple changed branches. An insufficient path refuses until
the missing authorised path arrives; a changed membership cannot be repaired
into a grant using its old contents. No peer can issue a fresh authority
checkpoint, extend expiry or bypass a known revocation.

The 11 self-check groups also cover malformed compact paths, signed-head edits,
wrong record/cut/namespace, exact expiry, clock rollback, known newer-state
floors and the atomic membership-removal/document-move counterexample. These
are isolated cryptographic/state examples. They do not validate native database
admission, production parsers, real clocks, durable restoration or the full
Jazz permission language.

## Initial assessment, superseded by lifecycle analysis

The initial proposal was to use a compact current-fact Merkle map for the first read-only mesh, with a
versioned compact path/multiproof format and compressed physical node storage.
Keep the original record/provenance and the normal permission evaluator.
Do not add permanent direct record signatures alongside the map at this stage.

The reason is the primary mesh requirement: newer accepted data should remain
useful when the authority cannot re-attest every unchanged permission input.
Compact proofs can carry reusable commitments from which peers sometimes repair
that evidence. Direct certificates are simpler and smaller on the measured small
batches, but their next-cut renewal dependency is a functional disadvantage for
this requirement. Adding a change-proof mechanism to remove it would need its
own state, privacy and cost analysis.

This decision accepts several hundred bytes of proof metadata per isolated
fact in the measured map, plus more complex authority indexing, in exchange
for that offline capability. It does not accept the spike's fixed 8 KiB paths
or its unqualified storage/update behaviour. Actual storage/write cost and
Rust/WASM verification performance remain unmeasured; the synthetic results
are a reasoned design choice, not evidence that the feature is ready to ship.
