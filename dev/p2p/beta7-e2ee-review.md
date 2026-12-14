# Beta 7 E2EE and the read-only P2P plan

Reviewed 2 December 2026 against `v2.0.0-beta.7`, commit
`d415f2a323ae0b8c5b131a2b72025ffdb49144a1`.
Design record: <https://github.com/garden-co/jazz/issues/4359>.
This is a source review. Implementation remains paused; no tests were run.

## Assessment

Beta 7 changes the implementation seams substantially, while reinforcing the
plan's separation of identity, permission, accepted data and delivery. Reuse its
Rust E2EE mechanisms and account/device verification rather than continuing the
alpha.60 TypeScript crypto construction. Keep independently verifiable
permission state and authority acceptance: the E2EE protocol does not supply
either as transferable proof for an untrusted peer.

For the first encrypted peer reads, require the recipient to hold the needed
space key already. Receiving a newer accepted encrypted row and acquiring a
previously unknown space key are separate milestones in the current code.

## Crypto reuse moved into Rust

The experimental `jazz-tools/e2ee`, `jazz-tools/e2ee/browser` and
`jazz-tools/e2ee/native` entry points, their NAPI sodium functions and their
libsodium dependencies were removed. The earlier P2P channel's adapter imports
therefore need replacement rather than a mechanical rebase.
([removal changeset](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/.changeset/remove-experimental-e2ee-crypto.md#L1-L6))

`jazz-e2ee` is now an I/O-free Rust implementation shared by native and WASM.
It supplies cell encryption, symmetric key wrapping, HPKE public-key sealing,
signatures, equality tokens, streaming and typed account/space protocol replay.
Its role traits and mechanism registry include explicit selection and reader
allow-lists; unsupported or retired mechanisms are refused.
([crate boundary](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz-e2ee/src/lib.rs#L1-L28),
[role traits](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz-e2ee/src/agility.rs#L141-L241),
[configuration and allow-lists](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz-e2ee/src/agility.rs#L292-L349))

P2P should use those mechanisms if it needs application-level packet encryption,
with separate contexts and ephemeral session keys. Stored space keys are for
content, not peer transport sessions. The existence of encrypted cells does not
protect plain columns, peer requests or permission evidence in transit. Decide
which transport already provides the required protection before introducing
another channel protocol. Reusing the primitives does not itself specify or
validate a peer handshake.

## Identity is useful evidence, not read permission

The E2EE account ledger binds device signing/sealing keys to an account through
roots, approvals and account successors. Public replay checks signatures and
whether the signing device was active at the relevant accepted position. This
is a useful existing verification path for an encrypted app's peer identity,
subject to proving possession for this particular connection and authenticating
the ledger's accepted order. A login and an approved E2EE device are distinct.
([account/device terms](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L285-L310),
[account replay](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L997-L1066))

The specification explicitly leaves permission decisions to Jazz. E2EE replay
authenticates cryptographic records but does not decide which rows an account
may read; holding a key grants no Jazz permission. Its accepted positions and
common read cut are inputs supplied by Jazz, not signed proof of server
acceptance. Passing peer-supplied rows into pure replay would not establish
their acceptance or completeness.
([authority boundary](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L242-L281),
[permission boundary](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L494-L523),
[accepted-position validation](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz-e2ee/src/protocol/position.rs#L11-L25))

The existing renewable peer identity/permission proposal must still cover the
account, application, governing permissions and expiry. A public E2EE device
key alone does not establish a current app session or its claims. A
non-encrypted app must also be able to use P2P without enrolling into an E2EE
space/key lifecycle. Likewise, the backend is intentionally not an E2EE
participant, so a common client/authority-node connection cannot require every
node to hold an E2EE device or space key.

## Accepted images remain a separate sync concern

Cell authentication binds ciphertext to its application, space, table, row,
column, key epoch and logical type. It does not bind the authority's accepted
position or establish which transaction won. Peer data must retain its original
stored ciphertext and normal row provenance, with independently verified
authority acceptance; decryption/re-encryption by the sender is not a substitute.
([cell and stream contexts](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L2491-L2550))

The released `visible_read` and `capture_snapshot` paths still treat additional
visible positions as this node's own accepted/pending work. They do not provide
general admission of an untrusted peer's newer accepted rows. That integration
remains necessary, with peer visibility kept separate from authority progress,
query completeness and Global durability.
([visible read](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/layers/db/src/sync.rs#L9060-L9106),
[snapshot capture](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/layers/db/src/sync.rs#L11182-L11229))

## Ciphertext still needs permission checks

Every member receives the space's keys even if additional conditions in the
space's read rule withhold particular rows. A member can decrypt any ciphertext
of that space which it obtains. Consequently, "Alice has the key" or "Alice is
a member" cannot replace Bob's full read-policy check. Sending protected
ciphertext to an unauthorised recipient is still a potential disclosure.
([documented limits](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/docs/content/docs/e2ee/limits.mdx#L47-L64))

This supports the agreed flow: Alice proves identity; Bob evaluates her access
from sufficiently fresh accepted evidence; missing evidence is a retryable
refusal. Bob may refresh evidence under his normal rights while online. Peers
must not use a privileged backend's keyless access as a user-facing permission
bypass.

## Revocation has two independent effects

Deleting membership stops ordinary server delivery, but the removed member
retains old keys. A rotation excludes that account from later keys; devices
that are offline or have not learned of the rotation can still write under the
old key. Those values remain decryptable by the removed account if it obtains
them. Removal cannot recall previously disclosed plaintext or keys.
([member removal and rotation](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/docs/content/docs/e2ee/sharing-and-keys.mdx#L158-L188),
[device removal](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/docs/content/docs/e2ee/devices-and-recovery.mdx#L79-L87))

P2P must therefore stop serving on a known access revocation regardless of key
rotation, and retain the application's bounded validity for unseen revocations.
The peer freshness window does not guarantee that all devices have rotated
content keys within that window.

E2EE already persists account floors: a later read cannot go backwards in cut,
generation or authenticated account chain. These are useful shared concepts
for replay protection. They do not have a validity deadline, do not discover an
unseen removal and do not establish completeness of arbitrary permission rows.
Spaces explicitly have no E2EE floor. A peer-serving permission checkpoint
therefore remains separate from an E2EE account floor.
([account floors](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L1123-L1144),
[persisted floor format and limits](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L2990-L3023))

## Offline keys and best-effort warming

The local-first encryption runtime's `readable()` allows a returning device to
open cached encrypted rows with its already held keys and observed catalogue
identities, independently of online account verification. `ready()` can need the
server. There is a browser wrapper caveat: through `db.encryption` on a Db that
started thin, `readable()` first waits for the runtime and account verification
within a shared 30-second deadline. P2P reads should preserve the offline-capable
local-first path rather than add online verification merely to use a held key.
([public readiness contracts](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/packages/jazz-tools/src/encryption/index.ts#L283-L292),
[offline readability](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/packages/jazz-tools/src/encryption/index.ts#L357-L379))

Acquiring an unknown space key currently needs the authority and account
verification in this run; `acquire_full` rejects when offline. Deliveries,
rotation and repair are online-only protocol operations. A peer can supply
valid encrypted bytes while the UI still cannot decrypt them. Supporting
offline acquisition from peer-carried ledger evidence would need an explicit
integration preserving common-cut completeness, account floors, chain checks
and accepted-versus-pending distinctions.
([acquisition implementation](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz-e2ee-client/src/spaces/mod.rs#L827-L880),
[offline protocol](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L2391-L2400))

Beta 7 prioritises a space that a read is waiting for and performs background
key delivery without blocking ordinary reads. Permission prefetching should
follow that scheduling model: opt-in, bounded and best effort. It must not claim
that permission warming has also made all needed content keys available.
([delivery scheduling](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_PROTOCOL.md#L2109-L2128),
[scheduling tests inspected](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz-e2ee-client/tests/open_work.rs#L306-L446))

## Large values retain their existing encrypted format

The encrypted stream already authenticates records with bounded working memory.
Whole-value success requires its authenticated final record and end of input;
the released API does not provide encrypted range reads. Peer/server delivery
should supply the original stream bytes to that decoder, preserving its final
record checks instead of creating another encryption or plaintext assembly
format. Transport chunk scheduling is distinct from an application-level range
read. The current core whole-read path still materialises the stored encrypted
value before the row-opening hook decrypts it; the bounded stream primitive
does not imply a public streaming plaintext-read API.
([stream consumption and limits](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_LARGE_VALUE_FORMAT.md#L123-L142))
([current read integration](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/SPEC/E2EE_CORE_HOOKS.md#L126-L138))

Core's existing large-value pull gate checks that the requested version is still
readable and that the row holds the cited root. Preserve those row-bound checks
for peer chunk delivery, alongside renewable peer permission and acceptance
evidence. Content hashes alone must not become an unrestricted fetch interface.
([pull authorisation](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz/layers/db/src/sync.rs#L17650-L17700))

## Validation boundary

Inspected the tagged source, protocol and documentation, plus tests for offline
held-key restart, monotonic floors, scheduling and account-device replay.
([restart/floor tests](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz-e2ee-client/tests/local_state.rs#L174-L350),
[device replay tests](https://github.com/garden-co/jazz/blob/v2.0.0-beta.7/crates/jazz-e2ee/tests/protocol_account.rs#L189-L316))

No tests, peer transport or browser scenario were executed for this review.
The alpha.60 prototype's earlier test results are not validation of a Beta 7
integration. No implementation, commits or publication were made.
