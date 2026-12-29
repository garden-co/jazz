# E2EE protocol

This companion specifies the end-to-end encryption protocol: the identities,
the immutable records that carry keys, how a client replays them, and how
reads, writes and private local state use the resulting keys. It is the
reference for a reimplementation and for its review. The byte formats
underneath are specified separately: [cryptographic formats](E2EE_CRYPTO_FORMAT.md)
(context, envelopes, cell cipher, key envelope, signatures),
[equality tokens](E2EE_EQUALITY_FORMAT.md) and
[large values](E2EE_LARGE_VALUE_FORMAT.md).
What the deploy enforces when an encrypted app's schema changes is in [E2EE schema changes](E2EE_SCHEMA_CHANGES.md).

**The model in one paragraph.** A **space** is one application row (for
example a `projects` row) together with the encrypted rows that name it (its
`tasks`). Jazz provides one **members table**: a row `(account, space)` makes
that account a **member** of the space. The space row's read rule must come
from it, so the members of a space are exactly the accounts entitled to its
keys, and members can see who the other members are. Each space has a chain
of key versions, each linking back to the previous one, so the newest key
opens the whole history. Members' clients derive all key work from tables
they can read: a key holder delivers the newest key to every member that
lacks it, sealed to that member's account, and a key held by an account that
is no longer a member marks the space as needing a new key. Only sessions
that may read and update the space row change its members, create the space
or rotate its key, so the space row's update rule is the rule for managing
its members. There are two exceptions for membership: the account that
creates the space row may add itself in the same transaction, and any
member may leave. The
first release supports up to 1,000 members per space (§3.8).
Encryption keeps content unreadable outside Jazz's permissions; it
adds no access rule of its own (§8).

**Precedence.** This document governs protocol behaviour (records, replay,
permissions, reads, writes, local state and failure codes). The three format
specs govern bytes and the mechanism interfaces of `crates/jazz-e2ee`, which is
the normative reference implementation of the formats. [E2EE schema
changes](E2EE_SCHEMA_CHANGES.md) states the deploy's rules for schema changes;
where the two differ, this document wins. The [core hooks note](E2EE_CORE_HOOKS.md) proposes how jazz-core
provides what this document requires and does not change it. A reviewed
specification is not an implementation or platform qualification: byte
fixtures and behavioural tests must accompany each part when it is built.

## 0. Conventions

### Notation

| Notation          | Meaning                                                                                                                                       |
| ----------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| `ctx{…}`          | A canonical context, version 1 (`JE2C 01`, nine u32be-length-prefixed UTF-8 fields). Omitted fields are empty.                                |
| `frame[a, b, …]`  | Concatenation of `u32be(len(x)) ‖ x` for each part.                                                                                           |
| `C ‖ frame[…]`    | A context followed by framed fields (the "signing bytes" of most lifecycle records).                                                          |
| `env(m, p)`       | Common envelope `JE2E 01`, mechanism `m` (id, version), payload `p`.                                                                          |
| `json(x)`         | ECMAScript `JSON.stringify(x)` as UTF-8: no whitespace. Arrays of strings and nested arrays only, unless stated.                              |
| `sorted`          | Ascending by UTF-16 code unit (identical to byte order for the ASCII IDs used here).                                                          |
| `Z32`             | 32 zero bytes.                                                                                                                                |
| `seal(pub, C, k)` | HPKE key sealing (`jazz.wrap.hpke-x25519` v1) of a 32-byte key `k` to a public key, with context bytes `C` as HPKE `aad`. `open` reverses it. |
| `wrap(K, C, p)`   | Symmetric key wrapping (`jazz.wrap.xchacha20poly1305` v1, operation 1) of 32 bytes `p` under key `K`. `unwrap` reverses it.                   |
| marker            | `wrap(K, C, Z32)`. A marker is valid for `K` iff `unwrap` succeeds and yields exactly `Z32`.                                                  |
| `sign`, `verify`  | Device signature mechanism (`jazz.sodium.sign` v1) over the given bytes.                                                                      |

The context argument of `seal`/`wrap` is arbitrary bytes; most are a `ctx{…}`,
some are `ctx{…} ‖ frame[…]`.

### Cryptographic primitives

The primitives (XChaCha20-Poly1305, Ed25519, keyed BLAKE2b, SHA-256) are
implemented in pure Rust on every target, byte-compatible with libsodium; the
vectors of the format specs pin that compatibility. Keys are sealed to public
keys with HPKE (RFC 9180, DHKEM(X25519, HKDF-SHA256), HKDF-SHA256,
ChaCha20Poly1305; see the crypto format), and large values use RustCrypto's
STREAM construction over XChaCha20-Poly1305 (see the large-value format).
SLH-DSA-SHA2-128s (FIPS 205) is used only for post-quantum commitments
(§2.9, "Commitment"); it is not a registry mechanism. A
crypto provider failure (as opposed to a provable authentication failure)
fails the operation loudly; it is never reported as an unavailable key or an
invalid proof. The mechanism interfaces therefore distinguish the two: a
verification returns "valid", "invalid" or a provider failure, and a decryption
or unwrap reports a provider failure separately from an authentication failure
(see the crypto format's mechanism agility rules).

### Mechanism agility

Every role (content cipher, key wrapping, key sealing, signatures, equality
tokens, large values) can change mechanism without a format break; the rules
are in [the crypto format](E2EE_CRYPTO_FORMAT.md#mechanism-agility). For this
protocol:

- Every published public key (device, account sealing key, recovery root)
  carries its mechanism ID and version (the `mechanism`/`version` and
  `signingMechanism`/`signingVersion` columns, or `env(mechanism, publicKey)`
  in signed bytes). A device request and a recovery root each have exactly
  one sealing key and one signing key, fixed when they are created, and
  never gain a second mechanism. Supporting a new mechanism means: a device
  enrols a new device ID (approved as in §2.5) and the old one is removed
  (§2.8); a recovery secret derives a second root for the new mechanism
  (§2.9); an account publishes a sealing key of the new mechanism for its
  current epoch (§2.12); a space adopts it at its next rotation (§3.5).
- Writers seal, sign and encrypt with the mechanism the application's
  configuration selects for the role. Sealing to a recipient that advertises
  no key of the selected mechanism fails with "recipient unsupported"; there
  is no fallback to another mechanism.
- Readers route by each envelope's mechanism and accept a registered
  mechanism only if the application's **allow-list** names it for that role
  (`encryption.mechanisms.allowed` in `jazz.app.json`, per role; default:
  the built-ins). The client runtime reads the key and builds the reader's
  registry from it (`Registry::allowing` in `crates/jazz-e2ee`); the crate
  itself reads no configuration. An envelope of any other mechanism is
  `unsupported-format` (§4.3, §7), never decrypted, opened or verified, even
  if its implementation is compiled in. Records written under an earlier
  selection stay readable while their mechanism stays listed.
- **Selection migration and retirement are different operations.** A
  _selection migration_ switches the mechanism new records use (below); old
  records keep theirs and stay readable while it stays listed. _Retiring_ a
  mechanism (for example after a weakness is found) is removing it from the
  allow-list. Retirement is a breaking change, by design, and takes effect
  at once: every record that depends on it becomes unreadable
  (`unsupported-format`) and every signed chain that depends on it
  unverifiable (an unsupported capability, §2.4 step 4, §7), for every
  reader of the application. There is no grace period, fallback or partial
  acceptance. Writers can select only listed mechanisms.
- **What a migration lets a developer retire.** After a selection
  migration, rotations and re-encryption move _content_ and _new key
  versions_ onto the new mechanism: a content mechanism (cell cipher,
  equality tokens, streams) can be retired once every cell, token and stream
  that must stay readable has been rewritten under the new one. They do
  **not** remove a chain's dependence on its earlier links. Account roots,
  approvals, successors and recovery roots, and space roots, successors,
  markers and `history` wraps are immutable, and every key is authenticated
  by walking its chain back to the root (§2.7, §3.3): a fresh device that
  obtains only the newest space key still verifies the signatures and
  unwraps the history and markers of every earlier link. A signature or key
  wrapping mechanism used anywhere in a chain therefore stays required for
  as long as that chain is used, and retiring it makes the chain
  unverifiable, including content that was fully rewritten under new
  versions of it. Rotation does not change this. Retiring such a
  chain-authentication mechanism needs new chains (new accounts and new
  spaces, with the content copied into them), which this protocol does not
  specify; until then those mechanisms must stay allowed. A sealing
  mechanism is needed only to open envelopes sealed with it; whether
  anything still needed is sealed only under it is not tracked by the
  protocol.
- **The allow-list is configuration.** A change of the effective allow-list
  is a configuration change (§2.10): it closes the live encryption owner,
  which drops every opened key, replayed chain and decrypted-cell cache held
  in memory ([core hooks](E2EE_CORE_HOOKS.md) H3). The next owner checks
  every record and held-key record again under the new list, so nothing
  opened under the old list bypasses a retirement.
- **No delivery can be downgraded.** Every delivered key is bound by its
  sender to the bytes of its envelope, or authenticated before use by a
  marker only a holder of the key can make, so nobody without the key (the
  server included) can substitute an envelope sealed under another
  mechanism: account successor deliveries are covered by the successor's
  signature (§2.8); approval deliveries by the delivery-verification marker
  over the envelope (§2.5); identity envelopes, account recovery deliveries,
  space envelopes and space deliveries yield a key that is accepted only
  after it authenticates its epoch's marker and chain (§2.7, §3.3), which
  signed records carry. A key holder could seal under any listed mechanism,
  but it could also disclose the key.
- Selection migration: ship the new mechanism to every client, then switch
  the configuration. Each client then enrols a new device identity of the
  new mechanism and removes its old one; recovery secrets register their
  second root; each account publishes its sealing key of the new mechanism;
  the next rotation of each space wraps its new key with it. Until an
  account has a sealing key of the selected mechanism, sealing to it fails
  with "recipient unsupported" and deliveries to it wait. Old records are
  not rewritten, and the old mechanism stays on the allow-list (above).

### Identifiers

Every record ID, epoch ID, device ID and recovery root ID is a UUID,
generated at random (version 4 or 7), except a recovery root ID derived from
a recovery secret (§2.9), which is version 8, and a generation-0 account
identity, whose ID is its account ID (§1.2). Signed statements and contexts
use an ID's canonical lowercase hyphenated text and check it against
`^[0-9a-f]{8}-[0-9a-f]{4}-[47][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`
(versions 4 or 7); recovery root IDs accept versions 4, 7 and 8. Account IDs
are the authenticated Jazz account ID, which is always a UUID (a version 5
UUID from Jazz's account registry; a device account's ID is derived
from its device-account public key, §2.3); account IDs are checked as UUIDs of
any version. The internal tables store every ID and account ID as `uuid`
(§1.2), so that policies compare them with the session account, itself a
UUID, without conversion.

**Secret-derived recovery root IDs** (§2.9) are keyed BLAKE2b from the
recovery seed (which binds the account generation above 0), the first 16
bytes with `b[6] = (b[6] & 0x0f) | 0x80` and `b[8] = (b[8] & 0x3f) | 0x80`.
The server cannot recompute them; it checks only R9 and that the ID is not
already used. Only the account itself may register a root (R9), so a wrong
ID can only break that account's own recovery, which the client detects by
deriving again. No other ID is derived: reset identities, member rows and
deliveries have random IDs, so nobody can predict, and occupy in advance, the
ID of another account's row.

Secret-derived recovery root fixtures, for generations 0 and above, are in
§2.9; the account sealing key fixture is in §2.12.
`crates/jazz-e2ee/tests/protocol_vectors.rs` pins the recovery derivation,
the account sealing key derivation and the SHA-256 digest of every record
kind's signed bytes, each rebuilt there from this document's formulas; those
digests pin this document's reading, not an independent implementation's.
An insert refused because a row with that ID already exists is
reported to the writer exactly like a policy refusal.

Canonical JSON fields of account successors (`membership`, `revision`,
`deliveries`) are parsed and re-encoded; a field whose re-encoding is not
byte-identical is rejected.

- **ID list** (`encodeEpochIds`): `json(sorted ids)`, strictly increasing, all
  UUIDs. A **revision** uses the same encoding but allows non-UUID strings.
- **Delivery map** (`encodeEpochDeliveries`): `json([[deviceId, [byte, …]], …])`
  sorted by device ID, each envelope 1–65,536 bytes.

### Application domains

The `application` field of every context is one of two domains:

- **Shared domain** `Dₛ = json([appId, env])`.
- **Account domain** `Dₐ(account) = json([appId, env, account])`.

`appId` is the application's canonical lowercase UUID, taken from the
application's configuration (its app files); `account` is the authenticated
account. No URL or registry path is parsed. Every client of an app uses the
same `appId`. A browser client configures none: it learns the id from its
app's backend, keeps it, and builds its encryption runtime and private store
with it, so it needs one contact with the backend before its first encrypted
write. Its endpoint URL is never a domain; a domain no other client shares
would share nothing with them, and say so nowhere.
`env` is the configured environment label
and defaults to `"dev"` (a client warns once when a production process leaves
it unset). A configured empty label is refused, not read as unset. The server URL is not part of either domain, so data survives a move
to another host.

| Records                                                                                        | Domain                            |
| ---------------------------------------------------------------------------------------------- | --------------------------------- |
| Content: cells, equality tokens, streams                                                       | `Dₛ`                              |
| Account ledger records of account `a` (devices, approvals, successors, recovery, sealing keys) | `Dₐ(a)`                           |
| Space records (root, successors, deliveries)                                                   | `Dₐ(space root creatorAccountId)` |
| This device's private store scope                                                              | `Dₐ(self)`                        |

A different author, sender or recipient never changes a space's domain: it is
always its creator's.

### What Jazz provides

The protocol is a client-side state machine over ordinary Jazz rows. It relies
on Jazz for the following; which of them core provides today and which must
be built is stated in the [core hooks note](E2EE_CORE_HOOKS.md) (§4 there):

1. **Authenticated authorship.** Every row's `$createdBy.account` is the
   authenticated account that wrote it, and policies can compare it.
2. **Policy enforcement** of the requirements in §1.4, at the authority,
   including policies that reach a space row from an internal row through
   `InheritsFrom` ([core hooks](E2EE_CORE_HOOKS.md) H7).
3. **Ledger reads.** Inside a serializable transaction, a read of immutable
   rows returns, for each row, its accepted position (an unsigned 64-bit
   integer, decimal string at the boundary) and a common cut `through`. All
   reads of one evidence set must report the same cut; a client refuses
   evidence that spans cuts. Every returned row has exactly one position and no
   position exceeds the cut.
4. **Ledger transactions.** Inserts staged in one transaction become accepted
   atomically, at one position. Account operations and rotation
   wait for Global acceptance (the authority's decision). Space creation
   follows the durability of the application write that stages it (§3.2).
5. **Read-set validation.** The authority refuses to commit a ledger
   transaction (with a conflict, not a policy refusal) when any evidence the
   transaction read at its cut has changed by its commit: a row it read was
   superseded in a way the read would have returned, or a row matching one of
   its reads was accepted after the cut. The protocol relies on this for one
   accepted bootstrap or reset per account and generation (§2.3, §2.11), one
   accepted successor per predecessor (§2.4, §3.5) among honest online
   writers, and deliveries sealed to the recipient's current account epoch
   (§3.4); replay decides when more than one is accepted anyway. Space
   roots are not unique (§3.2).
6. **Provisional reads** (offline). A snapshot `{owner, acceptedThrough, own}`
   whose rows carry either an accepted position or an own pending transaction
   of this writer. Accepted rows sort before own pending rows; pending rows
   sort by transaction coordinate. A pending coordinate is never treated as an
   accepted position.

**Accepted order.** Replays visit rows by accepted position. Rows with equal
position were accepted in one transaction; the tie rules are stated per
replay. "Before `p`" always means strictly earlier position.

## 1. Model and terms

### 1.1 Terms

- **Account.** A Jazz account, authenticated by the application's normal
  sign-in. Signing in establishes the account identity only; it never approves
  a device. An account has no device-independent keypair of its own; its
  sealing keys derive from its epoch keys (§2.12).
- **Device.** One installation's encryption identity: a key-sealing keypair
  (HPKE X25519) and a signing keypair (Ed25519), plus a UUID. A device
  belongs to one account domain on one install.
- **Account epoch and epoch key.** An account's key history is a chain of
  epochs. Each epoch has a UUID and a random 32-byte **account epoch key**,
  delivered to every active device of that epoch. The first epoch is the
  **account root**; each later epoch is an **account successor**. An
  **account reset** (§2.11) starts a new chain, of the next **generation**,
  that replaces the earlier one.
- **Active device.** A device admitted to the current account epoch by the
  root, an approval, or a successor's membership, and not removed.
- **Account sealing key.** A key pair derived from an account epoch key,
  whose public half the account publishes (§2.12). Space keys are sealed to
  it, so every device holding the account's key opens them.
- **Recovery root (recovery credential).** A key-free public record naming a
  recovery keypair (envelope + signing). The private half is derived from a
  **recovery secret** (§2.9): for a device account, the account secret
  itself; for an externally authenticated account, a separate secret backed up
  in a passkey. A recovery root can receive the account epoch key and
  authorise a new device.
- **Space.** The encryption scope of rows: one application row, the **space
  row** (for example a `projects` row), and the encrypted rows that name it
  (its `tasks`). A space is named by its address `(scopeId, identifier)`:
  `scopeId` is Jazz's stable catalogue identity of the space row's table (the
  **space table**), `identifier` is the space row's ID. Every encrypted row
  of a space is encrypted under the space's keys.
- **Member, updater.** A member of a space is an account with a row for the
  space in the members table (§1.3); members may obtain the space's keys. An
  updater is a session that Jazz lets read and update the space row
  (read(row) and update(row), §1.4); updaters change the space's members,
  create the space and rotate its key. The space row's read rule comes from
  the members table (R13), so every updater is a member. Jazz permissions
  alone decide both. **The space row's update rule is therefore the rule for
  who manages members:** whoever may update the space row may add any
  account and remove any member. Membership administration cannot be
  separated from editing the space row, so fields that members other than
  the managers may change belong in another table (§1.5).
- **Space creator.** The account that creates the space row (its
  `$createdBy.account`). It may add itself as a member in the transaction
  that inserts the space row, and at no other time (R12). After that it is
  a member like any other: removing it removes it.
- **Key version.** A space's key history is a chain: the root version, then
  one per **rotation** (a successor). Each version has an epoch ID and a
  random 32-byte key, and wraps the previous version's key, so the newest key
  opens every earlier one. The one exception is a recovery rotation (§3.5),
  which wraps the newest version its author holds and so skips the versions
  after it.
- **Delivery.** One key version sealed to one member's account sealing key
  (§2.12), written by a member that holds it (§3.4).
- **Key holder.** An account that holds a version, as the accepted records
  show it: it wrote the root or successor of that version (its
  `accountEnvelope`), or a delivery of it to the account was accepted. This
  is conservative evidence from envelope metadata, not proof of possession:
  the server checks no envelope, so an accepted delivery whose envelope does
  not open still counts (§3.5).
- **Held key.** A space key this device has authenticated and stores in its
  private store (§6). A held key is sufficient to read and write.

### 1.2 Account and device tables

All E2EE tables (this section and §1.3) are internal Jazz tables, like Jazz's
own account tables: they never appear as entries of the application's
`jazz.app.json` or `jazz.permissions.json`, and the application cannot define
or override their policies. The tables in this section have fixed policies (§1.4). "Public" means readable by any session in `device-account` or
`external` auth mode; "private" means readable only by the row's
`$createdBy.account`. Every row is immutable.

**Column types** (this section and §1.3). Row IDs, every column holding a
record, epoch, device, recovery root, delivery or account ID, and the space address
columns `scopeId` (a catalogue table identity, which is a UUID) and
`identifier` (a row ID) are `uuid`; mechanism IDs and the enumerated columns
are strings; keys, envelopes, markers, signatures, and canonical JSON
columns (`membership`, `revision`, `deliveries`) are bytes; `version`,
`signingVersion` and `ledgerVersion` are unsigned 32-bit integers (the
common envelope's version width);
`generation` is an unsigned 64-bit integer, written as a decimal string
wherever it enters JSON. Optional columns
(`recoveryRootId?`, …) are nullable.

| Table                              | Columns                                                                                                                                                                                   | Row ID          | Visibility | Meaning and writer                                                                                      |
| ---------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------- | ---------- | ------------------------------------------------------------------------------------------------------- |
| `__e2ee_device_requests`           | `publicKey`, `mechanism`, `version`, `signingPublicKey`, `signingMechanism`, `signingVersion`, `nonceCommitment`                                                                          | device ID       | private    | A device's identity, written by that device.                                                            |
| `__e2ee_device_keys`               | `deviceId` and the six key columns of the request                                                                                                                                         | random          | public     | Public projection of the request's keys; must equal it. Written by the device.                          |
| `__e2ee_account_identities`        | `ledgerVersion` (1), `generation`, `deviceId`, `epochId`, `envelope`, `verification`                                                                                                      | identity ID     | private    | Private account root: root epoch key sealed to the first device, plus its marker. Written at bootstrap. |
| `__e2ee_account_roots`             | `ledgerVersion` (1), `generation`, `accountId`, `deviceId`, `epochId`, `kind`, `deviceAccountPublicKey?`, `deviceAccountSignature?`                                                       | random          | public     | Public account root. Written at bootstrap in the same transaction as the identity.                      |
| `__e2ee_device_challenges`         | `deviceId`, `epochId`, `envelope`, `nonce`, `signerId`, `signature`                                                                                                                       | challenge ID    | private    | An approval challenge to a requesting device. Written by the approving device.                          |
| `__e2ee_device_proofs`             | `challengeId`, `proof`, `nonce`, `signature`                                                                                                                                              | challenge ID    | private    | The requesting device's possession proof.                                                               |
| `__e2ee_device_approvals`          | `challengeId`, `signerId`, `verification`, `signature`                                                                                                                                    | challenge ID    | private    | Private approval with its account-key marker.                                                           |
| `__e2ee_device_deliveries`         | `challengeId`, `envelope`, `verification`                                                                                                                                                 | challenge ID    | private    | Account epoch key sealed to the approved device.                                                        |
| `__e2ee_public_device_approvals`   | `accountId`, `epochId`, `deviceId`, `signerId`, `signature`, `recoveryRootId?`, `recoverySignature?`                                                                                      | challenge ID    | public     | Key-free signed approval: admits the device.                                                            |
| `__e2ee_account_successors`        | `accountId`, `predecessor`, `epochId`, `signerId`, `action`, `removedDeviceId?`, `retiredRecoveryRootIds`, `membership`, `revision`, `verification`, `history`, `deliveries`, `signature` | random          | private    | Private account rotation with the new key's deliveries.                                                 |
| `__e2ee_public_account_successors` | the private columns minus `verification`, `history`, `deliveries`                                                                                                                         | same as private | public     | Key-free signed rotation: the membership change.                                                        |
| `__e2ee_recovery_roots`            | `accountId`, `signerId`, `epochId`, `publicKey`, `mechanism`, `version`, `signingPublicKey`, `signingMechanism`, `signingVersion`, `signature`                                            | root ID         | public     | A registered recovery credential, signed by an active device.                                           |
| `__e2ee_recovery_deliveries`       | `rootId`, `epochId`, `envelope`                                                                                                                                                           | random          | private    | Account epoch key sealed to a recovery root.                                                            |
| `__e2ee_device_removal_requests`   | `accountId`, `epochId`, `deviceId`, `signature`                                                                                                                                           | random          | public     | A device's signed request to be removed; another active device completes it (§2.8).                     |
| `__e2ee_account_keys`              | `accountId`, `epochId`, `signerId`, `mechanism`, `version`, `publicKey`, `signature`                                                                                                      | random          | public     | An account epoch's sealing public key (§2.12), signed by an active device.                              |
| `__e2ee_commitments`               | `accountId`, `subjectKind`, `subjectId`, `mechanism`, `version`, `commitment`, `signature`                                                                                                | random          | public     | A post-quantum commitment of a device or recovery root, signed by that subject (§2.9, "Commitment").    |

A commitment's `subjectKind` is `device` or `recovery-root`, and
`subjectId` is that device's or recovery root's ID. Recovery roots write
an SLH-DSA commitment (§2.9); devices and recovery roots publish their
post-quantum keys as rows of this table too (§2.13). A `commitment` under a mechanism the
reader knows has exactly that mechanism's key length (32 bytes for
`jazz.commit.slh-dsa-sha2-128s` v1): any other length makes the record
invalid, even when its signature verifies. One under a mechanism or version
the reader does not know is unsupported, not invalid.

`action` is `remove-device`, `retire-recovery-root` or `rotate-keys`
(§2.13); the matching target column is set, and a `rotate-keys` successor
sets none. `retiredRecoveryRootIds` is an ID list (§0) of recovery root
IDs, versions 4, 7 or 8. A `retire-recovery-root` successor leaves
`removedDeviceId` unset and lists exactly one root, its target; a
`remove-device` successor sets `removedDeviceId` and lists every still
active root the removed device held the key pair of (§2.8), possibly none
(`[]`).

A root's `kind` is `device-account` (an account founded by a device-account
identity, §2.3) or `app` (an account of the application's own sign-in). A
`device-account` root sets both `deviceAccountPublicKey` (the raw 32-byte Ed25519
public key) and `deviceAccountSignature`; an `app` root sets neither. Any other
combination is malformed.

The identity ID is the account ID for generation 0 (the first bootstrap). For
a reset (§2.11) it is random (§0); clients find a generation's identity by
its account, generation, device and epoch (§2.4, "Private verification").

**Commitment context.** For `jazz.e2ee.commitment.v1`,
the context's `epoch` is the canonical unsigned decimal generation in UTF-8
(for example, `0` or `12`). A requester knows the generation before the
request. The reset identity row ID is private, and a request can precede
its creation. Public readers verify using the generation of the admission.

### 1.3 Space tables

These tables are internal too. One set serves every space table of the
application. Their policies are derived from the application's encryption
declarations (§1.4) by one function that the server runs at deploy time and
the app loaders run too, so both compute the same permissions bundle ([core
hooks](E2EE_CORE_HOOKS.md) H7); the server's result is authoritative, and
the application writes no policy for them. No application table may
reference a system table or inherit a policy through one; an application
policy may only test the members table with `exists` (R13). Every row carries the space's address, `scopeId` and
`identifier`, through which its policies reach the space row.

| Table                     | Columns                                                                                                                                                                              | Row ID | Meaning and writer                                                                                                                                      |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `__e2ee_members`          | `scopeId`, `identifier`, `accountId`                                                                                                                                                 | random | `accountId` is a member of the space. Inserted by an updater, or by the space creator for itself; deleted by an updater or by `accountId` itself (R12). |
| `__e2ee_spaces`           | `scopeId`, `identifier`, `creatorAccountId`, `deviceId`, `accountEpochId`, `epochId`, `mechanism`, `version`, `verification`, `accountEnvelope`, `signature`                         | random | A space root candidate: the first key version. Written by an updater (§3.2).                                                                            |
| `__e2ee_space_successors` | `scopeId`, `identifier`, `predecessor`, `historyEpochId`, `epochId`, `authorAccountId`, `authorDeviceId`, `authorEpochId`, `verification`, `history`, `accountEnvelope`, `signature` | random | A rotation: the next key version, linked to the previous one. Written by an updater (§3.5).                                                             |
| `__e2ee_space_deliveries` | `scopeId`, `identifier`, `keyEpochId`, `senderAccountId`, `recipientAccountId`, `recipientAccountEpochId`, `envelope`                                                                | random | A key version sealed to a member's account. Written by a member that holds it, to a member (§3.4); deleted once superseded (R19, §3.5).                 |

**The members table** is the one internal table the application uses
directly. It appears in generated client code; the application reads it (for
example to list a project's members) and inserts and deletes its rows
through the ordinary API, under the derived policies of R12. Its rows are
never updated. Membership is per account: there are no groups (groups of
accounts are possible later work). One row makes the account a member; the
row ID carries no meaning, and a second row for the same account and space
changes nothing, so removing a member deletes every row of that account for
the space. A trusted backend writes it like any application table, without
policies. The first release supports up to 1,000 member accounts per space
(§3.8).

The system tables define indexes on the columns their policies and the
runtime's queries look up: `(scopeId, identifier)` on every space table,
`(scopeId, identifier, accountId)` and `accountId` on members (the first
also serves lookups by space), `(scopeId, identifier, keyEpochId)`,
`(scopeId, identifier, recipientAccountId, keyEpochId)` and
`recipientAccountId` on deliveries. The account tables index `accountId` and
`deviceId` where present.

**The merge-resolutions table.** An app with an encrypted text column (§1.5,
§5.7) also carries `__e2ee_merge_resolutions`. It is a schema-level addition
like the other system tables, not a storage-format change: history gains
nothing. Unlike the space tables it names no space. Each row names a
**target**: one cell of one version of an encrypted application row. It
holds two kinds of row:

| Column                     | Type                                       | Mark row                                                                                                        | Resolution row                                            |
| -------------------------- | ------------------------------------------ | --------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------- |
| `tableId`                  | `uuid`                                     | The target table's catalogue identity                                                                           | same                                                      |
| `branch`                   | `bytes`                                    | The target branch key                                                                                           | same                                                      |
| `rowId`                    | `uuid`                                     | The target row                                                                                                  | same                                                      |
| `columnId`                 | `uuid`                                     | The target column's catalogue identity                                                                          | same                                                      |
| `at`                       | unsigned 64-bit integer                    | Seq of the version that needs the merge                                                                         | same                                                      |
| `role`                     | string, `mark`, `copy` or `resolution`     | `mark`                                                                                                          | `resolution`                                              |
| `base`, `held`, `sent`     | `bytes`, nullable                          | The three cell refs (§5.7), each `Sent(branch, seq)` or `Effective(branch, seq)`                                | null                                                      |
| `chain`                    | `bytes`, nullable                          | What the commit sent for the cell before its last write, when it wrote it more than once (§5.7); null otherwise | null                                                      |
| `inputs`                   | `bytes` (16)                               | Digest of the three refs (§5.7)                                                                                 | The digest the resolver merged                            |
| `kind`                     | string, `merged` or `unreadable`, nullable | null                                                                                                            | set                                                       |
| `value`                    | `bytes`, nullable                          | null                                                                                                            | Cell record of the merged value (§4.1), for `merged` only |
| `$createdBy`, `$createdAt` |                                            | Core (a system write)                                                                                           | The resolving session and when: attribution, not a gate   |

- **Key and index.** `(tableId, branch, rowId, columnId, at, role)` is
  unique, so there is one mark and at most one resolution per merged write,
  and at most one copy row per copied head cell. Schemas declare no unique
  constraints, so the key holds by construction: only Core inserts a mark
  or a copy row, once per merged write or copy in its commit scope, and
  R20 refuses a second resolution of a mark (`already-resolved` from a
  later commit; `malformed` from the same one, which holds only one
  resolution). An index on
  `(tableId, rowId, columnId, at)` finds a cell's newest mark in one lookup,
  filtering `branch` among one cell's rows: a `bytes` column cannot order
  a composite index. A later version of the table may add an ordered digest
  of `branch` to it (the table is versioned like the fragment). A ref may
  name the base branch of `branch` (§5.7, "Branches").
- **Insert only.** No update or delete by any writer (R1), the backend and
  trusted writes included. Text-merging columns are refused on latest-only
  tables (SPEC 4 `INV-HIST-25`), so the version a row belongs to is never
  pruned, and neither is the row.
- **Mark rows** are inserted only by Core, as a system write in the commit
  scope of the write they belong to, when the authority accepts that write
  (R20). Core refuses a mark row from any session.
- **Copy rows** (`role` = `copy`) are inserted only by Core, like marks:
  when a write copies a row into a branch (§5.7, "Inherited cells") and an
  encrypted text cell it carries unauthored has its origin, on the base
  branch, at a mark (pending or resolved). `at` is the copying version's
  seq; `base` is `Effective(base branch, v)`, the base version `v` the copy
  carries the cell of; `held`, `sent`, `chain`, `kind` and `value` are
  null; `inputs` is the copy's digest
  ([merge-input refs](E2EE_CRYPTO_FORMAT.md#merge-input-refs-version-1)).
  A copy authors nothing, so a cell never has a mark and a copy at one
  seq. No copy row is written for a cell whose origin has no mark.
- **Resolution rows** are inserted by clients with write access, under
  Core's insert rule (R20), never under an application policy.
- **Read rule.** A session may read a row of any kind iff it may read the
  target row (R19).
- **Growth.** At most two rows per merged write, and one per copy of a
  marked cell into a branch, never per later version. An app whose writes
  never merge concurrently has none.

**Filling the space address.** `scopeId` is minted by the authority, so the
application never writes it: the generated members API takes the space
table's name and the space row's ID and fills `scopeId` from Jazz's table
identity ([core hooks](E2EE_CORE_HOOKS.md)
H1). Before the client knows that identity (a first-ever offline open), the
insert fails with the table-identity "not observed" error instead of
guessing. A trusted backend fills it the same way through its client.

**Membership is per account, per space.** Access by organisation, team or
role is not expressed in the members table: each account needs its own
member row in each space. An application whose access follows organisations
or roles should therefore choose a coarse space table (the organisation or
workspace row, with its records as rows that name it), not one space per
record, so that a membership change is one row and not one per record. One
space per record suits records shared with a few named people.

**After the space row is deleted.** Member rows and every key record of the
space remain (R1). Because `InheritsFrom` passes nothing for a deleted space
row, nobody can add members, create the space or rotate it; members may
still leave (R12), read the key records and deliver to each other (R14,
R17), so encrypted rows of the space that the application keeps stay
decryptable by its members wherever Jazz still lets them read those rows. This is intended: deleting the space row ends the
space's administration, not its members' access to content that remains.
The runtime makes no automatic rotation for a space whose
space row it sees deleted. An application that wants the members gone
deletes their member rows in the same transaction as the space row (a delete
is checked against the transaction's pre-state, R12). Restoring the space
row resumes administration.

Each encrypted application table stores every encrypted column as non-null
`bytes` (ciphertext; a null value is encrypted as a null value), plus a
non-null `bytes` column `__e2ee_eq_<column>` for each equality-indexed column.
The empty byte string is never ciphertext: it means "never written" (§4.1).

### 1.4 Permissions

**The backend is not an encryption participant.** An app's backend (the
trusted process that relays its clients and runs its own code) has no account,
no identity and no keys in this protocol, and never will: every device and
every key belongs to a client. A backend starts for an app that declares
encryption and relays its clients as for any app; its own database opens with
keyless hooks built from the app's declarations. Through them encrypted
columns are never readable to it (a read returns the rows of an encrypted
table without those columns and their equality tokens, never stored bytes),
a write that names an encrypted column is refused ("the backend holds no
encryption keys; encrypted columns are written by clients"), and a query that
filters, orders or selects one is refused naming the pattern. Plain tables and
the plain columns of an encrypted table work as for any app, and member rows
are plain, so a trusted backend writes them like any application table
(§1.3).

**A thin client is not a participant either.** A browser client that has not
loaded the local-first client holds no keys and no account state: it never
sends or reads the plaintext of an encrypted column, and an operation that
touches one waits for the local-first client or fails.

Jazz is the only permission authority. E2EE adds no permission logic of its
own: replay authenticates signatures, device activity, chains and IDs, but it
does not decide who may read or update a space, and possession of a key
grants no Jazz permission. The server enforces access only, with policies;
it checks no signature, key chain, marker or envelope of any E2EE record,
account records included. Clients verify those on replay and ignore a row
that fails (§2.4, §3.3–§3.4). The policies below are what Jazz enforces on
the internal tables.

All E2EE tables:

- R1. No update by any writer, and no delete except of member rows (R12)
  and of superseded deliveries (R19).
  Policies alone cannot say "ever": system and trusted-backend writes bypass
  policies, so core refuses these updates and deletes for every writer, as a
  system-table rule outside the policies ([core hooks](E2EE_CORE_HOOKS.md)
  H7).
- R2. Every row's author, sender or creator column (`accountId` of the
  account tables, `creatorAccountId`, `authorAccountId` and
  `senderAccountId`, as applicable) equals the session
  account and `$createdBy.account`. The
  `accountId` of `__e2ee_members` is not an author column: it names the
  member being added, which may be any account. Only R12's creator clause
  requires it to be the session account.

Account and device tables (fixed policies):

- R3. `__e2ee_device_requests`: insert by any account as `$createdBy`; read by
  creator only.
- R4. `__e2ee_device_keys`: insert only when the request whose row ID equals
  this row's `deviceId`, created by the same account, has identical key and
  mechanism columns.
- R5. `__e2ee_account_identities`: insert only with the row's `generation`
  (§1.2) and a request for `deviceId` created by the same account;
  generation 0 only with the session account as the row ID and when the
  account has no identity, a later generation only when the account has an
  identity of the generation before it, the session is not `device-account`,
  the account was not founded by a device-account identity, and the deployed
  encryption configuration sets `allowAccountReset` (§2.11); read by that
  account.
- R6. `__e2ee_account_roots`: insert only with `accountId = session account`
  and a matching identity (same device, epoch, generation and ledger
  version) by the same account, in the same transaction. The root's `kind`
  is `device-account` exactly when the account was founded by a device-account
  identity (Jazz's account registry); an account founded otherwise writes
  `app` roots.
  An encrypting app serves device accounts founded for its own app id
  only. A device-account identity's account ID derives from its founding
  namespace (§2.3): the app id the app's backend states it was founded under
  (`local_first_founding`, which a core honours only on the backend's
  credential and only when it names the core's own app id), or else the
  audience its proof names, which may be another than the app's (an older
  browser's endpoint URL). The registry
  keeps no record of which one founded an account, so such an account could
  not be told from the app's own. The server therefore refuses to found one
  for an app that encrypts (`found-local-first`, and a guest's first
  admission), and accepts no identity or root (R5, R6) for an account whose
  identities are all device-account identities and none of which derives its ID in the
  app's namespace: neither a `device-account` nor an `app` root, so neither a
  bootstrap nor a reset. An account with an external identity is not told
  apart from one the app founded: a device account of another audience
  that was linked to an external login before the app encrypted counts as
  the app's, so that login can reset it (§2.11), like any account's own
  login.
  The rule also covers accounts founded before the app turned encryption
  on: a device account founded for another audience by then is locked
  out of encryption for good, and can neither bootstrap nor reset. There is
  no migration, and the registry records no namespace to move it by. This
  is intended. The deploy that first turns encryption on does not list
  such accounts: finding them reads every device-account identity in the
  registry, work that grows with the app's accounts, not with the deploy.
- R7. Challenges, proofs, approvals, device deliveries: insert by `$createdBy`
  only, referencing a request or challenge of the same account; read by
  creator.
- R8. Public device approvals: `accountId = session account`; the row ID is
  the ID of a private approval of the same account inserted in the same
  transaction; the signer's
  request and the approved device's request belong to that account; a
  recovery approval's `recoveryRootId` names a recovery root of that account.
  Both successor tables: `accountId = session account`; the signer request
  and the removed device's request belong to that account; the target
  columns match `action` (§1.2). `action` may be `remove-device` or
  `retire-recovery-root`, and from system policies version 2 also
  `rotate-keys` (§2.13): version 1, the first release's, refuses a
  `rotate-keys` successor. The server does not check that a retired
  recovery root belongs to the account: the target is an ID in a list column,
  which no policy reads. Clients check it on replay (§2.4 step 3: the target
  must be a valid, earlier, unretired recovery root of the account's own
  ledger), so a successor retiring another account's root is not accepted. A
  public successor requires the private one with its ID, inserted in the same
  transaction. The reverse is not enforced: two rows cannot each require the
  other of one transaction, and a private approval or successor without its
  public half is inert (replay reads only public rows, and private
  verification drops a private row no public one pairs with). Removal requests: `accountId = session account`, and the
  request of `deviceId` belongs to that account.
- R9. Recovery roots: `accountId = session account`, signer request of the
  same account. Recovery deliveries: the root's `accountId` is the session
  account; read by creator.
- R10. Public tables (roots, device keys, public approvals, public successors,
  recovery roots, account keys, removal requests, commitments) readable by every `device-account` or `external`
  session, so other accounts can replay an account's history.
- R11. `__e2ee_account_keys`: insert only with `accountId = session account`
  and a signer request of the same account; readable like the other public
  tables (R10).
- R11a. `__e2ee_commitments`: insert only with `accountId = session account`
  and `subjectId` a device request or a recovery root of the same account (a
  root inserted in the same transaction counts); readable like the other
  public tables (R10). The policy does not check the rest of the row, nor
  that a subject has only one, nor that a root's commitment is in the root's
  transaction: which row counts is the reader's rule (§2.9, "Which
  commitment counts"), and only a row in the root's own transaction can.

The founder, kind and `allowAccountReset` conditions of R5 and R6 are
account-registry and configuration checks beside the policies, as Jazz's
account registry already is; they decide who may reset or bootstrap,
not whether a record is authentic.

Space tables (policies derived at deploy). Each internal space row names a
space row by `(scopeId, identifier)`. Its policies reach that row through
`InheritsFrom` ([core hooks](E2EE_CORE_HOOKS.md) H7): `scopeId` must be the
catalogue identity of a space table declared at deploy, and the row of that
table whose ID is `identifier` must pass that table's own policy for the
operation. A row naming any other table, or a missing or deleted row,
passes nothing. Below:

- **read(row)** means: the space row, as the checking transaction sees it,
  passes the space table's read (`select`) policy for the session, exactly
  as a direct read of that row would, at any inheritance depth the direct
  read allows.
- **update(row)** means: the space row would pass an update by the session
  that changes nothing (a no-op save). Both clauses of the space table's
  update policy are evaluated, with the same row image as old and new row:
  its `USING` clause (the old row) **and** its `WITH CHECK` clause (the new
  row; `USING` again when the policy has no `WITH CHECK`, as for an ordinary
  update). This is not the single clause the existing `Inherits` node uses
  for an update. The row image is the space row as the
  checking transaction leaves it: its committed state plus the
  transaction's own writes once each has passed its own checks (Jazz's
  grounding rule, [authorization](7_authorization.md)), so a space row
  inserted or updated in the same transaction as the root is checked as
  written. No write is evidence for its own check (R12). A policy that requires an
  actual change of a column (an old-to-new transition) therefore admits no
  member change, creation or rotation; the deploy warns when it can see one.

Both are evaluated by the authority at the operation's commit, against its
state then. **member(a)** means: the members table has a row with the
checked row's `scopeId` and `identifier` and `accountId = a` (an `Exists`
over the members table, correlated with the checked row). **creator(row)**
means: the checking transaction itself inserts the space row, and the
row's `$createdBy.account` is the session account (an `Exists` over
the space table reached through the same `(scopeId, identifier)` link; it
reads the space row as raw evidence and does not apply the space table's
read policy).

- R12. **Members.** A member row is readable iff its `accountId` is the
  session account or member(session account): members see the space's
  other members. Insert iff read(row) and update(row), **or**
  `accountId` is the session account and creator(row) (the **creator
  clause**). Delete iff `accountId` is the session account (anyone may
  leave a space), or read(row) and update(row). A delete is checked against
  the state before the transaction's own writes (its pre-state), so several
  deletes in one transaction pass or fail independently of their order: an
  updater may delete its own member row and other members' rows together.
  Jazz's authorization rules and core's delete check use this pre-state
  ([core hooks](E2EE_CORE_HOOKS.md) H7; [implementation](../layers/db/src/db.rs)). A row the
  transaction deletes still counts as evidence for its other writes (Jazz's
  existing rule, [authorization](7_authorization.md)), so a transaction that
  removes a member and also delivers to it, or an updater that removes itself
  and rotates in the same transaction, is accepted as if the removal came
  after. That is harmless: the removed account then holds the delivered
  version, which marks the space as needing rotation (§3.5), and the runtime
  never combines these writes. Leaving is
  a removal like any other: it deletes every member row of the account for
  the space (§1.3), and the leaver still holds the current key, so the space
  needs rotation (§3.5).

  **Why the creator clause.** A new space's first member cannot be admitted
  by read(row): read(row) needs a member row (R13), and Jazz never lets a
  write be the evidence for its own check. Within a transaction, a written
  row becomes evidence only after its own checks pass, and the row under
  check never counts for itself ([authorization](7_authorization.md),
  "Policy evidence inside a transaction"). So a space row and its first
  member row, in any order and in any kind of transaction, are refused if
  the member row can pass only through read(row). The creator clause does
  not read the members table: once the space row has passed its own insert
  check it is evidence, and the creator's member row passes on it.

  **Only in the creating transaction.** The creator clause holds only
  while the space row is being inserted: in a later transaction the row is
  no longer the checking transaction's own insert, and the clause is false.
  So a removed creator cannot add itself back, and switching encryption on
  for a table gives the creators of its existing rows nothing: those rows
  were inserted by earlier transactions. Only updaters, or a trusted
  backend, add members to existing rows. The clause depends on no clock. An
  application must insert the creator's member row in the same transaction
  as the space row. Core has no such check today; it gains one
  (`InsertedByThisTransaction`, [core hooks](E2EE_CORE_HOOKS.md) H7).

  Required tests: a fresh space row and its creator's member row in one
  transaction are accepted, in both insert orders, in mergeable,
  serializable and handle transactions (a handle transaction staged at the
  authority checks each write as it is staged, so there the space row is
  inserted first; both orders hold for a unit uploaded to it); the same
  transaction with the
  member row admissible only through read(row) and update(row) (the creator
  clause removed) is refused, pinning the grounding rule; a session that is
  neither the creator nor an updater adding itself to an existing space is
  refused; the creator adding another account by the creator clause alone
  is refused; the creator adding itself in a later transaction than the
  space row's insert is refused, also right after the insert and also
  after being removed; a member that may not update the space row
  deletes its own member rows, including when a further read conjunct
  (R13) hides the space row from it, and is accepted; such a member deleting
  another account's member row is refused; an updater deleting its own
  member row is accepted; the creator of a row that existed before its
  table became a space table adding itself is refused, and an updater
  adding it is accepted; a restored space row does not admit its creator.

- R13. **Space row read rule.** Every space table that any encrypted table
  with at least one encrypted column names as its `scope` has a read
  (`select`) policy that is `M(T)` or a conjunction that has `M(T)` as one of its conjuncts, where
  `T` is that table and `M(T)` is exactly
  `exists __e2ee_members(scopeId = table_id('T'), identifier = this.id,
  accountId = session.user)` (`table_id` is T's catalogue identity, [core
  hooks](E2EE_CORE_HOOKS.md) H7). The deploy refuses any other read rule for
  a space table: a session that could read the space row without a member
  row would never receive a key. (A declaration without encrypted columns
  lets an existing app write member rows before it changes the read rule,
  [schema changes](E2EE_SCHEMA_CHANGES.md) §4.) Further conjuncts (claims, row columns)
  narrow which members receive the rows, not the keys.
- R14. **Reads.** The roots, successors and deliveries of a space
  are readable iff member(session account). A delivery's envelope is sealed to
  its recipient account, so other members learn only that it was
  delivered, by whom, to whom and for which version.
- R15. **Create.** Insert into `__e2ee_spaces` iff member(session
  account), read(row) and update(row). The server does not limit the number of roots of an address:
  clients decide which is the space's root (§3.2).
- R16. **Rotate.** Insert into `__e2ee_space_successors` iff
  member(session account), read(row) and update(row). Once a space table's
  read rule comes from the members table (R13), read(row) already implies
  membership; the explicit condition also covers the first migration step,
  when it does not yet ([schema changes](E2EE_SCHEMA_CHANGES.md) §4), so a
  session that is not a member never holds a space key it wrote itself.
- R17. **Deliver.** Insert into `__e2ee_space_deliveries` iff
  member(session account) and member(`recipientAccountId`).
- R19. **Delete a delivery** (system policies version 2 and later; under
  version 1 core refuses every delivery delete before any policy). A
  successor of the delivery's address is
  **ordinary after** version `k` when its `predecessor` and `historyEpochId`
  are both `k`. A session may delete a delivery of version `k` to account `R`
  iff all of these hold in the state before the transaction's own writes
  (as for a member row, R12):
  1. member(session account);
  2. the address has a successor that is ordinary after `k`; and
  3. `R` has no member row for the address, or `R` holds a later version that
     a run of ordinary successors reaches from `k`: following successors
     ordinary after `k`, then ordinary after each version reached, one of
     them was written by `R` (`authorAccountId`), or a live delivery of the
     version it creates names `R`.

  Conditions 1 and 2 are the derived delete policy; core checks condition 3
  beside it ([core hooks](E2EE_CORE_HOOKS.md) H7). Condition 3 is why **no
  session can delete a recipient's current delivery** while the chain is
  honest: not another member, not an updater, and not the recipient itself.
  Without it, any member could take away the one envelope another member's
  new device needs, including that of a member still waiting for the next
  version. A client's own rule is not enough, since a member can send any
  delete. The current version has no successor, so its deliveries stay,
  a removed member's included. A recovery successor is not ordinary after
  any version it skips or follows, so it ends the run: a later version
  reached only across it does not count, and a version it follows keeps its
  deliveries. §8 says what the server cannot check.

  The check costs two indexed lookups per version walked (the successors
  after it, then `R`'s delivery of the version each creates), so it grows
  with the versions walked, not with the rows stored. Because the run may be
  any length, deleting `R`'s delivery of `k + 1` first does not stop a later
  delete of `k` while `R` holds a still later version. System and
  trusted-backend writes bypass conditions 1–3, as they bypass the member
  rows' delete policy.

  Required tests: a delete of a current delivery is refused for another
  member and for its recipient, also while the recipient lags a rotation;
  so is one whose recipient's later delivery is reached only across a
  recovery rotation, a delete by a non-member, and a delete in the same
  transaction as the successor or delivery that would allow it; a
  superseded delivery is deleted in mergeable, serializable and handle
  transactions; updates and restores stay refused; and the check's work does
  not grow with rows it does not walk.

- R18. Application tables keep their own read and write policies.
  Membership (R12, through `M(T)` in R13) is the cryptographic entitlement
  to everything in the space: every member receives the keys. Further
  conjuncts of the space row's read rule narrow which members Jazz sends the
  rows to, not which members can decrypt them (§1.5, §8).
  Nothing else is checked by the server: not that a root is the first of its
  address, that a successor's author holds the key, that a delivery names a
  version of its space, that an envelope opens,
  or how many members a space has (§3.8). Clients verify those, and
  ignore a row that fails (§3.2–§3.4).

Merge-resolutions table (§1.3, §5.7). Its rules are Core system-table rules,
not derived policies, and reach the target row the way `InheritsFrom` reaches
a space row ([core hooks](E2EE_CORE_HOOKS.md) H7, H12), on the row's
`branch`:

- R19. **Read.** A mark or resolution row is readable iff the session may
  read the target row: its table's read (`select`) policy passes for the
  target row's image on `branch`, as a direct read of it would. One
  exception, for what ships with a row (SPEC 8 §8.4): a cell's own newest
  mark or copy row, on the key of an image the session receives, ships
  with that image, admitted by the read that admitted the image (through a
  branch view, the view's read). It holds only refs and a digest, of a row
  the session already holds, and without it the replica could take the
  value as sent as the effective one (`INV-E2EE-MERGE-7`). Resolutions,
  other marks and every merge row asked for on its own stay under R19.
  A head cell's inherited origin (§5.7, "Inherited cells") is read
  through the head: the origin's mark and resolution, on the base
  branch's key, are also readable by a session that may read a copy of
  the target row on another branch key whose cell inherits that mark, or
  that reads the base row itself through a branch view where no head row
  masks it (SPEC 11, the read policy over the effective view). They ship
  with that image, a resolution that arrives later reaches the session's
  live reads of the row, and `FetchMergeInputs` returns them. They leave
  with the row. The base's versions, the mark's inputs, stay under the
  base row's read policy.
- R20. **Insert.** A mark row only by Core, in the commit scope of the write
  it belongs to (§5.7, "Core at accept time"). A resolution row only under
  `INV-E2EE-MERGE-4`, checked by the authority in this order, refusing with
  the first that fails:
  1. the session passes the target table's update policy for the target
     row's current committed image on `branch`, as a no-op update that
     authors the target column: the read policy and `USING` over the
     committed image, and `WITH CHECK` (or `USING` without one) over the
     same image as that update would leave it, with the column authored
     and `$updatedBy` and `$updatedAt` stamped by the resolving session at
     the authority's time ([authorization](7_authorization.md))
     (`authorization-denied`). A
     target row that is deleted, or that the session may not read, is
     refused `authorization-denied` in the same way as a row that does not
     exist, so a resolution cannot probe whether a row exists. This check
     comes first, so a refusal never tells a session without write access
     whether a mark or a resolution exists, just as a serializable write
     fails as denied rather than as a conflict (SPEC 3 §3.7) and a base
     cannot probe for another identity's commits (SPEC 4 `INV-HIST-20`);
  2. the resolution is its commit's only write: no other resolution and no
     other write of any table (`malformed`). So a refusal concerns exactly
     this mark, and a write bundled with it cannot sway check 1. This is
     the commit's shape alone, so a replica refuses such a commit when it
     is staged, before it uploads;
  3. the mark row `(tableId, branch, rowId, columnId, at)` exists
     (`no-such-pending`);
  4. no resolution of it exists yet (`already-resolved`);
  5. `inputs` equals the mark's (`stale-inputs`);
  6. `value` is present exactly when `kind` is `merged`, and is a framed cell
     record (length and envelope framing only, §4.1), and the row names no
     `base`, `held`, `sent` or `chain` (`malformed`).

  The backend holds no keys and never inserts resolutions (§1.4), and nor
  does any other writer but a session: an authority with no upstream that
  hosts its own app refuses its own API's resolutions too. Its sessions
  resolve its marks, and until one does, its readers derive them (§5.7).

### 1.5 App-file declarations

An encrypted table's `encryption` entry names its space: `space` is the
column holding the space row's ID (`id` for a table whose rows are their own
spaces), and `scope` is the space table. An encrypted column may declare a
plaintext `default` (§4.1), which is stored and deployed in plain text and
visible to the server, so it must not be secret; it cannot be changed later
([schema changes](E2EE_SCHEMA_CHANGES.md) §3.2). Nothing else is declared in
`jazz.app.json`. In `jazz.permissions.json`, the space table's read rule
comes from the members table (R13), and its update rule decides who changes
members, creates and rotates:

```json
"projects": { "columns": { … } },
"tasks": {
  "columns": { "projectId": "uuid", … },
  "relations": { "project": { "rel": "projects", "column": "projectId" } },
  "encryption": {
    "space": "projectId", "scope": "projects",
    "columns": { "title": "string", "notes": "string" }, "equality": ["title"]
  }
}
```

```json
"projects": {
  "read": "exists __e2ee_members(scopeId = table_id('projects'), identifier = this.id, accountId = session.user)",
  "insert": "$createdBy.account = session.user",
  "update": "ownerId = session.user"
}
```

An application creating a project inserts the project row and its creator's
member row in one transaction. The project passes its own insert rule, which
must not need a member row of the new project (no member row can ground it,
R12). The member row then passes R12's creator clause on the project as
written; it cannot pass through read and update of the project, which need
the member row itself. If the same transaction also carries the space root
(§3.2), the root passes R15 once the member row has passed, so the project,
its first member and its root can be one transaction. A project inserted
without its creator's member row can get members only from a trusted
backend: an updater needs read(row), which needs a member row, so nobody
can read or manage it until then. Every other account is
added by an updater.

- **Column entries.** A `columns` value is either a type string (`"title":
  "string"`) or an object with `type` and, optionally, `default` and
  `sealedType` ([schema changes](E2EE_SCHEMA_CHANGES.md) §3.2); the string is
  shorthand for `{ "type": … }`.
- **The system tables stay once added.** Once any version of an app carries
  the system tables (§1.2, §1.3), every later version carries them too, even
  one that declares no encryption (an app that stops encrypting keeps them,
  harmlessly: they hold the space keys and member rows its earlier versions
  wrote). A version without them that follows one with them is refused at
  deploy, in particular by a migration that removes a system table: bringing
  them back in a later version would store them as new tables, stranding the
  system rows of the earlier version (honest users would lose their keys,
  and a member removed under the later version could still be read as one by
  the earlier). The loaders append the fragment to every version after the
  first one that carries it, so both sides compute the same schema and hash;
  a later version without declarations gets the system tables' policies
  derived from the declarations of the nearest version before it that has
  them (the nearest wins, however far apart earlier declaring versions sit,
  and without a warning; two nearest versions that declare differently are
  refused). A deploy targeting a version that inherits the system tables
  must supply the declarations needed to derive their policies.
  The stored catalogue decides what came earlier: a new version
  without the system tables is refused when any stored version has them,
  whatever lens it hangs on and whether or not the deploy allows dropping
  history. Only a stored lens could show it to be earlier than a version
  that has them, and stored lenses join stored versions only; a lens the
  deploy brings (say, from the new version back to a stored one with the
  system tables) does not count. Once any stored version has the system
  tables, a deploy also refuses to target an older stored version without
  them, even when the deploy allows dropping history. Such a rollback would
  put application code from before encryption in front of encrypted data.
  An app that stops encrypting drops its encrypted columns (or copies them
  into plain ones from a client); it never removes the system tables.
- **Encrypted columns are last-writer-wins, except text.** The server cannot
  merge ciphertext, so the deploy and code generation refuse the `counter`
  and `g-set` merge strategies on an encrypted column. The `text`,
  `markdown` and `html` strategies are allowed on an encrypted `string`
  column (an **encrypted text column**): Core decides each merge from
  metadata and key holders compute it (§5.7), with the same outcomes as a
  plaintext app.
  - **Strategy and merge function are sealed.** An encrypted text column
    merges with a pinned merge-function version, `MERGE_FN`, set when the
    column is introduced (the app's default, set by the deploy). Its
    strategy and `MERGE_FN` are part of its sealed type (§4.1,
    [cell type](E2EE_CRYPTO_FORMAT.md#cell-type-version-1)), so a server
    showing clients another strategy or version makes decryption fail
    visibly instead of letting replicas diverge. Changing either needs a new
    column ([schema changes](E2EE_SCHEMA_CHANGES.md) §3.2). A client that
    does not implement a column's `MERGE_FN` reports its cells
    `unsupported-format` and never resolves them.
  - **The strategy is declared on the stored column.** Core never opens
    the sealed type, so an encrypted text column is stored as `bytes`
    (§1.3) carrying its strategy and `MERGE_FN` in the schema, as a
    plaintext text column does: they are in the schema hash, so every node
    agrees on them, and Core decides by them as for plaintext. This is the
    one merge strategy a stored `bytes` column may carry (SPEC 4
    `INV-HIST-24`; [schema changes](E2EE_SCHEMA_CHANGES.md) §3.1), and on it
    Core never merges: it only decides and records marks (§5.7).
  - **The server cannot check that the column holds text.** Any writer Jazz
    permits could encrypt a value that is not a string of the column's
    type. Storage stays agnostic, as for any encrypted column: a reader
    reports a plaintext that does not decode as the column's type
    `invalid-ciphertext`, and a merge treats it as an unreadable input
    (§5.7).
  - **No equality index.** The deploy and code generation refuse an
    equality index on an encrypted text column: a token computed before a
    merge would not match the merged value.
  - **No partial edits.** Splices, appends, range reads and streaming stay
    refused on encrypted text columns (§5.1, §5.5).
  - **System table.** The system-table fragment gains
    `__e2ee_merge_resolutions` (§1.3) once any version declares an encrypted
    text column, and keeps it under the rule above (the system tables stay
    once added).
- The deploy and code generation refuse a `scope` that is not a table with an
  `id`, and a `space` column that is not `id` (with `scope` the table itself)
  or a `uuid` column referencing `scope`.
- **Entitlement is membership.** The deploy refuses a space table whose read
  rule does not come from the members table (R13). Finer rules inside a
  space (a private task in a shared project) are not cryptographically
  separated: every member of the project can decrypt the private task.
  Content that needs a narrower readership gets its own space:
  documentation recommends a dedicated content row (for example a
  `privateNotes` row per owner) with its own members. The deploy warns when
  it can see that the space row is readable more broadly than the encrypted
  table (for example, the table's read rule is the space row's rule plus
  further conditions), and when it can see that the encrypted table is
  readable more broadly than its space row (for example, the table's read
  rule does not involve the space row at all): a session that may read an
  encrypted row but is not a member receives the ciphertext and never a
  key, so it reports the row `key-unavailable`. It cannot decide either
  comparison in general and does not claim to.
- **Space row insert rule.** A space table's insert rule must be satisfiable
  without a member row of the row being inserted (for example
  `$createdBy.account = session.user`): such a member row cannot ground it
  (R12). The deploy warns when it can see an insert rule of a space table
  that reads `__e2ee_members` for the row being inserted.
- **Space row update rule = managing members.** Whoever may update a space
  row may add any account to the space, remove any member, create the space
  and rotate its key (R12, R15, R16). In the example above only the
  project's owner manages members. A rule such as "any member may rename the
  project" would let every member add anyone. Fields that members other than
  the managers may change belong in another table (for example a
  `projectSettings` row that names the project), whose update rule can be
  broader. The deploy warns when it can see that a space table's update
  rule is broad: when an update clause is `true`, when it is exactly the
  members read rule `M(T)`, or when it reads no session value
  (no `session.*` and no `$createdBy`), since then every member, or every
  reader, manages members. It cannot decide breadth in general and does not
  claim to.

Application-wide encryption settings live in an optional top-level
`encryption` object of `jazz.app.json`, beside `tables`: `allowAccountReset`
(boolean, default `false`, §2.11), `mechanisms` (selection and
allow-list, §0) and `systemPolicies` (the version of the derived
policies R1–R17, default 1; E2EE_SCHEMA_CHANGES.md §2). Like the per-table entries, it is client and deploy
metadata, outside the schema hash, carried in the deploy request:

```json
{ "encryption": { "allowAccountReset": true }, "tables": { … } }
```

## 2. Account and device lifecycle

All operations in this section run as one ledger transaction each (a
**publication**) at a named stage, and fail with a publication error
(`refused` or `unknown`, §7), which keeps the specific failure code when there
is one. Contexts use the subject account's domain
`D = Dₐ(account)`.

### 2.1 Local device

A device generates, on first use for an account domain, an envelope keypair,
a signing keypair and a UUID. Before persisting
it checks the pair by a self seal/open and a sign/verify over
`UTF8("jazz.e2ee.local-device-check.v1\0" ‖ scope)`. It is persisted locally
(§6.1, private keys wrapped by a platform key) before anything is published; when several writers race, the store keeps
one device per scope. Loading a stored device requires its original mechanisms.

### 2.2 Device request

Stage `request`. Insert the request row (ID = device ID) and a device-keys row
if absent. The request carries `nonceCommitment = SHA-256(UTF8(
"jazz.e2ee.approval-nonce.v1\0") ‖ frame[deviceId, n_R])` of the device's
random 32-byte **approval nonce** `n_R`, which the device keeps until its
approval (§2.5). A device answers at most one challenge with its nonce, in an
approval or a recovery: it refuses any further challenge
(`invalid-challenge`), and keeps that state with the device. A device whose
attempt failed or was cancelled after that starts again as a new local
device (§2.1), with a new ID and request. An existing row whose keys differ refuses ("immutable device
identity differs"). A request is not an approval.

### 2.3 Bootstrap of the first device

Stage `bootstrap`. Preconditions, all read at one cut:

- the account has no public roots, public approvals, public successors,
  recovery roots, identities, challenges, proofs, approvals, device deliveries
  or private successors; any such evidence refuses;
- exactly one request for this device (otherwise `no-device-request`), with
  at least one key projection, whose keys match the local device (otherwise
  `device-keys-mismatch`).

Then generate `epochId` and a 32-byte key `K`, and insert atomically:

- identity `{id: account, generation: 0, deviceId, epochId, ledgerVersion: 1,
  envelope: seal(device.pub, A(deviceId, "envelope"), K),
  verification: wrap(K, A("", "verification"), Z32)}`,
- public root `{accountId, generation: 0, deviceId, epochId, ledgerVersion: 1,
  kind, deviceAccountPublicKey?, deviceAccountSignature?}`,
- the account sealing key record of `epochId` (§2.12),

where `A(recipient, column) = ctx{application: D, policy:
"jazz.e2ee.account-identity.v1", scope: "account", identifier: account,
table: "__e2ee_account_identities", row: account, column, epoch: epochId,
recipient}`. Both envelopes are opened again before submission. At most one
bootstrap is accepted (§0 item 5).

**How a root is authenticated depends on how the account signs in.**

- **Device accounts** (`packages/jazz-tools/src/local-first-auth`). The
  account secret derives an Ed25519 key (`SHA-512(UTF8("jazz-auth-sign-v1")
  ‖ secret)[0..32]` as the seed), whose public key `pk` derives the
  **subject** `UUIDv5(namespace = UTF8("jazz-auth-key-v1"), name = pk)` (the
  16 ASCII bytes are the namespace), which Jazz's account registry turns into
  the account ID `UUIDv5(namespace = appId, name =
  UTF8("jazz-account-founder-v1") ‖ 0x00 ‖ UTF8(subject))`. `appId` is the
  app's id for every client. A browser signs its proofs for the endpoint it
  syncs with, not the app id, so its backend states the namespace its
  account was founded in (`local_first_founding`). The client keeps that
  namespace with its secret and states it every time: an identity founded
  in one namespace is never founded again in another (`AlreadyAssigned`). The root has
  `kind: "device-account"`, `deviceAccountPublicKey: pk`, and `deviceAccountSignature`,
  a `jazz.sodium.sign` v1 signature by that key over

  `ctx{application: D, policy: "jazz.e2ee.device-account-root.v1",
  scope: "account", identifier: account, table: "__e2ee_account_roots", row:
  rootId, column: "device-account-signature", epoch: epochId, recipient:
  deviceId} ‖ frame[decimal generation, decimal ledgerVersion, pk,
  env(signingMechanism, signingPublicKey), env(mechanism, publicKey)]`

  with the root device's published key columns: the signature binds
  everything the root introduces (account, generation, epoch, device and its
  keys). Writing it needs the account secret; the SDK holds the derived key
  pair only in memory, never prints it, and refuses
  (`device-account-identity-mismatch`) an identity whose key does not derive
  the account ID. Nobody without the secret, the server included, can write
  or substitute such a root that clients accept: the server stores any root
  the account's sessions write (R6), and replay rejects one whose key or
  signature does not check (§2.4 step 1).
  Fixture: the secret of bytes `00`–`1f` gives `pk =
  ff3d97bfb89227b2ae43697296031fe63bcfb9628f17df15e0e28013021451d9`, subject
  `fa65957a-8b63-53c8-8187-fb1568365fa1` and, for application
  `6b0c3f8e-2d9a-4f61-9a57-1c2e3d4f5a6b`, account ID
  `d31c2893-e3f2-5285-9034-66bb6757657c` (the cases of
  `local-first-auth/test-vectors.json`, checked by both suites).

- **App accounts** (the application's own sign-in). The client has nothing
  to check a root against: the root has `kind: "app"`, is not signed, and its
  authority is `$createdBy` plus R5–R6. Clients trust the first root they see
  (trust on first use, §8). The account's own devices detect a later
  substitution (`root-not-mine`, §2.4).

### 2.4 Account replay

Replay of an account (`replayOrderedAccount`) is over public rows at one cut:

1. **Root.** Any root with `ledgerVersion ≠ 1` is an unsupported capability,
   valid or not. Every other root is checked by itself, against the whole
   read (so every view of one read, current or as of a position, agrees),
   and does not count, and is reported with its code, if:
   - it is malformed (`root-malformed`) or names another account
     (`root-foreign-account`);
   - it is `device-account` and its public key does not derive the account ID
     (`root-key-mismatch`), its device has no published keys accepted at or
     before the root (`root-device-keys-missing`), or its signature over the
     bytes of §2.3, with those keys, does not verify
     (`root-signature-invalid`). Anyone can copy an account's public key into
     a row naming a device without keys; such a row is rejected like any
     other forgery and never stops replay;
   - it is `app` and the read has a valid `device-account` root of the account
     (`root-kind-mismatch`): a device account's roots of every
     generation are signed by its identity, so its kind cannot be
     downgraded, and replay accepts a later generation of it only if the
     account's device-account key signed it (§2.11).

   Every per-row check is decided before any contradiction: only a valid
   root can be one.

   The roots that pass form a chain. Generation 0's **counting roots** are
   its valid roots; generation `g > 0`'s are its valid roots accepted
   strictly after the canonical root of `g − 1`. The **canonical root** of a
   generation is its earliest counting root, ties by smallest ID. A valid
   root that is not counting is reported (`root-unchained`). The chain ends
   at the first generation without a counting root; its last canonical root
   is the current root, and every row before it (and every row of an earlier
   generation) is ignored for the current state (§2.11). Another counting
   root of any generation of the chain that differs from that generation's
   canonical root in device or epoch is an intrinsic contradiction
   (`conflicting-roots`). Only valid roots count toward it, as only valid
   rows take part in the same-transaction rule (step 3), so a forged or
   malformed row cannot raise it. Conflicting device-key rows, and a valid
   canonical root whose device has no keys in the view (possible only for
   an `app` root, which nothing signs), are intrinsic contradictions.
   Rejected roots never fail replay; the runtime reports them like
   unreadable rows (§4.3).

   **Conflicting generation-0 roots fail closed, permanently.** Two
   different valid roots of generation 0 can only come from the account's
   own sessions or the server: the server accepts at most one bootstrap
   (§0 item 5), so no legitimate flow produces them. They are a detectable
   integrity failure, not a state to resolve: the conflict fails the current
   state and every state as of a position after both roots, and a later
   reset does not escape it (the chain is checked at every generation). The
   account is unusable for E2EE; the remedy is a new account. The runtime
   surfaces `conflicting-roots` loudly, as a security alert like
   `root-not-mine`, never as an ordinary sync error (§7, §8).

2. **Approvals within an epoch.** Public approvals of the current epoch strictly
   after the epoch's position are applied in batches of equal position. An
   approval is accepted iff its signer was active _before the batch_, its
   recipient is not removed, its signature over the public approval bytes
   (§2.5), which cover the recipient's published keys, verifies, and it is
   not a non-recovery approval carrying a `recoverySignature`. A recovery
   approval (§2.9) is accepted regardless of the signer's membership. A
   false verification skips the row; a signer failure propagates. An
   approval whose recipient has no published keys accepted at or before the
   approval cannot be verified and is skipped, like a false verification;
   keys accepted later do not change that. A keys row other than the one the
   signer approved (a substitution) therefore leaves the device inactive:
   only keys some approval or a signed root vouches for are ever used to
   seal to a device or to verify its signature. The one exception is the
   root device of an `app` account, which nothing signs (§2.3); the floor
   records its keys (below).
3. **Successors.** Visited one position at a time, in position order. A
   candidate is **valid** unless its account or predecessor differs, it is
   not strictly after the current epoch position, its epoch was already
   used, it is malformed, its public `revision` differs from the recomputed
   one, its signer was not active before it, its target is not an active
   device other than its signer (removal) or not a valid, earlier,
   unretired recovery root (retirement), its signature fails, or its `membership` is not exactly the
   active set minus the target. Rows at one position were written in one
   transaction, which only the account itself or the server can produce;
   their order is undefined. So a valid candidate is accepted only if it is
   the only valid successor of the current epoch at its position and no
   valid recovery root (§2.9) is at that position; otherwise none of them
   is. Rows that fail any check, successors or recovery roots, never take
   part in this rule, so an invalid row cannot block a valid successor. The
   accepted successor advances the epoch.
4. Unsupported signing mechanisms or versions raise an
   unsupported-capability error (§7); they are never treated as invalid. The
   same holds in private verification (below): a private record whose
   signer's request names an unsupported signing mechanism stops it with
   that error; it is not skipped.

The result is the current account epoch, its active devices, removed devices,
active and retired recovery roots, and the active devices with a pending
removal request (§2.8).

**State as of a position.** Every check of the form "author (signer, sender)
device active, with account epoch `e`, at its position" uses the account's
state as of that position `p`: the replay above over the rows accepted before
`p` only, with the generation chosen among the roots accepted before `p`.
Every table is filtered, device-key rows included: a key projection accepted
at or after `p` does not exist for that state.
Only the current state uses the highest generation at the cut. So records an
account signed before a reset (§2.11) still verify against the generation
that was current when they were accepted. A removed device is never reactivated; it
needs a new device ID. Removal is per generation: a device removed before a
reset is not removed in the new generation, and can be approved there again;
only an active device of the new generation can approve it, so this grants
nothing the account's devices could not already grant.

**Root not mine.** A device of the account treats a canonical root that does
not match its own knowledge of the account as the loud contradiction
`root-not-mine`, surfaced to the user as a security alert, never as an
ordinary failure:

- a device holding the device-account identity: the canonical root is not a
  `device-account` root of its key;
- private verification (below): no identity of the account of the canonical
  generation matches the canonical root (same device and epoch, at its
  position);
- a floor (below) whose root is not the canonical root of its generation in
  the chain.

For an app account the floor is the only check that catches a substitution
the server makes after the device first verified the account; before that
first observation the device trusts what it sees (§8).

**Floors.** After it verifies an account state, a device persists, in its
private store, the account's **floor**: the read's cut, the generation, the
canonical root of that generation with its device's keys, and the current
epoch with its position.
A later read is refused with `stale-state` if its cut is earlier, its
generation lower, or (same generation) the floor's epoch is not in its
chain; it is `root-not-mine` if the chain's root of the floor's generation is
not the floor's root, or its device's keys are not the floor's. A floor of the device's own account also records
whether the device was active. If it was, and the device is not active in
the newer state (it was removed, or the account moved to a generation it is
not part of), the outcome is `device-no-longer-active`. A device that was
offline while it was removed and the account was then reset sees exactly
this, as does an active device whose account another device reset, so it
is not a security alert: the device wipes its local E2EE state for that
account (held keys and floors, §6.4), enrols again with a new local device
(§2.1) and requests approval (§2.5); the SDK tells the user the device must
be approved again. `root-not-mine` stays reserved for a contradicted root:
the root of the floor's generation is not the one this device verified
(for example a different generation-0 root), whatever later generations
follow it. The checks run in that order: `stale-state`, then
`root-not-mine`, then `device-no-longer-active`. Otherwise the floor
advances to the newer state (§6.3a).

**Private verification.** A device that wants the account key also reads the
private tables (same cut) and accepts: the identity only if it matches the
public root (same generation, device, epoch and ledger version) at exactly
the same position, and, for generation 0, its ID is the account ID; a
private approval only if its
challenge and proof were accepted at or before it, the public approval with
the same ID (the challenge ID) was accepted by replay at the same position
with the same account, epoch, signer and device, request and key
projections match at its position, both the proof signature and the approval
signature verify; a private successor only if the accepted public successor
with the same ID is at the same position and has the same `accountId`,
`predecessor`, `epochId`, `signerId`, `action`, target column and
`membership`, its signer's request matches, every ID of its private
`revision` is a verified private approval of the predecessor epoch before it,
and its own signature verifies. The two `revision` fields list the same kind
of ID (challenge IDs) but are computed differently (authenticated private
approvals, and approvals public replay accepted, §2.8); each is checked, with
its signature, in its own domain. Private evidence is bound to the exact
current state it was verified against: it is never combined with a state as
of a position or with a state of another read.

### 2.5 Device approval by challenge and response

Let `P(column) = ctx{application: D, policy: "jazz.e2ee.device-approval.v1",
scope: "account", identifier: account, table: "__e2ee_device_challenges",
row: challengeId, column, epoch: challenge.epochId, recipient:
challenge.deviceId}`.

1. **Challenge** (stage `challenge`, approving device). The approver is active
   and holds the authenticated current account key; the requester is not
   removed and its request matches its keys. Generate a 32-byte secret `S`,
   kept only in memory, and a random 32-byte nonce `n_A`. Insert challenge
   `{id, deviceId, epochId: current, envelope: E = seal(requester.pub,
   P("challenge"), S), nonce: n_A, signerId, signature:
   sign(P("challenge-signature:" ‖ signerId) ‖ frame[env(signingMechanism,
   signingPublicKey), env(mechanism, publicKey), nonceCommitment, E, n_A])}`,
   signed over the requester's key columns and nonce commitment as the
   approver was shown them. A challenge is created only on an explicit user
   action, one per approval: the runtime never re-challenges silently.
2. **Response** (stage `proof`, requesting device). The challenge targets this
   device in the current epoch, and its `signerId` is an active device whose
   signature verifies over this device's own key columns and nonce
   commitment; otherwise the requester refuses it (`invalid-challenge`): the
   approver was shown other keys. Open `S` (32 bytes). Insert proof `{id:
   challengeId, proof: wrap(S, P("proof"), Z32), nonce: n_R, signature:
   sign(P("proof-signature") ‖ frame[proof, n_R])}`, revealing the approval
   nonce.
3. **Completion** (stage `approval`, approving device). The challenge epoch
   equals both the challenge's and the current epoch, and the request is the
   one the challenge was signed over (`stale-challenge` otherwise: a request
   read again at completion may have been swapped). Possession is verified:
   the proof's `nonce` opens the request's `nonceCommitment`,
   `unwrap(S, P("proof"), proof)` yields `Z32` and the proof signature verifies
   under the request's signing key; anything else refuses ("invalid device
   possession proof"). With the current account key `K`, insert atomically:
   - approval `{id: challengeId, signerId, verification: wrap(K,
     P("approval"), Z32), signature: sign(P("approval-signature:" ‖ signerId)
     ‖ frame[verification])}`;
   - public approval `{id: challengeId, accountId, epochId, deviceId, signerId,
     signature}`
     signed over `ctx{application: D, policy:
     "jazz.e2ee.public-device-approval.v1", scope: "account", identifier:
     account, table: "__e2ee_public_device_approvals", row: approvalId, column:
     "approval-signature:" ‖ signerId, epoch, recipient: deviceId} ‖
     frame[env(signingMechanism, signingPublicKey), env(mechanism, publicKey)]`,
     with the requester's key columns from its request. The approval thereby
     vouches for the device's keys, not only for its ID: the keys row (R4) is
     unsigned, and only the server ties it to the request;
   - delivery `{id: challengeId, envelope: E = seal(requester.pub,
     P("delivery"), K), verification: wrap(K, P("delivery-verification") ‖
     frame[E], Z32)}`.

   Every marker is unwrapped again and every signature verified before
   submission. The secret is erased when the operation ends.

**Approval code.** The keys row of a requesting device is unsigned (R4), so
the approver sees the requester's keys only as the server shows them; and a
new device of an `app` account knows the account's devices only as the
server shows them (§8). Both devices therefore display a six-digit
**approval code**: the first four bytes (big-endian) of
`SHA-256(P("approval-code") ‖ frame[env(signingMechanism, signingPublicKey),
env(mechanism, publicKey), n_A, n_R])` modulo 10⁶, zero-padded, with the
requester's key columns. The requester computes it from its own keys, the
challenge's `n_A` and its own `n_R` once it has accepted the challenge (and
shows an error, never a code, if it refused one); the approver from the keys
it was shown, its `n_A` and the revealed `n_R` once possession is verified,
and only for the challenge it completes. The SDK asks the user to confirm
the two codes match before the approval is inserted; a mismatch means
someone between the devices substituted keys, and the user cancels.

The code is a short authentication string with commitments: each side fixes
its nonce before it learns the other's (the requester commits to `n_R` in
its request, before any challenge exists; the approver signs `n_A` in the
challenge, before `n_R` is revealed). Whoever sits between the devices, the
server included, must therefore choose what it shows each side before
learning the value that decides the other side's code, and matches the codes
only by a one in a million chance, even when it plays the account's devices
towards a new device it meets first. An approval made without comparing the
codes trusts the server's view of the requester's keys (§8). Private
verification (§2.4) accepts an approval only if its challenge's signature
verifies under the approval signer's key over the requester's keys and
nonce commitment, and the proof's nonce opens that commitment. A recovery
(§2.9) signs its own challenge, the device being both approver and
requester; its recovery root is what authorises it.

Approval delivers the **account epoch key**, not any device private key.
Space keys reach the new device through its account: they are sealed to the
account's sealing keys, which the account epoch key derives (§2.12, §3.6).
Membership (the public approval) and key readiness (an openable delivery) are
separate: an approved device whose delivery is unusable is "waiting for keys",
not unapproved.

### 2.6 Acquiring the account key

`withAccountKey` tries, in order: the successor delivery to this device (or
the identity envelope for the root device at the root epoch), then every
verified approval delivery to this device for the current epoch. A candidate
that provably fails to open (malformed, or failed authentication) is skipped
and the next tried; a crypto provider failure fails the operation. A key is
accepted only after it authenticates the chain (§2.7). Recovery-key
acquisition (§2.9) and the possession check (§2.5) follow the same rule.
Account key acquisition skips a candidate of an unregistered mechanism or
version and reports `account-key-envelope` if it skipped such a candidate
and none yields an authenticated key.

### 2.7 Required and optional proofs

When authenticating account epoch key `K`:

- **Required:** the epoch's marker (identity `verification` or successor
  `verification`) and each successor `history` unwrap back to the root. An
  invalid marker or history (provably malformed or failed authentication, or a
  marker not `Z32`) makes the key unavailable; any other failure (provider
  error, cancellation, unsupported mechanism) propagates and stops the
  operation.
- **Optional:** each private approval's `verification` marker and, where
  deliveries are required, each delivery-verification marker. An optional
  proof is ignored **only** when provably invalid (malformed or failed
  authentication, or a marker not `Z32`). Ignoring it does not revoke the device or change
  public membership; it only removes that approval from the authenticated set.
  Provider errors, cancellation, uncertain results and unsupported mechanisms
  stop the operation.
- **Signer lineage.** An approval counts only if its signer was authenticated
  before its batch, or it is recovery-authorised. A provably invalid approval
  therefore cannot found descendants' ancestry.
- **Revision completeness.** Walking history, the authenticated approval set
  of each predecessor epoch must equal the successor's private `revision`
  exactly; otherwise the key is unavailable.
- An approval-delivered key requires its delivering approval to be
  authenticated with its delivery marker.

### 2.8 Removing a device and rotating the account

Stage `account-rotation`; action `remove-device` (target: an active device
other than the author) or `retire-recovery-root` (target: an active recovery
root). A device never removes itself (`self-removal`): the author generates
`K'`, so a device removing itself would keep the new epoch's key, and every
space key later sealed to the account at that epoch. Another active device
removes it: a device that wants to leave writes a removal request (below).
The author is active
and holds the current key `K`, authenticated (§2.6) against a state with
exactly the public approvals of the current epoch that the rotation's state
has: a key authenticated at an earlier read, before an approval that has
since been accepted, is re-authenticated first (the rotation refuses it
until then), since a private `revision` without that approval could not be
verified by any device. A fresh epoch key `K'` and epoch ID are always
generated. Let `S(column, recipient) = ctx{application: D, policy:
"jazz.e2ee.account-successor.v1", scope: "account", identifier: account, table:
"__e2ee_account_successors", row: successorId, column, epoch: newEpoch,
recipient}`. Insert atomically:

- private successor: `membership` = ID list of surviving active devices;
  `revision` = ID list of authenticated private approvals of the predecessor
  epoch; `verification = wrap(K', S("verification"), Z32)`; `history =
  wrap(K', S("history"), K)`; `deliveries` = delivery map of `seal(member.pub,
  S("delivery", deviceId), K')` for exactly the members; signature over
  `S("signature", signerId) ‖ frame[predecessor, action, targetId,
  retiredRecoveryRootIds, membership, revision, verification, history,
  deliveries]`;
- public successor (same ID): same `membership`; `revision` = revision of the
  IDs of the public approval rows of the predecessor epoch that public replay
  accepted (§2.4, step 2) before the successor's position; signature
  over `ctx{application: D, policy: "jazz.e2ee.public-account-successor.v1",
  scope: "account", identifier: account, table:
  "__e2ee_public_account_successors", row: id, column: "signature", epoch:
  newEpoch, recipient: signerId} ‖ frame[predecessor, action, targetId,
  retiredRecoveryRootIds, membership, revision]`;
- a recovery delivery of `K'` for every unretired active recovery root whose
  sealing key is of the selected sealing mechanism; a root of another
  mechanism gets none (§0, mechanism agility) and does not block the
  rotation;
- the account sealing key record of the new epoch (§2.12).

`targetId` is the removed device or the retired root;
`retiredRecoveryRootIds` is the column's canonical bytes.

**Removing a device retires the recovery roots it held.** In an app
account, a device held a recovery root's key pair, and so the recovery
secret, when it registered that root (it derived or generated
the key pair to sign the root's keys) and when it became active by a
recovery approval with it (§2.9). Removing it therefore also retires, in the
same rotation, every root of the current generation that is still valid and
unretired before the removal and that the device either registered (its
`signerId`, accepted before the removal) or named in any of its accepted
recovery approvals (every one of them, not only the first: a device may
have recovered again after an earlier root was retired). The removal lists
exactly those roots in `retiredRecoveryRootIds`, the new key gets no
recovery delivery for them, and replay accepts a removal only if its list
is exactly that set (empty for a device that held none). The SDK then asks
the user to back up a new recovery secret, registered as in §2.9
("Retiring a derived root"). A device account's removals list none
(§2.9: its root derives from the account secret every device holds).
Otherwise removal does not retire recovery roots, and retiring a root does
not remove devices. Only one rotation from a given predecessor can win.

**What removal achieves.** Removal withholds **future** keys only: the
account's next epoch keys, and so every space version sealed to the account
from then on. It takes nothing back. The removed device keeps every account
key and every space version it held, and space keys are not rotated by an
account rotation; while its sign-in to the application stays valid, Jazz
keeps sending it the account's rows, and rows written under versions it holds
stay readable to it. To cut a lost or stolen device off, the account must
first **revoke the device's sign-in** with the application (so Jazz stops
serving it); its spaces then need new keys. A device removal marks every
space whose current version was sealed to an account epoch the removed
device held as needing rotation (§3.5), and the next encrypted write by an
updater rotates it, as after a member's removal. An application that
wants it sooner calls `db.encryption.keys.rotate(space)`. Developer documentation must
say to revoke the sign-in first.

**What removal achieves also depends on how the account signs in.** For an
account authenticated by the application's own sign-in, a removed device can
no longer obtain new keys: it is not active, receives no delivery of the new
account key and cannot approve itself. Recovery keys and the recovery secret
are never persisted on a device (§2.9), and a device that used them had its
root retired by its removal (above), so whatever it kept does not open the
new key. For a **device account**, whoever holds
the account secret is the account: every device of the account stores the
secret in order to sign in, and the recovery root is derived from it (§2.9).
A removed device of a device account therefore still signs in to Jazz as the account
(and keeps receiving the account's rows), derives the recovery key pair,
opens the recovery delivery of the new account key and approves a fresh
device ID with it. Removing a device does not protect against a device that
holds the account secret; the remedy for a lost or stolen device of a device account
is to move to a new account. The SDK says so when removing a device of a
device account. Removal still serves its other purposes there (retiring
an unused install, rotating away a device whose secret was never stored, such
as a device that only held a link).

**Removing the device you are on.** A device leaves its account by writing a
**removal request** `{id, accountId, epochId: current, deviceId: itself,
signature}`, signed by itself over `ctx{application: D, policy:
"jazz.e2ee.device-removal-request.v1", scope: "account", identifier:
account, table: "__e2ee_device_removal_requests", row: id, column:
"signature", epoch: epochId, recipient: deviceId}` (stage
`account-rotation`). It is refused with `no-other-device` unless the current
epoch has another active device: a recovery root can restore access but
cannot complete the removal, so the account's only device cannot leave this
way. The device stays an active member, and keeps its keys, until it is
removed; nothing else about it changes. The SDK shows it as "removal
pending, waiting for another device", never as removed. A request does not
outlive a reset: after one, a device approved again under the same ID is
not removed by its earlier request.

A request is **pending** while it is valid (its device was active with
`epochId` at the request's position, `epochId` is of the account's current
generation, and its signature verifies) and its
device is still active; a request that cannot be verified, including one
with a signing mechanism the client lacks, is not pending. Any other active
device that holds the current key and sees a pending request completes it,
automatically and once, with the ordinary `remove-device` rotation of that
device above, so the requesting device never holds the new epoch's key. When
the requesting device then sees that it is no longer active
(`device-no-longer-active`, §2.4 "Floors"), it wipes its E2EE state for the
account (§6.4); it wipes nothing before, so a user never loses keys before
another device holds the account. There is no cancellation: a device that
wants to stay after its request is removed and enrols again (§2.1).

Required tests: a pending request is completed by another device, after
which the requesting device is not active, cannot acquire the new key and
fails its floor with `device-no-longer-active`; the only device's request is
refused with `no-other-device`; a request with a bad signature, signed by
another device, or naming an epoch its device was not active in is not
pending, and does not stop a valid request from being pending.

### 2.9 Recovery

Recovery builds on the account backup that device accounts already have.
Device accounts (`packages/jazz-tools/src/local-first-auth`) keep a
32-byte **account secret**, `jazz-auth-v1:` followed by 43 unpadded base64url
characters (`secret.ts`, `formatSecret`/`parseSecret`). It derives the
account's signing key and subject, so whoever holds it is the account
(README, "Threat model"). It is backed up either as a 24-word BIP39 recovery
phrase (`recovery-phrase.ts`) or in a platform passkey whose user handle is
the 32 secret bytes, created and read with user verification required
(`passkey.ts`, `BrowserPasskeyBackup`, exported as `jazz-tools/passkey-backup`).

- **Recovery secret.** 32 bytes `s` from which the account's recovery root is
  derived:
  - **Device accounts:** `s` is the account secret's 32 bytes. Restoring
    the account secret (by passkey or recovery phrase) restores E2EE access;
    there is no separate recovery secret.
  - **Externally authenticated accounts** (the application's own sign-in):
    `s` is a random 32-byte secret in the same `jazz-auth-v1:` format,
    generated once per account. By default the SDK backs it up with the same
    passkey module, as a second credential whose display name says it is the
    encryption recovery key for the account; the recovery phrase form is also
    available. The SDK offers the backup when E2EE is first enabled on the
    account (creating a passkey needs a user gesture).
  - The passkey module is browser-only today (WebAuthn platform
    authenticators). Where it is unavailable, the recovery phrase of `s` is
    the export.
- **Derivation.** Let `Dₐ = Dₐ(account)` and `g` the account's current
  generation (§2.11). At `g = 0`,
  `seed = BLAKE2b-256(key = s, input = UTF8("jazz.e2ee.recovery-seed.v1") ‖
  0x00 ‖ UTF8(Dₐ))`; above it,
  `seed = BLAKE2b-256(key = s, input =
  UTF8("jazz.e2ee.recovery-generation-seed.v1") ‖ 0x00 ‖ UTF8(Dₐ) ‖ 0x00 ‖
  UTF8(decimal g))` (`Dₐ` is canonical JSON and contains no `0x00`). So the
  same secret gives a fresh, registrable root after each reset, while the
  roots of earlier generations stay invalid (§2.11). Then the sealing key pair is HPKE `DeriveKeyPair` of
  `BLAKE2b-256(key = seed, input = UTF8("jazz.e2ee.recovery-kem-key.v1") ‖
  0x00)`, the signing key pair's Ed25519 seed is
  `BLAKE2b-256(key = seed, input = UTF8("jazz.e2ee.recovery-sign-key.v1") ‖
  0x00)`, and the root ID is the first 16 bytes of
  `BLAKE2b-256(key = seed, input = UTF8("jazz.e2ee.recovery-root-id.v1") ‖
  0x00)`
  with the version and variant bits of §0 ("Identifiers"). The labels
  are bound to the current mechanisms (`jazz.wrap.hpke-x25519` v1 and
  `jazz.sodium.sign` v1); a later mechanism defines its own labels and gives a
  second root, registered alongside. Every keyed derivation of this
  protocol and of the built-in mechanisms hashes `UTF8(label) ‖ 0x00 ‖ input`,
  the input possibly empty; the `0x00` separates the label from the
  domain, and including `Dₐ` gives different roots per application and
  environment from one secret. The derivation is pure: the same `s` and
  account always give the same root. Fixture: `s` = bytes `00`–`1f` and
  `Dₐ = ["0f8e3a4c-1d2b-4c5d-8e6f-7a8b9c0d1e2f","prod","alice"]` give root ID
  `a4c5c670-5336-81dc-a21b-a455befbf096`, sealing public key
  `4cb2da93696a09b991912b3c49e0a1fdd7278948be5c6d6cbff34239236bde78` and
  signing public key
  `16e6857ea0aa9e666c087026136fa793458b465150e5ba75213017edbd07466e`; as
  text, `s` is `jazz-auth-v1:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8`.
  The same `s` and `Dₐ` give root ID `243d5113-0e7a-8965-b199-9c3e5db34384`
  at generation 1 and `0a84cdb6-4329-8e28-a6a5-e21185b04763` at
  generation 2.
- **Register.** After bootstrap (§2.3), and whenever the recovery secret is
  first available on an active device, the SDK registers the root derived
  for the account's current generation. It reads the account and writes in
  one serializable transaction, published once, and decides from that read:
  - A retired root stays retired (§2.9, "Retiring a derived root"): nothing
    is written. A device account's start goes on; an explicit registration
    fails with `recovery-root-mismatch`.
  - A valid root with that ID, with a delivery for the current epoch that
    opens with the recovery key: nothing is written. A delivery row that is
    there but does not open does not count.
  - No valid root with that ID: stage `recovery-root`. An active device
    holding the account key inserts the root `{id: rootId, accountId,
    epochId: current, signerId, keys…}` signed over `frame[ctx{application:
    D, policy: "jazz.e2ee.recovery.v1", scope: "account", identifier:
    account, table: "__e2ee_recovery_roots", row: rootId, column:
    json(["root", signerId]), epoch}, env(signingMechanism,
    signingPublicKey), env(mechanism, publicKey)]`, its commitment (below)
    and its delivery, all three in that one transaction.
  - A valid root with that ID but no delivery for the current epoch that
    opens (for example, the server lost it): stage `recovery-delivery`. The
    device inserts only a new delivery, and no second commitment.

  The delivery is `{rootId, epochId: current, envelope: seal(root.pub, R,
  K)}` with `R = ctx{application: D, policy: "jazz.e2ee.recovery.v1", scope:
  "account", identifier: account, table: "__e2ee_recovery_deliveries", row:
  deliveryId, column: "envelope", epoch, recipient: rootId}`. The
  transaction is all or nothing: if an insert is refused or the provider
  fails, the registration fails and none of its rows is written. A conflict
  (another writer changed what the transaction read) reads again and
  decides again, up to five attempts in all; the last conflict is the error.
  A registration whose outcome is unknown can be run again: it reads what
  was accepted and writes only what is missing.

- **Commitment.** Every root registration also commits the root to a
  post-quantum signing key, so that a later version can verify the account's
  history after a break of its classical signatures. In the
  `recovery-root` stage, in the root's transaction, the device inserts into
  `__e2ee_commitments` `{id: random, accountId, subjectKind:
  "recovery-root", subjectId: rootId, mechanism:
  "jazz.commit.slh-dsa-sha2-128s", version: 1, commitment, signature}`. The
  key comes from the recovery secret, which is in memory for the
  registration, so the user is asked for nothing more; if the insert fails,
  the registration fails as for any of its rows. The commitment seed is
  `c = BLAKE2b-256(key = seed, input =
  UTF8("jazz.e2ee.recovery-commitment-seed.v1") ‖ 0x00)`, from the `seed` of
  the derivation above, so it binds the application, account and generation.
  From `c`, `SK.seed`, `SK.prf` and `PK.seed` are the first 16 bytes of
  `BLAKE2b-256(key = c, input = UTF8(label) ‖ 0x00)` for the labels
  `jazz.e2ee.slh-dsa-sha2-128s.sk-seed.v1`,
  `jazz.e2ee.slh-dsa-sha2-128s.sk-prf.v1` and
  `jazz.e2ee.slh-dsa-sha2-128s.pk-seed.v1`; FIPS 205
  `slh_keygen_internal(SK.seed, SK.prf, PK.seed)` for SLH-DSA-SHA2-128s
  gives the key pair, and `commitment` is its 32-byte public key `PK.seed ‖
  PK.root`. The record is signed with the root's own signing key over
  `C ‖ frame[subjectKind, env(mechanism, commitment)]` with
  `C = ctx{application: D, policy: "jazz.e2ee.commitment.v1", scope:
  "account", identifier: account, table: "__e2ee_commitments", row: id,
  column: "signature", epoch: decimal g, recipient: rootId}` (§1.2,
  "Commitment context"). Unlike the root's own signed
  bytes above, the context is not framed: its encoding (`JE2C 01` and its
  nine fields) is followed directly by the two framed fields, with no
  length before it. `crates/jazz-e2ee/tests/protocol_commitment_vectors.rs`
  builds these bytes for the generation-0 fixture below and checks that the
  fixture's signature verifies over them, and not over
  `frame[C, subjectKind, env(mechanism, commitment)]`. `c` and the private
  key are never stored. A root that is
  already registered gets no new commitment; approving or restoring a
  device writes none. Only recovery roots write commitments in this
  version, and no replay reads, verifies or enforces them yet: their presence
  or absence changes no behaviour. Verification arrives in a later version.
  The table belongs to the system tables of version 1, amended before any
  release. A client built with that amended set and no commitment support
  works as before and ignores the table's rows. A client built with the set
  from before the table was added is not compatible with an authority that
  has the amended set: it does not get the authority's catalogue
  identities, so it cannot restore a device or read encrypted rows. No client with the earlier set has been released.
  Fixture: `s` = bytes
  `00`–`1f` and
  `Dₐ = ["0f8e3a4c-1d2b-4c5d-8e6f-7a8b9c0d1e2f","prod","a11ce000-0000-5000-8000-00000000a11c"]`
  give at generation 0 root ID `bdf7dfa1-160c-8e21-bee8-aef5fd8199ea`,
  `c = c92ea5c570d0ef791c80450b942f9bca1e49ade36de4eefd38d73167cdb5dd1c`
  and commitment
  `2ae40871d9032f2c93de201fb72c8be3b5af417742ede3ea45f5bdd4ccc553d5`; at
  generation 1, root ID `526073c9-d6ca-80c1-8d14-582668dc4e22`,
  `c = 24e9d79801d9d24478c1884ac45222da7851a6be14eb7401bd75ea6456b8430c`
  and commitment
  `334b6b549eb6afc4e68f0d33e45989ef4be77c7bef100ae98595f5632485f10a`.
- **Which commitment counts.** The table policy (§1.4, R11a) checks only
  the account and the subject, so a root can have several commitment rows,
  some of them malformed. A reader decides alone. A commitment row is
  **valid for** a valid root iff its `accountId` is the root's account, its
  `subjectKind` is `recovery-root` and its `subjectId` the root's ID, the
  record is well formed (IDs of their forms, a known mechanism's key at its
  exact length, any other mechanism's key of 1 to 65,536 bytes,
  a non-empty signature), and its signature verifies under the root's own
  signing key over the signed bytes above, at the root's generation. The
  root's **counting commitment** is the row valid for it with the smallest
  ID among the rows at the root's own accepted position: the commitment
  written in the root's transaction. A root with no valid row there is
  **uncommitted**, and stays so: no row accepted before or after the root
  ever counts, so whoever can forge the root's classical signature later can
  neither swap its commitment out nor give an uncommitted root one. Every
  registration writes the root and its commitment in one transaction, and
  re-registering an existing root writes none, so a root of this version is
  uncommitted only if the server lost or withholds its commitment. Invalid rows are
  ignored. If the counting row's mechanism or version is one the reader does
  not know, the root's commitment is unsupported for that reader: it does not
  fall through to another row of a mechanism it knows. If the root's signing
  mechanism is unsupported or the provider fails, the reader cannot decide,
  rather than treating the row as invalid. The rule relies on accepted
  positions: a reader with no earlier state cannot tell a server that
  rewrites them, as for every other ordering rule here (§0). `counting_commitment` in
  `crates/jazz-e2ee/src/protocol/records/roster.rs` is this rule, and
  `only_the_roots_own_commitment_counts` in
  `crates/jazz-e2ee/tests/protocol_commitment_vectors.rs` pins it; no
  replay calls it yet.
- **Validity.** A root is valid iff it is strictly after the account root, its
  `epochId` was the account epoch at its position, its signer was active then
  with a supported signing mechanism, and its signature verifies. In an app
  account, removing the registering device retires it (§2.8), since that
  device held its key pair; a device account's removals retire nothing.
- **Never persisted.** A device MUST NOT persist the recovery secret, the
  recovery seed, the commitment seed or the recovery key pairs: they exist in
  memory for one registration or restore and are erased when it ends (a
  device account's secret is stored for sign-in by local-first auth, not
  by E2EE). Removing a device that registered a recovery root, or restored
  with one (with any of its recovery approvals), retires that root (§2.8).
- **Restore.** The device first obtains the recovery key pair: for a
  device account, by restoring the account secret (passkey or recovery
  phrase) and deriving; for an external account, by signing in with the
  application and restoring the recovery secret from its passkey (or phrase).
  The new device must have a request and not be
  removed. If it is
  already active with the same key, nothing is written. Otherwise it obtains
  the current key from a recovery delivery for the current epoch (each tried in
  turn), then runs §2.5 with itself as both approver and requester. The public
  approval uses policy `"jazz.e2ee.recovery-device-approval.v1"`, column
  `"recovery-signature:" ‖ rootId`, carries `recoveryRootId`, requires
  `signerId = deviceId`, and is signed by both the device and the recovery
  signing key over the same bytes. Replay accepts it if the root is valid,
  strictly earlier, and not retired at or before the approval. Private key
  authentication applies the same retirement check before letting a recovery
  approval found key lineage.
  Recovery skips a candidate of an unregistered mechanism or version and
  reports `account-key-envelope` if it skipped such a candidate and none
  yields an authenticated key.
- **List active.** Valid, unretired roots, ordered by position then ID, each
  with `registeredByDeviceId = signerId`. No registration time is recorded.
- **Retire.** An account rotation with action `retire-recovery-root` (§2.8).
  Retirement is permanent: rows are immutable, a retired root receives no
  further deliveries and approvals using it at or after its retirement are
  ignored.
- **Retiring a derived root.** Because the derivation is fixed, a retired
  derived root can never be registered again from the same secret in the
  same generation.
  - **External accounts:** to replace a leaked or lost recovery secret, the
    app creates a new secret, registers it and gives the user a new backup.
    The app calls retirement separately. Retirement rotates the account and
    retires the old root. See the [runtime's recovery operations](../../jazz-e2ee-client/src/host/runtime.rs#L759-L798).
  - **Device accounts:** the account secret is the account, and it cannot
    be rotated without becoming a different account. The SDK refuses to retire
    the root derived from that secret (`device-account-root-required`). The secret
    can recover the account after every device is lost unless another client
    retired that root. The standard client derives the protected root ID from
    the account secret. `AccountWriter` trusts raw callers to supply that ID
    and does not verify its derivation. Replay honours valid historical
    retirements of the root. A device signed in with the account secret can
    retire any other root. A linked device without the secret cannot
    distinguish the account's root from another derived (version 8) root.
    It refuses to retire a derived root with
    `device-account-secret-required` and asks the user to sign in with the
    account secret. It can still retire an independently generated root.
    Anyone who holds a leaked account secret can still sign in as the account.
    A lost or stolen device that holds the secret therefore compromises the
    account, including E2EE (§2.8). Recovery stays derived from the account
    secret: there is no separate recovery secret and no device check on
    writes for device accounts.

### 2.10 Sign-out, account change and device linking

- **Sign-out.** When teardown starts, the TypeScript client refuses new
  encryption calls and discards late results from the departing handle. It
  allows up to one second for native encryption shutdown, including pending
  private-store writes, then closes the runtime. Closing disposes its owned
  secrets and approvals. Private records stay on disk (§6.4) so a later
  offline sign-in can reopen.
- **Account change.** An encryption handle bound to one account refuses
  operations for another ("does not match the admitted account").
- **Same-account upgrade.** A stored encryption handle follows an in-place
  upgrade of the same account and encryption configuration. It is invalidated
  by sign-out, by an account or configuration change, and by a reopen after a
  failed logout (the reopened session gets a fresh owner; the old handle stays
  closed). A logout that fails before teardown leaves the current client open.
  Approvals owned by a closed handle cannot be used through that handle.
- **Linking a device to an account.** The session detaches and closes its
  current client before asking the registry to link the device. During the
  transition, `session.db` throws and tells the caller to wait for the
  session's `ready` status. After linking, get the encryption handle from the
  new client.

### 2.11 Account reset

An account whose devices are all lost, with no usable recovery root, cannot
otherwise use encryption again: no device can approve a new one, and
bootstrap (§2.3) refuses an account with history.

**Availability.** Reset exists only for accounts authenticated by the
application's own sign-in (for example WorkOS or Better Auth), and only when
the application opts in with `encryption: { allowAccountReset: true }` in
`schema.ts`. Generation writes `"allowAccountReset": true` in the top-level
`encryption` object of `jazz.app.json` (§1.5; off by default; carried in the
deploy request). A device account has no reset without its secret:
there the account secret is the account, and losing it is losing the
account. The SDK never offers a reset for one; a holder of the secret
restores access by recovery (§2.9) instead, which needs no new generation.
The server enforces both: R5 refuses an identity of generation above 0 from
a device-account session, for an account founded by a device-account identity
(also when it signs in through a linked identity of the application), or
when the deployed configuration does not allow reset. Clients enforce the
device-account part themselves: replay accepts a later generation of a
device account only if the account's device-account key signed its root
(§2.4 step 1), so nobody without the secret can reset it.

The SDK exposes `db.encryption.resetAccount()`. See the
[account reset test](../../../packages/jazz-tools/src/encryption/node-e2e.test.ts#L175).

Stage `account-reset`. Preconditions, read at one cut: the account has a
canonical root of generation `g`; this device has a request whose keys match
it (as for bootstrap: `no-device-request`, `device-keys-mismatch`) and is not
an active device of generation `g` (`reset-device-active`: an active device
can approve new devices, so it never needs a reset). Then insert, exactly as a
bootstrap but with `generation: g + 1` and the reset identity ID (§1.2), an
identity, a public root and the account sealing key record. The contexts are those of §2.3 with `row` the
identity ID. At most one reset per generation is accepted (§0 item 5).

Effects, by replay (§2.4): the new root starts the account's history again.
Devices, approvals, successors and recovery roots of earlier generations are
inactive; a recovery root must be registered again: from the same recovery
secret, the root derived for the new generation (§2.9). Records the account
signed before the reset stay valid (state as of a position, §2.4).

**A reset account gets keys again from members.** Its new generation holds
no account key of the old one, so it opens nothing sealed to its old account
(§2.12). Holders see a member with no envelope for its current generation
and deliver to its new sealing key (§3.4). There is no approval: its member
rows decide, as for every member (§8). Members see the reset: each member's
runtime reads the public roots (R10) of the space's members and, for a
member whose current generation is above 0, emits an `account-reset`
encryption event `{account, space, generation}` once per space, account and
generation within the runtime’s event history (the last 10,000 distinct event identities,
oldest evicted first). Re-enrolment starts a fresh history. The event appears
next to the unreadable-row reports (§4.3), so the application
can show "<account>'s encryption was reset". An account that reset before
it joined the space is shown the same way. Member devices watch the public
roots of the space's members (§3.8), so a reset is seen, and redelivered
to, even when no space table changes.

### 2.12 Account sealing keys

Space keys are sealed to accounts, not devices (§3). For an account epoch
key `K` and a sealing mechanism `m`, the account's **sealing key pair** is
HPKE `DeriveKeyPair` of the input keying material
`BLAKE2b-256(key = K, input = UTF8("jazz.e2ee.account-kem-key.v1") ‖ 0x00 ‖
H(m))`, where `H(m)` is the common envelope header of `m` (its ID and
version, no payload); binding the mechanism means one epoch key never gives
two mechanisms the same input keying material. Every device holding `K`
derives it, and nothing private is stored. This is the existing key-sealing
mechanism (`seal`, §0) with the account's key as recipient.

The public half is published in `__e2ee_account_keys` `{accountId, epochId,
signerId, mechanism, version, publicKey, signature}`, signed by the device
`signerId` over `ctx{application: D, policy: "jazz.e2ee.account-key.v1",
scope: "account", identifier: account, table: "__e2ee_account_keys", row: id,
column: signerId, epoch: epochId} ‖ frame[env(mechanism, publicKey)]`. It is
written in the transaction that creates the epoch (bootstrap §2.3, rotation
§2.8, reset §2.11), and, for a selected mechanism with no record for the
current epoch (mechanism migration, §0), by any active device holding `K`.

A record is **valid** iff its signature verifies under its signer's
published signing key (accepted before the record's position, §2.4) and it
is one of two kinds:

- **Co-published.** The record is accepted at the same position as the
  accepted creation of its epoch, and its signer is that creation's
  authorised signer: for a root (bootstrap §2.3 or reset §2.11), the
  canonical root of its generation, whose `deviceId` must be the signer; for
  an account successor (§2.8), the accepted successor whose `epochId` is the
  record's, whose `signerId` must be the signer. The signer is authorised by
  the creation itself: the root admits its device, and a successor's signer
  was active before the successor (§2.4 step 3). The
  [successor replay check](../../jazz-e2ee/src/protocol/account/replay.rs#L581-L593)
  rejects a signer that tries to remove itself (§2.8). A record at that position
  naming any other signer, whether a device active in the predecessor epoch,
  a device the new membership admits, or a device of no standing, is not
  valid, and no later approval makes it valid.
- **Later publication.** The record is accepted strictly after its epoch's
  creation, its epoch is the account's current epoch as of its position, and
  its signer was active with that epoch at its position (§2.4, strictly
  before). This is the case of a mechanism migration (§0).

A record for an epoch that is not in the account's chain, or accepted before
its epoch's creation, is not valid. Nor is a correctly signed record whose
`publicKey` its mechanism can never seal to: the wrong length for the
mechanism (32 bytes for `jazz.wrap.hpke-x25519`), or a point the mechanism
refuses (an X25519 small-order point, whose shared secret is all zero).
Sealing to it would fail every delivery to the account, so one member's bad
key would stop every delivery and rotation of its spaces. A record of a
mechanism this client does not have cannot be checked and stays valid; a
sender only selects a record of the mechanism it seals with. A sender seals to the first valid record (position, then ID) of
the account's current epoch and the selected mechanism; with none, sealing
fails with "recipient unsupported" and the sender waits. A record that does
not derive from `K` is reported as `conflicting-account-key` (§7); this does
not stop the device acquiring its account key. Only an active device of the
account can sign a valid record; a row
the server writes without that is not valid and is ignored. Senders cannot
check derivation, so until the record is replaced they may seal to it. The
account's devices know which of their records do not derive, so a delivery
sealed to one is reported against that record and its signing device
(`conflicting-account-key`), never as `invalid-delivery` against the
sender (§3.4). The remedy is to remove
the device that signed it: the removal starts a new account epoch, whose
co-published record is correct. A record whose signer has no signing key
published before it is not valid. A record whose signer's signing mechanism
this client does not support is skipped and reported
(`unsupported-account-key`); it never fails the account's replay.

Required behavioural tests, each a separate case: a record co-published by
a bootstrap, by a reset and by a rotation is valid; a record at a creation's
position signed by another device (one active in the predecessor epoch, one
admitted by the new membership, and one with no standing) is not; a later
publication by an active device is valid, and one by a device that was not
active, or for an epoch that is no longer current, is not; a valid later
record that does not derive from the account key is reported and ignored,
the account's devices still acquire the account key, and after the signing
device is removed the new epoch's record is used; a record signed with an
unsupported signing mechanism is skipped and reported, and the account's
replay succeeds.

Fixture: `K` = bytes `00`–`1f` and `m` = `jazz.wrap.hpke-x25519` v1
(`H(m)` = `4a45324501156a617a7a2e777261702e68706b652d78323535313900000001`)
give input keying material
`ac4df8236cf35730587626b161094aafe5fc81447b7b051142e49322fbdb0aea` and
public key `49dcff86a89b83bdde5eda452d647296878278a9fe29f2df2e93b1ad3b014773`.

**Account changes and space keys.** An envelope sealed to an account names
the account epoch whose sealing key it used: the one current when it was
sealed. Every device of the account holding a later epoch key of the same
generation reaches that epoch's key through the successors' `history` (§2.7)
and opens the envelope. A device removed by an account rotation (§2.8) keeps
the account keys it held, so it can still open what was sealed to those
epochs and nothing sealed afterwards. A reset starts a new chain, and the new
generation opens nothing sealed to the old one (§2.11).

### 2.13 Post-quantum keys

E2EE does not protect against an actively compromised server; this section
protects what a recording of today's traffic would reveal to a future
quantum computer. Each device and recovery root publishes two post-quantum
keys beside its classical ones: an X-Wing sealing key
(`jazz.wrap.hpke-xwing` v1, 1216 bytes) and an ML-DSA-65 + Ed25519 composite
signing key (`jazz.sign.mldsa65-ed25519` v1, 1984 bytes), both in
`E2EE_CRYPTO_FORMAT.md`. A device's own Ed25519 signature authenticates its
post-quantum keys.

**Derivation.** Nothing new is stored. A subject seed `s` is
`BLAKE2b-256(key = Ed25519 seed, input =
UTF8("jazz.e2ee.device-pq-seed.v1") ‖ 0x00)` for a device (the first 32
bytes of its `jazz.sodium.sign` v1 secret key; a device of another signing
mechanism has no post-quantum keys), and `BLAKE2b-256(key = recovery seed,
input = UTF8("jazz.e2ee.recovery-pq-seed.v1") ‖ 0x00)` for a recovery root
(the `seed` of §2.9). The X-Wing key pair is the mechanism's `DeriveKeyPair`
of `BLAKE2b-256(key = s, input = UTF8("jazz.e2ee.pq-sealing-key.v1") ‖
0x00)`; the composite key pair is derived from the seed `BLAKE2b-256(key = s,
input = UTF8("jazz.e2ee.pq-signing-key.v1") ‖ 0x00)`. Fixture:
`fixtures/e2ee-post-quantum-keys-v1.txt`.

**Published keys.** A key is a `__e2ee_commitments` row (§1.2) `{subjectKind,
subjectId, mechanism, version, commitment: public key, signature}`, one per
mechanism, signed with the subject's classical signing key over the bytes of
§2.9 "Commitment", whose `epoch` is the account's generation as of the row
(0 before the account has a root). A row is **valid** iff its account
matches, its mechanism is one of the two above with that exact key length,
its subject is a device whose key row was accepted before it or with it (in
the same transaction) or a valid recovery root registered before it or with
it, and its signature verifies under that
subject's classical key. The first valid row per (subject, mechanism), by
position then ID, **counts**; a later row with another key is ignored. A
subject has **published** when both of its keys count. The rows are signed
classically under every stage, so the stage rules below do not apply to
them; but under `refuse`, a row accepted at or after the cut does not count
for a subject whose classical keys were accepted before the cut.

**Stage.** The app's `encryption.classicalKeys` setting says how far
classical keys are still trusted: `accept`, `unpublished-only` or `refuse`
(see "Default stage" below). When a stricter stage begins, the core stores the newest
position it had accepted then (its **cut**), and sends the stage and cuts to
clients in the sync message `encryption-stage-v1` (`8_sync_protocol.md`);
the stage's rules hold for records accepted after the cut, and "from the
cut" below means that. A client keeps the last stage its core sent, with its
closed stages (below), in its local store and uses it until it hears again.
A client of a core that predates the stage uses `accept`, and so does one
behind a relay whose upstream was welcomed without the stage (the relay
tells `accept`); a client that has
no stored stage and cannot yet tell whether its core sends one writes no
account records or space key records until it can. A stage it cannot read is `refuse`
with cuts at infinity (nothing new is classical, no verdict on a record
changes). Records accepted at or before a cut keep the rules they were
written under.

- **Setting it.** The backend sets the stage through the core's
  `encryption-settings` command. Without `allowLowering` the command only
  raises the stored stage (`accept` < `unpublished-only` < `refuse`, a
  stored stage the core cannot read counting as strictest) and answers the
  stage in force; with it, it stores the stage given. A stage stored
  either way records and keeps its cuts as this section describes.
- **Lowering.** Storing a looser stage closes the stage in force: the core
  keeps it, with its cuts, as an **earlier** stage covering records accepted
  up to `through`, the newest position it had accepted when lowered.
  Records in that span keep the earlier stage's rules; records after it
  follow the looser one. Each lowering closes its own span, and the core
  sends the earlier stages with the current one. Lowering never re-judges
  history.
- **Default stage.** With no stage stored, an app's stage is decided as
  the device-account stage is: when its first user arrives. A core opened
  by its backend with a configured stage stores that one when it opens.
  Otherwise, a core that opens on a store whose E2EE tables already hold a
  row stores `accept` with no cuts, so an existing app upgrades without
  refusing anyone, unless the store holds the provisional marker (below),
  in which case it stores `refuse` with both cuts at its accepted position. Otherwise the stage is **provisional**: nothing is
  stored, the core tells `accept` with no cuts, and clients that cannot
  read the stage are still served. A backend's setting sent while
  provisional is stored and wins, `accept` included. On the tick that
  accepts the app's first E2EE row (its first user's account), the core
  stores `refuse` with both cuts at its accepted position after that tick.
  Rows accepted while provisional, the first account among them, keep the
  `accept` rules they were written under. A preview, a CLI deploy, a
  restart, or a deployment that brings the E2EE tables locks nothing in.
  While provisional, the core stores a **provisional marker**
  (`encryption.provisional`) before any tick that could accept an E2EE
  row, so a lock lost to a stop or a failed write between that tick and
  the lock is made when the core reopens; the marker is never removed, and
  a stored stage wins over it. The lock is made once; from then on the backend moves the stage under
  the rules above, and lowering keeps the earlier stages as above. An app
  without the system tables gets no stage stored, and serves as `accept`.
- **Older clients.** Under `unpublished-only` and `refuse`, the core
  refuses sync from a client whose link did not negotiate the stage
  (`FEATURE_ENCRYPTION_STAGE`, `8_sync_protocol.md`), with the update
  refusal `post_quantum_required`, and ends such a session already open
  when the stage tightens. That client would know neither the stage's rules
  nor the `rotate-keys` action below, so it would keep sealing to an
  account key that a later-removed device holds. Under `accept` it is
  served, unless a stricter stage was ever stored: loosening to `accept`
  keeps the cuts and the refusal, since accounts may hold records written
  under the stricter stage.
- **Signatures.** Wherever a record's signature is checked against a
  device's or recovery root's signing key (§2.4–§2.12, §3), a composite
  signature is accepted under that subject's composite key counted before
  the record. A classical signature is accepted under `accept`; under
  `unpublished-only`, from its cut, only from a signer whose composite key
  did not count before the record; under `refuse`, from its cut, never.
  Writers sign with their composite key only when the stage is not `accept`
  and that key counts, so that older clients verify them under `accept`.
- **Sealing.** A writer seals a new account key (an approval §2.5, a
  rotation §2.8, a recovery delivery §2.9, a reset §2.11) to the
  recipient's counted X-Wing key, else, except under `refuse`, to its
  classical key. A space key (§3.4, §3.5) is sealed to the recipient
  account's first valid X-Wing sealing key record of its current epoch,
  else, except under `refuse`, to its classical record. Under `refuse` a
  recipient with no X-Wing key is refused (`unsupported-recipient`). An
  epoch's own sealing key record (§2.12) is X-Wing when every device
  delivery of its creation was X-Wing, else classical. Under `accept`, a
  rotation (§2.8) whose record is X-Wing also publishes a classical record
  of the same epoch, signed by the same device in the same transaction, so
  that members on older releases, which seal only to classical records,
  follow the rotation; current writers select the X-Wing record. A root's
  (§2.3, §2.11) is X-Wing only under `refuse`, so that members on older
  releases can seal to a new account; the upgrade below follows it.
- **Frozen subjects.** Under `refuse`, a device or recovery root whose
  classical keys were accepted before the cut and that has not published is
  **frozen**: its key rows can no longer count, nothing new is sealed to it,
  and a rotation at or after the cut leaves it out of the members whose
  deliveries are checked (§2.4 step 3: membership is the active devices,
  minus the target, minus the frozen devices). An account can therefore
  still remove a stolen upgraded device while it has frozen devices; they
  simply get nothing. A frozen device is not a member, so it cannot be the
  target of a removal (`target-not-active`); the upgrade rotation below,
  written by another device, leaves it out of the new epoch, after which
  it reads as no longer active, deletes its keys and requests again as a
  new device. A recovery root that never published cannot approve
  under `refuse` (`post-quantum-key-required`).

**Upgrade.** A new device publishes its keys in its request's transaction.
A device that requested before this version publishes its missing keys in a
transaction of its own at its next account read. Under `accept`, the
account's next ordinary rotation (a device removal or a recovery root's
retirement, §2.8) seals its deliveries to each member's X-Wing key where it
counts; its epoch's sealing key is X-Wing only when every delivery was, and
then it also has a classical record (above), so the account is never
X-Wing only under `accept`.
Under `unpublished-only` once every active device has published, and under
`refuse` at once, when the current epoch's key was reachable under a
classical key (it has no X-Wing sealing key record, or one of its approvals
reached a device that had no X-Wing key yet), an active device writes a
successor with `action: "rotate-keys"`: no target, target ID empty, no
retired roots, otherwise a rotation as in §2.8. Its key reaches every member
under X-Wing, and its epoch's sealing key record is X-Wing only, so new space
key versions are sealed to X-Wing from then on. No `rotate-keys` successor
is written under `accept`: older releases do not know the action and would
stop following the account's chain. A client writes it only when its core
sent the stage: an older core's derived policy refuses the action (R8);
derived policies are rebuilt at every deploy, so the app's next deploy
admits it. And only on an app on system policies version 2 or later, whose
R8 admits the action: on version 1 the client writes no successor and
reports once per run that the app must move to version 2
(`post-quantum-rotation-needs-system-policies`, with the app's version and
the one required). The account keeps its classical key until the app moves
and a client runs again; its devices still publish their keys, and accounts
founded under `refuse` start with an X-Wing key and need no rotation. Under
`refuse` a frozen device stays in such an account's epoch, and members
seal no new space key version to a classical account key, so an operator
moving a version-1 app to a stricter stage should move it to version 2
first.
A recovery root publishes its keys in its registration's transaction (§2.9
"Register", including a device account's start), whose delivery is then
sealed to the root's X-Wing key: under `refuse` a new root has no other way
to get one. A root registered before this version publishes them at its
next registration or after a restore. A frozen root is skipped at a device
account's start and refused (`post-quantum-key-required`) when registered
explicitly. A refused publication is reported
(`post-quantum-keys-refused`) and the account carries on with classical
keys. Recovery roots do not block the rotation: a classical root keeps
getting classical deliveries under `accept` and `unpublished-only` until it
is used or registered again.

Required behavioural tests, each a separate case: the upgrade rotation's
deliveries and sealing key are X-Wing only, it is withheld under
`unpublished-only` while a device has not published, and never written
under `accept`; under `accept` a removal after every device published
publishes an X-Wing and a classical sealing key record, and a reader
allowing only classical mechanisms follows it and selects the classical
one; the core refuses a link without the stage under `unpublished-only`
and `refuse`, serves it under `accept`, and ends one already open when the
stage tightens; with no stage stored, a new encrypting app stays
provisional (serving older clients) until its first E2EE row, locks
`refuse` on that row's tick (also when a later deployment brings the
tables), an app whose tables hold rows at open stores `accept`, the
decision survives a restart, an app without the tables gets none, and a
stage the backend set first wins, `accept` before the first row included; under `refuse` nothing is sealed
to a classical key; an Ed25519 approval by a published signer is refused
from the `unpublished-only` cut and counts before it, and every Ed25519
approval from the `refuse` cut; a composite signature with either half
broken is refused; two frozen devices do not stop removing a stolen
upgraded device, which gets no new key; a reader allowing only classical
mechanisms replays an account carrying key rows; a recovery root that never
published cannot approve under `refuse`; a key row signed by another
device does not count. Fixture: `fixtures/e2ee-post-quantum-keys-v1.txt`
also pins a `rotate-keys` successor's signed bytes.

**Known limits.**

- This protects against harvest-now-decrypt-later: a recording of traffic,
  or of a server's stored data, decrypted later. It does not protect
  against a compromised core, since clients follow the stage and cuts the
  core sends, including a lowered stage, without asking. Every
  post-quantum key is authenticated only by its subject's Ed25519
  signature, so an attacker who can forge Ed25519 when the key is
  published can substitute their own. A core that withholds the stage
  makes its clients read `accept`.
- Keys and content delivered before the account's epoch has an X-Wing
  sealing key record stay as strong as X25519, whether or not the
  recipient device had published. A space's current key version stays so
  until the space rotates (an app can rotate it, §3.5); a rotation before
  the members' accounts have X-Wing records still seals to their classical
  records.
- Under `accept`, an account's epoch is X-Wing only if every delivery of
  its rotation was, and it keeps a classical record that members on older
  releases seal space keys to.
- Under `accept` and `unpublished-only`, a recovery root that has not
  published gets account keys under its classical key.
- Older releases cannot open X-Wing deliveries. Under `unpublished-only`
  and `refuse` their apps are refused sync and must update.
- Under `refuse`, a device that had not published by the cut is frozen: a
  key row it writes later never counts, and it gets no new keys. It cannot
  be removed; the next upgrade rotation leaves it out, and it then enrols
  again as a new device. Until then, with space keys it already holds, it
  can still read and write rows (content cells carry no device signature),
  but not create or rotate spaces or write other records that need its
  signature.
- Apps with explicit mechanism allow-lists must list both mechanisms.

## 3. Spaces

### 3.1 Records

Let `D = Dₐ(creatorAccountId)` of the space's root, `rootId` the root's row
ID, and `X(column, recipient, epoch) = ctx{application: D, policy:
"jazz.e2ee.space.v1", scope: scopeId, identifier, table: "__e2ee_spaces",
row: rootId, column, epoch, recipient}` (all four coordinates must be UUIDs).
`A(account, accountEpoch)` is that account's sealing public key for that
epoch (§2.12). `K'` is the new version's key, `Kₕ` the key of the
successor's `historyEpochId` (its predecessor's key, except in a recovery
rotation, §3.5), and in a delivery `K` is the key of `keyEpochId`.

| Record    | Signed bytes                                                                                                                                                                            | Key material                                                                                                                                                                                                                                                                                                               |
| --------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Root      | `frame[X(json(["root", creatorAccountId, deviceId, accountEpochId]), "", epochId), env(mechanism, verification), accountEnvelope]`                                                      | `verification = wrap(K₀, X("verification", "", epochId), Z32)`; `accountEnvelope = seal(A(creatorAccountId, accountEpochId), X("account-envelope", json([creatorAccountId, accountEpochId]), epochId), K₀)`                                                                                                                |
| Successor | `X(json(["successor", id, "signature"]), json([authorAccountId, authorDeviceId, authorEpochId]), epochId) ‖ frame[predecessor, historyEpochId, verification, history, accountEnvelope]` | `verification = wrap(K', X("verification", "", epochId), Z32)`; `history = wrap(K', X(json(["successor", id, "history"]), historyEpochId, epochId), Kₕ)`; `accountEnvelope = seal(A(authorAccountId, authorEpochId), X(json(["successor", id, "account-envelope"]), json([authorAccountId, authorEpochId]), epochId), K')` |
| Delivery  | Unsigned; random ID                                                                                                                                                                     | `envelope = seal(A(recipientAccountId, recipientAccountEpochId), X(json(["delivery", id, senderAccountId]), json([recipientAccountId, recipientAccountEpochId]), keyEpochId), K)`                                                                                                                                          |

In the root, `env(mechanism, verification)` is applied literally: the root's
`mechanism` and `version` columns name the key wrapping mechanism of the
marker, and the signed field is the common envelope of that mechanism whose
payload is the whole `verification` column, which is itself already that
mechanism's envelope (`JE2E 01 ‖ len ‖ id ‖ u32be(version) ‖ verification`).

The successor's `historyEpochId` is signed and bound into the `history`
context (as its recipient field), so the version a `history` wrap opens
cannot be substituted.
Deliveries are unsigned: the server authenticates their
sender (`$createdBy`, R2), and a delivered key is accepted only after it
authenticates against its version's marker and the chain (§3.3), which the
signed root and successors carry.

### 3.2 Creation

A space exists once a valid root of its address is accepted. Only an
updater creates one (R15: read and update permission on the space row). The
creator generates the root epoch and `K₀`, and writes the root with
`accountEnvelope`, its own account's copy. The other members receive `K₀`
by delivery (§3.4).

**When a space is created.** Inserting a space row creates nothing. The first
encrypted write that needs the space makes its root. The runtime commits the
root **alone**, ahead of the write, and the write waits until the root is
settled (§5.4), so a root that is refused or lost takes no row with it. If the
write's own transaction creates the space row, the root is staged in that
transaction instead, unless the look below shows the account as a member there ([core hooks](E2EE_CORE_HOOKS.md) H2): the authority would refuse a root that
comes before the row, and nobody else can have made a key for a space that
did not exist. Online, the runtime first reads the address's roots to check
for an existing valid root.

**Creation is optimistic.** A Jazz replica evaluates no write policy, and
the runtime does not try to predict the authority's decision: it stages a
root whenever it needs a space that has none, online or offline, and the
authority decides (R15). Before a root is staged, the runtime prepares it:
online it reads the address's roots, and it generates `K₀`, writes the root
and stores `K₀` as an `unpublished` held key (§5.4). It then commits the
prepared root, or the write stages it. Inside a transaction callback the staging call awaits
this like an acquisition (§5.6). If a root was missed (offline, or not yet
synced), the new one is a lost creation (below). A member that may not
update the space row cannot create it.

**Outcomes of a creation attempt.** The runtime tells four outcomes apart:

- **Creation refused**: the authority refused the root row itself (R15).
  The SDK reports a publication error of stage `create` with code
  `space-create-refused`, naming the space, and the device stops
  automatic attempts for the space (below).
- **Transaction failed otherwise**: the transaction that carried the root
  failed definitively for another reason: another of its rows was refused,
  it conflicted, or a refusal does not name the root. The transaction's own
  error is reported, and automatic attempts continue: the failure says
  nothing about this device's right to create. The next write that needs
  the space prepares a fresh root.
- **Cancelled before submission**: nothing reached the authority. Only the
  cancellation is reported, and automatic attempts continue.
- **Unknown**: the outcome is reconciled by the transaction's durable
  identity (§5.4, §5.6), never by staging another root. While it is pending
  or unknown, this device stages no second root for the space.

Whatever the outcome, a key whose root did not become the space's root
follows §5.4 and is repaired as below.

**A root that cannot be checked yet.** Whether a root is valid may need more
of its creator's account history than this device can verify: rows of it
contradict each other, or have not arrived. If a read of the address shows no
valid root, but one like that whose creator is a member, that root may be the
space's. The device then sends up neither a root of its own nor a write under
one, and tells the app `unchecked-space-key` `{space, account}` for each such
creator. It looks again in the background pass (§3.4), on each reconnect and
after a restart. The wait ends when the root can be checked, when a valid root
counts, or when the creator is no longer a member. A root proven invalid,
or of an account that is no member, makes nobody wait. The device's other
spaces are not affected.

A valid root accepted after such a root does not count at once: the two may
have crossed. It counts once the authority shows a delivery of its key to
another account, or a successor: its maker then took it for the space's. Until
then every device treats the space as one without a valid root. The device that
made the valid root sends nobody its key and holds back the writes under it,
and tells the app the same. So a member whose account contradicts itself can
hold up what the other members newly write in a space without a settled key,
until the account is in order or no longer a member.

An earlier version may have stored rows under such a valid root all the same.
Any device of its maker's account opens them: a device that was sent the
root's key keeps it in memory to open cells with (§4.2), and for nothing else.
It seals no write under it, does not take the root for the space's, and what
it writes waits as above. The case is that of a space with two members, whose
other member cannot be checked: with a third one, the key was sent to that
one, and the root counts. After a restart the device opens the rows once it
has read the space again.

If the other member's account is in order again, its root is the space's. A
device that took the later root for the space's with an earlier version then
refuses the first one as a fork (§3.3), so it and the devices that use the
first root do not open each other's rows. If another device of the later
root's maker edited an older row meanwhile and the edit waited, the edited
columns are sealed under the first root and the others stay under the later
one: only a device that holds both keys opens the row, so it disappears for
that first device, and the other member still does not open it.

**A root in use that cannot be checked any more.** Whether a root that cannot
be checked holds writes back depends on one thing: whether this device took it,
or another, for the space's before (it has a record of the space's chain, §3.3,
that begins with a root the authority still shows).

- **It did:** the root stays in use. Writes under its newest key that the
  device holds go up, though nobody can tell which members hold it (§5.4). The
  device tells the app `unchecked-space-key` for the root's creator while that
  is a member. No rotation can follow such a root: one that is due, as after
  the creator's removal, is tried before the write as always (§3.5) and fails,
  the app is told `rotation-failed`, and the write goes up under the old key.
- **It did not:** the root, and any valid one accepted after it that does not
  count yet, hold the writes back, as above.

Two limits follow. A member added while the root cannot be checked does not get
its key until it can be. If the root's creator is removed first, that member's
own root is valid for it and its writes go up under that one, while the devices
with a record go on under the first root: the two sides do not open each other's
new rows, and `chain-fork` is not reported. And a device that holds the root's
key but lost its record (the save is best effort) counts as one that did not
take the root. A new row it stored under that key (§5.4) then waits also after
the creator's removal, unless a valid root arrives, until the app discards it.

**After a refusal.** Once a creation is refused, the runtime's automatic
path (the first encrypted write) stages no root for that space on this device while the
client runs. Writes to the space wait on this device until a valid root
exists (§5.4), and reads report it `space-pending` (§4.3). The runtime tells
the app once, with `writes-wait-for-space-key` `{space}`. The client keeps the
refusal in memory, so the first encrypted write after a restart may try
again. Only someone who may update the space row can create the space.
A member who may not update the row reports
the space `space-pending` until then. A session that is not a member is
refused (R15) and reports `space-create-refused`; it would get no key
anyway, and its writes fail (§5.4). Rotation follows the
same rule (§3.5).

Required tests include a creation refusal followed by a write that waits
without staging a root. After a restart, the client
makes at most one automatic attempt per space before automatic attempts stop again; a transaction that fails because
another of its rows is refused, and a cancellation before submission, do
not stop automatic attempts. An encrypted write while an earlier creation's
outcome is unknown stages no second root.

**Several roots.** The server does not limit roots per address (R15).
Concurrent creators, offline creators, and a creator whose root clients
reject (for example one written by a device that was removed before the
root was accepted) can all produce roots. Replay accepts a root iff its
creator had an account root strictly before it, its device was active with
account epoch `accountEpochId` at its position (§2.4), and its signature
verifies. The space's root is the **first valid root** of its address
(position, then ID); every other root is ignored. Root validity depends
only on account state as of the root's position, so every client picks the
same root, and an invalid first root never blocks a valid later one. A root
that is not the space's root is a **lost creation**.

**Refused and lost creations.** A creation whose root does not become the
space's root (refused, failed, cancelled before possible submission, or
accepted but lost) leaves this device with a key no one else will use. The
transaction that carried a root that was not accepted wrote nothing. Other
transactions encrypted under its key wait on this device and are sealed again
(§5.4). Clients before that rule sent them, and Jazz may have accepted them;
their cells name an epoch that is
not in the space's chain, so every other member reports them
`invalid-ciphertext`. The device keeps the key for good, marked `refused`
(§6.2): no write goes up under it, and it always opens the cells this
device wrote under it. It repairs its own accepted rows:

- if its account is a member, the runtime obtains the space's real key (by
  delivery, §3.4, once a valid root exists), then repairs the rows it wrote
  under the losing key (below);
- if it is not a member, or the session can no longer read the space row,
  those rows stay unreadable to everyone else.

The runtime tells the app each accepted row it holds with a cell under such a key,
`row-unreadable-to-others` `{table, id, columns, space, repair}`: `repair` is
`waiting-for-key` while the device holds no real key of the space, `refused`
once the authority refused the row's repair, and `repaired` once it is
rewritten and accepted. The first two are told once per row while the client
runs, and again after a restart if they still hold, whether or not the space
is watched; `repaired` is told of every repaired row, also one this run told
nothing of, since the app may keep what an earlier run was told. The report
says what the device knows, no more: a rewrite the client sent before it went
offline is told `repaired` once it sees the acceptance, and not at all if the
app was closed in between; a row deleted before
its repair is told nothing more; a removed member is told `waiting-for-key`,
though no key comes unless it is added again; and past 10,000 rows of a table
the rest are not told, and those told may be told again. While the device
waits for the key, each retry of the background pass (at most 32 seconds
apart) reads the space's encrypted rows from the local store, a cost
proportional to them. A refusal of the root is enough to start it: the runtime
settles the creation in the background pass (§3.4) or the space's next sync,
without waiting for another write.

**Repair** is an online background task of the runtime. It finds the space's
rows with a cell naming the losing epoch (it reads the space's rows, a cost
proportional to the space), and rewrites them in serializable transactions of
bounded size (default 100 rows). Each transaction reads every row it repairs,
including the row's space coordinate and the exact cells it rewrites; it
decrypts the cells that still name the losing epoch, and only those, and
writes the same plaintext re-encrypted under the newest held version of the
space's chain (§5.2), with fresh equality tags. Other cells are not written.
Read-set validation (§0 item 5) refuses the transaction if any row it read
changed after its cut, so a concurrent edit or delete is never overwritten:
the runtime re-reads and repairs only the cells that still name the losing
epoch. A cell a later write replaced is left as it is. Repair never replays an
application callback or source; its transactions are runtime publications,
retried internally after a conflict (§7). It needs Jazz update permission on
the rows: a row whose repair is refused is skipped and stays unreadable to
others, and does not keep the repair from the space's other rows and tables. A
refused transaction does not say which of its rows the authority refused: the
runtime halves it and tries the halves, down to single rows, so finding one
refused row among 100 takes about 14 transactions and a table whose n rows are
all refused about 2n. A pass that holds other work back (a sync of the watched
spaces, a reconnect) goes on with at most 64 refused batches of a table and
leaves the rest to the background pass (§3.4), which stops for other work.
That pass takes the table with the fewest batches left first, and goes to the
next after 64 refused ones: a table with many refused rows does not hold the
others up. Its 15 s bound cuts a long repair into several steps; that is no
failed delivery, and the app is told none. Repair does not run offline. One
that begins while a rewrite sent earlier has no answer yet waits for it.

What the app writes to a row while a repair of it waits for its answer is
kept if the repair is refused (ch. 4 §4.6). The refusal of a repair is not a
refusal of the app's: it reaches neither the host's rejection listener nor
the upload status. The app is told of the rows, as above.

**When repair runs.** A pass runs at the natural moments of the delivery
pass (§3.4: start, reconnect, the app's call, a watched space's change), once
the real key is held, and on the app's call for one space or for every space
with a refused key. It finds the rows in the device's replica, which includes
its own committed writes not yet accepted, so those are repaired like any
other row once the authority has accepted them (a read at one cut has no
position for a row it has not accepted: the pass waits and tries again). Since
the key is never deleted, nothing has to decide when repair is finished: a
write still open or of unknown outcome is repaired by a later pass.

The rewrite is an ordinary update of the cell's plaintext, sealed by the write
path under the newest key of the chain's root (§5.2) with a fresh equality
token: the cells that open under a refused creation's key are the ones the
batch's own read reports, so a cell a concurrent writer has replaced is not
among them. A streamed value under the losing key is rewritten as an ordinary
cell, in memory: repairing a value of n bytes takes at least n bytes of memory,
unlike the bounded memory of a streamed write (§5.5).

Since the rewrite is an ordinary update, Jazz permissions decide it like any
other: a creator that may not update the rows it wrote has the repair refused
by the authority (`authorization-denied`), and those rows stay unreadable to
the other members; the application's own rules decide whether that can happen.
The natural moments then leave that table of the space alone. They try it
again once when the connection comes back under another context (the digest
its `Welcome` names: identity, permissions bundle and claims) that it was not
refused under, so an app that stays open repairs its rows once new permissions
allow it. The runtime hands such a space to the background pass (§3.4),
whether or not the space is watched, once the `Welcome` arrived. An attempt
counts as refused only once every row was tried: one cut short (the connection
drops, an error, the step stops for other work or at its bound, the key is
checked first, a row is not accepted yet) stays due, under the same context
too, with the pass's back-off. Under the same context it goes on where it was:
without the rows already refused, and with the halves of the batches already
refused. That is kept in memory: after a restart the rows are tried again. A
reconnect with no repair to go on with or try again adds no work. Claims that
differ in every token (a session ID, the minutes since login) make every
connection another context: after 8 refusals in a run, the next try under a
new context waits until 10 minutes after the last refusal, so such claims
neither keep asking nor use the tries up. A tab behind a relay sees the
relay's context, not the authority's, and tries again when it is reloaded. An
explicit call always attempts.

The context names the permissions, not the rows they read: when a rule depends
on a row (a role in a table) and only that row changes, the repair is tried
again after a restart, on an explicit call or under another context. A storage
error, or a conflict that outlasts the retries of §7, ends the call before the
space's remaining tables; they stay due like an attempt cut short.

Required tests: device A wrote row R under the losing key with value `old`;
after the space's root is known, another member writes `new` to R under the
real key; A's repair, which read `old`, conflicts, re-reads and leaves
`new` untouched; a repair interrupted between batches keeps the key and
finishes after a restart; a row whose repair is refused stays unreadable to
others and readable to its author; a handle transaction that sealed a cell
under the losing key commits after a complete pass, and a later pass
repairs the row.

### 3.3 Key chain and acquiring a key

**Chain rule.** From the root's version, the next version is the first
successor of the address, in position order then ID, that names the current
version as `predecessor`, is strictly later than it, has an epoch not used
before, is well formed, whose `historyEpochId` is the predecessor or an
earlier version of the chain, whose author device was active with account
epoch `authorEpochId` at its position (§2.4), and whose signature verifies.
The last version reached is the **current version**. Whether the author
could update the space row is Jazz's decision and is not re-checked. Every
member applies the same rule.

**Acquiring.** The client reads, at one cut, the root, the successors, the
deliveries addressed to its account (R14) and the public account histories
of the authors involved. The candidates for a version `v` are the
`accountEnvelope` of `v`'s root or successor when its own account wrote it,
then deliveries of `v` to its account. Each names an epoch of its account;
the device opens it with that epoch's sealing key, derived from the account
epoch key it reaches through its account's chain (§2.6, §2.7, §2.12). A
candidate naming an epoch it cannot reach (another generation) is skipped,
as is a delivery at or before the root's position. An opened key is accepted
only if `v`'s marker verifies and each `history` unwraps, back to the root, a
key whose marker verifies; every earlier version's key that the history
links reach is thereby obtained too. A successor's `history` opens the key
of its `historyEpochId`; versions strictly between that version and the
successor were skipped by a recovery rotation (§3.5) and get no key from
the chain (precisely: a version is skipped when no history link from the
current version reaches it): a device obtains them only from its own account envelope or a
delivery of that version. A candidate that provably fails to open or
authenticate is skipped; a crypto provider failure fails the operation
(§0). The client tries the current version first and then earlier ones, and
keeps every key it accepts as a held key. When it does not obtain the
current version, it waits for a delivery (§3.4). A candidate sealed with a
mechanism this client does not support is skipped and reported as
unsupported, never as invalid.

**Unresolved history.** A record needing a capability this client lacks
(unsupported signing mechanism or ledger version) leaves the chain
unresolved from there (§7, unsupported capability); the client does not skip
it. A root candidate that needs such a capability, positioned before the
first valid root, leaves the choice of root unresolved too, since the client
cannot tell whether it is the first valid one.

A root row the client cannot decode (junk, or a newer format's) makes the
space incomplete for this client: it creates nothing for it, so such a root
blocks the creation of that space on this client for good, never a competing
root. Rows of the member accounts' histories that cannot be decoded do not
make the space incomplete; they only make that account's history invalid.

**Resuming from a verified prefix.** A device may record how far it
verified a space's chain (§6.2, held-chain records) and, when it next
acquires the space's keys, check only what follows. It reads every root of
the address, the recorded last successor by ID, and, one read per version,
the successors naming the last version read as `predecessor`, in the same
transaction, so a successor another writer adds meanwhile conflicts with
it (§0 item 5); and the public histories of its own account, of the
creators of the roots ordered before the recorded root, and of the authors
of the successors after the recorded ones. The resume needs the recorded
root and last successor read unchanged (row and position), every root
ordered before the root still invalid, the reader routing the signing
mechanisms the record names, the reader judging accounts under the stages
the record names (§2.13: the current stage and the earlier stages, the same
on both), and the record's application domain; the
chain rule then runs from the last recorded version. The result is the
chain a full replay of the same rows gives, except for rows the resume does
not read (§8, "A device checks only what follows the chain it verified").
A device that needs more than 16 predecessor reads, or whose read fails
these checks, replays the chain in full. The last read is the one that
finds nothing after the last version, so a device 15 versions behind
resumes and one 16 or more behind replays. Rotations and delivery passes
always replay in full.

**Forks.** When a device acquiring a space's keys with a record replays
the chain in full, it compares it with the recorded prefix. If the chain has another root, or another
version (row or position) at a depth both have, the device emits a
`chain-fork` encryption event `{space, depth, heldEpochId, shownEpochId}`,
once per space, depth and shown version, and refuses that read: nothing of
it is used, the held keys and the record stay, and its other spaces are
unaffected. Only wiping its E2EE state (§6.4) lets it adopt another chain.
A chain that stops sooner (a read at an earlier cut, a reader that is no
longer a member or cannot resolve a successor) shows less, not another
chain, and is not a fork. A full replay over the recorded root whose read
lacks a recorded successor accepted at or before the read's cut is
different: that read shows every row accepted by then, so the server
withheld it. The device refuses that read as `stale-state` (§7), with
nothing of it used and the held keys and the record kept, as for a fork:
its account stays verified and its other spaces are unaffected. The
check compares positions and a cut that both come from the server's
answer: a read reported at an earlier cut than the recorded version's
position only shows less, as without the check.
A successor that the read shows but that is no longer valid (another
stage, a mechanism this client lacks) still only shows less.
A chain with another root or version is refused however the read was
answered; `chain-fork` is emitted only when the global authority answered
every read that decides the chain (the roots, the successors and the
accounts they name). Otherwise a row those reads leave out may explain the
difference, so the device refuses the read as `stale-state` without an
event: nothing of it is used, the held keys, the record and the verified
account stay, and the next acquisition reads again. The check for a
withheld successor applies only when the authority answered the read of the
successors: another answer may leave rows out, so a successor missing from
it only shows less. The device neither retries nor waits because a read was
not answered by the authority.

### 3.4 Members and deliveries

Keys move by delivery only, and nobody asks for them: every member's
runtime derives the work from tables it can read (R12, R14), automatically;
applications and users never handle deliveries.

- **Who lacks a key.** A member **lacks** version `v` when no accepted
  envelope of `v` (a delivery to it, or the `accountEnvelope` of `v`'s
  root or successor that it wrote) names an account epoch of its current
  generation. A delivery at or before the root's position does not count
  here, as in acquiring (§3.3); for key holders and the needs-rotation mark
  (§3.5) it does, which is the safe direction. Versions concerned are the current version and, after a
  recovery rotation (§3.5), the skipped versions. A device-removal account
  rotation changes nothing here: the account's remaining devices open
  envelopes sealed to earlier epochs of the generation through its history
  (§2.12), and the space is marked as needing rotation instead (§3.5). A
  reset starts a new generation, so a reset member lacks every version
  until someone delivers again (§2.11). A member's current generation comes
  from its public roots, which member devices watch (§3.8).
- **Delivering.** Every device holding keys of a space watches its member
  rows, and the deliveries of the versions concerned (the current
  version, and skipped versions it holds), not those of earlier versions
  (§3.8). For each member that lacks a version it holds, when its **pass**
  runs (below), the device checks, from the chain it has
  authenticated for that address and its space root (§3.3), that `v` is a
  version of **that** space's chain, and takes the key from that space's
  held-key document (§6.2) only. It then reads the member's public account
  history (R10), finds its current account epoch and that epoch's valid
  sealing key (§2.12) (without one it waits, watching the member's
  `__e2ee_account_keys` rows until one appears, §3.8; when the record it
  would select has a key that can never be sealed to, it reports
  `undeliverable-member` `{space, account, reason}` once per space, account
  and reason), and inserts the delivery
  `{scopeId, identifier, keyEpochId, senderAccountId, recipientAccountId,
  recipientAccountEpochId, envelope}`, with a random ID, sealed to that
  key, in a ledger transaction whose read set includes the member's public
  account rows, the member rows and the space's deliveries. Read-set
  validation (§0 item 5) refuses the delivery if the member's account
  rotated or its member rows changed after that cut, so a delivery is never
  sealed to an epoch that a since-removed device still holds, and, since
  deliveries are readable to every member (R14), if another holder's
  delivery landed after the cut (a phantom of the read): the device then
  reads again. **The first holder to commit wins**, with no delay: the loser
  re-reads, finds the member holding the version and stops, so two holders
  racing write one delivery. The authority accepts a delivery only from a
  member to a member (R17). A server that hides a delivery from a holder
  costs a duplicate delivery at most.
- **The pass, and when it runs.** A holder's **pass** over a space finds the
  members that lack a version it holds and delivers it. It covers the spaces
  this device holds the current key of, and every pass reads the space and its
  members' accounts from the authority, so a member the device's store had not
  seen is seen; it compares the members with the deliveries and the members'
  account generations (new members, and reset accounts whose delivery is now
  stale). It runs at natural moments, never on a periodic timer: once per
  session in the background (below); when the app reconnects, once its
  subscriptions have caught up; right after this device changes a space's
  members itself (so whoever adds a member normally delivers at once), and
  that space stays due until a pass over it, at any of these moments, succeeds
  with its root accepted: a pass that ran before the authority accepted the
  root (a member added in the transaction that creates the space) or that
  failed is tried again after 2 s, doubling to 32 s (a pass offline is not
  counted, and waits 2 s), and the sixth in a row hands the space to the
  session's background pass, which retries it with a back-off and never gives
  up; a pass that stopped at its most batches with members still to serve is
  not a failure, and the next runs at once, as long as each such pass finds
  fewer members lacking than the one before; one that finds as many (a server
  or read that keeps showing them) counts as a failed pass, with its wait and
  give-up (a device that does not yet hold the space's key has nothing to
  deliver and drops the space at once: the other holders' passes serve the new
  member); when a watched space changes (§3.8), for the spaces in use; and
  whenever the app calls the public method that runs it, for every space or
  for one. Applications should call it after adding members. A new member of a
  space no holder is looking at gets its key at the next session or reconnect
  of any holder, or when the app runs the pass.
- **Opening the app.** The deliveries and member rows a watch opens with
  are not changes: an open acquires only what arrives or changes after
  them, and a space a read waits for (a report waiting for its key, or a
  read that left rows out) is served before the other spaces. An opening
  that came coalesced with later changes (the reader fell more than its
  backlog limit behind before reading it) is not a baseline: its rows are
  changes. Once per session, from the start, a background pass steps over
  every held space and every space a delivery to the account names, in the
  local store or in the deliveries watch's opening, one space at a time; it
  lists them once that opening was read (a browser tab's comes from its
  worker later, and may hold deliveries made while the app was closed). A
  step acquires the space when one of those deliveries is of a version the
  device does not hold, then runs the pass over it (with the rest of this
  device's last rotation of it), even when that acquisition failed. Reads
  come first: a read that is due, an app read waiting for the server (one
  fetching the keys of rows it left out, or a subscription opening while it
  fetches them), app work, an app call waiting for its turn or a connection
  notice stops a running step and puts it back behind the others, and no
  step starts while a read is due or such an app read is in flight; while
  only such reads hold a step back, the last of them to end asks for the
  turn that resumes it; background work never
  stops background work. Reads never starve the pass, though: once no step
  has ended for 2 s, the next step gets its share and runs ahead of reads
  and app work for up to 2 s (calls and connection notices still stop it),
  so a read can wait up to that long behind it. A step that has run 15 s
  in all, over its runs, has failed; time spent put back does not count.
  A space is done only once its step succeeds: a step that failed offline
  waits for the connection, one that failed online is tried again after
  2 s, doubling to 32 s (told `delivery-failed` once per space and
  reason), and neither holds back the other spaces; a listing of the
  spaces that failed, and an opening of the key watch that failed (every
  pass waits for the watch), are tried again the same way. A pass the
  sync of watched spaces or the reconnect pass ran that failed joins the
  background pass as a step that failed once, and so does a space whose
  rotation's rest gave up (§3.5); a space whose members this client changed
  keeps its own retry first. A background step, a reconnect pass or a pass
  the app called that stopped at its most batches with members still to
  serve keeps (or puts) its space in the background pass, due again at once
  while each such pass finds fewer members lacking than the one before;
  one that finds as many counts as a failed step, with its wait. A sync that fails before it serves anything
  still runs the rest of each rotation whose retry is due, and is itself
  tried again after 2 s, doubling to 32 s. The runtime
  asks its host to wake it at the earliest time any of this work is due,
  or at once when a wait set during a turn has already passed by the end
  of it. The first connection of a session that
  started offline is not a reconnect: the steps waiting for it run. A
  connection that comes back after the session was online is a reconnect,
  and so is the first notice that the app is online when the session
  started before any notice, since its passes may have run without the
  server. So a member whose adder stopped before delivering, one invited
  before signing up, a delivery that reached the store before the watch
  opened and a pass cut short are all served by the next session of any
  holder. (A pass that skipped a space nothing had changed in, and a catch-up
  that widened the watch first, were measured at a saving of under half of a
  pass and are not part of the design.)
- **Receiving.** A member's devices watch deliveries addressed to their
  account and acquire the key (§3.3). While its account lacks a version
  that it needs, a member's device reports the space `key-pending` (§4.3).
- **A delivery that does not open.** A delivery whose envelope provably
  fails to open, or whose opened key fails its own version's marker (§3.3),
  is skipped, and the recipient's devices emit (unless it was sealed to a
  sealing key record of theirs that does not derive, which is reported
  against that record instead, §2.12)
  an `invalid-delivery` encryption event `{space, sender, recipient,
  keyEpochId}`, once per delivery and device. Nothing is written: holders
  cannot see that the envelope failed, so they count the member as holding
  the version and do not deliver again. The member stays `key-pending` until
  an updater rotates (`db.encryption.keys.rotate(space)`, §3.5), which delivers a
  new version to every member. The application decides how the report
  reaches someone who manages members. A device does not report a delivery
  whose opening failed for any other reason: a provider failure (§0), a
  capability it lacks (§3.3, "Unresolved history"), or an account epoch it
  cannot reach (another generation, which it skips). A key that opens and
  passes its own marker but fails a history link further back is not
  reported against the sender: the fault is in the chain, not in the
  delivery. The device instead emits a `broken-history` encryption event
  `{space, keyEpochId, author}` naming the successor whose `history` failed
  and its author. No key at or after that version can be authenticated
  through it, for any member; the remedy is a recovery rotation (§3.5). Once a device holds a version, it opens no further deliveries
  of it, so later bad deliveries of that version are not reported. A member
  is trusted with the key anyway (it could disclose it); the remedy for a member that
  delivers badly is to remove it and rotate (§8).
- **A member this client cannot evaluate.** When a member's account history
  needs a capability this client lacks, the client skips that member,
  delivers to the others, and reports it as unsupported, never as invalid
  (§7): `undeliverable-member` `{space, account, reason}`, once per space,
  account and reason, in a pass, a rotation's own batch and its rest alike. It does not count such a member towards the needs-rotation mark
  (§3.5): clients that can evaluate the member still do, and counting it
  would make an older client rotate on every write. One such member never
  stops deliveries or rotations for the rest of the space. A member whose
  own account history is an intrinsic contradiction (§7; for example a
  root whose device has no keys) is skipped and reported the same way, and
  nothing it signed is accepted; unlike an unsupported member it counts
  towards the needs-rotation mark (§3.5), since no client can tell which of
  its devices can open what it holds. A member whose account rows are
  missing from the read is a caller error (inconsistent evidence), not
  unsupported.
- **Not a member.** A device whose account has no member row for the space
  (its own member rows are readable to it, R12) reports what it cannot
  decrypt `key-unavailable`: nobody will deliver to it.

Required behavioural tests: a new member receives the current version from a
holder; a delivery naming an epoch of another space is never written; a
delivery to an account without a member row is refused (R17); a reset member
receives the current version again; a delivery whose recipient's account
rotates between the holder's read and its commit is refused and redone
against the new epoch; a member that receives a garbage delivery reports
`invalid-delivery` naming the sender, writes nothing, and receives a working
key after the next rotation; a member whose sealing key record is signed
correctly but is 31 bytes, or a small-order point, is skipped and reported
`undeliverable-member`, and the other members' deliveries and a rotation
after a removal still succeed; a sealer that cannot check a recipient's key
in advance and fails to seal to it skips that member the same way, in a
pass and in a rotation's own batch; a delivery that fails with a provider error is
not reported; after a rotation, a member that already has a garbage
delivery of the new version also receives the rotator's delivery; in an
otherwise idle space, a member that resets after it was delivered the
current version receives it again with no other write to a space table; a
member whose account sealing key appears only after a holder's first lookup
found none receives the version with no other write to a space table.

### 3.5 Rotation and removal

**Rotation** is by an updater (R16) whose device is active and holds the
current version (it acquires it first, §3.3). If the server shows no root and
the device has no evidence of one, ordinary rotation by an active member
succeeds with zero deliveries and writes nothing, whether the root is absent
or hidden by the server. Otherwise a device that cannot confirm the key state or
acquire the current key gets `rotation-needs-key`, as does a recovery
rotation by a device that holds no version. A device awaiting approval gets
`no-account`. An account observed to have no member row gets `not-a-member`.
A rotation generates a new epoch and
`K'`, and inserts, in one ledger transaction that read the chain, the
space's member rows, the chosen members' public account rows and its own
account's public rows at its cut, one successor whose `predecessor` and `historyEpochId` are both the
current version, and one delivery of `K'` to each of at most 100 current
members other than itself that have a valid sealing key (§2.12, §3.4). The
100 are chosen first among members that held the previous version (they
are reading the space now), then among the others, each group in random
order. The successor and the first batch (at least one delivery, unless the
rotator is the only member) commit in one transaction. Right after the
rotation is accepted, the rotator's runtime delivers
`K'` to every remaining member in delivery transactions of up to 100
deliveries, whether or not a delivery to it already exists (another
member's delivery may not open). This per-sender delivery is guaranteed
only within the rotator's session: the runtime keeps the remaining members
in memory, retries a failed batch after a wait and stores nothing. A member
of a batch this client cannot evaluate, or whose key cannot be sealed to, is
skipped and reported, never a reason to fail the batch. When its retries run
out, the space joins the session's background pass, whose step over it
resumes the rest from what it reads, as at a restart, retrying with a
back-off and never giving up. Members
it does not reach (without a sealing key, or the rotator went offline or
restarted) receive `K'` from any holder through the
pass (§3.4), the first holder to commit winning. When the rotator's device
starts again, its pass over a held space whose current version's successor
that device signed also delivers `K'`, in the same batches, to every other
member that lacks a delivery of it from the rotator's account, whatever
others sent; it derives them from the ledger. So an unfinished rotation
needs no stored tracking: no state beyond the held keys survives a
restart. Read-set
validation refuses a second successor of the same predecessor, and a
rotation whose members changed meanwhile; the loser re-reads.

Rotation does not re-encrypt existing content: old cells stay under their
versions, which the newest key opens. Every rotation adds a version; reads
use the held key of each cell's version and equality queries compute one
token per held version (§4.5). Until a member obtains the new version, it
writes with the newest one it holds (§5.2). That is allowed, offline and
online, also when its device has already read of the new version. A removed
member may hold the key such a write uses; what keeps the write from them is
that Jazz permissions no longer let them read the space's rows (§8). Once the
device holds the new version, its next writes use it; a streamed value
finishes under the version it began with.

**Needs rotation.** A space **needs rotation** when its current version is
held (§1.1) by an account that is no longer a member, or was sealed to an
account epoch that a later `remove-device` account successor (§2.8)
superseded, so that a removed device can open it. "Later" means anywhere
after that epoch in the account's chain, even with other successors in
between. For an epoch of an earlier generation (the account was reset since),
the removal is looked for in that generation's chain as it stood when the
reset happened; and such an envelope marks the space even without a
removal, since the reset generation's devices (which a reset presumes lost)
can still open it. A rotation answers it by delivering to the account's new
generation. An account whose own history contradicts itself (§3.4, "A
member this client cannot evaluate") also marks it. The mark is derived from tables every member can read (members,
roots, successors, deliveries and the public account successors, R10, R12,
R14); nobody writes it and nobody can forget it.

The mark is conservative evidence from the accepted records' envelope
metadata, not authenticated proof that anyone holds a key: the server checks
no envelope (§1.4) and R17 checks only membership. A current member can
therefore insert a delivery with a junk envelope that names the current
version and an account epoch of another member that a `remove-device`
successor already superseded; the space is then marked although no key was
transferred. This reveals no key to anyone who is not a member; it costs a
rotation, and the member can repeat it for each new version. It is a
member-induced availability and cost limit, like bad deliveries (§3.4, §8).
A member whose own account history contradicts itself (§3.4, "A member
this client cannot evaluate") can do the same without naming anyone else:
a junk delivery to itself names it for the current version, and it marks
the space; again at most one rotation per version.
A rotation clears the mark it answers, since the new version is delivered
to current members' current account epochs only, unless such a record is
written again for the new version.

A member's runtime evaluates the mark when the space's members, the current
version's deliveries or the chain change, and when the public account
history of an account holding the current version changes (a new account
successor, in particular a `remove-device`), even when no space table
changed, at a cost proportional to the members and the current version's
envelopes. Only a device that may act on the mark evaluates it: one that
holds the current version and whose rotation of the space has not been
refused while the client runs (below). Other
devices do not watch the members' account histories for the mark. These are
the subscriptions of [core hooks](E2EE_CORE_HOOKS.md) H6.

Reactions to the mark are bounded: it never triggers a rotation by itself.
A marked space is rotated only on the occasions below, at most once per
mark of the current version, so a forged record causes at most one rotation
per version it names and never an automatic loop.

Required tests: a `remove-device` account successor of a member that holds
the current version, with no change to any space table, marks the space;
so does one separated from the envelope's account epoch by other
successors; a raw delivery with an invalid envelope naming a superseded
account epoch of another member marks the space, and the next encrypted
write by an updater makes exactly one rotation.

**Rotation is lazy and coalesced; never per write.** A space that needs
rotation is rotated:

- before the next encrypted write to it by an updater: the runtime makes
  the rotation in its own transaction and, online, the write waits for its
  outcome within its own deadline and then uses `K'`. If the rotation is
  refused (the writer is not an updater), offline, or not decided within
  the deadline, the write uses the current version. A new row is stored
  before that, under the version held, and its commit waits for the outcome
  (§5.4). A refusal stops automatic rotation of the space on this device
  (below);
- by `db.encryption.keys.rotate(space)`, at once, when the application wants
  the removal effective immediately.

Several removals before the next rotation are covered by one rotation.
Writes by members who are not updaters stay under the current version until
an updater rotates.

**After a refusal.** When the authority refuses a rotation by this device,
the write path does not rotate the space on this device while the client
runs, and the device stops
evaluating the mark for it. Explicit `db.encryption.keys.rotate(space)` and
`db.encryption.keys.recoverRotation(space)` always attempt. As for creation (§3.2), this is
kept only in memory, so a restart allows one more automatic attempt.

Required tests: a member refused a rotation makes no new automatic attempt
after a further removal; an explicit `rotate` after a refusal attempts.

**Recovery rotation.** When no online member holds the current version (for
example the only holder lost its device right after rotating), or a
successor's `history` is broken (`broken-history`, §3.4), an updater
may call `db.encryption.keys.recoverRotation(space)`. It is never part of
routine rotation, and the SDK never calls it on its own: the application
calls it explicitly, typically after asking a person. It writes a successor
whose `predecessor` is the current version (so it extends the chain) and
whose `historyEpochId` is the newest version the rotator holds (for a
broken history, a version before the broken successor), whose key its
`history` wraps, with deliveries to members as for any rotation. The
versions after that one, up to and including the predecessor, are
**skipped**: the chain gives no key for them (§3.3). A device that already
holds a skipped version keeps it, and delivers it to members that lack it
(§3.4), so content under it remains readable to holders and to the members
they reach. Content written under skipped versions that no member holds is
lost: members report its cells `key-pending` indefinitely. A recovery
rotation needs at least one held version; with none, the remedy is a new
space (§8).

**Compaction.** Rotations leave one delivery per member per version.
**Compaction** deletes those that no device needs any more, so that a space's
live deliveries grow with its members, not with members × rotations. It
deletes delivery rows only; roots and successors, the chain, are never
deleted. A client deletes a delivery of version `k` to account `R` only when,
at one cut:

1. **A later version opens `k`.** `R` has an envelope of a later version `j`
   such that every successor from `j` down to `k + 1` is ordinary after its
   predecessor (R19), and the compactor holds the key of each of those
   versions, so it has unwrapped every `history` link from `j` down to `k`
   and verified each marker (§3.3). The envelope is the `accountEnvelope` of
   `j`'s successor when `R` wrote it, or a delivery of `j` to `R` after the
   root's position, and it names an account epoch of `R`'s current
   generation (the test of "who lacks a key", §3.4).
2. **Or `R` is gone:** it has no member row. Condition 1's run must still
   exist and be held up to at least `k + 1`. A client that cannot decode one
   of the space's member rows does not use this clause, since an account
   that seems to have no member row may have one.
3. **`k` is not a skipped version** (§3.3).

So a client keeps:

- every delivery of the **current version**. The needs-rotation mark, key
  holders and "who lacks a key" read these, so compaction changes none of
  them and never causes a delivery. A removed member's current delivery is
  the mark's evidence; after the next rotation it is superseded like any
  other;
- every delivery of a **version a recovery rotation follows**, removed
  members' included: no `history` link opens it;
- every delivery of a **version a recovery rotation skipped**, including
  versions further inside the skipped range that a kept delivery would open:
  holders deliver a skipped version to any member without an envelope of that
  exact version (§3.4), so a holder that learns of the delete would send it
  again (§8);
- the deliveries below a **link the compactor has not verified**, such as a
  broken history (§3.4): devices there may depend on older deliveries;
- the deliveries of a member that holds nothing newer in the run, and of a
  member whose account history the client cannot evaluate or finds
  contradictory (§3.4).

Whatever is deleted, `R`'s newest envelope in the ordinary run is kept, so a
device of `R` with no local state still reaches every version it reached
before. Like every rule over envelope metadata, this cannot tell whether that
envelope opens (§3.4, §8). The server's rule (R19) is looser than this one: it
does not check envelopes or generations and does not know which versions were
skipped, so keeping skipped versions' deliveries is the client's rule alone.
Past a successor the client cannot evaluate (§3.3, "Unresolved history") the
space is left as it is, and so it is when one of the space's successor rows
does not decode (a newer client's): the chain may go on past what the client
replays.

Only an app on system policies version 2 or later (`encryption.systemPolicies`,
R19) compacts. On version 1 neither moment below does anything or reports
anything, and an explicit call fails as unsupported without reading or
writing.

Compaction is online only, and nothing is queued. Each transaction is
serializable, deletes at most 100 deliveries, and reads at one cut the chain,
the space's member rows, the deliveries the rule looks at and the members'
public account histories, so a rotation, a membership change or an account
reset after that cut refuses it and the client reads again; of two compactors
racing, the second re-reads and finds nothing. A delete never shares the
transaction of the delivery or successor that allows it (R19). It runs at two
moments:

- **after a delivery pass** (§3.4) over the space ends with nothing left to
  deliver, on a device of the account that wrote the current version's
  successor, when that is an ordinary rotation. It compacts the version that
  successor replaced and any older version with deliveries left; once
  nothing is left, this adds to reading the chain and member rows one
  row-ID probe per 100 older versions and one indexed read of the replaced
  version's deliveries. Authorship comes from the chain, so an author that
  went offline finishes on a later pass. Only one account acts, so members
  do not race. Once the step has run to completion for a version, later
  passes in the same run usually skip it until the next rotation, to save
  reads. Skipping is not a promise: any later step or pass of the author,
  including one for a version whose step already ran or one racing it,
  may delete what the rule allows at its own cut. So an older delivery
  that reaches the server again after the step may be deleted by any such
  step once its recipient holds a newer version of the same ordinary run;
  otherwise it waits for the author's next rotation, its next start or an
  explicit `compact`. A member still waiting for the new version keeps
  its older delivery: every transaction decides what it deletes from its
  own read, never from an earlier step's;
- **`db.encryption.keys.compact(space)`**, by any member, for the versions
  its keys let it check. It takes superseded versions oldest first, at most
  100 transactions per call, and returns `{deleted, complete}`; `complete` is
  false when it stopped at that bound. It covers spaces that existed before
  compaction and what an author that never returned left behind. A
  non-member gets `not-a-member`. A transaction reads the deliveries of the
  version it compacts and, when that version has any left, those of the next
  version. A member the next version leaves waiting (one removed and added
  back, or not yet served) is read further alone, in one indexed read of that
  member's deliveries of the space. So a transaction reads two versions'
  deliveries and those members' own, however many versions lie above.

**After a refusal.** When the authority rejects a compaction transaction for
any reason but a conflict (a policy denial, or an older server's refusal of
every delivery delete, which gives no reason), the step after a pass stops
compacting that space while the client runs; an explicit `compact` always
attempts and returns the refusal. As for rotation, this is kept only in
memory. A failure of the step after a pass leaves the pass's outcome,
deliveries and keys as they are and is reported as a `compaction-failed`
encryption event `{space, reason}`.

**Reclaiming storage.** A delete alone frees nothing: Jazz keeps a deleted
row's tombstone and its history image. For this table only, the authority
removes both once the delete is older than a horizon
(`JAZZ_PURGE_HORIZON_MS`, 30 days by default) and after it has sent the
deleted image to the sessions watching the row. A replica resumes its reads
as usual unless a delete was purged after the position it resumes from; then
it reads the affected results afresh, in full.
Replicas and relays purge nothing. The rules for reads around a purge,
including the refusal of history reads of this table on the authority, are in
[history](4_history_merging.md) §4.9, "Purged deletions", and
[sync](8_sync_protocol.md) §8.11.

Required behavioural tests: after a rotation and its deliveries, the author's
pass deletes the replaced version's deliveries and a new device of a
recipient reads content under both versions; an author that goes offline
partway finishes on its next start; two compactors race safely; `compact`
clears a long run oldest first without stranding an older delivery; current
deliveries, those of a lagging member, and those of skipped and
recovery-followed versions stay; later passes write no delivery because of
compaction; and a refusal, with or without a reason, is not retried
automatically and stops no rotation or delivery.

**Removal.** To remove a member, an updater deletes the member's rows
(R12). Jazz then stops sending that account the space's rows (the space
row's read rule comes from members, R13), no delivery to it is accepted
(R17), and the space needs rotation, which happens lazily as above. The
remover is an updater and is online at that moment, so developer
documentation recommends that a removal UI call `db.encryption.keys.rotate(space)`
right after the delete; otherwise content written before the next updater's
encrypted write stays under a key the removed account holds (§8). The
removed account keeps every key it already held, which stay usable for
content of their versions (§8). Removing a device of an account is handled
through the same mark: revoke its sign-in, then the space is rotated (§2.8).

### 3.6 New devices, recovery and account changes

Space keys are held per device and sealed per account. A device approved
(§2.5) or restored by recovery (§2.9) obtains its account's key and then
acquires every space key sealed to its account, from the envelopes of roots
and successors its account wrote and from deliveries to its account (§3.3);
no other account and no other device is involved. An account rotation changes
the sealing key later envelopes use; the account's remaining devices still
open earlier ones. A removed device opens only what was sealed to the
account epochs it held, and keeps the space versions it held until spaces
rotate (§2.8, §2.12). Members deliver again to a reset account (§2.11, §3.4).

### 3.7 Offline

Provisional operations replay over a provisional snapshot (§0), keeping the
author's account-history predicate (active device, not removed, keys and
mechanisms matching). Space creation may be offline, exactly as online (§3.2,
§5.4). Member rows written offline are ordinary writes, submitted on
reconnection. Deliveries, rotation and repair are online only. On
reconnection, Jazz permissions decide acceptance; what was written under a
refused or lost creation waits and is sealed again (§5.4).

### 3.8 Supported size and costs

**Limit.** The first release supports up to 1,000 member accounts per space
(distinct `accountId` values of its member rows). It is a documented design
limit, not enforced: neither the client nor the server refuses a member
beyond it (Jazz policies cannot count rows). Every member's runtime that
sees more than 1,000 member accounts in a space emits a
`space-over-member-limit` encryption event `{space, members}` once per space
and keeps working; the costs below then grow beyond what the first release
is designed for.

**What a device watches.** A device watches a space while an open
subscription uses it or for 60 seconds after its most recent encrypted
write to that space. The binding tells the runtime when a subscription
opens or closes. Closing the last subscription releases its interest in
the space. A recent write keeps the watch active for the rest of its
60-second window. While a subscription keeps the watch active, a pause
between writes adds no authority round trip. When the host reports a
reconnection, the runtime checks the authority again before the next
encrypted write to each watched space, so that write accounts for removals
that committed while the device was offline. Once both kinds of interest
expire, the next write checks the authority for changes that require
rotation before reusing a held key. This bounds the cost of watching idle
spaces and catches removals that occurred while the space was unwatched.

For each watched space the device watches its member rows (at most 1,000),
its roots and successors (one per version), the deliveries of the versions
concerned (the current
version, and skipped versions it holds, §3.4), and the public account roots
of its member accounts (one per generation), since who lacks a version
depends on each member's current generation (§2.11). Deliveries of earlier
versions are not watched: the newest key opens them. Its own account's
member rows and the deliveries addressed to its account are watched across
spaces, except, per space, those of versions a held root holds below the
deepest version it holds: the newest key opens them, so they bring no key.
A held root's deepest version, every version it does not hold and every
space it does not hold are still watched, so a new version or space arrives
live; the background pass lists stored deliveries with the same filter. A
member's `__e2ee_account_keys` rows are watched only while a delivery to it
waits for a valid sealing key (§3.4), and the
members' public account successors only by a device that may act on the
needs-rotation mark (§3.5); the delivery transaction reads the rest of a
member's account history when it needs it (§3.4). The space watches are shared across
the set too: one subscription per system table (member rows, roots,
successors, deliveries) filtered to the set (`scopeId IN … AND identifier IN
…`, and for deliveries `keyEpochId IN` the current versions: the store serves
that from its `(scopeId, identifier, …)` indexes, and would scan the table for
`identifier IN …` alone), replaced
with the new one opened before the old one closes when the set changes; a
change runs the pass (§3.4) for the spaces of the set. The member accounts of
the spaces of the set are watched too, one subscription per table (roots,
public successors, sealing keys) over them: the rows that who lacks a key, the
needs-rotation mark depend on. Watches of public account
rows are shared across spaces: one subscription per table over the
accounts the device needs, replaced (the new one opened before the old one
closes) when that set changes. The design figure is 10,000 watched accounts
per device (for example 10 spaces at the 1,000-member limit); beyond it the
watches still work, at a cost to be measured. A watch is opened before the decision it guards is
first made, and the decision is made from the watch's results, so no change
between a read and the watch is missed. An account leaves the set when it
is no longer a member of any space that needs it, or its waiting delivery
is made or abandoned.

**Costs at the limit.** In a space of 1,000 members:

- A rotation writes one successor and up to 999 deliveries, in one
  transaction of at most 100 and then batches of 100 (§3.5): about 1,000
  sealing operations on the rotator's device. Every device of a member that
  holds keys of the space receives those deliveries, a few hundred bytes
  each, so of the order of a few hundred kilobytes per rotation, and
  re-evaluates who lacks a key once per batch, at a cost proportional to
  the members.
- Adding a member costs one delivery, by one holder; each holder
  device re-evaluates at a cost proportional to the members. Holders
  racing to deliver write one delivery: the first to commit wins (§3.4).
- Superseded deliveries are deleted (§3.5, compaction). Without compaction
  the server would hold one per member per version (1,000 rotations of a
  1,000-member space leave a million rows). With it, the live rows are about
  one per member for each version that must be kept (the current one, and
  any skipped or recovery-followed ones), plus the older rows of members
  still waiting for a newer version. Stored rows also include those deleted
  within the purge horizon (§3.5), so storage grows with members × the
  rotations of that horizon, not of the space's life. A rotation of 1,000
  members adds about 999 deletes, in ten transactions, each of which also
  reads the member rows and the members' public account histories. A device
  syncs only the deliveries of the current version and of skipped versions
  it holds, plus every delivery addressed to its own account. These are
  design figures too.
- A device removal marks every space whose current version the removed
  device could open; each is rotated by the next encrypted write of an
  updater (§2.8), at the cost above.
- A device watches the public account rows needed for spaces in active
  use, as described above. The design figure is 10,000 watched accounts
  per device.
- On the server, reading an internal row and inserting a delivery each cost
  one or two indexed member lookups; inserting a root, successor or member
  row also evaluates the space row's read rule and both update clauses
  ([core hooks](E2EE_CORE_HOOKS.md) H7, Main risks).

These are design figures, to be measured before landing ([core
hooks](E2EE_CORE_HOOKS.md), Main risks). A later release may raise the
limit once measured.

**Costs by number of versions.** Opening a space costs a device time in
proportion to the versions of its chain. Acquiring replays the chain from
the root (§3.3): the device reads every successor and checks its signature
and author activity. The held-key document holds the whole lineage, and a
reopen checks it and derives the earlier keys from the stored ones (§6.2),
so a document stores one key record for a chain of ordinary rotations.
Measured locally by the author in a native release build, at 1,000
versions (machine and date not recorded): a first acquisition about
130 ms, each later acquisition about 75 ms, a reopen 70 to 100 ms, and a
held-key document of about 2 MB. Each grows linearly, by about 0.13 ms,
0.075 ms, 0.1 ms and 2 kB per version. A browser takes about three times
as long. A second local run of the store layer alone (`held_document_timing`
in `content/store.rs`; 2-vCPU Intel Xeon at 2.5 GHz, Linux, native release
build, 2026-12-03), at 1,000 ordinary rotations, two runs: a reopen 77 to 82 ms
(median of 7) against 256 to 258 ms when every record is stored, a save
66 to 69 ms against 556 to 586 ms, and a document of 1.3 MB against
2.5 MB. These are local runs, not CodSpeed figures.

## 4. Reads

### 4.1 Stored cells

An encrypted cell is stored as
`env(("jazz.e2ee.cell-record", 1), epochId ‖ cipherOutput)`, where `epochId`
is the 36 ASCII bytes of the space epoch UUID and `cipherOutput` is the cell
cipher's own envelope. The epoch is in clear and also authenticated. The cell
cipher's context is `frame[ctx{application: Dₛ, policy:
"jazz.e2ee.cell-record.v1", scope: scopeId, identifier, table: tableId, row:
rowId, column: columnId, epoch: epochId}, cellType]`, where `tableId` and
`columnId` are Jazz's stable catalogue identities and `cellType` is the
canonical JSON of the column's **sealed type**: the logical column type
(including nullability, enum variants and JSON schema) it was introduced with,
and for an encrypted text column also its merge strategy and `MERGE_FN`
(§1.5, §5.7).
When an encrypted enum appends variants, the declaration pins the original
type as `sealedType` and the cipher continues to use it as `cellType`.
Each new version retains all variants previously declared for the same
stored table and column, in order. Other type changes, including changing
nullability in either direction or changing a JSON schema, need a new column
([schema changes](E2EE_SCHEMA_CHANGES.md) §3.2).
Plaintext is Jazz's native encoding of the single value.

**Short values.** A stored encrypted value is never ciphertext when it is
shorter than the smallest cell record: 78 bytes in all, the 31-byte common
envelope header of `jazz.e2ee.cell-record` v1 and a 47-byte payload. One such value has a fixed
meaning and is never reported as malformed: the **empty byte string** means "never written": the row predates the
column, which a lens added with the empty default. The reader returns the
column's declared plaintext default (`{ "type": …, "default": … }` in the
encryption entry; it is stored and deployed in plain text, visible to the
server, so it must not be secret), or null for an optional column. When
the empty value is stored in the row (rather than supplied by the lens for
a row that predates the column), any writer Jazz permits could have put it
there, so the row is returned with the default and the cell is reported
`empty-cell`; the read does not fail. Core tells the two apart (H3).
A required column that declares no default has no value a never-written
cell could read as (deploy refuses to add one to rows already stored), so a
row whose cell of such a column is the empty byte string is left out of the
read and the cell is reported `empty-cell`; the other rows are returned.

Any other value shorter than a cell record is `invalid-ciphertext`.

A large value is stored as a stream record: an
`env(("jazz.e2ee.stream-record", 1), …)` routing record naming the epoch,
followed by the stream ciphertext, with the stream mechanism's header carried
once; the exact layout is in the large-value format. Its context uses policy
`"jazz.e2ee.stream-record.v1"`; only non-indexed `bytes` columns may stream.
An equality token is stored raw in `__e2ee_eq_<column>` (no epoch prefix),
computed with policy `"jazz.e2ee.equality.v1"`, no row, and `-0` normalised.

The byte layouts of both wrappers are pinned in the format specs:
[cell record](E2EE_CRYPTO_FORMAT.md#cell-record-version-1) and
[stream record](E2EE_LARGE_VALUE_FORMAT.md#stream-record-version-1). The
large-value format carries the stream mechanism's header once.

### 4.2 Key selection

- A read decrypts with **any** key this device holds for the space, online or
  offline. Reads perform **no** access check of their own. That includes the
  key of a root that does not count yet (§3.2), if this account was sent it;
  such a key never decides that a cell is invalid.
- Each cell names its version; the reader uses the held key of that version.
- A key is acquired (§3.3) only when the device holds no key for the space at
  all, or holds keys but a row needs a version it does not hold; at most once
  per read. When an acquisition shows that an epoch is not in the space's
  chain, the device remembers that until the chain it knows advances, and
  reports cells of that epoch `invalid-ciphertext` without acquiring again;
  otherwise a live query pays the acquisition again on each refresh. A cell
  whose epoch could lie beyond the point where the chain is unresolved (§3.3)
  has no data-error code of its own: it is reported with the unresolved
  chain, as an unsupported capability (§7), never as `invalid-ciphertext`.
- A member of a space that has no valid root yet reports it `space-pending`.
- When the acquisition obtains no key for a needed version and the account
  is a member (§3.4), the read returns the rows its held keys decrypt,
  leaves the space's other rows out and reports the space once as
  `key-pending` (§4.3). It does not fail and reports no row
  `key-unavailable`. When the delivery arrives, the device acquires the key,
  the report is withdrawn and live queries receive the rows as additions.
- When the account is not a member, the read returns what its held keys
  decrypt and reports the rest `key-unavailable`. Any other acquisition
  failure (provider error, cancellation) fails the read.
- A held-key record that fails its checks (§6.2) is skipped and reported; the
  read continues with the other held keys and acquires that version again if
  it can.
- Keys obtained by an acquisition, including earlier versions from the
  history chain, become held keys.
- A device watches deliveries addressed to its account and the chain of each
  held space; when a delivery or a new version syncs in, it acquires
  without waiting for a read. A failed acquisition is
  retried with backoff until the key is held, a later version supersedes it,
  or the session closes.

### 4.3 Unreadable rows

An ordinary query or subscription leaves out a row with an undecryptable
encrypted cell and returns the rest; no partial plaintext is returned. Report
`{table, id, column, code, space}`:

| Code                 | Meaning                                                                                                                                                  |
| -------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `invalid-ciphertext` | Authentication failed; the cell belongs to another row, table, column or space; malformed; no such epoch in the space's chain                            |
| `unsupported-format` | Unknown envelope mechanism or version                                                                                                                    |
| `key-unavailable`    | This device lacks that version's key and its account is not a member of the space (§3.4)                                                                 |
| `key-pending`        | Per space, not per row: this account is a member and lacks a version it needs; a member's delivery is awaited (§3.4)                                     |
| `space-pending`      | Per space, like `key-pending`: the space row has no valid root yet, and this device's creation was refused while the client runs, or not yet made (§3.2) |
| `empty-cell`         | The stored cell is the empty byte string; the row is returned with the column's default (§4.1)                                                           |
| `stale-space`        | The cell opened under a held key of another space than the row's own; it was read and needs repair                                                       |
| `merge-pending`      | A cell of an encrypted text column has a pending merge whose inputs this device does not hold yet and is fetching (§5.7); withdrawn once derived         |

A `key-pending` or `space-pending` report carries `{table, space, code}` with
no `id` or `column`, and is deduplicated by `(table, space)`; it is not repeated for
each row. It is withdrawn when the key is obtained, and live queries then
receive the space's rows as additions. A `merge-pending` row is left out
until its effective value is derived (§5.7), and is then returned (as an
addition to live queries) and the report withdrawn. A read that waits for
the server first acquires the keys and fetches the inputs it lacks, within
its own bound (§4.6), and reports only what it still cannot open. A `stale-space` row is returned (it decrypted)
and reported. A row whose space coordinate is not a string is
reported against the space column as `invalid-ciphertext`. Any other error fails the read. Reports are
deduplicated per account by `(table, id, column, code)` in a bounded
least-recently-used set of 10,000 entries; a listener registered later first
receives the reports still in that set. Apps can log the table, row and column
from these reports, which contain no cell content. One-shot and subscription results carry metadata for
the rows that read omitted. In TypeScript, `unreadableRows(result)` returns
their table, row ID, column and reason code. The runtime's report listeners
also receive reports, including for rows that were returned. See the
[read and subscription test](../../../packages/jazz-tools/src/encryption/node-e2e.test.ts#L779-L840).

Unreadable rows are dropped after `limit` and `offset` have been applied, so a
page may contain fewer rows than its limit. This is accepted behaviour: the
dropped rows are reported, and a client must not treat a short page as the end
of the results.

### 4.4 Strict reads

Reads inside a transaction, mutation pre-image reads and authority reads are
strict: any outcome that would leave a row out fails the read, so a write
never rests on skipped rows. Rows returned with a report (`empty-cell`,
`stale-space`) are returned as in any read. A cell whose effective value
(§5.7) cannot be established from what the device holds fails a strict
read with `merge-pending`: it never returns the cell's value as sent and
never skips the row.

### 4.5 Equality-filtered queries

Encrypted predicates must be `eq` (or a complete enum `match`) on a column
declared with an equality index, together with a plaintext `eq` on the space
column. Tags are per key version: a query computes one token per held
version, under the selected equality mechanism only, and the physical
predicate becomes `__e2ee_eq_<column> IN tokens`
(the server can link those tokens to one another, §8). Limit and offset are
applied after each candidate is decrypted and its authenticated value
compared. If the version set changes during the query it is retried (shared
budget of 3 attempts). Offline, no tokens are computed: every candidate of
the space is decrypted and compared. Ordering by encrypted columns,
unions and partial selects are refused as unsupported; they never fall back
to a scan. Joins, reachability and inheritance compare plain columns only:
core refuses every condition of them that names an encrypted column, and the
rest (the notes of the projects I am a member of, the projects that have a
note) pass and return decrypted rows. Includes of encrypted child tables are refused
too (a project list with its latest task takes two queries); developer
documentation should say so.

**Cold queries.** Online, a query with an encrypted predicate on a space for
which this device holds no key cannot compute any token, and an empty
`IN ()` would return a false empty result without ever revealing a missing
version. Planning therefore reports the missing space key, and the runtime
acquires it (§3.3) within the read's own budget before executing;
acquisition outcomes are those of §4.2 (a member that lacks the key gets
`key-pending` and no rows). The query then runs against the version set it was planned
with.

**Completeness.** An equality query returns matching rows of the versions
this device holds. When the device knows (from the chain it last read) that
the space has versions it does not hold, the result may miss rows of those
versions, and the query reports the space once as `key-pending` (a member)
or `key-unavailable` (not a member) so the result is not mistaken for
complete.

### 4.6 Reads that wait, and live reads

A read gives the most information that can be established at its own
layer: the local store for a local read, the server for a read that waits
for it. Both `key-pending` (§4.2) and `merge-pending` (§5.7) follow these
rules.

- **Local reads.** A one-shot read that does not wait for the server
  (`LocalOnly`, `LocalFirst`) answers from what the device holds: the rows
  its held keys open, with effective values derived from the merge inputs
  it holds. A row it cannot establish is left out and reported. It never
  waits for a key or a merge input. A `LocalOnly` read starts no
  acquisition and no fetch; a `LocalFirst` read may start them in the
  background, so a later read finds what they bring, but never delays its
  own answer.
- **Live reads.** A subscription that does not wait for the server emits
  at once the rows it can establish, leaves the others out and reports
  them, and keeps watching. Delivery, key, mark, resolution and input
  arrivals trigger fresh reads; there is no polling. When a key is
  obtained or a row's effective value is derived, the rows arrive as
  additions and the reports are withdrawn. The runtime acquires missing
  keys (§4.2) and fetches missing merge inputs (SPEC 8 §8.4) without being
  asked.
- **Reads that wait.** A one-shot read that waits for the server (a
  remote read tier, or a first-load wait) and a subscription opened with
  such a wait establish what they can at that layer before they return or
  first emit: they acquire the keys their rows need (§3.3), fetch the
  merge inputs their cells need and derive the effective values (§5.7),
  and read again, at most once after each wait. All of it is bounded by
  the read's own bound (its timeout, or the subscription's remote-settle
  bound; the operation timeout, 10 s by default, when it names none). What
  still cannot be established when the bound runs out is left out and
  reported, as a local read reports it; nothing waits past the bound. A
  subscription then continues as a live read.
- **What a read that waits leaves behind.** The keys it acquired are held
  keys (§6.2), the merge inputs it fetched are rows of the replica's store,
  and the merge annotations it received are kept in private local state
  (§5.7). A device that completes a read that waits and then goes offline,
  or restarts offline, reads exactly what that read returned. Derived
  plaintexts may be kept in memory only: they are recomputed from what is
  stored.
- **No resolutions from one-shot reads.** A merge a one-shot read derives
  is shown, never stored: one-shot reads insert no resolution (§5.7,
  "Resolving").

## 5. Writes

### 5.1 Held key permits the write

A held key permits encrypting and submitting an ordinary Jazz write. The
content-write path adds no check of access, device approval, version
freshness or Global acceptance; only Jazz permissions accept or reject
the write. The one exception is a key that is not settled yet: writes under
it wait on the device (§5.4). Key binding, session lifetime and cancellation still apply. When no
key is held, key acquisition (§3.3) happens before the write proceeds, and a
write that needs a key its member account lacks waits for a delivery within
its own deadline. A write to a space that needs rotation may first rotate
it (§3.5). A new row does not wait here for that, nor for a key: it is stored
first and its commit waits instead (§5.4, "New rows are stored first").

A device that has not yet obtained the newest version writes with the newest
one it holds (§5.2).

Deletes, and updates or restores that touch no encrypted column, need no key. Partial edits of encrypted columns are refused.
An update re-encrypts only the supplied encrypted columns, so one row may
carry cells of different versions. An encrypted row cannot change its space
coordinate.

### 5.2 Which version

A write uses the newest authenticated key available to this device: the held
key with the greatest chain depth, one marked `refused` only for a write that
waits (§5.4). A held key's `position` always means its
version's depth in the chain (root = 0); one chain orders by depth alone, so
the ledger position is not needed. When acquiring, the device starts from
the current version and, if it cannot open that version's key (its delivery
has not arrived), steps back through predecessors; a version not yet
delivered therefore does not block writes. Equality tokens use the same key
and version. Once the device has read the space's chain, only keys of that
chain's root write. Before such a read in this session (the chain read is
kept only in memory, so also after a restart), a device that holds keys of
more than one root of the address not marked `refused` cannot tell which
root is the space's: the runtime reads the space's chain and retries the
write at once, and offline reports it `space-pending`. Keys of one root
alone write without a read.

### 5.3 Offline and provisional writes

A write is provisional exactly when reads would use retained local state.
With a held key, an offline write records no access predicate. Offline space
creation keeps the author's device-active predicate (§3.7).

### 5.4 Space creation, including offline

An encrypted write to a space with no known valid root makes the root
(§3.2), online or offline; the authority accepts it
only from an updater (R15), and a refusal fails the root's transaction alone. The
new key is stored as a held key before commit, with a persisted
`unpublished` mark (§6.2) carrying the creation's durable transaction
identity, and the mark is cleared once the creation is accepted as the
space's root. An unpublished key is never chosen over a key of another root:
a device holding both writes only after it has read the space's chain, and
then only under the chain's root (§5.2), including after a restart. Offline,
where it cannot read the chain, it writes under the newest key of the one root
it knows was accepted; the commit is held as below. A device
does not stage a second root for a space while it holds an unpublished key for
it.

**Writes wait for a settled key.** A transaction with a cell sealed under a
key of the space is an ordinary local commit: stored and visible to the app at
once. It is **held**, that is, not sent, until:

1. its key belongs to the space's root, accepted by the authority, and
2. a check answered by the authority shows that another **current** member was
   sent the space's **newest** key (§3.4), or that no other current member can
   be sent it yet. Otherwise the authority could hold rows that only this
   device can open. Keys sent to an account that is no longer a member, or
   earlier versions of the key, do not count.

The device keeps the answer to 2 in memory only, for that version of the key.
It forgets it when it learns that the space's members changed, and when its
connection goes or comes back. A check during which one of these happened, or one of whose reads the authority did not
answer, shows nothing and is repeated while a commit waits for it. The check
and the commit are not one step at the authority: a change made between them is
served like any later one (§3.4), by a device that holds the key.

A root is held too, until the device has looked for another member's root
(§3.2, "A root that cannot be checked yet"). A transaction that carries the
root and inserts the space row goes up without waiting: it settles its own
key. One that upserts or restores the row may find it there, so it waits for
that look too. If the look shows the space's root, or none in a space the
account is a member of at the authority, the root in the transaction counts as
lost: it still travels with it, but its cells wait for the space's own key, as
below. In the second case the runtime makes that key, alone, and neither it nor
its deliveries wait for the transaction. Only a transaction that may have been
sent before is not decided this way. If the account is no member there, the
transaction goes up as it is.

A look counts only if the authority answered it: what the local store or a
relay lacks shows neither that a space has no root nor that this device's was
not accepted. Until it answers, a new root waits as offline.

A look counts only for the roots that waited when it began, and only until the
connection goes or comes back: others may have made a root meanwhile. A root
that did not go up before then waits for a new look over the new connection. So
does one that may have gone up, whose answer was lost: that look leaves it out,
and it is then sent again under its own transaction.

A tab may also hold the key of a root another tab made, whose commit has not
reached their relay: that tab may stand still for any time and go on. Such a
root counts as lost only if the authority refused it or the space has another
one; the authority not showing it settles nothing. Once the authority has shown
none for 5 s, the tab **gives it up for now**: it seals nothing under it, and
what waits here gets a new root. The key stays `unpublished`, and only the
running tab remembers that it stopped waiting. If the authority accepts that
root first after all, it is the space's in every tab, and what was sealed under
the other key is sealed again. A tab that takes over such a key for a space
whose key it knows reads the space once, so that a spare key ends as `refused`.

**New rows are stored first.** An insert, or an upsert of a row this device
does not have, does not wait for the authority. The device seals it under the newest key it holds, or
makes a root as offline when it holds none, stores it and shows it. Where a
write would first check the key (a rotation is due, or the device has not read
the space since it started or came back online, §3.5), the commit is held
until a check **that began after the row was stored** was answered:

- nothing changed: it goes up as it is;
- the device holds a newer version by then, or the check rotates the space: the
  cells are sealed again under the newest version held before they are sent. If
  the space has a newer version whose key has not reached the device, the row
  goes up under the one it holds;
- the account is no longer a member: the commit is refused with
  `authorization_denied` and the app is told, as below;
- a rotation the authority refuses leaves the current version, as for a write;
- one that fails otherwise while online leaves it to the rows that waited for it
  and wait for nothing else. For any other row it is tried again.

A check an earlier row caused does not count for a later one, not even in
another tab of the device, which may be the one that lets the commit go up:
a member may have been removed in between. A tab first takes in the changes it
received, and checks the key for a row it did not store itself. While a tab waits for a key another
tab may still hand over, it looks for it every 2 s for the first minute, so
that the back-off of earlier attempts does not hold back a new row.

Updates, restores and streamed values are not stored first: they wait for the
key as before (§5.1). A device without a verified account (§2) stores no row
first either. A root made for a new row in this way may turn out to be a spare
one: it ends as `refused`, and its rows are sealed again.

- **What depends on a held commit is held too**: a later commit that writes
  one of its rows, that names a row it creates, in any table, or that read
  one in a serializable transaction. Commits to other rows and spaces go
  ahead.
- **The key was accepted**: the held commits go up as they are, in order.
- **The key was refused or lost**: they stay until the device holds a key of
  the space's own root. The cells are then sealed again under it with fresh
  equality tokens, stored that way, and only then sent, under the commit's
  own ID. The commit's bases stay (ch. 4 §4.6), so the authority merges it
  from what the app saw. Later writes to the space are sealed under the
  refused key and held as well.
  Sealing again uses the key anew: where a new write would wait for a
  rotation (§3.5), these commits do too, and as before a write, a rotation
  the authority refuses, or that fails otherwise while online, leaves them
  the current version. Offline they stay held.
- **One ID never names two contents.** A commit that was sent is never sealed
  again: it is resent as it was, and the authority knows it by its ID.
  The store notes such a commit before it sends it, so that holds after a
  restart too (ch. 8 §8.2).
  Nor is a commit asked about again that was let go when the connection
  dropped: it goes up at the next connection, however much later. The
  authority then decides by the members of that time, and this device's next
  pass delivers the key to members who lack it (§3.4).
- **If this device made a key and lost it to nobody**, for example since the
  rules changed or the creator was removed, the runtime makes a new root for
  the commits that wait, at most once per run if the authority refuses it.
- **A commit under a key this device no longer holds** stays held: whether
  anyone else has the key cannot be told.
- **A look that fails here**, since the store failed or part of a large cell
  is missing, holds that commit alone, and is repeated.
- **The wait has no time limit.** It ends as above, when the authority shows
  that the account is no longer a member (the commits are refused with
  `authorization_denied`), or when the app discards a commit. Only a read that
  began after a commit was stored refuses it: what the device knew before does
  not count, since the account may have been added back. While commits wait
  for a key that another member must make, the device watches the space's
  members, so that it hears of its own removal. That holds too for commits
  under a key this device made whose fate it cannot learn: the authority shows
  a space's roots to its members only. In a browser tab those stay held, since
  another tab may still hand over the commit that makes the space. A discard refuses
  the commit with `write_discarded` and what depends on it with
  `predecessor_rejected`; their rows go back to what they were. A commit that
  may have been sent is not discarded.
- **Waiting for the authority**: a global wait on a held commit ends with the
  commit's own fate. If it times out, the commit stays held.
- **Reads**: local reads show held commits. A one-shot remote read made by the
  same device waits, within its bound (§4.6), for commits whose key the
  authority is deciding, so it shows them as it shows every earlier write. It
  does not wait for a key that another member must make or deliver.

The app can list the held commits, with their rows and what each waits for.

Tables and columns are recognised by the names the app has for them now, so a
rename (ch. 10 §10.7) changes nothing for the commits that wait.

**A relay without keys** (a browser's worker, a native relay) holds every
commit with a sealed cell or a root until a replica that has the keys says
what becomes of it (ch. 8 §8.13).

The creation's outcome decides the key's fate:

- **Accepted, and the space's root** (§3.2): the mark is cleared. Until a
  valid root of the address is readable, the device cannot tell, so the
  mark stays `unpublished`.
- **Not accepted** (the root was refused, or its transaction failed
  otherwise, at Local or Global, or was cancelled before possible
  submission, §3.2), or **accepted but lost** to an earlier valid root: the
  record is rewritten with the mark `refused`. Only a refusal of the root
  itself also stops automatic creation of the space (§3.2). The key stays usable
  by this device for reading its own rows, for the repair of §3.2
  (obtaining the real key and rewriting the cells it wrote under this one)
  and for writes that wait here. The record is kept (§3.2).
- **Unknown**: the mark is kept.

The transaction identity the runtime stores is the ID of the root row it
staged: the row's ID is chosen before the transaction exists, and the key is
stored before commit, while the transaction's own number is drawn at commit.
The runtime finds the transaction through that row in its own store: the row
pending (`Own(tx)`, then `transaction_fate(tx)`), accepted, or absent. A root
absent from the store is looked up among the commits the store keeps as
refused (a root refused after the run staged it is found without a
restart); if it is not there and this run is still staging it, it is
undecided; otherwise only an online read of the authority decides: the root
shown there is accepted, and its absence is `not accepted` if the same read
shows this account as a member (in a tab, only given up for now, above). The
authority shows a space's roots to its members only, so without that, offline,
or with rows of the address this client cannot decode, it stays undecided. The
local store alone never makes a creation `not accepted`, since a store that lost
the commit says nothing of the authority's decision. The authority's refusal
names no row: a refusal (`authorization-denied`) of a transaction that
carries this device's root is taken as the refusal of the root (§3.2, one
automatic attempt per space after a restart, then the automatic paths stop
again), whatever else the transaction held; a transaction that fails for
another reason stops nothing.

After a restart the runtime reconciles each `unpublished` record before its
next online write to the record's space, or when it reads that space, by its
stored transaction identity: accepted clears the mark (or marks it `refused`
when another root won), refused marks it `refused`, pending and unknown keep
it; if the identity is unknown to the store and a valid root of the address is
readable, the mark is cleared when it is this record's root and set to
`refused` otherwise. Reconciliation never stages another root.

### 5.5 Streaming large values

Sources are distinct one-shot inputs. An encrypted column streams only if it
is a non-indexed `bytes` column; plain columns stream under the ordinary
rules, on encrypted tables too. Metadata is validated and encrypted before any source is pulled. The
operation timer pauses while a source is consumed and restarts with a full
budget for publication. Before attaching, the publication checks that its
dependencies (or, for mergeable content, the space coordinate) are unchanged.
An interrupted source is never resumed; a new attempt starts from a fresh
source.

A rowless upload rejects named encrypted cells at begin and checks the mutation kind at finish, when it is first known. On an encrypted table it can publish only a plain-column update.

### 5.6 Atomicity

- Core runs a transaction callback once. If a thin browser client refuses an
  operation that requires local-first, Jazz aborts that transaction before
  anything commits. After the local-first client loads, Jazz runs the callback
  once more on it. Keep external side effects out of transaction callbacks.
  See the [thin transaction test](../../../packages/jazz-tools/src/session/create-jazz-session.thin-encrypted.test.ts#L625-L644).
- Space creation commits ahead of the first encrypted rows that need it, or
  with them if they create the space row (§3.2).
- **Keys inside a callback transaction.** A staging call that needs a key
  this device does not hold returns "needs key". Core's `Db::transaction`
  takes an asynchronous callback, so the staging call awaits acquisition
  (§3.3) inside it and retries; the callback itself is not replayed. A
  binding that exposes a synchronous callback (one that cannot await)
  instead fails such a staging call with `key-pending` (or `space-pending`
  when what is missing is the space's root) and aborts the transaction; the application acquires keys first with
  `db.encryption.acquire(space)` (which also prepares a missing space's
  root unless its creation was refused on this device while the client runs, §3.2, and makes a pending rotation, §3.5) and runs the transaction
  again.
- Unknown outcomes are reconciled by the original transaction's identity, not
  by resubmitting.

### 5.7 Text merges on encrypted columns

Plaintext Core merges concurrent writes to a `text`, `markdown` or `html`
column when it accepts them (SPEC 4 §4.3). It decides from metadata whether
a write needs a merge and which three values to merge, then reads them and
runs the merge. On an encrypted text column (§1.5) Core cannot read the
values, so the job is split three ways:

| Step                                                         | Needs plaintext? | Who                                                                                                          |
| ------------------------------------------------------------ | ---------------- | ------------------------------------------------------------------------------------------------------------ |
| **Decide**: does this write need a merge, from which inputs? | No               | Core, at accept time, exactly as for plaintext. When it says "merge", Core inserts a mark row, never history |
| **Compute**: the merge of the three inputs                   | Yes              | Any key holder, locally. The function is deterministic on every platform                                     |
| **Persist**: record the merged value                         | Ciphertext only  | A client with write access, as a resolution row that Core checks against the target row's update policy      |

History is never rewritten. A version stores the ciphertext its writer sent,
and nothing more. A cell's **effective value**, the one every read API
returns, is the stored value overlaid with its resolution or, until there
is one, derived locally. Seqs, versions, authorship, conflict analysis and
the merged text an app reads are therefore those of the same app without
encryption; only where and when the merge runs differs. Core uses only what
it already sees for encrypted rows: bases, authored columns, seqs, sizes
and timing. A resolution carries no signature: a held key and Jazz
permission are enough to write (§5.1).

**Terms.**

- **Mark.** A row of `__e2ee_merge_resolutions` (§1.3) that Core inserts
  when its merge decision for the write at seq `S` and column `c` says
  "merge". It records the write's merge inputs. The version itself is stored
  exactly as for any write: its cell for `c` is the ciphertext as sent, and
  history gains nothing. A mark is **pending** until a resolution row for it
  exists.
- **Origin** of a cell in an image: the version `(branch, seq)` that last
  authored the column at or before that image. On a branch the walk
  continues into the base branch at the version the branch row was copied
  from, or at the cut for a frozen base. Origins are derived when needed and
  never persisted; they matter only for cells that have a mark.
- **Cell refs.** Names of values Core picks from metadata alone:
  `Sent(branch, seq)`, the ciphertext that version stores for the column,
  exactly as its writer sent it; and `Effective(branch, seq)`, the effective
  value of the column in that version's image. Core names an `Effective` ref
  by the version alone; its origin (the version that authored the column at
  or before it) is found when the value is needed, by readers and by
  `FetchMergeInputs`, never by the decision. Every node picks the
  same refs whatever the values are. Two refs may hold equal plaintexts:
  Core cannot compare values and does not try.
- **Merge inputs** of a mark at `S` for `c`:
  - `base`: `Sent(P)` when the chain walk (SPEC 4 §4.3) ends at an unsettled
    commit `P` of the writer's chain that authored `c`, or
    `Effective(B)` when it ends at the accepted version `B`
    the chain was built on, exactly the cell plaintext Core reads at `B`.
    For a branch write built on its base branch,
    `B` is on the base branch (at the cut, for a frozen base);
  - `held`: `Effective(V)`, where `V` is the row's version just before `S`,
    which is a version of the base branch when the branch has no version of
    the row before `S` (a concurrent second first copy finds the first
    copier's version on the branch);
  - `sent`: `Sent(S)`.

  The mark row stores them. For a branch-view copy it is the only record of
  the base-branch version the write was built on: history keeps same-branch
  bases only.

- **Chain.** A commit can write one cell more than once (two updates of
  the row in one transaction). Its version stores only the last value, and
  plaintext Core folds the merge over each write in turn: the cell's first
  write decides as above, and each later one merges over the one before it
  as sent. The mark keeps what the commit sent for the cell before its
  last write, oldest first, exactly as received, in `chain`; `sent` is
  `Sent(S)`, the last. Core holds these values during the admission and
  only stores them: it decrypts and computes nothing. A commit that wrote
  the cell once has no chain.

- **Inherited cells.** A branch row not yet copied into the branch reads the
  base branch's image; a copied row carries the base version's unauthored
  cells as stored. Either way the cell's origin is on the base branch, and
  its effective value comes from the base branch's mark and resolution. A
  branch gets a mark only from a write that authors the column on the
  branch. History keeps same-branch bases only, so the base version a copy
  carried is known only during its admission (for a frozen base, the
  version as of the cut). When that version's cell has its origin at a
  mark, Core records it in a **copy row** (§1.3) in the copy's commit
  scope; a copy of a cell with no mark records nothing.
- **Resolution.** A row of `__e2ee_merge_resolutions` for one mark, of kind
  `merged` (fresh ciphertext of the merged value) or `unreadable`.
- **Effective value** of `c` at a version whose origin is `O`:
  - `O` has no mark: `Sent(O)`, the stored value;
  - `O` has a `merged` resolution: its value;
  - `O` has an `unreadable` resolution: `Sent(O)`, which reads
    `invalid-ciphertext` as any undecryptable cell does;
  - otherwise (pending): derived locally as `merge(base, held, sent)`;
    for a mark with a chain `c1, …, cn`, as plaintext Core's fold:
    `m1 = merge(base, held, c1)`, then `m(i+1) = merge(ci, mi, c(i+1))`,
    and the value is `merge(cn, mn, sent)`.

**The merge function.** `merge(base, held, sent)` is exactly plaintext
Core's rule (SPEC 4 §4.3, `INV-HIST-24`), applied to the decrypted values:

1. if `sent` is NULL, or `held` is NULL, the result is `sent`;
2. otherwise `base`, with NULL read as `""` on a nullable column, `held` and
   `sent` are merged by the column's strategy and `MERGE_FN`, within the
   merge budget (`MERGE_WORK_BUDGET`). Past the budget the result is `sent`
   and the client reports `merge-fallback`, as Core's host is told today.

Inputs that do not decrypt follow "Unreadable inputs" below.

**Invariants.**

- `INV-E2EE-MERGE-1`: For a write to an encrypted text column, Core MUST make
  the same merge decision, and pick the same base, held and sent inputs, as
  for the same write to a plaintext text column. It does this from metadata
  alone, and MUST NOT read, compare or transform the ciphertext beyond
  storing and shipping it, and hashing a mark's `chain` into its inputs
  digest.
- `INV-E2EE-MERGE-2`: When the decision is "merge", Core MUST accept the
  write at its seq like any other write, store it exactly as a write that
  took the fast path (no hidden as-sent row: the version already holds the
  value as sent), and, atomically with it, insert the mark row with its
  merge-input refs into `__e2ee_merge_resolutions`. Nothing about marks is
  stored in history, and cell origins are derived when needed, never
  persisted. Core MUST NOT hold back, reorder or reject the write, or any
  later write, because a cell is pending.
- `INV-E2EE-MERGE-3`: A client holding the keys MUST present, and build
  every write, text edit (`editedFrom`) and transaction read on, a cell's
  effective value, never a pending cell's value as sent. When it cannot
  establish the effective value yet, an ordinary read MUST leave the row
  out and report `merge-pending`, and a strict read MUST fail with
  `merge-pending`.
- `INV-E2EE-MERGE-4`: Core MUST accept a resolution only as the authority,
  only from a session that passes the target row's update policy for an
  update authoring that column, only as the only write of its commit,
  only when the pending mark exists and has
  no resolution, its inputs digest matches, and its `value` is present
  exactly when `kind` is `merged` and is a framed cell record. Each mark
  resolves on its own, whatever the state of the cell's other marks. Core
  MUST check the update policy before any other check. The
  first accepted resolution of a mark is final; a later one is refused
  `already-resolved`.
- `INV-E2EE-MERGE-5`: Versions, images and history MUST NOT change when a
  mark, a copy or a resolution is recorded. All are only rows of
  `__e2ee_merge_resolutions`: one mark per merged write, one copy per copy
  of a marked cell into a branch, at most one resolution per mark.
- `INV-E2EE-MERGE-6`: Every node that runs a merge for a column MUST run the
  column's pinned `MERGE_FN` on the reference `jazz-text` implementation,
  and MUST get the same bytes on every platform.
- `INV-E2EE-MERGE-7`: A replica MUST NOT drop a mark or copy row while it
  holds an image of the row it targets, and dropping the target row MUST
  drop its mark, copy and resolution rows in the same step. Since every
  shipped image of a marked cell carries the cell's newest mark or copy
  row (SPEC 8 §8.4), a replica with no mark or copy row for a cell it holds
  knows the cell is unmarked. No store from before encrypted text merges
  holds such a row at all: those builds refuse a schema version with an
  encrypted text column (SPEC 8 §8.1.1).

**Core at accept time.** Core runs its text-merge decision for the column
(SPEC 4 §4.3):

- **Fast path.** No version the writer never saw authored the column: the
  value stands as sent, as for plaintext, and there is no mark. This is the
  common case: no concurrency, or concurrent edits to other columns.
- **Merge path.** Where plaintext Core would read and merge, Core stores
  the write's ciphertext as sent and inserts the mark row, with the refs
  from the same chain walk; only the final step that reads and diffs values
  is skipped. For a branch-view copy the base-branch version is known only
  during this admission, so recording it in the mark is what makes the
  merge reproducible later. The version is written exactly as a plaintext
  write that took the fast path: its value as sent, its base and its
  authored columns.

Nothing else changes: the same seq, authored columns, `updated_by` and
`updated_at`, conflict analysis, late-write and predecessor rules, and
fan-out. Reads stay proportionate to what they touch:

- **Deciding a write** reads only the versions between its base and its seq
  (SPEC 4 §4.3).
- **Is a cell pending?** (shipping an image, answering `FetchMergeInputs`,
  checking a resolution): one indexed lookup of the cell's newest mark or
  copy row. Neither: nothing else is read, which is almost every row. One
  at `M`: the versions after `M` up to the image are read, stopping at the
  first that wrote the column. If one did, the cell's origin is that later
  version and it is not pending; otherwise, for a mark, the origin is `M`,
  pending unless a resolution exists, and for a copy, it is the origin of
  the base version the copy row names, found the same way on the base
  branch. This walk is linear in the versions written since the
  cell's newest mark, and only rows with a mark pay it. The result for a
  given image never changes, so Core caches it in memory.
- **Effective inputs that are pending themselves** resolve through their own
  marks, recursing only through unresolved marks. The decision itself never
  looks for them: it names `Effective` refs by version (Terms).

Replicas receive the mark and resolution rows with the target row, and the
derived origin as a transient annotation carried beside the image in a
row batch (SPEC 8 §8.4, §8.4.1), so they read no history of their
own. Only the authority derives origins; a relay passes on the annotations
it received, and ships a cell it has none for as `Unknown` (SPEC 8 §8.13),
which a reader treats as a missing input (`merge-pending`) until the row
arrives annotated.

**A reader of the head who may not read the base.** An inherited cell's
origin is on the base branch. Its mark and resolution are read through
the head (R19), but its inputs are versions of the base row, which stay
under the base row's read policy: deriving the merge would need base
history the reader may not see, and encryption adds no read access. So a
reader who may read the head copy but not the base row reads the base's
resolution; until one exists the cell is `merge-pending`, as with
`key-pending`, and a strict read fails with `merge-pending`. The same
holds for a head mark whose inputs name base versions (a first copy built
on the base): such a reader reads its resolution. The mark rows it receives do
name base versions (their refs and seqs), so such a reader learns that
the base row has versions at those seqs and that a merge happened there,
never their contents: the shape of the base row's history behind the
cell it reads, which a plaintext reader of the head does not learn.

**Readers holding keys.** For each cell whose origin is pending, in seq
order per `(tableId, branch, rowId, columnId)`, a replica establishes `base`, `held` and
`sent` (`Sent` refs are stored ciphertexts; `Effective` refs follow the
terms above, recursively), computes `merge(base, held, sent)`, keeps the
plaintext only in its private local state (§6), and presents the effective
value through every read API. Read-only members do the same, so they read
identical values; they cannot persist them. When an input cannot be
established:

- a key is missing: `key-pending` (§4.2, §4.6);
- an input fails to decrypt: "Unreadable inputs" below;
- an input is not held yet: the replica fetches it (SPEC 8 §8.4). Until it
  arrives the row is left out and reported `merge-pending` (§4.3); a read
  that waits for the server fetches it within its own bound first, and a
  `LocalOnly` read does not fetch at all (§4.6). An `Effective` ref names
  a version: a replica holding only an older version of the row lacks the
  input.

A replica keeps the annotations it receives in its private local state
(§6), never in the shared store, so a restart, offline too, still knows
which cells are pending; one it lacks it asks for again with the row. An
image of its own accepted write that came without an annotation needs
none: a mark at that version is the cell's origin, and a version that
wrote the cell without one holds its effective value.

**Resolving.** Only a local-first client that holds the keys needed and
whose session may update the target row resolves, on two triggers only:

1. **The writer, after its own write.** Its fate's settled rows name its
   marks, and it receives their inputs eagerly (SPEC 8 §8.4). It resolves at
   once.
2. **A live query.** A client holding the row in a live query, with keys
   and (as far as it knows) update permission, resolves a mark still
   unresolved after the **resolution delay**: 2 s plus a random 0–2 s, so
   the writer goes first and readers do not stampede. A client making an
   explicit write of the row resolves the row's unresolved marks before or
   alongside that write, in a separate commit.

One-shot reads derive and display, and never insert resolutions.
Correctness never depends on anyone resolving: every key holder derives the
effective value anyway, and a mark nobody resolves costs each reader one
merge. Core never refuses or delays other writes because of it, and pushes
no request to merge.

A client resolves by inserting one resolution row per mark, each in a
commit of its own that holds nothing else (R20): a refusal then concerns
exactly that mark, so `already-resolved` never hides another mark's
resolution. Each mark resolves on its own: to compute its value the resolver
derives any earlier pending inputs locally, but it need not wait for them to
be resolved. A mark whose inputs nobody can derive (a key nobody holds)
stays pending, its cell reported `key-pending` or `key-unavailable` like any
undecryptable cell, and blocks no later mark that someone can derive. Such a commit never joins an application
transaction, has no base and builds on nothing, so a refusal affects that
commit alone and makes no later write of its writer
`predecessor_rejected`. A `merged` value is always fresh ciphertext, even
when it equals `sent` (a "same as sent" marker would tell Core whether the
merge changed anything), sealed under the newest key the resolver holds
(§5.2), so a merge across a rotation lands in the new version. While the
space waits for a rotation (§3.5) a resolver does not resolve: it neither
rotates nor reads the device document for the held key (§6.4). It is a cell
record with the target cell's context (§4.1); `at` is not in the context,
so the value decrypts exactly as a write of that cell. The resolution row's
key binds it to its mark instead. On a refusal (§7):

- `already-resolved`: success; the client adopts the stored resolution;
- `stale-inputs`: it fetches the inputs again and retries once;
- `authorization-denied`: it stops; this client may not resolve.

**The inputs digest.** A mark's refs never change: they are derived from
immutable history. `inputs` is SHA-256 over the prefixed encoding of the
three refs (and of the chain, for a mark that has one), truncated to its
first 16 bytes; the mark's `base`, `held` and
`sent` columns hold each ref in the same encoding
([merge-input refs](E2EE_CRYPTO_FORMAT.md#merge-input-refs-version-1)).
It is a digest of public metadata, not a cryptographic operation, so Core
computes it while staying keyless. It makes Core and
the resolver agree on which values were merged, so a replica bug or stale
cache is refused before a value computed from the wrong inputs is stored.
It holds refs, and for a mark with a chain the chain's ciphertexts as
stored: a hash of ciphertext Core already stores, never of a plaintext.

**Unreadable inputs.** Storage stays agnostic, so a buggy or keyless client
can write bytes that do not decrypt, and any writer can encrypt a value that
is not a string of the column's type (§1.5). Here an input is unreadable
when it is `invalid-ciphertext` under a key the client holds: authentication
failed, the record is malformed, or the plaintext does not decode as the
column's type. `key-pending`, `key-unavailable` and `unsupported-format`
never count, and leave the mark pending.

- An unreadable `held` or `base` is treated as absent: an absent `held`
  makes the write stand as sent (the held-NULL rule), and an absent `base`
  merges as `""`. The mark resolves `merged` as usual, and the client
  reports `invalid-ciphertext` against the input's version.
- An unreadable `sent` cannot give a value. The resolver inserts a
  resolution of kind `unreadable`, with no value. The mark then counts as
  resolved and costs readers nothing. The effective value is the stored, undecryptable bytes, reported
  `invalid-ciphertext`, until the next write of the column; later marks use
  it as an absent `held`.

**The stored resolution wins.** A **wrong resolution** (a resolver with
write access stores something other than the merged value) cannot be
detected by Core, and it is not an ordinary overwrite: it changes the
effective value of an earlier version without adding a version. The change
keeps the merged write's `updated_by` and `updated_at`, appears in no
conflict analysis, and is attributed only by the resolution row's
`$createdBy`. Because it adds no version, it never causes a
`SerializationConflict` (SPEC 3 §3.7), whether the resolution is honest or
not. This is accepted: it needs an actively malicious client that already
has write access to the row, and it can be audited afterwards. The value as
sent stays in history and the inputs stay in the mark row, so any key
holder can recompute the merge and report `merge-mismatch`. That check is
optional in apps (off by default) and always on in tests and the
simulator. A `merged` value that does not decrypt under a key the reader
holds is reported `merge-resolution-unreadable`, and the reader derives
the mark from its inputs instead, fetching them when it does not hold
them (`FetchMergeInputs` ships a resolved mark's own inputs when asked,
SPEC 8 §8.4); until they arrive the cell is `merge-pending`. It never
counts as an unreadable input: "Unreadable inputs" above concerns stored
cells (`base`, `held`, `sent`, a chain value) as their writers sent them,
never a resolution, and only an unreadable `sent` makes a mark resolve
`unreadable`.

**Writers.**

- A text edit (`editedFrom`) is merged by the writer's own store (SPEC 4
  `INV-HIST-24`) over effective values, then encrypted.
- A plain update is built on what the app read, the effective value, so a
  write over a pending cell is a write over the merged value, as in a
  plaintext app. If a client let an app edit the value as sent, the other
  side's edit would be silently dropped when that write takes the fast path:
  hence `INV-E2EE-MERGE-3`.
- A writer's own pending write, shown over each newer settled image (SPEC 4
  `INV-REF-4`), shows cells whose origin is pending as derived, as any read
  does.
- Thin clients and the backend never see plaintext and never resolve
  (§1.4).
- A client that does not implement these rules would build on values as
  sent. The authority therefore refuses a commit that writes an encrypted
  text column from a link that did not negotiate
  `FEATURE_ENCRYPTED_TEXT_MERGE`, with a typed rejection (SPEC 8 §8.1.1).

**History, conflicts and subscriptions.**

- Conflict analysis (SPEC 4 `INV-HIST-21`) is metadata-only and unchanged.
  Marks and resolutions are not versions and never appear in it.
- History reads return each version's effective value: never the value as
  sent of a pending mark, and never mark or resolution rows as versions.
- A subscription first emits the derived value. When the resolution
  arrives, the effective value is the same plaintext and the subscription
  emits nothing. A resolution whose plaintext differs from the derivation
  is a `merge-mismatch`: the reader then takes the stored resolution and
  emits the change.
- Text splices and value deltas between effective values are computed by
  the client; Core cannot, and partial reads are refused anyway (§5.1).

**Serializable transactions.**

- Reads in a serializable transaction are strict (§4.4): a cell whose
  effective value cannot be established from what the device holds
  (§4.4) fails the read with `merge-pending`.
- A resolution adds no version, so one accepted between a transaction's
  read and its commit never causes a `SerializationConflict` (SPEC 3 §3.7),
  as a plaintext merged value is fixed at accept time. Predicate and
  aggregate reads over encrypted columns are refused already (§4.5).
- Serializable writes never reach the merge path, so they never create
  marks: a serializable write whose row has an accepted version its writer
  never saw is refused (SPEC 3 §3.7, `INV-TX-20`).
- No resolution joins an application transaction: a client that needs to
  resolve inside one does so in a separate commit after it commits.
- Derivation inside a transaction uses the marks, resolutions and inputs
  visible at its snapshot. A resolution arriving later does not change the
  derived plaintext, so snapshot reads stay stable (SPEC 3 `INV-TX-14`).
  A read that cannot derive a mark takes its stored resolution, wherever
  its cut lies: the stored resolution wins, and such a read had shown no
  other value for the cell.

**Branches.**

- Marks, refs and resolutions are per branch,
  `(tableId, branch, rowId, columnId, at)`. A resolution is authorised against
  the target row on the mark's branch.
- An inherited cell's effective value is the base branch's. A client that
  may update the branch row but not the base row derives it but cannot
  resolve it: the mark belongs to the base row.
- A draft write of another column copies the row with the text cell as
  stored; its origin stays on the base branch, the effective value is
  unchanged and the branch gets no mark.
- A draft write of the pending column edits the effective value
  (`INV-E2EE-MERGE-3`). Core decides it over the inherited merge base, as
  for plaintext: a merge gives a mark on the branch, whose refs may name the
  base branch (`Effective(base branch, B)`); otherwise the value stands as
  sent.
- A base-branch mark resolved after the branch copied the row shows on the
  branch, since the origin is still the base version.
- A frozen base copies as of its cut. A mark at or before the cut has one
  effective value whenever its resolution arrives, so reads at the cut are
  stable.
- A text edit (`editedFrom`) through a branch view applies to the value the
  view shows (SPEC 19 §19.12), which is the effective value and may be a
  pending base-branch cell: the writer's store merges the edit locally over
  that effective value, then encrypts it, and Core decides the write as any
  other write of the column above.

**Relays and shards.** Relays decide nothing: only the authority records
marks and decides resolution inserts, as only the authority merges today.
Relays forward resolutions upstream and fan out the authority's mark and
resolution rows like any rows, and a relay's own replica shows pending cells
as any replica does. A replica with no upstream is the authority for its
sessions and applies these rules. Mark, copy and resolution rows are
placed by the **target** row's key, not their own: the engine names a
merge row's placement as the target row (`(tableId, rowId)`, by its stored
table; `ShardRole::placement`), so a cross-shard part that inserts one
holds the target row and waits behind a part holding it, and a gateway
routes it to the shard owning the target row, whose authority decides it.
Placement and moving with the ownership key follow from that key: when the
target row's ownership key changes, its marks, copies and resolutions move
with it (SPEC 15 `INV-SHARD-7`). The move itself belongs to the gateway,
outside this repository (SPEC 15 §15.3). A
branch mark whose refs name the base branch may need inputs held by another
shard, which `FetchMergeInputs` reaches as other cross-shard evidence is
reached (SPEC 15 `INV-SHARD-13`).

**Equivalence with plaintext.** Core's decision and input selection are the
same code over the same metadata; the merge function is pure, pinned and
identical on every platform; seq order is unchanged. Each version's
effective value is that function applied to the effective values before it,
which by induction over seq per cell equals what plaintext Core stores, and
no read returns anything else (`INV-E2EE-MERGE-3`). The allowed differences:
the merge runs on clients, not before fan-out; readers may briefly see a row
`merge-pending` while they fetch inputs; unreadable cells (impossible in
plaintext) resolve `unreadable`; and Core offers no splices.

**Determinism.** Every platform runs the one Rust `jazz-text` merge:
natively, in WASM and through `jazz-ffi`; none reimplements it. The merge
path has no platform-dependent input: Jazz's own Unicode and word tables,
no normalisation (values merge as their stored UTF-8 bytes), no floating
point, no hash-map iteration order on the result path, work counts, and
any arithmetic combining several values' lengths, in `u64`; indices bounded
by a single value's length may be `usize`; and no fallback that depends on
stack depth, allocation failure or time. Each `MERGE_FN` has a frozen
conformance corpus, `fixtures/text_merge_vectors_v<MERGE_FN>.json`, that
every shipped artifact reproduces in CI, as the sync wire corpus is checked
(`jazz::sync_wire_corpus`). A change that alters any vector's result is a
new `MERGE_FN`. Every `MERGE_FN` also gives back the write as sent when
the held value is the base, `merge(x, x, y) = y` byte for byte, within the
budget: Core's decision takes the fast path there (SPEC 4 §4.3), so a
version that broke it would change what a merge yields. A property test
checks it over each version's corpus and a fuzzer, and fails on any merge
that reaches the budget instead. A version stays implemented while any deployed app pins it.

## 6. Private local state

### 6.1 Store

Private state is kept in a store separate from authentication storage. Per
scope `Dₐ(account)` it holds one device document and one held-key document
per **space root** the device holds keys for. Held keys are kept per root, not per address, so the key of a
lost or refused root under repair (§3.2) and the keys of the address's real
root are durable side by side. Storing a key rewrites only that root's
document:

```text
device document:
{ "format": "jazz-e2ee-local-devices-v3",
  "devices": [ { scope, id, mechanism, version, publicKey, privateKey,
                 signingMechanism, signingVersion,
                 signingPublicKey, signingPrivateKey, approval } … ] }

approval (the device's approval nonce, §2.2):
{ "format": "jazz-e2ee-approval-nonce-v1", commitment, nonce }
  until the device answers a challenge, then
{ "format": "jazz-e2ee-approval-nonce-v1", commitment, "spent": true }

held-key document (one per space root):
{ "format": "jazz-e2ee-held-space-v1", "revision": n,
  "lineage": <lineage record>, "keys": [ held-key record … ],
  "verification"?: [depth, tag] }

```

A device of an app with encrypted text columns also keeps a
`merge-annotations` document: the merge annotations its upstream sent
(SPEC 8 §8.4.1), so after a restart, offline too, it knows which of its
cells are pending (§5.7). It is the binary encoding
`jazz-e2ee-merge-annotations-v1` (the magic `JE2A`, version `01`, a
count, then per annotation its table, row, branch key, image seq, column
and origin, as pinned in `jazz-e2ee-client`), kept only as the platform's
protected blob like the private keys, and read with the scope's other
documents. A document of another version is skipped and reported; the
device then asks its upstream for the annotations again.

`devices` holds at most one device, the one of the document's scope. An
unknown format is refused and never overwritten. The document is canonical
JSON (§6.2), bytes as arrays. `commitment` is the request's
`nonceCommitment`; `nonce`, like the private keys, is stored only as the
platform's protected blob (below). Before a device reveals its nonce in a
proof (§2.5, §2.9), the runtime rewrites the document with `spent` and no
nonce, and waits for the store to confirm it; a device whose document says
`spent` refuses every challenge. A copy of the store made before that is
bound to the platform's protection like the private keys: where the
protection does not travel with a copy (below), neither does the nonce.

Device private keys are never stored in the clear:

- **Browser:** each private key is wrapped with a non-extractable WebCrypto
  key kept in IndexedDB; scripts can use the wrapping key through WebCrypto but
  cannot export it.
- **Apple platforms:** Keychain. **Android:** Android Keystore.
- **Other platforms:** app-supplied secure storage.

### 6.2 Held-key records

Each held-key document stores the space's root and lineage once, and one
small record, which refers to it by depth, per held version whose key the
load cannot derive again from a deeper record (below):

```text
lineage record:
{ format: "jazz-e2ee-held-lineage-v1",
  binding: { application: Dₐ(self), device: deviceId, keys: <device hash> },
  root: <space root row, bytes as arrays>,
  successors: [ <space successor row>, … ],
  signature: [..] }

held-key record (at most one per epoch):
{ format: "jazz-e2ee-held-key-v3",
  binding: { application: Dₐ(self), device: deviceId, keys: <device hash> },
  rootId, epochId, depth: "<decimal>",
  prefix: <lineage prefix hash>,
  unpublished?: { transaction: "<durable transaction identity>" },
  refused?: true,
  envelope: [..], signature: [..] }
```

`canonical` sorts object keys by code unit, drops undefined, and
encodes bytes as arrays and big integers as decimal strings; `B(f, x) =
UTF8(json(canonical([f, x])))` with `f` the record's format. `sha256hex` is
the lowercase hex of SHA-256. `<device hash>` is
`sha256hex(B("jazz-e2ee-held-device-v1", [publicKey, signingPublicKey,
envelopeMechanism, signingMechanism]))`, the two public keys as their raw
bytes (as in the device document) and each mechanism written as the object
`{ "id": <mechanism id>, "version": <version> }`. `root` is the space root
row and each of `successors` a space successor row, each a JSON object whose
fields are the row's columns as named in §1.3 plus `id` for its row ID,
`version` a number; the creator's domain is derived from `creatorAccountId`
as elsewhere. `successors` are the accepted successor rows from the root's
epoch onward in chain order, as far as the deepest held epoch, appended as
deeper keys are kept. A held-key record names its exact `epochId`, its
`depth` (§5.2) and the hash of the lineage prefix up to it,
`<lineage prefix hash>` = `sha256hex(B("jazz-e2ee-held-prefix-v1", [root,
[s₁, …, s_depth]]))`, where the list holds exactly the first `depth`
successors in chain order (at depth 0, the root and an empty list). `signature`, `envelope` and every bytes
column of a stored row are complete common envelopes (§0), stored as byte
arrays. The lineage record is signed by the device over `B(format, record
without signature)`.
A key is sealed to the device: `envelope = seal(device.pub, B(format, body),
K)` with `body` the record without envelope and signature; then `signature =
sign(device.signingKey, B(format, body + envelope))`. The lineage grows
linearly with the number of epochs; for a chain of ordinary rotations the
records do not (below). The store may split documents further.

On load, the lineage record is accepted only if its binding matches the
current device, its signature verifies, the root decodes and is a root of
its address, and `successors` is a chain (each successor's
`predecessor` is the previous epoch, starting at the root's epoch, epochs
unused). A held-key record is accepted only if: its binding matches; its
signature verifies; `rootId` is the lineage's root; `depth` is at most the
lineage length, `prefix` equals the hash of the lineage prefix of that depth
and `epochId` is the epoch at that depth (the root's at depth 0); the
envelope opens; and the marker of `epochId` is valid for the opened key: the
root's `verification` at depth 0, otherwise the `verification` of the
successor at that depth (both `X("verification", "", epochId)` under the
creator's domain, §3.1). The signatures and author activity of the lineage
were checked when the key was acquired (§3.3); the device's own
signatures protect them since. A record that fails is skipped and reported,
never fatal to the read (§4.2); a failed lineage record skips the space's
keys and the space is acquired again. When the device rewrites the document,
a held-key record skipped as unsupported is carried over unchanged, since it
may hold a key only this device has, such as a `refused` key written by a
newer client; a record that failed any other check may be dropped.

**Derived keys.** After the records are checked, the load derives keys
downwards. From each held key, deepest first, the `history` of the
successor at that depth unwraps the key of its `historyEpochId` (§3.3),
which is held as published if that version's marker is valid for it; the
walk continues from the key it reaches. A key held from a record is kept,
never replaced by a derived one. A depth whose record was skipped as
unsupported never holds a derived key, since that record may mark the key
refused; the walk continues below it with the derived key. A link that
does not unwrap, a marker that fails, or a mechanism this client lacks
ends that walk only, and is not reported as a rejection. When the device
writes the document, it leaves out the record of a key only if the same
walk, from the records it writes that its own load holds, reproduces that exact key and the key is
published. So a version no link reaches (skipped by a recovery rotation,
§3.5), the keys below a link that does not open, the keys below a record
whose marker is of a mechanism this client lacks, unpublished and refused
keys, and the depth of a carried record keep their records. A runtime that does not derive holds the keys
that have records, and obtains the others at its next acquisition: until
it has been online, it cannot open cells under the versions left out.
A runtime that lacks a key-wrap mechanism the saving runtime had is in the
same position for the keys below a link of that mechanism: its walk ends
there, so until it has been online it cannot open cells under them.

The optional `verification` field records the inclusive depth through
which the device checked a consecutive run of published keys, stored or
derived, starting at
the shallowest key held: a member who joined after rotations holds nothing
below that key. For the built-in Ed25519 device signing mechanism, let `k`
be BLAKE2b-256 keyed with the device's 32-byte signing seed over
`UTF8("jazz.e2ee.held-document-authentication.v1") ‖ 00`. The tag is
BLAKE2b-256 keyed with `k` over `u64be(depth) ‖ body`, where `body` is the
exact canonical document bytes without the verification field and without
the final right brace. Depth is a JSON number and the 32-byte tag is a JSON
byte array. A device whose signer holds no seed writes no verification
field.

If the tag verifies, the device does not check the lineage signature
again: the tag covers the exact bytes it was written over, and the device
writes it only after that signature verified. It still checks the
lineage's binding, that its root decodes and is a root of its address, and
that its successors chain from the root's epoch with no epoch repeated; a
lineage whose signing mechanism the registry no longer routes is still
unsupported. It also still opens the envelopes and checks for a supported
marker mechanism. At covered depths it can reuse the prior check of each
key record signature, prefix and epoch marker. A missing or failed tag
uses all the per-record checks above, so damage to one record does not
discard the others. Each save of
an advanced depth names the store revision of the bytes checked. A save
that fails or loses a race may be tried on the next reopen. A new or
changed key must pass the per-record checks on its first reopen: keeping
one at or below the stored depth lowers the depth below it, and a gap,
refused key or unpublished key ends the run. Reset and recovery clear the
stored depth when the device retains its keys. Wipe and re-enrolment
remove the document with the device. Sign-out keeps the depth when it
keeps the held keys.

`jazz-e2ee-held-space-v1` has not been released, so the optional
`verification` field was added to it in place rather than under a new
format name. Once it ships, a further change to the document's encoding
takes a new format name, as below. The lineage and held-key record bytes
and the sync protocol are unchanged. Byte fixtures pin a document with the
field (`content/store.rs`, `content/fixtures/`). Leaving out derivable
records changes which records a document holds, not its encoding, so it
keeps the format name: a runtime that does not derive loads such a
document, and a fixture pins one.

Unsupported here means a record of this format whose envelope or signature
uses a mechanism this client lacks. A newer client that changes the
record's encoding uses a new document format, which older clients refuse
and never overwrite (§6.1); a record of this format that does not decode
is malformed and may be dropped. Nothing in either record depends on the
application schema, so a schema update never invalidates held keys; the cell
context binds table, column and type (§4.1). Keeping a key replaces any
record of the same device, root and epoch. `unpublished` is present only for
a space creation not yet accepted (§5.4), carries the creation's durable
transaction identity for reconciliation after a restart, and is removed by
rewriting the record. `refused` marks the key of a refused or lost creation
(§3.2, §5.4): it is kept for good, is never chosen for a write (§5.2), and
still opens the cells this device wrote under it. The lineage records also
give the runtime its epoch-to-space lookup, which tells a `stale-space` cell
(§4.3) by its epoch.

**Held-chain records.** Beside each held-key document, a device keeps one
held-chain record per space root, in a document of its own
(`chain-<rootId>`), signed like a floor record (§6.3a): how far it verified
that space's chain (§3.3, "Resuming from a verified prefix").

```text
{ format: "jazz-e2ee-held-chain-v1",
  binding: { application: Dₐ(self), device: deviceId, keys: <device hash> },
  rootId, depth: "<decimal>", prefix: <lineage prefix hash>,
  positions: [ "<decimal>", … ], mechanisms: [ { id, version }, … ],
  stage: { current: <stage>, earlier: [ { stage: <stage>, until: "<decimal>" }, … ] },
  signature: [..] }

<stage>: { name: "accept" }
       | { name: "unpublished-only", from: "<decimal>" }
       | { name: "refuse", unpublishedFrom: "<decimal>", from: "<decimal>" }
```

`prefix` is the lineage prefix hash of the root and the first `depth`
successors of the held lineage, `positions` the position of the root and of
each of them, `mechanisms` the signing mechanisms the reader routed, by
ID then version, and `stage` the stages it replayed accounts under (§2.13):
the current one and the earlier ones, oldest first, cuts as the accepted
positions the client applies them from. A device uses a record only if its binding is this
device's, its signature verifies, the held lineage has root `rootId` and
its first `depth` successors hash to `prefix`, and the positions strictly
increase, one per version; a longer held lineage is fine (a runtime that
does not write records may have extended it). A record that fails is
skipped and reported, and the next acquisition replays in full and writes
a new one. One that passes binding, signature and root but is deeper than
the held lineage was written by another runtime of the device: it is kept
and checked again later. After each acquisition the device writes a record
as deep as the held lineage the chain shows, only when deeper than the
record kept, or as deep when that record names other signing mechanisms
or stages: a record is never replaced by a shallower one. It writes none
while the core has not sent its stage (the client then reads under
`accept`, provisionally), nor when the stages the read checked the chain
under are not the core's when the record is written. A record the store
does not take (a failed save, or saves that keep meeting another
writer's) fails nothing: it is reported as a `skipped-record` of its
`chain-<rootId>` document, the acquisition keeps what it read, and the
next one replays in full. Any other failure to make the record (signing,
encoding) fails the acquisition, as other local failures do. A record that names another format is a newer runtime's and is
never overwritten (§6.1); one that is not JSON or names no format is
damaged, skipped and written over like one that fails its checks. A byte fixture pins the encoding
(`content/fixtures/held-chain-v1.json`). The held-key document is
unchanged, and a runtime that loads only held-key and floor documents never
reads the record.

### 6.3 Binding

All private records are bound to the application id, the environment and the
account (`Dₐ(account)`), not to the server URL. One install pointed at two
datasets with the same application id and environment shares device keys and
held keys.

### 6.3a Floors

The runtime persists, next to the held-key documents of each scope `Dₐ(self)`,
a **floor** for every account whose state it has verified: the cut,
generation, canonical root of that generation and its device's keys, and
current epoch with its position (§2.4, "Floors"), for the device's own account and for every
account it replays (authors, delivery recipients). Spaces have no floor: a
space's state comes from the server, which E2EE does not protect against
(§8). A device does record how far it verified each space's chain (§6.2,
held-chain records) and refuses a later chain that forks from it (§3.3).

Each floor is signed by the device like a lineage record (`B(format, …)`,
format `jazz-e2ee-floor-v1`) and advances only forward, after a verification
at a newer cut:

```text
{ format: "jazz-e2ee-floor-v1",
  binding: { application: Dₐ(self), device: deviceId, keys: <device hash> },
  account, through: "<decimal>", generation: "<decimal>", rootId,
  rootKeys: { publicKey, mechanism, version,
              signingPublicKey, signingMechanism, signingVersion },
  epochId, epochPosition: "<decimal>", activeDevice?, signature: [..] }
```

A floor record is accepted on load only if its binding is the current
device's, `account` is the account it is stored for, and its signature
verifies; one that fails is skipped and reported, like a held-key record. Every later read is checked against the floor before its
state is used: older evidence (an earlier cut, a lower generation, a chain
that no longer reaches the floor's epoch) is refused with `stale-state`, and
the runtime reads again; it never decrypts, writes or delivers with the older
state. A device that drops its own verified account on a refused read verifies
it again by itself, also when that check is refused in turn, and the background
pass (§3.4) goes on acquiring the keys that read left out, each with a back-off,
until the evidence is current. An account whose chain no longer contains the floor's root is
`root-not-mine`, and an own-account floor whose device is no longer active is
`device-no-longer-active` (§2.4). Floors are wiped with the held keys (§6.4).
Protection starts at the device's first observation of each account:
before it, the device has nothing to compare with (§8).

### 6.4 Wipe rules

- Sign-out releases the departing runtime’s held keys in memory after draining
  pending private-store writes. Saved device and held-key records survive a
  normal sign-out, so a later offline sign-in can read. See the
  [shutdown test](../../jazz-e2ee-client/tests/signout_memory.rs#L23).
- With `clearOnSignOut`, the **last tab out** removes the account's device
  record and every held key bound to it (for a device-account store, together with
  the store's deletion). A tab that signs out while another holds the store
  keeps them. The wipe deletes the client's core storage first and the
  private E2EE records second. If the second step fails, sign-out reports an
  unfinished wipe. With the memory driver, sign-out closes the in-memory
  replica and still wipes the saved private E2EE records. See
  the [driver check](../../../packages/jazz-tools/src/session/create-jazz-session.ts#L318)
  and [browser sign-out tests](../../../packages/jazz-tools/tests/browser/encryption.server.test.ts#L647).
- Browser `deleteClientStorage` deletes the active namespace’s database and
  invalidates its live handles. The session’s opted-in sign-out path separately
  wipes the private store. On native, `deleteClientStorage`
  (`Jazz::delete_client_storage` in Rust) closes the client and deletes the
  local database if it is persistent. The private records survive, so the
  client can decrypt after reopening and syncing. Storage deletion is local.
  See the [browser reset](../../../packages/jazz-tools/src/runtime/connection-manager/browser-connection-manager.ts#L684)
  and the [native deletion test](../../jazz-app/tests/encryption.rs#L411-L428).
- Access changes never remove held keys. Records are removed only by
  sign-out wipe, account change wipe, device removal, re-enrolment after
  `device-no-longer-active` (§2.4, "Floors": the account's device record,
  held keys and floors) and explicit deletion. A refused or lost creation's
  key is kept (§3.2). A wiped store is never recreated by a late operation.
- A held-key document is rewritten only when what it stores changes, so a
  save no longer notices another runtime's wipe on every acquisition.
  Instead, every acquisition, whatever its outcome, and every grant of a
  held or current key to a write without one (a write retry, a host
  write's fallback, `retryWithCurrentKey`) first reads the device
  document. Gone, or holding another device, the runtime closes and drops
  its secrets, as a save into the wiped store would. A device document of
  a format this runtime does not read (a newer runtime's) is its device's
  only while the scope is the incarnation the runtime opened (§6.1): a
  newer runtime that wiped the store and enrolled again made a new one. A
  host write's fallback, which runs at its deadline, gives the read two
  seconds; a store that does not answer by then gets the grant, and a wipe
  is noticed at the next read or save. The read waits behind the
  runtime's other store operations, so a store busy past the deadline
  (a slow save) would otherwise fail the write; the grant keeps it going.
  A wipe by another runtime while this one's store does not answer can
  therefore let that one write be sealed under the wiped device's key.
- Since a keep that changes nothing writes nothing, a runtime no longer
  takes another runtime's changes to a held-key document (records of a
  newer format it carries, the removal counter, keys it stored) at every
  acquisition; it takes them at its next save of that document, which
  meets the other runtime's revision, reads the document again and keeps
  both (§6.2). Nothing is lost: the store holds both runtimes' changes,
  and until then this runtime only holds less of them in memory. A
  `refused` mark is set only on a refused or lost creation's key, under
  that creation's own root, by the runtime that settles it; an
  acquisition keeps the chain's root, never that one.
- The runtime preserves the document's stored removal counter when it
  [loads](../../jazz-e2ee-client/src/client.rs#L395-L400) and
  [rewrites](../../jazz-e2ee-client/src/client.rs#L751-L761) held keys. A local
  [wipe](../../jazz-e2ee-client/src/client.rs#L944-L949) clears secrets in memory
  and deletes the store scope. The online client
  [settles missing keys after a read](../../jazz-e2ee-client/src/spaces/mod.rs#L1065)
  and refreshes reads when it obtains a key. Space membership removal relies on
  row permissions and key rotation (§3.5).

## 7. Failure taxonomy

Every operation keeps its original error. Publication errors carry the
original record IDs and, when the refusal has a specific cause, that cause's
code (for example `recovery-root-mismatch`); a specific failure is never
flattened into a bare `refused`. The data-error codes are exactly
`key-unavailable`, `key-pending`, `space-pending`, `unsupported-format`,
`invalid-ciphertext`, `empty-cell`, `stale-space`, `merge-pending` and
`encryption-failed`. `merge-fallback` (a text merge exceeded its budget, so
the value stands as sent), `merge-mismatch` (a stored resolution differs
from the local recomputation) and `merge-resolution-unreadable` (a stored
resolution does not decrypt, so the mark is derived from its inputs) are diagnostics of text merges (§5.7), not
data errors. The encryption status events (not data errors) are
`account-reset` (§2.11), `invalid-delivery` (§3.4), `broken-history` (§3.4),
`chain-fork` (§3.3),
`conflicting-account-key` and `unsupported-account-key` (§2.12), `undeliverable-member` (§3.4), `row-unreadable-to-others`, `unchecked-space-key` and `writes-wait-for-space-key` (§3.2) and `space-over-member-limit` (§3.8). Account roots that do not count are reported with
`root-malformed`, `root-foreign-account`, `root-key-mismatch`,
`root-device-keys-missing`, `root-signature-invalid`, `root-kind-mismatch`
or `root-unchained` (§2.4 step 1); they never fail replay.
`conflicting-roots` of generation 0 (§2.4 step 1) makes the account
permanently unusable for E2EE (the remedy is a new account) and is surfaced
as a security alert, like `root-not-mine`. `root-not-mine` (§2.4) is a security alert
the SDK surfaces to the user: the account's root is not the one its own
devices know. `device-no-longer-active` (§2.4, "Floors") is not an alert:
this device was removed or the account was reset without it; the device
wipes its E2EE state for the account and enrols again. `stale-state` (§2.4, "Floors") refuses evidence older than
state the device already verified.

| Outcome                     | Codes                                                                                                                                                                                            | Must                                                                                                                        | Must not                                                                                       |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| Device approval pending     | None                                                                                                                                                                                             | Show "waiting for approval or keys"; complete approval or recovery                                                          | Re-approve, or treat the account as signed out                                                 |
| Key pending                 | `key-pending`                                                                                                                                                                                    | Report the space `key-pending`; acquire the key (reads that wait: within their bound first, §4.6) and add the rows          | Poll, fail the read, or report each row `key-unavailable`                                      |
| Merge pending               | `merge-pending`                                                                                                                                                                                  | Leave the row out and fetch the inputs (ordinary reads), or fail (strict reads); derive and return the row once they arrive | Return the value as sent                                                                       |
| Key unavailable             | `key-unavailable`                                                                                                                                                                                | Return what held keys decrypt; report the rest                                                                              | Write plaintext, or wait for a delivery                                                        |
| Space pending               | `space-pending`                                                                                                                                                                                  | Hold the write (§5.4); report the read; watch for the root (§3.2)                                                           | Retry a refused creation automatically in the same run, or write plaintext                     |
| Stale space                 | `stale-space`                                                                                                                                                                                    | Report; return the row                                                                                                      | Report it as `invalid-ciphertext`                                                              |
| Permission refusal          | Publication outcome `refused`, with its specific code                                                                                                                                            | Report; reflect in local state                                                                                              | Treat key possession as overriding it                                                          |
| Authentication failure      | `invalid-ciphertext`                                                                                                                                                                             | Leave the row out (ordinary reads) or fail (strict reads)                                                                   | Return unverified plaintext                                                                    |
| Unsupported format          | `unsupported-format`                                                                                                                                                                             | Report                                                                                                                      | Treat as invalid ciphertext                                                                    |
| Encryption failed           | `encryption-failed`                                                                                                                                                                              | Fail the write                                                                                                              | Submit plaintext                                                                               |
| Provider failure            | The mechanism's `CryptoFailure` (distinct from `InvalidCiphertext`, `InvalidInput`, `NoKeyForMechanism` and a `false` verification), and a writer's failure to read back output it just produced | Fail the operation loudly; preserve the error                                                                               | Report it as key unavailable, corrupted ciphertext or an invalid proof; try the next candidate |
| Unsupported capability      | `ledger-version`, `signing-mechanism`, `signing-version`, `account-key-envelope`                                                                                                                 | Leave the dependent state unresolved                                                                                        | Treat the record as invalid                                                                    |
| Chain fork                  | `chain-fork`                                                                                                                                                                                     | Report once per space, depth and shown version; refuse that space only; keep the held keys and the record                   | Use the read, or adopt the shown chain without a wipe                                          |
| Intrinsic contradiction     | `conflicting-roots`, `conflicting-device-keys`, `missing-root-key`, `missing-signer-key`                                                                                                         | Fail current replay; skip only a candidate decided at a fixed signed cutoff                                                 | Pick one of the conflicting rows                                                               |
| Unknown publication outcome | Publication outcome `unknown`                                                                                                                                                                    | Reconcile the original operation by its record IDs                                                                          | Resubmit blindly or replay a callback or source                                                |
| Recovery failures           | `recovery-root-mismatch`, `recovery-delivery-missing`, `recovery-delivery-unusable`                                                                                                              | Only candidate failures permit trying another delivery                                                                      | Attach private material to the error                                                           |
| Unsupported shape           | An unsupported-query error naming the operation                                                                                                                                                  | Name the operation                                                                                                          | Fall back to a scan                                                                            |
| Timeout / cancellation      | Timeout, cancellation                                                                                                                                                                            | Erase owned secrets; stop unsubmitted work                                                                                  | Claim a submitted operation failed                                                             |

Publication stages: account `request`, `bootstrap`, `challenge`, `proof`,
`approval`, `account-rotation`, `account-key`, `recovery-root`,
`recovery-delivery`, `account-reset`; space `create`, `rotate`,
`delivery`, `write`.

`conflicting-account-key` is a report, not a contradiction: a valid sealing
key record of the device's own account that does not derive from the
account key is reported (§2.12). The device does not ignore the record: it
stays the account's selected sealing key, which other senders keep sealing
to (Limits, below), and deliveries sealed to it are reported against it.
The device's own envelopes do not use it: a root's or successor's envelope
for the author's account is sealed to the key the account key derives
(`seal_to_self`, `crates/jazz-e2ee/src/protocol/space/build.rs`), even when
the non-derived record is the first valid one
(`a_root_self_envelope_skips_an_earlier_non_derived_sealing_key`). The app
event includes `recordId`, `signerId` and `epochId` and is deduplicated by
record.
See the [account verification test](../../jazz-e2ee-client/tests/accounts.rs#L110).

The missing-key contradictions: `missing-root-key` (an accepted account
root names a device with no published device keys, §1.2),
and `missing-signer-key` (a signer that is active at a signed record's
position has none). Replay cannot verify such records and fails closed. An
approval whose device has no keys is not a contradiction: it cannot be
verified, and is skipped (§2.4 step 2).

Serialization and transaction conflicts are retried internally only by
operations that are safe to repeat because they re-read their evidence and
stage fresh rows: the runtime's own publications (space creation outside an
application transaction, rotation, deliveries and the repair of refused or
lost creations, §3.2), and a staging call retried after "needs key" before submission
(§5.6). Application transaction conflicts go back to the caller. Unknown
publication outcomes are reconciled by transaction identity while the call is
alive. A reset waits for its transaction’s global acknowledgement. After a
process restart, the client replays the account at the authority. If the
reset committed, the requesting device is active in the new generation and
can continue. If it still awaits approval, the user can request a reset again. The thin
browser callback rerun in §5.6 applies only to a refusal before commit.

Refusal codes:

| Code                               | Refusal                                                                                                                                                                                                      |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `account-has-history`              | Bootstrap found existing account evidence (§2.3).                                                                                                                                                            |
| `device-keys-mismatch`             | The device's keys do not match its accepted request.                                                                                                                                                         |
| `no-device-request`                | Bootstrap or reset found no request (or more than one) for this device (§2.3, §2.11).                                                                                                                        |
| `reset-device-active`              | An account reset by a device that is still active in the current generation (§2.11).                                                                                                                         |
| `device-not-active`                | The acting device is not an active device of the account.                                                                                                                                                    |
| `device-removed`                   | The device was removed and needs a new device ID.                                                                                                                                                            |
| `stale-challenge`                  | The challenge is unknown, for another device, or not of the current account epoch (§2.5).                                                                                                                    |
| `invalid-possession-proof`         | The requesting device's possession proof failed (§2.5).                                                                                                                                                      |
| `invalid-challenge`                | A challenge not signed, over the requesting device's own keys, by an active device of the account (§2.5).                                                                                                    |
| `target-not-active`                | The device or recovery root to remove or retire is not active (§2.8).                                                                                                                                        |
| `self-removal`                     | A device tried to remove itself; another active device must remove it (§2.8).                                                                                                                                |
| `no-other-device`                  | A removal request with no other active device to complete it (§2.8).                                                                                                                                         |
| `device-account-root-required`     | Retiring the device account's own recovery root would prevent recovery with its account secret (§2.9).                                                                                                       |
| `device-account-secret-required`   | A linked device needs the account secret to distinguish other derived roots from the device account's own (§2.9).                                                                                            |
| `unsupported-recipient`            | A recipient device, recovery root or account has no key of the selected mechanism (§0, §2.12).                                                                                                               |
| `account-reset-not-allowed`        | An account reset by a device-account session, or where the application has not enabled `allowAccountReset` (§2.11).                                                                                          |
| `space-pending`                    | A write offline with competing roots before a chain read (§5.2). One after a refused creation waits instead (§5.4).                                                                                          |
| `space-create-refused`             | The authority refused the root itself, staged with a write (§3.2); only that transaction fails, and the device stops automatic creation of the space.                                                        |
| `rotation-needs-key`               | No confirmed current key, or no held version for recovery (§3.5). Ordinary rotation returns zero when an active member confirms the space has no root.                                                       |
| `no-account`                       | The device has no verified account, including a device awaiting approval that asks to rotate a space (§3.5), and one that checks its account again after a read failed: the message then names that failure. |
| `not-a-member`                     | The account asking to rotate the space has no current member row (§3.5).                                                                                                                                     |
| `device-account-identity-mismatch` | A device-account root written with an identity whose key does not derive the account ID (§2.3).                                                                                                              |
| `authorization-denied`             | Jazz's permission refusal. For a resolution: the session fails the target row's update policy for the column (§1.4 R20, §5.7), checked first.                                                                |
| `no-such-pending`                  | A resolution of a mark that does not exist (§5.7).                                                                                                                                                           |
| `already-resolved`                 | A resolution of a mark that already has one; the resolver adopts the stored one (§5.7).                                                                                                                      |
| `stale-inputs`                     | A resolution whose inputs digest differs from the mark's (§5.7).                                                                                                                                             |
| `malformed`                        | A resolution whose value is missing for `merged`, present for `unreadable`, or not a framed cell record (§5.7).                                                                                              |

## 8. Security properties and limits

**Trust boundary.** Jazz permissions alone decide who may read a space: its
member rows, from which the space row's read rule must come (R13), the
space row's update rule, which is the rule for who manages members (anyone
who may update the space row may add any account, §1.5), and the space
row's creator, who may add itself in the transaction that creates the
row (R12). E2EE protects content against
ciphertext leaking outside Jazz: a leaked database or backup, a copied
replica, or an operator who reads storage. It does not protect against a
server, an operator or a permission bug that adds a member row (that
account then receives the keys, §3.4), nor against a compromised login
(whoever signs in as an account with an active device, or resets an app
account, is that account).

Properties:

- Only devices that obtained a version's key can read cells of that version.
  Cells and streams are bound to application, environment, space, table,
  row, column, version and logical type; moving ciphertext between any of
  these fails authentication. Equality tokens are bound to the same
  coordinates except the row, by design: equal values of one column and
  version match across rows ([equality format](E2EE_EQUALITY_FORMAT.md),
  Context).
- Signed records (device-account roots, public device approvals,
  account successors, recovery roots, account sealing keys, private
  approvals and device proofs, space roots and successors) are signed by
  their author device and replayed in accepted order; forged or reordered
  records are skipped, contradictions fail closed. The approving device
  also signs its challenge. The requesting device verifies the signature
  before answering, as specified in [§2.5](#25-device-approval-by-challenge-and-response)
  and exercised by the [challenge verification test](../../jazz-e2ee/tests/protocol_account.rs#L2289).
  The unsigned records are `app` account roots (trusted on first use, below),
  account identities and every envelope record (device, recovery, successor
  and space deliveries). They are authenticated
  by Jazz authorship (`$createdBy`) and by the markers and chains their keys
  must verify against. A delivered key is used only after
  it authenticates against its version's marker and the signed chain (§3.3).
- **Removal excludes from later keys, if the server enforces permissions.**
  Once an account has no member row and the space has rotated, honest
  members' clients deliver it no later version, and the server refuses any
  delivery to it (R17), so it cannot decrypt content written under later
  versions. Member rows are not signed: this holds only while the server
  enforces the derived policies (trust boundary above).
- Unsupported or unverifiable evidence is never treated as invalid, and
  provider errors are never treated as proof of invalidity.
- Error messages carry fixed text and public coordinates, never plaintext,
  keys or provider diagnostics.

Limits:

- **A device checks only what follows the chain it verified.** A device
  resuming from its record (§3.3) does not read successors naming a
  recorded version other than the last, so a server that changes or adds
  such successors, keeping the root and the last recorded successor, is
  not noticed by that device; a device verifying from scratch sees the
  change. Nor are recorded rows judged again: an account's kind is decided
  over its whole history (§2.4), so a valid `device-account` root shown
  later for an account with `app` roots would make a fresh replay drop a
  successor its devices signed, which a resuming device keeps. Only a
  server that breaks R6 shows that, and such a server can already sign as
  the account. Successors that need not be valid, chained from the
  recorded version, can push a device past its 16 predecessor reads; it
  then replays in full, as without a record.
- **A bad sealing key record works until its signer is removed.** Senders
  cannot check derivation (§2.12), so while a non-derived record of an
  account is the first valid one, they keep sealing to it, and a correct
  later record does not replace it. In that window a delivery that was
  deliberately broken is also attributed to the record, not to its sender.
  Removing the signing device ends the window.
- **A copy of an unapproved device's store can answer one more challenge.**
  A copy of an unapproved device's store taken while its protection travels
  with it (an app-supplied file protector, a VM snapshot) can answer one more
  challenge with an already revealed nonce, which lets a server that
  substitutes keys pass the approval code for that one approval. Where the
  protection is bound to the device, a copy opens nothing and answers none
  (§2.5, §6.1).
- **Older clients may miss a removal.** A client that cannot read a
  member's account history (a newer format) does not rotate when that
  member's device is removed, and does not deliver to it (§3.4). Clients
  that can read it do. If every updater of a space runs such an older
  client, the space is not rotated for that removal until one updates.
- **A client that cannot read a key change keeps sealing under the key it
  holds.** A client that cannot read a newer successor of a space (a newer
  format, or a signing mechanism it lacks) seals new content under the
  newest key it holds; a held key neither permits nor forbids a write
  (§5.1). If that successor rotated the key away from a removed member, the
  removed member may read the content such a client writes until the client
  updates.
- **Removal is detected from member rows; rotation is lazy.** Deleting a
  member's rows marks the space as needing rotation (§3.5); no `rotate`
  call is needed. The new key is made before the next encrypted write by an
  updater, or at once by an explicit `rotate`. Until then, content written
  by members (and by updaters offline) stays under a key the removed account
  holds; Jazz stops sending it rows, but a database leak would expose that
  content to it. Developer documentation recommends that removal UIs call
  `rotate` right after removing a member (§3.5).
- **Managing members is updating the space row.** Every session that may
  update the space row may add any account as a member and remove any
  member (R12). An application cannot let members edit the space row
  without also letting them manage members; such fields belong in another
  table (§1.5).
- **A member row written later re-adds the account.** Removal deletes the
  member rows the remover sees. A member row inserted at the same time, or
  written offline before the removal and synced after it, makes the account
  a member again, and it receives later versions. Removal UIs should check
  the member list after syncing.
- **A device that had the recovery secret may keep it.** The removal
  rotation retires every recovery root the removed device registered or used
  to recover. For an externally authenticated account, if the device may
  have copied a different recovery secret, retire that root separately and
  register a new secret (§2.8, §2.9). See the
  [device-removal test](../../jazz-e2ee/tests/protocol_account.rs#L1379-L1454).
  For a device account the recovery secret is the account
  secret, which is the account (§2.9, §2.11): removing a device does not lock
  out a holder, because the device re-enrols and restores from the secret at
  its next start (§2.4) and receives later keys; retiring the root does not
  help, because the holder can still act as the account (for example, add an
  account it controls to the spaces the account may change). If the secret
  may have leaked, the only remedy is a new account.
- **A creation of unknown outcome keeps its key.** If neither the
  transaction's outcome nor a root of the address can be learnt, writes
  keep sealing under the unpublished key; other members report them
  `invalid-ciphertext` until the outcome is known and the rows are repaired
  (§3.2, §5.4).
- **Busy large spaces may delay rotation.** A rotation's read set covers the
  space's member rows, so in a space with frequent membership changes it may
  conflict and retry until they pause (§3.5).
- **Removal cannot erase copies.** A delivered key is never revoked. Keys,
  plaintext and ciphertext a former member already obtained remain with it,
  and old versions stay readable to whoever holds their keys.
- **New members get the full history.** The newest key opens every earlier
  version, except versions skipped by a recovery rotation (§3.3, §3.5), which
  only their holders' deliveries give. So anyone added as a member can
  decrypt everything ever written in the space, apart from content under
  skipped versions that no member still holds. Content that a later member
  must not see belongs in another space.
- **Keys need a key holder's client online.** Nobody delivers keys but
  members' clients (§3.4): a new member, a reset member, or a
  member who missed a rotation's delivery waits, `key-pending`, until a device of a
  member holding the key is online. A rotation delivers to at most 100
  current members in its own transaction and to the rest in later batches
  from the rotator; members without a valid sealing key, or not yet reached
  when the rotator went offline, wait for any holder (§3.5). So the wait
  falls mostly on members added later, on large spaces, and on members
  whose account has no sealing key yet.
- **Losing the current key needs a recovery rotation, and loses content.** If
  every holder of the current version loses it before anyone else obtains it
  (for example the rotator loses its only device before any other member
  had a sealing key), nobody can deliver it or rotate routinely. An updater
  can then make a recovery rotation (§3.5), linking the new version to the
  newest version it holds: rotation and delivery resume, but content written
  under the skipped versions is lost to every member who did not hold them,
  and stays `key-pending` for them. With no version held by any updater, the
  only remedy is a new space, which means a new space row: a new row ID,
  every encrypted row copied into it with new IDs, and every reference to
  the old row and its rows rewritten by the application. The same holds
  after a rotation by an updater whose history is wrong (a client defect or
  bad faith; updaters are trusted to rotate).
- **Membership is the content's confidentiality rule.** Finer application
  rules inside a space are not cryptographically separated (§1.5). Further
  conditions in the space row's read rule (session claims, row columns)
  narrow which members receive rows from Jazz, not which receive keys: every
  member holds them, and keys are delivered per account (§2.12), so every
  session of a member account can decrypt ciphertext obtained outside Jazz.
- **Members see each other.** Member rows and deliveries are
  readable by every member (R12, R14): members learn who else is a member,
  who holds which version, who delivered it and when, and from public account roots whether a member reset (§2.11).
- **Space keys are shared by an account's devices, and device removal
  withholds only future keys.** Deliveries are sealed per account (§2.12):
  every active device of the account opens them, and device approval is the
  only per-device gate. A removed device keeps every account key and space
  version it held, and while its sign-in stays valid Jazz keeps sending it
  rows written under those versions. Removal cuts it off only after its
  sign-in is revoked and the spaces are rotated (§2.8); spaces the account
  may not rotate are marked and stay readable to it until an updater writes
  to them or rotates them.
- **Members can deliver badly.** A member can deliver keys that fail. The
  recipient's devices report `invalid-delivery` naming the sender (§3.4),
  but holders still count the recipient as holding the version, so it
  stays `key-pending` until an updater rotates. A member delivering badly on
  purpose can repeat this for each new member and each version until it is
  removed. A member
  can also mark
  the space as needing rotation with a junk delivery naming a superseded
  account epoch (§3.5), which costs one rotation per version it names. A member
  whose own account history contradicts itself can do the same with a junk
  delivery to itself. The
  mark is conservative evidence, not proof of key possession. The
  application's remedy is removing that member.
- **A member can delete other members' older deliveries early.** Any member
  may delete a delivery R19 allows, and R19 cannot tell whether the
  recipient's later envelope opens, names its current generation or comes
  from a valid rotation, and it does not know skipped versions. Any member
  can also insert a junk delivery of a later version to a recipient (R17) and
  then delete that recipient's older one. A recipient with a working later
  envelope loses nothing. One still waiting for a version that was never
  delivered to it receives it from a holder's pass, and devices keep the keys
  they hold. One whose only later envelope is junk loses the older delivery
  its new devices could have used: they stay `key-pending`, for older content
  too, until the next rotation. A deleted skipped-version delivery returns
  only when a holder delivers it again (below, "When a deleted delivery is
  sent again"), and the member can repeat the delete: a cost limit, like bad
  deliveries (§3.4). The remedy is removing the member. Nothing here reveals
  a key.
- **An updater can make current deliveries look superseded.** The server
  counts any successor row, valid or not. A member that may rotate can insert
  a junk successor naming the current version as `predecessor` and
  `historyEpochId`. After that, any member can delete a removed member's
  current delivery, or a current member's once it has added a junk delivery
  of the junk version to that member. Backend writes, which no policy or
  delete rule checks, can delete any delivery directly.
  - No delete gives anyone a key: a delivery is sealed to its recipient. For
    a current member this is an availability limit only. A device of theirs
    that does not hold the key stays `key-pending` until a member that holds
    it delivers it again.
  - A removed member's delivery is not restored, and with it can go the
    needs-rotation mark it was evidence for (§3.5). We accept this. A member
    that may rotate can already undermine rotation after a removal: by adding
    the removed member again (whoever may rotate may write member rows), or
    by publishing a rotation whose key it delivers to nobody else, so that
    other devices do not hold the current version, do not check the mark and
    keep writing under the version they hold. Compaction does not change who
    can start this: it takes a member that may rotate, or a backend write.
    Once the junk successor exists, any member can make the delete.
- **When a deleted delivery is sent again.** A holder delivers it again only
  once its client has learned of the delete, and today that is not automatic:
  a read after the first in a serializable transaction does not drop rows
  deleted on the server from the client's replica
  ([#6399](https://github.com/garden-co/jazz/issues/6399)), so a delivery
  pass can still count the recipient as holding the version. A client that
  was watching the space when the delivery was deleted learns of it, as does
  one that subscribes to the space's deliveries afterwards or starts with an
  empty replica. Restarting with a replica stored on disk is not enough.
- **Supported size.** The first release supports up to 1,000 members per
  space. Nothing enforces it (§3.8); beyond it, costs grow past what the
  first release is designed for, and members' apps are told
  (`space-over-member-limit`).
- **A space's chain is the one the server last showed.** Spaces have no
  floor (§6.3a), but a read never rolls the chain a device knows back: one
  that shows a prefix of it, or the same chain again, changes nothing. Only
  a read that names another root, shows versions that are not a prefix of
  the known ones (later versions, or a fork where both have a version), or
  is newly unresolved replaces it. A server that leaves rows out of reads
  can still withhold a later version, so that the device reports it as
  invalid until a read shows it; can switch the device to another valid
  root of the address, or another branch of a fork, except inside the
  versions the device recorded (an acquisition always refuses a fork there
  and reports it as §3.3 says; it refuses as `stale-state` a full replay
  at a cut past a recorded version that the authority's answer leaves out); and, where the device
  holds keys of two roots of one address, so choose which of them it
  writes under. Before its first read in a session, such a device reads
  the chain before it writes (§5.2), so it never writes under a root no
  read of the session showed. A device holding one root writes under it as
  its last read showed. It cannot forge a chain: every root and
  successor is signed and checked (§3.3).
- **Any updater can add roots.** The server does not limit roots per space
  (R15). Roots after the first valid one are ignored by every client (§3.2);
  they cost storage only, and a creator whose root lost repairs its own rows.
- **Equality tokens are linkable.** Tags are per key version, and a query
  sends one token per held version (§4.5), so the server can link the tokens
  of one value across versions, and sees how many rows of a column share a
  value within a version and which values queries look for (but not the
  values).
- **Writes with a held key are not freshness-checked.** A device holding an
  older version's key may write under it until it obtains a newer one or
  Jazz permissions refuse (§5.1).
- **Approving a device trusts its keys unless the codes are compared.** The
  approver sees a requesting device's keys as the server shows them, and a
  new device of an `app` account sees the account's devices as the server
  shows them. Both devices display an approval code (§2.5) built with
  committed nonces; a user who confirms they match defeats a substitution,
  except by a one in a million chance. An approval made without comparing
  them lets a dishonest server approve its own keys under the requesting
  device's ID and receive the account key.
- **App account roots are trusted on first use.** A device account's
  root is signed by the key its account ID derives from, so no one without
  the secret can forge or replace it, or reset the account (§2.3, §2.4),
  once a client has seen that signed root. A client meeting the account for
  the first time cannot tell from the account ID alone that it is
  a device account, so a server can show it an app-kind root instead; from the
  first signed root a client verifies, its floor and the no-downgrade rule
  protect it. An app account has nothing a client can check its root
  against: whoever can write as the account, the server included, can write
  its first root and sealing keys, and a server can show a different root
  (another device and key), or other keys for its root device, to clients
  that have not seen the account before. Every other device's keys are
  signed into its approval (§2.5), so substituting them is detected by
  every client.
  Members delivering to that account then seal to that key. The
  account's own devices raise `root-not-mine` when they see a root other
  than the one they verified (§2.4), but only from their first observation
  on; other accounts have no way to tell. The SDK should present
  `root-not-mine` as "your encryption identity was replaced on the server;
  your data may be exposed", not as a sync error.
- **Rollback is detected only after a first observation.** A server can
  answer a read with an older cut, withholding rows accepted since (a device
  removal, a rotation, a retired recovery root), so that a client acts on
  stale state. Each device keeps account floors (§6.3a) and refuses account
  evidence older than what it has verified (`stale-state`); before its first
  observation of an account, and after a wipe, it cannot tell a rolled-back
  history from the real one. Other devices' floors do not protect it. Spaces
  have no floors: a server can show a device an older state of a space (for
  example, hide a rotation), as it can add a member row.
- **Account reset needs no approval.** For an application that enables
  `allowAccountReset`, whoever can sign in as an app-authenticated account
  can reset it and then receive every space key it is a member of, with the
  full history (§2.11). Members' runtimes emit an `account-reset` event,
  after the fact. The setting is enforced by the server only (R5, R6):
  clients do not check it, so a dishonest server can reset an account the
  application has not allowed to reset, as it can add a member row. The account's
  own devices raise `device-no-longer-active` and must be approved again.
  Device accounts cannot reset: every generation's root must be signed
  by their identity (§2.4 step 1).
- **A second root of one generation ends the account's E2EE.** Only the
  account's own sessions or the server can write one; clients fail closed
  with `conflicting-roots` for good (§2.4 step 1), so whoever can write as
  an app account (or the server) can deny it E2EE service this way, which
  gains it no content.
- **Removing a device of a device account does not exclude it.** A
  device that still holds the account secret is the account (§2.8); the
  remedy for a lost or stolen device of a device account is a new
  account.
- **A stolen active device can remove the owner's other devices.** Any
  active device may remove any other, so whoever holds one can remove the
  owner's devices first and keep the account's new keys. A device cannot
  remove itself, so a removal always comes from a device that stays; a
  removal request it writes only gets it removed by the owner's next
  device, without its ever holding the new key. For an
  app account the remedy is to revoke the stolen device's sign-in and then
  remove it; for a device account, a new account.
- **Device-account recovery is as strong as the account secret.** The E2EE
  recovery key of a device account is derived from its account secret
  (§2.9), so whoever holds that secret (any device that stores it, a script
  on an origin that keeps it in `localStorage`, or anyone with its phrase or
  passkey) can restore the account's E2EE keys, and with them every space key
  sealed to the account. Passkey backups are protected by the platform's
  user verification.
- **Metadata is visible to the server and to sessions permitted by policy:**
  which rows, spaces and devices exist; row IDs, relationships, space
  coordinates, authorship and timing; ciphertext sizes; member rows and key
  records. The public account tables (R10) are readable by every signed-in
  session: anyone can see how many devices an account has enrolled and
  removed, when, and whether recovery is set up. The server stores and
  evaluates every E2EE row, so it sees who is a member of which space and
  who delivers which keys to whom.
- **No side-channel padding.** Ciphertext length reveals plaintext length.
- **Text merges add metadata, not plaintext.** For encrypted text columns
  (§5.7) Core still sees no plaintext, holds no key and runs no merge: it
  keeps metadata, a system table with an insert rule, and serves history
  reads it already serves. It also learns that a write needed a merge, when
  a mark is resolved and by whom (a session that just wrote, or one holding
  the row in a live query, which live queries already reveal), and the
  length of each merged value, which it would learn at the next write anyway
  (the length channel above).
- **A server can corrupt merges, not read them.** A server can withhold or
  misreport marks, refs or resolutions, so that replicas derive wrongly or
  diverge. That is an integrity and availability attack, within the trust
  boundary above: the server can already ship a malicious front-end. The
  sealed strategy and `MERGE_FN` (§1.5) and the inputs digest catch
  accidental divergence, not a malicious server.
- **A member with write access can store a wrong merge.** The stored
  resolution wins (§5.7): it changes an earlier version's effective value
  without a new version, so the change carries the merged write's
  authorship, not the resolver's, is attributed only by the resolution row's
  `$createdBy`, and invalidates no serializable read. It needs an actively
  malicious client that already has write access, and can be audited: the
  value as sent and the inputs stay stored, so key holders can recompute it
  and report `merge-mismatch` (on in tests and the simulator, optional in
  apps). A member without write access cannot resolve; it derives merges for
  display only.
- Local private records are protected only by the platform store; scripts on
  the same origin can read them.
- Integrity of encrypted cells is not checked by the server: Jazz stores any
  bytes a permitted writer submits; readers detect and leave out bad cells.
- **Internal records are never deleted** (R1), except member rows and
  superseded deliveries (R19). Roots and successors grow with rotations, and
  a deleted space row or account leaves its records (§1.3). This is accepted
  for the first release; the cost is to be measured with key-version growth.
  Compaction removes nothing a device already has: client stores are not
  purged.
