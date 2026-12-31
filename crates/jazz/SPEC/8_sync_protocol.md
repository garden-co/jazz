# jazz — Specification · 8. Sync protocol

## Overview

One protocol carries everything between nodes: a browser tab and its worker, a
worker or native client and the server, a relay and its upstream. This chapter
defines it as implemented by the SQLite engine (`crates/jazz/layers/db/src/sync.rs`).

The model is small:

- The **authority** (the server, or a node with no upstream) is a database
  holding complete history. Every accepted commit gets the next server seq.
- A **replica** is a database whose store is a partial copy of server versions
  plus its own optimistic writes. Every stored version sits at one scalar
  position `_clock` (below 2^53), of one of two kinds: accepted (`_clock` is the
  authority position the version was shipped at, below 2^52) or pending
  (`_clock` is `1<<52 | ` its writer's commit HLC). The commit HLC is a
  hybrid clock: milliseconds since `HLC_EPOCH_MS` (2025-01-01) above
  `HLC_COUNTER_BITS` bits of counter, each commit's past its writer's last
  and every one it has seen, carried as `Commit.clock`. The
  same `_clock`, wherever the version is stored. Unsettled versions of a row
  order last-writer-wins by `_clock`, then the writer's node and its tx: two
  writers' versions at one `_clock` are told apart by their writer (`_writer` in
  history, §4). Every store orders the same unsettled commits the same
  way, and the authority's order replaces it once they settle, so a row
  may change then. A write's explicit time (`updated_at_ms`) is provenance
  only and does not order it. Cuts and history on the replica are over
  server versions: `_clock < 1<<52` is every accepted version, so no cut at a
  server seq sees a pending version.
- **Writes travel up** as one `Commit` per transaction and come back as one
  `Fate`.
- **Reads travel up** as one `Read` per query and come back as rows plus
  settlement: `Rows` and `AccessLost` messages, then a `Settled` naming the
  server seq the result is complete through. Results are never sent; the replica
  derives every result with its own compiled queries (`INV-SYNC-44`).
- **Coherence is per subscription.** The server keeps a row current for a
  session only while one of its live reads covers it. A cached row no live read
  covers is a cold copy; it becomes current again once a read covers it. A live
  read resumes from the position it last settled through, and its opening ships only
  what changed after that.

Invariant digest (the registry, `crates/invariant-registry.jsonl`, is the
source of truth and names each invariant's tests):

- `INV-SYNC-5`: Applying a fate, a read's `Settled` or a `ConnectionSettled` MUST NOT move backward where a commit settled, a read's settle or the connection position (`known`), nor lower a write's reached durability tier; a lost fate is recovered on resume rather than guessed.
- `INV-SYNC-7`: Rows MUST travel as self-contained row images (table, id, branch key, seq, deleted flag, content, cells), and result membership is per row: a subscription never holds a transaction as a unit of membership.
- `INV-SYNC-8`: A server MUST track per session which row versions the peer holds and ship each version at most once across all of that peer's subscriptions; a peer it has no record of receives every row its results need.
- `INV-SYNC-10`: A replica MUST apply a message whole: a message larger than one wire frame travels in transport parts whose last part ends it, and nothing of it is visible before the end.
- `INV-SYNC-11`: A reset after reconnect MUST replace the subscription's whole result (members no longer listed leave) while the server keeps skipping versions the peer is known to hold.
- `INV-SYNC-12`: A server MUST ship other peers accepted rows only, never another node's pending or refused writes.
- `INV-SYNC-13`: A server MUST apply the peer identity's read policy before shipping any row image, support row or count to it.
- `INV-SYNC-14`: When a reader loses read access to a row covered by an active subscription (through a write or a read-policy change), the server MUST evict it; the replica drops its local copy. Cold cached rows are reconciled on the next covering remote read. Local copies are not a redaction boundary, so eviction is about coherence, not secrecy.
- `INV-SYNC-15`: A serializable commit MUST be decided and applied whole at the authority and reach replicas whole.
- `INV-SYNC-16`: Mergeable writes MUST apply per column without waiting for other writes.
- `INV-SYNC-17`: A row image MUST carry its deleted flag, so a replica can tell a deleted row from one it was never sent, including for rows it cached from an ended read.
- `INV-SYNC-20`: A replica's synced result MUST equal the authority's read of the same query for that reader after any interleaving of writes, entering and leaving rows included.
- `INV-SYNC-21`: Wire messages MUST name nodes by UUID, authors by identity and schemas by version id; node-local codes never leave their database.
- `INV-SYNC-24`: A fresh subscription MUST receive its whole result; only a resumed one may be sent just the rows changed after the seq it held.
- `INV-SYNC-25`: A resumed subscription MUST leave the replica with the same rows as a fresh subscription to the same query.
- `INV-SYNC-27`: Per-session delivery state MUST live only in the serving process and be released on disconnect. A hibernating host MAY keep admission and active query registrations on their live socket.
- `INV-SYNC-28`: Results MUST travel as rows and be assembled into result trees by the receiver.
- `INV-SYNC-30`: A replica MUST treat a subscription as settled only once an upstream has confirmed that subscription with its own `Settled`, and reports the last such confirmation, at its tier, until another replaces it (through an outage too); what waits for the server (a first load, a `Remote` opening, a relay settling its own sessions' reads) waits for the current connection's `Settled`. A node with no upstream settles locally.
- `INV-SYNC-44`: The read protocol MUST be rows plus settlement.
- `INV-SYNC-45`: Rows MUST be shipped raw, by the authority's stored table and column names, whatever schema version the subscriber declared; a replica mirrors its upstream's catalogue and applies the lenses locally.
- `INV-SYNC-46`: A replica missing the chunks of a large value MUST request them and install the row only once its chunks are present; a writer pushes a value's new chunks before the commit that uses them.
- `INV-SYNC-48`: A Remote read MUST NOT report rows the server's answer no longer lists.
- `INV-SYNC-49`: A server MUST process a session's messages in the order sent, so a read sent after a commit is served after that commit.
- `INV-SYNC-50`: A non-durable client's local versions MUST NOT collide with its relay's: each is stored at the position of the node that numbered it.
- `INV-SYNC-51`: A store that committed writes before it became a replica MUST keep them and refuse every upstream, saying why.
- `INV-SYNC-52`: A replica MUST upload each commit's ops by stored names, as the schema view that wrote them stores them, keeping it pending while offline; a server MUST refuse a commit naming a stored table or column of a version it has not deployed, at once, with reason `schema_version_not_deployed`.
- `INV-SYNC-53`: The authority MUST NOT name a writer's own row as written (instead of shipping it) unless the commit applied unmerged over the very version the writer built on and that version is still current (§8.3); every other row ships, and a writer whose image differs from the digest asks for the row whole. A pending mark on an encrypted text column (E2EE §5.7) leaves the commit unmerged; its mark rows MUST travel in the same message as the fate.
- `INV-SYNC-54`: An authority MUST persist its provisioned or freshly generated namespace when opened and refuse a different configured namespace. A replica that keeps another namespace than its upstream's MUST refuse that link with `AuthorityChanged`, upload nothing to it, fail its remote reads and its `Global` waits on writes still pending with that error, and keep its local rows and pending writes; only a new link tries again (§8.10).
- `INV-SYNC-55`: A store whose file writes complete after its commits return MUST NOT tell a session a commit is in the store (`Stored`, or its own acceptance) until a persist covering that commit succeeded.
- `INV-SYNC-56`: A relay MUST NOT pass a session an accepted `Global` fate until the position it knows its upstream through (`known`) covers where the commit landed, so a session's `Global` means a read through its relay sees the write; it passes held fates on once no later position can come (no server, stranded, another authority), and asks a link that sends none for its position, again while it lags them.
- `INV-TX-2`, `INV-TX-11`, `INV-TX-23`: commit, seq and relay rules (ch. 3).
- `INV-WIRE-1`, `INV-WIRE-2`: exact postcard frames and Hello version negotiation (§8.1.1).

The Groove-era rows `INV-SYNC-9`, `INV-SYNC-23`, `INV-SYNC-26` and the target
rows `INV-SYNC-31` to `INV-SYNC-43` describe the retired view-update protocol
(supporting snapshots and deltas, known-state declarations, closure
manifests). They no longer describe this protocol and are left for the
registry cleanup.

## Encoder trust, bounded decoding, and failure containment

Encoder trust is established by the local authenticated topology, never by a
message claiming to be trusted.

| Direction                                                     | Encoder contract                                      |
| ------------------------------------------------------------- | ----------------------------------------------------- |
| Server → client, including its local relay                    | Trusted encoder; decode directly                      |
| Client → server, including bytes forwarded by its local relay | Untrusted encoder; bounded connection-scoped decoding |

For an untrusted encoder, prechecks are only for resource amplification:
frame sizes, joined-message size and decode allocation must fit the
connection's budget (§8.8). A frame that does not decode ends that link, not
the process: the transport reports the failure once and the server closes the
session (`Transport::take_failure`). Failure stays inside that scope.

Authentication, write authorization, schema constraints and fate rules still
apply. They are semantic admission, not defensive decoding. Authentication of
a local relay does not authorize its client's writes.

## Details

### 8.1 One protocol, roles not code

Every link exchanges the same `SyncMessage` vocabulary. A node's behaviour
comes from its role: a node with an upstream link is a replica (and, if it
serves sessions, a relay); a node without one is the authority for its
sessions. Only the global authority assigns `Global` fates (ch. 3, ch. 9).
Only one relay tier is supported: an authority, optionally a durable relay
(a worker), and its non-durable sessions (tabs) (SPEC 9 §9.5).

A store becomes a replica before it writes anything it will upload
(`become_replica`, which connecting or a remote link hint does): its writes
then take local seqs and are recorded as pending commits, uploaded on the
first connection. A store that committed writes before it became a replica
has them at seqs its upstream numbers its own versions by, never recorded for
upload; syncing would let the upstream's rows replace them. Uploading them is
not supported yet, so such a store keeps them and refuses every upstream,
failing its remote reads (live and one-shot `Remote` ones) with why, across
reopens (`INV-SYNC-51`).

Positions travel as scalars: a `through`, a `since`, a serializable
snapshot, a one-shot read's `at` and an accepted fate's `at` are each one
authority seq (`since` and `at` optional), as is `ConnectionSettled`'s
`through`. Only the authority numbers accepted positions; a relay with no
server never does (§8.13). A row image's `at` is its `_clock`, which the
receiver stores as is: accepted, or pending at its writer's commit HLC,
when the image names that writer (`Image.written`). A receiver refuses as
malformed a pending image with no writer, a `_clock` of neither kind, a
`Commit.clock` of 2^52 or more, and an authority seq of 2^52 or more where
it names an accepted version: a `since`, a serializable snapshot, a
delta's or an access proof's version, and a `BuiltOn::Seq`.

Messages, with their postcard variant tags:

| Tag | Message              | Direction       | Purpose                                                                                                                                   |
| --- | -------------------- | --------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| 0   | `Read`               | client → server | A read, live or once (§8.4)                                                                                                               |
| 1   | `Unsubscribe`        | client → server | End a live read (§8.5)                                                                                                                    |
| 2   | `ResendWhole`        | client → server | Rows whose shipped deltas did not apply: ship them whole (§8.12)                                                                          |
| 3   | `Settled`            | server → client | A read is complete through positions (§8.4)                                                                                               |
| 4   | `Commit`             | client → server | One transaction's writes (§8.2)                                                                                                           |
| 5   | `ChunkRequests`      | client → server | Pull large-value nodes (§8.12)                                                                                                            |
| 6   | `PushChunks`         | client → server | Large-value nodes ahead of a commit (§8.12)                                                                                               |
| 7   | `Chunks`             | server → client | Pulled nodes, and the ones the server cannot answer                                                                                       |
| 8   | `Rows`               | server → client | Row images, with the tx ids of history versions                                                                                           |
| 9   | `AccessLost`         | server → client | Drop a row the reader may no longer read                                                                                                  |
| 10  | `Refused`            | server → client | A read the server cannot serve, with why                                                                                                  |
| 11  | `Fate`               | server → client | A commit's outcome (§8.3)                                                                                                                 |
| 12  | `CheckAllowed`       | client → server | Permission preflight                                                                                                                      |
| 13  | `CheckAllowedResult` | server → client | Its answer: `Allowed`, `Denied` or `Unknown`                                                                                              |
| 14  | `SchemaAdmission`    | server → client | That version's admission changed (§8.9)                                                                                                   |
| 15  | `Stored`             | relay → session | A relay holds the session's commit and uploads it (§8.3)                                                                                  |
| 16  | `Join`               | client → server | Open: the session's version and the catalogue it keeps (§8.9)                                                                             |
| 17  | `Catalogue`          | server → client | Admitted versions, stored names, lens cells, defaults (§8.10)                                                                             |
| 18  | `Welcome`            | server → client | The answer to `Join`: admission and catalogue (§8.9, §8.10)                                                                               |
| 19  | `ConnectionSettled`  | server → client | The position the whole connection is settled through (§8.4)                                                                               |
| 20  | `Holds`              | server → client | Rows a live read holds: all with its opening, then changes (§8.4)                                                                         |
| 21  | `ReplaceHolds`       | server → client | A reopened live read's whole held set on its surviving socket, only with `FEATURE_REPLACE_HOLDS`                                          |
| 22  | `FetchMergeInputs`   | client → server | Merge inputs of an encrypted text cell a replica lacks (§8.4), only with `FEATURE_ENCRYPTED_TEXT_MERGE`; answered by a row batch          |
| 23  | `MergeRows`          | server → client | Legacy row batch with merge annotations and fates (§8.3, §8.4.1), only with `FEATURE_ENCRYPTED_TEXT_MERGE`                                |
| 24  | `EncryptionStage`    | server → client | The encryption stage the authority holds, after `Welcome` and on each change (§8.1.1), only with `FEATURE_ENCRYPTION_STAGE`               |
| 25  | `CurrentHidden`      | server → client | Ahead of a history or past read's rows: a listed row's current version the reader may not read (§8.4), only with `FEATURE_HIDDEN_CURRENT` |
| 28  | `HeldUploads`        | server → client | What a relay holds for a replica with the keys (§8.13), only with `FEATURE_HOLDS_UPLOADS`                                                 |
| 29  | `SettleUpload`       | client → server | What a replica says of such a commit (§8.13), only with `FEATURE_HOLDS_UPLOADS`                                                           |
| 30  | `ChunksStored`       | server → client | The session's first `through` pushes are stored, end to end (§8.12), only with `FEATURE_CHUNK_ACKS`                                       |
| 31  | `HeldChunks`         | client → server | Before a push resumes: which of these nodes the server holds for this session (§8.12), only with `FEATURE_CHUNK_RESUME`                   |
| 32  | `Held`               | server → client | The answer to `HeldChunks`, a bit per hash (§8.12)                                                                                        |

A replica stores pending uploads as rows of their parts, never as encoded
messages (§8.3), so no tag needs to stay put for storage. No server-sent message has tag 0 or 1, which lets a client tell a
sync frame from a `WireFrame::Hello` (tag 0) or `WireFrame::Error` (tag 1) by
its first byte.

#### 8.1.1 Frames, batches and wire versions

A WebSocket binary message is one postcard `Vec<Vec<u8>>` batch of frames.
The first frame each way is a `WireFrame::Hello`; the server may send a
`WireFrame::Error` and close. Every other frame is a sync frame: a postcard
`SyncMessage`, or a part of one (§8.8). Each whole message, unsplit or
joined from its parts, is exactly one complete postcard value: a decoder
rejects trailing bytes (`INV-WIRE-1`).

Every endpoint advertises exactly `min_protocol_version = 6,
max_protocol_version = 6`. A receiver reads a Hello's version range before
its version-scoped body and answers a foreign range with
`UnsupportedProtocolVersion`/`Never` (`INV-WIRE-2`). The `WireFrame::Channel`
and `WireFrame::ChannelCredit` variants keep their tags in the enum but no
SQLite endpoint sends them. Clients, relays and servers upgrade together.

The sync frames are pinned by `crates/jazz/fixtures/sqlite_sync_wire_v1.json`,
which every shipped artifact (native, NAPI, WASM) validates
(`jazz::sync_wire_corpus`). The corpus may be re-pinned until alpha.60 ships;
after that, a layout change needs a compatibility write-up.

A server pings every link every 20 s and drops one that sent nothing for
60 s. The WebSocket API shows neither pings nor partial messages, so a
client that advertises `FEATURE_HEARTBEAT` also gets a `WireFrame::Heartbeat`
(tag 7, no body, no answer) with each ping. Such a client gives a link up,
and reconnects, once nothing at all, heartbeat included, arrived for 120 s:
a half-open TCP link or a stalled proxy then ends instead of showing
`connected` while nothing moves. A heartbeat queues behind the message being
sent, so 120 s also bounds the slowest link a whole 2 MiB message survives
(about 18 KB/s). The TypeScript carrier (browsers, Node, workers) asks for
it on every link and drops the frame before the runtime sees it. The native
Rust transport (NAPI `remote()`, React Native) does not ask yet and has no
silence timeout of its own.

##### Rows v1

Peers that negotiate `FEATURE_ROWS_V1` (`1 << 19`) can exchange a
versioned encoding of `Rows` (postcard tag 8). Legacy `Rows` starts with
the image count. Rows v1 starts with the reserved count `2^32 - 1`, which
no message can reach within the wire size limit. Then come version byte
1 and the postcard vectors for images, transaction names, merge
annotations, fates, and history floors, in that order. A floor entry
carries an image's zero-based index, its floor as an encoded position,
and a boolean for a purged tombstone. The SQLite sync wire corpus pins
the floor shape as `Rows/v1/history-floor`. A batch without merge
annotations, fates, or floors keeps the original `Rows` encoding.

A marked image carries the oldest accepted version the sender still holds
in history for that row and branch, bounded by the image's own position.
A purged tombstone carries its own position and discards the row's entire
history. The receiver applies the image and floor together before settling
accompanying fates or acknowledging progress. A relay stores the row state
and supplies the floor when serving the row downstream.

On a link missing the feature, the sender uses legacy `Rows` for ordinary
batches and legacy `MergeRows` (tag 23) for merge annotations and fates
when the link supports encrypted text merges. Both preserve their existing
bytes. A truncation on a link without Rows v1 leaves the replica's
previously cached versions intact.

##### Typed error reasons

A server refusing a credential says why: `expired`, `missing`, `invalid`,
`disabled` or `revoked`, or `reauthenticate` for a planned re-authentication
(`WireErrorReason`). A client that advertises `FEATURE_TYPED_ERROR_REASON`
(`1 << 14`) in its Hello gets the reason at the end of the `WireFrame::Error`
body, after the message: same tag (1), then the reason's postcard enum tag
(encoding `wire-error-reason-v1`, pinned by
`crates/jazz/layers/protocol/fixtures/wire_reasoned_error_v1.json`). There is
no new frame tag: after its hello a server's frames are told apart from sync
messages by their first byte, and every tag past 1 is a sync message's. The
bit is one-sided: only a client advertises it, the server never does, and
it is not part of the negotiated features. The server decides by what the
client offered, so it names the reason before its own hello too. Every
other client gets the `Error` bytes it always got and reads the reason from
the message, which is diagnostic text, not a contract
(`AuthFailureReason::from_message`, `mapAuthReason`).

Compatibility:

- Old client, new server: an old client does not offer the bit, so the server
  sends the plain `Error` frame. Unchanged.
- New client, old server: an old server never appends a reason, so the client
  reads the message as before. Unchanged.
- New client, new server: the client takes the named reason over the message.
  A reason tag it does not know (a newer server) is ignored and the message
  decides.
- A receiver that did not offer the bit decodes with `decode_frame`, which
  rejects the extra byte (`INV-WIRE-1` holds for it); only a client that
  offered it decodes with `decode_frame_with_error_reason`.

An app's backend that relays its clients (`createJazz`, the Rust app
endpoint) answers them the same way: it reads the client's Hello as it
passes, and a refusal it sends before the Hello (a sign-in it cannot admit)
waits for it briefly (up to 1 s), since a client sends it right behind its
prelude. A refusal that finds no Hello in time goes out plain.

The TypeScript carrier (browsers, Node, workers, the thin client) offers it
on every link. The native Rust transport does not offer it yet: after its
hello it does not read error frames at all (they reach the sync decoder), so
it reads the reason from the message.

In-process links (a worker and its tab, tests) carry `SyncMessage` values
directly (`sync::duplex`); a byte link frames them with postcard
(`WireTransportAdapter`).

##### Encryption stage

What an encrypting app's core accepts of classical (non-post-quantum)
device keys travels as `EncryptionStage` (tag 24), with payload
`jazz::protocol::EncryptionStages`, encoding `encryption-stage-v1`: the
stage in force (`EncryptionStage`: `Accept`, `UnpublishedOnly { from }`,
`Refuse { unpublished_from, from }`, each position an authority seq), then
the stricter stages it was lowered from, oldest first, each with the
newest position the authority had accepted when it lowered it
(`through`). A row accepted at position `p` is judged under the first
lowered stage whose `through` is at least `p`, and otherwise under the
stage in force, so rows accepted under a stricter stage keep its rules
after it is lowered (E2EE §2.13). It is sent behind a negotiated feature,
`FEATURE_ENCRYPTION_STAGE` (`1 << 18`), which every build advertises: the
rules that act on the stage live in the shared Rust E2EE client
(`jazz-e2ee`, `jazz-e2ee-client`), which every binding that writes
encrypted records links, and a build without it writes none. The
authority sends it to a session whose link negotiated the feature right
after that session's `Welcome`, and again on the first tick after its host
changes it (the app's backend sets it through the core's
`encryption-settings` command, which only raises it unless told to lower
it); a relay keeps its upstream's and passes it on to its own sessions the
same way. A host with no stored stage stores the one its backend configured
for a core it opened in its own process, or else, for an app that has
Jazz's E2EE system tables, stores `Accept` when it opens holding E2EE
rows, or locks in `Refuse` on the tick that accepts its first E2EE row,
with both cuts after that row (E2EE §2.13 "Default stage"). An authority whose host set none tells
`Accept` (what a stage never set means), so a negotiated link always
receives one after its `Welcome`. A relay sends what its upstream sent;
holding none, it tells `Accept` once its upstream link was welcomed
without the feature (an upstream that will send none, which its clients
would read as `Accept`), and nothing before that `Welcome`. A link without the feature is never sent one and sees no new tag;
a client never told one reads its core as `Accept`. Under `UnpublishedOnly` and `Refuse`, and under `Accept` once a
stricter stage was stored (its host keeps the cuts), a core does not open a sync
session over a link without the feature, and ends one already open on the
first tick after the stage tightens, with `AuthFailed`, never retried,
reason `PostQuantumRequired` (tag 6) and a message starting
`post_quantum_required` (E2EE §2.13 "Older clients"). Relays serve only
runtimes of their own build, and thin links are not sync sessions, so
neither is affected. A replica keeps the latest it received
(`Db::encryption_stage` for the stage in force, `Db::encryption_stages`
with the lowered ones, and `Db::encryption_stage_version` counting changes)
and stores it in `_jazz_meta` under `encryption_stages.v1` (the postcard
bytes of `encryption-stage-v1`), so a replica reopened without a
connection still writes under the stage its core last sent; a stored value
it cannot decode reads as `Refuse` with its cuts at `u64::MAX`. A
replica with no stage held tells one on its way from a core that predates
it with `Db::upstream_sends_encryption_stage`: `None` before its
connection's `Welcome`, then whether the link negotiated the feature. A client never sends one: a server refuses it as
it does any server-sent message.

##### Encrypted text merges

The frames and fields of encrypted text merges (E2EE §5.7; §8.3, §8.4) are
behind a negotiated feature, `FEATURE_ENCRYPTED_TEXT_MERGE` (`1 << 17`). Both
sides advertise it, and only a link that negotiated it carries them: rows of
`__e2ee_merge_resolutions`, `FetchMergeInputs` (tag 22), and row batches
with merge metadata. Annotations and fates travel with their images in
Rows v1, or the legacy `MergeRows` encoding (tag 23) as
negotiated. Every build advertises the feature. An older build, without
encrypted text merges, never admits a schema version with an encrypted text
column: its loaders refuse the app, and a catalogue holding such a version
fails to decode. So an old client cannot open such an app and never reads
those columns as sent. Every link kind negotiates the feature over the
network (servers, native transports, the Durable Object host); a native
relay serves its foregrounds, and a browser worker its tabs, in process with
this build's own features, and the bindings' other host links (a tab's link
to its worker, a NAPI upstream) carry the features their carrier negotiated.
A peer that does not advertise the feature (an older build) is refused for an
app with an encrypted text column: a client whose app declares an encrypted
text column refuses to open on a link without it, rather than silently
reading or writing that column as last-writer-wins. The authority enforces
the same from its side: it refuses
a commit that writes an encrypted text column (authors it) from a link that
did not negotiate the feature, with a typed rejection (`Rejected`, reason
`encrypted-text-merge-unsupported`), since such a writer would build on
values as sent and drop other writers' edits (E2EE `INV-E2EE-MERGE-3`).

#### 8.1.2 WebSocket admission prelude

Before the binary carrier begins, a client sends exactly one UTF-8 JSON object
as its first WebSocket message (text, or binary with the same bytes). The
server then requires one binary message that decodes to exactly one
`WireFrame::Hello`. The prelude and that Hello each have the two-second
handshake read deadline. Only the first message is a prelude.

A client may send more binary messages right behind its `Hello`, without
waiting for the server's. The server reads none of them until it has
admitted the connection and sent its own `Hello`. Then it reads them in the
order sent, as on any open connection. A connection refused before the
server's `Hello` (a `WireFrame::Error`, then close) never reads them, so
nothing sent ahead takes effect, and the client sends it again on its next
connection. The prelude and the `Hello` stay messages of their own, and the
`Hello`'s message holds the `Hello` alone. The `createJazz` relay and the
HTTP stream transport keep this order: they pass a session's messages on one
at a time, behind the prelude's admission.

The prelude object has these server-owned fields:

- `peer_identity`: required canonical `AuthorSubject` JSON string.
- `auth`: required `AuthConfig` object (`jwt_token`, `backend_secret`,
  `admin_secret`, `backend_session`). A `backend_session` counts only with
  the backend's credential. When it is a device account's (issuer
  `urn:jazz:local-first`), it carries no proof, so the app's `classicalKeys`
  stage takes it as an Ed25519 sign-in unless it holds
  `"deviceAccountVouched": true`: the backend's word that it verified the
  account itself. The stage then doesn't apply to it, provided the registry
  has assigned the account or holds its published key; for an account it
  doesn't know, the stage still decides. The field counts for
  nothing anywhere else in the prelude, beside a `jwt_token`, or as any value
  but `true`; a device's own proof is always judged by the stage. A core that
  doesn't know the field ignores it, and refuses the session with
  `post_quantum_required` where its stage refuses Ed25519. Vouched for or
  not, a stated device account's session is refused with
  `AuthFailed/Never` once the registry has revoked that identity, and an open
  one ends then; an identity the registry never assigned is not refused
  for that.
- `bootstrap_catalogue`: decode-only legacy boolean; `true` is rejected with
  `UnsupportedFeature/Never`.
- `requested_link`: optional, `ordinary_session` (the default) or
  `scope_isolated_client_relay`, which is admitted only for an authenticated
  session that negotiated `FEATURE_SCOPE_ISOLATED_CLIENT_RELAY`.

Unknown fields are ignored; an unknown `requested_link` is rejected; missing
required fields, malformed JSON or a trailing suffix are rejected before
admission. `crates/jazz/fixtures/websocket_prelude_v1.json` pins the writer
strings and the server's parse. Axum caps inbound WebSocket frames and
messages at 2 MiB, the prelude included.

### 8.2 Upstream: commits

A committed transaction travels as one `Commit { id, kind, ops, … }`, `id`
its writer's transaction id `tx@node`, which it keeps at every hop;
open transactions never ship (ch. 3, `INV-TX-2`). Each op is a write
(`Insert`, `Update`, `Upsert`, `Delete`, `Restore`, `Move`) by stored table
and column names (branch selectors included), as the schema view that wrote it
stores them, so a commit is the same whichever version wrote it (§8.9). An
`Insert` names every column of the writer's version, its default or null where
the app gave none, so a receiver fills only what that version lacks. Each op
carries what its writer knew of the row it writes:

- `bases`: on the commit's first op that writes a row, for each branch key it
  writes the row under over an image the writer held, the base of that image
  (SPEC 4 §4.6). A move writes two. Only the authority's conflict derivation
  reads them. A base on any other op, or two naming one row and branch key,
  refuse the commit.
- `deltas`: the op's chunked cells travelling as edits over the writer's
  newest settled version of the row (SPEC 19.8). Each stands in for one
  column whose cell holds NULL in its place; a second delta for a column, or
  one over a cell that is not that NULL, refuses the commit.
- `access_proof`: when the op's chunked values travel as trees, a version of
  the row the writer may read whose trees vouch for the nodes it did not push
  (SPEC 19.4).

The commit's other fields:

- `kind`: `Mergeable`, or `Serializable { snapshot, reads, own }`: the
  snapshot's positions, each read with the rows and server versions it returned, and
  the writer's own commits that were unsettled when the transaction began. The
  authority re-runs each read under the writer's identity and applies the
  writes only if every result and written row is unchanged since the snapshot.
  A stale or partial replica can only cause a conflict, never a
  non-serializable commit.
- `acting`: who the writes are. `Own`: the sender's, checked and attributed as
  the link. `Attributed { author }`: provenance only, checked as the sender.
  `Session { author, claims }`: a session's writes with its claims. Over a
  trusted link the authority checks them as that session; over a session link
  it checks and attributes them as the link's own identity, whatever author
  they name. A session link's `Attributed` commit naming another author is
  refused.

A link may send a commit only under a node its identity writes as (the
first identity to send one under a node claims it); a trusted link may send
any.

A replica keeps every unsettled commit and uploads it in order on each
connection. It is stored in tables shaped like the rows it writes, not as
an encoded message, so a change to how commits travel never strands a
write a user made offline:

- `_jazz_pending (tx, node, seq, clock, snapshot, own, acting, author,
  claims)`: the commit's writer and HLC, a serializable commit's snapshot
  and own commits (NULL when mergeable), and who it acts as.
- `_jazz_pending_ops (tx, n, op, tbl, id, target, move_from, move_to, at,
  has_cells, bases, proof_key, proof_seq)`: each op, by position `n`.
- `_jazz_pending_cells (tx, n, list, col, ty, nulls, value)`: each cell an op
  writes (`list` 0) or an upsert creates its row with (`list` 1): the kind
  of value (`ty`), how many present-nullable wrappers hold it (`nulls`), and
  the value as a native SQLite value. An `f64` is its 8 bits (so NaN and
  -0.0 survive), a `u64` its bits as an integer, and a composite value
  (array, tuple, record, enum, large-value descriptor) JSON (`ty` `json`).
- `_jazz_pending_deltas (tx, n, i, col, depth, key, seq, base, edits)`: each
  chunked cell that travels as edits.
- `_jazz_pending_reads (tx, n, version, query, binding, include_deleted)` and
  `_jazz_pending_read_rows (tx, n, i, id, node, t)`: a serializable commit's
  reads and the row versions each listed.
- `_jazz_pending_rows (tx, n, tbl, id, key)`: the local rows it wrote.

Branch targets, bases, claims, own commits, and a read's query and binding
are JSON with named fields. A value JSON cannot hold (NaN or an infinity in
a claim, a binding or a composite cell) is refused when the write is made.

What each commit wrote stays in the store at the commit's local seq (the
row's current version, or history under a later pending write), so a
reopened replica can still install what the authority holds back (§8.3). A
row's
values over the inline limit live in large-value storage, so a stored op is
about the size of the row it writes, however large the commit. A store with
a 2 MiB value limit (a Durable Object) therefore keeps any commit whose rows
it can hold, even one that travels in several frames. An op is bounded by
its row, not by a limit of its own: a row of 33 or more inline cells near
64 KiB each is over 2 MiB, and such a store refuses it as a row too. A refused commit moves
to the retry store, `_jazz_rejected (tx, error, serializable)` with its ops
in `_jazz_rejected_ops`, `_jazz_rejected_cells` and `_jazz_rejected_deltas`
(the op tables' layout), until the host discards it. Every refused
repair is kept in `_jazz_refused_repairs (node, tx, beneath)`, `beneath`
being what each of their rows was built on (ch. 4 §4.6): the postcard encoding
of a list of `((table, row id, branch key), version)`, ordered by row, with the
version as a base names it. The first refused repair creates the table. With
encryption hooks, a pending commit that writes sealed cells, or that is sent
while another is held (E2EE §5.4), is noted in `_jazz_sent_uploads (tx)`
before it is sent, and forgotten with its fate; the first creates the table.
`_jazz_meta`'s `uploads_unnoted_through` is the last commit that was pending
when a build that notes them first opened the store: those up to it may have
been sent as well (fixture: `crates/jazz/fixtures/sent_uploads_store_v1.json`).
A build
from before this layout cannot open a store written by one after it, nor the
other way around. That is acceptable only because the SQLite store format
has not shipped (alpha.60).

Uploads are pipelined: no node waits for a fate before sending its next
commit, and a writer's commits reach the authority in the order written
(`INV-HIST-23`). The authority orders commits by arrival.

A relay that receives a session's commit stores it as its own pending commit
and uploads it under the session's id. It does not decide it (`INV-TX-23`).

A relay can lack a version such a commit was built on: its store came back
without its newest changes, or the writer reached another relay. From a
session of its own identity it still stores and uploads the commit, as the
session sent it. While it lacks the row it does not apply the commit, so its
reads and other sessions do not show it. The same goes for a commit built on
another one the relay does not know, where it passes that on (§4.6). The authority's fate ends it like
any pending commit. A session of any other identity is refused such a commit.
It never waits for a chunked value's unchanged nodes (SPEC 19 §19.8), so no
later commit waits behind it.

A relay can also hold a row such a session inserts. If the commit is older
than the relay's open store, an earlier relay may have uploaded that same
commit. The relay passes it on the same way, and what is built on it, and the
authority, which knows its commits, accepts or refuses them. Any other insert
of a row the relay holds is refused there.

#### 8.2.1 Order and read-your-writes (`INV-SYNC-49`)

A link is one ordered stream, and the server processes a session's messages in
the order sent: a read sent after a commit is served after that commit. A
client sends its staged commits ahead of the reads asked since its last send.

When a session's large-value ingress limit holds a commit back, the server
holds every later message of that session that could observe it: a `Read`,
`Unsubscribe` or `ResendWhole` whose tables (its query's and those its
policies read) the held commits write, a read frozen at a snapshot (which may name the held
commits), and anything whose effect is not known. Other messages are served
ahead. Each hop guarantees its own order, so client → relay → authority gives
read-your-writes end to end.

### 8.3 Fates downstream

`Fate { id, outcome, global }` answers a commit, by its id. The `outcome` is one of:

- `Accepted { at, accepted_at, as_written }`: the commit landed at position
  `at`, which the replica records as where that commit settled; applying a
  fate never moves it backward (`INV-SYNC-5`). A fate speaks only for its
  commit: it never moves the connection position `known` (§8.4). `accepted_at` is the time
  (Unix ms) the authority's clock stamped the commit's writes with: the
  `$createdAt`/`$updatedAt` of every write without an explicit time. It is
  absent only on a resend's recorded fate, which names no rows.
  Its `as_written` lists the commit's rows the server did not ship, each named
  as a base is (the commit's first op that writes it) with its branch key, and
  carrying the authority's digest of its version, so the writer can install
  its own image as the accepted version: stamped at `accepted_at` where its
  own clock stamped it (a row's `$updatedAt`, and the `$createdAt` of a row
  the commit created), and with the create stamp of the row's settled
  versions over a row it did not. A keystroke-grade edit therefore costs one
  `Fate` and one `Settled` downstream.
- `Refused { through, error }`: the commit was refused and landed nowhere.
  `error` is `Conflict`, `Rejected { reason, message }` (a `Reason` by
  stable name; an unknown name arrives as a rejection without a reason) or
  `Other`. The rows the commit wrote shipped back ahead of the fate as they
  are, and the session is complete through position `through` with them: a
  retry's snapshot reads at it, so a serializable retry sees what the commit
  conflicted with.

`global` says the fate is the global authority's (directly or relayed). A
non-global fate is the final word of a replica with no upstream, which orders
its sessions' commits but cannot make them `Global`.

The authority infers, rather than compares, that a row's new version is
likely the writer's image of it (`INV-SYNC-53`). It names a row as written
only if all of these hold:

1. The row's version just before the commit is the one the writer built on:
   the version its base names (an accepted one, or the version the writer's
   own earlier commit landed as); or, with no base, no version at all, and
   every op on the row is an insert or an upsert of an unbranched row. (An
   upsert into a branch may copy a parent branch's version, create stamp
   included, which the writer may hold otherwise.)
2. No text merge changed a value the commit sent (SPEC 4 §4.3), and no op of
   the commit moves the row between branches. A pending mark on an
   encrypted text column (E2EE §5.7) is not such a change: the version
   holds exactly the ciphertext the writer sent, so its digest is unchanged
   and the row stays `as_written`. An `as_written` row does not ship, so
   the commit's mark rows (and the writer's eager merge inputs, §8.4)
   travel in the same message as the fate and are installed with it, whole
   (`INV-SYNC-10`): a row batch that carries the fate after its rows and
   annotations, in the fate's place among the session's messages, applied
   as its rows and then its fates: the writer never shows or builds on the value as sent
   of a cell its own commit left pending (`INV-E2EE-MERGE-3`), and needs no
   `ResendWhole`.
3. The version is not a deletion of a row that was there before the commit,
   unless a live read of the session's holds the row: the store it came
   through may otherwise hold the row no more. The global authority ships
   such a deletion to a writer who may read the row now and could just before
   the commit, and evicts it from any other (`AccessLost`).
4. The version is still the row's current one when fan-out ships the
   session's rows.
   The writer checks the inference on every such row: each carries the
   authority's 16-byte digest of its version (everything but its seq and the
   stamps). A row whose image matches is installed. One whose image differs, or
   that the writer holds no image of to compare (a catalogue with new versions
   arrived while it was pending), or whose create stamp it lacks, is asked for
   with `ResendWhole` (§8.12), naming the fate's seq: the server ships the row
   whole and, if a later version superseded it, that seq's version too. The fate
   waits until those rows arrive, and every later fate waits behind it, so the
   commit stays pending meanwhile: its writes never drop out locally and later
   writes build on it as on any pending commit. A miss therefore costs one fetch
   of the row, never a divergent cache. A replica whose configured author is not
   the identity its link was accepted as has every row stamped otherwise, so each
   of its writes costs that fetch. Tests of honest writers assert that no
   whole-row fetch is needed.

`Stored { id }` is durability progress from a relay to a non-durable session:
the relay holds the commit in its store and uploads it, so it is `Local` for a
session whose own store is memory. It is never a decision: a stored commit can
still be rejected, and a `Fate` always follows it, unlike a non-global `Fate`,
which is final.

A fate lost to a disconnect is recovered on the next connection: the replica
re-uploads its pending commits, and the authority answers a commit it already
decided with the known fate, shipping the rows that commit wrote as they now
are, and as the commit left them if since superseded (a resend's writer may
not hold them either way).

### 8.4 Downstream: reads and rows

`Read { id, query, binding, include_deleted, tier, wait, view, span }` asks
for one query's result:

- `query` may hold text prefix/suffix predicates (`StartsWith`/`EndsWith`,
  in `Predicate` tags 13/14 and `RelationPredicate` tags 11/12; bytewise on
  UTF-8, NULL never matches). An older server cannot decode them and drops
  the link, so a client sends such a read, or a serializable commit whose
  reads hold one, only over a link that negotiated
  `FEATURE_TEXT_AFFIX_PREDICATES` (`1 << 13`). On any other link it refuses
  the read (`Refused`, "not supported yet by this server") or the commit (a
  rejected fate) itself, without sending it.
- `view` is the read view the result is of: the current state, a branch view
  (head over an optional live or frozen base), or a snapshot. It is part of
  the read's identity (`INV-BVIEW-12`): the server keeps a live read in its
  view, as ch. 11 §11.5 maintains it. A replica asks for a branch view as it is, over
  a live or a frozen base; a snapshot read asks for the current rows and
  applies the cut itself.
- A base row can reach a replica through any of its reads, and a head
  image the view's query would not match (a tombstone, a version outside
  its filter) still masks it there. So for a branch view over a base the
  server also ships, for each branched table the read reads, the head's
  rows whose base row the reader may see through the view: of the root
  table, base rows the query matches, read without its window on the base
  alone (as of a frozen base's cut) and narrowed to the head's ids; of a
  table it reads besides (a relation, a join, a policy's table), base rows
  the reader may read. It ships all of them with a live read's opening (a
  resumed one's too, since whether the reader may read one can change
  without it changing) and with a one-shot read's answer, and one again
  when the head or the base writes it, unless the reader already knows it
  hidden (below) and still may not read it. A row whose base row the reader
  may not see is never shipped or evicted for this, so a view tells the
  reader nothing of rows it could not see anyway. The server follows these
  rows for the read that masks with them, and stops when that read ends. These rows follow from the
  view's query and the server's state, not from what the session shipped,
  so they hold across reconnects.
- A head row of these the reader may not read is **hidden**, not absent:
  in the view its effective row is the head's version, which the reader's
  policy denies, so the view leaves the row out, as the authority's own
  evaluation of the view does. The server sends `AccessLost { hidden: true
  }` for it (§8.6) once: a later write to either version sends nothing
  while the reader still may not read the head's, so the reader learns that
  the row is hidden, not when it is edited. The replica keeps a marker of it in
  `_jazz_withheld` that masks the base's row of the id in every branch view
  over a base with that head; reads of any other view (the base itself,
  the head alone, the current state) ignore it, and no read lists it, deleted
  rows included. The marker reveals only what the eviction does: that a
  version exists. A write through the view to a hidden row is refused
  (`WriteRejected`): it would land over a version the replica cannot see,
  as is a write to that version through any target.
  An eviction is hidden only for the head of one of the session's branch
  views over a base; any other read's access loss keeps no marker. It lifts when an image of the row arrives (the head
  writes it readably again, or a policy input change grants access: the
  server rechecks masking rows as it does supporting rows, §8.6), or when
  an `AccessLost { hidden: false }` says the row is gone. A view opened or
  resumed later re-derives it from the server's state, and a relay passes
  its markers on to its sessions as hidden evictions. Known limit: the
  replica evaluates a view's read policies over policy tables as their
  current state, not in the view.
- A listing judges only the rows the view holds. A cached row it leaves out
  that the head supplies is evicted; one the live base supplies may be
  another read's, so the replica asks for the head's and the base's row
  whole (`ResendWhole`) instead, and the answer brings the head row that masks it
  or the base row as it is now, or their evictions.
- `span: Live` keeps it current until `Unsubscribe` (§8.5).
- `since` on `Read` resumes a live or current-state one-shot read (§8.11).
- `span: Once { at }` answers it once, at the current state (`at` empty) or
  as of position `at`. An answer as of `at` lists its result as of `at`, and
  the replica judges by it the cached rows its view holds as of `at`: one the
  listing leaves out is evicted (or asked for whole) as for a current answer,
  unless the replica holds a version of it past `at`, which is not that
  answer's to judge.
- `tier` says how far the read reaches past a relay: `LocalOnly` is served
  from the relay's store, `LocalFirst` from it too while the relay asks its
  upstream, `Remote` once its upstream answered. An authority's store is the
  answer either way.
- `wait` bounds how long a relay waits for its upstream's answer before it
  serves its store (a LocalFirst read's first-load wait, or a one-shot read
  that takes the relay's view when the authority cannot answer).

The server ships the result's rows and the rows that support them (joined and
included rows, the rows its policies read where the replica needs them), then
`Settled { id, through, members, global }`, or `Refused { id, code, message }`
when serving it fails (an unsupported shape, a storage error): the read
ends with that error. `members` is the result's row ids in order. It is
always present for a one-shot read, and for a live read's opening and window
changes when the read is limited or the opening could not tell what left it.
Cached rows `members` leaves out are no longer in that result; the replica
evicts them (a row a pending write touches waits for the server's word on it).
A one-shot read that admits its rows by other rows (a required include or
relation, a join, a reachability, inheritance or policy atom) is the
exception: its answer leaves a row out when the rows that admit it no longer
match, and does not ship those, so it cannot say the row itself left. The
replica asks for each cached row the read admits and the answer leaves out
whole (`ResendWhole`) instead of evicting it, and the server ships it as it
is, or its eviction. The read reports once those arrived, and only the rows
`members` lists, besides the replica's own pending versions and versions past
`through`: a stale copy of a row that admits another is not the server's
result (`INV-SYNC-48`). A windowed read reads without its window, keeps those
rows and applies its window to them in its order: what `members` lists is the
server's window, with the rows before its offset, which the replica holds once
the answer arrived.
A relay serves such a relayed read the same way.
A row is evicted only when no live read on the replica holds it: the server
also sends each live read's held rows (its results and the rows that support
them, union arms and policy rows included) as `Holds { id, added, removed }`.
A read's first `Holds` on a connection is its whole set and goes with its
opening, never before it; later ones carry only changes, after the tick's
`Rows` and `AccessLost` and before its `Settled`. The replica keeps each live
read's set in memory and across reconnects, replacing it with the read's
first `Holds` on the new connection; neither side stores it. A row a
replacing `Holds` drops that no live read holds, and that no `members` listing
evicted, is no longer kept current for the reader: the replica asks for it
again with `ResendWhole`, and the server ships it whole if the reader may still
read it, else its `AccessLost`. So support the reader lost while the replica
was away (a deleted membership row, say) leaves with the read that rested on
it (`INV-SYNC-14`).
`global` says the answer is the global authority's (directly, or through
relays that settle by their upstream), not a relay's own store.

Settles are per read: a `Settled` speaks for its read alone, and an upstream
may settle two reads at different positions (a sharded gateway settles each
as far as the shards it reads, SPEC 15). The position the whole connection is
settled through travels as `ConnectionSettled { through }`: every read the
upstream settled on the connection is complete through `through`, and nothing
it later sends for those reads lands at or below it. Only it moves the
position a replica knows its upstream through (`known`, which snapshot
references and resumes count from); neither a read's settle nor a commit's
fate does. A replica's own commits accepted past `known` are named by
transaction in the snapshot references it captures and the serializable
transactions it begins, until a `ConnectionSettled` covers them. Every
upstream sends it, an unsharded authority included (there it names the same
seq as the tick's settles), after a tick's `Rows`, `AccessLost`, `Settled`
and `Fate` messages whenever it moved, so a session that hears of a version,
a settle or a fate hears it too, and an idle session hears nothing.

A replica reads by these positions. A live result reads as of its upstream
read's settle (or `known`, when that is further), a one-shot read as of
`known`, while the store holds another writer's accepted versions of the
tables it reads past that position. The read is then a cut at the position,
which history makes exact (each row as its newest version at or before it),
plus this replica's own writes, unsettled or accepted past it. Otherwise it
reads the current state, as it always does against an unsharded authority,
whose settles and connection position move together. So a result never shows
part of a commit its read is not settled through, two results over different
upstream reads may show one commit at different moments, and a writer always
sees its own writes. A relay serves its sessions' results as its store holds
them and leaves the cut to the session, which reads by the positions the relay
passes on (§8.13). Known limit: a branch view's read reads the current state.

`known` is the connection's position, not any one result's: a live result may
read further (its own read's settle), never less far. It is persisted, and a
reopened replica rebuilds what reading by positions needs from its store
alone: the newest accepted version each table holds (an indexed `MAX(_clock)` in the accepted band),
and its own commits accepted past `known`, from its settled-transaction
records. Until its upstream settles again, every read of a reopened replica is
as of `known`, its own writes included. A replica's history pruning must keep,
for each row, its newest version at or before the lowest position a live read
or `known` reads at; a table that keeps less (latest-only) cannot be read
through a cut.

A replica treats a read as settled only once an upstream confirmed it with
`Settled`, and a subscription keeps reporting the last confirmation, at its
tier, while the link is down: a client tells a current result as one that is
settled while its link is up. Each connection starts every read over (its
answer, refusal and first `Holds` are that connection's alone, a transport
swapped in without a detach included), so what waits for the server (a first
load, a `Remote` opening, a relay's settles to its own sessions) waits for the
current connection's `Settled`. A node with no upstream settles locally
(`INV-SYNC-30`). A `Remote` read never reports rows the answer no longer lists
(`INV-SYNC-48`); `LocalFirst` and `LocalOnly` reads keep them.

**Encrypted text merges** (E2EE §5.7, on a link with
`FEATURE_ENCRYPTED_TEXT_MERGE`):

- **Marks and resolutions ship with their target row.** Whenever a row
  ships with a cell whose origin has a mark or a copy, the server ships the
  origin's mark and resolution rows of `__e2ee_merge_resolutions` in the
  same message, installed atomically with the row (§8.4.2), each as far as
  the reader may read it (R19; an inherited origin's through the head
  image, E2EE R19), and the cell's own newest mark or copy row
  on the image's key always (admitted with the image, E2EE R19). The batch
  carries the images and, per such cell, a transient annotation (§8.4.1), the derived origin. It
  is sync metadata only: never stored as history, never part of the version
  digest. Rows without marks need no merge annotations.
  Mark and resolution rows are watched, fanned out and resumed through
  their target row's watch, as supporting rows are: a read of the target
  table carries them though it does not name `__e2ee_merge_resolutions`.
  Later marks and resolutions ship as inserts with their own stream
  positions to every live read that holds the target row, and for `since`
  resumption (§8.11) a mark or resolution after `since` counts as a change
  to its target row, which then ships with it.
- **Merge inputs, eager for the writer.** A writer's fate's settled rows
  include, for each of its new marks, the ciphertexts of the `Effective`
  inputs it cannot hold (typically `held`, the version it missed) and,
  recursively, the inputs and resolution rows of those that are pending
  themselves, bounded by the cell's unresolved marks.
- **Merge inputs, lazy for everyone else.** A replica that lacks an input
  sends `FetchMergeInputs { table, branch, row, column, at }` (stored names,
  the target's branch key). The server answers with a row batch carrying
  the referenced versions and their annotations, and their mark and
  resolution rows, recursively through unresolved marks, each version under
  the row's read policy as of that version: a read of history the replica
  could already ask for, scoped to what the merge needs. A resolved mark
  needs nothing more, and a session that may read none of it gets nothing.
  The one exception is the mark asked for: when it is resolved, its own
  inputs ship as well (with the recursion still only through unresolved
  marks). A replica asks for a resolved mark only when its resolution does
  not open there, and it derives the mark instead (E2EE §5.7, "The stored
  resolution wins"), or when a chunked resolution's chunks have not
  arrived yet (the row is then `merge-pending` until they or the inputs
  do).
  A mark whose cell a copy of the row on another branch key inherits, which
  the session may read (or the base row it reads through a branch view),
  is answered with its mark and resolution rows (E2EE R19, read through
  the head), never with the base's versions.
- **A history or past read ships a listed row's current image only when the
  reader may read it** (its read policy, on the current version). Otherwise
  the image's content is not the reader's to see: over a link that
  negotiated `FEATURE_HIDDEN_CURRENT`, a `CurrentHidden { table, id, key, at }`
  goes ahead of the rows, naming the current version's seq. The replica keeps
  the newest listed version as the row's current row, which its history reads
  need (a version reads its current row's deletion and gate), under a
  `_jazz_withheld` marker that its reads of current rows skip; an older
  image keeps the marker, and an image at or after `at`, or an `AccessLost`,
  lifts it. A relay that holds such a marker passes it on to its sessions.
  A store whose marker table predates `at` gains the column with its first
  positioned marker, never on open; its earlier markers have no position
  (`dev/proofs/withheld-marker-position-storage-compatibility.md`).
  A replica without the feature gets no current image either, and takes the
  newest listed version for the row's current state.
- History is never changed, so no image is ever replaced at the same seq,
  and no same-seq replacement path is needed.

#### 8.4.1 Raw rows and local derivation

`Rows { images, tx_ids }` carries row images. An `Image` is self-contained
(`INV-SYNC-7`): stored table name, row id, branch key, seq, deleted flag,
whether the version wrote content, and its stored cells by stored column name.
Images travel raw: by the authority's stored names, untranslated, whatever
schema version the session declared (`INV-SYNC-45`). The replica mirrors the
authority's physical layout (§8.10) and applies its lenses locally, so an old
client reads a new server's rows through the same lenses the server would use.

`tx_ids` names the transactions behind history versions among the images, as
(seq, writer node, writer tx): a replica lists a history version only once it
knows its `$transactionId`. It is empty for current rows.

On a link with `FEATURE_ENCRYPTED_TEXT_MERGE`, a message whose images
have cells of an encrypted text column whose origin has a mark or copy
carries one `MergeAnnotation { table, id, key, at, column, origin }` per such cell,
naming the image by (stored table, row, branch key, seq) and the cell by
stored column, with its origin: `Pending(key, at)` or `Resolved(key, at)`,
the mark the cell takes its value from, or `Stored(key, at)`, the stored
value of that version (a later version wrote the cell after its newest
mark), or `Unknown`: a relay that cannot tell (§8.13). A reader treats an
`Unknown` cell as a missing merge input (E2EE §5.7): a lenient read leaves
the row out and reports `merge-pending`, a strict one fails, until the row
arrives again annotated. An annotation may name an image the writer installs from its fate
instead (`as_written`). The replica keeps annotations in memory, bounded,
never in its store and never in the version digest; a key-holding client
also keeps them in its private local state (E2EE §5.7, §6), so it knows its
pending cells after a restart, offline too; `Image` itself is
unchanged, and a message without annotations or fates is a `Rows`. A
replica tells a cell without an annotation by its own store: a marked
cell's image always ships with the cell's newest mark or copy row, which
the replica keeps as long as it holds the row (E2EE `INV-E2EE-MERGE-7`), so
a cell with no mark or copy row there is unmarked. One with such a row and
no annotation (the cache dropped it, or the replica restarted) cannot be
told until the row arrives again annotated, unless the image is a version
that wrote the cell itself: a mark at that version is its origin, and
without one the version holds its effective value. No store from before the
feature holds a row of such a table: those builds refuse its schema
(§8.1.1).

The replica installs images into its own store and derives every result,
include tree and count with its own compiled queries (`INV-SYNC-28`,
`INV-SYNC-44`). No result sets, result keys or completeness facts travel.

#### 8.4.2 Atomic installation

A message is applied whole: nothing of it is visible before it is complete
(`INV-SYNC-10`). A message larger than one frame is split by the transport,
not by the sync layer (§8.8). A serializable commit is decided and applied
whole and reaches replicas whole (`INV-SYNC-15`). Mergeable writes apply per
column without waiting for other writes (`INV-SYNC-16`).

### 8.5 Live reads: watches, unsubscribe and cold rows

The server keeps one fan-out subscription per live read, under the session's
identity, and ships images for rows entering or changing in it. A row leaving
it ships again if the reader may still read it (a deleted row ships as its
deleted version, `INV-SYNC-17`), else it is evicted.

Per session, the server keeps refcounted watches: each live read holds the
rows of its result and their supporting rows. One-shot reads collect their
supporting rows using temporary bookkeeping and retain no watches after
their answer. Writes reconcile their rows at acceptance or refusal, including
upstream settlement through a relay, and retain no watches afterward.
A relay reconciles the same way every session it shipped one of its
unsettled versions to (another session's pending write), by a one-shot
answer or a live read that may have ended since: once that version settles,
the row ships again as it is now, or is evicted. It looks at the rows
written since its last tick, which every change of a row's version is among,
not at every row that waits. The replica orders such a version after every
authority position, so no later answer's `members` can retire it.
A row version ships at most once per session across all its reads (`INV-SYNC-8`).
This state lives only in the serving process and is released on disconnect
(`INV-SYNC-27`).

`Unsubscribe { id }` releases the read's watches. A row no watch holds stops
being kept current: the replica keeps it as a cold copy, which local reads may
still return, and a later read that covers it brings it up to date (its
opening ships what changed, and its `members` drops what left). The same
cold-cache behavior applies after a one-shot answer or a settled write when
no live read covers the row. Its `since` checkpoint remains usable: a later
read reconciles changes, deletions and access changes before settling.

### 8.6 Policy narrowing and eviction

The server applies the session identity's read policy before shipping any
image, supporting row or count (`INV-SYNC-13`), and ships accepted rows only,
never another node's pending or refused writes (`INV-SYNC-12`).

When a reader loses read access to a watched row it holds, through a write
or a policy change, the server sends `AccessLost { table, id, key, hidden }` and the
replica drops its copy (`INV-SYNC-14`). `hidden` says the row still exists as
a version the reader may not read, rather than being gone: in a branch view
over a base it still overrides the base's row, so the replica keeps a marker
that masks that row (§8.4). An eviction of a version that still exists keeps
the session watching the row's id, since the replica may hold the row on
another branch, and later writes that leave that version unreadable send
nothing more, whichever of the session's reads watches the id; a version
that becomes readable ships again while a live read keeps it watched. The
rows a reader's own commit wrote reconcile at its settlement, without
creating a persistent watch: each ships as it is now if the reader may read
it, else it is evicted. That includes a row the reader's own write moved out
of its read scope, live read or not. A write that took no access away is
the exception: where the reader could read the row neither just before nor
just after each of its commits of one server tick (it may not have existed),
the row is still at the version those commits made, and none of the
session's live reads reads its table, the global authority's fate confirms
each of those versions as written (a write-only insert, and a delete or
restore sent with it). The replica keeps them as a cold copy until a covering
read reconciles it.[^write-only-own-rows] A row those commits deleted
stays only if they made it too: any other row the reader deleted and may not
read is evicted, and its fate does not name it. A
version another writer superseded it with, a row a live read covers, or a commit a relay accepted for its session (other than
the writer's own store, which serves its sessions what it holds) reconciles
as any other written row. A refused commit takes no access away: its rows
ship again only where the reader may read them, and a cold copy of a row the
reader lost access to otherwise stays until a covering read. Local copies are not a redaction
boundary; eviction keeps the replica coherent, not secret.

[^write-only-own-rows]:
    Why a write-only own row stays. An insert needs no read access, but an
    update, upsert, delete or restore acts on the writer's own prior row,
    and its replica stages it over the accepted version it holds, founder
    metadata (the accepted creation stamp) included. A writer that inserts
    into a table it may not read and then queues a delete or restore, or has
    a later edit refused and falls back to its accepted row, needs that row
    as its base. Before this rule, the row was evicted as soon as the insert
    was accepted, so the writer had nothing to build on. The motivating case
    is E2EE's key and recipient tables, where a client writes rows meant for
    other readers and may still need to delete or restore them. Each
    condition guards one case where keeping the row would be wrong.
    Unreadable just before and just after each commit: a write that moved a
    readable row out of the writer's scope (an out-of-scope update) did take
    access away, and is evicted as usual. Still at the version the writer's
    own commits made: a row another writer superseded is not the writer's to
    keep, and reconciles to the authority's version. No live read of the
    writer reads its table: a live result must match what the authority
    would send it (`INV-SYNC-14`), so a covered row reconciles as any other.
    Made by the same commits, if deleted: a relay the writer goes through may
    have let go of a row the writer may not read, while the writer still holds
    it, so a fate naming a version of it would name one the relay does not
    have. The server cannot tell such a link from a client's own, so a client
    drops its copy as well, and can no longer restore the row.

`CheckAllowed { id, action, acting }` asks whether the session would be
allowed an action now, without writing; `CheckAllowedResult { id, result }`
answers it.

### 8.7 Mergeable and serializable delivery

Delivery is per row. A mergeable commit's rows ship as they change, and a
reader may see some of its rows before others reach a read it has no
subscription covering. A serializable commit is applied whole at the
authority, so every read that covers its rows sees all of them at the same
seq. A subscription never holds a transaction as a unit of membership
(`INV-SYNC-7`).

### 8.8 Transport parts and size limits

`encode_frames` turns a message into one frame, unless its encoding outgrows
one frame (a large first result, one commit's fan-out, a large commit). Then
it travels in as many parts as it takes: each part is a frame whose first byte
is `0xFF` (more parts follow) or `0xFE` (the last part), followed by a slice of
the message's postcard bytes. `FrameJoiner` joins them back into one message.
Postcard variant tags are below `0x80`, so a part marker never begins a whole
message. Any message may be split, and no message knows it was.

A receiver treats these as the peer's error and ends the link: a frame that
does not decode, a whole message between a split message's parts, a last part
with no leading ones, and parts beyond the joined-message ceiling.

A sender hands a split message's parts on in order and never restarts one: a
part a full queue refuses waits ahead of anything sent later
(`WireTransportAdapter`). A disconnect drops a half-received message with the
connection.

Limits:

- An encoded frame is at most `MAX_WIRE_FRAME_BYTES` (2 MiB); a part carries
  at most that less the carrier's prefix room.
- A joined message is at most `MAX_LOGICAL_MESSAGE_BYTES` (256 MiB); a
  sender refuses a larger one ("not supported yet") rather than send it, and
  a server whose message is refused ends the session with a never-retry
  error. A server joins an untrusted session's split messages only up to
  `MAX_UNTRUSTED_MESSAGE_BYTES` (8 MiB, its connection's queue budget); an
  untrusted replica rejects its own larger commit before sending it, as a
  rejected fate, so the session survives.
- A split message spans at most `MAX_WIRE_BATCH_FRAMES` parts, and each frame
  is within the frame limit. A refused message's parts are dropped at once.
- A server ships a session's rows as `Rows` of at most a quarter of the
  joined-message ceiling of images each (live and one-shot answers alike), so
  a result of any size travels. One commit's versions (one seq) stay in one
  `Rows`.
- A WebSocket batch carries at most `MAX_WIRE_BATCH_FRAMES` frames; senders
  split batches by bytes across binary messages.
- `PushChunks` and `Chunks` flush at half a frame of node bytes, so each fits
  one frame. A range pull is answered with at most 4 MiB of node bytes, one
  `ChunkRequests` with at most 16 MiB; a read past them pulls again.
- A session's large-value ingress is rate-limited per window by server
  policy; commits over it are held, with the messages that could observe them
  (§8.2.1).

There is no transport compression on the SQLite path.

### 8.9 Schema versions and write admission

The version handshake is one exchange, on every link (a socket, or a worker
and its tab). `Join { version, known }` is the first message on every
connection: `version` is the schema version the session reads by, and `known`
the catalogue the replica keeps (§8.10). This `Join.known` lists schema
versions; it is unrelated to the connection position `known` of §8.4. Its queries use that version's names,
which the server resolves to stored names, and the server serves them in that
version (its result order and lens). Writes, images and evictions travel by
stored names whatever the session's version (§8.4.1), so no message switches
it. A version the server has not admitted is named like the server's current
schema. The server never holds a `Join` behind an unadmitted version, and
answers it with one `Welcome { admitted, catalogue }` ahead of any row:
whether the version is admitted, and the catalogue the replica lacks. This is
a sync message, not part of `WireFrame::Hello`: in-process links have no wire
Hello, and a catalogue may need splitting (§8.8), which a Hello cannot.

`SchemaAdmission { admitted }` tells the session when its version's admission
changes after the `Welcome`. Until it is admitted, the server holds the session's
reads (a draft awaiting its lens), so a read that needs the server fails
with the reason rather than waiting out its budget, and refuses its commits
(below).

A commit names no schema version. Its writer resolves each op's table and
column names to stored names under the schema view that wrote it when it
records the commit, so a pending commit is the same after an upgrade or a
reopen, and one transaction may write through views of several versions. An
insert or upsert names every stored column its writer's version has: the value
given, else that version's default, and a column an earlier lens dropped with
that lens's backwards default (the writer's version descends from it, so the
writer knows it). An upsert's defaults apply only if it creates the row.
The receiver (the authority, a relay, or the replica replaying its own
pending commits) applies ops under its stored view: the current schema named
by stored names, with the stored columns only other admitted versions name,
governed by the current policies. A column an insert leaves out, which the
writer's version lacks, is one a later version added: a copy of a source it
gives takes the source's value, any other takes the stored column's default (a
lens-added column's lens default); a branch column it leaves out keys the row
by its immutable default (`INV-BVIEW-19`). The receiver never applies a
dropped column's backwards default: only a writer that descends from the drop
names it. Offline, a pending commit replays the same way, so the columns only
its version has stay visible through that version's view. A serializable
commit's reads stay in a version: each names the version its query is in, and
the authority evaluates it there.

A commit naming a stored table or column a server does not hold was written
under a version it has not deployed (`INV-SYNC-52`), and is refused there, at
once, with reason `schema_version_not_deployed` (code `write_rejected`): the
app that wrote it was released ahead of its schema, a deploy error that
waiting would hide. So is every commit of a session whose `Join` declared a
version the server has not deployed. The replica rolls it back like any
refused write; the session goes on, and the commits after it upload. A write
through a view of an undeployed version, from a session on a deployed one,
that names only stored columns the server holds (the version changed only a
default, a nullability or an enum's values) is not refused for its version:
its stored names say all it means, and the server validates it under its
current schema (required columns, types, enum values, policies) like any
other write. A server holding a session's reads behind an unadmitted version
refuses the commits behind them the same way. A relay (a worker serving tabs)
refuses only while it is linked to an upstream that sent its catalogue on that
connection, so it knows every version the authority deployed; until then, and
while offline, it holds such commits. A store with no upstream at all is the
top of its tree and refuses at once, so a worker that will sync becomes a
replica (or is given a link hint) before its tabs write. Its `Join` lists only
the versions whose schema it holds in this process, so a version an earlier
process mirrored is sent again and the relay serves it as before. A refusal's
message names tables and columns as the current schema does.

A replica opened without tables, by a host that uploads or wipes what the store
holds and does not know its app's schema, writes nothing itself. Its `Join`
declares not its own version, which no server deployed, but the one its newest
pending commit was made under, or the latest it holds if that is not recorded.
A commit does not tell the server which version wrote it, so the replica sends
none, and none is refused, until the server has confirmed every version it
holds, on this connection or an earlier one, and this connection's catalogue
has arrived. Nor does it send any while one updates a number that the declared
version reads otherwise than its writer's (a counter against a plain number),
or over a link that did not negotiate `FEATURE_ENCRYPTED_TEXT_MERGE`, as it
can't tell which columns are encrypted. Nor does it send any if one of them was
made under a schema version of an encrypted app: without encryption hooks, it
can't tell which of them must wait. If a write's version isn't recorded, holding
any schema version of an encrypted app is enough.

The authority evaluates every write against its own policy data. A relay may
keep and retry pending writes but cannot accept them or make them `Global`.

### 8.10 Catalogue

A replica's `Join` lists in `known` the schema versions whose stored names it
keeps, each with `names_digest` of those names. The server answers in its
`Welcome` with the catalogue `{ namespace, versions, cells, defaults,
confirmed }` (in that order: the wire is positional),
carrying every admitted version the replica lacks or names otherwise, in
admission order, ahead of any row; and again, as a `Catalogue` of the same
fields, whenever its store admits a version or learns more of its authority's
catalogue.

- A `CatalogueVersion` is a structural schema (without permissions) plus, per
  table, its name and stored name and, per column, its name and stored name.
- A `CatalogueCell` is a stored column a lens fills: a copy of stored column
  `source`, or a dropped column's backwards default, from version `since` on.
- A `CatalogueDefault` is the default a stored column of the versions sent
  was added with (`ADD COLUMN ... DEFAULT`, read from the sender's DDL), which
  rows written before it read. A lens's default for a column it adds is in no
  schema, so a replica that mirrors the version adds a column it lacks with
  this one and reads old rows as the authority does. It is a value, an enum
  default by its variant's name (tags are each store's own, §10.8). A default
  that is not of the column's type, or not one of its variants, is left out:
  the column is added as it would be without it, and the catalogue applies.
- `namespace` is the authority's, once the sender knows it. Table and column
  identities are UUIDs derived from it and the stored names, so the authority
  mints them and replicas only mirror them. An authority without a namespace
  persists the provisioned UUID or generates one on open. A configured UUID
  must match an existing namespace. A copy of the store taken before any replica
  connected carries it (`INV-SYNC-54`). A replica that keeps another
  namespace follows another history than the upstream's: the upstream's
  store was recreated, or it is another app's. Nothing on the wire tells
  these apart. The replica refuses the link with `AuthorityChanged` (below).
- `confirmed` lists the versions whose names are the authority's, each with its
  names' digest: every version the authority admitted, or, from a relay, those
  its upstream confirmed. Only a confirmed version's tables and columns have an
  identity; a version only the replica admitted has none until the authority
  admits it too.

Each `CatalogueVersion` decodes on its own. A version whose public schema
names a variant this build does not know (a column type or other enum case
from a newer Jazz) does not fail the message: the replica skips it, with its
`CatalogueCell`s, and reports it with `Reason::SchemaVersionUnsupported`
(`Db::unsupported_schema_versions`); the versions it can read are taken as
below, and the link stays up. Rows written under a skipped version still
arrive, with the columns of the versions the replica knows. A version that is
corrupt (malformed JSON, truncated bytes, a wrong type for a known key, or a
known shape that does not compile) still fails the message, as before. A key
this build does not know is dropped when reading, so a version read without
it may be another version than the one sent. A replica therefore takes a
version only if the id it computes for it is the id sent (`INV-LENS-1`);
otherwise the version carries keys this build ignores and is skipped the
same way. A skipped version is never admitted. The wire is unchanged.

A relay serves only the versions it can read: it skips the others as any
replica does and does not pass them on. A relay must therefore be at least
as new as the app's schema; a client on a version its relay cannot read
gets that version from no one.

The replica admits each version under the authority's stored names, renaming
tables and columns it had named otherwise while it did not know them (for
example, a table created offline under a newer local schema). It then runs the
lens fills itself, since a copy lens's fill does not bump row seqs and
therefore never ships. Lens semantics are chapter 10.

A relay that mirrors a new catalogue owes its own sessions the versions they
now name otherwise, so a tab follows its worker's names. Mirroring is whole or
not at all. A catalogue the replica cannot mirror drops the link, and every remote read
fails with why; local reads are served as before. That is a table it stores
under the name the upstream stores another table as, another app's namespace,
or a stored column it keeps with another type than the upstream's (each added
a column again under the same fresh stored name while apart): values of one
type are never read as another's.

A replica that keeps another namespace than its upstream's refuses that link
with `ErrorCode::AuthorityChanged` (`INV-SYNC-54`). Its rows, watermarks and
pending writes belong to the history it followed, so:

- it uploads none of its pending writes to that upstream: a replica that
  already keeps a namespace sends commits on a new link only once its
  `Welcome` mirrored;
- its remote reads (those open and those opened later) fail with the error,
  and so do `Global` waits on its writes still pending; `Local` waits and
  local reads are served as before, and the pending writes are kept;
- a relay fails the `Remote` reads it relays for its sessions (live and
  one-shot, open and opened later) the same way, with the same code, once
  each; its sessions' local-first reads read its store, their local view,
  as when there is no server. A read opened on a new link before its
  `Welcome` is not failed with the last link's refusal;
- the link reports the refusal to its host (`Db::upstream_refusal`), which
  stops it instead of retrying: a retry would be refused the same way. Only
  a new link (an explicit reconnect) tries again, so the old authority back
  behind the URL syncs as before.

Nothing resets the replica's store on its own: an app syncs with the new
authority once it resets the store (`deleteClientStorage()` in jazz-tools),
which discards the writes that never reached the old one.

### 8.11 Resuming reads from `since`

A replica persists, per read identity, the positions its result last settled
through, in `_jazz_watermarks` (one `through` seq) keyed by a digest of the query, binding,
`include_deleted` flag, the view it asked for and reader identity (not the tier or wait, and not the
schema version: the key is over stored names). On reconnect or reopen, it
sends `Read { since, span }` with that position.
Repeated current-state one-shot reads reuse the same checkpoint as live reads.
Historical one-shot reads (`at` set) and one-shot reads of non-current
views always open fully.

A store with an upstream connection ignores downstream `since`: its partial
cache may lack the history needed to reconstruct prior membership and access.
Thus a SharedWorker sends tabs full supporting-row sets for both read spans,
but uses its own checkpoints to reduce responses from the authority.

The responder opens a resumed read one of three ways:

- **Fresh**, when it cannot resume: the store is a relay (its store may be
  cold, and its seqs are not the ones its sessions resume from), the read is
  a flat join, an aggregate, a relation or a history read, the
  session has its own claims (policies read them, and they are not part of
  what the client resumes from), `since` is past what the store serves (a
  reset store), `since` is at or before the current schema's activation, or
  `since` is below the newest delete the store purged of a table the read
  depends on (ch. 4 §4.9, `INV-HIST-35`): no version after `since` records
  that delete, so a resume would leave the replica's copy of the row live.
  The opening ships the whole result (`INV-SYNC-24`).
- **Since**, when no membership input moved: no table the read, its supporting
  rows or their policies read has a version after `since`. The opening ships
  only rows with a seq after `since`.
- **Diff**, when a membership input moved: rows may have entered the result
  without changing. The authority evaluates the result as of `since` and ships
  every row not in it, rows that changed after `since`, rows it held then that
  have since left (as they are now, or their eviction), and supporting rows
  whose access changed. A window (`limit`, or the prefix through an
  `offset` a replica asks for) resumes the same way: its own table is one
  of its membership inputs, so any write to it takes this path, and rows
  pushed out of the window or let into it without changing are judged
  against the window as of `since`; its opening's `members` drop the ones
  that left.
  A row on several branches is judged by its versions, not by its id: one
  that entered the result on another branch ships, though the replica held
  the row. Versions one commit wrote on several branches share
  their position: the branch tells which of them entered.

Each ends with a `Settled` (and its `members` where §8.4 calls for one), so a
resumed read leaves the replica with the same rows as a fresh one
(`INV-SYNC-25`, `INV-SYNC-11`). A replica that cannot read its watermark opens
the read fresh.

A watermark claims the replica holds the result as it settled. Two events make
that untrue for results the replica cannot name, so the replica forgets every
watermark when either happens, and each read opens fresh until it settles
again:

- an `AccessLost` for a row the replica held: a result settled earlier may
  have held the row, and a resume from it would count the row as held after it
  became readable again. One for a row it holds no image of changes no
  result, so the watermarks stay (a hidden one still writes its marker, which
  masks rows but holds none);
- a row asked for whole (§8.12): until its whole image arrives the replica holds
  a stale version, so it also stores no watermark meanwhile.

### 8.12 Large values

Chunked large values (SPEC 19.8) travel by reference. A writer pushes a new
value's nodes in `PushChunks` before the commit that uses them; the server
holds them under a receipt until the commit arrives or the receipt expires. A
replica that lacks nodes of a value it reads sends `ChunkRequests { pulls }`,
each citing the row version that holds the value (by stored names), and the
server answers only for a version the reader may read, with nodes of that
version's tree (`Chunks { nodes, missing }`). A row is installed only once its
chunks are present (`INV-SYNC-46`).

Two optional exchanges are negotiated by `Hello` feature bits; protocol
version 6 is unchanged, and their messages take new tags after the existing
ones, so a peer without the bit neither sends nor receives them:

- `FEATURE_CHUNK_ACKS` (`1 << 28`): the server answers each `PushChunks`, once
  its nodes are stored, with `ChunksStored { through }` (tag 30), `through`
  counting the session's pushes on this link from 1. A relay sends it only
  once its own upstream stored the nodes (SPEC 19.8, Relays).
- `FEATURE_CHUNK_RESUME` (`1 << 29`): before pushing again the nodes of a
  commit whose push started on an earlier link, the client sends
  `HeldChunks { id, hashes }` (tag 31) and waits for `Held { id, held }`
  (tag 32), a bit per hash (least significant first) set where an unexpired
  receipt of the session's author holds it. `HeldChunks` counts as a push for
  `ChunksStored`.

Within a session the server ships later versions' chunked cells as deltas over
the version it last shipped of that row. A replica that cannot apply a delta
(it lacks that base version) sends `ResendWhole { rows }` for those rows, and
the server ships each whole or evicts it. A row also names a seq when the
replica's own commit produced it there and the replica could not install it
(§8.3): the server ships that version too, if superseded and still readable,
but only if a commit by one of the session identity's nodes produced it. Any
other seq is ignored: it could name a version the session could not read when
it was current. The replica sends the `ResendWhole`
again on every new connection until the whole image arrives, and stores no watermark
meanwhile (§8.11). A live read's rows are never declared this way: its opening
brings them up to date from `since`.

### 8.13 Relays

A relay (a worker) is a replica of its upstream and the authority-facing store
for its sessions (tabs). It serves a session's reads from its store per the
read's tier, asking its upstream with the same `Read` where the tier needs
the authority's answer, and tells its sessions the authority's seq it knows
(`served_through`), so a session's snapshot is one the authority validates as
it is. It ships its unsettled versions at their pending `_clock`, each with its
writer (`Image.written`), and a session stores them there: a relay keeps
a session's commit clock, so a version is at the same `_clock` in every store,
and versions at one `_clock` are told apart by writer (`INV-SYNC-50`). The relay replays its pending commits (its own and the
sessions' it carries) in that order, so a commit written earlier but
delivered later goes under the later one. A session replays its own pending
commits over the relay's version of a row only when they order after it,
each branch of the row on its own, and holds its ordering clock past every
order it is shipped, so a write it makes afterwards orders last. A relay
holds its own commit HLC past every session commit it relays, so a write it
makes afterwards orders after those too. A store counts a received HLC no
further ahead than its own wall clock plus 500 ms (`HLC_SKEW_MS`, the
shard offset bound), so a far-ahead peer cannot carry its next writes past
every later write. The commit HLC is not the provenance clock: a clock seen
from another writer moves no `$createdAt` or `$updatedAt` this store
stamps. A relay uploads its
pending commits in the order it got them, which the authority's order then
follows; where that differs from the commits' clock order, a row's settled
version can differ from the one it showed unsettled (it flips to the
authority's), which is expected. On a new link a session drops the relay
versions it shows (pending versions other writers wrote) back to the newest
accepted version it holds: the link may be to another relay, or to its
relay wiped, and the one it reaches ships its unsettled versions again as
it answers the session's reads. A baseline under the session's own pending
writes stays until they settle. A session names a
relay's unsettled version it built on by the commit that wrote it
(`BuiltOn::Commit { node, tx }`). A relay stores a session's commit as its own pending
commit, answers `Stored`, and relays the authority's `Fate` (§8.3). It relays
an accepted `Global` fate only once its `known` covers the position the commit
landed at (`INV-SYNC-56`): its sessions read through it, and it answers them at
that position, so a session told `Global` earlier could read at a cut without
its own write. The fate waits, with the rows that ship with it, for the
`ConnectionSettled` that follows (normally in the same batch), and so does the
answer to a resend of a commit it settled before a restart. The upstream's
answer to one of that session's one-shot reads waits with a held fate it
covers: a `Remote` read leaves out the session's pending writes, so answered
first it would miss a write the answer has. Other sessions' reads don't wait.
Held fates outlive a detach. A link that delivers nothing sends no position, so a relay still
holding fates after its tick asks the link for one, with an empty one-shot
read, and asks again after a wait (doubling from 100 ms to 5 s, and to a
minute once it has held them a minute, when it also logs it once) while the
answer still lags the fates it holds (a sharded gateway's position, a
cross-shard hold). An ask the link refuses (it cannot read that table, as with
schema skew) carries no position: the relay asks with another table at once,
and once the link refused every table it asks that link nothing more. A relay whose host says it has no server, that is stranded or
whose upstream serves another authority history passes held fates on. A relay
whose host says it has no server never numbers accepted positions: its
sessions' commits stay pending (it answers `Stored`, and the `Fate` comes
once a server is added and decides them), a serializable commit waits for
that server rather than being validated by the relay, and it settles its
sessions' reads at the last authority position it holds. Its sessions still
converge on concurrent edits of a row, by the commits' order. A relay's `ConnectionSettled` to its sessions names the position it knows its
upstream through (`served_through`). A relayed result's `Settled` names its
upstream read's own settle, when that is past `served_through`, so the session
reads each result as of its own upstream read (§8.4). The relay passes each
move on: a later settle of the upstream read, with no change to the result's
rows here (they may have arrived through another read), goes out as a
`Settled` without members, and a move of `served_through` as a
`ConnectionSettled` to every session it has sent one before.

With encrypted text merges (E2EE §5.7) a relay decides nothing and records
no mark: it forwards its sessions' writes and resolutions upstream, and
ships the authority's mark and resolution rows and annotations to its
sessions as received, from its store and its bounded in-memory cache of
annotations (a resolution that arrived since turns a pending origin
resolved). A relay never derives an origin from its own history, which
lacks versions. A cell with no mark or copy row in the relay's store is
unmarked (§8.4.1). A row with an encrypted text cell that has one there but
no annotation (the cache dropped it, or the relay restarted) never ships
bare, since a
bare image would show a session a pending cell's value as sent: it ships
with the cell's origin `Unknown`, so the read's `Settled` and `members`
stay true, and the relay asks its upstream for the row whole (`ResendWhole`)
and ships it again once it arrives with its annotations.
A `FetchMergeInputs` it cannot answer whole from its store goes upstream,
and the relay answers its session once the inputs arrived, or after 5 s
with what it holds.

#### 8.13.1 Uploads a relay holds for its replicas

A relay that holds no encryption keys cannot tell which key a cell is sealed
under, so it holds each commit that writes a sealed cell or a space's root
until a replica of the same account, over a link with
`FEATURE_HOLDS_UPLOADS` (`1 << 27`), says what becomes of it (E2EE §5.4).

- A replica that knows a commit may go up says so right behind it:
  `SettleUpload { id, Send }`. There is no round trip, and the commit does
  not wait if the replica closes. A commit it sends again on a new link it
  leaves to the relay's question: only the relay knows whether it went on.
- For any other, the relay sends `HeldUploads { held, gone, refused }` to
  each such replica: the commits it holds, in the order they will go up,
  with their writes and whether each may have been sent before; those it holds
  no longer; and those that replica had it refuse, with whether that was in
  time. Each message has the changes
  since the last one. A sealed cell longer than the prefix that names its
  key is cut to that, unless the replica asked for it whole.
- The replica answers each commit once it can: `Send`; `Whole`, to be sent
  the cells whole; `Resealed(ops)`, the same writes sealed again; or
  `Refused(error)`. The relay stores resealed writes before it sends them,
  and takes only the sealed cells from them. Any replica of the account may
  answer for another's commit, also for one that is gone.
- A discard by the app is a `Refused` too. The replica repeats it on a new
  link until the relay names it in `refused`.
- What the relay was told is in memory: opened again, it asks again. The
  commits themselves are stored as every pending commit.
- A replica without the feature is not asked, and its commits go up at once.
- A replica that holds no keys itself (a backend's) answers nothing.
- The refusal of a commit that may have been sent is too late.

### 8.14 Thin clients

A thin client holds no replica. It negotiates `FEATURE_THIN_RESULTS` in its
`Hello` on the ordinary `/ws` route, after the same prelude and admission as a
sync client, and then exchanges only `WireFrame::ThinRequest` and
`WireFrame::ThinResponse` (postcard tags 4 and 5), outside the ordered
channels. The server answers a thin connection with no sync session: a thin
connection that sends any other frame after its `Hello` ends with
`MalformedFrame`.

A request or response whose frame is over a wire frame (2 MiB, less the
carrier batch's prefixes; a row holding a large value, or a write of one)
travels as `WireFrame::ThinPart`s (tag 6): its encoded frame cut into
consecutive pieces, each naming the whole frame's length (`total`), sent
back to back with no other thin frame between. The receiver joins them and
decodes the frame once it has `total` bytes. Every part but the last
carries a full part's bytes (a wire frame, less room for its own header);
any other frame inside a split one, a part naming another length, an empty
or short part, or one past its frame's end ends the connection with
`MalformedFrame`. A frame over
`MAX_THIN_MESSAGE_BYTES` (32 MiB) is not sent: the client refuses such a
write or subscription itself, and the server answers such a result with a
`TooLarge` error for that request alone (ending a live query), keeping the
session; a result whose rows alone are past it is refused before it is
encoded.

The server admits each thin request before it keeps its bytes: a whole
request on arrival, a split one at its first part, by `total`. Every
request needs room in its session's budget (the most one request takes,
32 MiB); a split one also needs room in the server's
(`THIN_INGRESS_SERVER_BUDGET`, 256 MiB across every thin session), so
requests that fit one frame never queue behind other sessions' large
writes. The room is held until the request has run. Without room the
connection reads nothing more of its socket, so the client's sends back up
and a burst of large writes slows down instead of ending the session; it
goes on writing answers, pinging and closing on shutdown meanwhile, and the
wait does not count as the peer idling. Because the connection reads nothing
while one request waits, that session's later requests wait behind it too,
even small ones that would have room. A split whose next part does not
arrive within `THIN_PART_TIMEOUT` (90 s) ends its connection with a
retryable `Backpressure` error, releasing its room. These budgets bound
what the server holds of incoming requests; answers waiting for a client
that does not read are not bounded yet (#4865).

A read or row write that needs large-value bytes held only in a network
chunk store (`s3()`, Vercel Blob; after a restart, say) never fetches them
on the store thread, which serves every session. The request is parked: the
store's fetch lane reads the bytes beside the store thread, with its
backoff, and the parked request runs again on the tick after they land.
Until then it keeps its admitted room, so that session's later requests wait
behind it, in order, while other sessions are served as usual. A fetch that
fails answers the request with its `Storage` error, and later reads of
those bytes are refused with it at once until the fetch backoff ends.

- A thin session is served as its admitted identity and claims, exactly as a
  sync session with that admission is (§8.6): reads see what its policies let
  it see, and writes are admitted and authorized as `WriteIdentity::Session`.
  A trusted backend link is served as SYSTEM.
- The client first declares the schema it was built against
  (`ThinOp::Schema`, the public schema JSON the bindings open with); the
  server takes its version id, as a replica opened on that schema would
  declare it. Every later request is resolved against that admitted version,
  governed by the current schema's policies, as a sync session's declared
  version is (§8.9). A version the store has not admitted is refused with
  `SchemaNotDeployed`; nothing else is served before a version. The server
  runs a session's requests in order, so a client may send its schema and
  first requests together, right behind its `Hello` (§8.1.2), and each
  resolves against the schema declared before it. The TypeScript thin client
  sends its schema and live queries this way, and other requests once the
  schema is bound.
- Request options are the JSON the native bindings take for the same call:
  read options (`tier`, `include_deleted`, `read_view` with branch head and
  frozen base, ...) on `Query` and `Subscribe`, and write options (`rowId`,
  `branch`, `head`, `base`, `updatedAtMs`) on writes. Options that name an
  author or attribution are refused: a thin write always runs as its session.
- `Query` answers once with binding-codec row batches (a relation snapshot
  for a query with array relations). `Subscribe` answers with a stream of
  binding-codec subscription deltas, the same bytes the WASM and Node
  bindings hand to JavaScript, until `Unsubscribe` (answered `Closed` on the
  live query's id, then `Ok`) or an error that ends it.
- Exact snapshots v1 is an opt-in authority extension on wire v6.
  Only trusted backend and admin links to a native authority may negotiate
  it. A gateway forwarding a user session authenticates the WebSocket
  upgrade with `X-Jazz-Admin-Secret` for this capability alone. The prelude
  still determines the session's identity and permissions. A backend-stated
  user session alone cannot opt in. Client relay links cannot opt in.
  `FEATURE_EXACT_SNAPSHOTS` (bit 23) enables `CloseSnapshot` (appended thin
  op tag 19, postcard fields `at: u64`, `transaction: Option<String>` in
  order). The authority closes through the requested position and, if an
  id is supplied, opens a serializable transaction at exactly that point.
  It answers `Ok` or an error. A pending hold or a clock tick that has
  not finished can prevent closure. A supplied position grants no history
  access. Transaction reads require complete results under the session's
  permissions. On sync links negotiating this feature, a pinned or frozen
  read likewise closes through its position or returns `Refused` instead
  of clamping it. Existing frame encodings and persisted snapshot references
  are unchanged. A peer must not send tag 19 without negotiation. Links
  without this feature keep the existing as-of behavior.
- `UpdateLargeValuesWithOptions` is `UpdateLargeValues` with JSON write
  options `{ head, base?, updatedAtMs? }`: partial-value updates through a
  branch view (ch. 19 §19.12). It is an appended op (postcard tag 18) behind
  its own feature, `FEATURE_THIN_VIEW_PARTIAL_UPDATES`, which servers that
  serve it advertise: a server without it cannot decode the op and would drop
  the link, so a client sends it only over a link that negotiated the feature
  and otherwise refuses the branch-view edit locally, unsent. An older client
  never offers the feature and keeps every existing frame byte for byte.
- `Insert`, `Update`, `Upsert`, `Delete`, `Restore`, `UpdateLargeValues` and
  `UpdateLargeValuesWithOptions` outside a transaction commit on the authority and answer `Written` with the
  row and the server seq of the version they left; the write is globally
  durable when the answer arrives. A client-chosen row id is honored on
  insert.
- A standalone `Insert`, `Update`, `Upsert`, `Delete` or `Restore` may name a
  `writeKey` option, `{ node: <32 hex digits>, seq }`: the client's own id
  for it, a node the client picks and that node's counter, in the order the
  client makes its writes. The server makes the write as a commit whose
  writer is derived from the session's author and the client's node
  (`origin_node`, an RFC 9562 version-8 node with a fixed tag), at the client's counter
  (`Db::write_as_origin`): every server derives the same writer, and no
  other author can name it. No session commits as such a node. The
  authority records the commit's fate under it; a replica uploads it under
  it, which the authority dedups like any resent commit (§8.2), and never
  infers from pruned entries (a client's commits reach it through any
  server, so out of order). A write that fails, or makes no commit, records
  nothing, and the next commit does not inherit its id. A write whose key
  the store already knows for the same author is not made again: it answers
  `Written` with seq 0, or the first one's refusal as uploaded through a
  replica. A client resends a write for at most 10 minutes after its first
  send (the TypeScript thin client's `THIN_WRITE_RESEND_WINDOW_MS`); after
  that the write ends with its outcome unknown. Such a client says so by
  naming a node tagged `jzRB` (an RFC 9562 version-8 UUID), from which
  every server derives a writer tagged `jzTB` instead of `jzTW`; an earlier
  client names a random node, may resend any time, and its entries are
  kept. The authority drops the
  dedupe entry of a `jzTB` writer's commit one hour after it recorded it, on its own
  clock (`ORIGIN_ENTRY_RETENTION_MS`), if the commit was refused or wrote
  only latest-only tables (SPEC 4 §4.9), and the writer node's interned
  row once the node has no entry left. Any other accepted commit's entry is
  also its history's record (history reads name its versions by it, and
  later writes build on it), so it is kept, as every writer's is. Entries
  are dropped oldest first, a bounded batch per thin-writer entry the
  authority records, so pruning costs what it drops; a store that takes no
  more thin writes keeps what it holds. An entry is recorded no earlier
  than the write's first send, so every resend inside the client's window
  finds it. Known limit: a replica that holds an origin commit's upload for
  more than an hour while the client resends the write through another
  server could apply a latest-only write twice. Entries recorded before
  the authority ran a build that records their ages are never dropped.
  The window is measured on the client's wall clock and the hour on the
  authority's: a client clock set back lengthens the window, and an
  authority clock set forward drops entries early.
  During a rolling upgrade, a server from before the `jzTB` writer derives
  `jzTW` for a marked client where a newer one derives `jzTB`, so a resend
  that crosses server versions is not deduped against the first send.
  The authority does not record its own refusal: a resend of a
  write it refused runs again, against current state. On a replica, seq 0
  can answer a write still pending upstream. An insert with a key names its
  `rowId`; a staged write names no key. So a client resends a keyed write
  its connection left unanswered, in order, on its next connection, through
  whichever server of the authority it reaches, under the same credential.
  The TypeScript thin client does, with one node per runtime; a write left
  unanswered when the credential changes ends with its outcome unknown, as
  the new one may name another user. `UpdateLargeValues`,
  `UpdateLargeValuesWithOptions` and streams take no key: one their connection left unanswered ends with its outcome
  unknown.
- `Begin` opens a mergeable or serializable transaction under a
  client-chosen open-transaction id, owned by that session. A write naming it
  is staged and answered `Staged`; a refusal decided by the row's state, or a
  serializable conflict, is kept and reported by `Commit`, as the bindings
  report it. A `Query` naming it reads the transaction's own staged writes.
  `Commit` answers `Written` with the commit's seq; `Rollback` abandons it. A
  connection that closes abandons its open transactions.
- The app's backend (`createJazz`, the Rust endpoint) serves a thin
  connection's transaction requests itself, so the core never holds a
  transaction open between calls: `Begin`, `Commit`, `Rollback`, every
  request naming an open transaction, and the chunks, finish and abort of a
  stream begun in one. It splits the connection's frames
  (`jazz::thin_transactions::ThinRouter`) and passes the rest to the core
  unchanged, keeping the client's order: a request for the backend waits
  until the core answered every earlier one it answers (a live query and
  its closing excepted), and frames for the core wait until the backend
  answered every earlier request for it. The transaction requests are
  served (`ThinTransactions`) by a client of the session's own, in memory,
  started on its first transaction request and ended with the connection,
  linked to the core with the admission the backend gave the connection
  (the same vouched session, a device account's own token, or, for a
  trusted backend client, the backend's link) and acting with its identity.
  So the core reads and checks for it exactly as for the session, and only
  accepts the finished transaction, as an upload (§8.2):
  - A mergeable transaction's read fetches from the core first, then reads
    in the transaction, so it sees the core's current rows with the
    transaction's staged writes; a serializable one's read hydrates at the
    transaction's snapshot, as on any replica.
  - A write to an existing row loads the row from the core first. A staged
    write the backend refuses outright (invalid values, a row that does not
    exist) is answered with its refusal, and the transaction's commit fails
    with it.
  - The core checks the transaction as a whole when it is committed, in the
    state it leaves behind (SPEC 7): the order of its writes does not
    matter.
  - `Commit` answers once the core accepted the upload, or with the core's
    refusal; a serializable refusal is answered `transaction_conflict`. A
    commit the core does not confirm within 30 s is answered
    `commit_outcome_unknown`: it may have applied. Any other request waiting
    on the core that long is answered `not_observed`.
  - A connection whose requests wait 60 s past the last answer for one that
    does not come is closed (1011), and the client reconnects.
  - A backend serves at most so many sessions' transactions at once (256 by
    default); past that, a session's transaction requests are refused with
    `backpressure`.
  - The session's client opens on the schema version the connection bound
    (`ThinOp::Schema`), which the core serves pinned to it, as for an older
    replica (§8.9): a client built against an earlier version of the app
    is served as before.

  This holds for a thin connection through the app's backend. The core
  still serves thin transactions itself for one that reaches it otherwise
  (or through a backend from before this), staging each write in order,
  until such connections are gone.

- `CaptureSnapshot` answers `Snapshot` with the persisted snapshot reference
  of the authority's current frontier, for frozen branch bases.
- `BeginStream` starts a large-value insert, update or upsert of one
  column, `StreamChunk` appends to it in order, and `FinishStream` commits
  the row (answered `Written`) or `AbortStream` drops it. A `BeginStream`
  naming an open transaction stages the row write in it instead
  (`FinishStream` answers `Staged`). A stream is named by its `BeginStream`
  request id and ends with its connection.
- A thin session's answers share its connection's egress budget: a live
  query's events wait on the owner while the budget is spent.

Not supported yet: offline writes and attributed writes. A thin client asks
for offline work by upgrading to a replica.

## Open Questions

- 🔶 [#1784](https://github.com/garden-co/jazz/issues/1784) — Relay aggregation of equal reads from several sessions onto one upstream read, and coverage between reads.
- 🔶 [#1779](https://github.com/garden-co/jazz/issues/1779) — Catalogue admission and synchronization beyond the mirrored catalogue (draft schemas, admission order across relays).
