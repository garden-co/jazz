//! Client↔server sync over a message transport.
//!
//! Model: the server (the authority) is a `Db` holding complete history; a
//! client is a `Db` whose store is a partial replica of server versions
//! plus its own optimistic writes.
//!
//! * A row version is at a [`Pos`], stored as one scalar `_clock`: accepted
//!   at the authority's position (below 2^52), or pending at `1<<52 |` its
//!   commit's HLC as the store holding it took it. A relay bounds a
//!   writer's clock at ingest (`bounded_hlc`: no more than 500 ms past its
//!   own), so a commit from a writer whose clock runs further ahead is at
//!   another position there than in the writer's store; every store knows
//!   its own versions by writer (node, tx). History and as-of cuts on the
//!   client are over server versions: every pending version orders after
//!   every accepted one, so every cut at a server seq leaves them out. Two
//!   writers' pending versions can share a position, and commits whose
//!   clocks reach `MAX_SEQ` all do; the current and history tables tell
//!   them apart by writer (`_writer`).
//! * A row touched by a pending (unsettled) local transaction keeps its
//!   upstream baseline in history, below this replica's local sequence range.
//!   A transient cache selects that image during a tick; a rebase restores it
//!   and replays pending transactions in order. Settling or rejecting one
//!   is a rebase without it. Linear history: the authority orders commits by arrival.
//! * The server keeps one fan-out subscription per client query (under the
//!   client's identity, so policies apply there) and sends row images for
//!   rows entering or changing in it. A row leaving it is sent again if the
//!   client may still read it, else evicted: the replica drops its copy
//!   (INV-SYNC-14), whether a write or a read-policy change took the
//!   access. Answers carry the server seq they are complete through, and
//!   openings and windows carry their row ids so the client can drop stale
//!   cached rows.
//! * Coherence is per subscription: the server keeps a row current for a
//!   session only while one of its live subscriptions covers it. A cached
//!   row no live subscription covers is a cold copy, current again once a
//!   query covers it. A subscription resumes from the seq its result was
//!   last settled through (`since`, persisted per subscription), and its
//!   opening ships only what changed since.
//! * Serializable transactions: reads run locally at the snapshot cut
//!   (hydrated from the authority at that cut when online); the commit
//!   ships the read set with server versions, and the authority re-runs
//!   each read under the client's identity and applies the writes only if
//!   every result and every written row is unchanged since the snapshot.
//!   A stale or partial replica can only cause a conflict, never a
//!   non-serializable commit.

use crate::schema::history::{history_source_table, is_history_table};
#[cfg(feature = "sqlite")]
use crate::storage::DefaultConnection;
use crate::storage::OptionalExtension;
use crate::storage::Scoped;
use crate::storage::SqlConnection;
use crate::storage::Storage;
use crate::storage::Value as SqlValue;
use crate::values::CurrentRow;
use crate::values::query_error;
use crate::values::{
    STATE_AS_SENT, STATE_DELETED, STATE_HISTORY_DROPPED, STATE_NO_CONTENT, STATE_PURGED,
};
use crate::wire::FEATURE_ROWS_V1;
use std::cell::Cell as StdCell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::Poll;
use web_time::Instant;

use crate::protocol::{ReadViewSourceSpec, SnapshotRef};
use crate::tx::TxId;
use jazz_protocol::protocol::{PermissionAdvice, PermissionAdviceAction};
use jazz_types::large_values::chunks::ChunkRequest;
use jazz_types::time::{GlobalTime, TxTime};
use serde::{Deserialize, Serialize};

use super::*;

#[path = "merge_read.rs"]
mod merge_read;
#[path = "merge_sync.rs"]
mod merge_sync;
pub(crate) use merge_read::FetchKey as MergeFetchKey;
use merge_sync::{MergeExtras, MergeFetch, ViewBase, ViewRows, with_fate_extras, with_merges};

#[path = "large_delta.rs"]
mod large_delta;
pub use crate::options::{FirstLoad, RemoteLinkHint};

#[path = "sync_conflicts.rs"]
mod conflicts;

#[path = "sync_pending.rs"]
mod pending;
pub use crate::wire::TransportError;
pub(crate) use conflicts::Built;
pub use conflicts::CellRef;
pub use conflicts::WriteConflict;
pub use large_delta::{CellDelta, WireDelta};
pub(crate) use pending::PENDING_DDL;

/// What [`Db::upload_status`] reports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadStatus {
    /// Commits awaiting the upstream's verdict (see
    /// [`Db::pending_upload_count`]).
    pub pending: usize,
    /// When the oldest of them was committed, in Unix ms.
    pub oldest_pending_at: Option<u64>,
    /// This store's own commits the upstream refused since it opened.
    pub rejected: u64,
    /// The latest of those refusals.
    pub last_rejection: Option<UploadRefusal>,
    /// Changes whenever a commit joins or leaves the pending set, so a host
    /// comparing statuses sees every change of [`Db::pending_upload_rows`],
    /// also one that leaves the count and the oldest time as they were.
    pub pending_revision: u64,
}

/// One refused upload, as [`UploadStatus`] names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadRefusal {
    /// The public error code (`permission_denied`, ...).
    pub code: String,
    pub message: String,
    /// When the refusal arrived, in Unix ms.
    pub at: u64,
}

/// The upstream's refusals of this store's own commits since it opened.
#[derive(Debug, Default)]
pub(crate) struct Refusals {
    count: u64,
    last: Option<UploadRefusal>,
}

impl Refusals {
    fn record(&mut self, error: &Error) {
        let (code, message) = crate::binding_host::mutation_error_parts(error, true);
        self.count += 1;
        self.last = Some(UploadRefusal {
            code: code.to_owned(),
            message,
            at: now_ms().max(0) as u64,
        });
    }
}

/// Wall-clock Unix ms.
fn now_ms() -> i64 {
    web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// The kind of a version's position (SPEC 4): its [`Pos::n`]. Every
/// accepted version is [`ACCEPTED`], at the authority's position. Every
/// unsettled one is [`PENDING`], at its commit's HLC (see
/// [`crate::db::shard::HLC_EPOCH_MS`]) as this store took it, bounded at
/// ingest, after every accepted one. Two writers' pending versions can
/// share a position (every commit whose clock reaches [`MAX_SEQ`] does):
/// they order by writer node, then tx (see [`Order`]).
pub const ACCEPTED: i64 = 0;
pub const PENDING: i64 = 1;

/// The bits of a position's seq in a stored `_clock`: `_clock` is the kind in the
/// bit above and the seq below, so stored positions order as [`Pos`]es
/// do, all under 2^53 (a JavaScript-safe integer).
pub const SEQ_BITS: u32 = 52;

/// The largest seq a position holds.
pub const MAX_SEQ: u64 = (1 << SEQ_BITS) - 1;

/// A row version's position: its kind (`n`, see [`ACCEPTED`]) and its seq
/// there (the authority's position, or a commit HLC as this store holds
/// it). Every
/// accepted version precedes every pending one. Stored as one `_clock`
/// ([`Pos::t`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Pos {
    pub n: i64,
    pub seq: u64,
}

impl Pos {
    /// Every accepted version: the cut of a read that leaves out unsettled
    /// ones.
    pub const SETTLED: Self = Self {
        n: ACCEPTED,
        seq: MAX_SEQ,
    };

    /// An accepted version, by its authority position.
    pub const fn at(seq: u64) -> Self {
        Self { n: ACCEPTED, seq }
    }

    /// A pending version, at a commit HLC.
    pub const fn pending(hlc: u64) -> Self {
        Self {
            n: PENDING,
            seq: hlc,
        }
    }

    /// Before every unsettled version, after every accepted one.
    pub const UNSETTLED: Self = Self { n: PENDING, seq: 0 };

    /// Whether the authority numbered the version.
    pub fn accepted(self) -> bool {
        self.n == ACCEPTED
    }

    /// The stored `_clock`.
    pub fn t(self) -> i64 {
        debug_assert!(self.seq <= MAX_SEQ, "a seq past its kind: {self:?}");
        (self.n << SEQ_BITS) | (self.seq & MAX_SEQ) as i64
    }

    /// The position a stored `_clock` is at.
    pub fn from_t(t: i64) -> Self {
        Self {
            n: t >> SEQ_BITS,
            seq: (t as u64) & MAX_SEQ,
        }
    }
}

/// On the wire a position is its `_clock`, one integer, the same in every
/// store.
impl Serialize for Pos {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(self.t() as u64)
    }
}

impl<'de> Deserialize<'de> for Pos {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let t = u64::deserialize(deserializer)?;
        let at = Pos::from_t(i64::try_from(t).map_err(serde::de::Error::custom)?);
        if at.n > PENDING {
            return Err(serde::de::Error::custom("a position of no kind"));
        }
        Ok(at)
    }
}

/// An authority seq a peer sent (a version, a snapshot, a checkpoint):
/// refused past [`MAX_SEQ`] (2^52 or more), as a position of no kind is, so it never
/// reaches [`Pos::at`] to be masked into another seq.
pub(crate) fn accepted_seq<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<u64, D::Error> {
    let seq = u64::deserialize(deserializer)?;
    if seq > MAX_SEQ {
        return Err(serde::de::Error::custom("an accepted seq past 2^52"));
    }
    Ok(seq)
}

/// A commit's HLC as a peer sends it: refused past 2^52, as a pending `_clock`
/// holds it below the pending flag.
pub(crate) fn commit_clock<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<u64, D::Error> {
    let clock = u64::deserialize(deserializer)?;
    if clock > MAX_SEQ {
        return Err(serde::de::Error::custom("a commit clock past 2^52"));
    }
    Ok(clock)
}

/// Where a replica's result of a read last settled: authority seq
/// `through`, read in `context`, the digest of the permissions bundle and
/// claims its session was read under then (see [`SyncMessage::Welcome`]);
/// `None` for a session with neither. The server resumes a read only in
/// the same context: another bundle's policies, or the same policies
/// reading other claims, may have shown other rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Since {
    #[serde(deserialize_with = "accepted_seq")]
    pub through: u64,
    pub context: Option<[u8; 32]>,
}

/// The digest of the bundle and claims a session's reads are evaluated
/// under (see [`Store::read_context`]); `None` for neither.
fn read_context_of(
    bundle: Option<crate::catalogue::BundleId>,
    claims: &Option<BTreeMap<String, Value>>,
) -> Option<[u8; 32]> {
    if bundle.is_none() && claims.is_none() {
        return None;
    }
    let bytes = postcard::to_allocvec(&(bundle.map(|bundle| bundle.0), claims))
        .expect("a session's bundle and claims encode");
    Some(jazz_types::sha256::derive_key(
        "jazz session read context v1",
        &bytes,
    ))
}

/// `_clock` of the first version of kind `n`: `_clock < band_start(PENDING)` is
/// every accepted version (the settled-only cut).
pub(crate) const fn band_start(n: i64) -> i64 {
    n << SEQ_BITS
}

/// Transaction `seq@node`: the node that wrote it and that node's
/// counter. A commit keeps it at every hop: a relay forwards a session's
/// commit under it, and its fate comes back under it.
pub(crate) fn tx_id(node: [u8; 16], seq: u64) -> TxId {
    TxId::new(TxTime(seq), crate::ids::NodeUuid::from_bytes(node))
}

/// A message transport between a client and its server.
pub trait Transport {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError>;
    fn try_recv(&mut self) -> Option<SyncMessage>;
    /// Why this transport stopped yielding messages, once: a peer's frame
    /// it cannot decode ends the link rather than the process. The
    /// database then drops the link (a client detaches, a server closes
    /// the session).
    fn take_failure(&mut self) -> Option<TransportError> {
        None
    }
    /// Send what an earlier `send` accepted but could not yet hand on
    /// whole (the rest of a split message). `Backpressure` means some is
    /// still waiting for the queue to drain. A transport whose `send`
    /// hands on every message whole needs nothing here; one wrapping
    /// another must forward it, or the inner one's parts stay unsent.
    fn flush(&mut self) -> Result<(), TransportError> {
        Ok(())
    }
    /// The optional wire features negotiated with the peer, as far as this
    /// transport knows them; it may learn them after it was attached (a
    /// host's link learns them from the peer's `Hello`). None by default.
    fn features(&self) -> crate::wire::WireFeatures {
        crate::wire::FEATURE_NONE
    }
    /// Whether [`Self::features`] reports what the link negotiated, rather
    /// than none for want of knowing (see
    /// [`crate::wire::WireTransport::features_known`]). False by default:
    /// a transport that never reports its features is not read as an
    /// upstream that predates one ([`Db::upstream_sends_encryption_stage`]).
    fn features_known(&self) -> bool {
        false
    }
}

/// An in-process link (a worker and its tab, or tests): each side's sends
/// land in the other side's receive queue.
struct InProcess {
    outbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
}

impl Transport for InProcess {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.outbound.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    /// Both ends run this build.
    fn features(&self) -> crate::wire::WireFeatures {
        crate::wire::current_wire_features()
    }

    fn features_known(&self) -> bool {
        true
    }
}

/// Two connected in-process transports: (client side, server side).
pub fn duplex() -> (Box<dyn Transport>, Box<dyn Transport>) {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    (
        Box::new(InProcess {
            outbound: up.clone(),
            inbound: down.clone(),
        }),
        Box::new(InProcess {
            outbound: down,
            inbound: up,
        }),
    )
}

/// A byte-frame transport (a socket).
pub use crate::wire::WireTransport;

/// Frames messages with postcard over a byte transport.
pub struct WireTransportAdapter<W> {
    wire: W,
    joiner: FrameJoiner,
    /// A frame failed to decode: nothing more is read, and
    /// [`Transport::take_failure`] reports it once.
    failed: Option<Option<TransportError>>,
    /// The parts of a split message a full queue held back after its
    /// first went out. They go ahead of anything sent later: a reader
    /// joins parts in order, so the message is never sent again from its
    /// start.
    unsent: VecDeque<Vec<u8>>,
}

/// The largest encoded message one wire frame carries, leaving room for
/// the carrier's count and length prefixes.
const MAX_MESSAGE_FRAME_BYTES: usize = jazz_protocol::protocol_limits::MAX_WIRE_FRAME_BYTES - 64;

/// The first byte of a frame carrying a leading part of a message too
/// large for one frame: more parts follow. Postcard writes a
/// [`SyncMessage`]'s variant tag as one byte below 0x80, so neither part
/// marker begins a whole message, a `Hello` or a `WireFrame`.
const PART: u8 = 0xFF;
/// The first byte of the frame carrying a split message's last part.
const LAST_PART: u8 = 0xFE;

/// `message` as wire frames: one frame, unless it outgrows one (a first
/// result, one commit's fan-out, a large commit). Then its encoding
/// travels in as many parts as it takes, each behind a part marker, and
/// [`FrameJoiner`] makes them one message again. Splitting is a transport
/// matter: any message may be split, and no message knows it was. A
/// message beyond the logical message ceiling no reader joins is refused
/// here, not sent.
pub fn encode_frames(message: SyncMessage) -> Result<Vec<Vec<u8>>, TransportError> {
    encode_frames_for_peer(message, crate::wire::current_wire_features())
}

/// Frame a message using the formats the peer negotiated.
pub fn encode_frames_for_peer(
    message: SyncMessage,
    features: crate::wire::WireFeatures,
) -> Result<Vec<Vec<u8>>, TransportError> {
    let bytes = postcard::to_allocvec(&rows_wire::ForPeer {
        message: &message,
        features,
    })
    .map_err(|e| TransportError::Failed(e.to_string()))?;
    if bytes.len() > jazz_protocol::protocol_limits::MAX_LOGICAL_MESSAGE_BYTES {
        return Err(TransportError::Failed(format!(
            "a {} message of {} bytes is over the {}-byte message ceiling: not supported yet",
            message.kind(),
            bytes.len(),
            jazz_protocol::protocol_limits::MAX_LOGICAL_MESSAGE_BYTES,
        )));
    }
    if bytes.len() <= MAX_MESSAGE_FRAME_BYTES {
        return Ok(vec![bytes]);
    }
    let parts = bytes.chunks(MAX_MESSAGE_FRAME_BYTES - 1);
    let last = parts.len() - 1;
    Ok(parts
        .enumerate()
        .map(|(i, part)| {
            let mut frame = Vec::with_capacity(part.len() + 1);
            frame.push(if i == last { LAST_PART } else { PART });
            frame.extend_from_slice(part);
            frame
        })
        .collect())
}

/// One whole message's bytes as exactly one postcard [`SyncMessage`].
pub fn decode_message(frame: &[u8]) -> Result<SyncMessage, postcard::Error> {
    match postcard::take_from_bytes(frame)? {
        (message, []) => Ok(message),
        _ => Err(postcard::Error::DeserializeBadEncoding),
    }
}

/// Joins a split message's frames (see [`encode_frames`]) back into the
/// one message they encode.
pub struct FrameJoiner {
    /// The bytes of the parts received since the last whole message.
    parts: Option<Vec<u8>>,
    /// How many parts those are.
    frames: usize,
    /// The most bytes a joined message may have.
    ceiling: usize,
}

impl Default for FrameJoiner {
    fn default() -> Self {
        Self::with_ceiling(jazz_protocol::protocol_limits::MAX_LOGICAL_MESSAGE_BYTES)
    }
}

impl FrameJoiner {
    /// A joiner refusing split messages over `ceiling` bytes: a server
    /// bounds what an untrusted peer makes it buffer by the connection's
    /// budget.
    pub fn with_ceiling(ceiling: usize) -> Self {
        Self {
            parts: None,
            frames: 0,
            ceiling,
        }
    }

    /// Whether the next frame must continue a partially received message.
    pub fn is_partial(&self) -> bool {
        self.parts.is_some()
    }

    /// The message `frame` completes, if any. A frame over the frame
    /// limit or that does not decode, a whole message between a split
    /// message's parts, a last part with no leading ones, and parts beyond
    /// the joined-message ceiling or the batch frame count are the peer's
    /// error. A refused message's parts are dropped at once: the link
    /// closes, and none of it reaches the database.
    pub fn push(&mut self, frame: &[u8]) -> Result<Option<SyncMessage>, TransportError> {
        let result = self.push_checked(frame);
        if result.is_err() {
            *self = Self::with_ceiling(self.ceiling);
        }
        result
    }

    fn push_checked(&mut self, frame: &[u8]) -> Result<Option<SyncMessage>, TransportError> {
        let failed = |why: String| TransportError::Failed(format!("malformed sync frame: {why}"));
        if frame.len() > MAX_MESSAGE_FRAME_BYTES {
            return Err(failed("a frame over the frame limit".to_owned()));
        }
        let joined;
        let bytes = match (frame.split_first(), self.parts.take()) {
            (Some((&marker @ (PART | LAST_PART), part)), parts) => {
                let mut parts = match (marker, parts) {
                    (LAST_PART, None) => {
                        return Err(failed("a last part with no parts before it".to_owned()));
                    }
                    (_, parts) => parts.unwrap_or_default(),
                };
                if parts.len() + part.len() > self.ceiling
                    || self.frames >= jazz_protocol::protocol_limits::MAX_WIRE_BATCH_FRAMES
                {
                    return Err(failed(
                        "a split message beyond the message ceiling".to_owned(),
                    ));
                }
                parts.extend_from_slice(part);
                if marker == PART {
                    self.parts = Some(parts);
                    self.frames += 1;
                    return Ok(None);
                }
                self.frames = 0;
                joined = parts;
                joined.as_slice()
            }
            (_, Some(_)) => {
                return Err(failed(
                    "a split message's parts end with its last part, not a whole message"
                        .to_owned(),
                ));
            }
            (_, None) => frame,
        };
        decode_message(bytes)
            .map(Some)
            .map_err(|error| failed(error.to_string()))
    }
}

impl<W> WireTransportAdapter<W> {
    pub fn current(wire: W) -> Self {
        Self {
            wire,
            joiner: FrameJoiner::default(),
            failed: None,
            unsent: VecDeque::new(),
        }
    }
}

impl<W: WireTransport> Transport for WireTransportAdapter<W> {
    /// Accepts `message` once its first frame is queued: `Backpressure`
    /// means none of it was, so the caller keeps it. Parts a full queue
    /// refuses after that wait in `unsent` for [`Transport::flush`].
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.flush()?;
        let mut frames = encode_frames_for_peer(message, self.features())?.into_iter();
        let first = frames.next().expect("a message encodes to a frame");
        self.wire.send_frame(first)?;
        self.unsent.extend(frames);
        match self.flush() {
            Err(TransportError::Backpressure) => Ok(()),
            result => result,
        }
    }

    fn flush(&mut self) -> Result<(), TransportError> {
        while let Some(frame) = self.unsent.front() {
            self.wire.send_frame(frame.clone())?;
            self.unsent.pop_front();
        }
        Ok(())
    }

    /// The next whole message: a split message whose frames have not all
    /// arrived waits for the rest.
    fn try_recv(&mut self) -> Option<SyncMessage> {
        if self.failed.is_some() {
            return None;
        }
        loop {
            let frame = self.wire.try_recv_frame()?;
            match self.joiner.push(&frame) {
                Ok(Some(message)) => return Some(message),
                Ok(None) => {}
                Err(error) => {
                    self.failed = Some(Some(error));
                    return None;
                }
            }
        }
    }

    fn take_failure(&mut self) -> Option<TransportError> {
        self.failed.as_mut().and_then(Option::take)
    }

    fn features(&self) -> crate::wire::WireFeatures {
        self.wire.features()
    }

    fn features_known(&self) -> bool {
        self.wire.features_known()
    }
}

/// Which end of a connection reads a frame batch, at which point, for
/// [`validate_frame_batch_for_corpus`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CorpusReader {
    /// The server's first batch: exactly one `Hello`.
    ServerOpening,
    /// The server after the `Hello`: every frame is a sync message.
    Server,
    /// A client: each frame is a `Hello` (tag 0), an `Error` (tag 1) or a
    /// sync message, as its websocket reads them. No server-sent message
    /// has tag 0 or 1.
    Client,
}

/// Test-only: decode one websocket frame batch the way `reader` does, with
/// the production decoders, negotiating a `Hello` against
/// `negotiated_features`. NAPI and WASM expose it so the pinned wire corpus
/// (`crates/jazz/fixtures/sqlite_sync_wire_v1.json`) runs through each
/// shipped artifact. Not a host API.
#[doc(hidden)]
pub fn validate_frame_batch_for_corpus(
    batch: &[u8],
    reader: CorpusReader,
    negotiated_features: crate::wire::WireFeatures,
) -> Result<(), String> {
    use crate::wire::{
        WireFrame, decode_frame, decode_hello_frame, decode_websocket_frame_batch, negotiate_wire,
    };
    let hello = |frame: &[u8]| {
        decode_hello_frame(frame)
            .and_then(|hello| negotiate_wire(&hello, negotiated_features))
            .map(drop)
            .map_err(|error| format!("hello rejected: {}", error.message))
    };
    // Frames of a split message join across the batch, as a reader's do.
    let mut joiner = FrameJoiner::default();
    let mut message = |frame: &[u8]| joiner.push(frame).map(drop).map_err(|e| e.to_string());
    let frames = decode_websocket_frame_batch(batch)
        .map_err(|error| format!("malformed websocket frame batch: {error}"))?;
    match reader {
        CorpusReader::ServerOpening => match frames.as_slice() {
            [frame] => hello(frame),
            _ => Err("the opening batch must be exactly one Hello".to_owned()),
        },
        CorpusReader::Server => frames.iter().try_for_each(|frame| message(frame)),
        CorpusReader::Client => frames.iter().try_for_each(|frame| match frame.first() {
            Some(0) => hello(frame),
            Some(1) => match decode_frame(frame) {
                Ok(WireFrame::Error(_)) => Ok(()),
                _ => Err("malformed WireFrame::Error".to_owned()),
            },
            _ => message(frame),
        }),
    }
}

/// One stored SQL cell.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Cell {
    Null,
    Int(i64),
    Real(f64),
    /// Raw TEXT bytes.
    Text(#[serde(with = "serde_bytes")] Vec<u8>),
    Blob(Vec<u8>),
    /// A chunked large value, as its encoded descriptor: a stored chunked
    /// cell names an epoch local to its store, so it travels as the
    /// descriptor and is interned again where it lands (never as chunk
    /// bytes).
    Large(#[serde(with = "serde_bytes")] Vec<u8>),
    /// A chunked large value as the edits extending the same column's
    /// value in a version of the row the receiver holds: only on the
    /// wire, where the receiver makes it [`Cell::Large`] again (SPEC 19.8).
    Delta(WireDelta),
}

impl From<Sql> for Cell {
    fn from(value: Sql) -> Self {
        match value {
            Sql::Null => Cell::Null,
            Sql::Integer(v) => Cell::Int(v),
            Sql::Real(v) => Cell::Real(v),
            Sql::Text(v) => Cell::Text(v),
            Sql::Blob(v) => Cell::Blob(v),
        }
    }
}

/// A cell as the SQL value it stores, for a cell that holds one: a chunked
/// cell ([`Cell::Large`], [`Cell::Delta`]) names no stored value until it
/// is interned ([`Store::stored_cells`]) and is refused. There is no
/// infallible conversion on purpose (jazz#6591): reading a chunked cell as
/// NULL silently keyed, joined and merged values over the inline limit as
/// NULL. A caller reads a column that can hold a chunked value through
/// [`Store::stored_forms`] (keys and correlations) or the chunk store (its
/// bytes); one that cannot propagates the error.
impl TryFrom<&Cell> for Sql {
    type Error = Error;

    fn try_from(value: &Cell) -> Result<Self, Error> {
        Ok(match value {
            Cell::Null => Sql::Null,
            Cell::Int(v) => Sql::Integer(*v),
            Cell::Real(v) => Sql::Real(*v),
            Cell::Text(v) => Sql::Text(v.clone()),
            Cell::Blob(v) => Sql::Blob(v.clone()),
            Cell::Large(_) | Cell::Delta(_) => {
                return Err(Error::new(
                    ErrorCode::Storage,
                    "a chunked cell read as a stored value: it holds none until interned",
                ));
            }
        })
    }
}

/// Whether `image` is an older unsettled version of a relay's than the
/// `held` one: a relay ships older ones in as-of answers. Cuts never read
/// them (a snapshot naming another replica's unsettled commit is
/// unavailable), so the replica keeps neither as history.
fn relay_older(held: Rank, image: Rank) -> bool {
    !image.0.accepted() && held > image
}

/// Where a version stands among a row's versions in one store: its
/// position, then for a pending one its writer (node, tx), as two writers'
/// pending versions can share a position.
pub(crate) type Rank = (Pos, Option<([u8; 16], u64)>);

/// The version commit `(node, tx)` wrote at `at`, as a [`Rank`]: a pending
/// one by its writer. A relay stores a session's commit under the
/// session's (node, tx), so a settled position names the writer as given.
pub(crate) fn versioned(at: Pos, node: [u8; 16], tx: u64) -> Rank {
    (at, (!at.accepted()).then_some((node, tx)))
}

/// An image's [`Rank`].
pub(crate) fn rank(image: &Image) -> Rank {
    (
        image.at,
        image
            .written
            .filter(|_| !image.at.accepted())
            .map(|(_, node, tx)| (node, tx)),
    )
}

/// One stored row version: the unit of replication.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Image {
    pub table: String,
    pub id: [u8; 16],
    pub key: Vec<u8>,
    /// The version's position: accepted, or unsettled (a relay's own,
    /// shipped to its tab).
    pub at: Pos,
    pub deleted: bool,
    /// Whether the version's commit wrote content (stored in `_state`): history
    /// reads list only content versions.
    pub content: bool,
    pub cells: Vec<(String, Cell)>,
    /// An unsettled version's writer, by its commit's [`Order`]: unsettled
    /// versions order last-writer-wins by it (SPEC 8 §8.13). `None` for an
    /// accepted version.
    pub written: Option<Order>,
    /// Oldest accepted position this row may keep after history was dropped.
    #[serde(skip)]
    pub floor: Option<Pos>,
    /// Whether this version is an erasure's tombstone.
    #[serde(skip)]
    pub purged: bool,
}

impl Image {
    fn history_state(&self) -> i64 {
        if self.purged {
            STATE_PURGED
        } else if self.floor.is_some() {
            STATE_HISTORY_DROPPED
        } else {
            0
        }
    }
}

/// Where an unsettled commit orders among the unsettled versions of a row:
/// its commit HLC as the store holding it took it (its position), then
/// its writer's node and that node's tx. A relay bounds a writer's clock at
/// ingest, so a commit from a writer whose clock runs ahead can order
/// differently there than in its writer's store. The authority's order
/// replaces it once the commits settle.
pub type Order = (u64, [u8; 16], u64);

/// A pending version's writer as history keys it (`_writer`): its node, then its
/// tx big-endian. An accepted version's is empty.
/// The writer node a thin client's write commits under (SPEC 8 §8.14):
/// derived from the author the write runs as and the node the client named,
/// so every server derives the same one and no other author can name it, nor
/// any store's own node. Marked as RFC 9562 version 8 with the tag
/// [`ORIGIN_NODE_TAG`] in its first bytes ([`is_origin_node`]): runtimes mint
/// version-4 nodes (`NodeUuid::random_from`), and one minted as raw random
/// bytes before that (alpha.59) carries the mark with odds of 2^-38.
pub fn origin_node(author: &AuthorSubject, client_node: [u8; 16]) -> [u8; 16] {
    let (account, issuer, subject) = author_key(author);
    let mut hasher = jazz_types::sha256::Hasher::new();
    hasher.update(b"jazz thin write origin v1\0");
    hasher.update(account.as_bytes());
    for part in [issuer.as_bytes(), subject.as_bytes()] {
        hasher.update(&(part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    hasher.update(&client_node);
    let digest = hasher.finalize();
    let mut node: [u8; 16] = digest.as_bytes()[..16].try_into().expect("16 bytes");
    node[..4].copy_from_slice(match bounds_resends(client_node) {
        true => &BOUNDED_ORIGIN_NODE_TAG,
        false => &ORIGIN_NODE_TAG,
    });
    marked_v8(node)
}

/// `node` marked as an RFC 9562 version-8 UUID.
fn marked_v8(mut node: [u8; 16]) -> [u8; 16] {
    node[6] = (node[6] & 0x0f) | 0x80;
    node[8] = (node[8] & 0x3f) | 0x80;
    node
}

fn tagged_v8(node: [u8; 16], tag: [u8; 4]) -> bool {
    node[..4] == tag && node[6] >> 4 == 8 && node[8] >> 6 == 0b10
}

/// The first bytes of an [`origin_node`] whose client may resend its writes
/// for as long as it lives (alpha.60 and alpha.61 thin clients).
const ORIGIN_NODE_TAG: [u8; 4] = *b"jzTW";

/// The first bytes of an [`origin_node`] whose client stops resending a
/// write `THIN_WRITE_RESEND_WINDOW_MS` (10 minutes) after its first send:
/// one whose own node bears [`BOUNDED_CLIENT_NODE_TAG`]. Only such a
/// writer's entries age out ([`Store::note_origin_entry`]).
const BOUNDED_ORIGIN_NODE_TAG: [u8; 4] = *b"jzTB";

/// The first bytes of the node a thin client names in its `writeKey`
/// (version 8 too) when it bounds its resends: the client's promise, which
/// lets the authority drop its writes' entries. An earlier client's
/// random node carries it with odds of 2^-38.
const BOUNDED_CLIENT_NODE_TAG: [u8; 4] = *b"jzRB";

/// Whether a thin client naming `client_node` bounds its resends (see
/// [`BOUNDED_CLIENT_NODE_TAG`]).
pub fn bounds_resends(client_node: [u8; 16]) -> bool {
    tagged_v8(client_node, BOUNDED_CLIENT_NODE_TAG)
}

/// Whether `node` is a thin client's writer node ([`origin_node`]).
pub(crate) fn is_origin_node(node: [u8; 16]) -> bool {
    tagged_v8(node, ORIGIN_NODE_TAG) || tagged_v8(node, BOUNDED_ORIGIN_NODE_TAG)
}

/// Whether `node` is the writer node of a thin client that bounds its
/// resends: the only writers whose entries the authority drops.
pub(crate) fn is_bounded_origin_node(node: [u8; 16]) -> bool {
    tagged_v8(node, BOUNDED_ORIGIN_NODE_TAG)
}

/// How long the authority keeps a thin writer's prunable dedupe entry, on
/// its own clock (SPEC 8 §8.14). Far longer than a thin client resends a
/// write for (`THIN_WRITE_RESEND_WINDOW_MS`, 10 minutes, in the TypeScript
/// thin runtime): an entry is recorded no earlier than the write's first
/// send, so every resend inside the client's window still finds it.
pub const ORIGIN_ENTRY_RETENTION_MS: i64 = 60 * 60 * 1000;

/// The most expired thin-writer entries one recorded entry drops: more than
/// one, so a backlog drains while thin writes keep coming, and bounded, so
/// no write pays for the whole backlog.
const ORIGIN_PRUNE_BATCH: i64 = 64;

/// The ages of the thin-writer dedupe entries the authority may drop
/// (storage format 1, created by the first such entry, so a store that
/// never takes one stays byte-identical): `at` is the authority's wall
/// clock in Unix ms when it recorded the entry of `n`'s (a
/// `_jazz_nodes.n`) commit `tx`. Keyed by age first, so pruning reads only
/// the expired rows.
pub(crate) const ORIGIN_ENTRIES_DDL: &str = "CREATE TABLE IF NOT EXISTS _jazz_origin_entries \
     (at INTEGER NOT NULL, n INTEGER NOT NULL, tx INTEGER NOT NULL, PRIMARY KEY (at, n, tx)) \
     WITHOUT ROWID";

pub(crate) fn writer_bytes(node: [u8; 16], tx: u64) -> Vec<u8> {
    let mut w = node.to_vec();
    w.extend_from_slice(&tx.to_be_bytes());
    w
}

/// A writer no commit has. Every read path carries the writer of the
/// pending versions it returns (aggregates and history reads return only
/// accepted ones), so this is a fail-safe: a serializable read that could
/// not tell which writer's pending version it read names this one, and its
/// commit conflicts rather than validating against another writer's.
pub(crate) const NO_WRITER: ([u8; 16], u64) = ([0xff; 16], u64::MAX);

/// The writer [`writer_bytes`] encoded.
pub(crate) fn writer_of_bytes(w: &[u8]) -> Option<([u8; 16], u64)> {
    let node: [u8; 16] = w.get(..16)?.try_into().ok()?;
    let tx: [u8; 8] = w.get(16..24)?.try_into().ok()?;
    (w.len() == 24).then_some((node, u64::from_be_bytes(tx)))
}

/// How many `FetchMergeInputs` a relay parks per session while its upstream
/// answers; the oldest goes first.
const MAX_PARKED_MERGE_FETCHES: usize = 64;

/// How long a relay waits for its upstream's merge inputs before it
/// answers a parked `FetchMergeInputs` with what it holds.
const MERGE_FETCH_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// The most image bytes one `Rows` carries: a first result of any size
/// travels as several, each well under the logical message ceiling a
/// reader joins split frames up to.
const ROWS_MESSAGE_BYTES: usize = jazz_protocol::protocol_limits::MAX_LOGICAL_MESSAGE_BYTES / 4;

/// Where a commit landed and who wrote it: (its position, as
/// [`Image::at`], writer node, writer tx).
pub type TxName = (Pos, [u8; 16], u64);

/// `images` (and the `tx_ids` they come with) as `Rows` messages of at
/// most `limit` ([`ROWS_MESSAGE_BYTES`]) of images each. A reader installs each
/// message whole, so a commit's versions (one seq) never straddle two: a
/// result that needs more than one goes in seq order, and a single
/// commit larger than the bound still travels as one.
fn rows_messages(mut images: Vec<Image>, tx_ids: Vec<TxName>, limit: usize) -> Vec<SyncMessage> {
    let size = |image: &Image| {
        postcard::serialize_with_flavor(image, postcard::ser_flavors::Size::default())
            .unwrap_or(usize::MAX)
    };
    let sizes: Vec<usize> = images.iter().map(size).collect();
    if sizes.iter().fold(0usize, |sum, n| sum.saturating_add(*n)) <= limit {
        if images.is_empty() && tx_ids.is_empty() {
            return Vec::new();
        }
        return vec![SyncMessage::Rows {
            images,
            tx_ids,
            merges: Vec::new(),
            fates: Vec::new(),
        }];
    }
    let mut sized: Vec<(usize, Image)> = sizes.into_iter().zip(images.drain(..)).collect();
    sized.sort_by_key(|(_, image)| image.at);
    let mut out = Vec::new();
    let mut tx_ids = Some(tx_ids);
    let mut batch: Vec<Image> = Vec::new();
    let mut bytes = 0usize;
    for (n, image) in sized {
        let same_commit = batch.last().is_some_and(|last| last.at == image.at);
        if !batch.is_empty() && !same_commit && bytes.saturating_add(n) > limit {
            out.push(SyncMessage::Rows {
                images: std::mem::take(&mut batch),
                tx_ids: tx_ids.take().unwrap_or_default(),
                merges: Vec::new(),
                fates: Vec::new(),
            });
            bytes = 0;
        }
        bytes = bytes.saturating_add(n);
        batch.push(image);
    }
    out.push(SyncMessage::Rows {
        images: batch,
        tx_ids: tx_ids.take().unwrap_or_default(),
        merges: Vec::new(),
        fates: Vec::new(),
    });
    out
}

/// The provenance cells the applying clock stamps: a writer's replica
/// holds its own clock's, so the authority's time travels in the Fate
/// ([`Outcome::Accepted`]).
const STAMPS: [&str; 2] = ["$createdAt", "$updatedAt"];

/// `message` with each occurrence of the name `from` that is a whole name
/// (not part of a longer one) spelled `to`.
fn replace_name(message: &str, from: &str, to: &str) -> String {
    let part = |c: char| c.is_alphanumeric() || c == '_' || c == '~';
    let mut out = String::with_capacity(message.len());
    let mut rest = message;
    while let Some(at) = rest.find(from) {
        let before = rest[..at].chars().next_back();
        let after = rest[at + from.len()..].chars().next();
        out.push_str(&rest[..at]);
        if before.is_some_and(part) || after.is_some_and(part) {
            out.push_str(from);
        } else {
            out.push_str(to);
        }
        rest = &rest[at + from.len()..];
    }
    out.push_str(rest);
    out
}

/// What a writer and the authority must agree on for a row version the
/// authority does not ship back (see [`AsWritten`]): everything in an image but
/// its seq and [`STAMPS`].
fn echo_digest(image: &Image) -> [u8; 16] {
    let mut cells: Vec<&(String, Cell)> = image
        .cells
        .iter()
        .filter(|(name, _)| !STAMPS.contains(&name.as_str()))
        .collect();
    cells.sort_by(|a, b| a.0.cmp(&b.0));
    let bytes = postcard::to_allocvec(&(
        &image.table,
        &image.id,
        &image.key,
        image.deleted,
        image.content,
        cells,
    ))
    .expect("postcard encodes images");
    let hash = jazz_types::sha256::hash(&bytes);
    hash.as_bytes()[..16].try_into().expect("16 bytes")
}

/// What the writer of a row version built it on (SPEC 4 §4.6, "Base of a
/// write"): the version of the row its image was, in names the receiver
/// knows. A write over no held image (an insert, a blind write) sends none.
/// It travels on the commit's first op that writes the row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireBase {
    /// The row's branch key (empty unbranched).
    pub key: Vec<u8>,
    pub on: BuiltOn,
}

/// A version of the row an op writes that its writer may read, whose
/// chunked values' trees vouch for the nodes the writer did not push
/// (SPEC 19.4): the authority counts that version's trees as possessed by
/// the writer, for every op of the commit, only while the writer may still
/// read the version, so naming a root never gets the writer a tree it could
/// not read anyway.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccessProof {
    /// The row's branch key (empty unbranched).
    pub key: Vec<u8>,
    #[serde(deserialize_with = "accepted_seq")]
    pub seq: u64,
}

/// The version a write was built on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BuiltOn {
    /// An accepted version, by its upstream seq.
    Seq(#[serde(deserialize_with = "accepted_seq")] u64),
    /// The sender's own unsettled commit `back` txs before this one: the
    /// writer saw that commit as it sent it, and what that was built on.
    Own { back: u64 },
    /// An unsettled commit by its writer's (node, tx): one a relay
    /// uploads, or one a tab's relay shipped it (the relay's own, or
    /// another session's it carries).
    Commit { node: [u8; 16], tx: u64 },
}

/// A row of a commit the server did not ship back (see
/// [`Outcome::Accepted`]), named as a [`WireBase`] names it: by the
/// commit's first op that writes it and its branch key. It carries the
/// authority's [`echo_digest`] of its version, which the writer checks its
/// own image against.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AsWritten {
    pub op: u32,
    pub key: Vec<u8>,
    pub digest: [u8; 16],
}

impl AsWritten {
    fn of(op: u32, image: &Image) -> Self {
        AsWritten {
            op,
            key: image.key.clone(),
            digest: echo_digest(image),
        }
    }
}

/// How the authority decided a commit (see [`SyncMessage::Fate`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    /// The commit landed at authority seq `at`. `accepted_at` is the time
    /// (Unix ms) the authority's clock stamped its writes with: the
    /// `$createdAt`/`$updatedAt` of every write without an explicit time.
    /// `None` when the authority no longer knows it (a resend's recorded
    /// fate), which `as_written` is then empty for.
    ///
    /// `as_written`: the rows of the commit the authority did not ship
    /// because their version at `at` is likely the writer's own image of
    /// them: the commit applied unmerged over the very version its writer
    /// built on (a [`WireBase`], or none for an insert of a new row), and
    /// that version is still current (SPEC 8 §8.3). The writer stamps its
    /// image at `accepted_at` where its own clock stamped it and installs
    /// it if its digest matches; otherwise it asks for the row whole.
    Accepted {
        at: u64,
        accepted_at: Option<u64>,
        as_written: Vec<AsWritten>,
    },
    /// The commit was refused, for `error`, and landed nowhere. The rows
    /// it wrote shipped back ahead of the fate as they are, and the session
    /// is complete through `through` with them: a retry's snapshot reads
    /// at it, so it sees what the commit conflicted with.
    Refused { through: u64, error: WireError },
}

impl Outcome {
    /// An accepted commit that holds no rows back.
    fn accepted(seq: u64, accepted_at: Option<u64>) -> Self {
        Outcome::Accepted {
            at: seq,
            accepted_at,
            as_written: Vec::new(),
        }
    }

    /// Where the commit landed once accepted, or how far the session was
    /// complete when refused: the outcome's one position.
    pub fn position(&self) -> u64 {
        let (Outcome::Accepted { at, .. } | Outcome::Refused { through: at, .. }) = self;
        *at
    }

    /// The seq the commit landed at, once accepted.
    pub fn seq(&self) -> Option<u64> {
        match self {
            Outcome::Accepted { at, .. } => Some(*at),
            Outcome::Refused { .. } => None,
        }
    }

    /// The commit's result as this store records and reports it.
    pub fn result(&self) -> Result<(), WireError> {
        match self {
            Outcome::Accepted { .. } => Ok(()),
            Outcome::Refused { error, .. } => Err(error.clone()),
        }
    }
}

/// Which branch a replicated write addresses.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WireTarget {
    Root,
    Exact(BranchSelector),
    View {
        head: BranchSelector,
        base: Option<BranchSelector>,
    },
    /// A view over a base frozen at a snapshot (resolved by the receiver).
    FrozenView {
        head: BranchSelector,
        base: BranchSelector,
        snapshot: SnapshotRef,
    },
}

/// A replicated write with what its writer knew of the row it writes:
/// what it was built on, the settled version its chunked values' trees sit
/// under, and the chunked cells that travel as edits.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WireOp {
    pub write: WireWrite,
    /// The base of each row this op is the commit's first to write, where
    /// its writer held an image (SPEC 4 §4.6): one per branch key it
    /// writes the row under (a move writes two). Only the authority's
    /// conflict derivation reads it (INV-HIST-21).
    pub bases: Vec<WireBase>,
    /// Set when the op's chunked values travel as trees: the settled
    /// version of its row their unpushed nodes sit under.
    pub access_proof: Option<AccessProof>,
    /// The op's chunked cells that travel as edits extending the writer's
    /// newest settled version of its row (SPEC 19.8).
    pub deltas: Vec<CellDelta>,
}

impl From<WireWrite> for WireOp {
    fn from(write: WireWrite) -> Self {
        WireOp {
            write,
            bases: Vec::new(),
            access_proof: None,
            deltas: Vec::new(),
        }
    }
}

impl WireOp {
    /// The stored table the op writes.
    pub fn table(&self) -> &str {
        self.write.table()
    }
}

/// A replicated write, by stored table and column names (branch selectors
/// too), whichever schema version wrote it; an insert names every column of
/// that version. `at`: its explicit provenance timestamp (Unix ms), if the
/// writer gave one; each write in a commit carries its own.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WireWrite {
    Insert {
        table: String,
        row: [u8; 16],
        cells: BTreeMap<String, Value>,
        target: WireTarget,
        at: Option<u64>,
    },
    Update {
        table: String,
        row: [u8; 16],
        cells: BTreeMap<String, Value>,
        target: WireTarget,
        at: Option<u64>,
    },
    Upsert {
        table: String,
        row: [u8; 16],
        cells: BTreeMap<String, Value>,
        /// What the columns `cells` leaves out take if the upsert creates
        /// the row: its writer's version's defaults and the backwards
        /// defaults of columns its lineage dropped (SPEC 8.9).
        created: BTreeMap<String, Value>,
        target: WireTarget,
        at: Option<u64>,
    },
    Delete {
        table: String,
        row: [u8; 16],
        target: WireTarget,
        at: Option<u64>,
    },
    Restore {
        table: String,
        row: [u8; 16],
        cells: Option<BTreeMap<String, Value>>,
        target: WireTarget,
        at: Option<u64>,
    },
    Move {
        table: String,
        row: [u8; 16],
        from: BranchSelector,
        to: BranchSelector,
    },
}

impl WireWrite {
    /// The row the write names.
    pub fn row(&self) -> [u8; 16] {
        match self {
            WireWrite::Insert { row, .. }
            | WireWrite::Update { row, .. }
            | WireWrite::Upsert { row, .. }
            | WireWrite::Delete { row, .. }
            | WireWrite::Restore { row, .. }
            | WireWrite::Move { row, .. } => *row,
        }
    }

    /// The stored table the write names.
    pub fn table(&self) -> &str {
        match self {
            WireWrite::Insert { table, .. }
            | WireWrite::Update { table, .. }
            | WireWrite::Upsert { table, .. }
            | WireWrite::Delete { table, .. }
            | WireWrite::Restore { table, .. }
            | WireWrite::Move { table, .. } => table,
        }
    }
}

/// One read of a serializable transaction: the rows it returned at the
/// snapshot, with their server versions.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WireRead {
    /// The schema version whose names `query` uses (the one the reading
    /// view was in): reads stay in a version, which orders their results
    /// and decides their lens, while writes travel by stored names.
    pub version: [u8; 16],
    pub query: Query,
    pub binding: BTreeMap<String, Value>,
    /// The read listed deleted rows too (`includeDeleted`).
    pub include_deleted: bool,
    /// Each row the read listed, at the version it read: a position (no
    /// node, as [`Pos::t`]): an authority seq, or an unsettled version of
    /// the receiver's own it shipped the sender; or an unsettled commit by
    /// its (node, tx): the sender's own, or one a relay names for its
    /// upstream.
    pub rows: Vec<([u8; 16], Option<[u8; 16]>, u64)>,
    /// The view the read went through: the root view (`Current`), or a
    /// branch view (jazz#5806). Not part of this struct's encoding: a
    /// [`WireKind`] with a branch read travels as its `SerializableViews`
    /// form, which carries the views beside the reads.
    #[serde(skip)]
    pub view: ReadViewSourceSpec,
}

/// A commit's kind. It travels as [`WireKindRepr`]: a serializable commit
/// whose reads all went through the root view encodes as `Serializable`,
/// as before; one with a branch read as `SerializableViews`, which only a
/// link that negotiated [`crate::wire::FEATURE_SERIALIZABLE_BRANCH_READS`]
/// carries.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(try_from = "WireKindRepr", into = "WireKindRepr")]
pub enum WireKind {
    Mergeable,
    /// `own`: the sender's own commits (by local seq) that were unsettled
    /// when the transaction began; its snapshot includes them, and the
    /// authority resolves each to where it settled.
    /// `snapshot`: the authority seq it read at, as the sender's server
    /// served it when it pinned it.
    Serializable {
        snapshot: u64,
        reads: Vec<WireRead>,
        own: Vec<u64>,
    },
}

impl WireKind {
    /// It names a read through a branch view, so it needs a link that
    /// negotiated [`crate::wire::FEATURE_SERIALIZABLE_BRANCH_READS`].
    pub fn reads_branch_views(&self) -> bool {
        matches!(self, WireKind::Serializable { reads, .. }
            if reads.iter().any(|read| read.view != ReadViewSourceSpec::Current))
    }

    /// It holds a read with a text prefix/suffix predicate, so it needs a
    /// link that negotiated [`crate::wire::FEATURE_TEXT_AFFIX_PREDICATES`].
    pub fn reads_text_affix(&self) -> bool {
        matches!(self, WireKind::Serializable { reads, .. }
            if reads.iter().any(|read| read.query.uses_text_affix()))
    }
}

/// [`WireKind`]'s encoding. Variants are only ever appended.
#[derive(Clone, Debug, Serialize, Deserialize)]
enum WireKindRepr {
    Mergeable,
    Serializable {
        #[serde(deserialize_with = "accepted_seq")]
        snapshot: u64,
        reads: Vec<WireRead>,
        own: Vec<u64>,
    },
    /// A serializable commit with a read through a branch view: `views`
    /// holds each read's view, in order.
    SerializableViews {
        #[serde(deserialize_with = "accepted_seq")]
        snapshot: u64,
        reads: Vec<WireRead>,
        own: Vec<u64>,
        views: Vec<ReadViewSourceSpec>,
    },
}

impl From<WireKind> for WireKindRepr {
    fn from(kind: WireKind) -> Self {
        let viewed = kind.reads_branch_views();
        match kind {
            WireKind::Mergeable => Self::Mergeable,
            WireKind::Serializable {
                snapshot,
                reads,
                own,
            } if viewed => Self::SerializableViews {
                snapshot,
                views: reads.iter().map(|read| read.view.clone()).collect(),
                reads,
                own,
            },
            WireKind::Serializable {
                snapshot,
                reads,
                own,
            } => Self::Serializable {
                snapshot,
                reads,
                own,
            },
        }
    }
}

impl TryFrom<WireKindRepr> for WireKind {
    type Error = String;

    /// `SerializableViews` names exactly one view per read: any other count
    /// is malformed, not a read through the root view.
    fn try_from(repr: WireKindRepr) -> Result<Self, String> {
        Ok(match repr {
            WireKindRepr::Mergeable => Self::Mergeable,
            WireKindRepr::Serializable {
                snapshot,
                reads,
                own,
            } => Self::Serializable {
                snapshot,
                reads,
                own,
            },
            WireKindRepr::SerializableViews {
                snapshot,
                mut reads,
                own,
                views,
            } => {
                if views.len() != reads.len() {
                    return Err(format!(
                        "a serializable commit names {} views for its {} reads",
                        views.len(),
                        reads.len()
                    ));
                }
                for (read, view) in reads.iter_mut().zip(views) {
                    read.view = view;
                }
                Self::Serializable {
                    snapshot,
                    reads,
                    own,
                }
            }
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireError {
    Conflict(String),
    /// `reason`: the [`Reason`] by its stable name. A name this build does
    /// not know arrives as a rejection without a reason, its message intact.
    Rejected {
        reason: Option<String>,
        message: String,
    },
    Other(String),
}

/// A large-value node named by its object hash.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireChunkRef {
    pub hash: [u8; 32],
}

/// A large-value node's encoded bytes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireChunk {
    pub hash: [u8; 32],
    #[serde(with = "serde_bytes")]
    pub bytes: Vec<u8>,
}

/// A pull of a large value's nodes, citing the version of a row that
/// holds it (SPEC 19.8): the authority answers only for a version the
/// reader may read, and only with nodes of that version's tree `root`.
/// `nodes` are the ones the reader lacks; `span`, base-tree bytes
/// `[start, end)` a read needs, asks for every node beneath them that
/// covers those bytes in the same answer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WirePull {
    pub table: String,
    pub id: [u8; 16],
    pub key: Vec<u8>,
    /// The version's position, as the sender's upstream counts it (as
    /// [`Image::at`]).
    pub at: Pos,
    pub root: [u8; 32],
    pub nodes: Vec<[u8; 32]>,
    pub span: Option<(u64, u64)>,
}

impl WireChunkRef {
    fn request(&self) -> ChunkRequest {
        ChunkRequest {
            object_hash: self.hash,
        }
    }
}

impl WireChunk {
    fn request(&self) -> ChunkRequest {
        ChunkRequest {
            object_hash: self.hash,
        }
    }
}

/// Encoded node bytes per `PushChunks` or `Chunks` message: a batch is
/// flushed once it reaches this, so with one more node at most and the
/// message's framing it still fits one wire frame.
const CHUNK_BATCH_BYTES: usize = jazz_protocol::protocol_limits::MAX_WIRE_FRAME_BYTES / 2;

/// A commit's large-value nodes still to push ahead of it. Only their
/// hashes are held: their bytes are read a batch at a time as the
/// transport takes them, so a push holds at most a batch in memory
/// beyond what the transport queued, however large its values.
struct PushJob {
    /// The commit's local seq, when it is this store's own: its upload's
    /// progress counts the batches.
    tx: Option<u64>,
    nodes: VecDeque<crate::large::PlannedNode>,
    /// A batch read but refused by a full queue: it goes first, before
    /// more is read.
    ready: Option<ReadyBatch>,
    /// For a push that started on an earlier link: `HeldChunks` asks
    /// still to send, by id, and those sent and not yet answered. The push
    /// waits for every answer, then skips what the server holds.
    asks: VecDeque<(u64, Vec<[u8; 32]>)>,
    asked: HashMap<u64, Vec<[u8; 32]>>,
}

/// The most hashes one `HeldChunks` names (1 MiB of them): a larger
/// push asks in several.
const HELD_CHUNKS_HASHES: usize = 32 * 1024;

/// A `PushChunks` batch, with what its nodes count for.
struct ReadyBatch {
    message: SyncMessage,
    bytes: u64,
    hashes: Vec<[u8; 32]>,
}

/// A `PushChunks` sent on the current link and not yet acknowledged
/// (`ChunksStored`), oldest first.
struct UnackedPush {
    /// For a `HeldChunks`: its id, until its answer says what it counts.
    ask: Option<u64>,
    tx: Option<u64>,
    bytes: u64,
    hashes: Vec<[u8; 32]>,
}

/// How far an upload of a commit's large values has got (SPEC 19.12):
/// bytes and a coarse state, never nodes, attempts or retry timing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TransferProgress {
    /// The bytes the upload sends: its new nodes' encoded bytes. Until the
    /// upload starts (offline, say) it is the new values' length, refined
    /// once it does.
    pub total_bytes: u64,
    /// Of those, the bytes the server stored (or, over a link that does
    /// not acknowledge them, that were handed to it); all of them once
    /// the commit is accepted.
    pub done_bytes: u64,
    pub state: TransferState,
}

/// An upload's coarse state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum TransferState {
    /// Committed here; its upload has not started on this link yet.
    Staging,
    /// Offline, or waiting to try again: which is not said.
    Waiting,
    /// Going up, or waiting for the commit's verdict.
    Transferring,
    /// The commit was accepted with its values.
    Done,
    /// The commit was refused.
    Failed,
}

/// What a transfer moves: one commit's upload (`tx` is its local seq), or
/// the download of one watched value ([`Db::watch_download`]).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum TransferOf {
    Upload {
        tx: u64,
    },
    Download {
        table: String,
        row: crate::ids::RowUuid,
        column: String,
    },
}

/// One transfer's progress.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Transfer {
    pub of: TransferOf,
    pub progress: TransferProgress,
}

impl Transfer {
    /// The commit an upload is for (its local seq); `None` for a download.
    pub fn upload_tx(&self) -> Option<u64> {
        match self.of {
            TransferOf::Upload { tx } => Some(tx),
            TransferOf::Download { .. } => None,
        }
    }
}

/// A [`Db::watch_download`] registration; pass it to
/// [`Db::unwatch_download`] to stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DownloadWatch(pub u64);

/// The values whose downloads are watched ([`Db::watch_download`]), with
/// what was last reported of each.
#[derive(Default)]
pub(crate) struct Downloads {
    next: u64,
    /// Bumped as chunks or rows land: a watched value is counted again
    /// only after something landed since its last count.
    pub(crate) landed: u64,
    watches: HashMap<u64, (String, crate::ids::RowUuid, String)>,
    cells: BTreeMap<(String, crate::ids::RowUuid, String), WatchedDownload>,
}

struct WatchedDownload {
    watchers: usize,
    /// As last computed, and when it was last reported.
    progress: TransferProgress,
    reported_at: Option<i64>,
    /// Computed but not reported yet (throttled).
    unreported: bool,
    /// [`Downloads::landed`] when it was last counted.
    counted: u64,
}

/// What a client knows of one of its own commits' uploads.
#[derive(Clone, Copy, Debug, Default)]
struct UploadState {
    /// The new values' length, until the upload is planned.
    estimate: u64,
    /// The planned nodes' bytes, once planned on the current link.
    planned: Option<u64>,
    done: u64,
    /// The commit's verdict: accepted or refused.
    outcome: Option<bool>,
}

impl UploadState {
    fn progress(&self, connected: bool) -> TransferProgress {
        let total = self.planned.unwrap_or(self.estimate);
        let (done, state) = match self.outcome {
            Some(true) => (total, TransferState::Done),
            Some(false) => (self.done.min(total), TransferState::Failed),
            None if !connected => (self.done.min(total), TransferState::Waiting),
            None if self.planned.is_none() => (0, TransferState::Staging),
            None => (self.done.min(total), TransferState::Transferring),
        };
        TransferProgress {
            total_bytes: total,
            done_bytes: done,
            state,
        }
    }
}

/// The length of a commit's large values: its upload's size until it is
/// planned. `None` when it has none.
fn large_estimate(commit: &SyncMessage) -> Option<u64> {
    let SyncMessage::Commit { ops, .. } = commit else {
        return None;
    };
    fn add(value: &Value, total: &mut Option<u64>) {
        match value {
            Value::Large(value) => {
                *total = Some(total.unwrap_or(0).saturating_add(value.byte_length));
            }
            Value::Nullable(Some(inner)) => add(inner, total),
            _ => {}
        }
    }
    let mut total = None;
    for op in ops {
        match &op.write {
            WireWrite::Upsert { cells, created, .. } => {
                cells
                    .values()
                    .chain(created.values())
                    .for_each(|v| add(v, &mut total));
            }
            WireWrite::Insert { cells, .. }
            | WireWrite::Update { cells, .. }
            | WireWrite::Restore {
                cells: Some(cells), ..
            } => cells.values().for_each(|v| add(v, &mut total)),
            _ => {}
        }
    }
    total
}

/// Callbacks told of uploads' progress, by id ([`Db::subscribe_transfers`]).
#[derive(Default)]
pub(crate) struct TransferListeners {
    next: StdCell<u64>,
    listeners: RefCell<Vec<(u64, Box<dyn FnMut(&[Transfer])>)>>,
    /// Ids unsubscribed while the listeners ran.
    dropped: RefCell<HashSet<u64>>,
}

/// A [`Db::subscribe_transfers`] registration; pass it to
/// [`Db::unsubscribe_transfers`] to stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TransferSubscription(pub u64);

/// Finished uploads kept for [`Db::transfer_progress`] after they were
/// reported.
const FINISHED_TRANSFERS_KEPT: usize = 64;
/// The least time between two progress reports of one upload whose state
/// did not change.
const TRANSFER_REPORT_MS: i64 = 100;
/// The most node bytes one range pull is answered with: a read past them
/// pulls again for the rest.
const PULL_BYTES: usize = 4 << 20;
/// The most node bytes one `ChunkRequests` is answered with, across all
/// its pulls: the rest is answered once that has been sent.
const ANSWER_PULL_BYTES: usize = 4 * PULL_BYTES;
/// How long pulls that failed with a storage error on a store no batch
/// fetches for wait before they are answered again ([`StoreRetry`]), in
/// ms: after the first failure, and at most. The waits jazz-server gives
/// a network store whose batches fail.
const STORE_RETRY_MS: (i64, i64) = (1_000, 60_000);

/// When the pulls that failed with a storage error are answered again on
/// a store no batch fetches for: one with no chunk store, or one whose
/// chunk store always answers at once
/// ([`crate::chunk_store::ChunkStore::always_answers_now`]). No batch
/// records a failed fetch there that would ask again
/// ([`Store::retry_store_failed_pulls`]): the server's tick asks, after a
/// wait that starts at a second and doubles up to a minute while the
/// failures go on. Each waiting pull is answered again once a wait, never
/// once a tick, until it is answered or its session ends. Any other store
/// is asked again by its batches, as before, and never by this.
#[derive(Default)]
pub(crate) struct StoreRetry {
    /// Failed rounds in a row: the next wait doubles with each.
    failures: u32,
    /// The wall-clock ms the wait that is on ends at.
    not_before: Option<i64>,
}

impl StoreRetry {
    /// The store failed pulls at `now`: unless a wait is already on (the
    /// pulls then share it), the next one starts. Whether it did.
    fn failed(&mut self, now: i64) -> bool {
        if self.not_before.is_some() {
            return false;
        }
        let (first, longest) = STORE_RETRY_MS;
        let wait = first
            .saturating_mul(1 << self.failures.min(20))
            .min(longest);
        self.failures = self.failures.saturating_add(1);
        self.not_before = Some(now.saturating_add(wait));
        true
    }

    /// Whether a wait that was on is over at `now`; it is then off. A
    /// wait that ends further off than the longest one (the clock was set
    /// back) is over too.
    fn due(&mut self, now: i64) -> bool {
        let Some(at) = self.not_before else {
            return false;
        };
        if now < at && at.saturating_sub(now) <= STORE_RETRY_MS.1 {
            return false;
        }
        self.not_before = None;
        true
    }
}
const _: () = assert!(
    CHUNK_BATCH_BYTES + jazz_types::large_values::MAX_ENCODED_NODE_BYTES + 64 * 1024
        <= jazz_protocol::protocol_limits::MAX_WIRE_FRAME_BYTES
);

/// Who a commit's writes, or a preflight, act as. Authors are canonical
/// author subjects. Only a trusted link may name an author other than its
/// own identity; the server decides from the link how far it trusts one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Acting {
    /// The sender's own: checked and attributed as the link.
    Own,
    /// Attributed to `author` (provenance only), checked as the sender.
    Attributed { author: String },
    /// `author`'s as a session with these claims: over a trusted link,
    /// checked and attributed as that session; over a session link,
    /// checked as the link's own identity.
    Session {
        author: String,
        claims: BTreeMap<String, Value>,
    },
}

impl Acting {
    /// The author it names, if any.
    fn author(&self) -> Option<&str> {
        match self {
            Acting::Own => None,
            Acting::Attributed { author } | Acting::Session { author, .. } => Some(author),
        }
    }
}

/// How an [`ErrorCode`] crosses the sync wire (postcard, by variant
/// index): every code as itself except [`ErrorCode::Closed`], which is
/// local and crosses as [`ErrorCode::Storage`], what a closing database
/// refused with before `Closed` existed.
fn wire_error_code<S: serde::Serializer>(
    code: &ErrorCode,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match code {
        ErrorCode::Closed => ErrorCode::Storage,
        code => *code,
    }
    .serialize(serializer)
}

#[path = "sync_rows_wire.rs"]
mod rows_wire;

/// A message exchanged by two sync peers.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(remote = "Self")]
pub enum SyncMessage {
    // client → server
    /// A read of `query`, kept current until `Unsubscribe` or answered
    /// once (see [`ReadSpan`]). Either way the server ships the result's
    /// rows and supporting rows, then `Settled` (or `Refused`).
    /// `include_deleted`: the result also lists deleted rows (the root's),
    /// which ship as their deleted current versions.
    /// `tier`: how far the read reaches past a relay: `LocalOnly` is served
    /// from the relay's store alone (a non-durable foreground's LocalOnly
    /// read), `LocalFirst` from it too while the relay asks its upstream,
    /// `Remote` once its upstream answered. An authority's store is the
    /// answer either way.
    /// `wait`: how long (ms) a relay waits for its upstream's answer while
    /// it may give one, then serves its store: a LocalFirst read's first
    /// load (the reader's `firstLoadRemoteWaitMs`), or a one-shot Remote
    /// read that takes the relay's view when the authority cannot answer (a
    /// serializable transaction's snapshot). `None`: a live LocalFirst read
    /// waits while the upstream may answer, a one-shot one is served now;
    /// a Remote one waits however long it takes (only the authority
    /// confirms a remote result).
    Read {
        id: u64,
        query: Box<Query>,
        binding: BTreeMap<String, Value>,
        include_deleted: bool,
        tier: ReadTier,
        wait: Option<u64>,
        /// The read view the result is of: the current state, a branch
        /// view (head over an optional live or frozen base), or a
        /// snapshot. Part of the read's identity (`INV-BVIEW-12`).
        view: Box<ReadViewSourceSpec>,
        /// Last complete checkpoint for this read, independent of its
        /// lifetime, with the read context it was settled in.
        since: Option<Since>,
        span: ReadSpan,
    },
    Unsubscribe {
        id: u64,
    },
    /// Rows, as (stored table, id, branch key, seq), whose shipped deltas
    /// the replica could not apply: it lacks the version a delta was made
    /// over (SPEC 19.8). The server ships each whole, or evicts it. Sent
    /// when a delta fails, and again on each connection until the row
    /// arrives whole. A nonzero seq names a version of the row the replica's
    /// own commit produced and could not install: the server ships it too,
    /// if superseded and still readable.
    ResendWhole {
        rows: Vec<(String, [u8; 16], Vec<u8>, u64)>,
    },
    /// A read's result is complete through authority seq `through`. It
    /// speaks for this read alone: the connection's position is
    /// [`SyncMessage::ConnectionSettled`]'s.
    /// `members`: the result's rows, in order: always for a one-shot
    /// read, and for a live one's opening and window changes when it is
    /// limited or its opening could not tell what left it; the replica
    /// drops cached rows `members` leaves out that no live read holds
    /// (see [`SyncMessage::Holds`]). `global`: the result is the global
    /// authority's (directly, or through relays that settle by their
    /// upstream), not a relay's own store.
    Settled {
        id: u64,
        through: u64,
        members: Option<Vec<[u8; 16]>>,
        global: bool,
    },
    /// `id`: the writer's, at every hop (a relay forwards its sessions'
    /// commits under theirs). `acting`: who the writes are (see
    /// [`Acting`]).
    Commit {
        id: TxId,
        /// Its sender's commit HLC: with `id`, where it orders among
        /// unsettled versions ([`Order`]) until the authority's order
        /// replaces it. Refused past 2^52, where no pending `_clock` holds it.
        #[serde(deserialize_with = "commit_clock")]
        clock: u64,
        kind: WireKind,
        ops: Vec<WireOp>,
        acting: Acting,
    },
    /// Large-value nodes the client lacks, pulled through the row
    /// versions that hold them.
    ChunkRequests {
        pulls: Vec<WirePull>,
    },
    /// Nodes of the client's new large values, sent ahead of the commit
    /// that references them. The server holds them under a receipt until
    /// the commit arrives or the receipt expires.
    PushChunks {
        nodes: Vec<WireChunk>,
    },
    // server → client
    /// Requested nodes, and the requests the server cannot answer.
    Chunks {
        nodes: Vec<WireChunk>,
        missing: Vec<WireChunkRef>,
    },
    /// Row images. `tx_ids` names the transactions behind the history
    /// versions among them, as [`TxName`]s: a replica lists a history
    /// version only once it knows its `$transactionId`, and a one-shot
    /// read frozen at a snapshot names the commits that snapshot holds.
    /// Empty for current rows.
    Rows {
        images: Vec<Image>,
        tx_ids: Vec<TxName>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        merges: Vec<MergeAnnotation>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        fates: Vec<(TxId, Outcome, bool)>,
    },
    /// The row is unavailable to this reader (a write or a policy change
    /// took its read access): the replica drops its copy (INV-SYNC-14).
    /// `hidden`: the row still exists, as a version this reader may not
    /// read, so in a branch view over a base it still overrides the base's
    /// row of the id; the replica keeps a marker of it that masks that row
    /// until an image of it arrives (ch. 8 §8.4). Otherwise it is gone.
    AccessLost {
        table: String,
        id: [u8; 16],
        key: Vec<u8>,
        hidden: bool,
    },
    /// A `Read` the server cannot serve, with why: the
    /// read ends with this error instead of waiting for an answer.
    Refused {
        id: u64,
        /// [`ErrorCode::Closed`] is local: it crosses as
        /// [`ErrorCode::Storage`], so a peer that predates it decodes it.
        #[serde(serialize_with = "wire_error_code")]
        code: ErrorCode,
        message: String,
    },
    /// How the authority decided commit `id` ([`Outcome`]). `global`:
    /// the fate is the global authority's (directly, or relayed from it),
    /// not the last word of a replica with no server, which orders its
    /// sessions' commits but cannot make them `Global`.
    Fate {
        id: TxId,
        outcome: Outcome,
        global: bool,
    },
    // client → server
    /// A permission preflight: would the session's identity be allowed
    /// `action` right now? Never writes. `acting` names who asks, as on
    /// a [`SyncMessage::Commit`].
    CheckAllowed {
        id: u64,
        action: PermissionAdviceAction,
        acting: Acting,
    },
    // server → client
    /// The answer to a [`SyncMessage::CheckAllowed`]: `Allowed`, `Denied`
    /// or `Unknown`.
    CheckAllowedResult {
        id: u64,
        result: PermissionAdvice,
    },
    // client → server
    // server → client
    /// Whether the server has admitted the schema version the session
    /// declared, sent when that changes after the [`SyncMessage::Welcome`]
    /// told it first. Until it is admitted the server
    /// holds the session's messages (a draft awaiting its lens), so a
    /// read that must be covered by the server fails with the reason
    /// rather than waiting out its budget.
    SchemaAdmission {
        admitted: bool,
    },
    /// A relay holds the session's commit `id` in its store and uploads
    /// it: the commit is `Local` for a non-durable session (a tab over its
    /// worker), whose own store is memory. Its fate follows once the
    /// relay's upstream answers.
    ///
    /// This is durability progress, never a decision: a `Stored` commit
    /// can still be rejected, and a [`SyncMessage::Fate`] always follows
    /// it. It is not a non-global `Fate` either: that one is the final
    /// word of a replica with no upstream, which never comes back with a
    /// global verdict, while a relay's `Stored` promises one.
    Stored {
        id: TxId,
    },
    /// Client → server, first on every connection: the schema version
    /// the client reads by (its queries use that version's names), and
    /// the versions whose stored names this replica keeps, each
    /// with [`names_digest`] of them. Never held behind an unadmitted
    /// version. The server answers with one [`SyncMessage::Welcome`].
    Join {
        version: [u8; 16],
        known: Vec<([u8; 16], [u8; 16])>,
    },
    /// Server → client: schema versions this store admitted, in admission
    /// order, with where it stores their tables and columns, and the lens
    /// cells its lenses made. A replica stores rows as its upstream does
    /// (rows travel by stored names, untranslated), so it admits each
    /// version under these names, renaming what it named otherwise while
    /// it did not know them. The first rides in the
    /// [`SyncMessage::Welcome`]; this one is sent when the store admits a
    /// version or learns more of its authority's catalogue.
    Catalogue(CatalogueUpdate),
    /// Server → client, the answer to a [`SyncMessage::Join`], ahead of
    /// any row: whether the declared version is admitted (later changes
    /// follow as [`SyncMessage::SchemaAdmission`]) and the catalogue
    /// entries the client lacks or keeps otherwise.
    Welcome {
        admitted: bool,
        catalogue: CatalogueUpdate,
        /// The digest of what this session's reads are evaluated under
        /// besides its identity: its pinned permissions bundle and its
        /// claims (`None`: neither). The client stamps the results it
        /// settles on this connection with it, as their [`Since::context`].
        context: Option<[u8; 32]>,
    },
    /// Server → client: the position the whole connection is settled
    /// through. Every read it settled is complete through `through`, and
    /// nothing later sent for those reads lands at or below it. A read's
    /// own [`SyncMessage::Settled`] may name a later position (a sharded
    /// gateway settles each read as far as the shards it reads), so this,
    /// not a read's settle or a commit's fate, moves what the replica
    /// knows. Sent after a tick's rows, settles and fates whenever it moved.
    ConnectionSettled {
        through: u64,
    },
    /// Server → client: the rows live read `id` holds changed, as results
    /// or as supporting rows (stored table and id): `added` it holds now,
    /// `removed` it holds no more. A read's first `Holds` on a connection
    /// lists all it holds. The replica keeps each live read's rows and
    /// drops a row a listing leaves out only when no live read holds it
    /// (see [`SyncMessage::Settled`]): the server keeps it current for
    /// the read that does, and would not ship it again.
    Holds {
        id: u64,
        added: Vec<(String, [u8; 16])>,
        removed: Vec<(String, [u8; 16])>,
    },
    /// Complete held set when reopening a live read on its surviving socket.
    ReplaceHolds {
        id: u64,
        rows: Vec<(String, [u8; 16])>,
    },
    /// Client → server (tag 22), only over a link that negotiated
    /// [`crate::wire::FEATURE_ENCRYPTED_TEXT_MERGE`]: the merge inputs of
    /// the mark at `at` of cell `column` (stored names) of `table`'s row
    /// `row` on branch key `branch`, which this replica lacks (SPEC 8 §8.4,
    /// E2EE §5.7). The server answers with a
    /// [`SyncMessage::Rows`] holding the versions the mark's refs name
    /// and their mark and resolution rows, recursively through unresolved
    /// marks, each under the row's read policy; nothing it may not read.
    FetchMergeInputs {
        table: String,
        branch: Vec<u8>,
        row: [u8; 16],
        column: String,
        at: u64,
    },
    /// Server → client (tag 24), only with
    /// [`crate::wire::FEATURE_ENCRYPTION_STAGE`]: the authority's encryption
    /// stage (`8_sync_protocol.md`, Encryption stage).
    EncryptionStage(crate::protocol::EncryptionStages),
    /// Server → client (tag 25), only with
    /// [`crate::wire::FEATURE_CHUNK_ACKS`]: the session's first `through`
    /// `PushChunks` on this link are stored (each under the session's
    /// receipt). Sent once per push, after its nodes' store commits;
    /// `through` counts from 1 and only grows.
    ChunksStored {
        through: u64,
    },
    /// Client → server (tag 26), only with
    /// [`crate::wire::FEATURE_CHUNK_RESUME`]: before pushing again the
    /// nodes of a commit whose push started on an earlier link, which of
    /// `hashes` the server holds under this session's own receipts. Counts
    /// as a push for `ChunksStored`: acknowledged once those held nodes are
    /// stored end to end.
    HeldChunks {
        id: u64,
        hashes: Vec<[u8; 32]>,
    },
    /// Server → client (tag 27): the answer to `HeldChunks` `id`, a bit
    /// per hash in order (least significant bit first), set where an
    /// unexpired receipt of this session's author holds it. Only the
    /// session's own receipts count (SPEC 19.8): nothing says whether
    /// anyone else holds a node. Answering extends those receipts so they
    /// last until the commit.
    Held {
        id: u64,
        held: Vec<u8>,
    },
}

fn strip_history_floors(message: &mut SyncMessage) {
    if let SyncMessage::Rows { images, .. } = message {
        for image in images {
            image.floor = None;
            image.purged = false;
        }
    }
}

/// The transient merge annotation of one encrypted text cell of an image
/// (SPEC 8 §8.4.1, E2EE §5.7 "Is a cell pending?"): the image's (stored
/// table, row, branch key, seq) and stored column, and where the cell gets
/// its value. Only cells whose origin has a mark or a copy get one; the
/// origin is never [`CellOrigin::Unmarked`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeAnnotation {
    pub table: String,
    pub id: [u8; 16],
    pub key: Vec<u8>,
    pub at: u64,
    pub column: String,
    pub origin: CellOrigin,
}

/// The catalogue entries a [`SyncMessage::Catalogue`] or
/// [`SyncMessage::Welcome`] carries.
///
/// `namespace`: the authority's (see `Store::namespace`), once the sender
/// knows it; a replica that holds another one is another app's and refuses
/// this upstream. `confirmed`: the versions whose names are the
/// authority's, each with its names' digest (every version the authority
/// admitted; on a relay, those its upstream confirmed). Only a confirmed
/// version's tables and columns have an identity. `defaults`: the
/// defaults the sender added `versions`' columns with, so the receiver adds
/// them alike (a lens's default for a column it adds is in no schema).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CatalogueUpdate {
    pub namespace: Option<[u8; 16]>,
    pub versions: Vec<CatalogueVersion>,
    pub cells: Vec<CatalogueCell>,
    pub defaults: Vec<CatalogueDefault>,
    pub confirmed: Vec<([u8; 16], [u8; 16])>,
}

/// How long a [`SyncMessage::Read`] lasts.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ReadSpan {
    /// Kept current until `Unsubscribe`: what changes in the result
    /// ships as it changes, and each settled state is a `Settled`.
    Live,
    /// Answered once, at the current state (`at` empty) or as of `at`, in
    /// the read's view, whose window and versions the read observes. A
    /// view frozen at a snapshot reference is resolved by the receiver (a
    /// reopened tab's capture, which its worker settled), which also sends
    /// the tx ids of the commits it names (see [`SyncMessage::Rows`]).
    Once { at: Option<u64> },
}

/// One admitted schema version in a [`SyncMessage::Catalogue`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CatalogueVersion {
    /// Its structural schema, without permissions.
    pub schema: CatalogueSchema,
    /// Per table: (name, stored name, per column (name, stored name)).
    pub names: Vec<(String, String, Vec<(String, String)>)>,
}

/// A catalogue version's schema as received. Its bytes are exactly a
/// [`crate::protocol::SchemaVersion`]'s (the version id, then its public
/// schema JSON), but each version decodes on its own: one this build cannot
/// read (a column type or other variant it does not know, from a newer
/// authority, or keys it would ignore, so that it would read as another
/// version than its id says) is `Unsupported`, and the rest of the catalogue still applies
/// (the receiver skips it with [`crate::options::Reason::SchemaVersionUnsupported`])
/// instead of the whole message failing to decode and the link with it.
#[derive(Clone, Debug, PartialEq)]
pub enum CatalogueSchema {
    Known(crate::protocol::SchemaVersion),
    Unsupported {
        id: crate::ids::SchemaVersionId,
        /// Its public schema JSON, as sent.
        json: Vec<u8>,
        /// Why this build cannot read it.
        error: String,
    },
}

/// The wire layout of a [`crate::protocol::SchemaVersion`].
#[derive(Serialize, Deserialize)]
struct CatalogueSchemaWire {
    id: crate::ids::SchemaVersionId,
    public_schema_json: Vec<u8>,
}

impl CatalogueSchema {
    /// The version's id, decoded or not.
    pub fn id(&self) -> crate::ids::SchemaVersionId {
        match self {
            Self::Known(version) => version.id,
            Self::Unsupported { id, .. } => *id,
        }
    }
}

impl Serialize for CatalogueSchema {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Known(version) => version.serialize(serializer),
            Self::Unsupported { id, json, .. } => CatalogueSchemaWire {
                id: *id,
                public_schema_json: json.clone(),
            }
            .serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for CatalogueSchema {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let CatalogueSchemaWire {
            id,
            public_schema_json,
        } = CatalogueSchemaWire::deserialize(deserializer)?;
        let source = match serde_json::from_slice::<jazz_model::model::public_schema::Schema>(
            &public_schema_json,
        ) {
            Ok(source) => source,
            // A shape this build has no variant or field for: a newer
            // Jazz's schema, skipped on its own (never admitted).
            Err(error) if is_newer_shape(&error) => {
                return Ok(Self::Unsupported {
                    id,
                    json: public_schema_json,
                    error: error.to_string(),
                });
            }
            // Anything else (bad JSON, truncated bytes, a wrong type for a
            // known key) is a corrupt version: it fails the message, as it
            // always has.
            Err(error) => {
                return Err(D::Error::custom(format!("decode public schema: {error}")));
            }
        };
        // A known shape that does not compile is corrupt too, not newer.
        let schema = jazz_model::model::public_schema_convert::convert_public_schema(&source)
            .map_err(|error| D::Error::custom(format!("compile public schema: {error}")))?;
        // A key this build ignores (a newer constraint, index or option)
        // still counts towards the sender's id: read without it, the
        // version is another one, and would be admitted under an id the
        // sender never wrote. So a version whose id this build does not
        // compute for it (`INV-LENS-1`) is not read either.
        if schema.version_id() != id {
            return Ok(Self::Unsupported {
                id,
                json: public_schema_json,
                error: format!(
                    "it carries schema keys this build ignores (read without them it is \
                     version {})",
                    schema.version_id().0
                ),
            });
        }
        Ok(Self::Known(crate::protocol::SchemaVersion { id, schema }))
    }
}

/// Whether a public schema JSON decode failed only on a variant or field
/// this build does not know: what a newer Jazz's schema looks like here.
fn is_newer_shape(error: &serde_json::Error) -> bool {
    if error.classify() != serde_json::error::Category::Data {
        return false;
    }
    let message = error.to_string();
    message.starts_with("unknown variant") || message.starts_with("unknown field")
}

/// A stored column a lens fills (see `crate::names::LensCell`): a copy
/// of stored column `source`, or a dropped column's backwards default.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CatalogueCell {
    pub table: String,
    pub column: String,
    pub since: [u8; 16],
    pub source: Option<String>,
    pub default: Cell,
}

/// The default stored column `column` of stored table `table` was added
/// with (`ADD COLUMN ... DEFAULT`): what rows written before it read. A
/// lens's default for a column it adds travels only here. A value, not a
/// cell: an enum default is its variant's name (SPEC 10.8).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CatalogueDefault {
    pub table: String,
    pub column: String,
    pub default: Value,
}

impl SyncMessage {
    /// The variant's name, for errors and diagnostics.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Read { .. } => "Read",
            Self::Unsubscribe { .. } => "Unsubscribe",
            Self::ResendWhole { .. } => "ResendWhole",
            Self::Commit { .. } => "Commit",
            Self::ChunkRequests { .. } => "ChunkRequests",
            Self::PushChunks { .. } => "PushChunks",
            Self::Chunks { .. } => "Chunks",
            Self::Rows { .. } => "Rows",
            Self::AccessLost { .. } => "AccessLost",
            Self::Settled { .. } => "Settled",
            Self::Holds { .. } => "Holds",
            Self::ReplaceHolds { .. } => "ReplaceHolds",
            Self::Refused { .. } => "Refused",
            Self::Fate { .. } => "Fate",
            Self::CheckAllowed { .. } => "CheckAllowed",
            Self::CheckAllowedResult { .. } => "CheckAllowedResult",
            Self::SchemaAdmission { .. } => "SchemaAdmission",
            Self::Stored { .. } => "Stored",
            Self::Join { .. } => "Join",
            Self::Catalogue(_) => "Catalogue",
            Self::Welcome { .. } => "Welcome",
            Self::ConnectionSettled { .. } => "ConnectionSettled",
            Self::FetchMergeInputs { .. } => "FetchMergeInputs",
            Self::EncryptionStage(_) => "EncryptionStage",
            Self::ChunksStored { .. } => "ChunksStored",
            Self::HeldChunks { .. } => "HeldChunks",
            Self::Held { .. } => "Held",
        }
    }
}

/// Whether sync messages are logged (`debug` on target `jazz::sync`).
fn log_enabled() -> bool {
    tracing::enabled!(target: "jazz::sync", tracing::Level::DEBUG)
}

/// Log one sync message crossing a link at `debug` (target `jazz::sync`):
/// the hop, its kind, the read or transaction it is about, what it carries
/// and its encoded size (before the link frames or compresses it). Free when debug logging is off.
fn log_message(hop: &'static str, message: &SyncMessage) {
    if !log_enabled() {
        return;
    }
    // The message's own encoding, before the link frames or compresses it.
    // At debug this serializes each message a second time, for its size
    // alone: worth it for a diagnostic, never paid with debug off.
    let bytes = postcard::serialize_with_flavor(message, postcard::ser_flavors::Size::default())
        .unwrap_or(0);
    let detail = match message {
        SyncMessage::Read {
            id,
            query,
            tier,
            wait,
            since,
            span,
            ..
        } => format!(
            "id={id} table={} tier={tier:?} wait={wait:?} resume={} span={}",
            query.table,
            since.is_some(),
            match span {
                ReadSpan::Live => "live",
                ReadSpan::Once { .. } => "once",
            }
        ),
        SyncMessage::Unsubscribe { id } => format!("id={id}"),
        SyncMessage::Settled {
            id,
            through,
            members,
            global,
        } => format!(
            "id={id} through={through} global={global} listed={}",
            members.as_ref().map_or(0, Vec::len)
        ),
        SyncMessage::Rows { images, .. } => {
            let mut tables = BTreeMap::<&str, usize>::new();
            for image in images {
                *tables.entry(image.table.as_str()).or_default() += 1;
            }
            format!("rows={} by_table={tables:?}", images.len())
        }
        SyncMessage::Holds { id, added, removed } => {
            format!("id={id} added={} removed={}", added.len(), removed.len())
        }
        SyncMessage::AccessLost { table, .. } => format!("table={table}"),
        SyncMessage::ResendWhole { rows } => format!("rows={}", rows.len()),
        SyncMessage::Refused { id, code, .. } => format!("id={id} code={code:?}"),
        SyncMessage::Fate { id, global, .. } => format!("tx={id:?} global={global}"),
        SyncMessage::Commit { id, ops, .. } => format!("tx={id:?} ops={}", ops.len()),
        SyncMessage::ConnectionSettled { through } => format!("through={through}"),
        SyncMessage::EncryptionStage(stages) => format!("stage={stages:?}"),
        SyncMessage::ChunksStored { through } => format!("through={through}"),
        SyncMessage::HeldChunks { id, hashes } => format!("id={id} hashes={}", hashes.len()),
        SyncMessage::Held { id, held } => format!("id={id} bytes={}", held.len()),
        _ => String::new(),
    };
    tracing::debug!(target: "jazz::sync", hop, kind = message.kind(), bytes, "{detail}");
}

// ---- client state ---------------------------------------------------------

pub(crate) enum Kind {
    Mergeable,
    Serializable {
        snapshot: u64,
        reads: Vec<WireRead>,
        own: Vec<u64>,
    },
}

impl Kind {
    /// Whether the authority must see the commit even with no writes.
    pub(crate) fn validates_reads(&self) -> bool {
        matches!(self, Kind::Serializable { reads, .. } if !reads.is_empty())
    }
}

struct Pending {
    /// Its local seq: where this store holds its versions.
    tx: u64,
    /// Its writer's commit clock (see [`Order`]).
    clock: u64,
    /// Its id upstream: this store's own, or the session's it carries.
    id: TxId,
    /// A serializable commit: its fate is reported as one (INV-TX-9),
    /// whether or not it was ever sent.
    serializable: bool,
    ops: Vec<StagedOp>,
    rows: Vec<(String, RowUuid, Vec<u8>)>,
    /// The rows the commit wrote as stored here: the server may name them
    /// `as_written` instead of shipping them. `None` once this store cannot
    /// name them as the upstream does: the commit was written under an
    /// older schema version, or the upstream's catalogue changed since.
    expected: Option<Vec<Expected>>,
}

/// Whose a commit of these ops is, for [`Db::wait_for_sync`]: a trusted
/// session's author, or `None` for this store's own (attributed ones too).
fn writer(ops: &[StagedOp]) -> Option<AuthorSubject> {
    if ops.iter().any(StagedOp::is_session) {
        ops.iter().find_map(StagedOp::author)
    } else {
        None
    }
}

/// Whether a commit of these ops is an encrypting client's resolution
/// (E2EE §5.7, "Resolving"): its only op inserts a `resolution` row of
/// `__e2ee_merge_resolutions`. The client runtime makes it and reads its
/// fate itself; it is never the app's write, so the app's waits
/// ([`Db::wait_for_sync`], [`Db::wait_for_pending_writes`]) neither wait
/// for it nor report its refusal. Told from the ops alone, as stored, so
/// it holds after a restart too. Names may be logical or stored
/// (`name~hash`). An app that inserts such a row itself, by hand (the
/// generated API offers no way to), gets the same treatment: R20 decides it
/// alike, and its fate is not reported to the app's waits.
fn resolution_commit(ops: &[StagedOp]) -> bool {
    fn logical(name: &str) -> &str {
        name.split('~').next().unwrap_or(name)
    }
    let [StagedOp::Insert(table, cells, _)] = ops else {
        return false;
    };
    logical(table) == jazz_model::schema::MERGE_RESOLUTIONS_TABLE
        && cells.iter().any(|(name, value)| {
            logical(name) == "role"
                && match value {
                    Value::String(role) => role == "resolution",
                    Value::Nullable(Some(inner)) => {
                        matches!(&**inner, Value::String(role) if role == "resolution")
                    }
                    _ => false,
                }
        })
}

impl Pending {
    /// Where it orders among unsettled versions.
    fn order(&self) -> Order {
        (self.clock, *self.id.node.as_bytes(), self.id.time.0)
    }
}

/// A row a pending commit wrote, as this replica holds it.
struct Expected {
    /// The commit's first op that writes the row, and the row's branch key.
    op: u32,
    key: Vec<u8>,
    image: Image,
    /// Where the row's `$createdAt` comes from.
    created: Created,
    /// The row's last write has no explicit time: this replica's clock
    /// stamped its `$updatedAt`, which the authority's stamped at its
    /// `accepted_at`.
    updated_clocked: bool,
}

/// Where an as-written row's `$createdAt` comes from: only a write that creates
/// the row stamps it, and it never changes after.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Created {
    /// The commit created the row by a write without an explicit time:
    /// the authority's clock stamped it at its `accepted_at`.
    Clocked,
    /// The commit created the row at an explicit time, the one the image
    /// holds.
    Explicit,
    /// The row was there before: its settled versions hold the stamp.
    /// The image may not (an own earlier commit stamped it here, by this
    /// replica's clock).
    Beneath,
}

impl Expected {
    /// Apply the authority's clock. When creation predates this write, the
    /// caller reads that stamp from the settled row.
    fn accepted(&self, at: u64) -> Image {
        let mut image = self.image.clone();
        for (name, cell) in &mut image.cells {
            if (name == STAMPS[0] && self.created == Created::Clocked)
                || (name == STAMPS[1] && self.updated_clocked)
            {
                *cell = Cell::Int(at as i64);
            }
        }
        image
    }
}

/// A replica's unsettled commits, in commit order (by local seq), with the
/// pending txs of each row they write: an upload finds a row's newest
/// pending commit, a fate its commit, and a rebase the commits sharing a
/// row, without scanning the queue.
#[derive(Default)]
pub(super) struct PendingQueue {
    /// As a relay: sessions' commits this store accepted and uploads as
    /// its own, by upload tx. Each session gets its fate once the
    /// upstream's arrives (`(session, session tx, rows it wrote)`); a
    /// refused one also gets the rows as this store reverted them.
    relayed_fates: HashMap<u64, Vec<RelayedFate>>,
    /// Fates the upstream gave this replica's commits, counted: each is
    /// progress a read queued behind them makes (see [`Db::settled_upstream`]).
    settled_upstream: u64,
    commits: BTreeMap<u64, Pending>,
    by_row: HashMap<RowKey, BTreeSet<u64>>,
    /// The pending txs writing any branch of a row: a write through a
    /// branch view copies the row from its base branch, so a commit
    /// depends on every branch of the rows it writes.
    by_id: HashMap<(String, RowUuid), BTreeSet<u64>>,
    /// Bumped whenever a commit joins or leaves the queue.
    revision: u64,
}

impl PendingQueue {
    /// The commits, in commit order.
    fn iter(&self) -> impl DoubleEndedIterator<Item = &Pending> {
        self.commits.values()
    }

    fn len(&self) -> usize {
        self.commits.len()
    }

    fn get(&self, tx: u64) -> Option<&Pending> {
        self.commits.get(&tx)
    }

    fn contains(&self, tx: u64) -> bool {
        self.commits.contains_key(&tx)
    }

    fn push(&mut self, pending: Pending) {
        debug_assert!(
            !self.commits.contains_key(&pending.tx),
            "a local seq names one commit"
        );
        for row in &pending.rows {
            self.by_row
                .entry(row.clone())
                .or_default()
                .insert(pending.tx);
            self.by_id
                .entry((row.0.clone(), row.1))
                .or_default()
                .insert(pending.tx);
        }
        self.commits.insert(pending.tx, pending);
        self.revision += 1;
    }

    fn remove(&mut self, tx: u64) {
        if let Some(pending) = self.commits.remove(&tx) {
            self.unindex(&pending);
            self.revision += 1;
        }
    }

    fn unindex(&mut self, pending: &Pending) {
        for row in &pending.rows {
            if let Some(txs) = self.by_row.get_mut(row) {
                txs.remove(&pending.tx);
                if txs.is_empty() {
                    self.by_row.remove(row);
                }
            }
            let id = (row.0.clone(), row.1);
            if let Some(txs) = self.by_id.get_mut(&id) {
                txs.remove(&pending.tx);
                if txs.is_empty() {
                    self.by_id.remove(&id);
                }
            }
        }
    }

    /// The ids of `stored` table's rows a pending commit writes, through
    /// any branch, sorted.
    fn row_ids(&self, stored: &str) -> Vec<RowUuid> {
        let mut ids = self
            .by_id
            .keys()
            .filter(|(table, _)| table == stored)
            .map(|(_, id)| *id)
            .collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    }

    /// The pending txs writing any branch of `row`'s row.
    fn on_id(&self, row: &RowKey) -> impl Iterator<Item = &u64> {
        self.by_id
            .get(&(row.0.clone(), row.1))
            .into_iter()
            .flatten()
    }

    fn get_mut(&mut self, tx: u64) -> Option<&mut Pending> {
        self.commits.get_mut(&tx)
    }

    /// No commit's images can be compared with the upstream's any more.
    fn forget_expected(&mut self) {
        for pending in self.commits.values_mut() {
            pending.expected = None;
        }
    }

    /// The id pending commit `tx` uploads under: this store's own, or that
    /// of the session commit it carries.
    pub(super) fn upload_id(&self, tx: u64) -> Option<TxId> {
        self.commits.get(&tx).map(|p| p.id)
    }

    /// The newest pending commit that writes `row`.
    fn newest(&self, row: &RowKey) -> Option<u64> {
        self.by_row.get(row).and_then(|txs| txs.last().copied())
    }

    /// `rows`, with every row a pending commit writing any branch of one
    /// of them also writes, until no commit links one more: what replays
    /// together when any of `rows` is restored (see [`Db::rebase`]). A
    /// write that shares a row with every other (a counter every commit
    /// bumps) links them all, and they all replay.
    fn linked(&self, rows: impl IntoIterator<Item = RowKey>) -> HashSet<RowKey> {
        let mut linked = HashSet::new();
        let mut visited = HashSet::new();
        let mut next: Vec<RowKey> = rows.into_iter().collect();
        while let Some(row) = next.pop() {
            if !linked.insert(row.clone()) {
                continue;
            }
            for tx in self.on_id(&row) {
                if !visited.insert(*tx) {
                    continue;
                }
                let pending = self.commits.get(tx).expect("indexed commit");
                next.extend(
                    pending
                        .rows
                        .iter()
                        .filter(|row| !linked.contains(*row))
                        .cloned(),
                );
            }
        }
        linked
    }

    /// Whether a pending commit other than `tx` that writes one of `rows`
    /// orders after `order`.
    fn later_on(&self, rows: &[RowKey], tx: u64, order: Order) -> bool {
        rows.iter()
            .filter_map(|row| self.by_row.get(row))
            .flatten()
            .any(|&other| {
                other != tx && self.commits.get(&other).is_some_and(|p| p.order() > order)
            })
    }

    /// The pending commits writing any branch of one of `rows`.
    fn writing<'a>(&'a self, rows: &HashSet<RowKey>) -> impl Iterator<Item = &'a Pending> {
        let txs: BTreeSet<u64> = rows
            .iter()
            .flat_map(|row| self.on_id(row))
            .copied()
            .collect();
        txs.into_iter()
            .map(|tx| self.commits.get(&tx).expect("indexed commit"))
    }
}

/// The commits a replica sent and has no fate for, in the order it sent
/// them, found by id: a fate drops its commit without scanning the rest.
#[derive(Default)]
struct SentCommits {
    by_order: BTreeMap<u64, SyncMessage>,
    order_of: HashMap<TxId, u64>,
    next: u64,
}

impl SentCommits {
    /// Note `message` sent, if it is a commit not noted already.
    fn record(&mut self, message: &SyncMessage) {
        let SyncMessage::Commit { id, .. } = message else {
            return;
        };
        if self.order_of.contains_key(id) {
            return;
        }
        self.order_of.insert(*id, self.next);
        self.by_order.insert(self.next, message.clone());
        self.next += 1;
    }

    /// Commit `id` has its fate.
    fn settle(&mut self, id: &TxId) {
        if let Some(order) = self.order_of.remove(id) {
            self.by_order.remove(&order);
        }
    }

    /// The commits still owed a fate, in the order they went.
    fn in_order(&self) -> Vec<SyncMessage> {
        self.by_order.values().cloned().collect()
    }

    fn len(&self) -> usize {
        self.by_order.len()
    }
}

/// A row asked for whole: its stored table, id and branch key.
type WholeRow = (String, [u8; 16], Vec<u8>);

/// A fate held back until rows it names arrive whole (see
/// `Client::deferred`).
struct DeferredFate {
    fate: SyncMessage,
    /// The rows it waits for; `None` for a fate that only follows one.
    awaited: Option<HashSet<WholeRow>>,
}

/// A row an accepted commit wrote that its writer holds as the commit
/// left it (see `SyncMessage::Fate`): fan-out names it `as_written` rather than
/// ship it, if that version is still current.
struct Echo {
    id: TxId,
    op: u32,
    table: String,
    row: RowUuid,
    key: Vec<u8>,
    at: Pos,
}

/// A row an applied commit wrote over the very version its writer built
/// it on, unmerged: its writer likely holds the new version as it is (see
/// [`Outcome::Accepted`]).
pub(crate) struct Echoable {
    pub(crate) row: RowKey,
    /// The commit's first op that writes the row.
    pub(crate) op: u32,
}

/// What one upstream connection did with a live read. Each connection
/// starts every read at `Unsent` ([`LinkRead::reset_for`]), and only that
/// connection's messages move it on.
#[derive(Clone, Debug)]
enum Phase {
    /// Not asked on this connection yet: the link is down, or its `Read`
    /// still waits in the outbox.
    Unsent,
    /// Asked, not yet answered.
    Sent,
    /// Answered (a `Settled`): `global`, by the global authority.
    Answered { global: bool },
    /// Refused: by the upstream (`Refused`), or by this store, which
    /// refused the link itself (see [`Store::refuse_upstream`]).
    Refused { error: Error },
}

/// A live read's state on one upstream connection, tagged with that
/// connection's number (`None` while no link is up). What the read keeps
/// across connections (its resume point, holds, released rows, visible
/// position, last answer) lives beside it in [`LiveRead`].
#[derive(Clone, Debug)]
struct LinkRead {
    connection: Option<u64>,
    phase: Phase,
    /// Whether this connection told the read what it holds yet (its first
    /// `Holds`). Apart from `phase`: the server sends a read's first
    /// `Holds` ahead of its `Settled`, and a read refused for a link this
    /// store refused may be told before the refusal lifts.
    told: bool,
}

impl LinkRead {
    fn new(connection: Option<u64>) -> Self {
        LinkRead {
            connection,
            phase: Phase::Unsent,
            told: false,
        }
    }

    /// The one reset: the read starts over on `connection`, a new link, or
    /// none once the link dropped. Nothing the last connection said about
    /// it stands.
    fn reset_for(&mut self, connection: Option<u64>) {
        *self = LinkRead::new(connection);
    }

    /// Whether a message from `connection` speaks for this state: one
    /// from an older connection, or from a link that dropped, does not.
    fn current(&self, connection: u64) -> bool {
        self.connection == Some(connection)
    }

    /// Its `Read` went out on `connection`.
    fn sent(&mut self, connection: u64) {
        if self.current(connection) && matches!(self.phase, Phase::Unsent) {
            self.phase = Phase::Sent;
        }
    }

    /// `connection` answered it. An answer lifts a refusal: a read attached
    /// before the link's `Welcome` took the last link's (see
    /// `Client::uncatalogued`), which no longer applies.
    fn answered(&mut self, connection: u64, global: bool) -> bool {
        if !self.current(connection) {
            return false;
        }
        self.phase = Phase::Answered { global };
        true
    }

    /// `connection` refused it.
    fn refused(&mut self, connection: u64, error: Error) -> bool {
        if !self.current(connection) {
            return false;
        }
        self.phase = Phase::Refused { error };
        true
    }

    /// This store refused the link (it dropped it, see
    /// [`Store::refuse_upstream`]), or refuses every link: nothing answers
    /// the read until the next connection does.
    fn refuse_link(&mut self, error: Error) {
        self.phase = Phase::Refused { error };
    }

    /// A refusal on `connection` lifted before any answer (the catalogue
    /// it refused under was mirrored): the read waits for its answer.
    fn unrefused(&mut self, connection: u64) {
        if self.current(connection) && matches!(self.phase, Phase::Refused { .. }) {
            self.phase = Phase::Sent;
        }
    }

    /// `connection` told it what it holds: whether this is its first
    /// `Holds` on that connection (`None`: another connection's).
    fn told(&mut self, connection: u64) -> Option<bool> {
        if !self.current(connection) {
            return None;
        }
        Some(!std::mem::replace(&mut self.told, true))
    }

    /// The answer on this connection, if any: whether it is global.
    fn answer(&self) -> Option<bool> {
        match self.phase {
            Phase::Answered { global } => Some(global),
            _ => None,
        }
    }

    fn refusal(&self) -> Option<&Error> {
        match &self.phase {
            Phase::Refused { error } => Some(error),
            _ => None,
        }
    }
}

/// What a live read's subscribers observe of it, shared with them (a
/// subscription's gate and deltas, a relay's session reads). Written only
/// by [`LiveRead::publish`], from the read's state: nothing else sets it.
#[derive(Debug, Default)]
pub(crate) struct ReadSignal {
    /// Answered on the current connection, and whether globally: what a
    /// first load waits for, and what a relay passes on to its sessions.
    answered: StdCell<Option<bool>>,
    /// Confirmed by an upstream, on this connection or the last one to
    /// answer, and whether globally: what its deltas report. An outage
    /// leaves it as it was (the last known); a client tells a current
    /// result as confirmed while its link is up.
    confirmed: StdCell<Option<bool>>,
    /// Why the current connection refused it, if it did.
    refused: RefCell<Option<Error>>,
}

impl ReadSignal {
    pub(crate) fn answered(&self) -> bool {
        self.answered.get().is_some()
    }

    pub(crate) fn answered_globally(&self) -> bool {
        self.answered.get() == Some(true)
    }

    pub(crate) fn confirmed(&self) -> bool {
        self.confirmed.get().is_some()
    }

    pub(crate) fn confirmed_globally(&self) -> bool {
        self.confirmed.get() == Some(true)
    }

    pub(crate) fn refusal(&self) -> Option<Error> {
        self.refused.borrow().clone()
    }
}

/// Subscription-only state attached to an active read.
struct LiveRead {
    refs: usize,
    reach: RemoteReach,
    /// Its state on the current (or last) upstream connection.
    link: LinkRead,
    /// The last answer any connection gave it, and whether it was global:
    /// kept across outages and reconnects until a new answer replaces it.
    confirmed: Option<bool>,
    /// What its subscribers see of `link` and `confirmed`.
    signal: Rc<ReadSignal>,
    /// The highest position the upstream settled this read through: its
    /// results read as of it (or the connection's, when that is further),
    /// see `Store::visible_read`. Kept across reconnects.
    visible: Option<Pos>,
    /// The rows the upstream says this read holds, as results or as
    /// supporting rows ([`SyncMessage::Holds`]): no other read's listing
    /// drops them. Kept across reconnects until the read's first `Holds`
    /// on the new connection replaces them, so a resumed read the server
    /// answers from what the replica held finds them still there. A row
    /// that replacement drops and no live read holds is judged again by the
    /// server (see `Db::client_apply`): shipped whole if still readable,
    /// else evicted.
    ///
    /// Two cases over-retain, by design: a row only a closed read's kept
    /// holds named (see `Client::closed_holds`) stays as cold cache, as any
    /// closed read's rows do, and a read the server never answers again
    /// (its upstream gone for good) keeps its holds until it closes.
    holds: HashMap<String, HashSet<[u8; 16]>>,
    /// Rows its holds dropped since its resume point last moved: that
    /// point may still count them as held (a support row released with
    /// no change to the result settles nothing), so losing one forgets it.
    released: HashMap<String, HashSet<[u8; 16]>>,
    /// Whether its resume point was settled in this process. One loaded
    /// from the store (a reload, or the read reopened) may count rows its
    /// holds here never named, so it is never kept until it settles again.
    settled_here: bool,
}

impl LiveRead {
    /// Tell its subscribers what its state now is.
    fn publish(&self) {
        self.signal.answered.set(self.link.answer());
        self.signal.confirmed.set(self.confirmed);
        *self.signal.refused.borrow_mut() = self.link.refusal().cloned();
    }

    /// Its `Read` goes out again on `connection`, or the link it was on
    /// dropped (`None`): its per-connection state starts over. What it
    /// holds, its resume point and the last answer it had stand.
    fn reset_for(&mut self, connection: Option<u64>) {
        self.link.reset_for(connection);
        self.publish();
    }

    fn answered(&mut self, connection: u64, global: bool) -> bool {
        if !self.link.answered(connection, global) {
            return false;
        }
        self.confirmed = Some(global);
        self.publish();
        true
    }

    fn refused(&mut self, connection: u64, error: Error) {
        if self.link.refused(connection, error) {
            self.publish();
        }
    }

    fn refuse_link(&mut self, error: Error) {
        self.link.refuse_link(error);
        self.publish();
    }

    fn unrefused(&mut self, connection: u64) {
        self.link.unrefused(connection);
        self.publish();
    }

    /// Whether the current connection told it what it holds.
    fn told(&self) -> bool {
        self.link.told
    }
}

enum ReadLifetime {
    Once { historical: bool },
    Live(Box<LiveRead>),
}

/// Query identity and settlement metadata shared by every active upstream read.
struct ActiveRead {
    query: Query,
    binding: BTreeMap<String, Value>,
    include_deleted: bool,
    view: ReadViewSourceSpec,
    watermark: Option<[u8; 32]>,
    through: Option<u64>,
    /// The read context `through` was settled in ([`Since::context`]).
    context: Option<[u8; 32]>,
    lifetime: ReadLifetime,
}

impl ActiveRead {
    fn live(&self) -> Option<&LiveRead> {
        match &self.lifetime {
            ReadLifetime::Live(live) => Some(live),
            ReadLifetime::Once { .. } => None,
        }
    }

    fn live_mut(&mut self) -> Option<&mut LiveRead> {
        match &mut self.lifetime {
            ReadLifetime::Live(live) => Some(live),
            ReadLifetime::Once { .. } => None,
        }
    }

    fn since(&self) -> Option<Since> {
        self.through.map(|through| Since {
            through,
            context: self.context,
        })
    }
}

/// The snapshot reference a read view is frozen at, if any.
fn frozen_at(source: &ReadViewSourceSpec) -> Option<&SnapshotRef> {
    match source {
        ReadViewSourceSpec::BranchView {
            base: Some(BranchViewBase::Snapshot { snapshot, .. }),
            ..
        }
        | ReadViewSourceSpec::Snapshot { snapshot } => Some(snapshot),
        _ => None,
    }
}

/// What a client knows about its path to the server.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Link {
    pub(crate) hint: RemoteLinkHint,
    /// When the hint was last reported (an attempt's start).
    pub(crate) since: Instant,
    /// Whether the host reported a hint at all (else the own upstream decides).
    pub(crate) reported: bool,
    /// The own upstream was detached: a live report cannot hold reads.
    pub(crate) detached: bool,
}

/// A commit of this store's that the authority refused, kept with its
/// payload so it can be retried (INV-TX-9).
#[derive(Clone, Debug)]
pub struct RejectedTransaction {
    /// The commit's local seq (its transaction time).
    pub seq: u64,
    /// Why the authority refused it.
    pub error: Error,
    pub serializable: bool,
    /// The writes it made, as it uploaded them.
    pub ops: Vec<WireOp>,
}

/// Handle for a connected upstream.
#[derive(Debug)]
pub struct Upstream {
    connection: u64,
    port: Weak<UpstreamPort>,
}

#[derive(Default)]
struct UpstreamQueues {
    /// Large-value nodes asked for and not yet answered.
    requested: RefCell<BTreeSet<ChunkRequest>>,
    /// Nodes to ask for on the next send.
    wanted: RefCell<BTreeSet<ChunkRequest>>,
    /// Requests the server could not answer; never asked again.
    unavailable: RefCell<BTreeSet<ChunkRequest>>,
    outbox: RefCell<Vec<SyncMessage>>,
    unsent: RefCell<Vec<SyncMessage>>,
    /// Advances when a send drains both queues.
    send_batch: StdCell<u64>,
}

impl UpstreamQueues {
    /// Whether requests or commits wait to go out.
    fn owes(&self) -> bool {
        !self.outbox.borrow().is_empty() || !self.unsent.borrow().is_empty()
    }
}

pub(super) struct UpstreamPort {
    queues: Rc<UpstreamQueues>,
    hint: Rc<StdCell<Link>>,
    transport: RefCell<Option<Rc<RefCell<Box<dyn Transport>>>>>,
    refusal: RefCell<Option<Error>>,
}

impl UpstreamPort {
    fn connected(&self) -> bool {
        self.transport.borrow().is_some()
    }
}

pub(crate) struct Client {
    port: Rc<UpstreamPort>,
    /// A new link came up: the versions the last upstream held unsettled
    /// are dropped before anything it sends applies (see
    /// [`Store::forget_upstream_band`]).
    forget_upstream: bool,
    pub(crate) hint: Rc<StdCell<Link>>,
    next_id: u64,
    /// All active reads, keyed by their wire request id.
    reads: HashMap<u64, ActiveRead>,
    /// Deduplication index for live reads; owns no query or checkpoint state.
    live_reads: HashMap<String, u64>,
    /// What closed live reads held, kept while a read opened before the
    /// close (the ids beside it) has not been told what it holds yet: the
    /// server may have answered that read while the closed one was still
    /// live there, leaving out rows the closed one held. No listing drops
    /// them until each such read's first `Holds` arrives or it closes.
    closed_holds: Vec<(HashMap<String, HashSet<[u8; 16]>>, Vec<u64>)>,
    pub(super) pending: Rc<RefCell<PendingQueue>>,
    /// Commits sent but not settled, for resending after a reconnect.
    sent: SentCommits,
    node: [u8; 16],
    connection: u64,
    fates: HashMap<u64, Result<(), Error>>,
    /// Commits of this store the upstream rejected that no wait has reported
    /// yet, by writer ([`writer`]): [`Db::wait_for_sync`] reports them to
    /// their writer's wait even when they settled before it was called (TS
    /// `waitForSync`, jazz#5728).
    unreported_rejections: BTreeMap<u64, Option<AuthorSubject>>,
    /// Accepted fates from a replica with no server: they order the
    /// commit, but it never becomes `Global`.
    local_fates: HashSet<u64>,
    /// Fates this replica gives its own commits without sending them (one
    /// too large to send), applied with the next messages that arrive.
    refused: Vec<SyncMessage>,
    /// Commits the relay this non-durable replica writes through holds
    /// in its store, their fate still to come ([`SyncMessage::Stored`]).
    stored: HashSet<u64>,
    /// Transient cache reconstructed from pending row keys and history.
    baselines: HashMap<(String, RowUuid, Vec<u8>), Option<Image>>,
    /// The position the upstream last said the connection is settled
    /// through ([`SyncMessage::ConnectionSettled`]).
    pub(crate) known: u64,
    /// The `known` cut last written to `_jazz_meta`.
    persisted_known: u64,
    /// This replica's own commits accepted past `known`, as (seq, tx):
    /// what it knows does not hold them yet, so a snapshot or a
    /// serializable transaction names them by tx.
    pub(crate) own_accepted: BTreeSet<(u64, u64)>,
    /// Per stored table, the newest accepted position of a version the
    /// upstream sent: a result reading no table past its position needs
    /// no cut.
    pub(crate) newest_foreign: HashMap<String, u64>,
    /// A live read's position, the connection's, or an own commit past
    /// them moved since results last ran.
    pub(crate) visibility_moved: bool,
    answers: HashMap<u64, Option<Result<(Pos, Vec<[u8; 16]>), Error>>>,
    /// Permission preflights asked for; `None` until answered.
    advice: HashMap<u64, Option<PermissionAdvice>>,
    /// Preflights waiting to be sealed before they are sent, by id: their
    /// waiter seals them (`Db::permission_advice`).
    #[cfg(feature = "e2ee-client")]
    parked_advice: HashMap<u64, ParkedAdvice>,
    /// Nodes pushed for each unsettled commit.
    pushed: HashMap<u64, Vec<jazz_types::large_values::ContentHash>>,
    /// Commits whose large-value nodes are still going out ahead of them,
    /// read from the store a batch at a time as the transport takes them
    /// ([`Store::push_ahead`]). The commit waits in the outbox behind
    /// its push; a new link plans it again.
    pushing: HashMap<TxId, PushJob>,
    /// Commits whose push started on some link (or before a restart):
    /// pushed again, they first ask what the server still holds.
    attempted: HashSet<TxId>,
    /// `HeldChunks` asked and not yet answered, by id: whose push.
    asks: HashMap<u64, TxId>,
    next_ask: u64,
    /// This store's own commits with large values, by local seq: how far
    /// their uploads got.
    uploads: BTreeMap<u64, UploadState>,
    /// Uploads whose progress changed since it was last reported, and
    /// when and what each last reported.
    uploads_changed: BTreeSet<u64>,
    uploads_reported: HashMap<u64, (i64, TransferProgress)>,
    /// This link's `PushChunks` awaiting `ChunksStored`, oldest first, and
    /// how many it acknowledged.
    unacked: VecDeque<UnackedPush>,
    acked_through: u64,
    /// As a relay: nodes its upstream stored on this link whose commits
    /// have not settled, so a session pushing one again learns at once.
    stored_upstream: HashSet<[u8; 32]>,
    /// Chunks arrived this tick: results waiting for them run again.
    arrived: bool,
    /// As a relay: sessions' one-shot reads asked of the upstream, served
    /// from this store once it answers.
    relayed_fetches: Vec<RelayedFetch>,
    /// A relayed fate or read became ready, or the upstream sent rows or a
    /// settlement: the serving half runs again in the same tick, so a
    /// relay's subscribers see it without waiting for another tick.
    relay_ready: bool,
    /// As a relay: sessions' Global fates held until `known` covers
    /// them, in the order they came (see [`HeldFate`]).
    held_fates: Vec<HeldFate>,
    /// As a relay holding fates: its last ask for its upstream's position
    /// (see [`Db::ask_position_for_held_fates`]).
    position_probe: Option<PositionProbe>,
    /// The server said it has not admitted this client's schema version.
    unadmitted: bool,
    /// This store committed writes before it became a replica (see
    /// [`stranded`]): it refuses every upstream.
    stranded: bool,
    /// Why this store refused its upstream's catalogue, until one is
    /// mirrored: remote reads opened meanwhile fail with it at once.
    uncatalogued: Option<Error>,
    /// The upstream sent its catalogue on this connection: this store
    /// knows every version the authority deployed, so its own sessions'
    /// commits under a version it still lacks are refused (INV-SYNC-52).
    catalogued: bool,
    /// The read context the upstream named for this connection, once its
    /// `Welcome` said (`Some(None)`: none). Results settled on it are
    /// stamped with it ([`Since::context`]); none is stored before it is known.
    context: Option<Option<[u8; 32]>>,
    /// Rows asked for whole (their shipped deltas did not apply), until a
    /// whole image of each arrives. This store holds a stale version of
    /// each, so no result it settles is the server's: no watermark is
    /// stored while any is owed, and each is asked again on reconnect.
    /// Each with the version of it this store must also hold, if any: an
    /// own commit's, which it could not install (0 for none).
    whole: HashMap<WholeRow, u64>,
    /// By one-shot request id, the rows its answer left out though this
    /// store's view of the read admits them by rows the answer does not
    /// ship, asked for whole instead of evicted ([`admits_by_other_rows`]):
    /// the read reports once each arrived, or its eviction did. `None`
    /// while the answer is still being judged.
    owed: HashMap<u64, Option<Vec<WholeRow>>>,
    /// Fates of own commits applied only once rows they name as written,
    /// which this store could not install, arrived whole (the commit stays
    /// pending meanwhile, so its writes stay visible), and the fates that
    /// arrived after them, in order.
    deferred: VecDeque<DeferredFate>,
    /// The deferred fate being applied now: its tx, and whether the rows it
    /// waited for arrived (so it installs the rest without asking again).
    releasing: Option<(u64, bool)>,
    /// No resume point was stored since they were last all forgotten, so
    /// forgetting them again (another eviction this tick) costs nothing.
    forgotten: bool,
    /// A superset of the keys of the stored resume points, as the last
    /// forgetting left them, while none was stored since (`None`: not
    /// known). A forgetting that keeps exactly these leaves the store as it
    /// is; a point whose read closed since is not kept, so it is pruned.
    stored_points: Option<HashSet<[u8; 32]>>,
}

/// A session's commit a relay uploads as its own, for its upload: the
/// session commit's (node, tx) and its bases in this store's terms, by
/// the op each travels on.
pub(crate) struct Relayed {
    origin: ([u8; 16], u64),
    /// The session's commit clock (see [`Order`]).
    clock: u64,
    bases: Vec<(usize, WireBase)>,
}

/// A session's commit a relay uploads: (session, the commit's id, the rows
/// it wrote).
type RelayedFate = (usize, TxId, Vec<(String, RowUuid, Vec<u8>)>);

/// As a relay: a session's Global `Fate` held back while the position its
/// commit landed at is past what this relay knows (its `known`), with
/// what ships with it. The session reads through this relay, which answers
/// at `known`: told the commit is Global earlier, the session could read
/// at a cut without it and find its own accepted row past that cut. So a
/// session's Global means a read through its relay sees the write. Released
/// once `known` covers it, or when no later position can come (see
/// [`Client::holds_fates`]).
struct HeldFate {
    /// Where the commit landed at the authority.
    at: u64,
    session: usize,
    fate: SyncMessage,
    touched: Vec<(String, RowUuid, Vec<u8>)>,
    committed: Vec<(String, RowUuid, Vec<u8>, Rank)>,
    echoes: Vec<Echo>,
}

/// A relay's asks for its upstream's position while it holds sessions'
/// fates (see [`Db::ask_position_for_held_fates`]). Times are the store's
/// clock (Unix ms: its configured or test clock, as commit stamps read).
struct PositionProbe {
    /// When this relay began asking for the fates it now holds.
    since: u64,
    /// Whether it said, once, that it held them past
    /// [`POSITION_PROBE_SLOW_AFTER_MS`].
    logged: bool,
    /// The ask in flight: its link ([`Client::connection`]), read and
    /// table.
    asking: Option<(u64, u64, String)>,
    /// The link it asked on, and the tables that link refused to read:
    /// another is asked, and none once each was refused.
    refused: (u64, BTreeSet<String>),
    /// The wait before asking again once an ask is answered with fates
    /// still held.
    wait: u64,
    /// When to ask next (`None`: not before something changes).
    next: Option<u64>,
}

/// The first wait (ms) before a relay asks again for its upstream's
/// position, doubling to [`POSITION_PROBE_LAST_MS`] while its fates stay
/// held, and to [`POSITION_PROBE_SLOW_MS`] once they have been held for
/// [`POSITION_PROBE_SLOW_AFTER_MS`].
const POSITION_PROBE_FIRST_MS: u64 = 100;
const POSITION_PROBE_LAST_MS: u64 = 5_000;
const POSITION_PROBE_SLOW_AFTER_MS: u64 = 60_000;
const POSITION_PROBE_SLOW_MS: u64 = 60_000;

/// What ships with a held fate, gathered before the fate is made.
#[derive(Default)]
struct HeldShipping {
    touched: Vec<(String, RowUuid, Vec<u8>)>,
    committed: Vec<(String, RowUuid, Vec<u8>, Rank)>,
    echoes: Vec<Echo>,
}

/// The relations among `arrays` that a row needs to be admitted, nested
/// ones too, reduced to what admits it: no columns, no partial reads.
fn required_arrays(arrays: &[crate::query::ArraySubquery]) -> Vec<crate::query::ArraySubquery> {
    use crate::query::ArraySubqueryRequirement;
    arrays
        .iter()
        .filter(|array| array.requirement != ArraySubqueryRequirement::Optional)
        .map(|array| {
            let mut array = array.clone();
            array.select = Some(Vec::new());
            array.partial.clear();
            array.nested_arrays = required_arrays(&array.nested_arrays);
            array
        })
        .collect()
}

/// Whether `query` admits a root row by reading other rows: a required
/// include or relation, a join, a reachability, inheritance or policy atom,
/// or a relation facade. An optional include or relation only shapes the
/// output, and a window is judged by `evict_unanswered` pass by pass.
///
/// A one-shot answer to such a read does not judge the replica's cached
/// rows: it leaves a root row out when the rows that admit it no longer
/// match, though the root row itself is unchanged and readable, and it
/// does not ship the rows that failed to match, so the replica cannot tell
/// that apart from the root row leaving (jazz#6456). A live read's listing
/// still judges them: the replica keeps only the rows some live read holds,
/// and the server keeps those current.
fn admits_by_other_rows(query: &Query) -> bool {
    use crate::query::ArraySubqueryRequirement;
    !query.joins.is_empty()
        || !query.reachable.is_empty()
        || !query.inherits.is_empty()
        || !query.policy_branches.is_empty()
        || query.relation.is_some()
        || query.includes.iter().any(|include| include.require)
        || query
            .array_subqueries
            .iter()
            .any(|array| array.requirement != ArraySubqueryRequirement::Optional)
}

/// A one-shot read of `query` that admits its rows by other rows reports
/// only the rows its answer, complete through `through`, lists
/// (INV-SYNC-48): a row the replica admits by a stale copy of another row
/// (a project closed upstream that it still holds open) is not the
/// server's result, though it is not evicted ([`admits_by_other_rows`]).
/// This store's pending versions, and versions past the answer, are not
/// the answer's to judge.
///
/// A windowed read's `rows` are its result without the window
/// ([`listed_read`]): the listed rows are the server's window (with the
/// rows before its offset, [`remote_query`]), which this store holds once
/// the answer arrived, so they are windowed here in the read's order with
/// this store's own versions (jazz#6460).
pub(crate) fn listed_only(
    query: &Query,
    rows: &mut Vec<CurrentRow>,
    through: u64,
    listed: &[[u8; 16]],
) {
    if !admits_by_other_rows(query) {
        return;
    }
    let listed: HashSet<[u8; 16]> = listed.iter().copied().collect();
    rows.retain(|row| {
        let at = row.seq();
        !at.accepted() || at.seq > through || listed.contains(row.id.0.as_bytes())
    });
    // The answer lists what the server read ([`remote_query`]): past an
    // offset, the whole prefix, which the replica windows itself.
    rows.drain(..query.offset.min(rows.len()));
    if let Some(limit) = query.limit {
        rows.truncate(limit);
    }
}

/// The query a read of `prepared` runs here when its result is judged by
/// an answer's listing ([`listed_only`]): without its window, if it has
/// one, since the listing is the window.
pub(crate) fn listed_read(prepared: &PreparedQuery) -> std::borrow::Cow<'_, PreparedQuery> {
    let query = prepared.query();
    if admits_by_other_rows(query) && (query.limit.is_some() || query.offset > 0) {
        std::borrow::Cow::Owned(prepared.unwindowed())
    } else {
        std::borrow::Cow::Borrowed(prepared)
    }
}

/// A relayed read's upstream answer: its query, binding, whether it read
/// deleted rows, its read view, the rows it listed and the seq it is
/// complete through.
type RelayedAnswer = (
    Query,
    BTreeMap<String, Value>,
    bool,
    ReadViewSourceSpec,
    Vec<[u8; 16]>,
    u64,
);

/// A session's one-shot `Read` a relay asked its upstream for.
struct RelayedFetch {
    /// The relay's own fetch id upstream.
    upstream: u64,
    /// What it asked its upstream: asked again on a new connection, since
    /// an answer the last one owed is lost with it.
    ask: SyncMessage,
    /// A Remote read with no wait: served only once the upstream answered.
    strict: bool,
    /// Otherwise it is served from this store once the upstream can no
    /// longer answer, or its wait runs out (`None`: never).
    until: Option<Instant>,
    session: usize,
    /// The session's `Read`, served locally once the upstream answered.
    message: SyncMessage,
}

fn remote_key(
    query: &Query,
    binding: &BTreeMap<String, Value>,
    include_deleted: bool,
    view: &ReadViewSourceSpec,
    reach: RemoteReach,
) -> String {
    format!("{query:?}{binding:?}{include_deleted}{view:?}{reach:?}")
}

/// What a replica asks its upstream to keep current for a live read of
/// `query` in `source`: the query, its deletion flag and its view. A
/// branch view is maintained upstream as it is, over a frozen base too, so
/// the upstream also ships the head images that mask base rows this
/// replica holds (ch. 8 §8.4). A snapshot read takes the current rows and
/// applies the cut itself.
pub(crate) fn upstream_read<'q>(
    query: &'q Query,
    include_deleted: bool,
    source: &ReadViewSourceSpec,
) -> (std::borrow::Cow<'q, Query>, bool, ReadViewSourceSpec) {
    let query = remote_query(query);
    match source {
        ReadViewSourceSpec::Snapshot { .. } => {
            (query, include_deleted, ReadViewSourceSpec::Current)
        }
        view => (query, include_deleted, view.clone()),
    }
}

/// How far a read reaches past a relay: its tier, and how long the relay
/// waits for its upstream (see `SyncMessage::Read`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RemoteReach {
    pub(crate) tier: ReadTier,
    pub(crate) wait: Option<u64>,
}

impl RemoteReach {
    /// What the authority lists, once it answers.
    pub(crate) const REMOTE: RemoteReach = RemoteReach {
        tier: ReadTier::Remote,
        wait: None,
    };

    /// What the authority lists while it can answer, else the relay's
    /// view: a serializable transaction's snapshot read, which pins
    /// offline at the cut the replica knows.
    pub(crate) const BEST_EFFORT: RemoteReach = RemoteReach {
        tier: ReadTier::Remote,
        wait: Some(u64::MAX),
    };
}

/// When a wait of `ms` from now runs out; `None` if never.
fn wait_until(ms: u64) -> Option<Instant> {
    Instant::now().checked_add(std::time::Duration::from_millis(ms))
}

/// How far a client's read reaches past its store, or `None` when its
/// store answers alone: a `LocalOnly` or frozen read. A non-durable
/// foreground's store starts empty, so its local view is its relay's: it
/// asks at every tier, a frozen read too (a reopened tab's capture names
/// commits only its relay settled), and tells the relay its tier and first
/// load's wait. To an authority a read is always remote.
pub(crate) fn remote_reach(
    opts: &ReadOpts,
    non_durable: bool,
    frozen: bool,
) -> Option<RemoteReach> {
    if non_durable {
        return Some(RemoteReach {
            tier: opts.tier,
            wait: crate::db::first_load_wait(opts.tier, &opts.first_load),
        });
    }
    (opts.tier != ReadTier::LocalOnly && !frozen).then_some(RemoteReach::REMOTE)
}

/// How long a remote read's first answer waits for the server: `Some(None)`
/// until it answers, `Some(Some(t))` until `t`, `None` not at all. A
/// `Remote` read and a non-durable foreground's always wait; a first load
/// waits for its timeout while the link `may_wait`.
pub(crate) fn remote_deadline(
    opts: &ReadOpts,
    non_durable: bool,
    may_wait: bool,
) -> Option<Option<Instant>> {
    match (opts.tier, &opts.first_load) {
        (ReadTier::Remote, _) => Some(None),
        _ if non_durable => Some(None),
        (_, FirstLoad::WaitForRemote { timeout_ms }) if *timeout_ms > 0 && may_wait => Some(Some(
            Instant::now() + std::time::Duration::from_millis(*timeout_ms),
        )),
        _ => None,
    }
}

/// Whether a read may wait for the server: a live link needs the own
/// upstream connected; an attempt holds reads only for its window.
pub(crate) fn may_wait(link: Link) -> bool {
    match link.hint {
        RemoteLinkHint::Live => !link.detached,
        RemoteLinkHint::Attempting => {
            link.since.elapsed() < crate::options::REMOTE_LINK_ATTEMPT_WINDOW
        }
        RemoteLinkHint::Failed | RemoteLinkHint::NoServer => false,
    }
}

/// When a gated opening is released.
pub(crate) struct Gate {
    /// The read it waits for: released once the current connection
    /// answers it.
    pub(crate) signal: Rc<ReadSignal>,
    pub(crate) hint: Rc<StdCell<Link>>,
    /// Held on a live link: leaving it (even for a new attempt) releases.
    pub(crate) live: bool,
    /// `None`: wait for the server however long (the Remote tier).
    pub(crate) deadline: Option<Instant>,
    /// A non-durable foreground's local read: its relay answers from its
    /// store whatever the relay's own path to the server, so it waits
    /// while the link to the relay is attached. A first load it holds
    /// for its upstream it serves from its store once that upstream
    /// cannot answer (see [`Db::serve_due_first_loads`]).
    pub(crate) relay_view: bool,
    pub(crate) wakes: Rc<Wakes>,
}

impl Gate {
    /// Whether the read may keep waiting: its deadline has not passed and
    /// the link may still answer.
    pub(crate) fn may_still_wait(&self) -> bool {
        if self.relay_view {
            return !self.hint.get().detached;
        }
        self.deadline
            .is_none_or(|deadline| Instant::now() < deadline)
            && may_wait(self.hint.get())
    }

    pub(crate) fn open(&self) -> bool {
        if self.signal.answered() {
            return true;
        }
        let link = self.hint.get();
        if self.relay_view {
            return link.detached;
        }
        match self.deadline {
            None => false,
            Some(deadline) => {
                let open = Instant::now() >= deadline
                    || !may_wait(link)
                    || (self.live && link.hint != RemoteLinkHint::Live);
                if !open {
                    self.wakes.wake_at(deadline);
                    self.wakes.note_link(link);
                }
                open
            }
        }
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// [`Db::may_keep_waiting`].
    pub(crate) fn may_keep_waiting(&self, deadline: Option<Instant>) -> bool {
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return false;
        }
        let Some(client) = self.client() else {
            return false;
        };
        let link = client.hint.get();
        let answerable = if self.non_durable.get() {
            client.port.connected()
        } else {
            may_wait(link)
        };
        if !answerable {
            return false;
        }
        if let Some(deadline) = deadline {
            self.wakes.wake_at(deadline);
        }
        self.wakes.note_link(link);
        true
    }
}

type WakeHook = Box<dyn Fn(Option<Instant>)>;

/// The earliest deadline requested from the host. Each pending check
/// reports its deadline again when serviced, including after an early tick.
#[derive(Default)]
pub(crate) struct Wakes {
    armed: StdCell<Option<Instant>>,
    hook: RefCell<Option<WakeHook>>,
}

impl Wakes {
    pub(crate) fn wake_now(&self) {
        if let Some(hook) = self.hook.borrow().as_ref() {
            hook(None);
        }
    }

    pub(crate) fn wake_at(&self, at: Instant) {
        let now = Instant::now();
        if at <= now {
            self.wake_now();
            return;
        }
        if self
            .armed
            .get()
            .is_some_and(|armed| armed > now && armed <= at)
        {
            return;
        }
        self.armed.set(Some(at));
        if let Some(hook) = self.hook.borrow().as_ref() {
            hook(Some(at));
        }
    }

    pub(crate) fn note_link(&self, link: Link) {
        if link.hint == RemoteLinkHint::Attempting {
            self.wake_at(link.since + crate::options::REMOTE_LINK_ATTEMPT_WINDOW);
        }
    }

    pub(crate) fn host_ticked(&self) {
        self.armed.set(None);
    }
}

/// How a subscription's deltas report `settled`.
#[derive(Clone)]
pub(crate) enum SettledBy {
    /// By this store: `true` when it is the global authority.
    Always(bool),
    Never,
    /// By the upstream's last answer, and whether that answer is the
    /// global authority's: an outage leaves it standing (a client tells
    /// a current result by it and its link being up).
    Remote(Rc<ReadSignal>),
    /// By the current connection's answer: a relay's session read, which
    /// the relay settles only as far as its upstream does now.
    Link(Rc<ReadSignal>),
}

impl SettledBy {
    pub(crate) fn get(&self) -> bool {
        match self {
            SettledBy::Always(_) => true,
            SettledBy::Never => false,
            SettledBy::Remote(signal) => signal.confirmed(),
            SettledBy::Link(signal) => signal.answered(),
        }
    }

    /// The durability a settled result has.
    pub(crate) fn tier(&self) -> DurabilityTier {
        let global = match self {
            SettledBy::Always(authority) => *authority,
            SettledBy::Never => false,
            SettledBy::Remote(signal) => signal.confirmed_globally(),
            SettledBy::Link(signal) => signal.answered_globally(),
        };
        if global {
            DurabilityTier::Global
        } else {
            DurabilityTier::Local
        }
    }
}

// ---- server state ---------------------------------------------------------

/// An upstream subscription's identity: query, binding, include_deleted.
type RemoteRead = (Query, BTreeMap<String, Value>, bool, ReadViewSourceSpec);

/// A host preserving a live socket can observe its accepted query registrations.
pub type RegistrationObserver = Rc<dyn Fn(&SyncMessage)>;

pub(super) struct SessionPort {
    transport: RefCell<Box<dyn Transport>>,
    deferred: Rc<RefCell<Vec<WirePull>>>,
    failed: Rc<RefCell<Vec<WirePull>>>,
}

pub(crate) struct Session {
    registrations: Option<RegistrationObserver>,
    restoring: bool,
    identity: AuthorSubject,
    /// This connection's own claims. Two sessions of one identity may hold
    /// different claims (two tokens), so its reads and writes evaluate
    /// policies with these, not the identity's latest.
    claims: Option<BTreeMap<String, Value>>,
    /// Per client subscription: its queue, its group, whether it is
    /// windowed, and whether its opening's row ids were sent.
    subs: BTreeMap<u64, (fanout::Queue, Weak<fanout::GroupSlot>, bool, bool)>,
    outbox: Vec<SyncMessage>,
    /// Images to send this tick: (table, id, branch key).
    touched: BTreeSet<(String, RowUuid, Vec<u8>)>,
    /// Refused targets refresh only when currently readable. A refusal
    /// does not create a read owner or imply an access-loss event.
    refused: BTreeSet<(String, RowUuid, Vec<u8>)>,
    /// On a relay, rows a one-shot answer shipped at one of this store's
    /// unsettled versions (by its position), which no watch keeps
    /// current: each ships again once uploads settle and that version is no
    /// longer the row's, since a refused write leaves the replica holding a
    /// version no later answer replaces (SPEC 8 §8.5).
    unsettled: BTreeMap<(String, RowUuid, Vec<u8>), Pos>,
    /// Versions evicted as unreadable while the session still watches
    /// their id (it holds another branch's version of the row): a write
    /// that leaves one unreadable ships nothing more, so the replica learns
    /// once that it may not read it, not each time it is edited.
    unreadable: HashSet<(String, RowUuid, Vec<u8>)>,
    /// The versions this tick's accepted commits from the client wrote:
    /// (table, id, branch key, position). Each ships even when a later
    /// version supersedes it, so the replica holds every state its own
    /// commits produced (a snapshot naming one reads it there).
    committed: Vec<(String, RowUuid, Vec<u8>, Rank)>,
    /// This tick's accepted commits' rows their writer holds as they left
    /// them: the image of each is not shipped while it is the row's current
    /// version.
    echoes: Vec<Echo>,
    /// Rows the replica asked for whole this tick: they ship even where an
    /// echo would name them as written, since the replica could not install
    /// its own image of them.
    asked_whole: HashSet<RowKey>,
    /// Supporting rows each subscription needs besides its own result.
    support: BTreeMap<u64, Rc<Vec<Support>>>,
    /// The replica's coherence watches: `(table, column, value)` for every
    /// row shipped (`id`), include target and array correlation, each held
    /// by the subscriptions that cover it. A commit that writes a matching
    /// row ships its image (or an eviction).
    watch: Watches,
    /// The newest version of each row with chunked cells the replica was
    /// shipped this session, by (table, id, branch key): later versions'
    /// chunked cells go as deltas over it (SPEC 19.8). The replica keeps a
    /// row it was shipped after the subscriptions that covered it end, so
    /// only an eviction drops it.
    shipped: HashMap<(String, [u8; 16], Vec<u8>), Pos>,
    /// Resumed subscriptions whose opening is still to send.
    resume: BTreeMap<u64, Resume>,
    /// Supporting rows live subscriptions cover, per table, with whether
    /// the client could read each when last checked. A commit to a table
    /// their read policy depends on re-checks them: lost access ships an
    /// eviction, regained access ships the image.
    held: Kept,
    /// False once the client disconnected or its transport failed; the
    /// slot holds nothing and is reused by the next subscriber.
    open: bool,
    /// Which acceptance of this slot the session is ([`SubscriberId`]).
    generation: u64,
    /// Pushed chunk bytes admitted in the current staging-policy window,
    /// and when it started (the ingress rate limit).
    ingress: (Instant, usize),
    /// The session's `PushChunks` stored here and not yet acknowledged,
    /// oldest first: each with its nodes a relay's upstream has yet to
    /// store (none here at the authority). `ChunksStored` acknowledges
    /// them in order, end to end: a relay's session sees its upload's
    /// progress to the server, not to the relay.
    pushes: VecDeque<HashSet<[u8; 32]>>,
    /// Of the session's `PushChunks` on this link, how many were
    /// acknowledged.
    pushes_acked: u64,
    /// Inbound messages held back by the rate limit, or reads waiting for
    /// large-value chunks from this relay's upstream, in order.
    backlog: VecDeque<SyncMessage>,
    /// The tables each read in `backlog` depends on (`None`: unknown), so a
    /// read held across ticks is not compiled again on each; valid while
    /// the schema (and its policies) it was worked out under is current.
    backlog_reads: (Option<Rc<Schema>>, HashMap<u64, Option<BTreeSet<String>>>),
    /// The schema version the client declared (`None`: the current one).
    version: Option<crate::ids::SchemaVersionId>,
    /// The published bundle the backend that admitted this session pinned
    /// it to: its policies govern the session, and its write schema is the
    /// session's when it declares none.
    bundle: Option<crate::catalogue::BundleId>,
    /// Fetches whose upstream answer arrived, or that this relay already
    /// asked its upstream to refresh: served from this store.
    fetched_upstream: BTreeSet<u64>,
    /// Of those, the ones that admit their rows by other rows: the rows
    /// their upstream's answer listed, and the seq it is complete through.
    /// The session is served only those ([`listed_only`]).
    fetched_listed: HashMap<u64, (u64, Vec<[u8; 16]>)>,
    /// A relay's pulls of nodes it is still fetching from its upstream:
    /// answered from its store once they arrive (or are unavailable).
    parked_pulls: Vec<WirePull>,
    /// Written rows (stored table, row, branch key) whose branch masks
    /// could not be judged for this session: the base row's large values
    /// had not arrived. Judged again on each tick until they can be, so
    /// a missing chunk defers that row's masking alone.
    deferred_masks: BTreeSet<(String, RowUuid, Vec<u8>)>,
    /// Pulls the chunk store failed to answer (a token, a permission, the
    /// network): asked again when the store is next asked
    /// ([`Store::retry_store_failed_pulls`]: by the batch after one whose
    /// fetches failed, or, on a store that always answers at once, after
    /// a wait, [`StoreRetry`]), so a short outage does not
    /// leave the reader without them, and meanwhile they hold nothing up.
    store_failed_pulls: Rc<RefCell<Vec<WirePull>>>,
    /// Pulls past an answer's byte budget: answered once the session's
    /// outbox has drained (SPEC 19.8).
    deferred_pulls: Rc<RefCell<Vec<WirePull>>>,
    /// The client was told its declared version is not admitted.
    told_unadmitted: bool,
    /// The versions the client keeps names for, with their digests
    /// (`None` until its `Join`), and whether it is owed a `Catalogue`.
    known_catalogue: Option<HashMap<[u8; 16], [u8; 16]>>,
    catalogue_owed: bool,
    /// The client's `Join` is not answered yet: its catalogue and
    /// admission go out together as a `Welcome`.
    welcome_owed: bool,
    /// The namespace and confirmations the client was last sent.
    told: Option<(Option<[u8; 16]>, Vec<([u8; 16], [u8; 16])>)>,
    /// On a relay, the upstream subscription each of the client's
    /// subscriptions holds (query, binding, include_deleted): its results
    /// settle once the upstream answers, never from the relay's store.
    relayed: BTreeMap<u64, RemoteRead>,
    /// That version's schema, governed by the current schema's policies,
    /// as built for the current schema it holds.
    schema: Option<(Rc<Schema>, Rc<Schema>)>,
    /// On a relay, LocalFirst subscriptions waiting for the upstream's
    /// first answer for at most their first-load wait.
    first_load: BTreeMap<u64, FirstLoadWait>,
    /// The last [`SyncMessage::ConnectionSettled`] position it was sent.
    connection_settled: Option<u64>,
    /// On a relay, rows shipped with an encrypted text cell of unknown
    /// origin (no annotation from upstream here): each was asked for whole
    /// upstream and ships again once it arrives with its annotations (SPEC
    /// 8 §8.13).
    merge_awaited: BTreeSet<(String, RowUuid, Vec<u8>)>,
    /// Merge rows R19 refused on their own key while one of the session's
    /// branch views waited for large-value chunks: checked again for
    /// admission through the head once none does.
    merge_rechecks: BTreeSet<(String, RowUuid, Vec<u8>)>,
    /// On a relay, `FetchMergeInputs` requests this store could not answer
    /// whole yet: asked upstream, answered from the store once complete.
    merge_fetches: Vec<(MergeFetch, Instant)>,
    /// On a relay, how far each relayed subscription was told it is
    /// settled: as far as its upstream read's own settle, which may pass
    /// what the relay knows of the connection.
    settles: BTreeMap<u64, RelayedSettle>,
    /// The [`Db::encryption_stage_version`] of the encryption stage the
    /// client was last sent.
    stage_told: Option<u64>,
}

/// A relayed subscription's settle, forwarded from its upstream read.
struct RelayedSettle {
    /// The upstream live read's key.
    key: String,
    /// The position the session was last told, once the result settled.
    sent: Option<u64>,
    global: bool,
    /// A Remote read: refused to the session when its upstream read is
    /// (see [`Store::relayed_refusals`]).
    remote: bool,
    /// The session was told its upstream read's refusal: once per
    /// refusal, so a later link that refuses again tells it again.
    refused: bool,
}

/// A relayed LocalFirst subscription's first-load wait: once `until`
/// passes unanswered, its result is this store's (see
/// [`Db::serve_due_first_loads`]).
struct FirstLoadWait {
    until: Instant,
    prepared: PreparedQuery,
    /// The read's view and deletion flag, served without the settled-only
    /// narrowing once the wait runs out.
    read: ReadSpec,
}

impl Session {
    fn new(identity: AuthorSubject) -> Self {
        Self {
            identity,
            claims: None,
            registrations: None,
            restoring: false,
            subs: BTreeMap::new(),
            outbox: Vec::new(),
            touched: BTreeSet::new(),
            refused: BTreeSet::new(),
            unsettled: BTreeMap::new(),
            unreadable: HashSet::new(),
            committed: Vec::new(),
            echoes: Vec::new(),
            asked_whole: HashSet::new(),
            support: BTreeMap::new(),
            watch: Watches::default(),
            shipped: HashMap::new(),
            resume: BTreeMap::new(),
            held: Kept::default(),
            open: true,
            generation: 0,
            ingress: (Instant::now(), 0),
            pushes: VecDeque::new(),
            pushes_acked: 0,
            backlog: VecDeque::new(),
            backlog_reads: (None, HashMap::new()),
            version: None,
            bundle: None,
            fetched_upstream: BTreeSet::new(),
            fetched_listed: HashMap::new(),
            parked_pulls: Vec::new(),
            deferred_masks: BTreeSet::new(),
            store_failed_pulls: Rc::default(),
            deferred_pulls: Rc::default(),
            told_unadmitted: false,
            known_catalogue: None,
            catalogue_owed: false,
            welcome_owed: false,
            told: None,
            schema: None,
            relayed: BTreeMap::new(),
            first_load: BTreeMap::new(),
            connection_settled: None,
            settles: BTreeMap::new(),
            merge_awaited: BTreeSet::new(),
            merge_rechecks: BTreeSet::new(),
            merge_fetches: Vec::new(),
            stage_told: None,
        }
    }

    /// Release everything the session holds (its shared results are swept
    /// once no other member reads them) and return the upstream
    /// subscriptions it relayed, for the caller to release.
    #[must_use]
    fn close(&mut self, dropped: &std::cell::Cell<usize>) -> Vec<RemoteRead> {
        dropped.set(dropped.get() + self.subs.len());
        let relayed = std::mem::take(&mut self.relayed);
        *self = Session {
            open: false,
            ..Session::new(self.identity)
        };
        relayed.into_values().collect()
    }

    /// Nothing to send this tick: no queued result events, no rows its
    /// commits touched, no replies waiting.
    /// A version was admitted: a client that declared its holdings is
    /// told of it.
    pub(super) fn owe_catalogue(&mut self) {
        if self.known_catalogue.is_some() {
            self.catalogue_owed = true;
        }
    }

    fn idle(&self) -> bool {
        self.touched.is_empty()
            && self.merge_awaited.is_empty()
            && self.merge_rechecks.is_empty()
            && self.merge_fetches.is_empty()
            && self.refused.is_empty()
            && self.outbox.is_empty()
            && self.resume.is_empty()
            && self
                .subs
                .values()
                .all(|(queue, ..)| queue.borrow().is_empty())
    }
}

/// Per stored table, how many composite support column sets the server's
/// sessions hold, summed over sessions: shared by every session's
/// [`Watches`], so a tick can tell at once whether a written row of a
/// table may match a composite watch at all.
#[derive(Clone, Default)]
pub(crate) struct CompositeTables(Rc<RefCell<HashMap<String, usize>>>);

impl CompositeTables {
    fn add(&self, table: &str) {
        *self.0.borrow_mut().entry(table.to_owned()).or_default() += 1;
    }

    fn remove(&self, table: &str, sets: usize) {
        let mut tables = self.0.borrow_mut();
        if let Some(count) = tables.get_mut(table) {
            *count -= sets.min(*count);
            if *count == 0 {
                tables.remove(table);
            }
        }
    }

    /// Whether any session holds a composite watch on `table`.
    fn any(&self, table: &str) -> bool {
        self.0.borrow().contains_key(table)
    }
}

/// A session's coherence watches, each held by the subscriptions that
/// rely on it (or by the fetch being served, for its duration): a key stays
/// watched while one holds it, so an ended subscription leaves nothing
/// watched that no other one covers.
#[derive(Default)]
struct Watches {
    replace_openings: bool,
    holders: HashMap<u64, u32>,
    by_owner: HashMap<u64, HashSet<u64>>,
    /// The row each row watch names (stored table and id): what a
    /// subscription holds, as the replica is told it (see
    /// [`SyncMessage::Holds`]). Table names are shared.
    names: HashMap<u64, RowName>,
    tables: HashSet<Rc<str>>,
    /// Subscriptions whose opening went out: only they are told what
    /// they hold, all of it with the opening, then each change.
    opened: HashSet<u64>,
    /// Opened since last told: owed all they hold.
    opening: HashSet<u64>,
    /// Each told subscription's row watches held (true) or released
    /// (false) since it was last told, as they happen.
    changes: HashMap<u64, HashMap<u64, (bool, RowName)>>,
    /// The stored table and column set each held composite watch names
    /// (see [`composite`]).
    composites: HashMap<u64, (String, Vec<String>)>,
    /// Per stored table, the column sets of the held composite watches,
    /// each with how many it names: a written row of the table is matched
    /// against each set (see [`composite_keys`]). A set goes with the last
    /// watch naming it, so a write pays only for the keys still followed.
    composite_sets: HashMap<String, HashMap<Vec<String>, u32>>,
    /// The server-wide count of composite column sets by table, which
    /// these sets are counted in; `None` for a placeholder.
    composite_tables: Option<CompositeTables>,
}

impl Drop for Watches {
    /// An ended session's composite sets leave the server-wide count.
    fn drop(&mut self) {
        if let Some(tables) = &self.composite_tables {
            for (table, sets) in &self.composite_sets {
                tables.remove(table, sets.len());
            }
        }
    }
}

/// A row by stored table and id.
type RowName = (Rc<str>, [u8; 16]);

impl Watches {
    /// The watch on row `id` of stored table `table`, named so a
    /// subscription's rows can be told to the replica.
    fn row(&mut self, table: &str, id: [u8; 16]) -> u64 {
        let key = id_watch(table, id);
        if !self.names.contains_key(&key) {
            let table = match self.tables.get(table) {
                Some(shared) => shared.clone(),
                None => {
                    let shared: Rc<str> = Rc::from(table);
                    self.tables.insert(shared.clone());
                    shared
                }
            };
            self.names.insert(key, (table, id));
        }
        key
    }

    /// Subscription `owner`'s opening went out: what it holds is told
    /// with the next `Holds`, never before (an unsettled delta may hold
    /// rows ahead of it, and the replica takes a read's first `Holds` on
    /// a connection for all it holds).
    fn opened(&mut self, owner: u64) {
        if self.opened.insert(owner) {
            self.opening.insert(owner);
            self.changes.remove(&owner);
        }
    }

    /// Record that `owner` holds (or no longer holds) row watch `key`.
    fn note(&mut self, owner: u64, key: u64, held: bool) {
        if !self.opened.contains(&owner) || self.opening.contains(&owner) {
            return;
        }
        if let Some(name) = self.names.get(&key) {
            self.changes
                .entry(owner)
                .or_default()
                .insert(key, (held, name.clone()));
        }
    }

    /// For each opened subscription whose held rows changed since it was
    /// last told: all it holds, with its opening, else what it holds now
    /// and what it holds no more.
    fn take_holds(&mut self) -> Vec<SyncMessage> {
        let wire = |name: &RowName| (name.0.to_string(), name.1);
        let mut out = Vec::new();
        let mut opening: Vec<u64> = self.opening.drain().collect();
        opening.sort_unstable();
        for owner in opening {
            let mut added: Vec<(String, [u8; 16])> = self
                .by_owner
                .get(&owner)
                .into_iter()
                .flatten()
                .filter_map(|key| self.names.get(key).map(wire))
                .collect();
            added.sort_unstable();
            out.push(if self.replace_openings {
                SyncMessage::ReplaceHolds {
                    id: owner,
                    rows: added,
                }
            } else {
                SyncMessage::Holds {
                    id: owner,
                    added,
                    removed: Vec::new(),
                }
            });
        }
        let mut changed: Vec<(u64, HashMap<u64, (bool, RowName)>)> = self.changes.drain().collect();
        changed.sort_unstable_by_key(|(owner, _)| *owner);
        for (owner, keys) in changed {
            let (mut added, mut removed) = (Vec::new(), Vec::new());
            for (held, name) in keys.values() {
                if *held {
                    added.push(wire(name));
                } else {
                    removed.push(wire(name));
                }
            }
            added.sort_unstable();
            removed.sort_unstable();
            out.push(SyncMessage::Holds {
                id: owner,
                added,
                removed,
            });
        }
        out
    }

    /// `key` is held no more: its row name goes too, and a composite
    /// watch's column set once no held watch names it.
    fn unwatched(&mut self, key: u64) {
        self.names.remove(&key);
        if let Some((table, set)) = self.composites.remove(&key)
            && let Some(sets) = self.composite_sets.get_mut(&table)
        {
            if let Some(count) = sets.get_mut(&set) {
                *count -= 1;
                if *count == 0 {
                    sets.remove(&set);
                    if let Some(tables) = &self.composite_tables {
                        tables.remove(&table, 1);
                    }
                }
            }
            if sets.is_empty() {
                self.composite_sets.remove(&table);
            }
        }
    }

    /// The column sets of the composite watches held on stored `table`.
    fn composite_sets(&self, table: &str) -> impl Iterator<Item = &Vec<String>> {
        self.composite_sets
            .get(table)
            .into_iter()
            .flat_map(|sets| sets.keys())
    }

    fn contains(&self, key: &u64) -> bool {
        self.holders.contains_key(key)
    }

    /// Whether an owner other than `owner` holds `key`.
    fn held_by_other(&self, owner: u64, key: u64) -> bool {
        let mine = self
            .by_owner
            .get(&owner)
            .is_some_and(|keys| keys.contains(&key));
        self.holders.get(&key).copied().unwrap_or(0) > u32::from(mine)
    }

    /// [`Watches::hold`] for a composite watch over `set`, the columns of
    /// stored `table` it names in name order: while it is held, a written
    /// row of `table` is matched against `set` too.
    fn hold_composite(
        &mut self,
        owner: u64,
        key: u64,
        table: &str,
        set: Vec<String>,
    ) -> (bool, bool) {
        if !self.composites.contains_key(&key) {
            let count = self
                .composite_sets
                .entry(table.to_owned())
                .or_default()
                .entry(set.clone())
                .or_default();
            if *count == 0
                && let Some(tables) = &self.composite_tables
            {
                tables.add(table);
            }
            *count += 1;
            self.composites.insert(key, (table.to_owned(), set));
        }
        self.hold(owner, key)
    }

    /// Hold `key` for `owner`: (whether the session did not watch it yet,
    /// whether `owner` did not hold it yet).
    fn hold(&mut self, owner: u64, key: u64) -> (bool, bool) {
        let fresh = !self.holders.contains_key(&key);
        let new = self.by_owner.entry(owner).or_default().insert(key);
        if new {
            *self.holders.entry(key).or_default() += 1;
            self.note(owner, key, true);
        }
        (fresh, new)
    }

    /// Hold `key` for every owner that holds one of `matched`.
    fn share(&mut self, matched: &[u64], key: u64) {
        let owners: Vec<u64> = self
            .by_owner
            .iter()
            .filter(|(_, keys)| matched.iter().any(|k| keys.contains(k)))
            .map(|(owner, _)| *owner)
            .collect();
        for owner in owners {
            self.hold(owner, key);
        }
    }

    /// `owner` no longer relies on `key`.
    fn release_key(&mut self, owner: u64, key: u64) {
        if self
            .by_owner
            .get_mut(&owner)
            .is_some_and(|keys| keys.remove(&key))
        {
            self.note(owner, key, false);
            self.drop_hold(key);
        }
    }

    /// Everything `owner` held: it ended, so the replica drops what it
    /// was told along with the read.
    fn release(&mut self, owner: u64) {
        self.opened.remove(&owner);
        self.opening.remove(&owner);
        self.changes.remove(&owner);
        for key in self.by_owner.remove(&owner).unwrap_or_default() {
            self.drop_hold(key);
        }
    }

    /// An evicted row: the replica holds no copy, so nobody watches it.
    fn forget(&mut self, key: u64) {
        if self.holders.remove(&key).is_some() {
            let owners: Vec<u64> = self
                .by_owner
                .iter_mut()
                .filter_map(|(owner, keys)| keys.remove(&key).then_some(*owner))
                .collect();
            for owner in owners {
                self.note(owner, key, false);
            }
        }
        self.unwatched(key);
    }

    fn drop_hold(&mut self, key: u64) {
        if let Some(count) = self.holders.get_mut(&key) {
            *count -= 1;
            if *count == 0 {
                self.holders.remove(&key);
                self.unwatched(key);
            }
        }
    }
}

/// A session's supporting rows, per table, with whether the client could
/// read each when last checked, each held by the subscriptions that ship
/// it (see [`Watches`]).
#[derive(Default)]
struct Kept {
    rows: BTreeMap<String, BTreeMap<(RowUuid, Vec<u8>), (bool, u32)>>,
    by_owner: HashMap<u64, HashSet<RowKey>>,
}

impl Kept {
    /// Keep `row` for `owner`, readable or not as checked now.
    fn keep(&mut self, owner: u64, table: &str, row: RowUuid, key: &[u8], can: bool) {
        let rows = self.rows.entry(table.to_owned()).or_default();
        let entry = rows.entry((row, key.to_vec())).or_insert((can, 0));
        entry.0 = can;
        if self
            .by_owner
            .entry(owner)
            .or_default()
            .insert((table.to_owned(), row, key.to_vec()))
        {
            entry.1 += 1;
        }
    }

    fn release(&mut self, owner: u64) {
        for (table, row, key) in self.by_owner.remove(&owner).unwrap_or_default() {
            let Some(rows) = self.rows.get_mut(&table) else {
                continue;
            };
            if let Some(entry) = rows.get_mut(&(row, key.clone())) {
                entry.1 -= 1;
                if entry.1 == 0 {
                    rows.remove(&(row, key));
                }
            }
            if rows.is_empty() {
                self.rows.remove(&table);
            }
        }
    }

    fn tables(&self) -> impl Iterator<Item = &String> {
        self.rows.keys()
    }

    fn of(&self, table: &str) -> Option<&BTreeMap<(RowUuid, Vec<u8>), (bool, u32)>> {
        self.rows.get(table)
    }

    /// Record a re-check: whether the client's access to `row` changed.
    fn recheck(&mut self, table: &str, row: RowUuid, key: &[u8], can: bool) -> bool {
        match self
            .rows
            .get_mut(table)
            .and_then(|rows| rows.get_mut(&(row, key.to_vec())))
        {
            Some(entry) if entry.0 != can => {
                entry.0 = can;
                true
            }
            _ => false,
        }
    }
}

/// How a resumed subscription's opening ships: the client held its result
/// and supporting rows as of server seq `since`.
#[derive(Clone, Debug)]
struct Resume {
    since: u64,
    /// A table that decides membership (a policy input, a joined or filtered
    /// table) was written after `since`: rows may have entered the result
    /// without changing. `prior` is the result as of `since`; a row not in
    /// it ships, and supporting rows whose access changed ship or evict.
    prior: Option<HashSet<RowUuid>>,
    /// The policies the client's result as of `since` was read under, when
    /// they are another bundle's than the session's now (see [`Then`]):
    /// `prior` was read under them, and so is whether the client could read
    /// a supporting row then.
    then: Option<Rc<Schema>>,
    /// Rows of the read's table with a mark, copy or resolution after
    /// `since`: each counts as changed and ships with its merge rows (SPEC 8
    /// §8.4, §8.11).
    merged: HashSet<RowUuid>,
}

/// The read a result settled under another bundle ran as: the query
/// prepared under that bundle's policies, and the policies. A session
/// re-pinned to a new bundle (a deploy publishes one with every schema
/// version) resumes from what it was shown under the old one.
/// Where a client's result settled: its position, and the read it ran as
/// when that was another bundle's (see [`Then`]).
#[derive(Clone, Copy)]
pub(crate) struct Settled<'a> {
    since: u64,
    then: Option<&'a Then>,
}

pub(crate) struct Then {
    prepared: PreparedQuery,
    policies: Rc<Schema>,
}

/// What a resumed opening may leave out while following supporting rows:
/// versions the client holds since `since`.
#[derive(Clone, Copy)]
struct Floor {
    since: u64,
    /// Membership inputs changed: a held version still ships when the
    /// client could not read it as of `since`.
    diff: bool,
}

/// One owner's walk over supporting rows: what it ships, watches and keeps.
struct Follow<'w> {
    owner: u64,
    identity: Option<AuthorSubject>,
    /// The policies `identity` reads by (its session's).
    policies: Rc<Schema>,
    /// The policies `identity` read by as of a resume's floor, when they
    /// are another bundle's than its session's now ([`Resume::then`]).
    then: Option<Rc<Schema>>,
    out: &'w mut Vec<Image>,
    watch: &'w mut Watches,
    held: &'w mut Kept,
    /// Supporting rows found unreadable on a resume whose membership
    /// inputs changed: the client may hold them, so each ships its
    /// eviction.
    gone: &'w mut Vec<RowKey>,
    /// The deepest support each key was followed with in this traversal, by
    /// whether the visit diffed against a resume floor (see
    /// [`Store::follow_value`]).
    followed: &'w mut HashMap<(NestedKind, u64, bool), usize>,
}

/// The watch on row `id` of stored table `table`.
fn id_watch(table: &str, id: [u8; 16]) -> u64 {
    wk((
        table.to_owned(),
        "id".to_owned(),
        watch_key(&Sql::Blob(id.to_vec())),
    ))
}

/// The `_jazz_meta` key of the authority namespace (see `Store::namespace`).
pub(super) const NAMESPACE_META: &str = "namespace";

/// The `_jazz_meta` key of the encryption stage a replica last received
/// (encoding `encryption-stage-v1`, the postcard bytes of
/// [`crate::protocol::EncryptionStages`]), so a replica opened offline
/// writes under the stage its core last sent (`8_sync_protocol.md`,
/// Encryption stage).
pub(super) const ENCRYPTION_STAGES_META: &str = "encryption_stages.v1";

/// The stored tables `support` reads rows of.
fn support_tables(support: &[Support], out: &mut Vec<String>, seen: &mut HashSet<usize>) {
    for support in support {
        match support {
            Support::Include { target, .. } => out.push(target.clone()),
            Support::Array { table, nested, .. } => {
                out.push(table.clone());
                // Nested support is shared: walk each node once.
                if seen.insert(nested.as_ptr() as usize) {
                    support_tables(nested, out, seen);
                }
            }
            Support::Reach { edges, .. } => out.push(edges.clone()),
        }
    }
}

/// A table a remote query reads besides its own: the client evaluates the
/// query locally, so the server ships these rows too.
#[derive(Debug)]
pub(crate) enum Support {
    /// Forward reference `column` → `target.id`.
    Include { column: String, target: String },
    /// Children `table.inner = parent.outer` (all readable ones; the client
    /// applies the array's own filters and window), and the support of each
    /// child (nested arrays).
    /// A forward array relation (`outer` holds child ids) correlates each
    /// element; a reverse one (`inner` holds parent ids) each child whose
    /// array contains the parent's value.
    /// `nested` is shared between arrays that rest on the same support (see
    /// [`SupportMemo`]). `policy_depth` is the remaining depth when `nested`
    /// is the table's own policy support, so the walk can tell a key was
    /// followed deeper already.
    ///
    /// `composite`, when not empty, is every equality a child meets (a
    /// correlated `EXISTS` on several scalar columns), `inner = outer`
    /// first: the children are then those equal to the parent on all of
    /// them at once, read and watched as one composite key (see
    /// [`composite`]), and the fields above are not followed alone.
    Array {
        table: String,
        inner: String,
        outer: String,
        outer_array: bool,
        inner_array: bool,
        nested: Rc<Vec<Support>>,
        policy_depth: Option<usize>,
        composite: Vec<Also>,
    },
    /// The edges of a gather from the row's `frontier` value: edge rows
    /// whose `member` holds it, then transitively from each edge's
    /// `parent`. The depth bound is the client's to apply.
    Reach {
        frontier: String,
        edges: String,
        member: String,
        parent: String,
    },
}

/// One equality of a composite [`Support::Array`]: the child's `inner`
/// column holds `from`.
#[derive(Debug)]
pub(crate) struct Also {
    inner: String,
    from: AlsoFrom,
}

/// Where the value an [`Also`] part follows comes from.
#[derive(Debug)]
pub(crate) enum AlsoFrom {
    /// The parent's `outer` cell.
    Outer(String),
    /// The reading session's value at this path (see [`session_value`]):
    /// the same for every parent the walk follows.
    Session(Vec<String>),
    /// A fixed value: a table identity a policy compares the column with.
    Fixed(Sql),
}

/// The value of `session.<path>` an [`AlsoFrom::Session`] part follows, as
/// a written row's cell would carry it, for a walk on `identity`'s behalf.
/// `None` (leave the part out, which only widens the support) for a walk
/// without a policy subject, which reads every row, or a session without
/// that value.
fn session_value(path: &[String], identity: Option<AuthorSubject>) -> Option<Sql> {
    let identity = identity?;
    let value = crate::compile::Session::for_author(identity, Default::default()).resolve(path)?;
    crate::values::to_sql(&value).ok().flatten()
}

/// Whether support can follow `consulted.inner = session.<path>` by value:
/// the account (`session.user`) meeting a `uuid` column, or the login
/// (`session.identity.subject` or `.issuer`) a text one. Claims are left
/// out: the policy compares a claim converted to its column's type, which
/// the walk does not repeat, so they only widen the support.
fn followable_by_session(consulted: &crate::values::Table, inner: &str, path: &[String]) -> bool {
    use crate::records::ValueType;
    let wanted = match path {
        [user] if user == "user" => ValueType::Uuid,
        [identity, part] if identity == "identity" && (part == "subject" || part == "issuer") => {
            ValueType::String
        }
        _ => return false,
    };
    column_storage(consulted, inner) == Some((wanted, false))
}

/// A column's type, nullability aside (`id` is a `uuid`), and whether it
/// is an enum column; `None` for an array, a real, or a column outside the
/// stored application columns.
fn column_storage(
    table: &crate::values::Table,
    column: &str,
) -> Option<(crate::records::ValueType, bool)> {
    use crate::records::ValueType;
    if column == "id" {
        return Some((ValueType::Uuid, false));
    }
    if crate::compile::is_array(table, column) {
        return None;
    }
    let column = table.columns.iter().find(|c| c.name == column)?;
    let mut ty = &column.ty;
    while let ValueType::Nullable(inner) = ty {
        ty = inner;
    }
    if matches!(ty, ValueType::F64) {
        return None;
    }
    Some((ty.clone(), column.tags.is_some()))
}

/// Whether support can follow `consulted.inner = table.outer` by value:
/// the two columns store equal values as equal image cells (one type,
/// neither an enum column), or an enum column meets an enum or a text
/// column, which images carry by variant name and the follow lookup binds
/// to the consulted column's tag ([`Store::followed_images`]). Not an
/// array, a real (watch keys compare reals by their bits, so `0.0` would
/// miss `-0.0`), or a column a written row's cells do not name
/// (provenance).
fn followable_by_value(
    table: &crate::values::Table,
    outer: &str,
    consulted: &crate::values::Table,
    inner: &str,
) -> bool {
    use crate::records::ValueType;
    let (Some((outer_ty, outer_enum)), Some((inner_ty, inner_enum))) = (
        column_storage(table, outer),
        column_storage(consulted, inner),
    ) else {
        return false;
    };
    if !outer_enum && !inner_enum {
        return outer_ty == inner_ty;
    }
    let by_name = |ty: &ValueType, is_enum: bool| is_enum || matches!(ty, ValueType::String);
    by_name(&outer_ty, outer_enum) && by_name(&inner_ty, inner_enum)
}

/// The nested policy support built for one [`Support`] tree, by (stored table,
/// remaining depth). Sharing it keeps the tree's size at tables x depth where a
/// policy's arms would otherwise rebuild it arms^depth.
type SupportMemo = HashMap<(String, usize), Rc<Vec<Support>>>;

/// A followed key: table, column, whether the column is an array holding
/// the value, and the value as bound (tag byte and bytes, so values of
/// different SQL types never share a key; a real by its bits, so `0.0`
/// and `-0.0` are two keys, which can only miss).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct FollowKey(String, String, bool, Vec<u8>);

impl FollowKey {
    fn of(table: &str, column: &str, contains: bool, value: &Sql) -> Self {
        let bytes = match value {
            Sql::Null => vec![0],
            Sql::Integer(v) => [&[1u8][..], &v.to_be_bytes()].concat(),
            Sql::Real(v) => [&[2u8][..], &v.to_bits().to_be_bytes()].concat(),
            Sql::Text(v) => [&[3u8][..], v].concat(),
            Sql::Blob(v) => [&[4u8][..], v].concat(),
        };
        Self(table.to_owned(), column.to_owned(), contains, bytes)
    }
}

/// While a server tick fans out to its sessions ([`Db::server_tick`]):
/// the current rows each followed key found ([`Store::followed_images`]),
/// so the next session following the same key does not read them again.
/// A session's own policies are applied to the rows afterwards, so what is
/// kept is the same for every reader.
///
/// Kept rows are the store's rows only while nothing changed them. That
/// is not assumed of the fan-out: the memo records where the connection
/// stood when it kept them ([`FollowAt`]) and, on every use, drops all of
/// it once a row changed on the connection since: an insert, update or
/// delete by anyone (the store's own internal tables included), or a
/// rollback, which changes rows back without counting as a change.
///
/// The store's connection is the only writer of its file in this process
/// (the others are opened read-only), and a second process writing the
/// file is outside the engine's contract everywhere. A change of schema
/// alone moves neither count; the fan-out admits none, and an admission
/// writes catalogue rows.
///
/// The slot stays borrowed across a follow read, so a read that came to
/// follow another key itself would panic on the borrow, not reuse a
/// half-kept memo.
pub(crate) struct FollowMemo {
    at: FollowAt,
    by: HashMap<FollowKey, Rc<Vec<Image>>>,
}

/// Facts of a store's own tables that never change once committed: its
/// namespace, each node's code in `_jazz_nodes`, and which of its lazily
/// created tables exist. Read once and kept, so a request does not read
/// them again: on a Durable Object each read is a statement through the
/// host.
///
/// Learned inside an open transaction, a fact holds only while that
/// transaction is not rolled back: all of them are forgotten as soon as
/// the connection's rollback count ([`crate::values::rollbacks`]) moves.
#[derive(Default)]
pub(crate) struct StoreFacts {
    rollbacks: u64,
    /// The namespace `_jazz_meta` held when last read: `None` until read,
    /// `Some(None)` while there is none. Every read of a store with no
    /// namespace yet asks for it, so its absence is kept too; this
    /// connection's own write ([`Store::persist_namespace`]) replaces it,
    /// and a rollback forgets it.
    namespace: Option<Option<[u8; 16]>>,
    nodes: HashMap<[u8; 16], i64>,
    tables: HashSet<String>,
}

/// Most node codes [`StoreFacts`] keeps; it starts over past this.
const NODE_CODES_MAX: usize = 4096;

impl StoreFacts {
    /// `facts`, forgetting everything if `conn` rolled back since.
    fn current<'a>(
        facts: &'a RefCell<StoreFacts>,
        conn: &Storage<impl SqlConnection + Send>,
    ) -> std::cell::RefMut<'a, StoreFacts> {
        let mut facts = facts.borrow_mut();
        let rollbacks = crate::values::rollbacks(conn);
        if facts.rollbacks != rollbacks {
            *facts = StoreFacts {
                rollbacks,
                ..Default::default()
            };
        }
        facts
    }
}

/// Where a connection stood: its `total_changes()` and how many times it
/// rolled back ([`crate::values::rollbacks`]). While both are as they
/// were, every row is as it was.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FollowAt(u64, u64);

impl FollowAt {
    async fn of<Driver: SqlConnection + Send>(conn: &Storage<Driver>) -> Self {
        // A store that can't say how many rows changed gets a position no
        // other matches, so nothing is reused across it.
        static UNKNOWN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(u64::MAX);
        let changes = conn
            .total_changes()
            .await
            .unwrap_or_else(|_| UNKNOWN.fetch_sub(1, std::sync::atomic::Ordering::Relaxed));
        Self(changes, crate::values::rollbacks(conn))
    }
}

impl FollowMemo {
    /// Keep follow reads until the returned guard drops (the rest of the
    /// tick); `at` is where the connection stands now.
    fn arm(slot: &Rc<RefCell<Option<FollowMemo>>>, at: FollowAt) -> FollowMemoGuard {
        *slot.borrow_mut() = Some(FollowMemo {
            at,
            by: HashMap::new(),
        });
        FollowMemoGuard(slot.clone())
    }

    /// What `key` found, unless a row changed since it was read.
    fn get(&mut self, key: &FollowKey, at: FollowAt) -> Option<Rc<Vec<Image>>> {
        if at != self.at {
            follow_memo_count(|stats| stats.dropped += u64::from(!self.by.is_empty()));
            self.by.clear();
            self.at = at;
        }
        let found = self.by.get(key).cloned();
        follow_memo_count(|stats| {
            if found.is_some() {
                stats.hits += 1;
            } else {
                stats.misses += 1;
            }
        });
        found
    }

    /// Keep what `key` found, read after the [`Self::get`] that missed
    /// it: the memo stands where the connection stood before the read, so
    /// rows that changed during it are dropped by the next use.
    fn put(&mut self, key: FollowKey, images: Rc<Vec<Image>>) {
        self.by.insert(key, images);
    }
}

/// Disarms the [`FollowMemo`] when dropped, on every way out of the tick.
struct FollowMemoGuard(Rc<RefCell<Option<FollowMemo>>>);

impl Drop for FollowMemoGuard {
    fn drop(&mut self) {
        *self.0.borrow_mut() = None;
    }
}

/// Follow-memo uses on this thread (tests only): rows reused, read, and
/// memos dropped because a row changed while they were kept.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(not(any(test, feature = "testing")), allow(dead_code))]
pub struct FollowMemoStats {
    pub hits: u64,
    pub misses: u64,
    pub dropped: u64,
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static FOLLOW_MEMO_STATS: StdCell<FollowMemoStats> = StdCell::new(FollowMemoStats::default());
    static FOLLOW_MEMO_ORACLE: StdCell<bool> = const { StdCell::new(false) };
    static FOLLOW_READ_HOOK: RefCell<Option<FollowReadHook>> = RefCell::new(None);
}

/// Tests only: what [`set_follow_read_hook_for_test`] runs, given the
/// store's connection and the table and column just read.
#[cfg(any(test, feature = "testing"))]
pub type FollowReadHook = Box<dyn FnMut(&Storage, &str, &str)>;

fn follow_memo_count(f: impl FnOnce(&mut FollowMemoStats)) {
    #[cfg(any(test, feature = "testing"))]
    FOLLOW_MEMO_STATS.with(|cell| {
        let mut stats = cell.get();
        f(&mut stats);
        cell.set(stats);
    });
    #[cfg(not(any(test, feature = "testing")))]
    let _ = f;
}

/// Tests only: this thread's follow-memo counts so far.
#[cfg(any(test, feature = "testing"))]
pub fn follow_memo_stats_for_test() -> FollowMemoStats {
    FOLLOW_MEMO_STATS.with(StdCell::get)
}

/// Whether every reused follow read is compared with a fresh one.
fn follow_memo_oracle() -> bool {
    #[cfg(any(test, feature = "testing"))]
    {
        FOLLOW_MEMO_ORACLE.with(StdCell::get)
    }
    #[cfg(not(any(test, feature = "testing")))]
    {
        false
    }
}

/// Tests only: compare every reused follow read with a fresh one, on this
/// thread, and panic where they differ.
#[cfg(any(test, feature = "testing"))]
pub fn set_follow_memo_oracle_for_test(on: bool) {
    FOLLOW_MEMO_ORACLE.with(|cell| cell.set(on));
}

/// Tests only: run `hook` on the store's connection right after each
/// follow read a tick keeps (standing in for a write or a rollback a
/// later change might make inside the fan-out).
#[cfg(any(test, feature = "testing"))]
pub fn set_follow_read_hook_for_test(hook: Option<FollowReadHook>) {
    FOLLOW_READ_HOOK.with(|cell| *cell.borrow_mut() = hook);
}

#[cfg(any(test, feature = "testing"))]
fn follow_read_hook<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    table: &str,
    column: &str,
) {
    FOLLOW_READ_HOOK.with(|cell| {
        if let Some(hook) = cell.borrow_mut().as_mut() {
            hook(
                (conn as &dyn std::any::Any)
                    .downcast_ref()
                    .expect("follow-read test connection"),
                table,
                column,
            );
        }
    });
}

/// Which walks of a key [`Store::follow_value`] counts as the same: a table's
/// policy support at any depth (what a key's rows reach at a depth, they reach
/// at any deeper one), any other nested support by its node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum NestedKind {
    Policy,
    Node(usize),
}

/// A snapshot whose history this store has not observed (yet): it may be
/// readable once the store syncs further.
fn snapshot_unavailable(why: &str) -> Error {
    Error::new(
        crate::options::ErrorCode::NotObserved,
        format!("Snapshot history is unavailable in this store: {why}"),
    )
}

/// Whether a reachability traversal is a gather the replica can evaluate
/// from the result and its edges ([`Support::Reach`]), reaching root rows
/// by id: seeded by root rows themselves, or by rows that reference root
/// rows (a hop), which ship as [`Support::Array`] children of what they
/// reference. Filters after the gather apply on the replica
/// ([`remote_query`]).
fn gather_shaped(query: &Query, via: &crate::query::ReachableVia) -> bool {
    via.seed.as_ref().is_some_and(|seed| {
        seed.user_column.is_none() && (seed.team_column != "id" || seed.table == query.table)
    }) && via.access_table == query.table
        && via.access_row_column == "id"
        && via.access_team_column == "id"
        && via.access_filters.is_empty()
}

/// What a remote read of `query` subscribes to: the query itself, or for
/// an aggregate its input rows (its filters and traversals, every column,
/// no window), which the client aggregates as it would local rows.
pub(crate) fn remote_query(query: &Query) -> std::borrow::Cow<'_, Query> {
    if let Some(prefix) = crate::db::union_prefix(query) {
        return std::borrow::Cow::Owned(prefix);
    }
    // A gather's closure runs through rows its later filters (or window)
    // leave out: the replica holds the whole closure and narrows it itself.
    if !query.reachable.is_empty()
        && (!query.filters.is_empty()
            || query.after.is_some()
            || query.limit.is_some()
            || query.offset > 0)
    {
        let mut closure = query.clone();
        closure.filters.clear();
        closure.aggregate = None;
        closure.select = None;
        closure.order_by.clear();
        closure.after = None;
        closure.limit = None;
        closure.offset = 0;
        return std::borrow::Cow::Owned(closure);
    }
    // A window past an offset is only right over the rows before it too:
    // the replica holds the whole prefix and applies the offset itself.
    if query.aggregate.is_none() && query.offset > 0 {
        let mut prefix = query.clone();
        prefix.limit = query.limit.map(|limit| limit + query.offset);
        prefix.offset = 0;
        return std::borrow::Cow::Owned(prefix);
    }
    if query.aggregate.is_none() {
        return std::borrow::Cow::Borrowed(query);
    }
    let mut input = query.clone();
    input.aggregate = None;
    input.select = None;
    input.order_by.clear();
    input.limit = None;
    input.offset = 0;
    std::borrow::Cow::Owned(input)
}

/// Whether a junction traversal's witnesses can ship as [`Support::Array`]
/// children of the row it starts from: it correlates with a column of that
/// row (not a referenced row's), at every level.
fn join_followable(join: &crate::query::JoinVia) -> bool {
    join.target != crate::query::JoinTarget::Uncorrelated
        && join.source_lookup.is_none()
        && join.nested_joins.iter().all(join_followable)
}

/// The edge table of a [`Support::Reach`], by stored names.
struct Reach<'a> {
    edges: &'a str,
    member: &'a str,
    parent: &'a str,
}

/// A watch as a 64-bit hash: per-session checks stay a few integer probes
/// however many sessions there are. A collision only ships an extra image.
fn wk(key: (String, String, String)) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::hash::DefaultHasher::new();
    key.hash(&mut hasher);
    hasher.finish()
}

fn watch_key(cell: &Sql) -> String {
    cell.key()
}

/// A composite key over `column = value` pairs: the columns in name order
/// joined by NUL (no stored column name holds one), and their values'
/// watch keys in the same order, each prefixed by its length.
fn composite<'p>(parts: impl IntoIterator<Item = (&'p str, &'p Sql)>) -> (String, String) {
    let mut pairs: Vec<(&str, &Sql)> = parts.into_iter().collect();
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    let columns = pairs
        .iter()
        .map(|(column, _)| *column)
        .collect::<Vec<_>>()
        .join("\0");
    let mut values = String::new();
    for (_, value) in pairs {
        let key = watch_key(value);
        values.push_str(&format!("{}:{key}", key.len()));
    }
    (columns, values)
}

/// The composite watches (see [`composite`]) a written row of `table` with
/// `cells` matches: one per column set `sets` names whose cells the row
/// holds, none of them NULL. A row NULL in a set's column matches no key
/// over that set: a key is followed only over the parts whose parent cell
/// is not NULL ([`Store::follow_support`]), and the parts left out make a
/// smaller set (or the single key of one column) that it matches. A
/// chunked cell is given as one of the cells this store holds its value
/// as ([`Store::stored_forms`]), as the follow keys it.
fn composite_keys<'s>(
    table: &str,
    sets: impl IntoIterator<Item = &'s Vec<String>>,
    cells: &[(String, Sql)],
) -> Vec<u64> {
    let mut keys = Vec::new();
    'sets: for set in sets {
        let mut pairs = Vec::with_capacity(set.len());
        for column in set {
            match cells.iter().find(|(name, _)| name == column) {
                Some((_, Sql::Null)) | None => continue 'sets,
                Some((name, cell)) => pairs.push((name.as_str(), cell)),
            }
        }
        let (columns, values) = composite(pairs);
        keys.push(wk((table.to_owned(), columns, values)));
    }
    keys
}

/// `column`'s cell of `image`, `None` when the image has no such column.
fn image_cell<'i>(image: &'i Image, column: &str) -> Option<std::borrow::Cow<'i, Cell>> {
    if column == "id" {
        return Some(std::borrow::Cow::Owned(Cell::Blob(image.id.to_vec())));
    }
    image
        .cells
        .iter()
        .find(|(name, _)| name == column)
        .map(|(_, cell)| std::borrow::Cow::Borrowed(cell))
}

/// Every combination of one value from each part's options, in order.
fn combinations<T: Clone>(options: &[(String, Vec<T>)]) -> Vec<Vec<(String, T)>> {
    let mut all = vec![Vec::new()];
    for (name, values) in options {
        all = all
            .into_iter()
            .flat_map(|prefix: Vec<(String, T)>| {
                values.iter().map(move |value| {
                    let mut next = prefix.clone();
                    next.push((name.clone(), value.clone()));
                    next
                })
            })
            .collect();
    }
    all
}

/// The elements of an array cell, a UUID as its stored blob: the values
/// an array relation correlates (and its watches key) one by one.
fn array_elements(cell: &Sql) -> Option<Vec<Sql>> {
    let text = match cell {
        Sql::Text(text) if text.starts_with(b"[") => text,
        _ => return None,
    };
    let elements: Vec<serde_json::Value> = serde_json::from_slice(text).ok()?;
    Some(
        elements
            .into_iter()
            .map(|element| match element {
                serde_json::Value::String(s) => match uuid::Uuid::parse_str(&s) {
                    Ok(id) => Sql::Blob(id.as_bytes().to_vec()),
                    Err(_) => Sql::Text(s.into_bytes()),
                },
                serde_json::Value::Number(n) => n
                    .as_i64()
                    .map(Sql::Integer)
                    .unwrap_or_else(|| Sql::Real(n.as_f64().unwrap_or_default())),
                other => Sql::Text(other.to_string().into_bytes()),
            })
            .collect(),
    )
}

/// Handle for an accepted subscriber. Session slots are reused, so the
/// handle also names which acceptance it is: a stale one names nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SubscriberId {
    slot: usize,
    generation: u64,
}

/// A parked preflight its wait took to seal and send
/// (`Db::send_parked_advice`): dropped unsent, with the wait, it cancels the
/// request, so nothing of it is kept or sent.
#[cfg(feature = "e2ee-client")]
struct UnsentAdvice<'a, C: SqlConnection + Send> {
    inner: &'a Store<C>,
    id: u64,
}

#[cfg(feature = "e2ee-client")]
impl<C: SqlConnection + Send> Drop for UnsentAdvice<'_, C> {
    fn drop(&mut self) {
        self.inner
            .session_control(SessionControl::CancelAdvice(self.id));
    }
}

/// A preflight parked for sealing: where it goes, what, and for whom.
#[cfg(feature = "e2ee-client")]
type ParkedAdvice = (
    Option<Weak<UpstreamPort>>,
    Box<PermissionAdviceAction>,
    Acting,
);

pub(super) enum SessionControl {
    Observe(SubscriberId, RegistrationObserver, bool),
    Restored(SubscriberId),
    Disconnect(SubscriberId),
    Detach(u64),
    /// Send a permission preflight; `action` `None` answers `Unknown`
    /// unsent. A `parked` one (sealed since) is sent only if it is still
    /// asked for.
    RequestAdvice {
        id: u64,
        port: Option<Weak<UpstreamPort>>,
        action: Option<Box<PermissionAdviceAction>>,
        acting: Acting,
        parked: bool,
    },
    /// Keep a preflight to seal before it is sent (see
    /// `Db::request_permission_advice`).
    #[cfg(feature = "e2ee-client")]
    ParkAdvice {
        id: u64,
        port: Option<Weak<UpstreamPort>>,
        action: Box<PermissionAdviceAction>,
        acting: Acting,
    },
    CancelAdvice(u64),
    Acknowledge(Vec<(SubscriberId, SyncMessage)>),
}

impl SessionControl {
    pub(super) fn apply<Driver: SqlConnection + Send>(self, inner: &Store<Driver>) {
        match self {
            Self::Observe(subscriber, observer, restored) => {
                if let Some(session) = inner
                    .sessions
                    .borrow_mut()
                    .get_mut(subscriber.slot)
                    .filter(|s| s.open && s.generation == subscriber.generation)
                {
                    session.registrations = Some(observer);
                    session.watch.replace_openings = restored;
                    session.restoring = restored;
                }
            }
            Self::Restored(subscriber) => {
                if let Some(session) = inner
                    .sessions
                    .borrow_mut()
                    .get_mut(subscriber.slot)
                    .filter(|s| s.open && s.generation == subscriber.generation)
                {
                    session.restoring = false;
                }
            }
            Self::RequestAdvice {
                id,
                port,
                action,
                acting,
                parked,
            } => {
                if let Some(mut client) = inner.client_mut() {
                    if parked && !client.advice.contains_key(&id) {
                        // Cancelled while it was sealed.
                        return;
                    }
                    if let Some(action) = action
                        && port
                            .as_ref()
                            .is_some_and(|port| Weak::ptr_eq(port, &Rc::downgrade(&client.port)))
                        && client.port.connected()
                        && may_wait(client.hint.get())
                    {
                        client.advice.insert(id, None);
                        client
                            .port
                            .queues
                            .outbox
                            .borrow_mut()
                            .push(SyncMessage::CheckAllowed {
                                id,
                                action: *action,
                                acting,
                            });
                    } else {
                        client.advice.insert(id, Some(PermissionAdvice::Unknown));
                    }
                }
            }
            #[cfg(feature = "e2ee-client")]
            Self::ParkAdvice {
                id,
                port,
                action,
                acting,
            } => {
                if let Some(mut client) = inner.client_mut() {
                    client.advice.insert(id, None);
                    client.parked_advice.insert(id, (port, action, acting));
                }
            }
            Self::CancelAdvice(id) => {
                #[cfg(feature = "e2ee-client")]
                if let Some(mut client) = inner.client_mut() {
                    client.parked_advice.remove(&id);
                }
                if let Some(mut client) = inner.client_mut()
                    && client.advice.remove(&id).is_some()
                {
                    client.port.queues.outbox.borrow_mut().retain(|m| !matches!(m, SyncMessage::CheckAllowed { id: asked, .. } if *asked == id));
                }
            }
            Self::Detach(connection) => {
                if inner
                    .client()
                    .is_some_and(|client| client.connection == connection)
                {
                    inner.detach_upstream();
                }
            }
            Self::Acknowledge(messages) => {
                for (to, message) in messages {
                    if let Some(session) = inner.sessions.borrow_mut().get_mut(to.slot)
                        && session.open
                        && session.generation == to.generation
                    {
                        session.outbox.push(message);
                    }
                }
            }
            Self::Disconnect(subscriber) => {
                let dropped = inner.fan.borrow().dropped.clone();
                if let Some(session) = inner
                    .sessions
                    .borrow_mut()
                    .get_mut(subscriber.slot)
                    .filter(|session| session.open && session.generation == subscriber.generation)
                {
                    for (query, binding, include_deleted, view) in session.close(&dropped) {
                        inner.release_remote(
                            &query,
                            &binding,
                            include_deleted,
                            &view,
                            RemoteReach::REMOTE,
                        );
                    }
                    inner.forget_relayed(subscriber.slot);
                }
            }
        }
    }
}

impl SubscriberId {
    /// The session slot it names (for tests and metrics).
    pub fn slot(&self) -> usize {
        self.slot
    }
}

fn wire_error(error: &Error) -> WireError {
    match error.code {
        ErrorCode::TransactionConflict => WireError::Conflict(error.message.clone()),
        ErrorCode::WriteRejected => WireError::Rejected {
            reason: error.reason.map(|reason| reason.as_str().to_owned()),
            message: error.message.clone(),
        },
        _ => WireError::Other(error.to_string()),
    }
}

fn from_wire_error(error: WireError) -> Error {
    match error {
        WireError::Conflict(m) => Error::new(ErrorCode::TransactionConflict, m),
        WireError::Rejected { reason, message } => Error {
            code: ErrorCode::WriteRejected,
            reason: reason.as_deref().and_then(Reason::from_name),
            message,
            space: None,
        },
        WireError::Other(m) => Error::new(ErrorCode::Protocol, m),
    }
}

fn wire_target(target: &WriteTarget) -> Result<WireTarget, Error> {
    Ok(match target {
        WriteTarget::Root => WireTarget::Root,
        WriteTarget::BranchView { head, base } => WireTarget::View {
            head: head.clone(),
            base: match base {
                None => None,
                Some(BranchViewBase::Current(base)) => Some(base.clone()),
                Some(BranchViewBase::Snapshot { branch, snapshot }) => {
                    return Ok(WireTarget::FrozenView {
                        head: head.clone(),
                        base: branch.clone(),
                        snapshot: snapshot.clone(),
                    });
                }
            },
        },
    })
}

fn exact_target(target: &ExactWriteTarget) -> WireTarget {
    match target {
        ExactWriteTarget::Root => WireTarget::Root,
        ExactWriteTarget::Branch(selector) => WireTarget::Exact(selector.clone()),
    }
}

fn to_wire(op: &StagedOp) -> Result<WireOp, Error> {
    let bytes = |row: &RowUuid| *row.0.as_bytes();
    let write = match op {
        StagedOp::Insert(table, cells, opts) => WireWrite::Insert {
            table: table.clone(),
            row: bytes(&opts.row_id.expect("inserts carry their row id")),
            cells: cells.clone(),
            target: exact_target(&opts.target),
            at: opts.updated_at_ms,
        },
        StagedOp::Update(table, row, cells, opts) => WireWrite::Update {
            table: table.clone(),
            row: bytes(row),
            cells: cells.clone(),
            target: wire_target(&opts.target)?,
            at: opts.updated_at_ms,
        },
        StagedOp::Upsert(table, row, cells, created, opts) => WireWrite::Upsert {
            table: table.clone(),
            row: bytes(row),
            cells: cells.clone(),
            created: created.clone(),
            target: wire_target(&opts.target)?,
            at: opts.updated_at_ms,
        },
        StagedOp::Delete(table, row, opts) => WireWrite::Delete {
            table: table.clone(),
            row: bytes(row),
            target: wire_target(&opts.target)?,
            at: opts.updated_at_ms,
        },
        StagedOp::Restore(table, row, cells, opts) => WireWrite::Restore {
            table: table.clone(),
            row: bytes(row),
            cells: cells.clone(),
            target: exact_target(&opts.target),
            at: opts.updated_at_ms,
        },
        StagedOp::Move(table, from, to, row) => WireWrite::Move {
            table: table.clone(),
            row: bytes(row),
            from: from.clone(),
            to: to.clone(),
        },
    };
    Ok(write.into())
}

fn view_target(target: WireTarget) -> WriteTarget {
    match target {
        WireTarget::Root | WireTarget::Exact(_) => WriteTarget::Root,
        WireTarget::View { head, base } => WriteTarget::BranchView {
            head,
            base: base.map(BranchViewBase::Current),
        },
        WireTarget::FrozenView {
            head,
            base,
            snapshot,
        } => WriteTarget::BranchView {
            head,
            base: Some(BranchViewBase::Snapshot {
                branch: base,
                snapshot,
            }),
        },
    }
}

fn exact(target: WireTarget) -> ExactWriteTarget {
    match target {
        WireTarget::Exact(selector) => ExactWriteTarget::Branch(selector),
        _ => ExactWriteTarget::Root,
    }
}

fn from_wire(op: WireOp) -> Result<StagedOp, Error> {
    let id = |row: [u8; 16]| RowUuid::from_bytes(row);
    Ok(match op.write {
        WireWrite::Insert {
            table,
            row,
            cells,
            target,
            at,
        } => StagedOp::Insert(
            table,
            cells,
            InsertOptions {
                row_id: Some(id(row)),
                target: exact(target),
                updated_at_ms: at,
                ..Default::default()
            },
        ),
        WireWrite::Update {
            table,
            row,
            cells,
            target,
            at,
        } => StagedOp::Update(
            table,
            id(row),
            cells,
            UpdateOptions {
                target: view_target(target),
                updated_at_ms: at,
                ..Default::default()
            },
        ),
        WireWrite::Upsert {
            table,
            row,
            cells,
            created,
            target,
            at,
        } => StagedOp::Upsert(
            table,
            id(row),
            cells,
            created,
            UpsertOptions {
                target: view_target(target),
                updated_at_ms: at,
                ..Default::default()
            },
        ),
        WireWrite::Delete {
            table,
            row,
            target,
            at,
        } => StagedOp::Delete(
            table,
            id(row),
            DeleteOptions {
                target: view_target(target),
                updated_at_ms: at,
                ..Default::default()
            },
        ),
        WireWrite::Restore {
            table,
            row,
            cells,
            target,
            at,
        } => StagedOp::Restore(
            table,
            id(row),
            cells,
            RestoreOptions {
                target: exact(target),
                updated_at_ms: at,
                ..Default::default()
            },
        ),
        // A move checks no policy locally; the authority would need the
        // source DELETE and destination INSERT policies under the session.
        WireWrite::Move { .. } => return Err(unsupported("branch moves over sync")),
    })
}

/// The image filter for one row version. `+_clock` keeps the planner on the
/// row-id index: after a bulk commit every row shares one `_clock`, and the
/// `_clock` index would scan them all for each lookup.
const ID_AT: &str = "id = ?1 AND +_clock = ?2";

// ---- stored images ----------------------------------------------------------

impl<Driver: SqlConnection + Send> Store<Driver> {
    pub(super) fn pending_revision(&self) -> u64 {
        self.pending_revision_base.get()
            + self
                .pending
                .borrow()
                .as_ref()
                .map_or(0, |queue| queue.borrow().revision)
    }

    /// The supporting tables a remote query reads (see [`Support`]), by
    /// stored table and column names.
    pub(crate) fn support_of(
        &self,
        active_schema: &Rc<Schema>,
        query: &Query,
        namespace: Option<[u8; 16]>,
    ) -> Result<Vec<Support>, Error> {
        // History reads take no relationships.
        if is_history_table(&query.table) {
            return Ok(Vec::new());
        }
        // A union's rows are read through every arm: each arm's support.
        if let Some(plan) = crate::db::union_plan(query, active_schema)? {
            let mut support = Vec::new();
            for (_, arm) in &plan.arms {
                support.extend(self.support_of(active_schema, arm, namespace)?);
            }
            return Ok(support);
        }
        let table = active_schema.table(&query.table)?;
        let mut support = Vec::new();
        for include in &query.includes {
            let target = table
                .references
                .get(&include.path)
                .ok_or_else(|| query_error(format!("`{}` is not a reference", include.path)))?;
            support.push(Support::Include {
                column: table.stored_name(&include.path).to_owned(),
                target: active_schema.stored_table(target)?.to_owned(),
            });
        }
        support.extend(self.array_support(active_schema, table, &query.array_subqueries)?);
        support.extend(self.join_support(active_schema, table, &query.joins)?);
        support.extend(self.policy_support(
            active_schema,
            table,
            crate::compile::DEFAULT_INHERITS_DEPTH,
            &mut SupportMemo::new(),
            namespace,
        )?);
        for via in &query.reachable {
            // Seed rows that reference the rows the walk starts from.
            if let Some(seed) = via.seed.as_ref().filter(|seed| seed.team_column != "id") {
                let seeds = active_schema.table(&seed.table)?;
                support.push(Support::Array {
                    table: seeds.stored.clone(),
                    inner: seeds.stored_name(&seed.team_column).to_owned(),
                    outer: "id".to_owned(),
                    outer_array: false,
                    inner_array: crate::compile::is_array(seeds, &seed.team_column),
                    nested: Rc::default(),
                    policy_depth: None,
                    composite: Vec::new(),
                });
            }
            let edges = active_schema.table(&via.edge_table)?;
            support.push(Support::Reach {
                frontier: table.stored_name(&via.access_team_column).to_owned(),
                edges: edges.stored.clone(),
                member: edges.stored_name(&via.edge_member_column).to_owned(),
                parent: edges.stored_name(&via.edge_parent_column).to_owned(),
            });
        }
        Ok(support)
    }

    /// The support of `arrays` read from rows of `parent`, nested arrays
    /// included.
    fn array_support(
        &self,
        active_schema: &Rc<Schema>,
        parent: &crate::values::Table,
        arrays: &[crate::query::ArraySubquery],
    ) -> Result<Vec<Support>, Error> {
        let mut support = Vec::with_capacity(arrays.len());
        for array in arrays {
            let child = active_schema.table(&array.table)?;
            support.push(Support::Array {
                table: child.stored.clone(),
                inner: child.stored_name(&array.inner_column).to_owned(),
                outer: parent.stored_name(&array.outer_column).to_owned(),
                outer_array: crate::compile::is_array(parent, &array.outer_column),
                inner_array: crate::compile::is_array(child, &array.inner_column),
                nested: Rc::new(self.array_support(active_schema, child, &array.nested_arrays)?),
                policy_depth: None,
                composite: Vec::new(),
            });
        }
        Ok(support)
    }

    /// The rows a read of `table` rests on under its read policy: the
    /// parents it inherits from and the rows its correlated `EXISTS`
    /// clauses consult. A replica (or a backend reading for a request's
    /// session) evaluates the policy locally over them.
    fn policy_support(
        &self,
        active_schema: &Rc<Schema>,
        table: &crate::values::Table,
        depth: usize,
        memo: &mut SupportMemo,
        namespace: Option<[u8; 16]>,
    ) -> Result<Vec<Support>, Error> {
        let mut support = self.inherited_support(active_schema, table, depth, memo, namespace)?;
        support.extend(self.exists_support(active_schema, table, depth, memo, namespace)?);
        Ok(support)
    }

    /// [`Store::policy_support`] as a node shared across `memo`'s tree.
    fn shared_support(
        &self,
        active_schema: &Rc<Schema>,
        table: &crate::values::Table,
        depth: usize,
        memo: &mut SupportMemo,
        namespace: Option<[u8; 16]>,
    ) -> Result<Rc<Vec<Support>>, Error> {
        let key = (table.stored.clone(), depth);
        if let Some(shared) = memo.get(&key) {
            return Ok(Rc::clone(shared));
        }
        let support = Rc::new(self.policy_support(active_schema, table, depth, memo, namespace)?);
        memo.insert(key, Rc::clone(&support));
        Ok(support)
    }

    /// The rows of each table a correlated `EXISTS` in `table`'s read
    /// policy consults, `depth` levels down: those whose correlated column
    /// equals the read row's, as if the reader had read them itself. An
    /// uncorrelated `EXISTS` has no per-row support.
    fn exists_support(
        &self,
        active_schema: &Rc<Schema>,
        table: &crate::values::Table,
        depth: usize,
        memo: &mut SupportMemo,
        namespace: Option<[u8; 16]>,
    ) -> Result<Vec<Support>, Error> {
        use crate::tools::{CmpOp, Operation, PolicyExpr, PolicyValue};
        /// The `(inner, outer)` columns each outer-row equality among an
        /// `EXISTS` condition's conjuncts correlates, in order, and the
        /// `(inner, path)` of each equality with the session.
        fn correlation<'p>(
            condition: &'p PolicyExpr,
            out: &mut Vec<(&'p str, &'p str)>,
            session: &mut Vec<(&'p str, &'p [String])>,
        ) {
            match condition {
                PolicyExpr::Cmp {
                    column,
                    op: CmpOp::Eq,
                    value: PolicyValue::SessionRef(path),
                } => match path.as_slice() {
                    [outer_row, outer] if outer_row == "__jazz_outer_row" => {
                        out.push((column, outer))
                    }
                    [outer_row, ..] if outer_row == "__jazz_outer_row" => {}
                    path => session.push((column, path)),
                },
                PolicyExpr::And(parts) => parts
                    .iter()
                    .for_each(|part| correlation(part, out, session)),
                _ => {}
            }
        }
        /// The columns an `EXISTS` condition's conjuncts compare with a
        /// table identity (`column = table_id('T')`), each with `T`.
        fn identities<'p>(condition: &'p PolicyExpr, out: &mut Vec<(&'p str, &'p str)>) {
            match condition {
                PolicyExpr::Cmp {
                    column,
                    op: CmpOp::Eq,
                    value: PolicyValue::TableIdentity { table },
                } => out.push((column, table)),
                PolicyExpr::And(parts) => parts.iter().for_each(|part| identities(part, out)),
                _ => {}
            }
        }
        fn clauses<'p>(policy: &'p PolicyExpr, out: &mut Vec<(&'p str, &'p PolicyExpr)>) {
            match policy {
                PolicyExpr::Exists { table, condition } => out.push((table, condition)),
                PolicyExpr::And(parts) | PolicyExpr::Or(parts) => {
                    parts.iter().for_each(|part| clauses(part, out))
                }
                PolicyExpr::Not(part) => clauses(part, out),
                // No support ships for an `InheritsFrom`: a deployment
                // refuses one in a read policy, directly or inherited (Jazz
                // derives it for write policies only), so no read policy
                // reaches one.
                _ => {}
            }
        }
        let mut support = Vec::new();
        if depth == 0 {
            return Ok(support);
        }
        let mut exists = Vec::new();
        if let Some(policy) = table.policy(Operation::Select) {
            clauses(policy, &mut exists);
        }
        for (consulted, condition) in exists {
            let (mut equalities, mut session) = (Vec::new(), Vec::new());
            correlation(condition, &mut equalities, &mut session);
            // The first outer-row equality leads, as it always has.
            let Some((&(inner, outer), further)) = equalities.split_first() else {
                continue;
            };
            // Jazz's E2EE members table stays wide: a device that delivers a
            // space's keys watches every member row of the space, as it
            // learns of a removal (and so of the rotation the removal needs)
            // from the removed member's row.
            let narrow_by_session = consulted != jazz_model::schema::MEMBERS_TABLE;
            let consulted = active_schema.table(consulted)?;
            // Every further equality narrows the children to one composite
            // key, each followed by value as the lead is: with the parent's
            // cell, or with the reading session's value, so a membership
            // check follows the reader's own member row rather than every
            // member's. One that cannot be (a different type, an array, a
            // real, a provenance column, a claim) is left out, which only
            // widens the support: the session's policies filter what it
            // finds. A lead that cannot be keeps its single key.
            let part = |inner: &str, outer: &str| {
                followable_by_value(table, outer, consulted, inner).then(|| Also {
                    inner: consulted.stored_name(inner).to_owned(),
                    from: AlsoFrom::Outer(table.stored_name(outer).to_owned()),
                })
            };
            let mut composite = Vec::new();
            if let Some(lead) = part(inner, outer) {
                composite.extend(
                    further
                        .iter()
                        .filter_map(|&(inner, outer)| part(inner, outer)),
                );
                // A comparison with a table identity narrows the children
                // to that table's, by the identity's value. One this store
                // does not know yet is left out: the support is kept for
                // the subscription's life, wider but complete.
                let mut named = Vec::new();
                identities(condition, &mut named);
                for (inner, name) in named {
                    if let Some(value) =
                        Self::identity_cell(active_schema, consulted, inner, name, namespace)
                    {
                        composite.push(Also {
                            inner: consulted.stored_name(inner).to_owned(),
                            from: AlsoFrom::Fixed(value),
                        });
                    }
                }
                composite.extend(
                    session
                        .iter()
                        .filter(|_| narrow_by_session)
                        .filter(|&&(inner, path)| followable_by_session(consulted, inner, path))
                        .map(|&(inner, path)| Also {
                            inner: consulted.stored_name(inner).to_owned(),
                            from: AlsoFrom::Session(path.to_vec()),
                        }),
                );
                if !composite.is_empty() {
                    composite.insert(0, lead);
                }
            }
            support.push(Support::Array {
                table: consulted.stored.clone(),
                inner: consulted.stored_name(inner).to_owned(),
                outer: table.stored_name(outer).to_owned(),
                outer_array: crate::compile::is_array(table, outer),
                inner_array: crate::compile::is_array(consulted, inner),
                nested: self.shared_support(
                    active_schema,
                    consulted,
                    depth - 1,
                    memo,
                    namespace,
                )?,
                policy_depth: Some(depth - 1),
                composite,
            });
        }
        Ok(support)
    }

    /// The parents whose read permission rows of `table` inherit, `depth`
    /// hops up, with what each parent's read rests on: a replica holds the
    /// row its read rests on, as it would had it read that row itself.
    fn inherited_support(
        &self,
        active_schema: &Rc<Schema>,
        table: &crate::values::Table,
        depth: usize,
        memo: &mut SupportMemo,
        namespace: Option<[u8; 16]>,
    ) -> Result<Vec<Support>, Error> {
        use crate::tools::{Operation, PolicyExpr};
        fn hops<'p>(policy: &'p PolicyExpr, out: &mut Vec<(&'p str, Option<usize>)>) {
            match policy {
                PolicyExpr::Inherits {
                    operation: Operation::Select,
                    via_column,
                    max_depth,
                } => out.push((via_column, *max_depth)),
                PolicyExpr::And(parts) | PolicyExpr::Or(parts) => {
                    parts.iter().for_each(|part| hops(part, out))
                }
                _ => {}
            }
        }
        let mut support = Vec::new();
        if depth == 0 {
            return Ok(support);
        }
        let mut via = Vec::new();
        if let Some(policy) = table.policy(Operation::Select) {
            hops(policy, &mut via);
        }
        for (column, max_depth) in via {
            let Some(target) = table.references.get(column) else {
                continue;
            };
            let parent = active_schema.table(target)?;
            let depth = max_depth.map_or(depth, |bound| bound.min(depth));
            if depth == 0 {
                continue;
            }
            support.push(Support::Array {
                table: parent.stored.clone(),
                inner: "id".to_owned(),
                outer: table.stored_name(column).to_owned(),
                outer_array: crate::compile::is_array(table, column),
                inner_array: false,
                // The parent's read rests on its own policy's support,
                // its correlated `EXISTS` clauses included, not just on its
                // parents in turn.
                nested: self.shared_support(active_schema, parent, depth - 1, memo, namespace)?,
                policy_depth: Some(depth - 1),
                composite: Vec::new(),
            });
        }
        Ok(support)
    }

    /// The support of junction traversals from rows of `parent`: every
    /// readable row of the joined table correlated with the parent row
    /// (the client applies the join's filters), and its nested joins'.
    fn join_support(
        &self,
        active_schema: &Rc<Schema>,
        parent: &crate::values::Table,
        joins: &[crate::query::JoinVia],
    ) -> Result<Vec<Support>, Error> {
        let mut support = Vec::with_capacity(joins.len());
        for join in joins {
            let target = active_schema.table(&join.table)?;
            let source = join.source_column.as_deref().unwrap_or("id");
            support.push(Support::Array {
                table: target.stored.clone(),
                inner: target.stored_name(&join.on_column).to_owned(),
                outer: parent.stored_name(source).to_owned(),
                outer_array: crate::compile::is_array(parent, source),
                inner_array: crate::compile::is_array(target, &join.on_column),
                nested: Rc::new(self.join_support(active_schema, target, &join.nested_joins)?),
                policy_depth: None,
                composite: Vec::new(),
            });
        }
        Ok(support)
    }

    /// The images a history read ships for its result `versions` (row and
    /// seq, of `source`): each version, then the current image of its row
    /// in its branch, so a replica never takes an old version for its
    /// current one. The versions' seqs go to `seqs`, for their tx ids.
    async fn history_versions(
        &self,
        source: &str,
        versions: impl IntoIterator<Item = (RowUuid, Pos)>,
        images: &mut Vec<Image>,
        seqs: &mut BTreeSet<u64>,
    ) -> Result<(), Error> {
        let versions: Vec<(RowUuid, Pos)> = versions.into_iter().collect();
        let found = self.version_images(source, &versions).await?;
        let mut current = BTreeSet::new();
        for version in &versions {
            for image in &found[version] {
                seqs.insert(image.at.seq);
                current.insert((version.0, image.key.clone()));
            }
            images.extend(found[version].iter().cloned());
        }
        let currents = self.current_images(source, &current).await?;
        images.extend(current.iter().filter_map(|key| currents.get(key).cloned()));
        Ok(())
    }

    /// [`Self::history_versions`] for each of `versions` on its own: its
    /// images, then the current images of its row in their branches.
    async fn history_versions_each(
        &self,
        source: &str,
        versions: &[(RowUuid, Pos)],
        seqs: &mut BTreeSet<u64>,
    ) -> Result<HashMap<(RowUuid, Pos), Vec<Image>>, Error> {
        let found = self.version_images(source, versions).await?;
        let keys: BTreeSet<(RowUuid, Vec<u8>)> = found
            .iter()
            .flat_map(|((row, _), images)| images.iter().map(|image| (*row, image.key.clone())))
            .collect();
        let currents = self.current_images(source, &keys).await?;
        Ok(found
            .into_iter()
            .map(|((row, at), mut images)| {
                let keys: BTreeSet<Vec<u8>> = images
                    .iter()
                    .inspect(|image| {
                        seqs.insert(image.at.seq);
                    })
                    .map(|image| image.key.clone())
                    .collect();
                images.extend(
                    keys.into_iter()
                        .filter_map(|key| currents.get(&(row, key)).cloned()),
                );
                ((row, at), images)
            })
            .collect())
    }

    /// The images flat-join occurrences ship for their joined rows, one
    /// list per `(stored table, joined row)` of `joined`, in order: a
    /// joined row's current images, or for a history source the version it
    /// names and the row's current image.
    async fn joined_images(
        &self,
        joined: &[(&str, &crate::values::JoinedRow)],
        seqs: &mut BTreeSet<u64>,
    ) -> Result<Vec<Vec<Image>>, Error> {
        // Each pair's version: `None` for its current images, or the
        // version's position (`None` inside: a version with no images).
        let mut at = Vec::with_capacity(joined.len());
        let mut current: BTreeMap<&str, Vec<RowUuid>> = BTreeMap::new();
        let mut versions: BTreeMap<&str, Vec<(RowUuid, Pos)>> = BTreeMap::new();
        for (table, joined) in joined {
            let Some((tx, node)) = joined.version else {
                current.entry(table).or_default().push(joined.row);
                at.push(None);
                continue;
            };
            // A version's seq: as `_jazz_transactions` recorded its upload,
            // else this authority's own commit (whose tx is its seq).
            let recorded = (async {
                let mut statement = self.conn.prepare(
                    "SELECT t.t FROM _jazz_transactions AS t JOIN _jazz_nodes AS n \
                     ON n.n = t.n WHERE t.tx = ?1 AND n.node = ?2 AND t.t < ?3",
                    true,
                )?;
                {
                    statement
                        .query_row(
                            crate::storage::params![
                                tx as i64,
                                node.as_bytes().to_vec(),
                                band_start(PENDING)
                            ],
                            |r| r.get::<_, i64>(0),
                        )
                        .await
                        .optional()
                }
            })
            .await
            .map_err(storage)?;
            let seq = match recorded {
                Some(seq) => Some(seq as u64),
                None if node == self.identity.node => Some(tx),
                None => None,
            };
            if let Some(seq) = seq {
                versions
                    .entry(table)
                    .or_default()
                    .push((joined.row, Pos::at(seq)));
            }
            at.push(Some(seq.map(Pos::at)));
        }
        let mut current_of = HashMap::new();
        for (table, rows) in current {
            current_of.insert(table, self.rows_images(table, rows).await?);
        }
        let mut versions_of = HashMap::new();
        for (table, versions) in versions {
            versions_of.insert(
                table,
                self.history_versions_each(table, &versions, seqs).await?,
            );
        }
        Ok(joined
            .iter()
            .zip(at)
            .map(|((table, joined), at)| match at {
                None => current_of[table]
                    .get(&joined.row)
                    .cloned()
                    .unwrap_or_default(),
                Some(None) => Vec::new(),
                Some(Some(at)) => versions_of[table][&(joined.row, at)].clone(),
            })
            .collect())
    }

    /// Who committed each of `seqs`, as (seq, node, tx): `_jazz_transactions`
    /// for uploads, this authority's node for its own commits.
    async fn tx_ids(&self, seqs: &BTreeSet<u64>) -> Result<Vec<TxName>, Error> {
        let mut statement = self
            .conn
            .prepare(
                "SELECT n.node, t.tx FROM _jazz_transactions AS t JOIN _jazz_nodes AS n \
                 ON n.n = t.n WHERE t.t = ?1",
                true,
            )
            .map_err(storage)?;
        let mut out = Vec::with_capacity(seqs.len());
        for &seq in seqs {
            let recorded = statement
                .query_row([seq as i64], |r| {
                    Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, i64>(1)? as u64))
                })
                .await
                .optional()
                .map_err(storage)?;
            out.push(match recorded {
                Some((node, tx)) => (Pos::at(seq), node.try_into().unwrap_or([0; 16]), tx),
                None => (Pos::at(seq), *self.identity.node.as_bytes(), seq),
            });
        }
        Ok(out)
    }

    /// Ship the readable supporting rows of one shipped image, and watch
    /// their keys for `follow`'s owner so later writes reach the replica.
    /// With a `floor`, versions the client holds since then are followed
    /// and watched but not shipped again.
    async fn follow_support(
        &self,
        support: &[Support],
        image: &Image,
        floor: Option<Floor>,
        follow: &mut Follow<'_>,
    ) -> Result<(), Error> {
        for item in support {
            let (table, column, values, nested, policy_depth, contains) = match item {
                Support::Reach {
                    frontier,
                    edges,
                    member,
                    parent,
                } => {
                    let reach = Reach {
                        edges,
                        member,
                        parent,
                    };
                    for value in self.image_values(image, frontier).await? {
                        self.follow_edges(&reach, value, floor, follow).await?;
                    }
                    continue;
                }
                Support::Include { column, target } => {
                    let ids: Vec<Sql> = self
                        .image_values(image, column)
                        .await?
                        .into_iter()
                        .filter(|value| matches!(value, Sql::Blob(_)))
                        .collect();
                    (target, "id", ids, &[][..], None, false)
                }
                Support::Array {
                    table,
                    nested,
                    policy_depth,
                    composite,
                    ..
                } if !composite.is_empty() => {
                    // One composite key: the children equal to the row on
                    // every equality at once, each by the parent's cell
                    // (a chunked one as each cell this store holds its
                    // value as, [`Store::stored_forms`]: one key per
                    // combination), or by the reading session's value. A
                    // policy `=` is the null-safe `IS`, so a part whose
                    // value is NULL or missing (a session without that
                    // value, or a walk without a policy subject) is left
                    // out: that only widens the support, and a written
                    // child with a NULL there still matches the key of the
                    // parts left. So no composite key holds a NULL, as no
                    // written row's does ([`composite_keys`]).
                    let mut options: Vec<(String, Vec<Sql>)> = Vec::new();
                    let mut from_row = false;
                    for also in composite {
                        let values = match &also.from {
                            AlsoFrom::Outer(outer) => {
                                let values = self.image_values(image, outer).await?;
                                // A key needs a part from the row: fixed
                                // parts alone would follow every space of
                                // a table.
                                from_row |= !values.is_empty();
                                values
                            }
                            AlsoFrom::Session(path) => session_value(path, follow.identity)
                                .into_iter()
                                .filter(|value| !matches!(value, Sql::Null))
                                .collect(),
                            AlsoFrom::Fixed(value) => Some(value.clone())
                                .filter(|value| !matches!(value, Sql::Null))
                                .into_iter()
                                .collect(),
                        };
                        if !values.is_empty() {
                            options.push((also.inner.clone(), values));
                        }
                    }
                    if !from_row {
                        continue;
                    }
                    for parts in combinations(&options) {
                        // One part left is the single key of its column, as
                        // a correlation on that column alone follows it;
                        // none left, nothing, as a NULL leading equality
                        // alone.
                        let (column, composite) = match &parts[..] {
                            [] => continue,
                            [(column, _)] => (column, &[][..]),
                            [(column, _), ..] => (column, &parts[..]),
                        };
                        self.follow_value(
                            table,
                            column,
                            parts[0].1.clone(),
                            false,
                            composite,
                            nested,
                            *policy_depth,
                            floor,
                            follow,
                        )
                        .await?;
                    }
                    continue;
                }
                Support::Array {
                    table,
                    inner,
                    outer,
                    outer_array,
                    inner_array,
                    nested,
                    policy_depth,
                    ..
                } => {
                    let values = self.image_values(image, outer).await?;
                    let values = if *outer_array {
                        values
                            .iter()
                            .flat_map(|value| array_elements(value).unwrap_or_default())
                            .collect()
                    } else {
                        values
                    };
                    (
                        table,
                        inner.as_str(),
                        values,
                        &nested[..],
                        *policy_depth,
                        *inner_array,
                    )
                }
            };
            for value in values {
                self.follow_value(
                    table,
                    column,
                    value,
                    contains,
                    &[],
                    nested,
                    policy_depth,
                    floor,
                    follow,
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Whether a found supporting row ships: not watched yet (the replica
    /// does not hold it current), unless the client holds this version
    /// since the floor and could read it then, by `policies` (those it read
    /// by as of the floor). A row it could not read then entered through a
    /// membership input or a policy that changed.
    async fn ships(
        &self,
        table: &str,
        found: &Image,
        unwatched: bool,
        floor: Option<Floor>,
        identity: Option<AuthorSubject>,
        policies: &Schema,
    ) -> Result<bool, Error> {
        let Some(floor) = floor.filter(|floor| found.at <= Pos::at(floor.since)) else {
            return Ok(unwatched);
        };
        if !floor.diff {
            return Ok(false);
        }
        let row = RowUuid::from_bytes(found.id);
        Ok(!readable_version(
            self,
            policies,
            table,
            row,
            &found.key,
            Pos::at(floor.since),
            identity,
        )
        .await?)
    }

    /// `value` as the lookup of `table.column` binds it. Values followed
    /// are portable, as images carry them (see [`Store::portable_enums`]):
    /// an enum variant by its name, whatever column it came from. An enum
    /// column's cells hold this store's tags for it, so the lookup binds the
    /// tag (`Some`); watch keys stay on the name, as written rows' keys are.
    /// A name the column has no tag for stays a name (`None`), which no
    /// cell holds.
    fn tag_for_lookup(&self, table: &str, column: &str, value: &Sql) -> Option<Sql> {
        let Sql::Text(name) = value else {
            return None;
        };
        if column == "id"
            || !self
                .names()
                .stored_type(table, column)
                .is_some_and(crate::values::is_enum_type)
        {
            return None;
        }
        let name = std::str::from_utf8(name).ok()?;
        let tag = self
            .names()
            .tags()
            .column(table, column)
            .borrow()
            .tag(name)?;
        Some(Sql::Integer(tag))
    }

    /// The current rows of `table` whose `column` is `value` (or,
    /// `contains`, whose array `column` holds it), for every reader: a
    /// session's policies are applied to them afterwards. With `composite`
    /// (every part of a composite key, `column = value` first), the rows
    /// equal to each of its parts. Each value is bound as the column stores
    /// it ([`Store::tag_for_lookup`]). While a server tick fans out
    /// ([`FollowMemo`]), one read serves every session that follows the
    /// same key.
    async fn followed_images(
        &self,
        table: &str,
        column: &str,
        contains: bool,
        value: &Sql,
        composite: &[(String, Sql)],
    ) -> Result<Rc<Vec<Image>>, Error> {
        let tagged = if contains {
            None
        } else {
            self.tag_for_lookup(table, column, value)
        };
        let value = tagged.as_ref().unwrap_or(value);
        // With a composite key, every further part binds its value too.
        let further: Vec<(&str, Sql)> = composite
            .iter()
            .skip(1)
            .map(|(column, value)| {
                let bound = self.tag_for_lookup(table, column, value);
                (column.as_str(), bound.unwrap_or_else(|| value.clone()))
            })
            .collect();
        let read = async || {
            let mut filter = if column == "id" {
                "id = ?1".to_owned()
            } else if contains {
                format!(
                    "EXISTS (SELECT 1 FROM json_each({}) AS r WHERE unhex(replace(r.value, '-', '')) = ?1)",
                    quote(column)
                )
            } else {
                format!("{} = ?1", quote(column))
            };
            let mut values: Vec<&dyn crate::storage::ToSql> = vec![value];
            for (column, value) in &further {
                values.push(value);
                filter.push_str(&format!(" AND {} = ?{}", quote(column), values.len()));
            }
            self.images_where(table, false, &filter, &values).await
        };
        if self.follow_memo.borrow().is_none() {
            return Ok(Rc::new(read().await?));
        }
        let key = if composite.is_empty() {
            FollowKey::of(table, column, contains, value)
        } else {
            let (columns, values) = self::composite(
                composite
                    .iter()
                    .map(|(column, value)| (column.as_str(), value)),
            );
            FollowKey::of(table, &columns, false, &Sql::Text(values.into_bytes()))
        };
        let at = FollowAt::of(&self.conn).await;
        let cached = self
            .follow_memo
            .borrow_mut()
            .as_mut()
            .and_then(|memo| memo.get(&key, at));
        if let Some(images) = cached {
            if follow_memo_oracle() {
                assert!(
                    read().await? == *images,
                    "a kept follow read of {table}.{column} differs from a fresh one"
                );
            }
            return Ok(images);
        }
        let images = Rc::new(read().await?);
        if let Some(memo) = self.follow_memo.borrow_mut().as_mut() {
            memo.put(key, images.clone());
        }
        #[cfg(any(test, feature = "testing"))]
        follow_read_hook(&self.conn, table, column);
        Ok(images)
    }

    /// Ship the readable rows of `table` whose `column` is `value` (or,
    /// `contains`, whose array `column` holds it) and their nested
    /// support, watching the correlation so later writes reach the replica.
    ///
    /// With `composite` (every part of a composite key, `column = value`
    /// first), the rows must equal every part, and the watch is one
    /// composite key over all of them (see [`composite`]): a correlated
    /// `EXISTS` on several columns loads and watches only the rows that
    /// match on all of them.
    #[allow(clippy::too_many_arguments)]
    async fn follow_value(
        &self,
        table: &str,
        column: &str,
        value: Sql,
        contains: bool,
        composite: &[(String, Sql)],
        nested: &[Support],
        policy_depth: Option<usize>,
        floor: Option<Floor>,
        follow: &mut Follow<'_>,
    ) -> Result<(), Error> {
        // A key the owner holds was followed for it already, and later
        // writes to its rows ship as they happen. Nested support is
        // followed again: a child that joined since may have unwatched
        // children. A key another subscription holds is followed for this
        // one too, so its rows stay watched when that one ends.
        let (key, (fresh, new)) = if composite.is_empty() {
            let key = wk((table.to_owned(), column.to_owned(), watch_key(&value)));
            (key, follow.watch.hold(follow.owner, key))
        } else {
            // Keyed on the values as images carry them, as a written row's
            // keys are. A written row of the table is matched against this
            // column set while the key is held ([`Watches::hold_composite`]).
            let (columns, values) = self::composite(
                composite
                    .iter()
                    .map(|(column, value)| (column.as_str(), value)),
            );
            let set = columns.split('\0').map(str::to_owned).collect();
            let key = wk((table.to_owned(), columns, values));
            (
                key,
                follow.watch.hold_composite(follow.owner, key, table, set),
            )
        };
        if !new && nested.is_empty() {
            return Ok(());
        }
        // Once per traversal, though: a policy whose EXISTS consults its
        // own table (a member reads the band's members) nests the same
        // support at every depth, and each row reaches the same key
        // again, so following it anew costs (rows per key)^depth. A key
        // reached with deeper support than before is still followed; what
        // shallower support reaches, the deeper walk reached already.
        //
        // A visit diffing against a resume floor is told apart from one
        // that isn't: only it reports the rows access was lost to while
        // the client was away (`gone`), so a key first reached below a
        // newly shipped row (no floor) is followed again below a held one.
        //
        // Non-policy support is told apart by its node. Every empty
        // `nested` shares one dangling pointer, which is fine: with nothing
        // nested, visits of a key differ in nothing the pointer would tell.
        let (kind, depth) = match policy_depth {
            Some(depth) => (NestedKind::Policy, depth),
            None => (NestedKind::Node(nested.as_ptr() as usize), 0),
        };
        let diff = floor.is_some_and(|floor| floor.diff);
        match follow.followed.entry((kind, key, diff)) {
            std::collections::hash_map::Entry::Occupied(mut deepest) => {
                if *deepest.get() >= depth {
                    return Ok(());
                }
                deepest.insert(depth);
            }
            std::collections::hash_map::Entry::Vacant(first) => {
                first.insert(depth);
            }
        }
        for found in self
            .followed_images(table, column, contains, &value, composite)
            .await?
            .iter()
        {
            let row = RowUuid::from_bytes(found.id);
            // Just read, nothing written since: an existing row.
            let can = readable_existing(
                self,
                &follow.policies,
                table,
                row,
                &found.key,
                follow.identity,
            )
            .await?;
            if follow.identity.is_some() {
                follow.held.keep(follow.owner, table, row, &found.key, can);
            }
            if !can {
                // Access may have ended while the client was away.
                if floor.is_some_and(|floor| floor.diff) {
                    follow.gone.push((table.to_owned(), row, found.key.clone()));
                }
                continue;
            }
            let row_key = follow.watch.row(table, found.id);
            let (unwatched, _) = follow.watch.hold(follow.owner, row_key);
            // Not watched yet, so the replica does not hold it current; or
            // a new correlation's row.
            let ship = self
                .ships(
                    table,
                    found,
                    unwatched || fresh,
                    floor,
                    follow.identity,
                    follow.then.as_deref().unwrap_or(&follow.policies),
                )
                .await?;
            // A row that ships may point at rows the client never had:
            // its own support is followed whole.
            let below = if ship { None } else { floor };
            if ship {
                follow.out.push(found.clone());
            }
            if !nested.is_empty() {
                Box::pin(self.follow_support(nested, found, below, follow)).await?;
            }
        }
        Ok(())
    }

    /// Ship the readable edges of a gather from `value` and, transitively,
    /// from their parents, watching each frontier value so later edges
    /// reach the replica. A value the owner holds was followed already:
    /// cycles end.
    async fn follow_edges(
        &self,
        reach: &Reach<'_>,
        value: Sql,
        floor: Option<Floor>,
        follow: &mut Follow<'_>,
    ) -> Result<(), Error> {
        let mut frontier = vec![value];
        while let Some(value) = frontier.pop() {
            if matches!(value, Sql::Null) {
                continue;
            }
            let key = (
                reach.edges.to_owned(),
                reach.member.to_owned(),
                watch_key(&value),
            );
            let (_, new) = follow.watch.hold(follow.owner, wk(key));
            if !new {
                continue;
            }
            let filter = if reach.member == "id" {
                "id = ?1".to_owned()
            } else {
                format!("{} = ?1", quote(reach.member))
            };
            for found in self
                .images_where(reach.edges, false, &filter, &[&value])
                .await?
            {
                let row = RowUuid::from_bytes(found.id);
                let can = readable(
                    self,
                    &follow.policies,
                    reach.edges,
                    row,
                    &found.key,
                    follow.identity,
                )
                .await?;
                if follow.identity.is_some() {
                    follow
                        .held
                        .keep(follow.owner, reach.edges, row, &found.key, can);
                }
                if !can {
                    if floor.is_some_and(|floor| floor.diff) {
                        follow
                            .gone
                            .push((reach.edges.to_owned(), row, found.key.clone()));
                    }
                    continue;
                }
                frontier.extend(self.image_values(&found, reach.parent).await?);
                let row_key = follow.watch.row(reach.edges, found.id);
                let (unwatched, _) = follow.watch.hold(follow.owner, row_key);
                if self
                    .ships(
                        reach.edges,
                        &found,
                        unwatched,
                        floor,
                        follow.identity,
                        follow.then.as_deref().unwrap_or(&follow.policies),
                    )
                    .await?
                {
                    follow.out.push(found);
                }
            }
        }
        Ok(())
    }

    /// Stored tables stored table `table`'s read policy reads, as `author`
    /// (claims do not change which tables a policy names).
    pub(super) fn read_policy_tables(
        &self,
        schema: &Schema,
        table: &str,
        author: AuthorSubject,
    ) -> Result<BTreeSet<String>, Error> {
        let table = owned_table(schema, table)?;
        let session = self.session(author);
        let binding = BTreeMap::new();
        let claims = crate::compile::Session::default();
        let mut ctx = crate::compile::Ctx::new(schema, None, &claims, &binding);
        ctx.operation_policy(table, Operation::Select, "a", &session)?;
        let mut tables = ctx.tables;
        tables.remove(&table.stored);
        Ok(tables)
    }

    /// Whether written rows of `deps` may change what `author` can read in
    /// `table`. A dependency the read policy pins to a session value (`EXISTS
    /// memberships WHERE member = session.user ...`) matters only when a
    /// written row's old or new image holds that value; one it does not pin
    /// always matters.
    async fn policy_touched(
        &self,
        schema: &Schema,
        table: &str,
        author: AuthorSubject,
        deps: &[&String],
        written: &[((String, RowUuid, Vec<u8>), Vec<u64>)],
        values: &mut HashMap<(String, String), BTreeSet<String>>,
    ) -> Result<bool, Error> {
        let Some(policy) = owned_table(schema, table)?.policy(Operation::Select) else {
            return Ok(true);
        };
        let session = self.session(author);
        let mut pins = HashMap::new();
        if !super::fanout::policy_pins(schema, policy, &session, &mut pins) {
            return Ok(true);
        }
        let pins = super::fanout::stored_pins(schema, pins);
        for dep in deps {
            let Some(Some((column, value))) = pins.get(dep.as_str()) else {
                return Ok(true);
            };
            let key = ((*dep).clone(), column.clone());
            if !values.contains_key(&key) {
                let columns = BTreeSet::from([column.clone()]);
                let mut seen = BTreeSet::new();
                for ((t, row, branch), _) in written.iter().filter(|((t, ..), _)| t == *dep) {
                    for image in self.images(t, *row, branch, &columns).await {
                        for (_, value) in image.into_iter().filter(|(c, _)| c == column) {
                            // A value that could not be known may be the
                            // pinned one.
                            let Some(value) = value else {
                                return Ok(true);
                            };
                            seen.insert(value);
                        }
                    }
                }
                values.insert(key.clone(), seen);
            }
            if values[&key].contains(value) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Row images selected from `table` (or its history) by `filter`.
    async fn images_where(
        &self,
        table: &str,
        history: bool,
        filter: &str,
        params: &[&dyn crate::storage::ToSql],
    ) -> Result<Vec<Image>, Error> {
        let mut images = self
            .raw_images_where(table, history, filter, params)
            .await?;
        for image in &mut images {
            self.finish_image(image).await?;
        }
        Ok(images)
    }

    /// [`Self::images_where`]'s rows before [`Self::finish_image`]: their
    /// position, writer and state are final, their cells still as stored.
    async fn raw_images_where(
        &self,
        table: &str,
        history: bool,
        filter: &str,
        params: &[&dyn crate::storage::ToSql],
    ) -> Result<Vec<Image>, Error> {
        let name = if history {
            format!("{table}__h")
        } else {
            table.to_owned()
        };
        // An as-sent version is no image: it never syncs.
        let sql = if history {
            format!(
                "SELECT * FROM (SELECT * FROM {} WHERE (_state & {STATE_AS_SENT}) = 0) WHERE {filter}",
                quote(&name)
            )
        } else {
            format!("SELECT * FROM {} WHERE {filter}", quote(&name))
        };
        let mut statement = self.conn.prepare(&sql, true).map_err(storage)?;
        // A cached `SELECT *` prepared before its table gained a column
        // names the old columns until a step re-prepares it: the names are
        // read from the first row.
        let mut names: Vec<String> = Vec::new();
        let rows = statement
            .query_map(params, |r| {
                if names.is_empty() {
                    names = (0..r.column_count())
                        .map(|i| r.column_name(i).map(str::to_owned))
                        .collect::<Result<_, _>>()?;
                }
                let mut image = Image {
                    table: table.to_owned(),
                    id: [0; 16],
                    key: Vec::new(),
                    at: Pos::default(),
                    deleted: false,
                    content: true,
                    cells: Vec::new(),
                    written: None,
                    floor: None,
                    purged: false,
                };
                for (i, name) in names.iter().enumerate() {
                    match name.as_str() {
                        "rid" => {}
                        "id" => image.id = r.get::<_, Vec<u8>>(i)?.try_into().unwrap_or([0; 16]),
                        "_branch" => image.key = r.get(i)?,
                        "_clock" => image.at = Pos::from_t(r.get::<_, i64>(i)?),
                        "_state" => {
                            let state = r.get::<_, i64>(i)?;
                            image.deleted = state & STATE_DELETED != 0;
                            image.content = state & STATE_NO_CONTENT == 0;
                            image.purged = state & STATE_PURGED != 0;
                            if image.purged || state & STATE_HISTORY_DROPPED != 0 {
                                image.floor = Some(Pos::default());
                            }
                        }
                        // The authority's record of what the version was
                        // built on; never replicated.
                        "_base" | "_touched" => {}
                        "_writer" => {
                            image.written = writer_of_bytes(&r.get::<_, Vec<u8>>(i)?)
                                .map(|(node, tx)| (0, node, tx));
                        }
                        _ => image
                            .cells
                            .push((name.clone(), Cell::from(r.get::<_, Sql>(i)?))),
                    }
                }
                Ok(image)
            })
            .await
            .map_err(storage)?;
        let mut images = rows.collect::<Vec<_>>().await.map_err(storage)?;
        for image in &mut images {
            if image.floor.is_some() {
                image.floor = Some(self.image_history_floor(image).await?);
            }
            // A pending version's writer, as its row keeps it (`_writer`).
            image.written = match image.written {
                _ if image.at.accepted() => None,
                written => written.map(|(_, node, tx)| (image.at.seq, node, tx)),
            };
        }
        Ok(images)
    }

    async fn image_history_floor(&self, image: &Image) -> Result<Pos, Error> {
        if image.purged {
            return Ok(image.at);
        }
        let history = quote(&format!("{}__h", image.table));
        let oldest: Option<i64> = self
            .conn
            .cached_row(
                &format!(
                    "SELECT _clock FROM {history} WHERE id = ?1 AND _branch = ?2 \
                     AND _clock >= 0 AND _clock < ?3 AND _writer = X'' ORDER BY _clock LIMIT 1"
                ),
                crate::storage::params![image.id.to_vec(), &image.key, band_start(PENDING)],
                |row| row.get(0),
            )
            .await
            .optional()
            .map_err(storage)?;
        Ok(oldest.map_or(image.at, Pos::from_t).min(image.at))
    }

    /// A [`Self::raw_images_where`] image's cells as images carry them:
    /// authors resolved, chunked values as descriptors and enums by name.
    async fn finish_image(&self, image: &mut Image) -> Result<(), Error> {
        self.resolve_authors(image).await?;
        self.portable_large(image).await?;
        self.portable_enums(image)
    }

    /// Images carry enum cells by their variant names: a store's tags are
    /// its own (SPEC 10.8).
    fn portable_enums(&self, image: &mut Image) -> Result<(), Error> {
        let names = self.names();
        for (name, cell) in &mut image.cells {
            let Some(ty) = names
                .stored_type(&image.table, name)
                .filter(|ty| crate::values::is_enum_type(ty))
            else {
                continue;
            };
            let tags = names.tags().column(&image.table, name);
            let tags = tags.borrow();
            let named = |tag: i64| {
                tags.name(tag).map(str::to_owned).ok_or_else(|| {
                    Error::new(
                        ErrorCode::Storage,
                        format!("enum tag {tag} names no variant this store knows"),
                    )
                })
            };
            *cell = match cell {
                Cell::Int(tag) => Cell::Text(named(*tag)?.into_bytes()),
                Cell::Text(json) if crate::values::is_array_type(ty) => {
                    let items: Vec<serde_json::Value> = serde_json::from_slice(json)
                        .map_err(|e| Error::new(ErrorCode::Storage, format!("array cell: {e}")))?;
                    let items = items
                        .into_iter()
                        .map(|item| match item.as_i64() {
                            Some(tag) => named(tag).map(serde_json::Value::String),
                            None => Ok(item),
                        })
                        .collect::<Result<Vec<_>, Error>>()?;
                    Cell::Text(serde_json::Value::Array(items).to_string().into_bytes())
                }
                _ => continue,
            };
        }
        Ok(())
    }

    /// Images carry chunked values by their descriptors: epochs are local
    /// to one database.
    async fn portable_large(&self, image: &mut Image) -> Result<(), Error> {
        let physical_schema = self.physical();
        let Some(table) = physical_schema.tables.get(&image.table) else {
            return Ok(());
        };
        for (name, cell) in &mut image.cells {
            let Cell::Int(chunked) = cell else {
                continue;
            };
            if !table
                .by_stored_column(name)
                .is_some_and(crate::large::large_capable)
            {
                continue;
            }
            let value = self.chunks.descriptor(*chunked).await?;
            *cell = Cell::Large(
                jazz_types::large_values::encode_large_value_ref(&value)
                    .map_err(|e| Error::new(ErrorCode::Storage, format!("large value: {e}")))?,
            );
        }
        Ok(())
    }

    /// The values `cell`, a cell of an image of this store's, is held as
    /// in this store: the SQL value a cell that has one stores, and for a
    /// chunked cell ([`Cell::Large`]) each cell this store holds its value
    /// as ([`crate::large::cells_of`]). Queries compare chunked cells by
    /// identity (SPEC 19.5), so a row keyed, joined or correlated on a
    /// value over the inline limit matches the others on one of these:
    /// keys and follows over all of them never miss a row SQL matches,
    /// and wake or ship extra only for another cell of the same value.
    /// An image never carries a [`Cell::Delta`] (only the wire does).
    pub(crate) async fn stored_forms(&self, cell: &Cell) -> Result<Vec<Sql>, Error> {
        let Cell::Large(descriptor) = cell else {
            return Ok(vec![Sql::try_from(cell)?]);
        };
        let value = jazz_types::large_values::decode_large_value_ref(descriptor)
            .map_err(|e| Error::new(ErrorCode::Storage, format!("large value: {e}")))?;
        Ok(crate::large::cells_of(&self.conn, &value)
            .await?
            .into_iter()
            .map(Sql::Integer)
            .collect())
    }

    /// `column`'s cell of `image` as its [`Self::stored_forms`], leaving
    /// out NULL: none when the image has no such column or it is NULL.
    async fn image_values(&self, image: &Image, column: &str) -> Result<Vec<Sql>, Error> {
        let Some(cell) = image_cell(image, column) else {
            return Ok(Vec::new());
        };
        let mut values = self.stored_forms(&cell).await?;
        values.retain(|value| !matches!(value, Sql::Null));
        Ok(values)
    }

    /// `image`'s chunked cells as deltas over the version of the row
    /// `shipped` says the replica holds, and `shipped` updated for it
    /// (SPEC 19.8).
    async fn ship_deltas(
        &self,
        shipped: &mut HashMap<(String, [u8; 16], Vec<u8>), Pos>,
        image: &mut Image,
    ) -> Result<(), Error> {
        let held = shipped
            .get(&(image.table.clone(), image.id, image.key.clone()))
            .copied();
        hold_shipped(shipped, image, image.at);
        // A delta names its base by an authority seq: a relay's unsettled
        // version travels whole to its tab.
        let Some(at) = held.filter(|held| !image.deleted && held.accepted()) else {
            return Ok(());
        };
        let seq = at.seq;
        let row = RowUuid::from_bytes(image.id);
        let Some(base) = self
            .version_image(&image.table, row, &image.key, at)
            .await?
        else {
            return Ok(());
        };
        for (name, cell) in &mut image.cells {
            let Cell::Large(descriptor) = cell else {
                continue;
            };
            let Some((_, old)) = base.cells.iter().find(|(n, _)| n == name) else {
                continue;
            };
            let (Some(old), Ok(new)) = (
                self.large_of(&image.table, name, old).await?,
                jazz_types::large_values::decode_large_value_ref(descriptor),
            ) else {
                continue;
            };
            if let Some(delta) = large_delta::extend(seq, &old, &new) {
                *cell = Cell::Delta(delta);
            }
        }
        Ok(())
    }

    /// The version of a row at `at`, current or in history.
    async fn version_image(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        at: Pos,
    ) -> Result<Option<Image>, Error> {
        self.ranked_image(table, row, key, (at, None)).await
    }

    /// The image of version `at`, current or in history: a pending one by
    /// its writer too, when given, as two writers' can share a position.
    async fn ranked_image(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        at: Rank,
    ) -> Result<Option<Image>, Error> {
        let id = row.0.as_bytes().to_vec();
        let writer = at.1.filter(|_| !at.0.accepted());
        let found = self
            .images_where(
                table,
                false,
                "id = ?1 AND _branch = ?2 AND _clock = ?3",
                &[&id, &key, &at.0.t()],
            )
            .await?
            .pop()
            .filter(|image| writer.is_none() || rank(image).1 == writer);
        if found.is_some() {
            return Ok(found);
        }
        let images = match writer {
            Some((node, tx)) => {
                self.images_where(
                    table,
                    true,
                    "id = ?1 AND _branch = ?2 AND _clock = ?3 AND _writer = ?4",
                    &[&id, &key, &at.0.t(), &writer_bytes(node, tx)],
                )
                .await?
            }
            None => {
                self.images_where(
                    table,
                    true,
                    "id = ?1 AND _branch = ?2 AND _clock = ?3 ORDER BY _writer DESC",
                    &[&id, &key, &at.0.t()],
                )
                .await?
            }
        };
        Ok(images.into_iter().next())
    }

    /// The chunked value a cell of stored `table`'s `column` holds, as an
    /// image carries it (a descriptor) or as stored (an epoch cell).
    async fn large_of(
        &self,
        table: &str,
        column: &str,
        cell: &Cell,
    ) -> Result<Option<jazz_types::large_values::LargeValueRef>, Error> {
        match cell {
            Cell::Large(descriptor) => {
                Ok(jazz_types::large_values::decode_large_value_ref(descriptor).ok())
            }
            Cell::Int(chunked)
                if self
                    .physical()
                    .tables
                    .get(table)
                    .and_then(|table| table.by_stored_column(column))
                    .is_some_and(crate::large::large_capable) =>
            {
                self.chunks.descriptor(*chunked).await.map(Some)
            }
            _ => Ok(None),
        }
    }

    /// Images carry authors by their identity parts: codes are local to
    /// one database, so they never leave it.
    /// An update stamp stored as NULL is sent as the create stamp it
    /// equals.
    async fn resolve_authors(&self, image: &mut Image) -> Result<(), Error> {
        for i in 0..image.cells.len() {
            let Some(created) = crate::values::elided_as(&image.cells[i].0) else {
                continue;
            };
            if !matches!(image.cells[i].1, Cell::Null) {
                continue;
            }
            let stamp = image
                .cells
                .iter()
                .find(|(name, _)| name == created)
                .map(|(_, cell)| cell.clone());
            if let Some(stamp) = stamp {
                image.cells[i].1 = stamp;
            }
        }
        let mut cells = Vec::with_capacity(image.cells.len() + 2);
        for (name, cell) in std::mem::take(&mut image.cells) {
            if name != "$createdBy" && name != "$updatedBy" {
                cells.push((name, cell));
                continue;
            }
            let (account, issuer, subject) = match cell {
                Cell::Int(code) => {
                    let (account, issuer, subject) = self.author_parts(code).await?;
                    (
                        Cell::Blob(account.as_bytes().to_vec()),
                        Cell::Text(issuer.into_bytes()),
                        Cell::Text(subject.into_bytes()),
                    )
                }
                _ => (Cell::Null, Cell::Null, Cell::Null),
            };
            cells.push((format!("{name}.account"), account));
            cells.push((format!("{name}.identity.issuer"), issuer));
            cells.push((format!("{name}.identity.subject"), subject));
        }
        image.cells = cells;
        Ok(())
    }

    /// The stored cells of an image: author parts back to local codes.
    async fn stored_cells(&self, image: &Image) -> Result<Vec<(String, Sql)>, Error> {
        let mut cells = Vec::with_capacity(image.cells.len());
        type Parts = (Option<uuid::Uuid>, Option<String>, Option<String>);
        let mut parts: BTreeMap<&'static str, Parts> = BTreeMap::new();
        for (name, cell) in &image.cells {
            if let Cell::Large(descriptor) = cell {
                let value =
                    jazz_types::large_values::decode_large_value_ref(descriptor).map_err(|e| {
                        Error::new(
                            ErrorCode::Storage,
                            format!("large value from upstream: {e}"),
                        )
                    })?;
                cells.push((name.clone(), self.received_cell(&value).await?));
                continue;
            }
            // An enum cell travels by variant name (see `portable_enums`).
            if self
                .names()
                .stored_type(&image.table, name)
                .is_some_and(crate::values::is_enum_type)
            {
                cells.push((
                    name.clone(),
                    self.enum_cell(&image.table, name, Sql::try_from(cell)?)
                        .await?,
                ));
                continue;
            }
            let Some((stored, part)) = crate::values::author_part(name) else {
                cells.push((name.clone(), Sql::try_from(cell)?));
                continue;
            };
            let entry = parts.entry(stored).or_default();
            match (part, cell) {
                ("account", Cell::Blob(bytes)) => entry.0 = uuid::Uuid::from_slice(bytes).ok(),
                ("issuer", Cell::Text(text)) => entry.1 = String::from_utf8(text.clone()).ok(),
                ("subject", Cell::Text(text)) => entry.2 = String::from_utf8(text.clone()).ok(),
                _ => {}
            }
        }
        for (stored, parts) in parts {
            let code = match parts {
                (Some(account), Some(issuer), Some(subject)) => {
                    Sql::Integer(self.author_code(&(account, issuer, subject)).await?)
                }
                _ => Sql::Null,
            };
            cells.push((stored.to_owned(), code));
        }
        // An update stamp equal to the create stamp is stored as NULL.
        let stamps: BTreeMap<String, Sql> = cells
            .iter()
            .filter(|(name, _)| name == "$createdAt" || name == "$createdBy")
            .cloned()
            .collect();
        for (name, value) in &mut cells {
            if let Some(created) = crate::values::elided_as(name)
                && stamps.get(created) == Some(value)
            {
                *value = Sql::Null;
            }
        }
        Ok(cells)
    }

    /// Of the ids `ids`, those whose base row the reader may see through
    /// `mask`'s view: of the root table, rows the query matches on the
    /// base; of another table, rows the reader may read there.
    async fn masked(
        &self,
        policy: Option<AuthorSubject>,
        policies: &Schema,
        mask: &fanout::ViewMask,
        ids: &[RowUuid],
    ) -> Result<Vec<RowUuid>, Error> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        match &mask.base_query {
            Some(query) => {
                let mut out = Vec::new();
                for chunk in ids.chunks(500) {
                    #[cfg(any(test, feature = "testing"))]
                    self.mask_queries.set(self.mask_queries.get() + 1);
                    out.extend(
                        self.run(&query.narrowed(chunk), policy, &mask.base_read)
                            .await?
                            .iter()
                            .map(|row| row.id),
                    );
                }
                Ok(out)
            }
            None => {
                let mut out = Vec::new();
                for &row in ids {
                    let shown = self
                        .current_image(&mask.table, row, &mask.base)
                        .await?
                        .is_some_and(|image| !image.deleted || mask.base_read.include_deleted);
                    if shown
                        && readable(self, policies, &mask.table, row, &mask.base, policy).await?
                    {
                        out.push(row);
                    }
                }
                Ok(out)
            }
        }
    }

    /// The head rows of `mask`'s view that mask base rows the reader may
    /// see through it. A resumed read takes them all too: whether the
    /// reader may read one can have changed since without it changing.
    async fn masking_rows(
        &self,
        policy: Option<AuthorSubject>,
        policies: &Schema,
        mask: &fanout::ViewMask,
    ) -> Result<Vec<(String, RowUuid, Vec<u8>)>, Error> {
        let heads = self.mask_heads(mask).await?;
        Ok(self
            .masked(policy, policies, mask, &heads)
            .await?
            .into_iter()
            .map(|row| (mask.table.clone(), row, mask.head.clone()))
            .collect())
    }

    /// [`Self::masking_rows`], and the head rows whose base row could not
    /// be judged yet: its large values have not arrived here (they were
    /// requested when it was read). Those are judged again once they have
    /// (`Session::deferred_masks`), so one missing chunk holds back only
    /// its own row.
    ///
    /// A failed batch is split in halves until each part either succeeds
    /// or is one waiting row: `k` waiting rows of `n` cost at most about
    /// `2k·⌈log2 n⌉` more queries (`2n − 1` in all when every row waits),
    /// where one query per head row would cost `n`.
    async fn masking_rows_or_waiting(
        &self,
        policy: Option<AuthorSubject>,
        policies: &Schema,
        mask: &fanout::ViewMask,
    ) -> Result<(Vec<(String, RowUuid, Vec<u8>)>, Vec<RowUuid>), Error> {
        let mut parts = vec![self.mask_heads(mask).await?];
        let (mut masked, mut waiting) = (Vec::new(), Vec::new());
        while let Some(mut part) = parts.pop() {
            match self.masked(policy, policies, mask, &part).await {
                Ok(found) => masked.extend(found),
                Err(error) if crate::large::is_missing(&error) => {
                    if part.len() == 1 {
                        waiting.extend(part);
                    } else {
                        let rest = part.split_off(part.len() / 2);
                        parts.push(rest);
                        parts.push(part);
                    }
                }
                Err(error) => return Err(error),
            }
        }
        let masked = masked
            .into_iter()
            .map(|row| (mask.table.clone(), row, mask.head.clone()))
            .collect();
        Ok((masked, waiting))
    }

    /// The head rows of `mask`'s view: its head branch's rows, and a
    /// relay's markers of head rows it may not read, which mask for its
    /// sessions too.
    async fn mask_heads(&self, mask: &fanout::ViewMask) -> Result<Vec<RowUuid>, Error> {
        let mut heads: Vec<RowUuid> = self
            .images_where(&mask.table, false, "_branch = ?1", &[&mask.head])
            .await?
            .into_iter()
            .map(|image| RowUuid::from_bytes(image.id))
            .collect();
        heads.extend(
            self.withheld_ids(&mask.table, &mask.head)
                .await?
                .into_iter()
                .map(RowUuid::from_bytes),
        );
        Ok(heads)
    }

    /// Mark a row this replica may not read the current version of (see
    /// [`WITHHELD_DDL`]).
    async fn withhold(&self, table: &str, row: RowUuid, key: &[u8]) -> Result<(), Error> {
        if !self.withheld.get() {
            self.exec(WITHHELD_DDL, []).await.map_err(storage)?;
            self.withheld.set(true);
        }
        let id = row.0.as_bytes().to_vec();
        self.exec(
            "INSERT OR IGNORE INTO _jazz_withheld (tbl, id, _branch) VALUES (?1, ?2, ?3)",
            crate::storage::params![table, id, key],
        )
        .await
        .map_err(storage)?;
        self.changed
            .borrow_mut()
            .push((table.to_owned(), row, key.to_vec()));
        Ok(())
    }

    /// Lift a row's withheld marker, if it has one.
    async fn unwithhold(&self, table: &str, row: RowUuid, key: &[u8]) -> Result<(), Error> {
        if !self.withheld.get() {
            return Ok(());
        }
        let id = row.0.as_bytes().to_vec();
        let lifted = self
            .exec(
                "DELETE FROM _jazz_withheld WHERE tbl = ?1 AND id = ?2 AND _branch = ?3",
                crate::storage::params![table, id, key],
            )
            .await
            .map_err(storage)?;
        if lifted > 0 {
            self.changed
                .borrow_mut()
                .push((table.to_owned(), row, key.to_vec()));
        }
        Ok(())
    }

    /// Whether stored table `table` holds a version of `row` on any branch.
    async fn holds_id(&self, table: &str, row: RowUuid) -> Result<bool, Error> {
        self.conn
            .cached_row(
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM {} WHERE id = ?1)",
                    quote(table)
                ),
                [row.0.as_bytes().to_vec()],
                |r| r.get::<_, bool>(0),
            )
            .await
            .map_err(storage)
    }

    pub(super) async fn is_withheld(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<bool, Error> {
        if !self.withheld.get() {
            return Ok(false);
        }
        let id = row.0.as_bytes().to_vec();
        self.conn
            .cached_row(
                "SELECT count(*) FROM _jazz_withheld WHERE tbl = ?1 AND id = ?2 AND _branch = ?3",
                crate::storage::params![table, id, key],
                |r| r.get::<_, i64>(0),
            )
            .await
            .map(|count| count > 0)
            .map_err(storage)
    }

    /// The ids of `table` withheld on branch key `key`.
    async fn withheld_ids(&self, table: &str, key: &[u8]) -> Result<Vec<[u8; 16]>, Error> {
        if !self.withheld.get() {
            return Ok(Vec::new());
        }
        let mut statement = self
            .conn
            .prepare(
                "SELECT id FROM _jazz_withheld WHERE tbl = ?1 AND _branch = ?2",
                true,
            )
            .map_err(storage)?;
        let mut rows = statement
            .query_map(crate::storage::params![table, key], |r| {
                r.get::<_, Vec<u8>>(0)
            })
            .await
            .map_err(storage)?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await {
            if let Some(id) = row.ok().and_then(|id| id.try_into().ok()) {
                ids.push(id);
            }
        }
        Ok(ids)
    }

    /// Every image of each of `rows` in `table` (or its history).
    async fn images_of(
        &self,
        table: &str,
        history: bool,
        rows: impl IntoIterator<Item = RowUuid>,
    ) -> Result<Vec<Image>, Error> {
        self.images_matching(table, history, rows, |row| {
            vec![SqlValue::Blob(row.0.as_bytes().to_vec())]
        })
        .await
    }

    /// The images of `table` (or its history) that match one of `keys`, read
    /// a chunk of keys per statement. Reads of many images all go through
    /// here: an opening snapshot ships thousands, a later tick a few. A key
    /// binds to a row id, or to a row id, node code and seq (an [`ID_AT`]
    /// version, so a row with a long history reads only the versions asked
    /// for). A chunk binds its keys to the smallest of a few statement sizes
    /// that fits, the rest repeating its last key, so a lone key is one seek
    /// and every size stays prepared. The largest size fits the
    /// connection's bound-variable limit (100 on a Durable Object).
    async fn images_matching<K: Ord>(
        &self,
        table: &str,
        history: bool,
        keys: impl IntoIterator<Item = K>,
        bind: impl Fn(&K) -> Vec<SqlValue>,
    ) -> Result<Vec<Image>, Error> {
        const SIZES: [usize; 4] = [1, 8, 64, 512];
        // Each key once: a key in two chunks would match twice.
        let keys: Vec<Vec<SqlValue>> = keys
            .into_iter()
            .collect::<BTreeSet<_>>()
            .iter()
            .map(bind)
            .collect();
        let Some(arity) = keys.first().map(Vec::len) else {
            return Ok(Vec::new());
        };
        let variables = self.conn.max_parameters().map_err(storage)?;
        let largest = (variables / arity).clamp(1, SIZES[3]);
        let sizes: Vec<usize> = SIZES
            .into_iter()
            .filter(|size| *size < largest)
            .chain([largest])
            .collect();
        let mut images = Vec::new();
        for chunk in keys.chunks(largest) {
            let size = *sizes
                .iter()
                .find(|size| **size >= chunk.len())
                .expect("a chunk fits the largest size");
            let filter = match (arity, size) {
                (1, 1) => "id = ?1".to_owned(),
                (1, _) => {
                    let placeholders: Vec<String> = (1..=size).map(|i| format!("?{i}")).collect();
                    format!("id IN ({})", placeholders.join(", "))
                }
                (2, _) => {
                    let terms: Vec<String> = (0..size)
                        .map(|i| {
                            let at = 2 * i;
                            format!("(id = ?{} AND +_clock = ?{})", at + 1, at + 2)
                        })
                        .collect();
                    terms.join(" OR ")
                }
                _ => unreachable!("a key binds a row id or a version"),
            };
            let last = chunk.last().expect("a chunk is never empty");
            let params: Vec<&dyn crate::storage::ToSql> = chunk
                .iter()
                .chain(std::iter::repeat(last))
                .take(size)
                .flatten()
                .map(|value| value as &dyn crate::storage::ToSql)
                .collect();
            images.extend(self.images_where(table, history, &filter, &params).await?);
        }
        Ok(images)
    }

    /// The current images of each of `rows` in `table`, by row.
    async fn rows_images(
        &self,
        table: &str,
        rows: impl IntoIterator<Item = RowUuid>,
    ) -> Result<HashMap<RowUuid, Vec<Image>>, Error> {
        let mut by_row: HashMap<RowUuid, Vec<Image>> = HashMap::new();
        for image in self.images_of(table, false, rows).await? {
            by_row
                .entry(RowUuid::from_bytes(image.id))
                .or_default()
                .push(image);
        }
        Ok(by_row)
    }

    /// The images of `table` (or its history) at each of `versions`.
    async fn images_at(
        &self,
        table: &str,
        history: bool,
        versions: &[(RowUuid, Pos)],
    ) -> Result<HashMap<(RowUuid, Pos), Vec<Image>>, Error> {
        let mut found: HashMap<(RowUuid, Pos), Vec<Image>> = versions
            .iter()
            .map(|version| (*version, Vec::new()))
            .collect();
        // A current table holds a version or two of a row, read whole by
        // id; a history may hold thousands, so it reads only these.
        let images = if history {
            self.images_matching(table, history, versions.iter().copied(), |(row, at)| {
                vec![
                    SqlValue::Blob(row.0.as_bytes().to_vec()),
                    SqlValue::Integer(at.t()),
                ]
            })
            .await?
        } else {
            self.images_of(table, history, versions.iter().map(|(row, _)| *row))
                .await?
        };
        for image in images {
            if let Some(images) = found.get_mut(&(RowUuid::from_bytes(image.id), image.at)) {
                images.push(image);
            }
        }
        Ok(found)
    }

    /// The images of each of `versions` of `source`: in the current table,
    /// else in its history.
    async fn version_images(
        &self,
        source: &str,
        versions: &[(RowUuid, Pos)],
    ) -> Result<HashMap<(RowUuid, Pos), Vec<Image>>, Error> {
        let mut found = self.images_at(source, false, versions).await?;
        let missing: Vec<(RowUuid, Pos)> = versions
            .iter()
            .filter(|version| found[*version].is_empty())
            .copied()
            .collect();
        if !missing.is_empty() {
            found.extend(self.images_at(source, true, &missing).await?);
        }
        Ok(found)
    }

    /// The current image of each `(row, branch key)` of `keys` that has one.
    async fn current_images(
        &self,
        table: &str,
        keys: &BTreeSet<(RowUuid, Vec<u8>)>,
    ) -> Result<HashMap<(RowUuid, Vec<u8>), Image>, Error> {
        let mut found = HashMap::new();
        for image in self
            .images_of(table, false, keys.iter().map(|(row, _)| *row))
            .await?
        {
            let key = (RowUuid::from_bytes(image.id), image.key.clone());
            if keys.contains(&key) {
                found.insert(key, image);
            }
        }
        Ok(found)
    }

    /// Read the current images of `keys` (stored table, row, branch key)
    /// at once, for the stores that follow: a replica stores a message's
    /// images one by one, each after reading what it holds. Until
    /// [`Self::end_current_batch`], [`Self::current_image`] answers from
    /// these, and a store or drop of one of them forgets it.
    async fn begin_current_batch(
        &self,
        keys: impl IntoIterator<Item = (String, RowUuid, Vec<u8>)>,
    ) -> Result<(), Error> {
        let mut by_table: BTreeMap<String, BTreeSet<(RowUuid, Vec<u8>)>> = BTreeMap::new();
        {
            let client = self.client();
            let baselines = client.as_ref().map(|client| &client.baselines);
            for key in keys {
                // An image over a pending write's baseline replaces the
                // baseline, not the stored row.
                if baselines.is_some_and(|baselines| baselines.contains_key(&key)) {
                    continue;
                }
                let (table, row, key) = key;
                by_table.entry(table).or_default().insert((row, key));
            }
        }
        let mut batch = HashMap::new();
        for (table, keys) in by_table {
            let mut found = self.current_images(&table, &keys).await?;
            for (row, key) in keys {
                let image = found.remove(&(row, key.clone()));
                batch.insert((table.clone(), row, key), image);
            }
        }
        *self.current_batch.borrow_mut() = Some(batch);
        Ok(())
    }

    fn end_current_batch(&self) {
        self.current_batch.borrow_mut().take();
    }

    /// A store or drop of `(table, row, key)`: a batch read of it is stale.
    pub(crate) fn forget_current(&self, table: &str, row: RowUuid, key: &[u8]) {
        if let Some(batch) = self.current_batch.borrow_mut().as_mut() {
            batch.remove(&(table.to_owned(), row, key.to_vec()));
        }
    }

    pub(crate) async fn current_image(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<Option<Image>, Error> {
        if let Some(batch) = self.current_batch.borrow().as_ref()
            && let Some(image) = batch.get(&(table.to_owned(), row, key.to_vec()))
        {
            return Ok(image.clone());
        }
        let id = row.0.as_bytes().to_vec();
        Ok(self
            .images_where(table, false, "id = ?1 AND _branch = ?2", &[&id, &key])
            .await?
            .pop())
    }

    /// The writer (`_writer`) of a row's current version at `at`: empty for an
    /// accepted one, or when the row's current version is not at `at`.
    pub(crate) async fn current_writer(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        at: Pos,
    ) -> Result<Vec<u8>, Error> {
        if at.accepted() {
            return Ok(Vec::new());
        }
        Ok(self
            .conn
            .cached_row(
                &format!(
                    "SELECT _writer FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock = ?3",
                    quote(table)
                ),
                crate::storage::params![row.0.as_bytes().to_vec(), key, at.t()],
                |r| r.get(0),
            )
            .await
            .optional()
            .map_err(storage)?
            .unwrap_or_default())
    }

    /// The accepted position of the version that superseded the row's
    /// version at `at`, current or in history: the first one after it.
    /// `None` while `at` is current or pending, or when no accepted
    /// version follows it here.
    async fn superseded_at(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        at: Pos,
    ) -> Result<Option<Pos>, Error> {
        if !at.accepted() {
            return Ok(None);
        }
        let mut next: Option<i64> = None;
        for name in [table.to_owned(), format!("{table}__h")] {
            let found: Option<i64> = self
                .conn
                .cached_row(
                    &format!(
                        "SELECT MIN(_clock) FROM {} \
                         WHERE id = ?1 AND _branch = ?2 AND _clock > ?3 AND _clock <= ?4",
                        quote(&name)
                    ),
                    crate::storage::params![
                        row.0.as_bytes().to_vec(),
                        key,
                        at.t(),
                        Pos::SETTLED.t()
                    ],
                    |r| r.get(0),
                )
                .await
                .map_err(storage)?;
            next = match (next, found) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
        }
        Ok(next.map(Pos::from_t))
    }

    async fn put_image(&self, image: &Image, history: bool) -> Result<(), Error> {
        let row = RowUuid::from_bytes(image.id);
        let w = match image.written {
            _ if image.at.accepted() => Vec::new(),
            Some((_, node, tx)) => writer_bytes(node, tx),
            None => {
                self.current_writer(&image.table, row, &image.key, image.at)
                    .await?
            }
        };
        if !history {
            self.forget_current(&image.table, row, &image.key);
        }
        let mut values = vec![
            Sql::Blob(image.id.to_vec()),
            Sql::Blob(image.key.clone()),
            Sql::Integer(image.at.t()),
            Sql::Integer(
                if image.deleted { STATE_DELETED } else { 0 }
                    | if image.content { 0 } else { STATE_NO_CONTENT }
                    | image.history_state(),
            ),
        ];
        values.push(Sql::Blob(w));
        let mut columns = Vec::new();
        for (column, value) in self.stored_cells(image).await? {
            columns.push(column);
            values.push(value);
        }
        let sql = {
            let mut inserts = self.image_inserts.borrow_mut();
            let (known, sql) = inserts
                .entry((image.table.clone(), history))
                .or_insert_with(|| (Vec::new(), String::new()));
            if sql.is_empty() || *known != columns {
                let name = if history {
                    format!("{}__h", image.table)
                } else {
                    image.table.clone()
                };
                let meta = ["id", "_branch", "_clock", "_state", "_writer"];
                let names: Vec<String> = meta
                    .iter()
                    .map(|name| (*name).to_owned())
                    .chain(columns.iter().map(|column| quote(column)))
                    .collect();
                let placeholders: Vec<String> =
                    (1..=values.len()).map(|i| format!("?{i}")).collect();
                let verb = if history {
                    "INSERT OR IGNORE"
                } else {
                    "INSERT"
                };
                *sql = format!(
                    "{verb} INTO {} ({}) VALUES ({})",
                    quote(&name),
                    names.join(", "),
                    placeholders.join(", ")
                );
                *known = columns;
            }
            sql.clone()
        };
        self.exec(&sql, params_from_iter(values.iter()))
            .await
            .map_err(storage)?;
        if history {
            self.prune_history(
                self.retention_of(self.owner_version.get())
                    .contains(&image.table),
                &image.table,
                RowUuid::from_bytes(image.id),
                &image.key,
            )
            .await?;
        }
        Ok(())
    }

    /// Drop a row's current version and its history from `from` up.
    /// The dropped image is kept for dispatch: keyed invalidation reads old
    /// images from history, which this removes.
    async fn drop_row(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        from: Pos,
    ) -> Result<(), Error> {
        // A whole row leaving (an eviction): a mark or copy row stays while
        // its target row's image does, and goes with it (E2EE §5.7,
        // `INV-E2EE-MERGE-7`).
        let whole = from == Pos::default();
        if whole && self.merge_target_held(table, row).await? {
            return Ok(());
        }
        self.drop_row_versions(table, row, key, from).await?;
        if whole && !self.authority.get() {
            self.drop_target_merge_rows(table, row, key).await?;
        }
        Ok(())
    }

    async fn drop_row_versions(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        from: Pos,
    ) -> Result<(), Error> {
        if let Some(image) = self.current_image(table, row, key).await? {
            self.gone.borrow_mut().push(image);
        }
        self.forget_current(table, row, key);
        let id = row.0.as_bytes().to_vec();
        self.exec(
            &format!(
                "DELETE FROM {} WHERE id = ?1 AND _branch = ?2",
                quote(table)
            ),
            crate::storage::params![id, key],
        )
        .await
        .map_err(storage)?;
        self.exec(
            &format!(
                "DELETE FROM {} WHERE id = ?1 AND _branch = ?2 AND (_clock >= ?3 OR (_clock < 0 AND ?3 < ?4))",
                quote(&format!("{table}__h"))
            ),
            crate::storage::params![
                id,
                key,
                from.t(),
                if self.me.get() == ACCEPTED {
                    0
                } else {
                    band_start(PENDING)
                }
            ],
        )
        .await.map_err(storage)?;
        self.changed
            .borrow_mut()
            .push((table.to_owned(), row, key.to_vec()));
        Ok(())
    }

    /// The target's content is leaving. Its marks and resolutions may also
    /// contain that content and must be removed even if a tombstone stays.
    async fn drop_target_merge_rows(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<(), Error> {
        for merge in self.merge_row_ids_of_target(table, row, key).await? {
            let merges = self.merge_table()?.stored;
            self.drop_row_versions(&merges, merge, &[], Pos::default())
                .await?;
        }
        Ok(())
    }

    /// Merge one server version into the replica: newer replaces current
    /// (which becomes history), older lands in history (an as-of answer).
    async fn merge_image(&self, image: &Image) -> Result<(), Error> {
        let row = RowUuid::from_bytes(image.id);
        let at = rank(image);
        let current = self
            .current_image(&image.table, row, &image.key)
            .await?
            .map(|current| (rank(&current), current));
        match current {
            None => {
                self.put_image(image, false).await?;
                self.changed
                    .borrow_mut()
                    .push((image.table.clone(), row, image.key.clone()));
            }
            Some((held, current)) if held == at => {
                if image.history_state() & !current.history_state() != 0 {
                    self.exec(
                        &format!(
                            "UPDATE {} SET _state = _state | ?3 WHERE id = ?1 AND _branch = ?2",
                            quote(&image.table)
                        ),
                        crate::storage::params![
                            image.id.to_vec(),
                            &image.key,
                            image.history_state()
                        ],
                    )
                    .await
                    .map_err(storage)?;
                    self.forget_current(&image.table, row, &image.key);
                    self.changed
                        .borrow_mut()
                        .push((image.table.clone(), row, image.key.clone()));
                }
            }
            Some((_, current)) if current.purged => {}
            Some((held, _)) if relay_older(held, at) => {
                if self.non_durable.get() {
                    self.put_image(image, true).await?;
                    self.changed
                        .borrow_mut()
                        .push((image.table.clone(), row, image.key.clone()));
                }
            }
            Some((held, current)) if held < at || !held.0.accepted() => {
                // A relay's newer version: its older one stays as history.
                let relay_newer = self.non_durable.get() && !held.0.accepted() && held < at;
                if !image.purged && (held.0.accepted() || relay_newer) {
                    self.put_image(&current, true).await?;
                }
                let floor = if relay_newer {
                    Pos::from_t(at.0.t() + 1)
                } else {
                    Pos::UNSETTLED
                };
                self.drop_row(&image.table, row, &image.key, floor).await?;
                // An accepted version that replaces a relay's unsettled one
                // may be one this replica already held as history (the one
                // the relay's was over): it is current now, not both.
                self.forget_history_version(&image.table, row, &image.key, at)
                    .await?;
                self.put_image(image, false).await?;
            }
            // An older version: history reads of the row change.
            Some(_) => {
                self.put_image(image, true).await?;
                self.changed
                    .borrow_mut()
                    .push((image.table.clone(), row, image.key.clone()));
            }
        }
        Ok(())
    }

    async fn apply_history_floor(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        floor: Pos,
        purged: bool,
    ) -> Result<(), Error> {
        if purged {
            self.drop_target_merge_rows(table, row, key).await?;
        }
        let history = quote(&format!("{table}__h"));
        let deleted = self
            .exec(
                &format!(
                    "DELETE FROM {history} WHERE id = ?1 AND _branch = ?2 AND
                 (?3 OR (_writer = X'' AND _clock >= 0 AND _clock < ?4)
                     OR (_clock < 0 AND (_state & {STATE_AS_SENT}) <> 0))"
                ),
                crate::storage::params![
                    row.0.as_bytes().to_vec(),
                    key,
                    purged,
                    floor.t().min(band_start(PENDING))
                ],
            )
            .await
            .map_err(storage)?;
        if deleted != 0 {
            self.forget_current(table, row, key);
            self.changed
                .borrow_mut()
                .push((table.to_owned(), row, key.to_vec()));
        }
        Ok(())
    }

    /// Remove version `at` of a row from history, as it becomes current.
    async fn forget_history_version(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        at: Rank,
    ) -> Result<(), Error> {
        let w =
            at.1.map_or_else(Vec::new, |(node, tx)| writer_bytes(node, tx));
        self.exec(
            &format!(
                "DELETE FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock = ?3 AND _writer = ?4",
                quote(&format!("{table}__h"))
            ),
            crate::storage::params![row.0.as_bytes().to_vec(), key, at.0.t(), w],
        )
        .await
        .map_err(storage)?;
        Ok(())
    }

    async fn evict(&self, table: &str, row: RowUuid, key: &[u8]) -> Result<(), Error> {
        self.drop_row(table, row, key, Pos::default()).await
    }

    /// The server evicted a row: this reader cannot read it. A row pending
    /// commits touch settles as absent and they replay over that; returns
    /// whether to rebase.
    async fn receive_eviction(&self, table: &str, row: RowUuid, key: &[u8]) -> Result<bool, Error> {
        let row_key = (table.to_owned(), row, key.to_vec());
        let overlaid = self
            .client_mut()
            .expect("client")
            .baselines
            .get_mut(&row_key)
            .is_some_and(|baseline| {
                *baseline = None;
                true
            });
        self.evict(table, row, key).await?;
        Ok(overlaid)
    }

    /// The rows own commit `tx` wrote, each as this store holds it at
    /// `tx` and by the commit's first op that writes it, for the authority
    /// to hold (see [`Expected`]). `over`: the rows this replica held a
    /// version of before (settled, or an own earlier pending commit's),
    /// which the commit did not create.
    async fn expected_rows(
        &self,
        tx: u64,
        ops: &[StagedOp],
        rows: &[RowKey],
        over: &HashSet<RowKey>,
    ) -> Result<Vec<Expected>, Error> {
        let by_row = self.row_ops(ops);
        let mut expected = Vec::new();
        for row_key @ (table, row, key) in rows {
            let Some(row_ops) = by_row.get(&(table.clone(), *row)) else {
                continue;
            };
            let (Some(&first), Some(&last)) = (row_ops.first(), row_ops.last()) else {
                continue;
            };
            let Some(image) = self
                .ranked_image(table, *row, key, self.own_rank(tx))
                .await?
            else {
                continue;
            };
            let clocked = |op: usize| ops[op].updated_at_ms().is_none();
            let created = if over.contains(row_key) {
                Created::Beneath
            } else if clocked(first) {
                Created::Clocked
            } else {
                Created::Explicit
            };
            expected.push(Expected {
                op: first as u32,
                key: key.clone(),
                image,
                created,
                updated_clocked: clocked(last),
            });
        }
        Ok(expected)
    }

    /// The rows of own commit `tx` the server did not ship (`as_written`): its
    /// version at authority `seq` is the one this replica wrote, stamped at
    /// `accepted_at`, so that becomes the settled image. Returns those
    /// images, the rows it cannot install so (to ask for whole), and how
    /// many of those are digest mismatches. A row is not installed if its
    /// image is not the authority's version (its digest differs: the
    /// authority's inference missed a difference, such as a stamp by
    /// another author), this store has no image of it as the upstream
    /// names it (written under another schema version, or its catalogue
    /// changed since), or it lacks the row's create stamp. Changes nothing.
    async fn as_written_images(
        &self,
        tx: u64,
        seq: u64,
        accepted_at: Option<u64>,
        as_written: &[AsWritten],
    ) -> Result<(Vec<Image>, Vec<WholeRow>), Error> {
        let pending = self.client().expect("client").pending.clone();
        let mut images = Vec::new();
        let mut whole = Vec::new();
        for written in as_written {
            let (table, row, key, mut image, needs_created) = {
                let queue = pending.borrow();
                let Some(pending) = queue.get(tx) else {
                    return Ok((images, whole));
                };
                let row = pending
                    .ops
                    .get(written.op as usize)
                    .and_then(StagedOp::row)
                    .and_then(|row| {
                        pending
                            .rows
                            .iter()
                            .find(|(_, r, key)| *r == row && *key == written.key)
                    });
                let Some((table, row, key)) = row else {
                    return Err(unsupported(format!(
                        "fate of commit {tx} holds a row of op {} it did not write",
                        written.op
                    )));
                };
                let entry = match &pending.expected {
                    Some(expected) => {
                        let Some(entry) = expected
                            .iter()
                            .find(|e| e.op == written.op && e.key == written.key)
                        else {
                            return Err(unsupported(format!(
                                "fate of commit {tx} holds a row of op {} it did not expect",
                                written.op
                            )));
                        };
                        let same = echo_digest(&entry.image) == written.digest;
                        same.then_some(entry)
                    }
                    None => None,
                };
                let needs_created = entry.is_some_and(|entry| entry.created == Created::Beneath);
                let image = entry.zip(accepted_at).map(|(entry, at)| entry.accepted(at));
                (table.clone(), *row, key.clone(), image, needs_created)
            };
            if needs_created && image.is_some() {
                match self.settled_created(&table, row, &key).await? {
                    Some(created) => {
                        if let Some((_, stamp)) = image
                            .as_mut()
                            .and_then(|i| i.cells.iter_mut().find(|(name, _)| name == STAMPS[0]))
                        {
                            *stamp = created;
                        }
                    }
                    None => image = None,
                }
            }
            match image {
                Some(mut image) => {
                    image.at = Pos::at(seq);
                    images.push(image);
                }
                None => whole.push((table, *row.0.as_bytes(), key)),
            }
        }
        Ok((images, whole))
    }

    /// The `$createdAt` of a row's settled version beneath pending writes:
    /// the cached baseline (which an earlier fate in the same batch may
    /// just have installed), or the stored one.
    async fn settled_created(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<Option<Cell>, Error> {
        let stored = self
            .client()
            .expect("client")
            .baselines
            .get(&(table.to_owned(), row, key.to_vec()))
            .cloned()
            .flatten();
        let beneath = match stored {
            Some(image) => Some(image),
            None => self.upstream_baseline(table, row, key).await?,
        };
        Ok(beneath.and_then(|beneath| {
            beneath
                .cells
                .into_iter()
                .find(|(name, _)| name == STAMPS[0])
                .map(|(_, created)| created)
        }))
    }

    /// The rows a resent commit that landed at `at` wrote: each branch key
    /// its row has now, or had at `at` (since superseded). They ship to
    /// the writer as they are now, with the version at `at` if superseded.
    async fn resent_rows(&self, ops: &[StagedOp], at: Pos) -> Result<Vec<RowKey>, Error> {
        let mut out = BTreeSet::new();
        for op in ops {
            let Some(row) = op.row() else { continue };
            let table = op.table();
            let sql = format!(
                "SELECT _branch FROM {} WHERE id = ?1 UNION SELECT _branch FROM {} WHERE {ID_AT}",
                quote(table),
                quote(&format!("{table}__h"))
            );
            let mut statement = self.conn.prepare(&sql, true).map_err(storage)?;
            let keys: Vec<Vec<u8>> = statement
                .query_map(
                    crate::storage::params![row.0.as_bytes().to_vec(), at.t()],
                    |r| r.get(0),
                )
                .await
                .map_err(storage)?
                .collect::<_>()
                .await
                .map_err(storage)?;
            for key in keys {
                out.insert((table.to_owned(), row, key));
            }
        }
        Ok(out.into_iter().collect())
    }

    /// The (stored table, id, key) of the rows a commit at `seq` wrote.
    async fn written_rows(
        &self,
        ops: &[StagedOp],
        seq: u64,
    ) -> Result<Vec<(String, RowUuid, Vec<u8>)>, Error> {
        let mut out = BTreeSet::new();
        for op in ops {
            let Some(row) = op.row() else { continue };
            let table = op.table();
            let sql = format!("SELECT _branch FROM {} WHERE {ID_AT}", quote(table));
            let mut statement = self.conn.prepare(&sql, true).map_err(storage)?;
            let keys: Vec<Vec<u8>> = statement
                .query_map(
                    crate::storage::params![row.0.as_bytes().to_vec(), self.own_pos(seq).t()],
                    |r| r.get(0),
                )
                .await
                .map_err(storage)?
                .collect::<_>()
                .await
                .map_err(storage)?;
            for key in keys {
                out.insert((table.to_owned(), row, key));
            }
        }
        Ok(out.into_iter().collect())
    }

    /// The upstream image beneath pending local writes. A replay that
    /// leaves the row untouched keeps it current; otherwise snapshot()
    /// preserved it in history. The row/branch/sequence primary key bounds
    /// the lookup independently of unrelated rows and older versions.
    async fn upstream_baseline(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<Option<Image>, Error> {
        let id = row.0.as_bytes().to_vec();
        if let Some(image) = self.current_image(table, row, key).await?
            && !self.own_version(&image)
        {
            return Ok(Some(image));
        }
        // Only the version found is finished: a row's history holds every
        // version it had, and finishing one re-encodes its chunked cells.
        let Some(mut image) = self
            .raw_images_where(
                table,
                true,
                "id = ?1 AND _branch = ?2 AND _clock >= 0 ORDER BY _clock DESC, _writer DESC",
                &[&id, &key],
            )
            .await?
            .into_iter()
            .find(|image| !self.own_version(image))
        else {
            return Ok(None);
        };
        self.finish_image(&mut image).await?;
        Ok(Some(image))
    }

    /// Whether `image` is a version of one of this store's own unsettled
    /// commits (on a relay, or of a session commit it carries), by its
    /// writer (node, tx): a relay may hold a commit at a bounded clock, so
    /// its echo of the commit can be at another position than the writer's.
    pub(crate) fn own_version(&self, image: &Image) -> bool {
        let Some((_, node, tx)) = image.written.filter(|_| !image.at.accepted()) else {
            return false;
        };
        self.own_order
            .borrow()
            .values()
            .any(|&(_, n, t)| (n, t) == (node, tx))
            || self.client().is_some_and(|client| {
                client.pending.borrow().iter().any(|p| {
                    let (_, n, t) = p.order();
                    (n, t) == (node, tx)
                })
            })
    }
}

// ---- persisted sync state --------------------------------------------------

/// Sync state lives in the store itself, written in the same SQLite
/// transaction as the rows it describes, so a crash never separates a local
/// write from its upload record, or a server commit from its dedupe entry.
///
/// A pending commit is stored in tables shaped like the rows it writes,
/// not as an encoded message, so that a change to how commits travel never
/// strands an offline write (see `sync_pending.rs` for the layout), and
/// `_jazz_pending_rows` holds the local rows it wrote. Ops name tables and
/// columns by stored names, so a commit is the same whichever schema
/// version wrote it or the store reopens under. Deleting a commit's
/// `_jazz_pending` row once it settles deletes the rest with it.
/// A row's values over the inline limit live in large-value storage, so a
/// stored op is about the size of the row it writes, however large the
/// commit: a store with a small value limit (a Durable Object's 2 MiB)
/// keeps any commit whose rows it can hold, even one that travels in
/// several frames.
///
/// A commit is named by its writer's (node, tx). `_jazz_nodes` interns each
/// node as a small code `n` (and records which identity owns it, see
/// `claim_node`), and `_jazz_transactions` keeps one row per commit this
/// store knows of under that code: `t` the position it landed at (a
/// [`Pos::t`], NULL once rejected): an accepted one, or on a relay the
/// pending one it holds the commit at; and `result` the
/// fate this store recorded for it as a server (NULL when it only learned
/// where the commit landed).
pub(crate) const SYNC_DDL: &str = "\
    CREATE TABLE IF NOT EXISTS _jazz_pending_rows (tx INTEGER NOT NULL, n INTEGER NOT NULL, tbl TEXT NOT NULL, id BLOB NOT NULL, key BLOB NOT NULL, PRIMARY KEY (tx, n));\
    CREATE TRIGGER IF NOT EXISTS _jazz_pending_forget AFTER DELETE ON _jazz_pending BEGIN \
     DELETE FROM _jazz_pending_ops WHERE tx = OLD.tx; \
     DELETE FROM _jazz_pending_cells WHERE tx = OLD.tx; \
     DELETE FROM _jazz_pending_deltas WHERE tx = OLD.tx; \
     DELETE FROM _jazz_pending_reads WHERE tx = OLD.tx; \
     DELETE FROM _jazz_pending_read_rows WHERE tx = OLD.tx; \
     DELETE FROM _jazz_pending_rows WHERE tx = OLD.tx; END;\
    CREATE TABLE IF NOT EXISTS _jazz_meta (k TEXT PRIMARY KEY, v BLOB NOT NULL);\
    CREATE TABLE IF NOT EXISTS _jazz_authors (n INTEGER PRIMARY KEY, account BLOB NOT NULL, issuer TEXT NOT NULL, subject TEXT NOT NULL, UNIQUE (account, issuer, subject));\
    CREATE TABLE IF NOT EXISTS _jazz_nodes (n INTEGER PRIMARY KEY, node BLOB NOT NULL UNIQUE, author INTEGER);\
    CREATE TABLE IF NOT EXISTS _jazz_transactions (n INTEGER NOT NULL, tx INTEGER NOT NULL, t INTEGER, result BLOB, PRIMARY KEY (n, tx)) WITHOUT ROWID;\
    CREATE INDEX IF NOT EXISTS _jazz_transactions_by_t ON _jazz_transactions (t);";

/// The retry store for refused commits, with each one's ops in
/// `_jazz_rejected_ops` and its cell and delta tables, laid out as the
/// pending ones are. It is created by the first refusal it keeps, not
/// on open, so that opening an existing store without writing leaves the
/// file byte-identical.
const REJECTED_DDL: &str = "CREATE TABLE IF NOT EXISTS _jazz_rejected \
     (tx INTEGER PRIMARY KEY, error BLOB NOT NULL, serializable INTEGER NOT NULL)";

/// Rows a replica holds no image of because it may not read their current
/// version, by (stored table, id, branch key): in a branch view over a
/// base, each still masks the base's row of the id (ch. 8 §8.4). Created
/// by the first such eviction, so that opening an existing store without
/// one leaves the file byte-identical.
pub(crate) const WITHHELD_DDL: &str = "CREATE TABLE IF NOT EXISTS _jazz_withheld \
    (tbl TEXT NOT NULL, id BLOB NOT NULL, _branch BLOB NOT NULL, PRIMARY KEY (tbl, id, _branch)) \
    WITHOUT ROWID";

/// Per remote query, the authority seq its result was last settled
/// through (see `ActiveRead::through`). Created by the first settlement,
/// so that opening an existing store without one leaves the file
/// byte-identical.
const WATERMARKS_DDL: &str = "CREATE TABLE IF NOT EXISTS _jazz_watermarks \
    (key BLOB PRIMARY KEY, through INTEGER NOT NULL, context BLOB) WITHOUT ROWID";

/// A remote query's `_jazz_watermarks` key: what it reads, and as whom.
/// How far it reaches (tier and wait) is not part of it: every tier's
/// result settles from the same server state.
fn watermark_key(
    query: &Query,
    binding: &BTreeMap<String, Value>,
    include_deleted: bool,
    view: &ReadViewSourceSpec,
    author: AuthorSubject,
) -> [u8; 32] {
    let mut hasher = jazz_types::sha256::Hasher::new();
    // A current-state read keeps the key it had before views were part of
    // it, so its resume point survives the upgrade.
    match view {
        ReadViewSourceSpec::Current => {
            hasher.update(&encode(&(query, binding, include_deleted)));
        }
        view => {
            hasher.update(&encode(&(query, binding, include_deleted, view)));
        }
    }
    hasher.update(format!("{author:?}").as_bytes());
    *hasher.finalize().as_bytes()
}

/// Owns a fetch's transient request state, including when its future is cancelled.
struct PendingFetch<
    'a,
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    db: &'a Db<Driver>,
    asked: Option<(u64, u64)>,
}

pub(super) enum ReadCleanup {
    Once(u64),
    Subscription {
        query: Box<Query>,
        binding: BTreeMap<String, Value>,
        include_deleted: bool,
        view: ReadViewSourceSpec,
        reach: RemoteReach,
    },
}

impl ReadCleanup {
    pub(super) fn release<Driver: SqlConnection + Send>(self, inner: &Store<Driver>) {
        match self {
            Self::Once(id) => {
                if let Some(mut client) = inner.client_mut() {
                    client.forget_once(id);
                }
            }
            Self::Subscription {
                query,
                binding,
                include_deleted,
                view,
                reach,
            } => {
                inner.release_remote(&query, &binding, include_deleted, &view, reach);
            }
        }
    }
}

impl<Driver: SqlConnection + Send> Drop for PendingFetch<'_, Driver> {
    fn drop(&mut self) {
        if let Some((id, _)) = self.asked {
            self.db.inner.release_read(ReadCleanup::Once(id));
        }
    }
}

type RowKey = (String, RowUuid, Vec<u8>);

fn encode<T: Serialize>(value: &T) -> Vec<u8> {
    postcard::to_allocvec(value).expect("encode sync state")
}

/// A stored sync record. One written in another layout is refused as an
/// unsupported storage format rather than misread: it must decode exactly,
/// with no bytes left over.
fn decode_stored<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
    match postcard::take_from_bytes(bytes) {
        Ok((value, [])) => Ok(value),
        Ok((_, rest)) => Err(crate::format::unsupported(format_args!(
            "a stored sync record has {} trailing bytes",
            rest.len()
        ))),
        Err(error) => Err(crate::format::unsupported(format_args!(
            "a stored sync record does not decode ({error})"
        ))),
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Pulls of `wanted` nodes, each through the received row version
    /// whose tree holds it, with the ranges reads of each tree wait on
    /// (SPEC 19.8). A node no received version holds is unavailable.
    async fn pulls(
        &self,
        wanted: Vec<ChunkRequest>,
        spans: &HashMap<[u8; 32], std::ops::Range<u64>>,
    ) -> Result<Vec<WirePull>, Error> {
        let mut by_root: BTreeMap<[u8; 32], WirePull> = BTreeMap::new();
        for request in wanted {
            let Some((root, via)) = crate::large::via_of(&self.conn, &request.object_hash).await?
            else {
                self.mark_unavailable(request);
                continue;
            };
            by_root
                .entry(root)
                .or_insert_with(|| WirePull {
                    table: via.table,
                    id: via.id,
                    key: via.key,
                    at: via.at,
                    root,
                    nodes: Vec::new(),
                    span: spans.get(&root).map(|span| (span.start, span.end)),
                })
                .nodes
                .push(request.object_hash);
        }
        Ok(by_root.into_values().collect())
    }

    /// The upstream cannot supply `request` on this link: it is not asked
    /// for again, and reads that need it fail with why, until
    /// [`Self::clear_unavailable`]. The only way a node becomes unavailable,
    /// so the client's set and the chunk cache's refusals stay one set.
    fn mark_unavailable(&self, request: ChunkRequest) {
        self.chunks.refuse(&request);
        let client = &mut *self.client_mut().expect("client");
        client.port.queues.requested.borrow_mut().remove(&request);
        client.port.queues.unavailable.borrow_mut().insert(request);
    }

    /// Unavailable nodes may be supplied now (a new link, or a version that
    /// may hold them): they are asked for again. Clears both halves of the
    /// set [`Self::mark_unavailable`] fills.
    fn clear_unavailable(&self) {
        self.chunks.clear_refused();
        if let Some(client) = self.client_mut() {
            client.port.queues.unavailable.borrow_mut().clear();
        }
    }

    /// Store requested nodes the server sent.
    async fn receive_chunks(
        &self,
        nodes: Vec<WireChunk>,
        missing: Vec<WireChunkRef>,
    ) -> Result<(), Error> {
        for node in nodes {
            let request = node.request();
            // Only nodes this replica asked for, or that a parent it holds
            // names (a range pull sends them parents first), verified
            // against the hash it learned from the parent or descriptor.
            let requested = self
                .client()
                .expect("client")
                .port
                .queues
                .requested
                .borrow_mut()
                .remove(&request);
            if requested || crate::large::has_parent(&self.conn, &request.object_hash).await? {
                crate::large::install_fetched(&self.conn, &self.chunks, &request, node.bytes)
                    .await?;
            }
        }
        let parked = self
            .sessions
            .borrow()
            .iter()
            .any(|session| !session.parked_pulls.is_empty());
        for missing in missing {
            self.mark_unavailable(missing.request());
        }
        let client = &mut *self.client_mut().expect("client");
        client.arrived = true;
        // Pulls this relay parked for its sessions are answered now, and so
        // are its sessions' subscriptions that waited on these chunks: the
        // tick re-runs them after this serving pass, so they go out on the
        // one that follows. Without it they wait for an unrelated tick, which
        // a host that ticks when asked never runs.
        client.relay_ready |= parked || !self.sessions.borrow().is_empty();
        Ok(())
    }

    /// Nodes this relay's upstream stored (or, one that does not
    /// acknowledge, was handed): the sessions' pushes waiting for them
    /// are acknowledged once all theirs are.
    fn stored_upstream(&self, hashes: Vec<[u8; 32]>) {
        if self.sessions.borrow().is_empty() || hashes.is_empty() {
            return;
        }
        if let Some(mut client) = self.client_mut() {
            client.stored_upstream.extend(hashes.iter().copied());
        }
        let count = self.sessions.borrow().len();
        for index in 0..count {
            {
                let mut sessions = self.sessions.borrow_mut();
                let session = &mut sessions[index];
                if !session.open || session.pushes.is_empty() {
                    continue;
                }
                for pending in &mut session.pushes {
                    for hash in &hashes {
                        pending.remove(hash);
                    }
                }
            }
            self.flush_push_acks(index);
        }
    }

    /// When a node `author` pushes now is released if its commit never
    /// comes: the staging policy's maximum age, or for a session that
    /// resumes (`resumes`) its longer resumable age while the author's
    /// pushes in the current window stay within its quota (`bytes` more
    /// counted against it).
    fn receipt_expiry(&self, author: &[u8], resumes: bool, bytes: u64) -> i64 {
        let policy = self.staging_policy.get();
        let now = now_ms();
        let short = i64::try_from(policy.max_age_ms).unwrap_or(i64::MAX);
        let long =
            i64::try_from(policy.resumable_max_age_ms.max(policy.max_age_ms)).unwrap_or(i64::MAX);
        if !resumes || long <= short {
            return now.saturating_add(short);
        }
        let mut grants = self.resumable_grants.borrow_mut();
        // Windows that ended hold nothing: forget them as the map grows.
        if grants.len() > 1024 {
            grants.retain(|_, (start, _)| now.saturating_sub(*start) < long);
        }
        let grant = grants.entry(author.to_vec()).or_insert((now, 0));
        if now.saturating_sub(grant.0) >= long {
            *grant = (now, 0);
        }
        if grant.1.saturating_add(bytes) <= policy.resumable_quota_bytes {
            grant.1 += bytes;
            now.saturating_add(long)
        } else {
            now.saturating_add(short)
        }
    }

    /// The wire features session `index`'s link negotiated.
    fn session_link_features(&self, index: usize) -> crate::wire::WireFeatures {
        let subscriber = SubscriberId {
            slot: index,
            generation: self.sessions.borrow()[index].generation,
        };
        self.transports
            .borrow()
            .get(&subscriber)
            .map_or(crate::wire::FEATURE_NONE, |port| {
                port.transport.borrow().features()
            })
    }

    /// Acknowledge, in order, the session's pushes whose nodes are all
    /// stored upstream (here, for the authority).
    fn flush_push_acks(&self, index: usize) {
        let acks = self.session_link_features(index) & crate::wire::FEATURE_CHUNK_ACKS != 0;
        let mut sessions = self.sessions.borrow_mut();
        let session = &mut sessions[index];
        let before = session.pushes_acked;
        while session.pushes.front().is_some_and(HashSet::is_empty) {
            session.pushes.pop_front();
            session.pushes_acked += 1;
        }
        if acks && session.pushes_acked != before {
            session.outbox.push(SyncMessage::ChunksStored {
                through: session.pushes_acked,
            });
        }
    }

    /// The upstream's answer to `HeldChunks` `ask`: the push it was for
    /// skips what the server holds, which counts as uploaded once
    /// acknowledged (at once over a link that does not acknowledge).
    fn held_answer(&self, ask: u64, held: &[u8]) {
        let settled = {
            let Some(mut client) = self.client_mut() else {
                return;
            };
            let client = &mut *client;
            let Some(id) = client.asks.remove(&ask) else {
                return;
            };
            let Some(job) = client.pushing.get_mut(&id) else {
                return;
            };
            let Some(hashes) = job.asked.remove(&ask) else {
                return;
            };
            let held: HashSet<[u8; 32]> = hashes
                .iter()
                .enumerate()
                .filter(|(index, _)| {
                    held.get(index / 8)
                        .is_some_and(|byte| byte & (1 << (index % 8)) != 0)
                })
                .map(|(_, hash)| *hash)
                .collect();
            let mut bytes = 0;
            job.nodes.retain(|node| {
                let keep = !held.contains(&node.request.object_hash);
                if !keep {
                    bytes += node.size;
                }
                keep
            });
            let tx = job.tx;
            let held: Vec<[u8; 32]> = held.into_iter().collect();
            if let Some(entry) = client
                .unacked
                .iter_mut()
                .find(|entry| entry.ask == Some(ask))
            {
                entry.bytes = bytes;
                entry.hashes = held;
                Vec::new()
            } else {
                if let Some(tx) = tx {
                    client.credit_upload(tx, bytes);
                }
                held
            }
        };
        self.stored_upstream(settled);
    }

    /// The upstream stored this link's first `through` pushes.
    fn chunks_stored(&self, through: u64) {
        let hashes = {
            let Some(mut client) = self.client_mut() else {
                return;
            };
            let client = &mut *client;
            let mut hashes = Vec::new();
            while client.acked_through < through
                && let Some(push) = client.unacked.pop_front()
            {
                client.acked_through += 1;
                if let Some(tx) = push.tx {
                    client.credit_upload(tx, push.bytes);
                }
                hashes.extend(push.hashes);
            }
            hashes
        };
        self.stored_upstream(hashes);
    }

    /// A commit of this store settled upstream, with `hashes` its pushed
    /// nodes: they are the upstream's now (or no longer needed), and its
    /// upload, if it is this store's own, is done or failed.
    fn upload_settled(
        &self,
        tx: Option<u64>,
        hashes: &[jazz_types::large_values::ContentHash],
        accepted: bool,
    ) {
        let hashes: Vec<[u8; 32]> = hashes.iter().map(|hash| hash.0).collect();
        if let Some(mut client) = self.client_mut() {
            let client = &mut *client;
            for hash in &hashes {
                client.stored_upstream.remove(hash);
            }
            if let Some(tx) = tx
                && let Some(upload) = client.uploads.get_mut(&tx)
            {
                upload.outcome = Some(accepted);
                client.uploads_changed.insert(tx);
            }
        }
        // A session's push waiting on a node of a commit that settled
        // waits no more, whatever was acknowledged of it.
        self.stored_upstream(hashes);
    }

    /// The uploads whose progress is due to be reported: every change of
    /// state, and others at most every [`TRANSFER_REPORT_MS`]. A change
    /// held back stays due.
    fn due_transfers(&self) -> Vec<Transfer> {
        let Some(mut client) = self.client_mut() else {
            return Vec::new();
        };
        let client = &mut *client;
        if client.no_server() {
            // Nothing uploads without a server: nothing to report.
            client.uploads_changed.clear();
            return Vec::new();
        }
        if client.uploads_changed.is_empty() {
            return Vec::new();
        }
        let now = now_ms();
        let connected = client.port.connected();
        let mut due = Vec::new();
        let mut kept = BTreeSet::new();
        for tx in std::mem::take(&mut client.uploads_changed) {
            let Some(upload) = client.uploads.get(&tx) else {
                continue;
            };
            let progress = upload.progress(connected);
            match client.uploads_reported.get(&tx) {
                Some((_, last)) if *last == progress => continue,
                Some((at, last))
                    if last.state == progress.state && now - at < TRANSFER_REPORT_MS =>
                {
                    kept.insert(tx);
                    continue;
                }
                _ => {}
            }
            client.uploads_reported.insert(tx, (now, progress));
            due.push(Transfer {
                of: TransferOf::Upload { tx },
                progress,
            });
        }
        client.uploads_changed = kept;
        // Finished uploads past the newest few are forgotten.
        let finished: Vec<u64> = client
            .uploads
            .iter()
            .filter(|(tx, upload)| upload.outcome.is_some() && !client.uploads_changed.contains(tx))
            .map(|(tx, _)| *tx)
            .collect();
        if finished.len() > FINISHED_TRANSFERS_KEPT {
            for tx in &finished[..finished.len() - FINISHED_TRANSFERS_KEPT] {
                client.uploads.remove(tx);
                client.uploads_reported.remove(tx);
            }
        }
        due
    }

    /// The nodes a commit's large values need pushed first: (their
    /// hashes, the batches carrying them). Every node goes but those under
    /// the trees of the settled version each op names as its access proof
    /// (SPEC 19.4). `None` when this replica must first fetch nodes it
    /// lacks (a value copied from a row it holds only partly): they are
    /// asked for, and the commit waits.
    #[allow(clippy::type_complexity)]
    async fn pushes_for(
        &self,
        commit: &SyncMessage,
    ) -> Result<
        Option<(
            Vec<jazz_types::large_values::ContentHash>,
            Vec<crate::large::PlannedNode>,
        )>,
        Error,
    > {
        let SyncMessage::Commit { ops, .. } = commit else {
            return Ok(Some((Vec::new(), Vec::new())));
        };
        fn large(value: &Value, out: &mut Vec<jazz_types::large_values::LargeValueRef>) {
            match value {
                Value::Large(value) => out.push((**value).clone()),
                Value::Nullable(Some(inner)) => large(inner, out),
                _ => {}
            }
        }
        let mut hashes = Vec::new();
        let mut planned = Vec::new();
        let mut absent = Vec::new();
        for op in ops {
            // An upsert's created cells (the defaults it fills in when it
            // creates the row, chunked as written values are) need their
            // nodes too: the authority may create the row from them.
            let none = BTreeMap::new();
            let (row, cells, created) = match &op.write {
                WireWrite::Upsert {
                    row,
                    cells,
                    created,
                    ..
                } => (RowUuid::from_bytes(*row), cells, created),
                WireWrite::Insert { row, cells, .. }
                | WireWrite::Update { row, cells, .. }
                | WireWrite::Restore {
                    row,
                    cells: Some(cells),
                    ..
                } => (RowUuid::from_bytes(*row), cells, &none),
                _ => continue,
            };
            let mut values = Vec::new();
            for value in cells.values().chain(created.values()) {
                large(value, &mut values);
            }
            if values.is_empty() {
                continue;
            }
            let mut named = BTreeSet::new();
            let table = op.table();
            if let Some(proof) = &op.access_proof
                && let Some(image) = self.held_version(table, row, &proof.key, proof.seq).await?
            {
                named = self.large_roots(table, &image).await?;
            }
            for value in &values {
                let nodes = match crate::large::push_plan(&self.conn, value, &named).await? {
                    Ok(nodes) => nodes,
                    Err(missing) => {
                        absent.extend(missing);
                        continue;
                    }
                };
                for node in nodes {
                    hashes.push(jazz_types::large_values::ContentHash(
                        node.request.object_hash,
                    ));
                    planned.push(node);
                }
            }
        }
        if !absent.is_empty() {
            let client = &mut *self.client_mut().expect("client");
            client.port.queues.wanted.borrow_mut().extend(absent);
            return Ok(None);
        }
        Ok(Some((hashes, planned)))
    }

    /// Send what is left of commit `id`'s push ahead of it, a batch at a
    /// time, reading each batch's nodes only as the transport takes it.
    /// `false` while some is left: the transport's queue is full, or a
    /// node must reach this store first (it is asked for). The commit then
    /// waits, and so does what follows it.
    async fn push_ahead(
        &self,
        id: &TxId,
        transport: &Rc<RefCell<Box<dyn Transport>>>,
    ) -> Result<bool, Error> {
        loop {
            let Some(mut job) = self.client_mut().expect("client").pushing.remove(id) else {
                return Ok(true);
            };
            // A resumed push asks first, and waits for every answer.
            while let Some((ask, hashes)) = job.asks.pop_front() {
                let message = SyncMessage::HeldChunks {
                    id: ask,
                    hashes: hashes.clone(),
                };
                let sent = transport.borrow_mut().send(message.clone());
                match sent {
                    Ok(()) => {
                        log_message("client→upstream", &message);
                        let acks =
                            transport.borrow().features() & crate::wire::FEATURE_CHUNK_ACKS != 0;
                        if acks {
                            self.client_mut()
                                .expect("client")
                                .unacked
                                .push_back(UnackedPush {
                                    ask: Some(ask),
                                    tx: job.tx,
                                    bytes: 0,
                                    hashes: Vec::new(),
                                });
                        }
                        job.asked.insert(ask, hashes);
                    }
                    Err(TransportError::Backpressure) => {
                        job.asks.push_front((ask, hashes));
                        self.client_mut().expect("client").pushing.insert(*id, job);
                        return Ok(false);
                    }
                    Err(e) => return Err(Error::new(ErrorCode::Storage, format!("{e:?}"))),
                }
            }
            if !job.asked.is_empty() {
                self.client_mut().expect("client").pushing.insert(*id, job);
                return Ok(false);
            }
            let batch = match job.ready.take() {
                Some(batch) => batch,
                None => {
                    let mut nodes = Vec::new();
                    let mut size = 0;
                    let mut bytes_counted = 0;
                    let mut hashes = Vec::new();
                    while size < CHUNK_BATCH_BYTES
                        && let Some(node) = job.nodes.front()
                    {
                        let request = node.request.clone();
                        let counted = node.size;
                        match crate::large::push_bytes(&self.conn, &self.chunks, &request).await? {
                            crate::large::PushBytes::Bytes(bytes) => {
                                size += bytes.len();
                                bytes_counted += counted;
                                hashes.push(request.object_hash);
                                nodes.push(WireChunk {
                                    hash: request.object_hash,
                                    bytes,
                                });
                                job.nodes.pop_front();
                            }
                            crate::large::PushBytes::Absent => {
                                let client = self.client().expect("client");
                                client.port.queues.wanted.borrow_mut().insert(request);
                                break;
                            }
                            // Its chunk store's fetch wakes a later tick.
                            crate::large::PushBytes::Fetching => break,
                        }
                    }
                    if nodes.is_empty() {
                        if job.nodes.is_empty() {
                            return Ok(true);
                        }
                        self.client_mut().expect("client").pushing.insert(*id, job);
                        return Ok(false);
                    }
                    ReadyBatch {
                        message: SyncMessage::PushChunks { nodes },
                        bytes: bytes_counted,
                        hashes,
                    }
                }
            };
            let sent = transport.borrow_mut().send(batch.message.clone());
            match sent {
                Ok(()) => {
                    log_message("client→upstream", &batch.message);
                    let acks = transport.borrow().features() & crate::wire::FEATURE_CHUNK_ACKS != 0;
                    let ReadyBatch { bytes, hashes, .. } = batch;
                    let done = job.nodes.is_empty();
                    let tx = job.tx;
                    let handed = {
                        let client = &mut *self.client_mut().expect("client");
                        client.attempted.insert(*id);
                        if !done {
                            client.pushing.insert(*id, job);
                        }
                        if acks {
                            client.unacked.push_back(UnackedPush {
                                ask: None,
                                tx,
                                bytes,
                                hashes,
                            });
                            Vec::new()
                        } else {
                            if let Some(tx) = tx {
                                client.credit_upload(tx, bytes);
                            }
                            hashes
                        }
                    };
                    // An upstream that does not acknowledge: handed on is
                    // as far as this store can tell.
                    if !handed.is_empty() {
                        self.stored_upstream(handed);
                    }
                    if done {
                        return Ok(true);
                    }
                }
                Err(TransportError::Backpressure) => {
                    job.ready = Some(batch);
                    self.client_mut().expect("client").pushing.insert(*id, job);
                    return Ok(false);
                }
                Err(e) => return Err(Error::new(ErrorCode::Storage, format!("{e:?}"))),
            }
        }
    }

    /// Record the version each chunked value of a received image
    /// arrived in (`table` as the wire names it): pulls of its nodes cite
    /// it.
    /// Whether the image had any.
    async fn record_vias(&self, table: &str, image: &Image) -> Result<bool, Error> {
        let via = crate::large::Via {
            table: table.to_owned(),
            id: image.id,
            key: image.key.clone(),
            at: image.at,
        };
        let roots = self.large_roots(&image.table, image).await?;
        for root in &roots {
            crate::large::record_via(&self.conn, root, &via).await?;
        }
        Ok(!roots.is_empty())
    }

    /// The roots of an image's chunked values.
    async fn large_roots(&self, table: &str, image: &Image) -> Result<BTreeSet<[u8; 32]>, Error> {
        let mut roots = BTreeSet::new();
        for (name, cell) in &image.cells {
            if let Some(value) = self.large_of(table, name, cell).await? {
                roots.insert(value.root.object_hash.0);
            }
        }
        Ok(roots)
    }

    async fn persist_pending(
        &self,
        tx: u64,
        commit: &SyncMessage,
        rows: &[RowKey],
    ) -> Result<(), Error> {
        pending::write(&self.conn, tx, commit, rows).await
    }

    /// Where a remote query's result was last settled through, and the
    /// read context it was settled in ([`Since`]).
    async fn watermark(&self, key: &[u8; 32]) -> Result<Option<(u64, Option<[u8; 32]>)>, Error> {
        if !self.has_table("_jazz_watermarks").await? {
            return Ok(None);
        }
        let found = self
            .conn
            .cached_row(
                "SELECT through, context FROM _jazz_watermarks WHERE key = ?1",
                [key.as_slice()],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<Vec<u8>>>(1)?)),
            )
            .await
            .optional()
            .map_err(storage)?;
        found
            .map(|(through, context)| {
                let context = context
                    .map(|context| {
                        <[u8; 32]>::try_from(context.as_slice()).map_err(|_| {
                            crate::format::unsupported("bad read context in _jazz_watermarks")
                        })
                    })
                    .transpose()?;
                Ok((through as u64, context))
            })
            .transpose()
    }

    async fn active_read(
        &self,
        query: Query,
        binding: BTreeMap<String, Value>,
        include_deleted: bool,
        view: ReadViewSourceSpec,
        lifetime: ReadLifetime,
    ) -> ActiveRead {
        let resumable = match &lifetime {
            ReadLifetime::Live(_) => true,
            ReadLifetime::Once { historical } => {
                !historical && matches!(view, ReadViewSourceSpec::Current)
            }
        };
        let watermark = resumable.then(|| {
            watermark_key(
                &query,
                &binding,
                include_deleted,
                &view,
                self.identity.author,
            )
        });
        // A replica that cannot read its watermark opens fresh.
        let (through, context) = (async {
            let key = watermark.as_ref()?;
            self.watermark(key).await.ok().flatten()
        })
        .await
        .map_or((None, None), |(through, context)| (Some(through), context));
        ActiveRead {
            query,
            binding,
            include_deleted,
            view,
            watermark,
            through,
            context,
            lifetime,
        }
    }

    /// Register a one-shot request in the same table as live reads.
    async fn register_once_read(
        &self,
        id: u64,
        query: &Query,
        binding: &BTreeMap<String, Value>,
        include_deleted: bool,
        view: &ReadViewSourceSpec,
        at: Option<u64>,
    ) -> Option<Since> {
        let read = self
            .active_read(
                query.clone(),
                binding.clone(),
                include_deleted,
                view.clone(),
                ReadLifetime::Once {
                    historical: at.is_some(),
                },
            )
            .await;
        let since = read.since();
        self.client_mut().expect("client").reads.insert(id, read);
        since
    }

    /// Forget the resume points that may count a row of `table` among
    /// `rows` as held, though this store no longer holds it as it settled
    /// (it was evicted, or is owed whole): each such read opens fresh until
    /// it settles again.
    ///
    /// Only a live read this connection told what it holds, whose point
    /// settled in this process, can be cleared: it keeps its resume point
    /// when neither its holds nor the rows they
    /// released since that point moved list any of the rows. Every other
    /// one is forgotten, since nothing here says which rows it held: a
    /// closed read's stored point, a one-shot read's, and a live read not
    /// yet told on this connection. Reads sharing a watermark key (the same
    /// query, binding and view: two live reads, or a live and a one-shot
    /// one) share its stored point, kept only when every one of them keeps
    /// it.
    ///
    /// `table` is a stored name, as holds, `AccessLost` and evictions name
    /// tables: a table no holds name is one no told read holds a row of.
    async fn forget_watermarks_holding(&self, table: &str, rows: &[[u8; 16]]) -> Result<(), Error> {
        let kept = {
            let Some(mut client) = self.client_mut() else {
                return Ok(());
            };
            if client.forgotten {
                return Ok(());
            }
            // A stored point is kept only when every read using its key keeps
            // it: reads sharing a key read the same result, and any one of them
            // counting a lost row speaks for the stored row.
            let mut keeps: HashMap<[u8; 32], bool> = HashMap::new();
            for read in client.reads.values() {
                let Some(key) = read.watermark else {
                    continue;
                };
                let keep = read.through.is_some()
                    && read.live().is_some_and(|live| {
                        let counts = |held: &HashMap<String, HashSet<[u8; 16]>>| {
                            held.get(table)
                                .is_some_and(|held| rows.iter().any(|row| held.contains(row)))
                        };
                        live.settled_here
                            && live.told()
                            && !counts(&live.holds)
                            && !counts(&live.released)
                    });
                *keeps.entry(key).or_insert(true) &= keep;
            }
            let kept: HashSet<[u8; 32]> = keeps
                .into_iter()
                .filter_map(|(key, keep)| keep.then_some(key))
                .collect();
            for read in client.reads.values_mut() {
                if !read.watermark.is_some_and(|key| kept.contains(&key)) {
                    read.through = None;
                    read.context = None;
                }
            }
            client.forgotten = kept.is_empty();
            if !kept.is_empty() && client.stored_points.as_ref() == Some(&kept) {
                return Ok(());
            }
            client.stored_points = Some(kept.clone());
            kept
        };
        if self.has_table("_jazz_watermarks").await? {
            if kept.is_empty() {
                self.exec("DELETE FROM _jazz_watermarks", [])
                    .await
                    .map_err(storage)?;
            } else {
                let mut stored = Vec::new();
                {
                    let mut statement = self
                        .conn
                        .prepare("SELECT key FROM _jazz_watermarks", false)
                        .map_err(storage)?;
                    let mut keys = statement
                        .query_map([], |row| row.get::<_, Vec<u8>>(0))
                        .await
                        .map_err(storage)?;
                    while let Some(key) = keys.next().await {
                        stored.push(key.map_err(storage)?);
                    }
                }
                for key in stored {
                    let keep =
                        <[u8; 32]>::try_from(key.as_slice()).is_ok_and(|key| kept.contains(&key));
                    if !keep {
                        self.exec(
                            "DELETE FROM _jazz_watermarks WHERE key = ?1",
                            crate::storage::params![key],
                        )
                        .await
                        .map_err(storage)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Record that a remote query's result settled through authority seq
    /// `through`, replacing where it had settled before.
    /// It is stamped with this connection's read context; before the
    /// upstream's `Welcome` said which, nothing is stored.
    async fn store_watermark(&self, key: &[u8; 32], through: u64) -> Result<(), Error> {
        let Some(context) = self.client().and_then(|client| client.context) else {
            return Ok(());
        };
        self.exec(WATERMARKS_DDL, []).await.map_err(storage)?;
        self.exec(
            "INSERT OR REPLACE INTO _jazz_watermarks (key, through, context) VALUES (?1, ?2, ?3)",
            crate::storage::params![
                key.as_slice(),
                through as i64,
                context.map(|context| context.to_vec())
            ],
        )
        .await
        .map_err(storage)?;
        Ok(())
    }

    /// Move refused commit `tx`'s payload from the upload queue into the
    /// retry store.
    async fn retain_rejected(
        &self,
        tx: u64,
        error: &Error,
        serializable: bool,
    ) -> Result<(), Error> {
        self.exec(REJECTED_DDL, []).await.map_err(storage)?;
        for ddl in pending::REJECTED_OPS_DDL {
            self.exec(ddl, []).await.map_err(storage)?;
        }
        self.exec(
            "INSERT OR REPLACE INTO _jazz_rejected (tx, error, serializable) VALUES (?1, ?2, ?3)",
            crate::storage::params![tx as i64, encode(&wire_error(error)), serializable],
        )
        .await
        .map_err(storage)?;
        // A commit refused again replaces its ops whole.
        for table in pending::OP_TABLES {
            self.exec(
                &format!("DELETE FROM _jazz_rejected_{table} WHERE tx = ?1"),
                [tx as i64],
            )
            .await
            .map_err(storage)?;
            self.exec(
                &format!(
                    "INSERT INTO _jazz_rejected_{table} SELECT * FROM _jazz_pending_{table} WHERE tx = ?1"
                ),
                [tx as i64],
            )
            .await.map_err(storage)?;
        }
        Ok(())
    }

    /// The kept error for one refused commit.
    #[cfg(feature = "e2ee-client")]
    pub(crate) async fn rejected_error(&self, tx: u64) -> Result<Option<Error>, Error> {
        if !self.has_rejected_store().await? {
            return Ok(None);
        }
        let error = self
            .conn
            .cached_row(
                "SELECT error FROM _jazz_rejected WHERE tx = ?1",
                [tx as i64],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .await
            .optional()
            .map_err(storage)?;
        error
            .map(|error| decode_stored(&error).map(from_wire_error))
            .transpose()
    }

    /// The refused commits in the retry store, oldest first.
    pub(crate) async fn rejected_transactions(&self) -> Result<Vec<RejectedTransaction>, Error> {
        if !self.has_rejected_store().await? {
            return Ok(Vec::new());
        }
        let mut statement = self
            .conn
            .prepare(
                "SELECT tx, error, serializable FROM _jazz_rejected ORDER BY tx",
                true,
            )
            .map_err(storage)?;
        let rows = statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)? as u64,
                    r.get::<_, Vec<u8>>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            })
            .await
            .map_err(storage)?
            .collect::<Vec<_>>()
            .await
            .map_err(storage)?;
        drop(statement);
        let mut out = Vec::with_capacity(rows.len());
        for (seq, error, serializable) in rows {
            let ops = pending::ops(&self.conn, "_jazz_rejected", seq).await?;
            out.push(RejectedTransaction {
                seq,
                error: from_wire_error(decode_stored(&error)?),
                serializable,
                ops,
            });
        }
        Ok(out)
    }

    /// Drop refused commit `tx` from the retry store.
    pub(crate) async fn discard_rejected(&self, tx: u64) -> Result<(), Error> {
        if !self.has_rejected_store().await? {
            return Ok(());
        }
        #[cfg(feature = "e2ee-client")]
        if let Some(hooks) = self.e2ee_hooks()
            && let Some(error) = self.rejected_error(tx).await?
        {
            let ops = pending::ops(&self.conn, "_jazz_rejected", tx).await?;
            hooks.transaction_refused(&ops, &error);
        }
        for table in [
            "_jazz_rejected",
            "_jazz_rejected_ops",
            "_jazz_rejected_cells",
            "_jazz_rejected_deltas",
        ] {
            self.exec(&format!("DELETE FROM {table} WHERE tx = ?1"), [tx as i64])
                .await
                .map_err(storage)?;
        }
        Ok(())
    }

    async fn has_rejected_store(&self) -> Result<bool, Error> {
        self.conn
            .query_row(
                "SELECT count(*) > 0 FROM sqlite_master WHERE type = 'table' AND name = '_jazz_rejected'",
                [],
                |r| r.get(0),
            )
            .await.map_err(storage)
    }

    /// Forget settled commit `tx`: its items, rows and version go with it
    /// (`_jazz_pending_forget`).
    async fn forget_pending(&self, tx: u64) -> Result<(), Error> {
        self.exec("DELETE FROM _jazz_pending WHERE tx = ?1", [tx as i64])
            .await
            .map_err(storage)?;
        Ok(())
    }

    /// The local rows pending commit `tx` wrote, in order.
    async fn pending_rows(&self, tx: u64) -> Result<Vec<RowKey>, Error> {
        let mut statement = self
            .conn
            .prepare(
                "SELECT tbl, id, key FROM _jazz_pending_rows WHERE tx = ?1 ORDER BY n",
                true,
            )
            .map_err(storage)?;
        let rows = statement
            .query_map([tx as i64], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Vec<u8>>(1)?,
                    r.get::<_, Vec<u8>>(2)?,
                ))
            })
            .await
            .map_err(storage)?;
        rows.collect::<Vec<_>>()
            .await
            .map_err(storage)?
            .into_iter()
            .map(|(table, id, key)| {
                let id: [u8; 16] = id
                    .try_into()
                    .map_err(|_| crate::format::unsupported("bad row id in _jazz_pending_rows"))?;
                Ok((table, RowUuid::from_bytes(id), key))
            })
            .collect()
    }

    async fn has_table(&self, name: &str) -> Result<bool, Error> {
        if StoreFacts::current(&self.facts, &self.conn)
            .tables
            .contains(name)
        {
            return Ok(true);
        }
        let count: i64 = self
            .conn
            .cached_row(
                "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
                [name],
                |r| r.get(0),
            )
            .await
            .map_err(storage)?;
        // These tables are created when first needed and never dropped:
        // one that exists is kept. One that does not is asked again.
        if count > 0 {
            StoreFacts::current(&self.facts, &self.conn)
                .tables
                .insert(name.to_owned());
        }
        Ok(count > 0)
    }

    pub(super) async fn persist_meta(&self, key: &str, value: u64) -> Result<(), Error> {
        self.exec(
            "INSERT OR REPLACE INTO _jazz_meta (k, v) VALUES (?1, ?2)",
            crate::storage::params![key, encode(&value)],
        )
        .await
        .map_err(storage)?;
        Ok(())
    }

    /// The namespace of the authority whose catalogue this store keeps:
    /// minted once by an authority with no upstream, mirrored by every
    /// replica of it (see [`SyncMessage::Catalogue`]); `None` on a store
    /// that has received none yet. Stored identities are derived from it
    /// (see [`crate::names::identity`]), so two apps' tables never share one.
    pub(super) async fn namespace(&self) -> Result<Option<[u8; 16]>, Error> {
        let stored = self.stored_namespace().await?;
        if stored.is_some() || !self.publishes_catalogue() {
            return Ok(stored);
        }
        let minted = *uuid::Uuid::new_v4().as_bytes();
        self.persist_namespace(minted).await?;
        Ok(Some(minted))
    }

    /// The namespace `_jazz_meta` holds, without minting one.
    pub(super) async fn stored_namespace(&self) -> Result<Option<[u8; 16]>, Error> {
        if let Some(known) = StoreFacts::current(&self.facts, &self.conn).namespace {
            return Ok(known);
        }
        let stored = match self
            .conn
            .cached_row(
                "SELECT v FROM _jazz_meta WHERE k = ?1",
                [NAMESPACE_META],
                |r| r.get::<_, Vec<u8>>(0),
            )
            .await
        {
            Ok(bytes) => Some(
                bytes
                    .try_into()
                    .map_err(|_| Error::new(ErrorCode::Storage, "bad namespace in _jazz_meta"))?,
            ),
            Err(crate::storage::SqlError::QueryReturnedNoRows) => None,
            Err(error) => return Err(storage(error)),
        };
        // A namespace once stored is never replaced, and only
        // `persist_namespace` stores one: keep what was read, absence too.
        StoreFacts::current(&self.facts, &self.conn).namespace = Some(stored);
        Ok(stored)
    }

    pub(super) async fn persist_namespace(&self, namespace: [u8; 16]) -> Result<(), Error> {
        self.exec(
            "INSERT OR REPLACE INTO _jazz_meta (k, v) VALUES (?1, ?2)",
            crate::storage::params![NAMESPACE_META, namespace.to_vec()],
        )
        .await
        .map_err(storage)?;
        StoreFacts::current(&self.facts, &self.conn).namespace = Some(Some(namespace));
        Ok(())
    }

    /// Whether this store's catalogue is its own: an authority with no
    /// upstream. Every version it admits is confirmed; a replica's are
    /// confirmed by the `Catalogue` it mirrors.
    pub(super) fn publishes_catalogue(&self) -> bool {
        self.authority.get() && self.client().is_none()
    }

    /// Whether `version`'s names are the authority's.
    pub(super) fn names_confirmed(&self, version: &crate::ids::SchemaVersionId) -> bool {
        if self.publishes_catalogue() {
            self.names().get(version).is_some()
        } else {
            self.names().confirmed(version)
        }
    }

    pub(super) async fn meta(&self, key: &str) -> Result<Option<u64>, Error> {
        match self
            .conn
            .cached_row("SELECT v FROM _jazz_meta WHERE k = ?1", [key], |r| {
                r.get::<_, Vec<u8>>(0)
            })
            .await
        {
            Ok(bytes) => Ok(postcard::from_bytes(&bytes).ok()),
            Err(crate::storage::SqlError::QueryReturnedNoRows) => Ok(None),
            Err(error) => Err(storage(error)),
        }
    }

    pub(crate) async fn applied_fate(
        &self,
        node: [u8; 16],
        tx: u64,
    ) -> Result<Option<Result<(), WireError>>, Error> {
        match self
            .conn
            .cached_row(
                "SELECT t.result FROM _jazz_transactions AS t JOIN _jazz_nodes AS n ON n.n = t.n \
             WHERE n.node = ?1 AND t.tx = ?2 AND t.result IS NOT NULL",
                crate::storage::params![node.to_vec(), tx as i64],
                |r| r.get::<_, Vec<u8>>(0),
            )
            .await
        {
            // An unreadable fate is a store this build cannot read, not an
            // unseen commit: treating it as unseen would authorize a resend
            // afresh.
            Ok(bytes) => decode_stored(&bytes).map(Some),
            Err(crate::storage::SqlError::QueryReturnedNoRows) => Ok(None),
            Err(error) => Err(storage(error)),
        }
    }

    /// What this store knows of the commit `(node, tx)` made under a thin
    /// client's id (see [`Db::write_as_origin`]): `node` is the
    /// [`origin_node`] of `author` and the client's node. It is bound to
    /// `author` here, as a session's node is when it first commits, and no
    /// session commits as one (`is_origin_node`).
    pub(crate) async fn origin_fate(
        &self,
        node: [u8; 16],
        tx: u64,
        author: &AuthorSubject,
    ) -> Result<crate::db::OriginFate, Error> {
        use crate::db::OriginFate;
        if node == *self.identity.node.as_bytes() || !self.claim_node(node, author).await? {
            return Err(Error::new(
                ErrorCode::WriteRejected,
                "this write id names a writer node another identity writes as",
            ));
        }
        if let Some(client) = self.client()
            && client
                .pending
                .borrow()
                .iter()
                .any(|p| p.id == tx_id(node, tx))
        {
            return Ok(OriginFate::Pending);
        }
        if let Some(Err(error)) = self.applied_fate(node, tx).await? {
            return Ok(OriginFate::Rejected(from_wire_error(error)));
        }
        Ok(match self.settled(node, tx).await? {
            Some(Some(_)) => OriginFate::Accepted,
            Some(None) => OriginFate::Rejected(Error::new(
                ErrorCode::WriteRejected,
                "the server rejected this write the first time it was sent",
            )),
            None => OriginFate::Unseen,
        })
    }

    /// Whether `identity` may commit as `node`. A node belongs to the
    /// principal that first commits as it: commits are deduplicated by
    /// (node, tx), so another principal committing as that node could claim
    /// its transactions before it sends them, and builds on its commits
    /// under its own claims.
    ///
    /// The node moves with its account's sign-in: a device account that
    /// signs up keeps its account and its store, and so its node, and goes on
    /// writing under the principal the app's backend names; later the same
    /// account may sign in another way (another issuer, or an identity the
    /// backend linked). The first commit as the node by another signed-in
    /// principal of the same account takes the node over, and from then on
    /// only that principal writes as it, until another one takes it over.
    /// A device-account principal never takes a node over, so a guest's key
    /// (unexpired, or leaked) no longer writes as its node once the account
    /// has signed in.
    pub(crate) async fn claim_node(
        &self,
        node: [u8; 16],
        identity: &AuthorSubject,
    ) -> Result<bool, Error> {
        let author = self.author_code(&author_key(identity)).await?;
        let code = self.node_code(node).await?;
        self.exec(
            "UPDATE _jazz_nodes SET author = ?2 WHERE n = ?1 AND author IS NULL",
            crate::storage::params![code, author],
        )
        .await
        .map_err(storage)?;
        let owner: i64 = self
            .conn
            .cached_row("SELECT author FROM _jazz_nodes WHERE n = ?1", [code], |r| {
                r.get(0)
            })
            .await
            .map_err(storage)?;
        if owner == author {
            return Ok(true);
        }
        if !self.takes_over_from(owner, identity).await? {
            return Ok(false);
        }
        // Only the owner we read is handed over: if the node changed hands in
        // between, nothing is updated and the caller doesn't get it.
        let handed_over = self
            .exec(
                "UPDATE _jazz_nodes SET author = ?2 WHERE n = ?1 AND author = ?3",
                crate::storage::params![code, author, owner],
            )
            .await
            .map_err(storage)?;
        Ok(handed_over == 1)
    }

    /// Whether `identity`, a signed-in principal, takes over a node of
    /// another principal (author code `owner`) of its own account.
    async fn takes_over_from(&self, owner: i64, identity: &AuthorSubject) -> Result<bool, Error> {
        let Some(account) = identity.account_id() else {
            return Ok(false);
        };
        if account == jazz_types::account_registry::SYSTEM_ACCOUNT_ID
            || identity.principal_parts().0 == jazz_types::identity::DEVICE_ACCOUNT_ISSUER
        {
            return Ok(false);
        }
        match self
            .conn
            .cached_row(
                "SELECT account FROM _jazz_authors WHERE n = ?1",
                [owner],
                |r| r.get::<_, Vec<u8>>(0),
            )
            .await
        {
            Ok(stored) => Ok(stored.as_slice() == account.0.as_bytes().as_slice()),
            Err(crate::storage::SqlError::QueryReturnedNoRows) => Ok(false),
            Err(error) => Err(storage(error)),
        }
    }

    /// Whether `node` is one `identity` writes as (see [`Store::claim_node`]),
    /// without claiming it.
    pub(super) async fn writes_as(
        &self,
        node: [u8; 16],
        identity: &AuthorSubject,
    ) -> Result<bool, Error> {
        let author = self.author_code(&author_key(identity)).await?;
        match self
            .conn
            .cached_row(
                "SELECT author FROM _jazz_nodes WHERE node = ?1",
                [node.to_vec()],
                |r| r.get::<_, Option<i64>>(0),
            )
            .await
        {
            Ok(owner) => Ok(owner == Some(author)),
            Err(crate::storage::SqlError::QueryReturnedNoRows) => Ok(false),
            Err(error) => Err(storage(error)),
        }
    }

    /// Whether the commit that landed at `at` was written as a node that
    /// belongs to `identity` (see [`Store::claim_node`]).
    async fn committed_by(&self, at: Pos, identity: &AuthorSubject) -> Result<bool, Error> {
        let author = self.author_code(&author_key(identity)).await?;
        match self
            .conn
            .cached_row(
                "SELECT n.author FROM _jazz_transactions AS t JOIN _jazz_nodes AS n \
             ON n.n = t.n WHERE t.t = ?1",
                [at.t()],
                |r| r.get::<_, Option<i64>>(0),
            )
            .await
        {
            Ok(owner) => Ok(owner == Some(author)),
            Err(crate::storage::SqlError::QueryReturnedNoRows) => Ok(false),
            Err(error) => Err(storage(error)),
        }
    }

    /// The kind of this store's own versions as a replica ([`PENDING`]);
    /// its node is interned for the commits it records.
    pub(crate) async fn own_code(&self) -> Result<i64, Error> {
        self.node_code(*self.identity.node.as_bytes()).await?;
        Ok(PENDING)
    }

    /// What a reopened replica resumes from: the newest tx its node wrote a
    /// version kept in history at, and the newest commit HLC of any pending
    /// version it holds.
    async fn own_high_water(&self) -> Result<(u64, u64), Error> {
        let me = self.identity.node.as_bytes().to_vec();
        let (mut tx, mut hlc) = (0u64, 0u64);
        for table in self.physical().tables.keys() {
            let history = format!("{table}__h");
            let newest: Option<Vec<u8>> = self
                .conn
                .cached_row(
                    &format!(
                        "SELECT MAX(_writer) FROM {} WHERE length(_writer) = 24 AND substr(_writer, 1, 16) = ?1",
                        quote(&history)
                    ),
                    [&me],
                    |r| r.get(0),
                )
                .await.map_err(storage)?;
            if let Some((_, written)) = newest.as_deref().and_then(writer_of_bytes) {
                tx = tx.max(written);
            }
            for name in [table.clone(), history] {
                let max: Option<i64> = self
                    .conn
                    .cached_row(
                        &format!(
                            "SELECT MAX(_clock) FROM {} WHERE _clock >= ?1",
                            quote(&name)
                        ),
                        [band_start(PENDING)],
                        |r| r.get(0),
                    )
                    .await
                    .map_err(storage)?;
                if let Some(max) = max {
                    hlc = hlc.max(Pos::from_t(max).seq);
                }
            }
        }
        Ok((tx, hlc))
    }

    async fn node_code(&self, node: [u8; 16]) -> Result<i64, Error> {
        if let Some(code) = StoreFacts::current(&self.facts, &self.conn)
            .nodes
            .get(&node)
        {
            return Ok(*code);
        }
        self.exec(
            "INSERT OR IGNORE INTO _jazz_nodes (node) VALUES (?1)",
            [node.to_vec()],
        )
        .await
        .map_err(storage)?;
        let code: i64 = self
            .conn
            .cached_row(
                "SELECT n FROM _jazz_nodes WHERE node = ?1",
                [node.to_vec()],
                |r| r.get(0),
            )
            .await
            .map_err(storage)?;
        // A node's code never changes once its row is committed.
        let mut facts = StoreFacts::current(&self.facts, &self.conn);
        if facts.nodes.len() >= NODE_CODES_MAX {
            facts.nodes.clear();
        }
        facts.nodes.insert(node, code);
        Ok(code)
    }

    /// Record the cross-shard part `commit` refused, as its decider's
    /// abort decides it: a resend of it gets this fate.
    pub(crate) async fn record_aborted(
        &self,
        commit: crate::db::shard::CommitRef,
    ) -> Result<(), Error> {
        self.record_fate(
            commit.node,
            commit.tx,
            &Err(WireError::Rejected {
                reason: None,
                message: "its cross-shard commit was decided aborted: retry it as a new commit"
                    .into(),
            }),
        )
        .await?;
        self.record_settled(commit.node, commit.tx, None).await
    }

    pub(crate) async fn record_fate(
        &self,
        node: [u8; 16],
        tx: u64,
        result: &Result<(), WireError>,
    ) -> Result<(), Error> {
        let code = self.node_code(node).await?;
        self.exec(
            "INSERT INTO _jazz_transactions (n, tx, result) VALUES (?1, ?2, ?3) \
             ON CONFLICT (n, tx) DO UPDATE SET result = excluded.result",
            crate::storage::params![code, tx as i64, encode(result)],
        )
        .await
        .map_err(storage)?;
        Ok(())
    }

    /// Whether `node`'s commit `tx`, which this authority keeps no entry
    /// for, is one it accepted and dropped the entry of: it writes only
    /// latest-only tables, and its tx is at or below the newest tx this
    /// store dropped an entry of for the node (`through`). A node's commits
    /// arrive in order (`INV-HIST-23`), so such a tx came before; a rejected
    /// commit's entry is never dropped. Fails closed where order does not
    /// hold: a cross-shard part this shard still awaits lands instead, even
    /// below `through`, as its other parts reached other shards first.
    /// A replica's new commit numbered at or below `through` would be
    /// taken for a resend: only if its clock went back past commits whose
    /// entries were dropped (a lost tail alone does not, INV-EDGE-28), as
    /// exact dedupe would on a reused id; a latest-only row's next write
    /// overwrites what was lost (known limit).
    pub(crate) async fn dropped(
        &self,
        node: [u8; 16],
        tx: u64,
        ops: &[WireOp],
    ) -> Result<bool, Error> {
        if self.client().is_some()
            || ops.is_empty()
            || is_origin_node(node)
            || self
                .shard
                .borrow()
                .awaits(crate::db::shard::CommitRef { node, tx })
            || !ops.iter().all(|op| self.latest_only(op.table()))
            || !self.has_pruned_txs().await?
        {
            return Ok(false);
        }
        self.conn
            .cached_row(
                "SELECT p.through FROM _jazz_pruned_txs AS p JOIN _jazz_nodes AS n ON n.n = p.n \
                 WHERE n.node = ?1",
                [node.to_vec()],
                |r| r.get::<_, i64>(0),
            )
            .await
            .optional()
            .map(|through| through.is_some_and(|through| tx as i64 <= through))
            .map_err(storage)
    }

    async fn has_pruned_txs(&self) -> Result<bool, Error> {
        has_pruned_txs(&self.conn, &self.pruned_txs).await
    }

    /// Drop the dedupe entries of accepted commits that wrote only tables
    /// their version declares latest-only (SPEC 4 §4.9), keeping each
    /// node's newest. An entry stays until the same node's next commit is
    /// accepted: it then holds the node's counter and answers the resend
    /// most likely to come. Each node's newest such commit waits in
    /// `_jazz_pruned_txs` (`waiting`), beside the newest tx whose entry was
    /// dropped (`through`). A resend of a dropped commit is answered as
    /// accepted ([`Self::dropped`]); a later write built on one counts as
    /// blind (`resolve_bases`). A cross-shard part's entry is never
    /// dropped: it is its cross-shard commit's recorded fate. A store with
    /// no latest-only table never creates the table.
    pub(crate) async fn prune_transactions(
        &self,
        (node, tx): ([u8; 16], u64),
        ops: &[StagedOp],
        retention: &BTreeSet<String>,
    ) -> Result<(), Error> {
        if self.retention().is_empty() {
            return Ok(());
        }
        self.exec(PRUNED_TXS_DDL, []).await.map_err(storage)?;
        pruned_txs_created(&self.conn, &self.pruned_txs);
        // The commit's own version decides, as for its history.
        let latest_only = !ops.is_empty()
            && !self
                .shard
                .borrow()
                .awaits(crate::db::shard::CommitRef { node, tx })
            && ops.iter().all(|op| retention.contains(op.table()));
        // A thin client's commits reach the authority through any of its
        // servers, so out of order (`INV-HIST-23` holds per server): each
        // keeps its exact entry, which a resend is answered from, until it
        // ages out.
        if is_origin_node(node) {
            return self.note_origin_entry(node, tx, latest_only).await;
        }
        let code = self.node_code(node).await?;
        let waiting: Option<i64> = self
            .conn
            .cached_row(
                "SELECT waiting FROM _jazz_pruned_txs WHERE n = ?1",
                [code],
                |r| r.get(0),
            )
            .await
            .optional()
            .map_err(storage)?
            .flatten();
        let forget = async |tx: i64| {
            self.exec(
                "DELETE FROM _jazz_transactions \
                 WHERE n = ?1 AND tx = ?2 AND t BETWEEN 0 AND ?3",
                crate::storage::params![code, tx, MAX_SEQ as i64],
            )
            .await
            .map_err(storage)?;
            self.exec(
                "INSERT INTO _jazz_pruned_txs (n, waiting, through) VALUES (?1, NULL, ?2) \
                 ON CONFLICT (n) DO UPDATE SET through = max(through, excluded.through)",
                crate::storage::params![code, tx],
            )
            .await
            .map_err(storage)
        };
        match waiting {
            // An older commit than the waiting one, which stays the
            // node's newest (a dropped one's resend never gets here).
            Some(newest) if newest > tx as i64 => {
                if latest_only {
                    forget(tx as i64).await?;
                }
                return Ok(());
            }
            Some(older) => {
                forget(older).await?;
            }
            None => {}
        }
        let waiting = latest_only.then_some(tx as i64);
        self.exec(
            "INSERT INTO _jazz_pruned_txs (n, waiting, through) VALUES (?1, ?2, -1) \
             ON CONFLICT (n) DO UPDATE SET waiting = excluded.waiting",
            crate::storage::params![code, waiting],
        )
        .await
        .map_err(storage)?;
        Ok(())
    }

    /// Note the dedupe entry the authority just recorded for thin writer
    /// `node`'s commit `tx` (SPEC 8 §8.14), and drop the entries that aged
    /// out. Only a `prunable` entry of a writer that bounds its resends
    /// ([`is_bounded_origin_node`]) ages: a refusal, or an accepted commit
    /// that wrote only tables its version declares latest-only. Any other
    /// accepted commit's entry is also its history's record (history reads
    /// name versions by it, and later writes build on it), kept as every
    /// writer's is. An entry older than [`ORIGIN_ENTRY_RETENTION_MS`] on
    /// this store's clock is dropped, and so is its node's `_jazz_nodes`
    /// row once the node has no entry left. A resend after that is written
    /// again: a client stops resending well before (the known limit is a
    /// replica that holds the upload that long). Each call reads and drops
    /// at most [`ORIGIN_PRUNE_BATCH`] expired entries, by age.
    pub(crate) async fn note_origin_entry(
        &self,
        node: [u8; 16],
        tx: u64,
        prunable: bool,
    ) -> Result<(), Error> {
        // A relay's entries are its own uploads' record, not dedupe.
        if self.client().is_some() {
            return Ok(());
        }
        let now = self.now_ms();
        // A client that does not bound its resends may resend any time:
        // its entries are kept, as before.
        if prunable && is_bounded_origin_node(node) {
            self.exec(ORIGIN_ENTRIES_DDL, []).await.map_err(storage)?;
            self.exec(
                "INSERT OR IGNORE INTO _jazz_origin_entries (at, n, tx) VALUES (?1, ?2, ?3)",
                crate::storage::params![now, self.node_code(node).await?, tx as i64],
            )
            .await
            .map_err(storage)?;
        } else if !self.has_table("_jazz_origin_entries").await? {
            return Ok(());
        }
        let expired: Vec<(i64, i64, i64)> = {
            let mut statement = self
                .conn
                .prepare(
                    "SELECT at, n, tx FROM _jazz_origin_entries WHERE at < ?1 ORDER BY at LIMIT ?2",
                    true,
                )
                .map_err(storage)?;
            (async {
                let rows = statement
                    .query_map(
                        crate::storage::params![
                            now.saturating_sub(ORIGIN_ENTRY_RETENTION_MS),
                            ORIGIN_PRUNE_BATCH
                        ],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .await?;
                rows.collect().await
            })
            .await
            .map_err(storage)?
        };
        let mut nodes = BTreeSet::new();
        for (at, code, tx) in expired {
            self.exec(
                "DELETE FROM _jazz_origin_entries WHERE at = ?1 AND n = ?2 AND tx = ?3",
                crate::storage::params![at, code, tx],
            )
            .await
            .map_err(storage)?;
            self.exec(
                "DELETE FROM _jazz_transactions WHERE n = ?1 AND tx = ?2",
                crate::storage::params![code, tx],
            )
            .await
            .map_err(storage)?;
            nodes.insert(code);
        }
        let pruned_txs = !nodes.is_empty() && self.has_pruned_txs().await?;
        for code in nodes {
            let left: bool = self
                .conn
                .cached_row(
                    "SELECT EXISTS (SELECT 1 FROM _jazz_transactions WHERE n = ?1)",
                    [code],
                    |r| r.get(0),
                )
                .await
                .map_err(storage)?;
            if left {
                continue;
            }
            // Nothing else names a node by its code: the next node interned
            // may take it.
            self.exec("DELETE FROM _jazz_nodes WHERE n = ?1", [code])
                .await
                .map_err(storage)?;
            StoreFacts::current(&self.facts, &self.conn)
                .nodes
                .retain(|_, kept| *kept != code);
            if pruned_txs {
                self.exec("DELETE FROM _jazz_pruned_txs WHERE n = ?1", [code])
                    .await
                    .map_err(storage)?;
            }
        }
        Ok(())
    }

    /// Where a commit landed: `Some(at)` once accepted (in the authority's
    /// order, or a relay's own commit carrying it), `None` once rejected.
    /// Kept by the authority for every upload and by a replica for its
    /// own, so snapshots that name individual commits stay readable after
    /// they settle.
    pub(crate) async fn record_settled(
        &self,
        node: [u8; 16],
        tx: u64,
        at: Option<Pos>,
    ) -> Result<(), Error> {
        let code = self.node_code(node).await?;
        self.exec(
            "INSERT INTO _jazz_transactions (n, tx, t) VALUES (?1, ?2, ?3) \
             ON CONFLICT (n, tx) DO UPDATE SET t = excluded.t",
            crate::storage::params![code, tx as i64, at.map(Pos::t)],
        )
        .await
        .map_err(storage)?;
        Ok(())
    }

    /// The sessions' commits this store's own commit `seq` carries, as it
    /// accepted them through a relay.
    fn relayed_origins(&self, seq: u64) -> Result<Vec<([u8; 16], u64)>, Error> {
        // A relay keeps each session commit it carries under that
        // session's order (see `authorize_commit`).
        Ok(match self.own_order.borrow().get(&seq) {
            Some(&(_, node, tx)) if node != *self.identity.node.as_bytes() => vec![(node, tx)],
            _ => Vec::new(),
        })
    }

    /// Where `node`'s commit `tx` landed: `Some(Some(position))`, rejected
    /// (`Some(None)`), or unknown here (`None`). A row with no `seq` reads as
    /// rejected: every `record_fate` is paired with a `record_settled` in the
    /// same transaction, so an accepted commit's row always has one.
    pub(crate) async fn settled(
        &self,
        node: [u8; 16],
        tx: u64,
    ) -> Result<Option<Option<Pos>>, Error> {
        match self
            .conn
            .cached_row(
                "SELECT t.t FROM _jazz_transactions AS t JOIN _jazz_nodes AS n ON n.n = t.n \
             WHERE n.node = ?1 AND t.tx = ?2",
                crate::storage::params![node.to_vec(), tx as i64],
                |r| r.get::<_, Option<i64>>(0),
            )
            .await
        {
            Ok(t) => Ok(Some(t.map(Pos::from_t))),
            Err(crate::storage::SqlError::QueryReturnedNoRows) => Ok(None),
            Err(error) => Err(storage(error)),
        }
    }

    /// Whether `node`'s commit accepted at `seq` exists (by
    /// `_jazz_transactions_by_t`).
    #[cfg(feature = "e2ee-client")]
    pub(crate) async fn settled_at(&self, node: [u8; 16], seq: u64) -> Result<bool, Error> {
        let found = self
            .conn
            .cached_row(
                "SELECT count(*) FROM _jazz_transactions AS t JOIN _jazz_nodes AS n ON n.n = t.n \
             WHERE t.t = ?2 AND n.node = ?1",
                crate::storage::params![node.to_vec(), Pos::at(seq).t()],
                |r| r.get::<_, i64>(0),
            )
            .await
            .map_err(storage)?;
        Ok(found > 0)
    }

    /// Where each of `own` (this replica's commits unsettled at a
    /// serializable snapshot) has since landed.
    pub(crate) async fn own_landings(&self, own: &[u64]) -> Result<HashMap<u64, Pos>, Error> {
        let me = *self.identity.node.as_bytes();
        let mut landed = HashMap::new();
        for &tx in own {
            if let Some(Some(seq)) = self.settled(me, tx).await? {
                landed.insert(tx, seq);
            }
        }
        Ok(landed)
    }

    /// A serializable transaction's snapshot on this store: the authority's
    /// state through `snapshot` plus this replica's own commits that were
    /// unsettled at begin (`own`), wherever each is now: settled at a seq,
    /// still pending at its local seq, or rejected (then it never happened).
    pub(crate) async fn serializable_cut(&self, snapshot: Pos, own: &[u64]) -> Result<Cut, Error> {
        let mut cut = Cut::at(snapshot);
        let me = *self.identity.node.as_bytes();
        for &tx in own {
            match self.settled(me, tx).await? {
                Some(Some(at)) => cut.extra.push(versioned(at, me, tx)),
                Some(None) => {}
                None => cut.extra.push(self.own_rank(tx)),
            }
        }
        Ok(cut)
    }

    /// Whether this store relays its sessions' reads to an upstream: a
    /// replica, unless its host says it has no server (then it serves them
    /// itself, settled at the authority seq it knows; its sessions' commits
    /// stay pending all the same).
    fn relays_upstream(&self) -> bool {
        self.client().is_some_and(|client| {
            let link = client.hint.get();
            !(link.reported && link.hint == RemoteLinkHint::NoServer)
        })
    }

    /// Whether a relay owes session `index` a position its upstream
    /// moved: the connection's (`at`), once the session was told one, or
    /// a settled result's upstream read's, or that read's global answer.
    fn owes_positions(&self, index: usize, at: u64) -> bool {
        let session = &self.sessions.borrow()[index];
        let Some(client) = self.client() else {
            return false;
        };
        session.connection_settled.is_some_and(|sent| sent != at)
            || self.relays_upstream()
                && session.settles.values().any(|settle| {
                    settle.sent.is_some_and(|sent| {
                        sent < client.settled_through(&settle.key)
                            || !settle.global && client.settled_globally(&settle.key)
                    })
                })
    }

    /// Hold `stages` as the encryption stage this store knows and tells
    /// its sessions; counts a change.
    pub(crate) fn hold_encryption_stage(&self, stages: crate::protocol::EncryptionStages) {
        if self.encryption_stage.borrow().as_ref() == Some(&stages) {
            return;
        }
        *self.encryption_stage.borrow_mut() = Some(stages);
        self.encryption_stage_version
            .set(self.encryption_stage_version.get().wrapping_add(1));
    }

    /// The encryption stage a replica last received, as it stored it
    /// ([`ENCRYPTION_STAGES_META`]); `None` when it never received one. A
    /// value this build cannot decode (a later build wrote it) reads as
    /// `Refuse` with its cuts at [`u64::MAX`]: nothing new is classical and
    /// no verdict on a record already accepted changes (E2EE §2.13).
    pub(super) async fn stored_encryption_stages(
        &self,
    ) -> Result<Option<crate::protocol::EncryptionStages>, Error> {
        if !self.has_table("_jazz_meta").await? {
            return Ok(None);
        }
        match self
            .conn
            .cached_row(
                "SELECT v FROM _jazz_meta WHERE k = ?1",
                [ENCRYPTION_STAGES_META],
                |r| r.get::<_, Vec<u8>>(0),
            )
            .await
        {
            Ok(bytes) => Ok(Some(postcard::from_bytes(&bytes).unwrap_or_else(|_| {
                crate::protocol::EncryptionStage::Refuse {
                    unpublished_from: u64::MAX,
                    from: u64::MAX,
                }
                .into()
            }))),
            Err(crate::storage::SqlError::QueryReturnedNoRows) => Ok(None),
            Err(error) => Err(storage(error)),
        }
    }

    /// Store `stages` as the encryption stage this replica last received.
    pub(super) async fn persist_encryption_stages(
        &self,
        stages: &crate::protocol::EncryptionStages,
    ) -> Result<(), Error> {
        let bytes = postcard::to_allocvec(stages)
            .map_err(|error| Error::new(ErrorCode::Storage, error.to_string()))?;
        self.exec(
            "INSERT OR REPLACE INTO _jazz_meta (k, v) VALUES (?1, ?2)",
            crate::storage::params![ENCRYPTION_STAGES_META, bytes],
        )
        .await
        .map_err(storage)?;
        Ok(())
    }

    /// The seq this store tells its sessions it is complete through. A
    /// relay tells them the authority's seq it knows, with a server or
    /// without one (it numbers no accepted positions: its own writes and
    /// its sessions' stay pending until a server accepts them), so a
    /// session's snapshot is one the authority validates against as it is.
    pub(crate) fn served_through(&self) -> u64 {
        match self.client() {
            Some(client) => client.known,
            // A shard's held position may still take a cross-shard part.
            None => match self.shard.borrow().lowest_hold() {
                Some(held) => self.seq.get().min(held - 1),
                None => self.seq.get(),
            },
        }
    }

    /// The read a replica runs for `read` over stored `tables`. Its
    /// upstream settles each read apart (SPEC 8 §8.4): a live result is
    /// settled as far as its own read's settle, and the connection as far
    /// as `known`. While the store holds another writer's accepted versions
    /// of those tables past that position, the read is a cut at it: its
    /// rows are as of the position, never part of a commit the upstream has
    /// not settled for it, plus this replica's own writes (unsettled, or
    /// accepted past the position). Otherwise it reads the current state.
    pub(crate) fn visible_read<'r>(
        &self,
        read: &'r ReadSpec,
        tables: &BTreeSet<String>,
    ) -> std::borrow::Cow<'r, ReadSpec> {
        use std::borrow::Cow;
        let Some(client) = self.client() else {
            return Cow::Borrowed(read);
        };
        // A frozen read is its own cut; a branch view reads its branches
        // current (known limit), and so does a read of a latest-only table,
        // which keeps no version to cut back to (INV-HIST-29).
        if read.position == Position::Current
            || client.no_server()
            || read.cut.is_some()
            || read.view.is_some()
            || tables.iter().any(|table| self.latest_only(table))
        {
            return Cow::Borrowed(read);
        }
        let known = Pos::at(client.known);
        let through = match &read.position {
            Position::Remote(key) => Pos::at(client.settled_through(key)),
            Position::At(at) if at.accepted() && at.seq > known.seq => *at,
            _ => known,
        };
        let past = tables.iter().any(|table| {
            client
                .newest_foreign
                .get(table)
                .is_some_and(|&newest| newest > through.seq)
        });
        if !past {
            return Cow::Borrowed(read);
        }
        let mut cut = Cut::at(through);
        cut.extra = client
            .own_accepted
            .iter()
            .filter(|&&(seq, _)| seq > through.seq)
            .map(|&(seq, _)| (Pos::at(seq), None))
            .collect();
        cut.unsettled = !read.settled_only;
        Cow::Owned(ReadSpec {
            cut: Some(cut),
            ..read.clone()
        })
    }

    /// The position this store reads as complete through: the authority's
    /// seq it synced (a replica with no server has synced none past it).
    pub(crate) fn frontier(&self) -> Pos {
        match self.client() {
            Some(client) => Pos::at(client.known),
            None => Pos::at(self.seq.get()),
        }
    }

    /// Advance what this replica knows it is complete through to
    /// authority seq `through`: it only moves forward.
    fn learn_known(&self, through: u64) {
        let client = &mut *self.client_mut().expect("client");
        client.known = client.known.max(through);
    }

    /// The catalogue session `index` is owed: the admitted versions it
    /// keeps no names for, or other names for. Its first, after a `Join`,
    /// is always owed: it rides in the `Welcome`.
    async fn catalogue_for(&self, index: usize) -> Result<Option<CatalogueUpdate>, Error> {
        if !std::mem::take(&mut self.sessions.borrow_mut()[index].catalogue_owed) {
            return Ok(None);
        }
        if self.sessions.borrow()[index].known_catalogue.is_none() {
            return Ok(None);
        }
        let namespace = self.namespace().await?;
        let confirmed: Vec<([u8; 16], [u8; 16])> = if self.publishes_catalogue() {
            self.names()
                .in_order()
                .into_iter()
                .map(|(version, names)| (*version.as_bytes(), crate::names::names_digest(names)))
                .collect()
        } else {
            self.names().confirmations()
        };
        let mut versions = Vec::new();
        let mut sent = Vec::new();
        let mut sent_schemas = Vec::new();
        let admitted = self.admitted();
        for (version, names) in self.names().in_order() {
            let digest = crate::names::names_digest(names);
            let bytes = *version.as_bytes();
            let sessions = self.sessions.borrow();
            let known_catalogue = sessions[index]
                .known_catalogue
                .as_ref()
                .expect("known catalogue");
            if known_catalogue.get(&bytes) == Some(&digest) {
                continue;
            }
            let jazz = if version == self.owner_version.get() {
                &self.owner().jazz
            } else {
                match admitted.iter().find(|(id, _)| *id == version) {
                    Some((_, jazz)) => jazz,
                    // Named by an earlier process, not admitted by this
                    // one: its columns still travel in rows.
                    None => continue,
                }
            };
            sent_schemas.push((jazz.clone(), names.clone()));
            versions.push(CatalogueVersion {
                schema: CatalogueSchema::Known(crate::protocol::SchemaVersion {
                    id: version,
                    schema: jazz.without_permissions(),
                }),
                names: names
                    .tables
                    .iter()
                    .map(|(table, (stored, columns))| {
                        let columns = columns
                            .iter()
                            .map(|(column, stored)| (column.clone(), stored.clone()))
                            .collect();
                        (table.clone(), stored.clone(), columns)
                    })
                    .collect(),
            });
            sent.push((bytes, digest));
        }
        let told = (namespace, confirmed);
        if versions.is_empty() && self.sessions.borrow()[index].told.as_ref() == Some(&told) {
            return Ok(None);
        }
        let cells = self
            .names()
            .cells()
            .iter()
            .map(|cell| {
                let (source, default) = match &cell.rule {
                    crate::names::LensCellRule::Copy(source) => (Some(source.clone()), Cell::Null),
                    crate::names::LensCellRule::Dropped(default) => {
                        (None, Cell::from(default.clone()))
                    }
                };
                CatalogueCell {
                    table: cell.table.clone(),
                    column: cell.column.clone(),
                    since: *cell.since.as_bytes(),
                    source,
                    default,
                }
            })
            .collect();
        let defaults = self
            .added_defaults(sent_schemas.iter().map(|(jazz, names)| (jazz, names)))
            .await?;
        self.sessions.borrow_mut()[index]
            .known_catalogue
            .get_or_insert_with(HashMap::new)
            .extend(sent);
        let (namespace, confirmed) = told.clone();
        self.sessions.borrow_mut()[index].told = Some(told);
        Ok(Some(CatalogueUpdate {
            namespace,
            versions,
            cells,
            defaults,
            confirmed,
        }))
    }

    /// How a subscription resuming from `since` opens (see [`Resume`]):
    /// `None` opens it fresh, shipping the whole result.
    ///
    /// Only an authority resumes: a relay's store may be cold, and its seqs
    /// are not the ones its sessions resume from. A window resumes as any
    /// other read: a write to its own table makes the result as of `since`
    /// decide which unchanged rows entered or left it, and its opening lists
    /// its rows. A flat-join, aggregate, relation or history read opens
    /// fresh, as does a one-shot read with its own claims (they are not part
    /// of the session's read context the client resumes from), a `since`
    /// past what this store serves (a reset store), or one at or before the
    /// current schema's activation (its policies may read differently).
    ///
    /// A store with encryption hooks never resumes: the rows it shipped
    /// were the ones its hooks could open (and its residual kept), which
    /// neither the result as of `since` nor a row's seq records. A key
    /// that arrived since makes unchanged rows readable, and a resumed
    /// read would take them for rows the client holds.
    async fn resume_from(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &ReadSpec,
        support: &[Support],
        settled: Settled<'_>,
        request_claims: bool,
    ) -> Result<Option<Resume>, Error> {
        let Settled { since, then } = settled;
        if self.e2ee_hooks().is_some() {
            return Ok(None);
        }
        let query = &prepared.query;
        if self.client().is_some()
            || request_claims
            || read.cut.is_some()
            || since > self.served_through()
            || query.flat_join.is_some()
            || query.aggregate.is_some()
            || query.relation.is_some()
            || is_history_table(&query.table)
            || crate::catalogue::activated_seq(&self.conn)
                .await?
                .is_some_and(|at| at >= since)
        {
            return Ok(None);
        }
        // Membership inputs: every table the read and its policies read
        // (its own included: a filter or policy may read other rows of
        // it), and the supporting tables with their policies' inputs.
        let mut inputs = self.read_dependencies_in(
            prepared,
            identity,
            read,
            self.read_namespace(prepared).await?,
        )?;
        // The policies that govern the read: a pinned session's bundle's,
        // as `read_dependencies_in` takes them.
        let owner_schema = self.owner();
        let policies = prepared
            .schema
            .as_ref()
            .map_or(&*owner_schema, |schema| schema.policy_schema());
        let mut tables = Vec::new();
        support_tables(support, &mut tables, &mut HashSet::new());
        for table in tables {
            if let Some(author) = identity
                && policies.by_stored(&table).is_some()
            {
                inputs.extend(self.read_policy_tables(policies, &table, author)?);
            }
            inputs.insert(table);
        }
        // Read under another bundle's policies, the client may have been
        // shown other rows: the result as of `since` is read again under
        // them, whatever was written since, and their own inputs count.
        let mut moved = then.is_some();
        if let (Some(then), Some(author)) = (then, identity) {
            let policies = then.policies.policy_schema();
            for table in inputs.clone() {
                if policies.by_stored(&table).is_some() {
                    inputs.extend(self.read_policy_tables(policies, &table, author)?);
                }
            }
        }
        for table in &inputs {
            if self.owner().by_stored(table).is_none() {
                moved = true;
                break;
            }
            // Any version after the authority's `since`: a newer accepted
            // one, or an unsettled one.
            let newer: Option<i64> = self
                .conn
                .cached_row(
                    &format!("SELECT 1 FROM {} WHERE _clock > ?1 LIMIT 1", quote(table)),
                    [since as i64],
                    |r| r.get(0),
                )
                .await
                .optional()
                .map_err(storage)?;
            if newer.is_some() {
                moved = true;
                break;
            }
        }
        // A branch view's prior result reads its head (and live base) as
        // of `since`; a frozen base keeps its own cut.
        // Its prior result would read a latest-only input as of `since`,
        // a version that table may have dropped: it opens fresh instead.
        if moved && inputs.iter().any(|table| self.latest_only(table)) {
            return Ok(None);
        }
        let prior = if moved {
            let read = ReadSpec {
                cut: Some(Cut::at(Pos::at(since))),
                ..read.clone()
            };
            let prepared = then.map_or(prepared, |then| &then.prepared);
            Some(
                self.run(prepared, identity, &read)
                    .await?
                    .iter()
                    .map(|row| row.id)
                    .collect(),
            )
        } else {
            None
        };
        // A mark or resolution after `since` is a change to its target
        // row (SPEC 8 §8.4): a row of the read's table ships again; one of
        // a table it reads besides cannot be told apart, so the read opens
        // fresh.
        let mut merged = HashSet::new();
        let root = self
            .owner()
            .table(&query.table)
            .map(|table| table.stored.clone())
            .ok();
        for (table, row) in self.merged_since(since).await? {
            if Some(&table) == root.as_ref() {
                merged.insert(row);
            } else if inputs.contains(&table) {
                return Ok(None);
            }
        }
        Ok(Some(Resume {
            since,
            prior,
            then: then.map(|then| then.policies.clone()),
            merged,
        }))
    }

    /// A session's serializable commit as this relay uploads it, under
    /// the session's id: its own commits stay the session's, and a read of
    /// this relay's unsettled version names the commit that wrote it (the
    /// authority places each where it settled). Its snapshot and every
    /// other read version are already the authority's seqs
    /// ([`Self::served_through`]).
    fn relayed_serializable(
        &self,
        snapshot: u64,
        reads: Vec<WireRead>,
        own: Vec<u64>,
    ) -> Result<Kind, Error> {
        let me = *self.identity.node.as_bytes();
        let client = self.client().expect("a relay is a client");
        let pending = client.pending.borrow();
        let named = reads
            .into_iter()
            .map(|read| {
                let rows = read
                    .rows
                    .into_iter()
                    .map(|(row, by, t)| match by {
                        // A version of this relay's own commit, by the id it
                        // uploads it under.
                        Some(node) if node == me => match pending.upload_id(t) {
                            Some(id) => (row, Some(*id.node.as_bytes()), id.time.0),
                            None => (row, by, t),
                        },
                        _ => (row, by, t),
                    })
                    .collect();
                WireRead { rows, ..read }
            })
            .collect();
        Ok(Kind::Serializable {
            snapshot,
            reads: named,
            own,
        })
    }

    /// How a serializable read names the version `at` it read of a row
    /// (see [`WireRead::rows`]): an accepted one by position, a pending one
    /// by the commit that wrote it, (node, tx), which the authority finds
    /// where it settled. Two writers' pending versions can share a
    /// position; their commits cannot.
    pub(crate) fn read_version(&self, at: Rank) -> (Option<[u8; 16]>, u64) {
        match at {
            (pos, _) if pos.accepted() => (None, pos.t() as u64),
            (_, Some((node, tx))) => (Some(node), tx),
            (pos, None) => match self.own_seq_at(at) {
                Some(tx) => (Some(*self.identity.node.as_bytes()), tx),
                None => (None, pos.t() as u64),
            },
        }
    }

    /// The own commits a replica's serializable transaction began over:
    /// those still unsettled (none on the authority), and those accepted
    /// past the position it knows.
    pub(crate) fn unsettled_own(&self) -> Vec<u64> {
        self.client().map_or_else(Vec::new, |client| {
            client
                .pending
                .borrow()
                .iter()
                .map(|p| p.tx)
                .chain(client.own_accepted.iter().map(|&(_, tx)| tx))
                .collect()
        })
    }

    /// The cut a snapshot reference reads: the authority's state through
    /// its global base, plus each commit it names individually (a
    /// replica's writes not yet settled when it was captured) wherever
    /// that commit is now: still pending here, or settled at a seq.
    pub(crate) async fn resolve_snapshot(&self, snapshot: &SnapshotRef) -> Result<Cut, Error> {
        if snapshot.local_base.0 != 0 {
            return Err(unsupported(
                "snapshot references with a local base (captured before SQLite)",
            ));
        }
        // A replica reads snapshots from its own store: it must already hold
        // the authority state the reference was captured at.
        let horizon = match self.client() {
            Some(client) => client.known,
            None => self.seq.get(),
        };
        if snapshot.global_base.0 > horizon {
            return Err(snapshot_unavailable(
                "it was captured past the authority state this store has synced",
            ));
        }
        let mut cut = Cut::at(Pos::at(snapshot.global_base.0));
        let me = *self.identity.node.as_bytes();
        for dot in &snapshot.dots {
            let node = *dot.node.as_bytes();
            let tx = dot.time.0;
            match self.settled(node, tx).await? {
                Some(Some(seq)) => {
                    cut.extra.push(versioned(seq, node, tx));
                    continue;
                }
                // Rejected: it never happened.
                Some(None) => continue,
                None => {}
            }
            if node == me
                && let Some(client) = self.client()
            {
                if client.pending.borrow().contains(tx) {
                    cut.extra.push(self.own_rank(tx));
                    continue;
                }
                if client.fates.get(&tx).is_some_and(Result::is_err) {
                    continue;
                }
            }
            return Err(snapshot_unavailable(
                "it names another replica's commits not yet settled here",
            ));
        }
        Ok(cut)
    }

    /// Reload pending commits and their history baselines after a restart.
    pub(crate) async fn load_client(&self) -> Result<(), Error> {
        if self.meta("client").await?.is_none() {
            return Ok(());
        }
        // This replica's counter numbers its own commits: it resumes after
        // its newest unsettled version. A settled upload's rows now carry
        // server seqs, so the stored versions no longer show the seqs
        // handed out. The fates recorded for this node do: the next commit
        // continues after them, or it would reuse a transaction id the
        // authority dedupes away. Its file may also have lost commits it
        // uploaded (a lost tail, a restored backup): `next_seq` numbers a
        // file's commits after its wall clock too, past those (INV-EDGE-28).
        let me = *self.identity.node.as_bytes();
        self.me.set(self.own_code().await?);
        let (tx, hlc) = self.own_high_water().await?;
        self.seq.set(tx);
        // Its later commits order after every pending version it holds,
        // counted as any HLC it is sent is.
        self.observe_hlc(hlc);
        let settled: Option<i64> = self
            .conn
            .cached_row(
                "SELECT MAX(t.tx) FROM _jazz_transactions AS t JOIN _jazz_nodes AS n \
                 ON n.n = t.n WHERE n.node = ?1",
                [me.to_vec()],
                |r| r.get(0),
            )
            .await
            .map_err(storage)?;
        self.seq
            .set(self.seq.get().max(settled.unwrap_or(0) as u64));
        // So do pending commits, including ones that left no local rows (a
        // delete of a row this replica does not hold).
        let pending: Option<i64> = self
            .conn
            .cached_row("SELECT MAX(tx) FROM _jazz_pending", [], |r| r.get(0))
            .await
            .map_err(storage)?;
        self.seq
            .set(self.seq.get().max(pending.unwrap_or(0) as u64));
        if let Some(stages) = self.stored_encryption_stages().await? {
            self.hold_encryption_stage(stages);
        }
        let mut client = Client::new(me);
        client.stranded = self.meta("stranded").await?.is_some();
        client.known = self.meta("known").await?.unwrap_or(0);
        client.persisted_known = client.known;
        for tx in pending::txs(&self.conn).await? {
            let commit = pending::read(&self.conn, tx).await?;
            let rows = self.pending_rows(tx).await?;
            let SyncMessage::Commit {
                id,
                clock,
                ops,
                acting,
                kind,
            } = &commit
            else {
                continue;
            };
            let (id, clock) = (*id, *clock);
            // Its versions sit at its commit clock: the rows below are
            // looked up there.
            self.own_order
                .borrow_mut()
                .insert(tx, (clock, *id.node.as_bytes(), id.time.0));
            let serializable = matches!(kind, WireKind::Serializable { .. });
            let mut ops = ops
                .iter()
                .cloned()
                .map(from_wire)
                .collect::<Result<Vec<_>, _>>()?;
            if let Some(author) = acting.author().map(AuthorSubject::from_canonical) {
                let author = author.map_err(|e| {
                    crate::format::unsupported(format_args!("a pending commit's author: {e}"))
                })?;
                let session = matches!(acting, Acting::Session { .. });
                ops.iter_mut().for_each(|op| op.attribute(author, session));
            }
            // Its rows as this store holds them, each at the commit's local
            // seq (the current version, or history under a later pending
            // write), as it held them when it sent it.
            let mut over = HashSet::new();
            for row_key @ (table, row, key) in &rows {
                if client.pending.borrow().newest(row_key).is_some()
                    || self.upstream_baseline(table, *row, key).await?.is_some()
                {
                    over.insert(row_key.clone());
                }
            }
            let expected = Some(self.expected_rows(tx, &ops, &rows, &over).await?);
            // It may have pushed some of its nodes before the restart.
            if large_estimate(&commit).is_some() {
                client.attempted.insert(id);
            }
            if *id.node.as_bytes() == client.node
                && let Some(estimate) = large_estimate(&commit)
            {
                client.uploads.insert(
                    tx,
                    UploadState {
                        estimate,
                        ..UploadState::default()
                    },
                );
                client.uploads_changed.insert(tx);
            }
            client.pending.borrow_mut().push(Pending {
                tx,
                clock,
                id,
                serializable,
                ops,
                rows,
                expected,
            });
            client.port.queues.unsent.borrow_mut().push(commit);
        }
        // Its own later commits order after every pending one, as they did
        // before it restarted.
        let floor = client.pending.borrow().iter().map(|p| p.clock).max();
        let keys: BTreeSet<RowKey> = client
            .pending
            .borrow()
            .iter()
            .flat_map(|pending| pending.rows.iter().cloned())
            .collect();
        for (table, row, key) in keys {
            let image = self.upstream_baseline(&table, row, &key).await?;
            client.baselines.insert((table, row, key), image);
        }
        self.restore_positions(&mut client).await?;
        self.client.replace(Some(client));
        if let Some(floor) = floor {
            self.observe_hlc(floor);
        }
        Ok(())
    }

    /// What reads by position need of a reopened store (SPEC 8 §8.4): the
    /// newest accepted version each table holds, and this replica's own
    /// commits accepted past what it knows of its upstream, from its
    /// settled-transaction records. Rows the store kept from before are
    /// then read as of `known` until the upstream settles them again.
    async fn restore_positions(&self, client: &mut Client) -> Result<(), Error> {
        // A store that wrote before it became a replica holds its own
        // versions at the authority's numbering, and never syncs them:
        // nothing it holds is past a position it reads as of.
        if client.stranded {
            return Ok(());
        }
        for table in self.physical().tables.keys() {
            let newest: Option<i64> = self
                .conn
                .cached_row(
                    &format!(
                        "SELECT MAX(_clock) FROM {} WHERE _clock >= 0 AND _clock < ?1",
                        quote(table)
                    ),
                    [band_start(PENDING)],
                    |r| r.get(0),
                )
                .await
                .map_err(storage)?;
            if let Some(newest) = newest {
                client.newest_foreign.insert(table.clone(), newest as u64);
            }
        }
        let node = self.node_code(*self.identity.node.as_bytes()).await?;
        let mut statement = self
            .conn
            .prepare(
                "SELECT t, tx FROM _jazz_transactions \
                 WHERE n = ?1 AND t > ?2 AND t < ?3",
                true,
            )
            .map_err(storage)?;
        let own = statement
            .query_map([node, client.known as i64, band_start(PENDING)], |r| {
                Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64))
            })
            .await
            .map_err(storage)?
            .collect::<Vec<_>>()
            .await
            .map_err(storage)?;
        client.own_accepted.extend(own);
        Ok(())
    }
}

impl Client {
    /// Forget closed reads' holds once every read they wait for was told
    /// what it holds, or closed (see `closed_holds`).
    fn prune_closed_holds(&mut self) {
        let reads = &self.reads;
        self.closed_holds.retain_mut(|(_, waiting)| {
            waiting.retain(|id| {
                reads
                    .get(id)
                    .and_then(ActiveRead::live)
                    .is_some_and(|live| !live.told())
            });
            !waiting.is_empty()
        });
    }

    /// Whether a live read, or a closed one still kept, holds `row` of
    /// stored table `table`.
    fn holds_row(&self, table: &str, row: &[u8; 16]) -> bool {
        self.reads
            .values()
            .filter_map(ActiveRead::live)
            .map(|live| &live.holds)
            .chain(self.closed_holds.iter().map(|(holds, _)| holds))
            .filter_map(|holds| holds.get(table))
            .any(|rows| rows.contains(row))
    }

    /// Whether one-shot request `id`'s answer is still being judged, or
    /// rows it asked for whole have not arrived (see `Client::owed`).
    fn owes(&self, id: u64) -> bool {
        self.owed.get(&id).is_some_and(|rows| {
            rows.as_ref()
                .is_none_or(|rows| rows.iter().any(|row| self.whole.contains_key(row)))
        })
    }

    /// Count `bytes` of upload `tx` as stored upstream.
    fn credit_upload(&mut self, tx: u64, bytes: u64) {
        if let Some(upload) = self.uploads.get_mut(&tx) {
            upload.done = upload.done.saturating_add(bytes);
            self.uploads_changed.insert(tx);
        }
    }

    /// Every unfinished upload's state may have changed (its link came
    /// or went).
    fn touch_uploads(&mut self) {
        let open: Vec<u64> = self
            .uploads
            .iter()
            .filter(|(_, upload)| upload.outcome.is_none())
            .map(|(tx, _)| *tx)
            .collect();
        self.uploads_changed.extend(open);
    }

    /// A new link: what the old one was told and acknowledged is gone.
    fn reset_push_acks(&mut self) {
        self.unacked.clear();
        self.acked_through = 0;
        self.stored_upstream.clear();
        self.touch_uploads();
    }

    fn forget_once(&mut self, id: u64) {
        self.answers.remove(&id);
        self.owed.remove(&id);
        self.reads.remove(&id);
        self.port.queues.outbox.borrow_mut().retain(|message| {
            !matches!(message, SyncMessage::Read { id: read, span: ReadSpan::Once { .. }, .. } if *read == id)
        });
    }

    /// These requests belonged to the old link. Live fetch futures and
    /// relayed reads re-register when retried; fire-and-forget refreshes end.
    /// Persisted watermarks describe the cache, so they remain reusable.
    fn clear_once_requests(&mut self) {
        self.reads.retain(|_, read| read.live().is_some());
        self.port.queues.outbox.borrow_mut().retain(|message| {
            !matches!(
                message,
                SyncMessage::Read {
                    span: ReadSpan::Once { .. },
                    ..
                }
            )
        });
    }

    /// The local seq of commit `id` this store uploads: its own (its
    /// node's counter is its local seq), or a session's it carries.
    fn local_tx(&self, id: &TxId) -> Option<u64> {
        if *id.node.as_bytes() == self.node {
            return Some(id.time.0);
        }
        self.pending
            .borrow()
            .iter()
            .find(|p| p.id == *id)
            .map(|p| p.tx)
    }

    /// Whether the current connection answered the upstream live read
    /// under `key` as the global authority.
    fn settled_globally(&self, key: &str) -> bool {
        self.live_reads
            .get(key)
            .and_then(|id| self.reads.get(id))
            .and_then(ActiveRead::live)
            .is_some_and(|live| live.link.answer() == Some(true))
    }

    /// The one reset of every live read's per-connection state: on a
    /// detach (no link: `None`) and on each new connection (its number).
    /// What a read keeps across connections (its holds, resume point,
    /// visible position and last answer) stands.
    fn reset_reads(&mut self, connection: Option<u64>) {
        for live in self.reads.values_mut().filter_map(ActiveRead::live_mut) {
            live.reset_for(connection);
        }
    }

    /// How far the live read `key` is settled: its own settle, or the
    /// connection's position when that is further.
    fn settled_through(&self, key: &str) -> u64 {
        let visible = self
            .live_reads
            .get(key)
            .and_then(|id| self.reads.get(id))
            .and_then(|read| match &read.lifetime {
                ReadLifetime::Live(live) => live.visible,
                ReadLifetime::Once { .. } => None,
            });
        match visible {
            Some(at) if at.accepted() => at.seq.max(self.known),
            _ => self.known,
        }
    }

    /// Its host says there is no server: it is the last word on its store.
    fn no_server(&self) -> bool {
        let link = self.hint.get();
        link.reported && link.hint == RemoteLinkHint::NoServer
    }

    /// Whether a session's Global fate landed `at` waits for this relay's
    /// position to cover it ([`HeldFate`]). Not when one never will: its
    /// host says there is no server, it is stranded, or its upstream
    /// serves another authority history. Those release what is held.
    fn holds_fates(&self, at: u64) -> bool {
        // A stranded store never holds one: it refuses every upstream from
        // the moment it becomes a replica, so no fate reaches it. Checked
        // all the same, so a later way to strand a relay cannot hold fates
        // forever.
        at > self.known && !self.no_server() && !self.stranded && self.authority_changed().is_none()
    }

    fn new(node: [u8; 16]) -> Self {
        let hint = Rc::new(StdCell::new(Link {
            hint: RemoteLinkHint::NoServer,
            since: Instant::now(),
            reported: false,
            detached: false,
        }));
        Client {
            node,
            connection: 0,
            sent: SentCommits::default(),
            port: Rc::new(UpstreamPort {
                hint: hint.clone(),
                transport: RefCell::default(),
                refusal: RefCell::default(),
                queues: Rc::default(),
            }),
            forget_upstream: false,
            hint,
            next_id: 1,
            reads: HashMap::new(),
            live_reads: HashMap::new(),
            closed_holds: Vec::new(),
            pending: Rc::default(),
            fates: HashMap::new(),
            unreported_rejections: BTreeMap::new(),
            local_fates: HashSet::new(),
            refused: Vec::new(),
            stored: HashSet::new(),
            baselines: HashMap::new(),
            known: 0,
            persisted_known: 0,
            own_accepted: BTreeSet::new(),
            newest_foreign: HashMap::new(),
            visibility_moved: false,
            answers: HashMap::new(),
            advice: HashMap::new(),
            #[cfg(feature = "e2ee-client")]
            parked_advice: HashMap::new(),
            pushed: HashMap::new(),
            pushing: HashMap::new(),
            attempted: HashSet::new(),
            asks: HashMap::new(),
            next_ask: 0,
            uploads: BTreeMap::new(),
            uploads_changed: BTreeSet::new(),
            uploads_reported: HashMap::new(),
            unacked: VecDeque::new(),
            acked_through: 0,
            stored_upstream: HashSet::new(),
            arrived: false,
            relayed_fetches: Vec::new(),
            relay_ready: false,
            held_fates: Vec::new(),
            position_probe: None,
            unadmitted: false,
            stranded: false,
            uncatalogued: None,
            catalogued: false,
            context: None,
            whole: HashMap::new(),
            owed: HashMap::new(),
            deferred: VecDeque::new(),
            releasing: None,
            forgotten: false,
            stored_points: None,
        }
    }
}

impl Client {
    /// The pending queue's revision (see [`UploadStatus::pending_revision`]).
    pub(crate) fn pending_revision(&self) -> u64 {
        self.pending.borrow().revision
    }

    /// Why this store refused its current link (see
    /// [`Store::refuse_upstream`]), if it did: nothing answers a remote
    /// read until a new link does.
    fn refused_link(&self) -> Option<Error> {
        self.port.refusal.borrow().clone()
    }

    /// The current link's refusal when it is [`ErrorCode::AuthorityChanged`]:
    /// the upstream serves another authority history than this store's.
    fn authority_changed(&self) -> Option<Error> {
        self.refused_link()
            .filter(|error| error.code == ErrorCode::AuthorityChanged)
    }
}

// ---- client ---------------------------------------------------------------

/// The refusal of a commit that authors encrypted text column `column`
/// over a link without `FEATURE_ENCRYPTED_TEXT_MERGE` (SPEC 8 §8.1.1).
fn encrypted_text_merge_unsupported(column: &str) -> Error {
    Error {
        reason: Some(Reason::EncryptedTextMergeUnsupported),
        ..Error::new(
            ErrorCode::WriteRejected,
            format!(
                "the commit writes encrypted text column {column} over a link that does not \
                 support encrypted text merges: upgrade the client"
            ),
        )
    }
}

/// The refusal of a commit written under a schema version the server has
/// not deployed (INV-SYNC-52).
fn schema_version_not_deployed() -> Error {
    Error {
        code: ErrorCode::WriteRejected,
        reason: Some(Reason::SchemaVersionNotDeployed),
        message: "this write was made through a schema version the server has not deployed: \
                  deploy the schema before releasing the app that writes through it"
            .to_owned(),
        space: None,
    }
}

/// Why a store that committed writes before it became a replica refuses
/// every upstream: those commits sit at seqs its upstream numbers its own
/// versions by, and were never recorded for upload, so syncing would lose
/// them to the upstream's rows (#4443). They stay local, and so does what
/// it writes after.
fn stranded() -> Error {
    Error::new(
        ErrorCode::Protocol,
        "this store committed writes before it became a replica, and uploading them is \
         not supported yet: a store that will connect upstream becomes a replica \
         (`become_replica`, or a remote link hint) before it writes",
    )
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Connect this database to its server. Writes from now on upload, and
    /// subscriptions attach remotely.
    pub async fn connect_upstream(&self, transport: Box<dyn Transport>) -> Upstream {
        let _operation = self.write_operation().await;
        self.become_replica_under_lease().await;
        let inner = self.inner.without_overlay();
        let (port, resubscribe) = {
            let client = &mut *inner.client_mut().expect("client");
            // Detaching already ended the one-shot requests sent on the last
            // link; those queued since were never sent and go out on this one.
            if client.port.connected() {
                client.clear_once_requests();
            }
            client.port.transport.take();
            let port = Rc::new(UpstreamPort {
                hint: client.hint.clone(),
                queues: client.port.queues.clone(),
                transport: RefCell::new(Some(Rc::new(RefCell::new(transport)))),
                refusal: RefCell::default(),
            });
            client.port = port.clone();
            self.inner.upstream.replace(Some(port.clone()));
            client.forget_upstream = true;
            let mut link = client.hint.get();
            link.detached = false;
            if !link.reported {
                link.hint = RemoteLinkHint::Live;
            }
            client.hint.set(link);
            // A new server session knows nothing: attach every remote query
            // again and resend unsettled commits (the server dedupes by node
            // and transaction). The new link has its own number: each read
            // starts over on it (a transport swapped without a detach
            // included), and nothing an older link sends moves it on.
            client.connection += 1;
            client.reset_reads(Some(client.connection));
            let resubscribe: Vec<SyncMessage> = client
                .reads
                .iter()
                .filter_map(|(&id, read)| {
                    let live = read.live()?;
                    Some(SyncMessage::Read {
                        id,
                        query: Box::new(read.query.clone()),
                        binding: read.binding.clone(),
                        include_deleted: read.include_deleted,
                        tier: live.reach.tier,
                        wait: live.reach.wait,
                        view: Box::new(read.view.clone()),
                        since: read.since(),
                        span: ReadSpan::Live,
                    })
                })
                .collect();
            // Commits, their chunk pushes and chunk requests a full queue held
            // back are sent again below from what is still owed.
            client.pushing.clear();
            client.asks.clear();
            client.reset_push_acks();
            client.port.queues.outbox.borrow_mut().retain(|m| {
                !matches!(
                    m,
                    SyncMessage::Read {
                        span: ReadSpan::Live,
                        ..
                    } | SyncMessage::Join { .. }
                        | SyncMessage::ResendWhole { .. }
                        | SyncMessage::Commit { .. }
                        | SyncMessage::PushChunks { .. }
                        | SyncMessage::HeldChunks { .. }
                        | SyncMessage::ChunkRequests { .. }
                )
            });
            (port, resubscribe)
        };
        let version = *inner.owner_version.get().as_bytes();
        // The versions whose names this store keeps and whose schema it
        // holds: the server sends those it stores otherwise, or it has and
        // this store lacks. One only an earlier process admitted is sent
        // again, so this one holds it and can serve its own sessions by it.
        let known = inner
            .names()
            .in_order()
            .into_iter()
            .filter(|(version, _)| inner.deployed(*version))
            .map(|(version, names)| (*version.as_bytes(), crate::names::names_digest(names)))
            .collect();
        // What the old session could not answer, the new one may.
        inner.clear_unavailable();
        let reask = {
            let client = &mut *inner.client_mut().expect("client");
            client
                .port
                .queues
                .outbox
                .borrow_mut()
                .insert(0, SyncMessage::Join { version, known });
            client.port.queues.outbox.borrow_mut().extend(resubscribe);
            // Rows still owed whole were asked of the old session.
            if !client.whole.is_empty() {
                let rows = client
                    .whole
                    .iter()
                    .map(|((table, id, key), seq)| (table.clone(), *id, key.clone(), *seq))
                    .collect();
                client
                    .port
                    .queues
                    .outbox
                    .borrow_mut()
                    .push(SyncMessage::ResendWhole { rows });
            }
            // Relayed reads still waiting are asked again: the old session's
            // answers are lost with it.
            let reask: Vec<SyncMessage> = client
                .relayed_fetches
                .iter()
                .filter(|fetch| matches!(client.answers.get(&fetch.upstream), Some(None)))
                .map(|fetch| fetch.ask.clone())
                .collect();
            let relayed: HashSet<u64> = client.relayed_fetches.iter().map(|f| f.upstream).collect();
            client
                .port
                .queues
                .outbox
                .borrow_mut()
                .retain(|m| !matches!(m, SyncMessage::Read { id, .. } if relayed.contains(id)));
            reask
        };
        // Re-read checkpoints: cache eviction since the original request
        // can invalidate a relayed request's previously chosen floor.
        for mut ask in reask {
            if let SyncMessage::Read {
                id,
                query,
                binding,
                include_deleted,
                view,
                since,
                span: ReadSpan::Once { at },
                ..
            } = &mut ask
            {
                *since = inner
                    .register_once_read(*id, query, binding, *include_deleted, view, *at)
                    .await;
            }
            inner
                .client_mut()
                .expect("client")
                .port
                .queues
                .outbox
                .borrow_mut()
                .push(ask);
        }
        let (connection, refused) = {
            let client = &mut *inner.client_mut().expect("client");
            // Sent-but-unsettled commits go first, in their original order.
            let mut resend = client.sent.in_order();
            resend.append(&mut client.port.queues.unsent.borrow_mut());
            client.port.queues.unsent.replace(resend);
            // A new session answers nothing the old one was asked.
            for slot in client.advice.values_mut() {
                slot.get_or_insert(PermissionAdvice::Unknown);
            }
            let asked = client.port.queues.requested.take();
            client.port.queues.wanted.borrow_mut().extend(asked);
            client.unadmitted = false;
            client.catalogued = false;
            client.context = None;
            let connection = client.connection;
            (connection, client.stranded)
        };
        if refused {
            inner.refuse_upstream(stranded());
        }
        Upstream {
            connection,
            port: Rc::downgrade(&port),
        }
    }

    /// How the settled view of a remote query is read as of `through`, as
    /// its answer's listing judges it (see [`Self::evict_unanswered`]):
    /// `None` for a read no listing judges.
    async fn listed_view(
        &self,
        query: &Query,
        binding: &BTreeMap<String, Value>,
        include_deleted: bool,
        view: &ReadViewSourceSpec,
        through: u64,
        admitted: bool,
    ) -> Result<Option<(PreparedQuery, ReadSpec)>, Error> {
        // A history read lists versions and a flat join tuples, not the
        // rows a replica caches.
        if history_source_table(&query.table).is_some() || query.flat_join.is_some() {
            return Ok(None);
        }
        // Only which rows the view holds matters: ids, not values (whose
        // large chunks may not be here yet), nor included rows. `admitted`:
        // the rows the read itself admits, by its required includes and
        // relations too.
        let mut query = remote_query(query).into_owned();
        query.select = Some(Vec::new());
        if admitted {
            query.includes.retain(|include| include.require);
            query.array_subqueries = required_arrays(&query.array_subqueries);
        } else {
            query.includes.clear();
            query.array_subqueries.clear();
        }
        let prepared = PreparedQuery {
            query,
            binding: binding.clone(),
            shape: Shape([0; 16]),
            binding_id: Binding([0; 16]),
            request_claims: None,
            schema: self.view.clone(),
            planned: None,
        };
        // The answer lists the result as of `through`: rows that arrived
        // after it (later in the same batch) are not its to judge.
        let opts = ReadOpts {
            read_view: crate::protocol::ReadViewSpec {
                source: view.clone(),
                include_deleted,
            },
            ..ReadOpts::default()
        };
        let mut read = ReadSpec::of(&opts, self.inner.without_overlay()).await?;
        read.position = Position::Current;
        // A frozen view is this store's own state, not the server's to judge.
        if read.frozen() {
            return Ok(None);
        }
        read.settled_only = true;
        read.cut = Some(crate::compile::Cut::at(Pos::at(through)));
        Ok(Some((prepared, read)))
    }

    /// Evict the cached rows of a remote query's settled view that its
    /// answer, listing `listed`, left out: the server's result no longer
    /// holds them for this reader. The answer judges only the rows its read
    /// view holds: a branch view's answer, the rows on its head branch. A
    /// row a pending write touches waits for the server's own word on it.
    /// Each pass reads the view again, so rows that move up into a window
    /// are checked too.
    ///
    /// `ask_only`, for a one-shot read that admits its rows by other rows
    /// ([`admits_by_other_rows`]): the answer cannot say a row it leaves out
    /// left, only that the read no longer admits it, so each row the read
    /// admits here and the answer leaves out is asked for whole instead of
    /// evicted. The server ships it as it is, or its eviction. Returns the
    /// rows asked for.
    #[allow(clippy::too_many_arguments)]
    async fn evict_unanswered(
        &self,
        query: Query,
        binding: BTreeMap<String, Value>,
        include_deleted: bool,
        view: &ReadViewSourceSpec,
        listed: &[[u8; 16]],
        through: u64,
        ask_only: bool,
    ) -> Result<Vec<WholeRow>, Error> {
        let active_schema = self.operation_schema();
        let Some((prepared, read)) = self
            .listed_view(&query, &binding, include_deleted, view, through, ask_only)
            .await?
        else {
            return Ok(Vec::new());
        };
        let listed: HashSet<[u8; 16]> = listed.iter().copied().collect();
        let (table, head, base) = {
            let schema = active_schema.clone();
            let table = schema.table(&prepared.query.table)?;
            let (head, base) = match &read.view {
                Some(view) if !table.branch_by.is_empty() => (
                    Some(table.selector_key(&view.head)?),
                    view.base
                        .as_ref()
                        .map(|base| table.selector_key(base))
                        .transpose()?,
                ),
                _ => (None, None),
            };
            (table.stored.clone(), head, base)
        };
        let mut previous = Vec::new();
        loop {
            let inner = self.inner.without_overlay();
            // Ordering by a value whose chunks are not here yet: the rows
            // are reconciled by a later answer.
            let rows = match inner.run(&prepared, None, &read).await {
                Err(error) if crate::large::is_missing(&error) => return Ok(Vec::new()),
                rows => rows?,
            };
            let mut stale: Vec<RowUuid> = rows
                .into_iter()
                .filter(|row| row.union_arm.is_none() && !listed.contains(row.id.0.as_bytes()))
                .map(|row| row.id)
                .collect();
            // A row a live read holds stays: the server keeps it current
            // for that read and would not ship it again.
            if let Some(client) = inner.client() {
                stale.retain(|row| !client.holds_row(&table, row.0.as_bytes()));
            }
            if stale.is_empty() || stale == previous {
                return Ok(Vec::new());
            }
            let mut evict = Vec::new();
            let mut ask = Vec::new();
            let mut asked = Vec::new();
            for &row in &stale {
                let id = row.0.as_bytes().to_vec();
                for image in inner.images_where(&table, false, "id = ?1", &[&id]).await? {
                    let overlaid = inner.client().is_some_and(|client| {
                        client
                            .baselines
                            .contains_key(&(table.clone(), row, image.key.clone()))
                    });
                    if !image.at.accepted() || image.at.seq > through || overlaid {
                        continue;
                    }
                    if ask_only {
                        asked.push((table.clone(), *row.0.as_bytes(), image.key));
                    } else if head.as_ref().is_none_or(|head| *head == image.key) {
                        evict.push((row, image.key));
                    } else if let (Some(head), Some(base)) = (&head, &base)
                        && *base == image.key
                    {
                        // An inherited row the answer leaves out: the head
                        // masks it (a tombstone, or a version the read
                        // leaves out) or the base row changed. The base row
                        // may be another read's, so it is not evicted: the
                        // upstream sends the head's and the base's row as
                        // they are, or their evictions.
                        ask.push((table.clone(), *row.0.as_bytes(), head.clone()));
                        ask.push((table.clone(), *row.0.as_bytes(), image.key));
                    }
                }
            }
            let inner = self.inner.without_overlay();
            if !evict.is_empty() {
                let rows: Vec<[u8; 16]> = evict.iter().map(|(row, _)| *row.0.as_bytes()).collect();
                inner.forget_watermarks_holding(&table, &rows).await?;
            }
            for (row, key) in evict {
                inner.evict(&table, row, &key).await?;
            }
            for named in ask {
                inner.ask_whole(named, 0).await?;
            }
            if ask_only {
                // Nothing left the view, so a second pass would judge the
                // same rows.
                inner.ask_whole_all(&asked).await?;
                return Ok(asked);
            }
            previous = stale;
        }
    }

    /// Why this store dropped `upstream` on its own, if it did: a catalogue
    /// it cannot mirror (an [`ErrorCode::AuthorityChanged`] upstream
    /// among them) or a stranded store (see [`stranded`]). Nothing syncs over
    /// that link any more, so its host stops it rather than keep the
    /// socket open or retry it; only a new [`Db::connect_upstream`] (an
    /// explicit reconnect) tries again. `None` while the link stands, and
    /// for any earlier link.
    pub fn upstream_refusal(&self, upstream: &Upstream) -> Option<Error> {
        let port = self.inner.upstream.borrow();
        let port = port
            .as_ref()
            .filter(|port| upstream.port.ptr_eq(&Rc::downgrade(port)))?;
        port.refusal.borrow().clone()
    }

    /// Drop the upstream: reads stop waiting, writes queue.
    pub fn detach_connection(&self, upstream: &Upstream) -> bool {
        let detached = self
            .inner
            .upstream
            .borrow()
            .as_ref()
            .filter(|port| upstream.port.ptr_eq(&Rc::downgrade(port)))
            .and_then(|port| port.transport.take());
        if detached.is_none() {
            return false;
        }
        self.inner
            .session_control(SessionControl::Detach(upstream.connection));
        true
    }

    /// Become a replica: its versions from here on are pending at their
    /// commits' HLCs (ordered after every server version), and commits are owed to an
    /// upstream (uploaded once one connects). A store that will connect
    /// later becomes one before it writes: what it committed before sits at
    /// the authority's positions, which its upstream numbers its own versions
    /// by, and was never recorded for upload, so such a store keeps it and
    /// refuses every upstream (see [`stranded`]).
    pub async fn become_replica(&self) {
        let _operation = self.write_operation().await;
        self.become_replica_under_lease().await;
    }

    async fn become_replica_under_lease(&self) {
        let inner = self.inner.without_overlay();
        if inner.client().is_some() {
            return;
        }
        let stranded =
            !inner.authority.get() && inner.holds_rows().await.expect("read the store's tables");
        inner
            .me
            .set(inner.own_code().await.expect("intern this replica's node"));
        let node = *inner.identity.node.as_bytes();
        let mut client = Client::new(node);
        client.stranded = stranded;
        self.inner.pending.replace(Some(client.pending.clone()));
        inner.client.replace(Some(client));
        if stranded {
            inner
                .persist_meta("stranded", 1)
                .await
                .expect("persist stranded flag");
        }
        inner
            .persist_meta("client", 1)
            .await
            .expect("persist replica flag");
    }

    /// Report ready work or its deadline to the host without reentering the database.
    pub(crate) fn set_wake_hook(&self, hook: Box<dyn Fn(Option<Instant>)>) {
        *self.inner.wakes.hook.borrow_mut() = Some(hook);
        self.inner.wakes.host_ticked();
    }

    pub(crate) fn wake_at(&self, at: Instant) {
        self.inner.wakes.wake_at(at);
    }

    pub async fn set_remote_link_hint(&self, hint: RemoteLinkHint) {
        let _operation = self.write_operation().await;
        self.become_replica_under_lease().await;
        let inner = self.inner.without_overlay();
        let client = inner.client().expect("client");
        let link = client.hint.get();
        client.hint.set(Link {
            hint,
            since: Instant::now(),
            reported: true,
            ..link
        });
    }

    pub(crate) fn is_client(&self) -> bool {
        self.inner.pending.borrow().is_some()
    }

    /// Record a local commit's upload (client only). It reads and writes the store, so
    /// it runs inside the commit's SQLite transaction: an error leaves the
    /// replica's sync state as it was, and the caller rolls the commit back.
    /// `ops` retain their source view with names already resolved. Encoding adds
    /// the writer's defaults, so no schema version travels with the commit.
    pub(super) async fn record_upload(
        &self,
        ops: &[PreparedWrite],
        seq: u64,
        kind: Kind,
        relayed: Option<Relayed>,
    ) -> Result<(), Error> {
        let ops = {
            let inner = self.inner.without_overlay();
            if inner.client().is_none() {
                return Ok(());
            }
            let mut encoded = Vec::with_capacity(ops.len());
            for op in ops {
                encoded.push(inner.upload_op(op).await?);
            }
            encoded
        };
        self.record_stored_upload(ops, seq, kind, relayed, None, None)
            .await
    }

    /// [`Db::record_upload`] of ops already named by stored names.
    /// `claims`: the claims its session writes were staged with, when they
    /// were staged before now (a transaction); otherwise its author's
    /// registered claims are read now.
    pub(crate) async fn record_stored_upload(
        &self,
        ops: Vec<StagedOp>,
        seq: u64,
        kind: Kind,
        relayed: Option<Relayed>,
        claims: Option<BTreeMap<String, Value>>,
        retention: Option<&BTreeSet<String>>,
    ) -> Result<(), Error> {
        let inner = self.inner.without_overlay();
        if inner.client().is_none() {
            return Ok(());
        }
        // A read-only serializable commit still goes up: the authority
        // validates its reads.
        if (ops.is_empty() && !kind.validates_reads()) || seq != inner.seq.get() {
            return Ok(());
        }
        // The writer the authority stamps: an explicit identity, or the
        // system at this node (the authority stamps its own writes as its
        // node, so a trusted link names its own).
        let session = ops.iter().any(StagedOp::is_session);
        let author = ops.iter().find_map(StagedOp::author).or_else(|| {
            (inner.identity.author == AuthorSubject::SYSTEM).then(|| inner.stamp_author())
        });
        // A session's writes carry its claims, for the authority's check.
        let acting = match author {
            None => Acting::Own,
            Some(author) if session => Acting::Session {
                author: author.canonical().to_owned(),
                claims: claims.unwrap_or_else(|| {
                    inner
                        .claims
                        .borrow()
                        .get(&author)
                        .cloned()
                        .unwrap_or_default()
                }),
            },
            Some(author) => Acting::Attributed {
                author: author.canonical().to_owned(),
            },
        };
        let rows = inner.written_rows(&ops, seq).await?;
        let mut baselines = Vec::new();
        // What this replica built each row it wrote on (SPEC 4 §4.6): its
        // newest pending commit to the row, else the settled image under
        // its pending writes.
        let mut bases = Vec::new();
        // The settled image of each written row, which its chunked values
        // go as deltas over (SPEC 19.8).
        let mut settled_images = HashMap::new();
        // The written rows this replica held a version of (settled, or an
        // own pending commit's): the commit did not create those.
        let mut over = HashSet::new();
        let by_row = inner.row_ops(&ops);
        for (table, row, key) in &rows {
            let row_key = (table.clone(), *row, key.clone());
            let baseline = inner
                .client()
                .expect("client")
                .baselines
                .get(&row_key)
                .cloned();
            let image = match baseline {
                Some(image) => image,
                None => {
                    let image = inner.upstream_baseline(table, *row, key).await?;
                    baselines.push((row_key.clone(), image.clone()));
                    image
                }
            };
            // Deltas and access proofs name their image by an authority
            // seq: over a relay's unsettled version (on a tab) values go
            // whole.
            if let Some(image) = image
                .as_ref()
                .filter(|image| !image.deleted && image.at.accepted())
            {
                settled_images.insert(row_key.clone(), image.clone());
            }
            // This replica sends the commit: its predecessor goes by how
            // far back it is.
            // A relay's unsettled version (on a tab) is its writer's commit.
            let newest = inner
                .client()
                .expect("client")
                .pending
                .borrow()
                .newest(&row_key);
            let on = match newest {
                Some(tx) => Some(BuiltOn::Own { back: seq - tx }),
                None => image.as_ref().and_then(|image| match image.written {
                    _ if image.at.accepted() => Some(BuiltOn::Seq(image.at.seq)),
                    Some((_, node, tx)) => Some(BuiltOn::Commit { node, tx }),
                    None => None,
                }),
            };
            if on.is_some() {
                over.insert(row_key.clone());
            }
            if relayed.is_none()
                && let Some(on) = on
                && let Some(&op) = by_row
                    .get(&(table.clone(), *row))
                    .and_then(|ops| ops.first())
            {
                bases.push((
                    op,
                    WireBase {
                        key: key.clone(),
                        on,
                    },
                ));
            }
        }
        // A branch-view write over a live base whose head row this replica
        // held no version of copied the base's row: it was built on that
        // version, which the authority merges its text over when the head
        // has a version by then, or the base moved (SPEC 11 §11.4). A
        // delete names it too: a serializable one is checked against it
        // (INV-TX-20).
        if relayed.is_none() {
            for (index, op) in ops.iter().enumerate() {
                let (name, row, target) = match op {
                    StagedOp::Update(name, row, _, opts) => (name, row, &opts.target),
                    StagedOp::Upsert(name, row, _, _, opts) => (name, row, &opts.target),
                    StagedOp::Delete(name, row, opts) => (name, row, &opts.target),
                    _ => continue,
                };
                let WriteTarget::BranchView {
                    head,
                    base: Some(BranchViewBase::Current(base)),
                } = target
                else {
                    continue;
                };
                if by_row
                    .get(&(name.clone(), *row))
                    .and_then(|ops| ops.first())
                    != Some(&index)
                {
                    continue;
                }
                // Stored-name ops key their selectors as the write layout
                // does (`Store::write_layout`), by the source's branch columns.
                let owner = inner.owner();
                let Some(source) = owner.by_stored(name) else {
                    continue;
                };
                let mut table = source.physical();
                if table.branch_key_names.is_empty() {
                    table.branch_key_names = source.branch_by.clone();
                }
                let (head_key, base_key) = (table.selector_key(head)?, table.selector_key(base)?);
                if head_key == base_key
                    || bases.iter().any(|(at, base): &(usize, WireBase)| {
                        *at == index && (base.key == head_key || base.key == base_key)
                    })
                {
                    continue;
                }
                let base_row = (table.stored.clone(), *row, base_key.clone());
                let newest = inner
                    .client()
                    .expect("client")
                    .pending
                    .borrow()
                    .newest(&base_row);
                let on = match newest {
                    Some(tx) => Some(BuiltOn::Own { back: seq - tx }),
                    None => {
                        let held = inner
                            .client()
                            .expect("client")
                            .baselines
                            .get(&base_row)
                            .cloned();
                        let image = match held {
                            Some(image) => image,
                            None => {
                                inner
                                    .upstream_baseline(&base_row.0, *row, &base_key)
                                    .await?
                            }
                        };
                        image.and_then(|image| match image.written {
                            _ if image.at.accepted() => Some(BuiltOn::Seq(image.at.seq)),
                            Some((_, node, tx)) => Some(BuiltOn::Commit { node, tx }),
                            None => None,
                        })
                    }
                };
                if let Some(on) = on {
                    bases.push((index, WireBase { key: base_key, on }));
                }
            }
        }
        // A relayed commit is a session's, not this store's: its refusal is
        // that session's to report.
        // Nor is a resolution the app's (`resolution_commit`).
        let unreported = (relayed.is_none() && !resolution_commit(&ops)).then(|| writer(&ops));
        // A session's commit goes up under its own id, at its own clock;
        // this store's at the stamp its writes took.
        let (bases, id, clock) = match relayed {
            Some(relayed) => (
                relayed.bases,
                tx_id(relayed.origin.0, relayed.origin.1),
                relayed.clock,
            ),
            // A commit made as another writer's (a thin client's write,
            // see `Db::write_as_origin`) goes up under that writer's id.
            None => {
                let own = inner.client().expect("client").node;
                let (node, tx) = inner
                    .own_order
                    .borrow()
                    .get(&seq)
                    .map_or((own, seq), |&(_, node, tx)| (node, tx));
                (bases, tx_id(node, tx), inner.commit_hlc(seq))
            }
        };
        let mut wire: Result<Vec<WireOp>, Error> = ops.iter().map(to_wire).collect();
        if let Ok(wire) = &mut wire {
            for (op, base) in bases {
                // A relay's bases come from `relay_bases`, which refused any
                // naming no op of the commit.
                let op = wire.get_mut(op).ok_or_else(|| {
                    Error::new(
                        ErrorCode::Protocol,
                        "a relayed base names no op of its commit",
                    )
                })?;
                op.bases.push(base);
            }
            inner.commit_deltas(wire, &rows, &settled_images).await?;
        }
        // Each written row as this replica now holds it: the authority
        // does not echo a row it infers is exactly this, and names it
        // `as_written` instead.
        let expected = inner.expected_rows(seq, &ops, &rows, &over).await?;
        let serializable = matches!(kind, Kind::Serializable { .. });
        match wire {
            Ok(wire) => {
                let kind = match kind {
                    Kind::Mergeable => WireKind::Mergeable,
                    Kind::Serializable {
                        snapshot,
                        reads,
                        own,
                    } => WireKind::Serializable {
                        snapshot,
                        reads,
                        own,
                    },
                };
                let commit = SyncMessage::Commit {
                    id,
                    clock,
                    kind,
                    ops: wire,
                    acting,
                };
                // Persist before exposing this upload in the in-memory queues.
                // The enclosing transaction still owns the commit boundary.
                inner.persist_pending(seq, &commit, &rows).await?;
                {
                    let client = &mut *inner.client_mut().expect("client");
                    client.baselines.extend(baselines);
                    if let Some(estimate) = large_estimate(&commit) {
                        client.uploads.insert(
                            seq,
                            UploadState {
                                estimate,
                                ..UploadState::default()
                            },
                        );
                        client.uploads_changed.insert(seq);
                    }
                    client.port.queues.unsent.borrow_mut().push(commit.clone());
                    client.pending.borrow_mut().push(Pending {
                        tx: seq,
                        clock,
                        id,
                        serializable,
                        ops,
                        rows: rows.clone(),
                        expected: Some(expected),
                    });
                    // A commit that orders before one already pending on a row
                }
                // it wrote (a session's, written earlier and delivered
                // later) goes under it: the pending commits replay in
                // order.
                let order = (clock, *id.node.as_bytes(), id.time.0);
                let reorder = inner
                    .client()
                    .expect("client")
                    .pending
                    .borrow()
                    .later_on(&rows, seq, order);
                if reorder {
                    self.rebase(Some(rows.into_iter().collect()), retention)
                        .await?;
                }
            }
            Err(error) => {
                {
                    let client = &mut *inner.client_mut().expect("client");
                    client.baselines.extend(baselines);
                    if let Some(writer) = unreported {
                        client.unreported_rejections.insert(seq, writer);
                    }
                    client.fates.insert(seq, Err(error));
                    client.pending.borrow_mut().push(Pending {
                        tx: seq,
                        clock,
                        id,
                        serializable,
                        ops: Vec::new(),
                        rows,
                        expected: None,
                    });
                }
                let _ = self.settle_locally(seq, retention).await;
            }
        }
        Ok(())
    }

    /// A transaction that cannot upload is rejected at once.
    async fn settle_locally(
        &self,
        tx: u64,
        retention: Option<&BTreeSet<String>>,
    ) -> Result<(), Error> {
        let inner = self.inner.without_overlay();
        let mut rows = HashSet::new();
        if let Some(client) = inner.client_mut() {
            rows.extend(
                client
                    .pending
                    .borrow()
                    .get(tx)
                    .into_iter()
                    .flat_map(|p| p.rows.clone()),
            );
            client.pending.borrow_mut().remove(tx);
        }
        self.rebase(Some(rows), retention).await
    }

    /// Remote reads ship the query's rows plus its supporting rows (single
    /// hop includes, array subqueries, junction traversals, gathers), and
    /// an aggregate's input rows or a gather's whole closure
    /// ([`remote_query`]); the client evaluates locally. Other shapes that
    /// read further tables (uncorrelated traversals or ones through a
    /// referenced row, gathers seeded by a claim, multi-hop includes) would
    /// see a partial replica, so they are refused explicitly.
    pub(crate) fn remote_shape(&self, query: &Query) -> Result<(), Error> {
        let schema = self.operation_schema();
        if let Some(plan) = crate::db::union_plan(query, &schema)? {
            return plan
                .arms
                .iter()
                .try_for_each(|(_, arm)| self.remote_shape(arm));
        }
        let query = &*remote_query(query);
        let other_tables = !query.joins.iter().all(join_followable)
            || !query.reachable.iter().all(|via| gather_shaped(query, via))
            || !query.inherits.is_empty()
            || query
                .includes
                .iter()
                .any(|include| include.path.contains('.'));
        if other_tables {
            return Err(crate::values::unsupported(format!(
                "a synced read of `{}` that reads further tables (uncorrelated joins, joins through a referenced row, claim-seeded gathers or multi-hop includes)",
                query.table
            )));
        }
        Ok(())
    }

    /// Attach a remote query (refcounted per query and binding): its key,
    /// and what its subscribers see of it.
    pub(crate) async fn attach_remote(
        &self,
        prepared: &PreparedQuery,
        include_deleted: bool,
        view: &ReadViewSourceSpec,
        reach: RemoteReach,
    ) -> Option<(String, Rc<ReadSignal>)> {
        let inner = self.inner.without_overlay();
        inner.client()?;
        let (query, include_deleted, view) = upstream_read(&prepared.query, include_deleted, view);
        let attached = inner
            .attach_upstream_read(
                query.into_owned(),
                &prepared.binding,
                include_deleted,
                view,
                reach,
            )
            .await;
        Some(attached)
    }

    pub(crate) fn detach_remote(
        &self,
        query: &Query,
        binding: &BTreeMap<String, Value>,
        include_deleted: bool,
        view: &ReadViewSourceSpec,
        reach: RemoteReach,
    ) {
        self.inner
            .without_overlay()
            .release_remote(query, binding, include_deleted, view, reach);
    }

    pub(crate) fn link_hint(&self) -> Option<Rc<StdCell<Link>>> {
        self.inner.client().map(|c| c.hint.clone())
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Attach one upstream live read (refcounted by its key): its key, and
    /// what its subscribers see of it (see [`ReadSignal`]).
    async fn attach_upstream_read(
        &self,
        query: Query,
        binding: &BTreeMap<String, Value>,
        include_deleted: bool,
        view: ReadViewSourceSpec,
        reach: RemoteReach,
    ) -> (String, Rc<ReadSignal>) {
        let key = remote_key(&query, binding, include_deleted, &view, reach);
        let (id, live, signal) = {
            let client = &mut *self.client_mut().expect("client");
            if let Some(id) = client.live_reads.get(&key) {
                let remote = client
                    .reads
                    .get_mut(id)
                    .and_then(ActiveRead::live_mut)
                    .expect("live read");
                remote.refs += 1;
                return (key, remote.signal.clone());
            }
            let id = client.next_id;
            client.next_id += 1;
            // A store that refuses every upstream (stranded), or whose last
            // link sent a catalogue it could not mirror, fails the read at
            // once: the next connection to answer it lifts that.
            let mut link = LinkRead::new(client.port.connected().then_some(client.connection));
            if let Some(error) = client
                .stranded
                .then(stranded)
                .or_else(|| client.uncatalogued.clone())
            {
                link.refuse_link(error);
            }
            let live = LiveRead {
                refs: 1,
                reach,
                link,
                confirmed: None,
                signal: Rc::new(ReadSignal::default()),
                visible: None,
                holds: HashMap::new(),
                released: HashMap::new(),
                settled_here: false,
            };
            live.publish();
            let signal = live.signal.clone();
            (id, live, signal)
        };
        let read = self
            .active_read(
                query,
                binding.clone(),
                include_deleted,
                view,
                ReadLifetime::Live(Box::new(live)),
            )
            .await;
        let client = &mut *self.client_mut().expect("client");
        client
            .port
            .queues
            .outbox
            .borrow_mut()
            .push(SyncMessage::Read {
                id,
                query: Box::new(read.query.clone()),
                binding: read.binding.clone(),
                include_deleted,
                tier: reach.tier,
                wait: reach.wait,
                view: Box::new(read.view.clone()),
                since: read.since(),
                span: ReadSpan::Live,
            });
        client.reads.insert(id, read);
        client.live_reads.insert(key.clone(), id);
        (key, signal)
    }

    /// Drop one reference to an upstream read by its key; the last one
    /// unsubscribes.
    fn release_upstream_read(&self, key: &str) {
        let Some(mut client) = self.client_mut() else {
            return;
        };
        let Some(&id) = client.live_reads.get(key) else {
            return;
        };
        let live = client
            .reads
            .get_mut(&id)
            .and_then(ActiveRead::live_mut)
            .expect("live read");
        live.refs -= 1;
        if live.refs == 0 {
            client.live_reads.remove(key);
            let closed = client.reads.remove(&id);
            client
                .port
                .queues
                .outbox
                .borrow_mut()
                .push(SyncMessage::Unsubscribe { id });
            let untold: Vec<u64> = client
                .reads
                .iter()
                .filter(|(_, read)| read.live().is_some_and(|live| !live.told()))
                .map(|(id, _)| *id)
                .collect();
            if let Some(live) = closed.as_ref().and_then(ActiveRead::live)
                && !untold.is_empty()
                && !live.holds.is_empty()
            {
                client.closed_holds.push((live.holds.clone(), untold));
            }
            client.prune_closed_holds();
            if client.port.connected() {
                drop(client);
                self.wakes.wake_now();
            }
        }
    }

    /// Drop one reference to an upstream subscription; the last one
    /// unsubscribes.
    pub(crate) fn release_remote(
        &self,
        query: &Query,
        binding: &BTreeMap<String, Value>,
        include_deleted: bool,
        view: &ReadViewSourceSpec,
        reach: RemoteReach,
    ) {
        let (query, include_deleted, view) = upstream_read(query, include_deleted, view);
        let key = remote_key(&query, binding, include_deleted, &view, reach);
        self.release_upstream_read(&key);
    }
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Ask the server for one read and wait for its answer, unless the
    /// link cannot answer or `deadline` passes. Returns the server seq the
    /// answer is complete through and the rows it listed, if it answered,
    /// or why it refused.
    /// `strict` (a Remote read): the read waits for an answer while the
    /// link is down or there is no server, asking again on each new
    /// connection, since an answer the last one owed is lost with it.
    /// `coverage`: the read must be covered by the server. It fails once
    /// the check says the caller's budget is spent (`NotObserved`), or as
    /// soon as the server says it has not admitted this client's schema
    /// version.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn fetch(
        &self,
        prepared: &PreparedQuery,
        at: Option<Pos>,
        include_deleted: bool,
        reach: RemoteReach,
        deadline: Option<Instant>,
        coverage: Option<&dyn Fn() -> bool>,
        strict: bool,
        view: &ReadViewSourceSpec,
    ) -> Result<Option<(Pos, Vec<[u8; 16]>)>, Error> {
        let tier = reach.tier;
        let lease = self.write_operation().await;
        // Held on a live link: leaving it (even for a new attempt) releases
        // the read, as it releases a gated opening.
        let live = self.inner.without_overlay().client().is_some_and(|client| {
            let link = client.hint.get();
            link.hint == RemoteLinkHint::Live && may_wait(link)
        });
        // A non-durable foreground's relay answers a local read from its
        // store whatever its own path to the server: the read waits for it
        // while connected to it.
        let answerable = |inner: &Store<Driver>| {
            let client = inner.client().expect("client");
            let link = client.hint.get();
            if inner.non_durable.get() && tier != ReadTier::Remote {
                return client.port.connected();
            }
            may_wait(link) && !(live && link.hint != RemoteLinkHint::Live)
        };
        {
            let inner = self.inner.without_overlay();
            if tier == ReadTier::Remote {
                inner.check_not_stranded()?;
            }
            if inner.client().is_none() || !strict && !answerable(inner) {
                return Ok(None);
            }
        }
        drop(lease);
        let at = match at {
            Some(at) if !at.accepted() => {
                return Err(unsupported("a remote read as of an unsettled position"));
            }
            at => at.map(|at| at.seq),
        };
        let message = |id: u64, since: Option<Since>| SyncMessage::Read {
            id,
            query: Box::new(remote_query(&prepared.query).into_owned()),
            binding: prepared.binding.clone(),
            include_deleted,
            tier,
            wait: reach.wait,
            view: Box::new(view.clone()),
            since,
            span: ReadSpan::Once { at },
        };
        // The request in flight, and the connection it went out on.
        let mut request = PendingFetch {
            db: self,
            asked: None,
        };
        let answer = loop {
            let step = self
                .poll_operation(|| {
                    let inner = self.inner.without_overlay();
                    let answerable = answerable(inner);
                    let mut client = inner.client_mut().expect("client");
                    if let Some((id, _)) = request.asked
                        && let Some(Some(_)) = client.answers.get(&id)
                    {
                        let answer = client.answers.remove(&id).flatten().expect("answered");
                        return Poll::Ready(answer.map(|a| std::ops::ControlFlow::Break(Some(a))));
                    }
                    // A non-strict read falls back to local data if its request
                    // belonged to a replaced link, even if it missed the disconnect.
                    if !strict
                        && request
                            .asked
                            .is_some_and(|(_, connection)| connection < client.connection)
                    {
                        return Poll::Ready(Ok(std::ops::ControlFlow::Break(None)));
                    }
                    let ask = if strict {
                        client.port.connected()
                            && request
                                .asked
                                .is_none_or(|(_, connection)| connection != client.connection)
                    } else {
                        request.asked.is_none()
                    };
                    if ask {
                        if let Some((id, _)) = request.asked {
                            client.forget_once(id);
                        }
                        let id = client.next_id;
                        client.next_id += 1;
                        client.answers.insert(id, None);
                        // Asked while detached, it goes out on the next connection.
                        let connection = client.connection + u64::from(!client.port.connected());
                        return Poll::Ready(Ok(std::ops::ControlFlow::Continue((id, connection))));
                    }
                    if (!strict && !answerable) || deadline.is_some_and(|d| Instant::now() >= d) {
                        return Poll::Ready(Ok(std::ops::ControlFlow::Break(None)));
                    }
                    if let Some(deadline) = deadline {
                        inner.wakes.wake_at(deadline);
                    }
                    if !strict {
                        inner.wakes.note_link(client.hint.get());
                    }
                    // A link this store refused answers nothing until a new one
                    // does: a Remote read fails with why (SPEC 8 §8.10).
                    if strict && let Some(error) = client.refused_link() {
                        return Poll::Ready(Err(error.clone()));
                    }
                    if let Some(expired) = coverage {
                        if client.unadmitted {
                            return Poll::Ready(Err(Error::new(
                                ErrorCode::Schema,
                                "schema version is awaiting published catalogue admission; \
                         deploy it to the server",
                            )));
                        }
                        drop(client);
                        // The check may look at this store (its progress).
                        if expired() {
                            return Poll::Ready(Err(Error::new(
                                ErrorCode::NotObserved,
                                "Timed out waiting for query coverage",
                            )));
                        }
                    }
                    Poll::Pending
                })
                .await?;
            match step {
                std::ops::ControlFlow::Break(answer) => break answer,
                std::ops::ControlFlow::Continue((id, connection)) => {
                    let _lease = self.write_operation().await;
                    request.asked = Some((id, connection));
                    let inner = self.inner.without_overlay();
                    let query = remote_query(&prepared.query).into_owned();
                    let since = inner
                        .register_once_read(
                            id,
                            &query,
                            &prepared.binding,
                            include_deleted,
                            view,
                            at,
                        )
                        .await;
                    inner
                        .client_mut()
                        .expect("client")
                        .port
                        .queues
                        .outbox
                        .borrow_mut()
                        .push(message(id, since));
                }
            }
        };
        // A read that admits its rows by other rows reports once the rows
        // its answer left out, asked for whole, arrived (or their
        // evictions did): until then the replica may hold them as it last
        // had them (INV-SYNC-48). A read that could fall back to local data
        // stops waiting as it would for its answer.
        if answer.is_some()
            && let Some((id, connection)) = request.asked
        {
            let waited = self
                .poll_operation(|| {
                    let inner = self.inner.without_overlay();
                    let client = inner.client().expect("client");
                    if !client.owes(id) {
                        return Poll::Ready(Ok(()));
                    }
                    // As for its answer: a link this store refused answers
                    // nothing, and a Remote read fails with why.
                    if strict && let Some(error) = client.refused_link() {
                        return Poll::Ready(Err(error.clone()));
                    }
                    let replaced = client.connection > connection;
                    drop(client);
                    if (!strict && (replaced || !answerable(inner)))
                        || deadline.is_some_and(|d| Instant::now() >= d)
                    {
                        return Poll::Ready(Ok(()));
                    }
                    Poll::Pending
                })
                .await;
            if let Some(mut client) = self.inner.without_overlay().client_mut() {
                client.owed.remove(&id);
            }
            waited?;
        }
        // An answer lists its result's rows (as of `at`, for a pinned
        // read): cached rows the replica's settled view of it holds and the
        // answer lacks lost their listing (INV-SYNC-14), though no
        // subscription saw them leave.
        Ok(answer)
    }

    /// Observe only between SQL operations. A wait for a remote answer releases
    /// the lease so a tick can receive the message that completes the wait.
    async fn poll_operation<T>(&self, mut observe: impl FnMut() -> Poll<T>) -> T {
        let mut acquire = std::pin::pin!(self.write_operation());
        poll_fn(|cx| {
            let _lease = std::task::ready!(acquire.as_mut().poll(cx));
            let result = observe();
            // Observation callbacks may have dropped another pending read.
            self.inner.drain_released_reads();
            if result.is_pending() {
                acquire.set(self.write_operation());
            }
            result
        })
        .await
    }

    /// Freeze everything this database has committed, its own unsettled
    /// writes included, as a persistable reference for snapshot reads and
    /// frozen branch bases. A replica whose link can answer first lets its
    /// pending writes settle, so the reference is one authority cut any
    /// replica can read; writes still pending after that (offline) are
    /// named individually and stay readable here and at the authority.
    pub async fn capture_snapshot(&self) -> Result<SnapshotRef, Error> {
        let node = self.inner.identity.node;
        let captured: Vec<u64> = {
            let _lease = self.write_operation().await;
            if !self.is_client() {
                return Ok(SnapshotRef {
                    owner: node,
                    global_base: GlobalTime(self.inner.without_overlay().seq.get()),
                    local_base: TxTime(0),
                    dots: Vec::new(),
                });
            }
            let inner = self.inner.without_overlay();
            let client = inner.client().expect("client");
            client.pending.borrow().iter().map(|p| p.tx).collect()
        };
        self.poll_operation(|| {
            let inner = self.inner.without_overlay();
            let client = inner.client().expect("client");
            let settling = client.port.connected()
                && may_wait(client.hint.get())
                && client
                    .pending
                    .borrow()
                    .iter()
                    .any(|p| captured.contains(&p.tx));
            if settling {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        let _lease = self.write_operation().await;
        let inner = self.inner.without_overlay();
        let client = inner.client().expect("client");
        Ok(SnapshotRef {
            owner: node,
            global_base: GlobalTime(client.known),
            local_base: TxTime(0),
            // Own commits accepted past the known position are named too.
            dots: client
                .pending
                .borrow()
                .iter()
                .map(|p| p.tx)
                .filter(|tx| captured.contains(tx))
                .chain(client.own_accepted.iter().map(|&(_, tx)| tx))
                .map(|tx| TxId {
                    time: TxTime(tx),
                    node,
                })
                .collect(),
        })
    }

    /// Whether a commit reaching `tier` takes more than this store: `Global`
    /// takes the authority, and `Local` on a non-durable replica its relay.
    fn waits_upstream(&self, tier: DurabilityTier) -> bool {
        self.is_client()
            && match tier {
                DurabilityTier::None => false,
                DurabilityTier::Local => self.inner.non_durable.get(),
                DurabilityTier::Global => true,
            }
    }

    /// Wait for a local transaction's fate at `tier`. A rejection it reports
    /// is reported: a later [`Db::wait_for_sync`] doesn't report it again.
    pub async fn wait_for_transaction(&self, tx: u64, tier: DurabilityTier) -> Result<u64, Error> {
        let fate = self.observe_transaction(tx, tier).await;
        let _lease = self.write_operation().await;
        if fate.is_err()
            && let Some(mut client) = self.inner.without_overlay().client_mut()
        {
            client.unreported_rejections.remove(&tx);
        }
        fate
    }

    /// A rejection of this local transaction was reported (a caller of
    /// [`Db::observe_transaction`] heard it): a later [`Db::wait_for_sync`]
    /// doesn't report it again.
    /// Synchronous, so its caller decides it with nothing in between: the
    /// set is in memory, outside the store's write operations.
    pub fn mark_rejection_reported(&self, tx: u64) {
        if let Some(mut client) = self.inner.client_mut() {
            client.unreported_rejections.remove(&tx);
        }
    }

    /// Like [`Db::wait_for_transaction`], but a rejection it sees stays
    /// unreported: a later [`Db::wait_for_sync`] reports it. For
    /// waits that only watch a write (a host routing its mutation errors).
    pub async fn observe_transaction(&self, tx: u64, tier: DurabilityTier) -> Result<u64, Error> {
        self.poll_operation(|| {
            if !self.waits_upstream(tier) {
                return Poll::Ready(Ok(tx));
            }
            let inner = self.inner.without_overlay();
            let client = inner.client().expect("client");
            match client.fates.get(&tx) {
                // Ordered by a replica with no server: no authority makes
                // it `Global`.
                Some(Ok(()))
                    if tier == DurabilityTier::Global && client.local_fates.contains(&tx) =>
                {
                    Poll::Pending
                }
                Some(Ok(())) => Poll::Ready(Ok(tx)),
                Some(Err(error)) => Poll::Ready(Err(error.clone())),
                None if tier == DurabilityTier::Local && client.stored.contains(&tx) => {
                    Poll::Ready(Ok(tx))
                }
                // A stranded store uploads nothing (INV-SYNC-51).
                None if client.stranded && client.pending.borrow().contains(tx) => {
                    Poll::Ready(Err(stranded()))
                }
                // The upstream serves another authority history: nothing
                // this store holds uploads to it, so a wait for it fails
                // instead of hanging (INV-SYNC-54). A wait for `Local` was
                // answered above or still waits for the relay.
                None if tier == DurabilityTier::Global
                    && client.authority_changed().is_some()
                    && client.pending.borrow().contains(tx) =>
                {
                    Poll::Ready(Err(client.authority_changed().expect("guarded").clone()))
                }
                None if client.pending.borrow().contains(tx) => Poll::Pending,
                // Not pending and no fate: a local no-op or pre-connection commit.
                None => Poll::Ready(Ok(tx)),
            }
        })
        .await
    }

    /// Wait until every transaction pending upload when called (recovered
    /// ones included) reaches `tier`, failing with the first the server
    /// rejected. Writes made after the call are not waited for. Rejections
    /// that settled before the call are not this wait's (graceful shutdown
    /// waits so): see [`Db::wait_for_sync`].
    pub async fn wait_for_pending_writes(&self, tier: DurabilityTier) -> Result<(), Error> {
        let pending: Vec<u64> = {
            let _lease = self.write_operation().await;
            if !self.waits_upstream(tier) {
                return Ok(());
            }
            let inner = self.inner.without_overlay();
            let client = inner.client().expect("client");
            client
                .pending
                .borrow()
                .iter()
                .filter(|p| !resolution_commit(&p.ops))
                .map(|p| p.tx)
                .collect()
        };
        for tx in pending {
            self.wait_for_transaction(tx, tier).await?;
        }
        Ok(())
    }

    /// TS `waitForSync` for one writer: `None` is this store's own writes
    /// (and those attributed to someone), `Some(author)` a trusted session's
    /// writes as `author`. Waits until each of the writer's transactions
    /// pending upload when called reaches `tier`, then fails with the
    /// earliest rejection among them and the writer's commits rejected
    /// earlier that no wait has reported yet (jazz#5728). Each rejection is
    /// reported once: the earliest per call, the others by later calls.
    /// Another writer's rejections are never reported here. The writer is
    /// the author, not a session object: two sessions of the same user
    /// share their writes and rejections.
    pub async fn wait_for_sync(
        &self,
        tier: DurabilityTier,
        writer: Option<AuthorSubject>,
    ) -> Result<(), Error> {
        let pending: Vec<u64> = {
            let _lease = self.write_operation().await;
            if !self.waits_upstream(tier) {
                return Ok(());
            }
            let inner = self.inner.without_overlay();
            let client = inner.client().expect("client");
            client
                .pending
                .borrow()
                .iter()
                .filter(|p| !resolution_commit(&p.ops) && self::writer(&p.ops) == writer)
                .map(|p| p.tx)
                .collect()
        };
        // Every verdict first, then the earliest failure among them and the
        // writer's rejections still unreported.
        let mut failed: Option<(u64, Error)> = None;
        for tx in pending {
            if let Err(error) = self.observe_transaction(tx, tier).await
                && failed.as_ref().is_none_or(|(first, _)| tx < *first)
            {
                failed = Some((tx, error));
            }
        }
        let _lease = self.write_operation().await;
        let inner = self.inner.without_overlay();
        let client = &mut *inner.client_mut().expect("client");
        if let Some((&tx, _)) = client
            .unreported_rejections
            .iter()
            .find(|(_, of)| **of == writer)
            && failed.as_ref().is_none_or(|(first, _)| tx < *first)
            && let Some(Err(error)) = client.fates.get(&tx)
        {
            failed = Some((tx, error.clone()));
        }
        // Only the rejection reported is reported; later ones wait for the
        // next call.
        if let Some((tx, _)) = &failed {
            client.unreported_rejections.remove(tx);
        }
        match failed {
            Some((_, error)) => Err(error),
            None => Ok(()),
        }
    }

    /// How many composite policy-support watches (a correlated `EXISTS`
    /// followed on several columns at once) this server's sessions hold,
    /// and how many column sets a written row is matched against for them,
    /// over every table.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn composite_watches_for_test(&self) -> (usize, usize) {
        debug_assert_eq!(
            self.inner
                .composite_tables
                .0
                .borrow()
                .values()
                .sum::<usize>(),
            self.inner
                .sessions
                .borrow()
                .iter()
                .flat_map(|session| session.watch.composite_sets.values())
                .map(HashMap::len)
                .sum::<usize>(),
            "the server-wide count matches the sessions' sets"
        );
        let inner = &self.inner;
        let keys = inner
            .sessions
            .borrow()
            .iter()
            .map(|session| session.watch.composites.len())
            .sum();
        let sets = inner
            .sessions
            .borrow()
            .iter()
            .flat_map(|session| session.watch.composite_sets.values())
            .map(HashMap::len)
            .sum();
        (keys, sets)
    }

    /// How many times a tick gathered the sessions' composite support
    /// column sets for a written table: never for a table no session
    /// follows on several columns.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn composite_scans_for_test(&self) -> usize {
        self.inner.composite_scans.get()
    }

    /// How many base queries branch-view masks ran: what judging whether
    /// head rows mask base rows cost.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn mask_queries_for_test(&self) -> usize {
        self.inner.mask_queries.get()
    }

    /// How many head rows branch views' openings left to judge once their
    /// base rows' chunks arrive.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn opening_mask_deferrals_for_test(&self) -> usize {
        self.inner.opening_mask_deferrals.get()
    }

    /// The tables this store scanned for its newest commit seq since it
    /// opened, in order: those its `_jazz_meta` row did not cover yet
    /// (see `commit_seq`). Empty once every table is covered.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn seq_scans_for_test(&self) -> Vec<String> {
        self.inner.seq_scans.borrow().clone()
    }

    /// Make the next commit seq cover abort the process once it has
    /// written its triggers and row, before its transaction commits: a
    /// crash test's injection point.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn abort_in_seq_cover_for_test(&self) {
        self.inner.abort_in_seq_cover.set(true);
    }

    /// One-shot read records, answer slots, and queued one-shot requests.
    #[cfg(any(test, feature = "testing"))]
    pub fn pending_once_state_for_test(&self) -> (usize, usize, usize) {
        let inner = &self.inner;
        let Some(client) = inner.client() else {
            return (0, 0, 0);
        };
        (
            client
                .reads
                .values()
                .filter(|read| read.live().is_none())
                .count(),
            client.answers.len(),
            client
                .port
                .queues
                .outbox
                .borrow()
                .iter()
                .filter(|message| {
                    matches!(
                        message,
                        SyncMessage::Read {
                            span: ReadSpan::Once { .. },
                            ..
                        }
                    )
                })
                .count(),
        )
    }

    /// How many local commits await the upstream's verdict: committed here
    /// (recovered ones included) and not yet accepted or refused by the
    /// server. Zero on a database that has never had an upstream.
    pub fn pending_upload_count(&self) -> usize {
        self.inner
            .pending
            .borrow()
            .as_ref()
            .map_or(0, |queue| queue.borrow().len())
    }

    /// This store's commits pending upload that write `table`'s row `row`,
    /// through any branch, oldest first: `Db::transaction_fate` answers
    /// where each lands. An encrypting client's resolver learns from them
    /// the seq of its own write of a row (E2EE §5.7, "Resolving").
    pub fn pending_upload_txs(&self, table: &str, row: RowUuid) -> Result<Vec<u64>, Error> {
        let schema = self.operation_schema();
        let stored = schema.stored_table(table)?;
        // Any branch: `on_id` keys by table and id alone.
        let key: RowKey = (stored.to_owned(), row, Vec::new());
        let mut txs: Vec<u64> = self
            .inner
            .pending
            .borrow()
            .as_ref()
            .map_or_else(Vec::new, |queue| {
                queue.borrow().on_id(&key).copied().collect()
            });
        txs.sort_unstable();
        Ok(txs)
    }

    /// The rows of `table` written by a local commit that awaits the
    /// upstream's verdict, through any branch: committed here (recovered
    /// ones included) and not yet accepted or refused. In row order. Empty
    /// on a database that has never had an upstream; an error for a table
    /// the schema does not have.
    pub fn pending_upload_rows(&self, table: &str) -> Result<Vec<RowUuid>, Error> {
        // Resolved under this handle's own schema, not whichever view ran last.
        let schema = self.operation_schema();
        let stored = schema.stored_table(table)?;
        Ok(self
            .inner
            .pending
            .borrow()
            .as_ref()
            .map_or_else(Vec::new, |queue| queue.borrow().row_ids(stored)))
    }

    /// The ids the pending commits upload under, sorted: a relayed commit
    /// uploads under its session's id, so a host holding both a session and
    /// the store that relays it counts each write once by this id.
    pub fn pending_upload_ids(&self) -> Vec<TxId> {
        let mut ids: Vec<_> = self
            .inner
            .pending
            .borrow()
            .as_ref()
            .map_or_else(Vec::new, |queue| {
                queue.borrow().iter().map(|pending| pending.id).collect()
            });
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// Whether a link to an upstream is up.
    pub fn connected_upstream(&self) -> bool {
        self.inner
            .upstream
            .borrow()
            .as_ref()
            .is_some_and(|port| port.connected())
    }

    /// How far the upload of this store's commit `tx` (its local seq) has
    /// got, if it carries large values: its bytes and a coarse state
    /// (SPEC 19.12). `None` for a commit without them, or one that
    /// finished long enough ago to be forgotten.
    pub fn transfer_progress(&self, tx: u64) -> Option<TransferProgress> {
        let inner = self.inner.without_overlay();
        let client = inner.client()?;
        if client.no_server() {
            return None;
        }
        let connected = client.port.connected();
        client
            .uploads
            .get(&tx)
            .map(|upload| upload.progress(connected))
    }

    /// Every upload this store has under way, and the few it finished
    /// last, oldest first.
    pub fn transfers(&self) -> Vec<Transfer> {
        let inner = self.inner.without_overlay();
        let Some(client) = inner.client() else {
            return Vec::new();
        };
        let mut transfers: Vec<Transfer> = if client.no_server() {
            Vec::new()
        } else {
            let connected = client.port.connected();
            client
                .uploads
                .iter()
                .map(|(tx, upload)| Transfer {
                    of: TransferOf::Upload { tx: *tx },
                    progress: upload.progress(connected),
                })
                .collect()
        };
        transfers.extend(self.inner.downloads.borrow().cells.iter().map(
            |((table, row, column), cell)| Transfer {
                of: TransferOf::Download {
                    table: table.clone(),
                    row: *row,
                    column: column.clone(),
                },
                progress: cell.progress,
            },
        ));
        transfers
    }

    /// Call `listener` with the uploads whose progress changed, after the
    /// tick that changed it: each change of state at once, and progress
    /// within a state at most every 100 ms per upload.
    pub fn subscribe_transfers(
        &self,
        listener: Box<dyn FnMut(&[Transfer])>,
    ) -> TransferSubscription {
        let listeners = &self.inner.transfer_listeners;
        let id = listeners.next.get();
        listeners.next.set(id + 1);
        listeners.listeners.borrow_mut().push((id, listener));
        TransferSubscription(id)
    }

    /// Stop a [`Db::subscribe_transfers`] listener.
    pub fn unsubscribe_transfers(&self, subscription: TransferSubscription) {
        self.inner
            .transfer_listeners
            .listeners
            .borrow_mut()
            .retain(|(id, _)| *id != subscription.0);
        self.inner
            .transfer_listeners
            .dropped
            .borrow_mut()
            .insert(subscription.0);
    }

    /// Watch the download of the large value in `column` of `row`: its
    /// progress (the bytes of its tree this replica holds, as
    /// [`Db::download_progress`] counts them) reaches the
    /// [`Db::subscribe_transfers`] listeners as it changes, at most every
    /// 100 ms within a state, and [`Db::transfers`] lists it. The
    /// listeners hear its progress at once, as it starts. `None` for a
    /// value held inline, which has nothing to download. Watching fetches
    /// nothing: reads (or keeping the value offline) do.
    pub async fn watch_download(
        &self,
        table: &str,
        row: crate::ids::RowUuid,
        column: &str,
    ) -> Result<Option<DownloadWatch>, Error> {
        let Some(progress) = self.download_progress(table, row, column).await? else {
            return Ok(None);
        };
        let key = (table.to_owned(), row, column.to_owned());
        let id = {
            let mut downloads = self.inner.downloads.borrow_mut();
            let id = downloads.next;
            downloads.next += 1;
            downloads.watches.insert(id, key.clone());
            let counted = downloads.landed;
            let cell = downloads
                .cells
                .entry(key.clone())
                .or_insert(WatchedDownload {
                    watchers: 0,
                    progress,
                    reported_at: None,
                    unreported: false,
                    counted,
                });
            cell.watchers += 1;
            cell.progress = progress;
            cell.counted = counted;
            cell.unreported = false;
            cell.reported_at = Some(now_ms());
            id
        };
        // The listeners hear where it starts.
        self.tell_transfer_listeners(&[Transfer {
            of: TransferOf::Download {
                table: key.0,
                row: key.1,
                column: key.2,
            },
            progress,
        }]);
        Ok(Some(DownloadWatch(id)))
    }

    /// Stop a [`Db::watch_download`] watch.
    pub fn unwatch_download(&self, watch: DownloadWatch) {
        let mut downloads = self.inner.downloads.borrow_mut();
        let Some(key) = downloads.watches.remove(&watch.0) else {
            return;
        };
        if let Some(cell) = downloads.cells.get_mut(&key) {
            cell.watchers -= 1;
            if cell.watchers == 0 {
                downloads.cells.remove(&key);
            }
        }
    }

    /// The watched downloads whose progress is due to be reported: each is
    /// counted again when something landed since its last count, at most
    /// every 100 ms, and reported when it changed (a change of state at
    /// once).
    async fn due_downloads(&self) -> Vec<Transfer> {
        let now = now_ms();
        let throttled = |cell: &WatchedDownload| {
            cell.reported_at
                .is_some_and(|at| now - at < TRANSFER_REPORT_MS)
        };
        let (landed, stale): (u64, Vec<_>) = {
            let downloads = self.inner.downloads.borrow();
            let stale = downloads
                .cells
                .iter()
                .filter(|(_, cell)| cell.unreported || cell.counted != downloads.landed)
                .map(|(key, _)| key.clone())
                .collect();
            (downloads.landed, stale)
        };
        let mut due = Vec::new();
        for key in stale {
            // A value gone, or now held inline, is reported done.
            let counted = self
                .download_progress(&key.0, key.1, &key.2)
                .await
                .ok()
                .flatten();
            let mut downloads = self.inner.downloads.borrow_mut();
            let Some(cell) = downloads.cells.get_mut(&key) else {
                continue;
            };
            cell.counted = landed;
            let progress = counted.unwrap_or(TransferProgress {
                total_bytes: cell.progress.total_bytes,
                done_bytes: cell.progress.total_bytes,
                state: TransferState::Done,
            });
            let state_changed = progress.state != cell.progress.state;
            cell.unreported |= progress != cell.progress;
            cell.progress = progress;
            if cell.unreported && (state_changed || !throttled(cell)) {
                cell.unreported = false;
                cell.reported_at = Some(now);
                due.push(Transfer {
                    of: TransferOf::Download {
                        table: key.0.clone(),
                        row: key.1,
                        column: key.2.clone(),
                    },
                    progress,
                });
            }
        }
        due
    }

    /// Tell the listeners what changed of transfers' progress: uploads,
    /// and the watched `downloads` due.
    fn report_transfers(&self, downloads: Vec<Transfer>) {
        let listeners = &self.inner.transfer_listeners;
        if listeners.listeners.borrow().is_empty() {
            // Nothing listens: the changes still count down the throttle.
            let _ = self.inner.without_overlay().due_transfers();
            return;
        }
        let mut due = self.inner.without_overlay().due_transfers();
        due.extend(downloads);
        self.tell_transfer_listeners(&due);
    }

    /// Call the [`Db::subscribe_transfers`] listeners with `due`, unless
    /// it is empty.
    fn tell_transfer_listeners(&self, due: &[Transfer]) {
        let listeners = &self.inner.transfer_listeners;
        if due.is_empty() || listeners.listeners.borrow().is_empty() {
            return;
        }
        // A listener may subscribe or unsubscribe as it runs.
        let mut taken = std::mem::take(&mut *listeners.listeners.borrow_mut());
        for (_, listener) in &mut taken {
            listener(due);
        }
        let dropped = std::mem::take(&mut *listeners.dropped.borrow_mut());
        taken.retain(|(id, _)| !dropped.contains(id));
        let mut current = listeners.listeners.borrow_mut();
        let added = std::mem::take(&mut *current);
        *current = taken;
        current.extend(added);
    }

    /// This replica's uploads as its host reports them: what still awaits
    /// the upstream's verdict, since when, and what the upstream refused
    /// since the store opened. Refusals of the sessions it relays are
    /// theirs to count, not this store's.
    pub fn upload_status(&self) -> UploadStatus {
        let (pending, oldest_pending_at) =
            self.inner
                .pending
                .borrow()
                .as_ref()
                .map_or((0, None), |queue| {
                    let queue = queue.borrow();
                    (
                        queue.len(),
                        queue
                            .iter()
                            .map(|p| crate::db::shard::hlc_ms(p.clock))
                            .min(),
                    )
                });
        let refusals = self.inner.refusals.borrow();
        UploadStatus {
            pending,
            oldest_pending_at,
            rejected: refusals.count,
            last_rejection: refusals.last.clone(),
            pending_revision: self.inner.pending_revision(),
        }
    }

    /// Whether chunks this replica requested may still arrive: it is
    /// connected to an upstream that may answer, with requests outstanding
    /// (sent, or recorded by a read for the next send). A non-durable
    /// foreground's relay answers from its store whatever its own path to
    /// the server. Chunks the upstream answered missing are not waited for
    /// again.
    pub fn awaiting_chunks(&self) -> bool {
        if self.inner.chunks.has_fetch() {
            return true;
        }
        self.inner.upstream.borrow().as_ref().is_some_and(|port| {
            let unavailable = port.queues.unavailable.borrow();
            port.connected()
                && (may_wait(port.hint.get()) || self.inner.non_durable.get())
                && (!port.queues.requested.borrow().is_empty()
                    || port
                        .queues
                        .wanted
                        .borrow()
                        .iter()
                        .any(|r| !unavailable.contains(r))
                    || self
                        .inner
                        .chunks
                        .has_demand_beyond(|r| unavailable.contains(r)))
        })
    }

    /// Whether requests or commits wait for the next send: a read asked from
    /// a continuation, after an earlier answer, or a commit staged by a
    /// caller that did not ask the host to tick. A host that ticks when asked
    /// should tick.
    pub fn owes_requests_sent(&self) -> bool {
        self.pending_upstream_send_batch().is_some()
    }

    /// The current upstream send batch, if requests or commits wait to go out.
    /// A host can ask for one tick per batch even if a continuation queues
    /// more work before the host sees the drained queues.
    pub fn pending_upstream_send_batch(&self) -> Option<u64> {
        let upstream = self.inner.upstream.borrow();
        let port = upstream.as_ref()?;
        (port.connected() && port.queues.owes()).then(|| port.queues.send_batch.get())
    }

    /// Whether a read recorded chunk requests that only the next send
    /// carries upstream: a host that ticks when asked should tick.
    pub fn owes_chunk_requests(&self) -> bool {
        self.inner.upstream.borrow().as_ref().is_some_and(|port| {
            let requested = port.queues.requested.borrow();
            let unavailable = port.queues.unavailable.borrow();
            port.connected()
                && self
                    .inner
                    .chunks
                    .has_demand_beyond(|r| requested.contains(r) || unavailable.contains(r))
        })
    }

    /// Ask the upstream authority whether `action` would be allowed for
    /// this replica's session, or for `session` (an identity a trusted
    /// backend acts for, with its claims); wait with
    /// [`Db::permission_advice`]. Without a connected upstream the answer
    /// is `Unknown`: a replica's own policy evidence may be incomplete, so
    /// it never decides locally. On a database with encryption hooks, an
    /// insert or update goes up with its cells sealed, as the write would
    /// carry them: it is sealed, then sent, once its answer is awaited
    /// ([`Db::permission_advice`]), and one that cannot be sealed on its own
    /// is `Unknown`, unsent.
    pub fn request_permission_advice(
        &self,
        action: PermissionAdviceAction,
        session: Option<(AuthorSubject, BTreeMap<String, Value>)>,
    ) -> u64 {
        if !self.is_client() {
            return 0;
        }
        let id = self.inner.next_advice.get();
        self.inner.next_advice.set(id + 1);
        let acting = match session {
            Some((author, claims)) => Acting::Session {
                author: author.canonical().to_owned(),
                claims,
            },
            None => Acting::Own,
        };
        let port = self.inner.upstream.borrow().as_ref().map(Rc::downgrade);
        // An insert or update on a database with encryption hooks goes up
        // sealed, and sealing waits for the store: it is parked here and
        // sealed by the wait for its answer (`permission_advice`).
        #[cfg(feature = "e2ee-client")]
        if self.inner.e2ee_hooks().is_some()
            && matches!(
                action,
                PermissionAdviceAction::Insert { .. } | PermissionAdviceAction::Update { .. }
            )
        {
            self.inner.session_control(SessionControl::ParkAdvice {
                id,
                port,
                action: Box::new(action),
                acting,
            });
            return id;
        }
        self.inner.session_control(SessionControl::RequestAdvice {
            id,
            port,
            action: Some(Box::new(action)),
            acting,
            parked: false,
        });
        id
    }

    /// The answer to a [`Db::request_permission_advice`]; `Unknown` if the
    /// link fails or the request was cancelled first.
    pub async fn permission_advice(&self, id: u64) -> PermissionAdvice {
        #[cfg(feature = "e2ee-client")]
        self.send_parked_advice(id).await;
        self.poll_operation(|| {
            let inner = self.inner.without_overlay();
            let Some(mut client) = inner.client_mut() else {
                return Poll::Ready(PermissionAdvice::Unknown);
            };
            match client.advice.get(&id) {
                None => Poll::Ready(PermissionAdvice::Unknown),
                Some(Some(advice)) => {
                    let advice = *advice;
                    client.advice.remove(&id);
                    Poll::Ready(advice)
                }
                Some(None) if !client.port.connected() || !may_wait(client.hint.get()) => {
                    client.advice.remove(&id);
                    Poll::Ready(PermissionAdvice::Unknown)
                }
                Some(None) => Poll::Pending,
            }
        })
        .await
    }

    /// Seal and send the request `id` parked for sealing
    /// ([`Db::request_permission_advice`]), if it still is: `Unknown`,
    /// unsent, when it can't be sealed on its own ([`Db::sealed_advice`]).
    #[cfg(feature = "e2ee-client")]
    async fn send_parked_advice(&self, id: u64) {
        let parked = {
            let _operation = self.write_operation().await;
            self.inner
                .without_overlay()
                .client_mut()
                .and_then(|mut client| client.parked_advice.remove(&id))
        };
        let Some((port, action, acting)) = parked else {
            return;
        };
        // Taken from the parked ones, the request is this wait's alone until
        // it is sent: a wait dropped before then cancels it.
        let unsent = UnsentAdvice {
            inner: &self.inner,
            id,
        };
        #[cfg(any(test, feature = "testing"))]
        if self.inner.pausing_advice_seal.replace(false) {
            let mut yielded = false;
            poll_fn(|cx| {
                if std::mem::replace(&mut yielded, true) {
                    return Poll::Ready(());
                }
                cx.waker().wake_by_ref();
                Poll::Pending
            })
            .await;
        }
        let action = self.sealed_advice(*action).await.map(Box::new);
        self.inner.session_control(SessionControl::RequestAdvice {
            id,
            port,
            action,
            acting,
            parked: true,
        });
        std::mem::forget(unsent);
    }

    /// Resolve an outstanding request as `Unknown`: its waiter is removed,
    /// a request not yet sent is never sent, and a late answer is ignored.
    pub fn cancel_permission_advice_request(&self, id: u64) {
        self.inner.session_control(SessionControl::CancelAdvice(id));
    }

    /// How many permission advice requests this client still keeps: parked,
    /// waiting for their answer, or answered and not yet taken.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn advice_requests_kept_for_test(&self) -> usize {
        self.inner.client().map_or(0, |client| client.advice.len())
    }

    /// Dry-run `action` as `identity` (`None`: a trusted link) and roll it
    /// back. A server that is itself a replica answers `Unknown`.
    async fn advise(
        &self,
        identity: Option<AuthorSubject>,
        index: usize,
        action: PermissionAdviceAction,
    ) -> PermissionAdvice {
        let active_schema = self.operation_schema();
        if self.is_client() {
            return PermissionAdvice::Unknown;
        }
        let who = match identity {
            Some(author) => Who::Session(author),
            None => Who::Local,
        };
        let op = match action {
            PermissionAdviceAction::Read { table, row } => {
                let inner = self.inner.without_overlay();
                let id = row.0.as_bytes().to_vec();
                let images = match inner.images_where(&table, false, "id = ?1", &[&id]).await {
                    Ok(images) => images,
                    Err(_) => return PermissionAdvice::Unknown,
                };
                let Some(image) = images.into_iter().find(|image| !image.deleted) else {
                    return PermissionAdvice::Denied;
                };
                let policies = inner.session_policies(index);
                return match readable(inner, &policies, &table, row, &image.key, identity).await {
                    Ok(true) => PermissionAdvice::Allowed,
                    Ok(false) => PermissionAdvice::Denied,
                    Err(_) => PermissionAdvice::Unknown,
                };
            }
            // The candidate gets a fresh id, as the insert it previews will:
            // no other row can reference it yet, so the dry run decides what
            // the authority would.
            PermissionAdviceAction::Insert { table, cells } => StagedOp::Insert(
                table,
                cells,
                InsertOptions {
                    row_id: Some(RowUuid::from_bytes(*uuid::Uuid::new_v4().as_bytes())),
                    ..Default::default()
                },
            ),
            PermissionAdviceAction::Update { table, row, patch } => {
                StagedOp::Update(table, row, patch, Default::default())
            }
            PermissionAdviceAction::Delete { table, row } => {
                StagedOp::Delete(table, row, Default::default())
            }
        };
        let inner = self.inner.without_overlay();
        let seq = inner.seq.get() + 1;
        let conn = inner.conn.clone();
        // A dry run: what it wrote is undone either way.
        let advised = conn
            .db_scope_then("advise", async || {
                let mark = inner.changed.borrow().len();
                // Dry-run under the session's policies: a pinned session's bundle.
                let governed = inner.governed_view(&active_schema, index);
                let applied = (async {
                    let prepared = inner.prepare_write(governed, op)?;
                    inner
                        .apply_as(&prepared, who, seq, None, None)
                        .await
                        .map(drop)
                })
                .await;
                inner.changed.borrow_mut().truncate(mark);
                Scoped::Undo(applied)
            })
            .await;
        match advised {
            Err(_) => PermissionAdvice::Unknown,
            Ok(Ok(())) => PermissionAdvice::Allowed,
            Ok(Err(error)) if error.code == ErrorCode::WriteRejected => PermissionAdvice::Denied,
            Ok(Err(_)) => PermissionAdvice::Unknown,
        }
    }

    /// Client half of a tick: apply what the server sent, rebase if a
    /// pending transaction settled or an overlaid row changed, then send.
    async fn client_tick(&self) -> Result<(), Error> {
        if self.inner.without_overlay().client().is_none() {
            return Ok(());
        }
        // Everything one tick applies commits together.
        // Not covered here (`Store::cover_commit_seq`): a replica ticks
        // when it only reads, and must leave its file as it was.
        let conn = self.inner.without_overlay().conn.clone();
        conn.db_scope("sync_tick", async || self.client_apply().await)
            .await?;
        // What this tick's position (`ConnectionSettled`) or link now
        // covers of the sessions' held Global fates goes out with it.
        self.inner.without_overlay().release_held_fates();
        self.ask_position_for_held_fates().await?;
        self.notify().await;
        let arrived = {
            let inner = self.inner.without_overlay();
            let client = &mut *inner.client_mut().expect("client");
            std::mem::take(&mut client.arrived)
        };
        if arrived {
            self.inner.without_overlay().retry_awaiting().await;
        }
        self.flush_settled();
        self.client_send().await?;
        let downloads = self.due_downloads().await;
        self.report_transfers(downloads);
        Ok(())
    }

    async fn client_apply(&self) -> Result<(), Error> {
        // What a rebase restores and replays: the rows whose baseline or
        // pending commits changed, or everything (`None`).
        let mut rebase = false;
        let mut changed: Option<HashSet<RowKey>> = Some(HashSet::new());
        let mut answered_remotes = Vec::new();
        // Rows a live read held on an earlier connection and its first
        // `Holds` on this one leaves out (see `Db::client_apply`).
        let mut unheld: Vec<(u64, String, [u8; 16])> = Vec::new();
        // The tables whose merge rows, inputs or annotations arrived: their
        // reads of encrypted text cells may derive what they could not
        // (E2EE §5.7).
        let mut merge_tables: BTreeSet<String> = BTreeSet::new();
        {
            let inner = self.inner.without_overlay();
            let forget = {
                let Some(mut client) = inner.client_mut() else {
                    return Ok(());
                };
                std::mem::take(&mut client.forget_upstream)
            };
            if forget {
                inner.forget_upstream_band().await?;
            }
            let (inbound, failed, connection) = {
                let client = &mut *inner.client_mut().expect("client");
                let mut inbound = Vec::new();
                let mut failed = false;
                let transport = client.port.transport.borrow().clone();
                if let Some(transport) = transport {
                    let mut transport = transport.borrow_mut();
                    while let Some(message) = transport.try_recv() {
                        log_message("upstream→client", &message);
                        inbound.push(message);
                    }
                    failed = transport.take_failure().is_some();
                }
                inbound.append(&mut client.refused);
                // What arrived came over this connection: a read's state moves
                // only on messages of the connection it is on, so a link that
                // drops below (or that this store refuses as it applies them)
                // moves none.
                let connection = client.connection;
                (inbound, failed, connection)
            };
            // An upstream that sent what this client cannot decode is
            // dropped like a lost link; what arrived before it applies.
            if failed {
                inner.detach_upstream();
            }
            // Chunks are not ordered with rows; everything else is applied
            // in arrival order.
            let mut queue = VecDeque::new();
            if !inbound.is_empty() {
                inner.downloads.borrow_mut().landed += 1;
            }
            for message in inbound {
                match message {
                    SyncMessage::Chunks { nodes, missing } => {
                        inner.receive_chunks(nodes, missing).await?;
                    }
                    SyncMessage::ChunksStored { through } => inner.chunks_stored(through),
                    SyncMessage::Held { id, held } => inner.held_answer(id, &held),
                    other => queue.push_back(other),
                }
            }
            // What the upstream sent about rows, and its encryption stage,
            // reach this store's own subscribers on the serving pass that
            // follows.
            if queue.iter().any(|message| {
                matches!(
                    message,
                    SyncMessage::Rows { .. }
                        | SyncMessage::AccessLost { .. }
                        | SyncMessage::Settled { .. }
                        | SyncMessage::ConnectionSettled { .. }
                        | SyncMessage::EncryptionStage(_)
                )
            }) && !inner.sessions.borrow().is_empty()
            {
                inner.client_mut().expect("client").relay_ready = true;
            }
            // Rows install without their chunks: a chunked cell carries the
            // sort key its indexes need.
            loop {
                // A deferred fate whose rows arrived whole applies next, in
                // the order its fates came.
                {
                    let client = &mut *inner.client_mut().expect("client");
                    if client.releasing.is_none()
                        && let Some(head) = client.deferred.front()
                        && head.awaited.as_ref().is_none_or(|rows| {
                            rows.iter().all(|row| !client.whole.contains_key(row))
                        })
                    {
                        let DeferredFate { fate, awaited } =
                            client.deferred.pop_front().expect("head");
                        if let SyncMessage::Fate { id, .. } = &fate
                            && let Some(tx) = client.local_tx(id)
                        {
                            client.releasing = Some((tx, awaited.is_some()));
                        }
                        queue.push_front(fate);
                    }
                }
                let Some(message) = queue.pop_front() else {
                    break;
                };
                match message {
                    // Install the annotated images before processing their fates.
                    SyncMessage::Rows {
                        images,
                        tx_ids,
                        merges,
                        fates,
                    } => {
                        if !merges.is_empty() || !fates.is_empty() {
                            inner.note_received_origins(&merges);
                            merge_tables.extend(merges.iter().map(|merge| merge.table.clone()));
                            // Inputs fetched for a cell are its own table's versions.
                            merge_tables.extend(
                                images
                                    .iter()
                                    .filter(|image| !inner.sealed_columns(&image.table).is_empty())
                                    .map(|image| image.table.clone()),
                            );
                            if !merges.is_empty()
                                && let Some(hooks) = inner.e2ee_hooks()
                            {
                                hooks.merge_annotations_received(&merges);
                            }
                        }
                        // A history version is listed once its transaction
                        // is known.
                        for (at, node, tx) in tx_ids {
                            inner.record_settled(node, tx, Some(at)).await?;
                        }
                        let images: Vec<Image> = images
                            .into_iter()
                            .filter_map(|image| inner.stored_image(image))
                            .collect();
                        if let Ok(merge_table) = inner.merge_table() {
                            for image in images
                                .iter()
                                .filter(|image| image.table == merge_table.stored)
                            {
                                if let Some(target) = inner.merge_image_target(image).await? {
                                    merge_tables.insert(target);
                                }
                            }
                        }
                        // Over a link with encrypted text merges, a cell
                        // that came without an annotation is unmarked.
                        if inner.merges_on_link(inner.upstream_features()) {
                            inner.note_unmarked(&images);
                        }
                        inner
                            .begin_current_batch(images.iter().map(|image| {
                                (
                                    image.table.clone(),
                                    RowUuid::from_bytes(image.id),
                                    image.key.clone(),
                                )
                            }))
                            .await?;
                        let received = (async {
                            let mut floors = Vec::new();
                            for mut image in images {
                                let at = image.at;
                                if at.accepted() {
                                    let client = &mut *inner.client_mut().expect("client");
                                    let newest = client
                                        .newest_foreign
                                        .entry(image.table.clone())
                                        .or_default();
                                    *newest = (*newest).max(at.seq);
                                }
                                let named = (image.table.clone(), image.id, image.key.clone());
                                if !inner.receive_deltas(&mut image).await? {
                                    inner.ask_whole(named, 0).await?;
                                    continue;
                                }
                                inner.client_mut().expect("client").whole.remove(&named);
                                if inner.record_vias(&named.0, &image).await? {
                                    // A node no version held may be held by
                                    // this one: missing answers are transient.
                                    inner.clear_unavailable();
                                }
                                inner
                                    .unwithhold(
                                        &image.table,
                                        RowUuid::from_bytes(image.id),
                                        &image.key,
                                    )
                                    .await?;
                                let row_key = (
                                    image.table.clone(),
                                    RowUuid::from_bytes(image.id),
                                    image.key.clone(),
                                );
                                if let Some(floor) = image.floor {
                                    floors.push((row_key.clone(), floor, image.purged));
                                }
                                // An image under a pending write's baseline,
                                // or of a branch a pending write through a
                                // branch view copied its row from.
                                let overlaid = inner.receive_image(image).await?;
                                if overlaid || inner.pending_on_row(&row_key) {
                                    rebase = true;
                                    if let Some(changed) = changed.as_mut() {
                                        changed.insert(row_key);
                                    }
                                }
                            }
                            for ((table, row, key), floor, purged) in floors {
                                inner
                                    .apply_history_floor(&table, row, &key, floor, purged)
                                    .await?;
                            }
                            Ok::<_, Error>(())
                        })
                        .await;
                        inner.end_current_batch();
                        received?;
                        for (id, outcome, global) in fates.into_iter().rev() {
                            queue.push_front(SyncMessage::Fate {
                                id,
                                outcome,
                                global,
                            });
                        }
                    }
                    SyncMessage::AccessLost {
                        table,
                        id,
                        key,
                        hidden,
                    } => {
                        if !inner.physical().tables.contains_key(&table) {
                            continue;
                        }
                        let row = RowUuid::from_bytes(id);
                        let held = inner.current_image(&table, row, &key).await?.is_some();
                        let row_key = (table.clone(), row, key.clone());
                        if inner.receive_eviction(&table, row, &key).await?
                            || inner.pending_on_row(&row_key)
                        {
                            rebase = true;
                            if let Some(changed) = changed.as_mut() {
                                changed.insert((table.clone(), row, key.clone()));
                            }
                        }
                        // A version still exists: it masks the base's row in
                        // branch views until an image of it arrives.
                        if hidden {
                            inner.withhold(&table, row, &key).await?;
                        } else {
                            inner.unwithhold(&table, row, &key).await?;
                        }
                        // Results settled before this one may have held
                        // the row: a resume from them would count it as
                        // held, though this store no longer has it.
                        if held {
                            inner.forget_watermarks_holding(&table, &[id]).await?;
                        }
                        let client = &mut *inner.client_mut().expect("client");
                        client.whole.remove(&(table, id, key));
                    }
                    // The answer to this client's `Join`: the catalogue
                    // applies first, as rows that follow are stored by it.
                    SyncMessage::Welcome {
                        admitted,
                        catalogue,
                        context,
                    } => {
                        inner.client_mut().expect("client").context = Some(context);
                        queue.push_front(SyncMessage::SchemaAdmission { admitted });
                        queue.push_front(SyncMessage::Catalogue(catalogue));
                    }
                    SyncMessage::Catalogue(CatalogueUpdate {
                        namespace,
                        versions,
                        cells,
                        defaults,
                        confirmed,
                    }) => {
                        match inner
                            .mirror_catalogue(namespace, versions, cells, defaults, &confirmed)
                            .await
                        {
                            // Versions it took rebuilt the store's
                            // schema: its pending commits replay on top.
                            Ok(mirrored) => {
                                if mirrored {
                                    rebase = true;
                                    changed = None;
                                }
                                // The authority may apply commits already
                                // sent under a version this store just
                                // took: what it made of them is no image
                                // of the result, so their rows come whole.
                                if mirrored {
                                    let client = &mut *inner.client_mut().expect("client");
                                    client.pending.borrow_mut().forget_expected();
                                }
                                let has_sessions = !inner.sessions.borrow().is_empty();
                                let client = &mut *inner.client_mut().expect("client");
                                client.catalogued = true;
                                // A foreground may wait for the authority's
                                // identities before asking its first query.
                                // Give its owed catalogue a downstream turn
                                // even if the upstream sent no row traffic.
                                client.relay_ready |= has_sessions;
                                // Mirrored at last: the reads attached under
                                // the last link's refusal are no longer
                                // refused, before their answers come.
                                if client.uncatalogued.take().is_some() {
                                    let connection = client.connection;
                                    for remote in
                                        client.reads.values_mut().filter_map(ActiveRead::live_mut)
                                    {
                                        remote.unrefused(connection);
                                    }
                                }
                            }
                            // This store cannot store rows as its upstream
                            // does: it stops syncing with it, nothing that
                            // follows applies, and its remote reads fail
                            // with why. Local reads are served as before.
                            Err(error) => {
                                inner.client_mut().expect("client").uncatalogued =
                                    Some(error.clone());
                                inner.refuse_upstream(error);
                                queue.clear();
                            }
                        }
                    }
                    SyncMessage::Settled {
                        id,
                        through,
                        members,
                        global,
                    } => {
                        // A read's settle speaks for that read alone.
                        let at = Pos::at(through);
                        let live_watermark = {
                            let client = &mut *inner.client_mut().expect("client");
                            let resumable = client.whole.is_empty();
                            let mut live_watermark = None;
                            let mut once = false;
                            let mut asks = None;
                            if let Some(read) = client.reads.get_mut(&id) {
                                let (listed, save_after) = match &mut read.lifetime {
                                    // A one-shot answer lists its result, as
                                    // of its `at` too: a pinned read's
                                    // listing judges the cached rows as of
                                    // that position, so a row that left the
                                    // result by then leaves the replica,
                                    // though nothing else would say so
                                    // (jazz#6399). Versions past it are not
                                    // its to judge (`evict_unanswered`).
                                    // One that admits its rows by other rows
                                    // asks for the rows it leaves out whole
                                    // ([`admits_by_other_rows`]); its read
                                    // reports once they arrived.
                                    ReadLifetime::Once { .. } => {
                                        once = true;
                                        if admits_by_other_rows(&read.query) {
                                            asks = Some(id);
                                        }
                                        (Some(members.clone().unwrap_or_default()), global)
                                    }
                                    ReadLifetime::Live(live) => {
                                        // Answered, it is no longer refused: a
                                        // read attached before the link's
                                        // `Welcome` took the last link's
                                        // refusal (`uncatalogued`), which no
                                        // longer applies. A stream not yet
                                        // polled is not told it. An answer
                                        // from an older connection is no
                                        // answer at all.
                                        if !live.answered(connection, global) {
                                            continue;
                                        }
                                        if live
                                            .visible
                                            .is_none_or(|v| v.n != at.n || v.seq < at.seq)
                                        {
                                            live.visible = Some(at);
                                            client.visibility_moved = true;
                                        }
                                        // Resumable only in the context it was
                                        // read in, known once the `Welcome` said.
                                        if resumable && let Some(context) = client.context {
                                            // The new point counts what the
                                            // read holds now, not what it
                                            // released before.
                                            live.released.clear();
                                            live.settled_here = true;
                                            read.through = Some(through);
                                            read.context = context;
                                            client.forgotten = false;
                                            client.stored_points = None;
                                            live_watermark = read.watermark;
                                        }
                                        (members.clone(), false)
                                    }
                                };
                                if let Some(listed) = listed {
                                    answered_remotes.push((
                                        read.query.clone(),
                                        read.binding.clone(),
                                        read.include_deleted,
                                        read.view.clone(),
                                        listed,
                                        through,
                                        if save_after { read.watermark } else { None },
                                        asks,
                                    ));
                                }
                            }
                            if once {
                                client.reads.remove(&id);
                            }
                            // Judged below, before the read may report.
                            if let Some(id) = asks {
                                client.owed.insert(id, None);
                            }
                            if let Some(slot) = client.answers.get_mut(&id) {
                                *slot = Some(Ok((at, members.unwrap_or_default())));
                                client.relay_ready |=
                                    client.relayed_fetches.iter().any(|f| f.upstream == id);
                            }
                            live_watermark
                        };
                        // Live checkpoints retain their existing savepoint ordering:
                        // a subsequent membership eviction can invalidate them.
                        if let Some(watermark) = live_watermark {
                            inner.store_watermark(&watermark, through).await?;
                        }
                    }
                    SyncMessage::CheckAllowedResult { id, result } => {
                        let client = &mut *inner.client_mut().expect("client");
                        // Late answers to cancelled requests are dropped.
                        if let Some(slot @ None) = client.advice.get_mut(&id) {
                            *slot = Some(result);
                        }
                    }
                    SyncMessage::SchemaAdmission { admitted } => {
                        inner.client_mut().expect("client").unadmitted = !admitted;
                    }
                    SyncMessage::Refused { id, code, message } => {
                        let client = &mut *inner.client_mut().expect("client");
                        if client
                            .reads
                            .get(&id)
                            .is_some_and(|read| read.live().is_none())
                        {
                            client.reads.remove(&id);
                        }
                        let error = Error::new(code, message);
                        client.relay_ready |=
                            client.relayed_fetches.iter().any(|f| f.upstream == id);
                        if let Some(slot) = client.answers.get_mut(&id) {
                            *slot = Some(Err(error));
                        } else if let Some(remote) =
                            client.reads.get_mut(&id).and_then(ActiveRead::live_mut)
                        {
                            remote.refused(connection, error);
                        }
                    }
                    SyncMessage::Stored { id } => {
                        let client = &mut *inner.client_mut().expect("client");
                        if let Some(tx) = client.local_tx(&id)
                            && client.pending.borrow().contains(tx)
                        {
                            client.stored.insert(tx);
                        }
                    }
                    SyncMessage::Fate {
                        id,
                        outcome,
                        global,
                    } => {
                        let through = outcome.position();
                        let (tx, releasing) = {
                            let client = &mut *inner.client_mut().expect("client");
                            // Not a commit this store uploads: nothing to settle.
                            let Some(tx) = client.local_tx(&id) else {
                                continue;
                            };
                            let releasing = client.releasing.take_if(|(at, _)| *at == tx);
                            // Fates apply in the order they came: one after a
                            // deferred fate waits behind it.
                            if releasing.is_none() && !client.deferred.is_empty() {
                                client.deferred.push_back(DeferredFate {
                                    fate: SyncMessage::Fate {
                                        id,
                                        outcome,
                                        global,
                                    },
                                    awaited: None,
                                });
                                continue;
                            }
                            (tx, releasing)
                        };
                        let accepted_at = match &outcome {
                            Outcome::Accepted {
                                accepted_at,
                                as_written,
                                ..
                            } => {
                                let (images, whole) = inner
                                    .as_written_images(tx, through, *accepted_at, as_written)
                                    .await?;
                                let arrived = matches!(releasing, Some((_, true)));
                                // Rows it cannot install are asked for whole,
                                // and the commit stays pending until they
                                // arrive: its writes never drop out here.
                                if !whole.is_empty() && !arrived {
                                    for row in &whole {
                                        inner.ask_whole(row.clone(), through).await?;
                                    }
                                    let client = &mut *inner.client_mut().expect("client");
                                    client.deferred.push_front(DeferredFate {
                                        fate: SyncMessage::Fate {
                                            id,
                                            outcome,
                                            global,
                                        },
                                        awaited: Some(whole.into_iter().collect()),
                                    });
                                    continue;
                                }
                                {
                                    let client = &mut *inner.client_mut().expect("client");
                                    if let Some(pending) = client.pending.borrow_mut().get_mut(tx) {
                                        pending.expected = None;
                                    }
                                }
                                inner
                                    .begin_current_batch(images.iter().map(|image| {
                                        let row = RowUuid::from_bytes(image.id);
                                        (image.table.clone(), row, image.key.clone())
                                    }))
                                    .await?;
                                let received: Result<(), Error> = (async {
                                    for image in images {
                                        let row_key = (
                                            image.table.clone(),
                                            RowUuid::from_bytes(image.id),
                                            image.key.clone(),
                                        );
                                        if inner.receive_image(image).await?
                                            && let Some(changed) = changed.as_mut()
                                        {
                                            changed.insert(row_key);
                                        }
                                    }
                                    Ok(())
                                })
                                .await;
                                inner.end_current_batch();
                                received?;
                                *accepted_at
                            }
                            _ => None,
                        };
                        let result = outcome.result();
                        let accepted = matches!(outcome, Outcome::Accepted { .. });
                        let landed = Pos::at(through);
                        // Accepted past what this replica knows, its own
                        // commit is named by tx until the connection's
                        // position covers it.
                        {
                            let client = &mut *inner.client_mut().expect("client");
                            if accepted && global && through > client.known {
                                client.own_accepted.insert((through, tx));
                                client.visibility_moved = true;
                            }
                        }
                        let (serializable, settling_writer, result, relayed, resolution) = {
                            let client = &mut *inner.client_mut().expect("client");
                            // From the pending commit, not what was sent: a
                            // commit refused before sending was never sent.
                            let (serializable, settling_writer, resolution) = {
                                let queue = client.pending.borrow();
                                let settling = queue.get(tx);
                                let serializable = settling.is_some_and(|p| p.serializable);
                                // The client runtime's resolution: its fate
                                // is the runtime's alone (`resolution_commit`).
                                let resolution =
                                    settling.is_some_and(|p| resolution_commit(&p.ops));
                                // A resolution's refusal is the runtime's,
                                // never reported to the app: `None` here.
                                let settling_writer = match settling {
                                    Some(p) if resolution_commit(&p.ops) => None,
                                    Some(p) => Some(writer(&p.ops)),
                                    None => Some(None),
                                };
                                if let (Some(changed), Some(settling)) =
                                    (changed.as_mut(), settling)
                                {
                                    changed.extend(settling.rows.iter().cloned());
                                }
                                (serializable, settling_writer, resolution)
                            };
                            client.stored.remove(&tx);
                            client.sent.settle(&id);
                            let result = result.map_err(from_wire_error);
                            // A relayed session's refusal is that session's to
                            // report, not this store's. One whose session is gone
                            // is reported as the commit the session made.
                            let relayed = client.pending.borrow().relayed_fates.contains_key(&tx);
                            (serializable, settling_writer, result, relayed, resolution)
                        };
                        if let Err(error) = &result {
                            let origins = inner.relayed_origins(tx)?;
                            // The originating store keeps its own refused
                            // payload, for a host that reports refusals,
                            // until the host has (INV-TX-9). A relay keeps
                            // none of its sessions'.
                            // A resolution's refusal is none of the app's:
                            // not kept for the host, not counted in the
                            // upload status, not handed to the host's
                            // rejection listener (E2EE §5.7, "Resolving").
                            if inner.upstream_rejections.borrow().is_some()
                                && !relayed
                                && !resolution
                                && origins.is_empty()
                            {
                                inner.retain_rejected(tx, error, serializable).await?;
                            }
                            for &(node, session_tx) in &origins {
                                let refused = Err(wire_error(error));
                                inner.record_fate(node, session_tx, &refused).await?;
                                inner.record_settled(node, session_tx, None).await?;
                            }
                            if !relayed && !resolution && origins.is_empty() {
                                self.inner.refusals.borrow_mut().record(error);
                            }
                            let me = *inner.identity.node.as_bytes();
                            if let (Some(rejections), false) =
                                (inner.upstream_rejections.borrow_mut().as_mut(), relayed)
                            {
                                let rejection = |writer, seq| crate::db::UpstreamRejection {
                                    writer,
                                    seq,
                                    error: error.clone(),
                                    serializable,
                                };
                                if origins.is_empty() && !resolution {
                                    rejections.push(rejection(me, tx));
                                }
                                rejections.extend(
                                    origins.into_iter().map(|(node, t)| rejection(node, t)),
                                );
                            }
                        }
                        let (node, hashes) = {
                            let client = &mut *inner.client_mut().expect("client");
                            if accepted && !global {
                                client.local_fates.insert(tx);
                            }
                            // A relayed commit is a session's, not this store's.
                            if result.is_err()
                                && !relayed
                                && let Some(writer) = settling_writer
                            {
                                client.unreported_rejections.insert(tx, writer);
                            }
                            client.pending.borrow_mut().remove(tx);
                            client.fates.insert(tx, result);
                            if !relayed {
                                client.pending.borrow_mut().settled_upstream += 1;
                            }
                            let node = client.node;
                            client.attempted.remove(&id);
                            (node, client.pushed.remove(&tx))
                        };
                        if let Some(hashes) = &hashes {
                            crate::large::mark_pushed(&inner.conn, hashes).await?;
                        }
                        inner.upload_settled(
                            (!relayed).then_some(tx),
                            hashes.as_deref().unwrap_or_default(),
                            accepted,
                        );
                        inner
                            .record_settled(node, tx, accepted.then_some(landed))
                            .await?;
                        // The sessions' commits it carried settle where it
                        // did: a resend of one gets the upstream's fate.
                        if accepted && global {
                            for (origin, session_tx) in inner.relayed_origins(tx)? {
                                inner
                                    .record_settled(origin, session_tx, Some(landed))
                                    .await?;
                            }
                        }
                        inner.forget_pending(tx).await?;
                        rebase = true;
                        // Sessions whose commits this upload carried learn
                        // their fate from the upstream's.
                        let client = &mut *inner.client_mut().expect("client");
                        let relayed = client.pending.borrow_mut().relayed_fates.remove(&tx);
                        if let Some(relayed) = relayed {
                            client.relay_ready = true;
                            let fate = client.fates.get(&tx).cloned().unwrap_or(Ok(()));
                            let known = client.known;
                            for (index, session_id, rows) in relayed {
                                let mut sessions = inner.sessions.borrow_mut();
                                let Some(session) = sessions.get_mut(index).filter(|s| s.open)
                                else {
                                    continue;
                                };
                                let outcome = match &fate {
                                    Ok(()) if accepted => {
                                        Outcome::accepted(landed.seq, accepted_at)
                                    }
                                    Ok(()) => {
                                        return Err(unsupported(format!(
                                            "commit {tx} accepted at no seq"
                                        )));
                                    }
                                    Err(error) => Outcome::Refused {
                                        through: known,
                                        error: wire_error(error),
                                    },
                                };
                                let fate = SyncMessage::Fate {
                                    id: session_id,
                                    outcome,
                                    global,
                                };
                                // A Global acceptance past what this relay
                                // knows waits for its position, rows and
                                // all (see `HeldFate`).
                                if accepted && global && client.holds_fates(landed.seq) {
                                    client.held_fates.push(HeldFate {
                                        at: landed.seq,
                                        session: index,
                                        fate,
                                        touched: rows,
                                        committed: Vec::new(),
                                        echoes: Vec::new(),
                                    });
                                    continue;
                                }
                                // Reconcile the writer at settlement even
                                // without a live subscription. Acceptance may
                                // have merged concurrent upstream changes;
                                // refusal restores the upstream versions.
                                session.touched.extend(rows);
                                session.outbox.push(fate);
                            }
                        }
                    }
                    message @ (SyncMessage::Holds { .. } | SyncMessage::ReplaceHolds { .. }) => {
                        let (id, added, removed, replace) = match message {
                            SyncMessage::Holds { id, added, removed } => {
                                (id, added, removed, false)
                            }
                            SyncMessage::ReplaceHolds { id, rows } => (id, rows, Vec::new(), true),
                            _ => unreachable!(),
                        };
                        let client = &mut *inner.client_mut().expect("client");
                        if let Some(live) =
                            client
                                .reads
                                .get_mut(&id)
                                .and_then(|read| match &mut read.lifetime {
                                    ReadLifetime::Live(live) => Some(live),
                                    ReadLifetime::Once { .. } => None,
                                })
                        {
                            // From an older connection: what it held then
                            // is not what it holds now.
                            let Some(first) = live.link.told(connection) else {
                                continue;
                            };
                            // Its first `Holds` on this connection lists
                            // all it holds: what it held on the last one
                            // and no longer does is judged again once this
                            // batch applied (see `Db::client_apply`).
                            let before = if first || replace {
                                let before = std::mem::take(&mut live.holds);
                                for (table, rows) in &before {
                                    live.released
                                        .entry(table.clone())
                                        .or_default()
                                        .extend(rows.iter().copied());
                                }
                                Some(before)
                            } else {
                                None
                            };
                            for (table, row) in removed {
                                if let Some(rows) = live.holds.get_mut(&table) {
                                    rows.remove(&row);
                                    if rows.is_empty() {
                                        live.holds.remove(&table);
                                    }
                                }
                                live.released.entry(table).or_default().insert(row);
                            }
                            for (table, row) in added {
                                live.holds.entry(table).or_default().insert(row);
                            }
                            for (table, rows) in before.into_iter().flatten() {
                                let now = live.holds.get(&table);
                                for row in rows {
                                    if now.is_none_or(|now| !now.contains(&row)) {
                                        unheld.push((id, table.clone(), row));
                                    }
                                }
                            }
                        }
                        client.prune_closed_holds();
                    }
                    // Kept, stored so a restart offline still knows it,
                    // and passed on to this store's own sessions that
                    // negotiated it (a relay's).
                    SyncMessage::EncryptionStage(stages) => {
                        let changed = inner.encryption_stage.borrow().as_ref() != Some(&stages);
                        if changed {
                            inner.persist_encryption_stages(&stages).await?;
                            inner.hold_encryption_stage(stages);
                        }
                    }
                    SyncMessage::ConnectionSettled { through } => {
                        inner.learn_known(through);
                        let client = &mut *inner.client_mut().expect("client");
                        let known = client.known;
                        client.own_accepted.retain(|&(seq, _)| seq > known);
                        client.visibility_moved = true;
                    }
                    other => return Err(unsupported(format!("client received {other:?}"))),
                }
            }
        }
        if rebase {
            self.rebase(changed, None).await?;
            self.inner.without_overlay().reconcile_unsettled().await?;
        }
        if !merge_tables.is_empty() {
            let inner = self.inner.without_overlay();
            // Answers arrived: what is still missing may be asked again.
            inner.forget_merge_fetches();
            inner.refresh_merge_reads(merge_tables).await;
        }
        // Results whose position moved read as of the new one.
        {
            let inner = self.inner.without_overlay();
            if std::mem::take(&mut inner.client_mut().expect("client").visibility_moved) {
                inner.refresh_visibility().await?;
            }
        }
        // A settled answer lists its result's rows: cached rows the
        // replica's view of that result holds and the server's lacks lost
        // their listing (INV-SYNC-14), as rows a commit took away do. A
        // resumed opening lists its result too.
        for (query, binding, include_deleted, view, listed, through, watermark, asks) in
            answered_remotes
        {
            let asked = self
                .evict_unanswered(
                    query,
                    binding,
                    include_deleted,
                    &view,
                    &listed,
                    through,
                    asks.is_some(),
                )
                .await;
            if let Some(id) = asks {
                let client = &mut *self.inner.without_overlay().client_mut().expect("client");
                match &asked {
                    // A read already dropped is owed nothing.
                    Ok(rows) => {
                        if let Some(slot) = client.owed.get_mut(&id) {
                            *slot = Some(rows.clone());
                        }
                    }
                    Err(_) => {
                        client.owed.remove(&id);
                    }
                }
            }
            asked?;
            if let Some(watermark) = watermark {
                let inner = self.inner.without_overlay();
                if inner.client().expect("client").whole.is_empty() {
                    inner.store_watermark(&watermark, through).await?;
                    let client = &mut *inner.client_mut().expect("client");
                    client.forgotten = false;
                    client.stored_points = None;
                }
            }
        }
        // A row a live read stopped holding across the reconnect, which
        // no live read holds now, is no longer kept current for this
        // reader: the server judges it again, shipping it whole if the
        // reader may still read it, else its eviction (jazz#5097). A
        // read that left the result while the replica was away takes
        // the support it rested on with it; nothing else would say so. A
        // row the listings above evicted is gone already, and not asked for.
        let inner = self.inner.without_overlay();
        // Only support: the read's own result rows are the server's resume
        // to reconcile (what left the result ships as it is now, or its
        // eviction, and its listing judges the rest), while a supporting row
        // leaves the replica only through an `AccessLost` for a read that
        // still holds it, which a read that no longer does never gets.
        let mut unheld = {
            let client = inner.client().expect("client");
            let unheld: Vec<(String, [u8; 16])> = unheld
                .into_iter()
                .filter(|(id, table, _)| {
                    let root = client.reads.get(id).and_then(|read| {
                        inner
                            .owner()
                            .table(&read.query.table)
                            .ok()
                            .map(|root| root.stored.clone())
                    });
                    root.is_some_and(|root| root != *table)
                })
                .map(|(_, table, row)| (table, row))
                .filter(|(table, row)| !client.holds_row(table, row))
                .collect();
            unheld
        };
        unheld.sort();
        unheld.dedup();
        for (table, row) in unheld {
            if !inner.physical().tables.contains_key(&table) {
                continue;
            }
            let id = row.to_vec();
            // A deletion the replica holds is already the server's word on
            // the row.
            for image in inner.images_where(&table, false, "id = ?1", &[&id]).await? {
                if image.at.accepted() && !image.deleted {
                    inner.ask_whole((table.clone(), row, image.key), 0).await?;
                }
            }
        }
        let known = {
            let client = &mut *inner.client_mut().expect("client");
            let known = client.known;
            if known == client.persisted_known {
                return Ok(());
            }
            client.persisted_known = known;
            known
        };
        inner.persist_meta("known", known).await
    }

    async fn client_send(&self) -> Result<(), Error> {
        let inner = self.inner.without_overlay();
        let had_batch = inner
            .client()
            .is_some_and(|client| client.port.queues.owes());
        // An app with an encrypted text column opens only on a link that
        // takes part in its merges: it would otherwise read and write the
        // column last-writer-wins (SPEC 8 §8.1.1). Hosts name a link's
        // features as they attach it, before its first send.
        if let Some(error) = inner.lacks_text_merges() {
            inner.refuse_upstream(error);
            return Ok(());
        }
        let demand = inner.chunks.take_demand();
        let (mut out, mut reads, wanted) = {
            let client = &mut *inner.client_mut().expect("client");
            client.port.queues.wanted.borrow_mut().extend(demand);
            if !client.port.connected() {
                return Ok(());
            }
            let mut out = client.port.queues.outbox.take();
            // Commits staged since the last send go ahead of the reads asked
            // since (and what was queued after them, in order). The server
            // applies a session's messages in arrival order, so a read sees the
            // writer's own earlier writes however its ticks are sliced.
            let first_read = out
                .iter()
                .position(|m| matches!(m, SyncMessage::Read { .. }))
                .unwrap_or(out.len());
            let reads = out.split_off(first_read);
            let wanted: Vec<ChunkRequest> = client
                .port
                .queues
                .wanted
                .take()
                .into_iter()
                .filter(|r| {
                    !client.port.queues.requested.borrow().contains(r)
                        && !client.port.queues.unavailable.borrow().contains(r)
                })
                .collect();
            client
                .port
                .queues
                .requested
                .borrow_mut()
                .extend(wanted.iter().cloned());
            (out, reads, wanted)
        };
        let spans = inner.chunks.take_spans();
        let pulls = inner.pulls(wanted, &spans).await?;
        for batch in pulls.chunks(64) {
            out.push(SyncMessage::ChunkRequests {
                pulls: batch.to_vec(),
            });
        }
        // A store that follows an authority already uploads to a new link
        // only once its `Welcome` showed the same authority: one whose store
        // was recreated, or another app's, would otherwise take commits of
        // the old history before this store refuses it (INV-SYNC-54). What
        // was asked after those commits waits with them.
        //
        // The hold costs one round trip: a replica that reconnects with
        // unsent commits uploads them (and the reads behind them) only after
        // the `Welcome`, where before it sent them with its `Join`. A
        // replica with nothing unsent, or one that mirrored no authority
        // yet, sends as before.
        let awaiting_catalogue = {
            let client = inner.client().expect("client");
            !client.catalogued && !client.port.queues.unsent.borrow().is_empty()
        };
        let hold = awaiting_catalogue && inner.namespace().await?.is_some();
        let mut commits = if hold {
            Vec::new()
        } else {
            inner.client().expect("client").port.queues.unsent.take()
        };
        // Each commit's large-value nodes go ahead of it. A commit whose
        // nodes must be fetched first waits, and so do those after it.
        let mut pushes = Vec::with_capacity(commits.len());
        for commit in &commits {
            match inner.pushes_for(commit).await? {
                Some(push) => pushes.push(push),
                None => break,
            }
        }
        let waiting = commits.split_off(pushes.len());
        let trusted = inner.identity.author == AuthorSubject::SYSTEM;
        let (out, transport, connection) = {
            let mut client_ref = inner.client_mut().expect("client");
            let client = &mut *client_ref;
            if !hold {
                client.port.queues.unsent.replace(waiting);
            }
            // An untrusted session's server joins no message over its budget
            // and would end the session on every resend: a commit that large is
            // refused here, for good, as a rejected fate.
            if !trusted {
                let limit = jazz_protocol::protocol_limits::MAX_UNTRUSTED_MESSAGE_BYTES;
                let mut kept = Vec::with_capacity(commits.len());
                for (commit, push) in commits.into_iter().zip(pushes) {
                    let size = postcard::serialize_with_flavor(
                        &commit,
                        postcard::ser_flavors::Size::default(),
                    )
                    .unwrap_or(usize::MAX);
                    match &commit {
                        SyncMessage::Commit { id, .. } if size > limit => {
                            client.refused.push(SyncMessage::Fate {
                            id: *id,
                            outcome: Outcome::Refused {
                                through: client.known,
                                error: WireError::Rejected {
                                    reason: None,
                                    message: format!(
                                        "a commit of {size} bytes is over the {limit} bytes one \
                                         message may carry: not supported yet"
                                    ),
                                },
                            },
                            global: false,
                        });
                        }
                        _ => kept.push((commit, push)),
                    }
                }
                (commits, pushes) = kept.into_iter().unzip();
            }
            // A commit with a read through a branch view is checked against
            // that view only by an upstream that negotiated it (jazz#5806). It
            // is made like any serializable commit, offline too, and decided
            // here, when a link is up: one without the feature (an older
            // server) would check it as a root read, against other rows, so
            // it is refused, for good, as a rejected fate.
            let features = client
                .port
                .transport
                .borrow()
                .as_ref()
                .map_or(crate::wire::FEATURE_NONE, |transport| {
                    transport.borrow().features()
                });
            if features & crate::wire::FEATURE_SERIALIZABLE_BRANCH_READS == 0 {
                let mut kept = Vec::with_capacity(commits.len());
                for (commit, push) in commits.into_iter().zip(pushes) {
                    match &commit {
                        SyncMessage::Commit { id, kind, .. } if kind.reads_branch_views() => {
                            client.refused.push(SyncMessage::Fate {
                                id: *id,
                                outcome: Outcome::Refused {
                                    through: client.known,
                                    error: WireError::Rejected {
                                        reason: None,
                                        message: "a serializable transaction that read through a \
                                              branch view: not supported yet by this server"
                                            .to_owned(),
                                    },
                                },
                                global: false,
                            });
                        }
                        _ => kept.push((commit, push)),
                    }
                }
                (commits, pushes) = kept.into_iter().unzip();
            }
            // A read or commit with a text prefix/suffix predicate is sent
            // only to an upstream that negotiated it: an older server cannot
            // decode it and would drop the whole link. Otherwise it is refused
            // here, for good, as one read's error or a rejected fate.
            if features & crate::wire::FEATURE_TEXT_AFFIX_PREDICATES == 0 {
                const UNSUPPORTED: &str =
                    "a starts/ends-with predicate: not supported yet by this server";
                reads.retain(|message| match message {
                    SyncMessage::Read { id, query, .. } if query.uses_text_affix() => {
                        client.refused.push(SyncMessage::Refused {
                            id: *id,
                            code: ErrorCode::Query,
                            message: UNSUPPORTED.to_owned(),
                        });
                        false
                    }
                    _ => true,
                });
                let mut kept = Vec::with_capacity(commits.len());
                for (commit, push) in commits.into_iter().zip(pushes) {
                    match &commit {
                        SyncMessage::Commit { id, kind, .. } if kind.reads_text_affix() => {
                            client.refused.push(SyncMessage::Fate {
                                id: *id,
                                outcome: Outcome::Refused {
                                    through: client.known,
                                    error: WireError::Rejected {
                                        reason: None,
                                        message: UNSUPPORTED.to_owned(),
                                    },
                                },
                                global: false,
                            });
                        }
                        _ => kept.push((commit, push)),
                    }
                }
                (commits, pushes) = kept.into_iter().unzip();
            }
            for commit in &commits {
                client.sent.record(commit);
            }
            // A commit names tables and columns by stored names, whichever
            // version wrote it, so no version travels with it. One naming
            // what the server does not hold was written under a version it
            // never deployed, and is refused (INV-SYNC-52).
            for (commit, (hashes, nodes)) in commits.into_iter().zip(pushes) {
                if let SyncMessage::Commit { id, .. } = &commit {
                    let local = client.local_tx(id);
                    if let Some(tx) = local
                        && !hashes.is_empty()
                    {
                        client.pushed.insert(tx, hashes);
                    }
                    // This store's own upload starts over on this link.
                    let own = local.filter(|_| *id.node.as_bytes() == client.node);
                    if let Some(tx) = own
                        && let Some(upload) = client.uploads.get_mut(&tx)
                    {
                        // Progress counts logical bytes, so the total
                        // stays the values' length: what this link need
                        // not push (held already, or repeated) counts as
                        // done from the start.
                        let left: u64 = nodes.iter().map(|node| node.size).sum();
                        upload.planned = Some(upload.estimate.max(left));
                        upload.done = upload.estimate.saturating_sub(left);
                        client.uploads_changed.insert(tx);
                    }
                    if !nodes.is_empty() {
                        // Started on an earlier link: ask what the server
                        // still holds before pushing it again.
                        let mut asks = VecDeque::new();
                        if client.attempted.contains(id)
                            && features & crate::wire::FEATURE_CHUNK_RESUME != 0
                        {
                            for part in nodes.chunks(HELD_CHUNKS_HASHES) {
                                let ask = client.next_ask;
                                client.next_ask += 1;
                                client.asks.insert(ask, *id);
                                asks.push_back((
                                    ask,
                                    part.iter().map(|node| node.request.object_hash).collect(),
                                ));
                            }
                        }
                        client.pushing.insert(
                            *id,
                            PushJob {
                                tx: own,
                                nodes: nodes.into(),
                                ready: None,
                                asks,
                                asked: HashMap::new(),
                            },
                        );
                    }
                }
                out.push(commit);
            }
            if hold {
                // Reads stay behind the commits they follow (INV-SYNC-49).
                client.port.queues.outbox.borrow_mut().splice(0..0, reads);
            } else {
                out.extend(reads);
            }
            // A full outbound queue keeps the rest, in order, for the flush its
            // drain wakes.
            let Some(transport) = client.port.transport.borrow().clone() else {
                return Ok(());
            };
            let connection = client.connection;
            // A commit's push reads the store as it goes: no borrow of the
            // client is held across it.
            (out, transport, connection)
        };
        let mut out = out.into_iter();
        while let Some(message) = out.next() {
            if !inner.client().expect("client").port.connected() {
                return Ok(());
            }
            // A commit's large-value nodes go out ahead of it. While some
            // are left, the commit and what follows it wait in the outbox
            // for the flush the queue's drain (or the node's arrival)
            // wakes.
            if let SyncMessage::Commit { id, .. } = &message
                && !inner.push_ahead(id, &transport).await?
            {
                let client = inner.client().expect("client");
                let mut held: Vec<SyncMessage> = std::iter::once(message).chain(out).collect();
                held.append(&mut client.port.queues.outbox.borrow_mut());
                client.port.queues.outbox.replace(held);
                break;
            }
            let client = &mut *inner.client_mut().expect("client");
            match transport.borrow_mut().send(message.clone()) {
                Ok(()) => {
                    log_message("client→upstream", &message);
                    if let SyncMessage::Read {
                        id,
                        span: ReadSpan::Live,
                        ..
                    } = &message
                        && let Some(live) = client.reads.get_mut(id).and_then(ActiveRead::live_mut)
                    {
                        live.link.sent(connection);
                    }
                }
                Err(TransportError::Backpressure) => {
                    let mut held: Vec<SyncMessage> = std::iter::once(message).chain(out).collect();
                    held.append(&mut client.port.queues.outbox.borrow_mut());
                    client.port.queues.outbox.replace(held);
                    break;
                }
                Err(e) => return Err(Error::new(ErrorCode::Storage, format!("{e:?}"))),
            }
        }
        // With nothing new to send, the rest of a split message still goes
        // out as the queue drains.
        let client = inner.client().expect("client");
        if !client.port.connected() {
            return Ok(());
        }
        match transport.borrow_mut().flush() {
            Ok(()) | Err(TransportError::Backpressure) => {}
            Err(e) => return Err(Error::new(ErrorCode::Storage, format!("{e:?}"))),
        }
        if had_batch && !client.port.queues.owes() {
            let batch = &client.port.queues.send_batch;
            batch.set(batch.get().wrapping_add(1));
        }
        Ok(())
    }

    /// Push a settled marker to subscriptions whose remote answered without
    /// changing their rows.
    fn flush_settled(&self) {
        self.inner
            .without_overlay()
            .fan
            .borrow_mut()
            .flush_settled();
    }

    /// Restore overlaid rows to their upstream baselines and replay the
    /// pending transactions, in order, over them: every overlaid row, or,
    /// with `changed`, the rows whose baseline, pending commits or (for a
    /// write through a branch view) base branch changed, and the rows
    /// linked to them by a pending commit ([`PendingQueue::linked`]). A
    /// replay writes only the rows its commit wrote and reads only other
    /// branches of them, so a row no replayed commit writes, whose
    /// baseline and base branches stayed, would come out of the replay as
    /// it went in (but for its local `$updatedAt` stamp): leaving it keeps
    /// settling a write proportional to the rows it touches, not to every
    /// write still pending.
    async fn rebase(
        &self,
        changed: Option<HashSet<RowKey>>,
        retention: Option<&BTreeSet<String>>,
    ) -> Result<(), Error> {
        let inner = self.inner.without_overlay();
        let (baseline, mut pending) = {
            let Some(mut client) = inner.client_mut() else {
                return Ok(());
            };
            let scope = changed.map(|changed| client.pending.borrow().linked(changed));
            let baseline: HashMap<RowKey, Option<Image>> = match &scope {
                None => std::mem::take(&mut client.baselines),
                Some(rows) => rows
                    .iter()
                    .filter_map(|row| Some((row.clone(), client.baselines.remove(row)?)))
                    .collect(),
            };
            let pending: Vec<(Order, u64, Vec<StagedOp>, Vec<RowKey>)> = {
                let queue = client.pending.borrow();
                let replaying: Vec<&Pending> = match &scope {
                    None => queue.iter().collect(),
                    Some(rows) => queue.writing(rows).collect(),
                };
                // Unsettled versions order last-writer-wins by their commits'
                // `Order` (SPEC 8 §8.13): the pending commits replay in it, and one
                // replays on a row only over an upstream's unsettled version that
                // orders before it. Later, that version is the one the row shows.
                replaying
                    .into_iter()
                    .map(|p| (p.order(), p.tx, p.ops.clone(), p.rows.clone()))
                    .collect()
            };
            (baseline, pending)
        };
        pending.sort_by_key(|(order, ..)| *order);
        // Each branch of a row an upstream's unsettled version is on, at
        // that version's order: a branch is ordered on its own.
        let outranked: HashMap<&RowKey, Order> = baseline
            .iter()
            .filter_map(|(key, image)| Some((key, image.as_ref()?.written?)))
            .collect();
        let keep: BTreeSet<RowKey> = pending
            .iter()
            .flat_map(|(.., rows)| rows.iter().cloned())
            .collect();
        for ((table, row, key), image) in &baseline {
            match image {
                Some(image) => {
                    let at = image.at;
                    inner.drop_row(table, *row, key, at).await?;
                    inner.put_image(image, false).await?;
                }
                None => inner.drop_row(table, *row, key, Pos::default()).await?,
            }
        }
        // Pending ops name tables and columns by stored names, whichever
        // version wrote them: they replay under the stored view, so what a
        // view wrote that the current version lacks stays visible through
        // that view, and nothing is renamed across an upgrade.
        let view = inner.stored_view();
        let active_schema = view;
        self.inner
            .replayed_commits
            .set(self.inner.replayed_commits.get() + pending.len() as u64);
        let conn = inner.conn.clone();
        for (order, tx, ops, rows) in pending {
            // A commit that fails to replay is undone and skipped; only a
            // savepoint that cannot open or close stops the replay.
            conn.db_scope_then("replay", async || {
                inner.merging.set(true);
                // The branches this commit wrote that an upstream's later
                // version holds: there, that version shows.
                let under: Vec<&RowKey> = rows
                    .iter()
                    .filter(|key| outranked.get(key).is_some_and(|&later| later >= order))
                    .collect();
                // An op is left out where every branch it wrote is held so; one
                // that also wrote a branch that is not applies, and the held
                // branches are put back after the commit replays.
                let shown = |op: &StagedOp| {
                    op.row().is_none_or(|row| {
                        let table = op.table();
                        let mut wrote = rows
                            .iter()
                            .filter(|(t, r, _)| t == table && *r == row)
                            .peekable();
                        wrote.peek().is_none() || wrote.any(|key| !under.contains(&key))
                    })
                };
                let replayed: Result<(), Error> = (async {
                    for op in ops.iter().filter(|op| shown(op)) {
                        let prepared =
                            inner.admit_stored_write(active_schema.clone(), op.clone())?;
                        match inner.apply(&prepared, tx, retention).await {
                            // A part of a cross-shard commit that landed before its fate
                            // (another shard answered first) already holds its row. The
                            // writer's version overlays that baseline as it overlays any
                            // other, until the fate: the whole commit still shows as its
                            // writer's. Another writer's version of the same row id lands
                            // here the same way and is overlaid alike: the conflicting
                            // insert is refused upstream, and the fate drops the whole
                            // commit, which uncovers theirs.
                            Err(error) if error.reason == Some(Reason::RowAlreadyExists) => {
                                let StagedOp::Insert(table, _, opts) = op else {
                                    return Err(error);
                                };
                                let landed = baseline.iter().find_map(|((t, row, key), image)| {
                                    let image = image.as_ref()?;
                                    (t == table && Some(*row) == opts.row_id)
                                        .then_some((row, key, image))
                                });
                                let Some((row, key, image)) = landed else {
                                    return Err(error);
                                };
                                let at = image.at;
                                inner.drop_row(table, *row, key, at).await?;
                                inner.apply(&prepared, tx, retention).await.map(drop)
                            }
                            other => other.map(drop),
                        }?;
                    }
                    for key @ (table, row, branch) in &under {
                        let Some(Some(image)) = baseline.get(*key) else {
                            continue;
                        };
                        if inner
                            .current_image(table, *row, branch)
                            .await?
                            .map(|i| i.at)
                            != Some(image.at)
                        {
                            inner.drop_row(table, *row, branch, image.at).await?;
                            inner.put_image(image, false).await?;
                        }
                    }
                    Ok(())
                })
                .await;
                inner.merging.set(false);
                match replayed {
                    Ok(()) => Scoped::Keep(()),
                    Err(_) => Scoped::Undo(()),
                }
            })
            .await?;
        }
        let client = &mut *inner.client_mut().expect("client");
        client
            .baselines
            .extend(baseline.into_iter().filter(|(row, _)| keep.contains(row)));
        Ok(())
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// A stranded replica (see [`stranded`]) has no upstream to answer a
    /// `Remote` read: its rows at the authority's positions are its own,
    /// never confirmed (INV-SYNC-51). A local-first read serves its store.
    pub(crate) fn check_not_stranded(&self) -> Result<(), Error> {
        match self.client() {
            Some(client) if client.stranded => Err(stranded()),
            _ => Ok(()),
        }
    }

    /// Whether any stored table holds a row or a version of one: on a
    /// store that is not a replica, only its own commits put them there.
    async fn holds_rows(&self) -> Result<bool, Error> {
        for stored in self.physical().tables.keys() {
            for table in [stored.clone(), format!("{stored}__h")] {
                let sql = format!("SELECT EXISTS (SELECT 1 FROM {})", quote(&table));
                let any: bool = self
                    .conn
                    .query_row(&sql, [], |r| r.get(0))
                    .await
                    .map_err(storage)?;
                if any {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// The upstream sent what this store cannot follow (a catalogue it
    /// cannot mirror): drop the link, and fail every remote read with
    /// `error` until the next connection answers it afresh.
    /// Why this store may not use its upstream link: its app declares an
    /// encrypted text column and the link did not negotiate
    /// `FEATURE_ENCRYPTED_TEXT_MERGE`. `None` when it may, or when no link
    /// is up.
    fn lacks_text_merges(&self) -> Option<Error> {
        let features = {
            let client = self.client()?;
            if !client.port.connected() {
                return None;
            }
            let transport = client.port.transport.borrow();
            let transport = transport.as_ref()?;
            transport.borrow().features()
        };
        if features & crate::wire::FEATURE_ENCRYPTED_TEXT_MERGE != 0 {
            return None;
        }
        let owner = self.owner();
        let column = owner.tables.values().find_map(|table| {
            table
                .columns
                .iter()
                .find(|column| super::text_marks::sealed_text(column))
                .map(|column| format!("{}.{}", table.name, column.name))
        })?;
        Some(Error::new(
            ErrorCode::Protocol,
            format!(
                "this app's encrypted text column {column} needs a server that supports \
                 encrypted text merges; this one does not: upgrade the server"
            ),
        ))
    }

    fn refuse_upstream(&self, error: Error) {
        self.detach_upstream();
        if let Some(mut client) = self.client_mut() {
            client.port.refusal.replace(Some(error.clone()));
            for remote in client.reads.values_mut().filter_map(ActiveRead::live_mut) {
                remote.refuse_link(error.clone());
            }
        }
    }

    /// After uploads settled: rows sessions were shipped at an unsettled
    /// version that is no longer current here ship again as they are now,
    /// accepted or evicted (see [`Session::unsettled`]).
    async fn reconcile_unsettled(&self) -> Result<(), Error> {
        let count = self.sessions.borrow().len();
        for index in 0..count {
            if !self.sessions.borrow()[index].open
                || self.sessions.borrow()[index].unsettled.is_empty()
            {
                continue;
            }
            let rows = std::mem::take(&mut self.sessions.borrow_mut()[index].unsettled);
            let mut still = BTreeMap::new();
            let mut moved = Vec::new();
            for ((table, row, key), shipped) in rows {
                let current = self
                    .current_image(&table, row, &key)
                    .await?
                    .map(|image| image.at)
                    .filter(|at| !at.accepted());
                if current != Some(shipped) {
                    moved.push((table.clone(), row, key.clone()));
                }
                // Shipped again below while still unsettled: tracked anew.
                if let Some(current) = current {
                    still.insert((table, row, key), current);
                }
            }
            let session = &mut self.sessions.borrow_mut()[index];
            session.unsettled = still;
            session.touched.extend(moved);
        }
        Ok(())
    }

    /// Drop the upstream link: reads stop waiting, writes queue.
    fn detach_upstream(&self) {
        let Some(mut client) = self.client_mut() else {
            return;
        };
        client.port.transport.take();
        client.clear_once_requests();
        client.touch_uploads();
        // What the authority deployed is known again once the next
        // upstream sends its catalogue.
        client.catalogued = false;
        client.context = None;
        let mut link = client.hint.get();
        link.detached = true;
        client.hint.set(link);
        // Nothing is answered on a link that is gone: a first load (one
        // opened meanwhile included) waits for the next upstream's answer,
        // and whose answer that is (global or not), the next upstream says.
        // What each read holds stands until it says, and what subscribers
        // were last confirmed stands meanwhile (the last known).
        client.reset_reads(None);
    }

    /// Sends sessions the Global fates this relay held (see [`HeldFate`])
    /// that its position now covers, or all of them once no later
    /// position can come; the serving half runs again for them this tick.
    fn release_held_fates(&self) {
        let released = {
            let Some(mut client) = self.client_mut() else {
                return;
            };
            let client = &mut *client;
            if client.held_fates.is_empty() {
                return;
            }
            let (keep, released): (Vec<_>, Vec<_>) = std::mem::take(&mut client.held_fates)
                .into_iter()
                .partition(|held| client.holds_fates(held.at));
            client.held_fates = keep;
            client.relay_ready |= !released.is_empty();
            released
        };
        let mut sessions = self.sessions.borrow_mut();
        for held in released {
            // A session that went away took its held fates with it
            // (`forget_relayed`).
            let Some(session) = sessions.get_mut(held.session).filter(|s| s.open) else {
                continue;
            };
            session.committed.extend(held.committed);
            session.touched.extend(held.touched);
            session.echoes.extend(held.echoes);
            session.outbox.push(held.fate);
        }
    }

    /// Session `index` closed: what this relay owed it is dropped, so a
    /// later session in its slot is not handed it.
    fn forget_relayed(&self, index: usize) {
        let Some(mut client) = self.client_mut() else {
            return;
        };
        let client = &mut *client;
        client.held_fates.retain(|held| held.session != index);
        let answers = &mut client.answers;
        let reads = &mut client.reads;
        client.relayed_fetches.retain(|fetch| {
            let keep = fetch.session != index;
            if !keep {
                answers.remove(&fetch.upstream);
                reads.remove(&fetch.upstream);
            }
            keep
        });
        let mut queue = client.pending.borrow_mut();
        for sessions in queue.relayed_fates.values_mut() {
            sessions.retain(|(session, _, _)| *session != index);
        }
        queue
            .relayed_fates
            .retain(|_, sessions| !sessions.is_empty());
    }

    /// Session `index`'s relayed reads that are ready to serve from this
    /// store: the upstream answered, or a first-load wait ran out or can no
    /// longer be answered. A refusal goes to the session as its own.
    /// The pulls a relay parked for session `index` whose nodes it now
    /// holds, or that its upstream cannot answer: they are answered again.
    async fn parked_pulls_ready(&self, index: usize) -> Result<Option<Vec<WirePull>>, Error> {
        let parked = std::mem::take(&mut self.sessions.borrow_mut()[index].parked_pulls);
        if parked.is_empty() {
            return Ok(None);
        }
        let connected = self.client().is_some_and(|client| client.port.connected());
        let mut ready = Vec::new();
        let mut kept = Vec::new();
        for pull in parked {
            let mut settled = true;
            for hash in &pull.nodes {
                let unavailable = self.client().is_some_and(|client| {
                    client
                        .port
                        .queues
                        .unavailable
                        .borrow()
                        .contains(&ChunkRequest { object_hash: *hash })
                });
                if connected
                    && !unavailable
                    && crate::large::node(&self.conn, hash).await?.is_none()
                {
                    settled = false;
                    break;
                }
            }
            if settled {
                ready.push(pull)
            } else {
                kept.push(pull)
            }
        }
        self.sessions.borrow_mut()[index].parked_pulls = kept;
        Ok((!ready.is_empty()).then_some(ready))
    }

    fn relayed_fetches_ready(&self, index: usize) -> (Vec<SyncMessage>, Vec<RelayedAnswer>) {
        let Some(mut client) = self.client_mut() else {
            return (Vec::new(), Vec::new());
        };
        let mut answers = Vec::new();
        let mut listings = Vec::new();
        let can_wait = may_wait(client.hint.get());
        let now = Instant::now();
        let mut ready = Vec::new();
        let mut refused = Vec::new();
        let mut kept = Vec::new();
        // A link this store refused answers nothing: a Remote read that
        // would wait for it fails with why, as this store's own would.
        let refused_link = client.refused_link();
        for fetch in std::mem::take(&mut client.relayed_fetches) {
            if let (true, true, Some(error), SyncMessage::Read { id, .. }) = (
                fetch.session == index,
                fetch.strict,
                &refused_link,
                &fetch.message,
            ) {
                client.forget_once(fetch.upstream);
                refused.push(SyncMessage::Refused {
                    id: *id,
                    code: error.code,
                    message: error.message.clone(),
                });
                continue;
            }
            // An answer whose left-out rows are owed whole is served once
            // they arrived.
            let answered = matches!(client.answers.get(&fetch.upstream), Some(Some(_)))
                && !client.owes(fetch.upstream);
            let given_up =
                !fetch.strict && (!can_wait || fetch.until.is_some_and(|until| now >= until));
            if fetch.session != index || !answered && !given_up {
                kept.push(fetch);
                continue;
            }
            let answer = client.answers.remove(&fetch.upstream).flatten();
            client.owed.remove(&fetch.upstream);
            let SyncMessage::Read { id, .. } = &fetch.message else {
                continue;
            };
            match answer {
                Some(Err(error)) => refused.push(SyncMessage::Refused {
                    id: *id,
                    code: error.code,
                    message: error.message,
                }),
                Some(Ok((through, listed))) => {
                    if let SyncMessage::Read {
                        query,
                        binding,
                        include_deleted,
                        view,
                        span: ReadSpan::Once { .. },
                        ..
                    } = &fetch.ask
                    {
                        if admits_by_other_rows(query) {
                            listings.push((*id, through.seq, listed));
                        } else {
                            answers.push((
                                (**query).clone(),
                                binding.clone(),
                                *include_deleted,
                                (**view).clone(),
                                listed,
                                through.seq,
                            ));
                        }
                    }
                    ready.push((*id, fetch.message));
                }
                None => ready.push((*id, fetch.message)),
            }
        }
        if kept.iter().any(|fetch| !fetch.strict) {
            if let Some(next) = kept
                .iter()
                .filter(|fetch| !fetch.strict)
                .filter_map(|fetch| fetch.until)
                .min()
            {
                self.wakes.wake_at(next);
            }
            self.wakes.note_link(client.hint.get());
        }
        client.relayed_fetches = kept;
        let session = &mut self.sessions.borrow_mut()[index];
        session.outbox.extend(refused);
        for (id, through, listed) in listings {
            session.fetched_listed.insert(id, (through, listed));
        }
        let ready = ready
            .into_iter()
            .map(|(id, message)| {
                session.fetched_upstream.insert(id);
                message
            })
            .collect();
        (ready, answers)
    }

    /// Session `index`'s relayed Remote live reads whose upstream read
    /// this store refused (see [`Store::refuse_upstream`]) are refused to
    /// the session with that error and its code, as this store's own
    /// remote reads are (SPEC 8 §8.10): those opened before the refusal and
    /// after it, each once per refusal. Nothing else can answer them.
    /// A LocalFirst read is not: the session reads this store as its local
    /// view, which serves it as when there is no server.
    fn relayed_refusals(&self, index: usize) {
        let Some(client) = self.client() else {
            return;
        };
        // A new link not yet past its `Welcome` has not said whether this
        // store can follow it: a read attached meanwhile carries the last
        // link's catalogue refusal (`uncatalogued`), which the session is
        // not told unless the new link refuses too.
        if client.refused_link().is_none() && client.uncatalogued.is_some() {
            return;
        }
        let session = &mut self.sessions.borrow_mut()[index];
        for (&id, settle) in session.settles.iter_mut().filter(|(_, s)| s.remote) {
            let refusal = client
                .live_reads
                .get(&settle.key)
                .and_then(|read| client.reads.get(read))
                .and_then(ActiveRead::live)
                .and_then(|live| live.link.refusal().cloned());
            match refusal {
                Some(error) if !settle.refused => {
                    settle.refused = true;
                    session.outbox.push(SyncMessage::Refused {
                        id,
                        code: error.code,
                        message: error.message,
                    });
                }
                Some(_) => {}
                None => settle.refused = false,
            }
        }
    }

    /// The identity whose policies govern session `index`'s reads and
    /// writes. `None` for a trusted link (the system), and for a replica's
    /// own identity: its foregrounds (a browser worker's tabs) read and
    /// write its store as it does itself, and the authority checks what it
    /// uploads.
    pub(crate) fn session_policy(&self, index: usize) -> Option<AuthorSubject> {
        let identity = self.sessions.borrow()[index].identity;
        let own = self.client().is_some() && identity == self.identity.author;
        (identity != AuthorSubject::SYSTEM && !own).then_some(identity)
    }

    /// What session `index`'s reads are evaluated under besides its
    /// identity: the permissions bundle it is pinned to and the claims its
    /// policies read, as one digest (`None` for a session with neither).
    /// The server names it in the session's `Welcome`, the client stamps
    /// each result it settles with it, and a read resumes only from a
    /// result settled under the same one ([`Since::context`]).
    pub(crate) fn read_context(&self, index: usize) -> Option<[u8; 32]> {
        let session = &self.sessions.borrow()[index];
        read_context_of(session.bundle, &session.claims)
    }

    /// The schema and policies a result session `index` settled under
    /// `context` was read by, when `context` is not the session's now but
    /// names another published bundle with the session's claims (see
    /// [`Then`]): the session's version, governed by that bundle's
    /// policies. `None` when no bundle matches (the claims changed, or the
    /// result was read unpinned).
    pub(crate) async fn settled_view(
        &self,
        index: usize,
        context: [u8; 32],
    ) -> Result<Option<(Rc<Schema>, Rc<Schema>)>, Error> {
        let (bundle, claims, version) = {
            let session = &self.sessions.borrow()[index];
            (session.bundle, session.claims.clone(), session.version)
        };
        // Only a pinned session moves between bundles.
        let Some(bundle) = bundle else {
            return Ok(None);
        };
        // A cached bundle still has to name `context` with this session's
        // own claims, as a scan would find it.
        let known = self
            .settled_bundles
            .borrow()
            .get(&context)
            .copied()
            .filter(|old| read_context_of(Some(*old), &claims) == Some(context));
        let found = match known {
            Some(old) => Some(old),
            None => crate::catalogue::bundle_ids(&self.conn)
                .await?
                .into_iter()
                .find(|old| read_context_of(Some(*old), &claims) == Some(context)),
        };
        let Some(old) = found.filter(|old| *old != bundle) else {
            return Ok(None);
        };
        self.settled_bundles.borrow_mut().insert(context, old);
        let (Some((written, _)), Some((_, governing))) =
            (self.bundle(&bundle).await?, self.bundle(&old).await?)
        else {
            return Ok(None);
        };
        // Named as the session reads now (its declared version, else its
        // bundle's write version), governed by the old bundle's policies.
        Ok(self
            .governed_by(version.unwrap_or(written), governing.clone())
            .map(|view| (view, governing)))
    }

    /// The schema whose policies govern session `index`: its bundle's,
    /// else the current schema's.
    pub(crate) fn session_policies(&self, index: usize) -> Rc<Schema> {
        self.sessions.borrow()[index]
            .bundle
            .and_then(|bundle| self.bundles.borrow().get(&bundle).cloned())
            .map_or_else(|| self.owner(), |(_, governing)| governing.clone())
    }

    /// `view` governed by session `index`'s policies: unchanged unless the
    /// session is pinned to a bundle, whose policies then replace its own.
    /// The stored view a session's commits apply under: its enum cells
    /// checked by the variants of the version the session writes under
    /// ([`Schema::with_enum_variants_of`]), governed by its bundle's
    /// policies when it is pinned to one. A session without a version (a
    /// trusted link) goes by the current schema's variants. Built once per
    /// bundle and version for each stored view: every session on them
    /// shares it.
    pub(crate) async fn session_stored_view(&self, index: usize) -> Rc<Schema> {
        let stored = self.stored_view();
        let Some(version) = self.written_version(index) else {
            return self.governed_view(&stored, index);
        };
        let key = (self.sessions.borrow()[index].bundle, version);
        if let Some((built, view)) = self.version_stored_views.borrow().get(&key)
            && Rc::ptr_eq(built, &stored)
        {
            return view.clone();
        }
        let overlaid = match self.session_schema(index).await {
            Some(schema) => stored
                .with_enum_variants_of(&schema)
                .map_or_else(|| stored.clone(), Rc::new),
            None => stored.clone(),
        };
        let view = self.governed_view(&overlaid, index);
        self.version_stored_views
            .borrow_mut()
            .insert(key, (stored, view.clone()));
        view
    }

    pub(crate) fn governed_view(&self, view: &Rc<Schema>, index: usize) -> Rc<Schema> {
        let Some(bundle) = self.sessions.borrow()[index].bundle else {
            return view.clone();
        };
        let bindings = self.bundles.borrow();
        let Some((_, governing)) = bindings.get(&bundle) else {
            return view.clone();
        };
        let mut cache = self.bundle_views.borrow_mut();
        if let Some((built, governed)) = cache.get(&bundle)
            && Rc::ptr_eq(built, view)
        {
            return governed.clone();
        }
        let governed = Rc::new((**view).clone().with_policies_of(governing.clone()));
        cache.insert(bundle, (view.clone(), governed.clone()));
        governed
    }

    /// Refuse a trusted link that acts for a user (`who` is a session it
    /// vouches for) while unpinned on a store that serves bundles: nothing
    /// deploys this store's own permissions any more, so that user would be
    /// checked by permissions no deployment chose. A backend pins its link
    /// to the bundle it deployed (createJazz does).
    async fn check_acts_pinned(
        &self,
        index: usize,
        policy: Option<AuthorSubject>,
        who: Who,
    ) -> Result<(), Error> {
        if policy.is_none()
            && matches!(who, Who::Session(_))
            && self.sessions.borrow()[index].bundle.is_none()
            && (self.pins_required.get() || crate::catalogue::serves_bundles(&self.conn).await?)
        {
            return Err(Error::new(
                ErrorCode::WriteRejected,
                "an unpinned backend link cannot act for a user: pin the link to the \
                 bundle the backend deployed",
            ));
        }
        Ok(())
    }

    /// Whether session `index` declared a schema version this store has
    /// not admitted.
    fn session_unadmitted(&self, index: usize) -> bool {
        self.sessions.borrow()[index]
            .version
            .is_some_and(|version| !self.deployed(version))
    }

    /// Whether this store holds every stored table and column `ops`
    /// name: otherwise they were written under a version it has not
    /// deployed.
    fn holds_names(&self, ops: &[WireOp]) -> bool {
        let view = self.stored_view();
        ops.iter().all(|op| {
            let Ok(table) = view.table(op.table()) else {
                return false;
            };
            let cells = match &op.write {
                WireWrite::Insert { cells, .. }
                | WireWrite::Update { cells, .. }
                | WireWrite::Upsert { cells, .. }
                | WireWrite::Restore {
                    cells: Some(cells), ..
                } => Some(cells),
                _ => None,
            };
            let created = match &op.write {
                WireWrite::Upsert { created, .. } => Some(created),
                _ => None,
            };
            cells
                .into_iter()
                .chain(created)
                .flat_map(|cells| cells.keys())
                .all(|name| name.starts_with('$') || table.has_column(name))
        })
    }

    /// `message` (about a replicated write, which names tables and
    /// columns by stored names) with each stored name the current schema
    /// gives another name spelled by that name, so it reads as the app's.
    pub(crate) fn by_current_names(&self, message: &str) -> String {
        let mut message = message.to_owned();
        for table in self.owner().tables.values() {
            let names = std::iter::once((&table.stored, &table.name))
                .chain(table.columns.iter().map(|c| (&c.stored, &c.name)));
            for (stored, name) in names {
                if stored != name && message.contains(stored.as_str()) {
                    message = replace_name(&message, stored, name);
                }
            }
        }
        message
    }

    /// The schema version session `index` writes under: the one it
    /// declared, else its bundle's write version (`None`: the owner's).
    pub(crate) fn written_version(&self, index: usize) -> Option<crate::ids::SchemaVersionId> {
        let session = &self.sessions.borrow()[index];
        session.version.or_else(|| {
            session
                .bundle
                .and_then(|bundle| self.bundles.borrow().get(&bundle).cloned())
                .map(|(version, _)| version)
        })
    }

    /// Whether this store admitted schema `version`.
    fn deployed(&self, version: crate::ids::SchemaVersionId) -> bool {
        version == self.owner_version.get() || self.admitted().iter().any(|(id, _)| *id == version)
    }

    /// Whether this store knows every version the authority deployed: it
    /// is the authority (it has no upstream), or its upstream sent its
    /// catalogue on this connection.
    /// A store with no upstream link is the top of its tree: a worker
    /// that will sync becomes a replica (or is given a link hint) before
    /// its tabs write.
    fn knows_deployed(&self) -> bool {
        self.client()
            .is_none_or(|client| client.catalogued && client.port.connected())
    }

    /// Refuse each commit in `held`, messages of session `index` in the
    /// order it sent them, that it wrote under a version this store has
    /// not admitted, once it knows every version the authority deployed
    /// (INV-SYNC-52).
    fn refuse_undeployed(&self, index: usize, held: &mut VecDeque<SyncMessage>) {
        if !self.knows_deployed() {
            return;
        }
        let version = self.sessions.borrow()[index].version;
        let mut refused = Vec::new();
        held.retain(|message| match message {
            SyncMessage::Commit { id, .. } if version.is_some_and(|v| !self.deployed(v)) => {
                refused.push(*id);
                false
            }
            _ => true,
        });
        for id in refused {
            self.refuse_undeployed_commit(index, id);
        }
    }

    /// Answer session `index`'s commit `id`, written under a version this
    /// store has not admitted, with its refusal.
    fn refuse_undeployed_commit(&self, index: usize, id: TxId) {
        let through = self.served_through();
        self.sessions.borrow_mut()[index]
            .outbox
            .push(SyncMessage::Fate {
                id,
                outcome: Outcome::Refused {
                    through,
                    error: wire_error(&schema_version_not_deployed()),
                },
                global: true,
            });
    }

    /// The schema session `index` reads and writes by, governed by the
    /// policies of the bundle it is pinned to, else by the current
    /// schema's. A declared version pins its subscriptions even while it is
    /// the current one, so they keep reading by its names after a newer
    /// version becomes current; a pinned session that declares none reads
    /// by its bundle's write schema.
    pub(crate) async fn session_schema(&self, index: usize) -> Option<Rc<Schema>> {
        let bundle = self.sessions.borrow()[index].bundle;
        if let Some(bundle) = bundle {
            if let Some((_, schema)) = &self.sessions.borrow()[index].schema {
                return Some(schema.clone());
            }
            // Accepting the session resolved it; a bundle resolves alike
            // for the store's life (its rows and versions are immutable).
            let (written, governing) = self.bundle(&bundle).await.ok().flatten()?;
            let version = self.sessions.borrow()[index].version.unwrap_or(written);
            let schema = self.governed_by(version, governing.clone())?;
            self.sessions.borrow_mut()[index].schema = Some((governing, schema.clone()));
            return Some(schema);
        }
        let version = self.sessions.borrow()[index].version?;
        if let Some((owner, schema)) = &self.sessions.borrow()[index].schema
            && Rc::ptr_eq(owner, &self.owner())
        {
            return Some(schema.clone());
        }
        let schema = self.governed(version)?;
        self.sessions.borrow_mut()[index].schema = Some((self.owner(), schema.clone()));
        Some(schema)
    }

    /// Admitted `version` under its stored names, governed by the current
    /// schema's policies.
    pub(crate) fn governed(&self, version: crate::ids::SchemaVersionId) -> Option<Rc<Schema>> {
        self.governed_by(version, self.owner())
    }

    /// Admitted `version` governed again by `policies`, a schema that
    /// governed it before a reset: a published bundle's policies are kept
    /// (the schema names its bundle), any other schema's give way to the
    /// current one's.
    pub(crate) fn regoverned(
        &self,
        version: crate::ids::SchemaVersionId,
        policies: &Rc<Schema>,
    ) -> Option<Rc<Schema>> {
        if policies.bundle.is_some() {
            self.governed_by(version, policies.clone())
        } else {
            self.governed(version)
        }
    }

    /// Admitted `version` under its stored names, governed by `policies`'
    /// policies. A published bundle's own write version is the bundle's
    /// structural schema (see `Store::bundle`): its sessions write by its
    /// defaults, whichever schema of that version this store admitted or
    /// opened under.
    pub(crate) fn governed_by(
        &self,
        version: crate::ids::SchemaVersionId,
        policies: Rc<Schema>,
    ) -> Option<Rc<Schema>> {
        // Built once for what it is built from: a thin session resolves its
        // view per request, and building one clones a whole schema.
        let built = GovernedFrom {
            policies,
            names: self.names(),
            admitted: self.admitted(),
            owner: self.owner(),
            owner_version: self.owner_version.get(),
        };
        let key = (version, built.policies.bundle);
        if let Some((from, view)) = self.governed_views.borrow().get(&key)
            && from.same_as(&built)
        {
            return Some(view.clone());
        }
        #[cfg(any(test, feature = "testing"))]
        self.governed_builds.set(self.governed_builds.get() + 1);
        let view = Rc::new(
            if built.policies.bundle.is_some() && built.policies.jazz.version_id() == version {
                (*built.policies)
                    .clone()
                    .with_policies_of(built.policies.clone())
            } else {
                let jazz = if version == built.owner_version {
                    &built.owner.jazz
                } else {
                    &built.admitted.iter().find(|(id, _)| *id == version)?.1
                };
                self.named(jazz).with_policies_of(built.policies.clone())
            },
        );
        let mut cache = self.governed_views.borrow_mut();
        if cache.len() >= GOVERNED_VIEWS_MAX && !cache.contains_key(&key) {
            cache.clear();
        }
        cache.insert(key, (built, view.clone()));
        Some(view)
    }

    /// `image`'s deltas made whole over the versions they name (SPEC
    /// 19.8). False when this replica holds no such version (it evicted
    /// the row, INV-SYNC-14) or not the value a delta was made over.
    async fn receive_deltas(&self, image: &mut Image) -> Result<bool, Error> {
        let row = RowUuid::from_bytes(image.id);
        for (name, cell) in &mut image.cells {
            let Cell::Delta(delta) = cell else {
                continue;
            };
            let Some(base) = self
                .held_version(&image.table, row, &image.key, delta.seq)
                .await?
            else {
                return Ok(false);
            };
            let Some((_, old)) = base.cells.iter().find(|(n, _)| n == name) else {
                return Ok(false);
            };
            let Some(old) = self.large_of(&image.table, name, old).await? else {
                return Ok(false);
            };
            let Some(value) = large_delta::apply(&old, delta) else {
                return Ok(false);
            };
            *cell = Cell::Large(
                jazz_types::large_values::encode_large_value_ref(&value)
                    .map_err(|e| Error::new(ErrorCode::Storage, format!("large value: {e}")))?,
            );
        }
        Ok(true)
    }

    /// The version of a row at `seq` this replica holds settled: the
    /// upstream baseline under its pending writes, or a stored one.
    async fn held_version(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        seq: u64,
    ) -> Result<Option<Image>, Error> {
        {
            let client = self.client().expect("client");
            if let Some(Some(image)) = client.baselines.get(&(table.to_owned(), row, key.to_vec()))
                && image.at == Pos::at(seq)
            {
                return Ok(Some(image.clone()));
            }
        }
        self.version_image(table, row, key, Pos::at(seq)).await
    }

    /// A commit's chunked values that extend the same column's value in
    /// their row's settled image, as deltas over it: each op's cell holds
    /// NULL in its place (SPEC 19.8). The upstream holds every settled
    /// version, as it shipped them. The rest travel as trees, named with
    /// that settled image as their access proof (SPEC 19.4).
    async fn commit_deltas(
        &self,
        ops: &mut [WireOp],
        rows: &[RowKey],
        settled: &HashMap<RowKey, Image>,
    ) -> Result<(), Error> {
        for op in ops.iter_mut() {
            let physical_schema = self.physical();
            let Some(table) = physical_schema.tables.get(op.table()) else {
                continue;
            };
            let (row, cells) = match &mut op.write {
                WireWrite::Insert { row, cells, .. }
                | WireWrite::Update { row, cells, .. }
                | WireWrite::Upsert { row, cells, .. }
                | WireWrite::Restore {
                    row,
                    cells: Some(cells),
                    ..
                } => (RowUuid::from_bytes(*row), cells),
                _ => continue,
            };
            // An op over several branches (a view's) has no one base.
            let mut keys = rows
                .iter()
                .filter(|(stored, written, _)| *stored == table.stored && *written == row);
            let (Some(row_key), None) = (keys.next(), keys.next()) else {
                continue;
            };
            let Some(base) = settled.get(row_key) else {
                continue;
            };
            let mut trees = false;
            for (column, cell) in cells.iter_mut() {
                let (value, depth) = large_delta::unwrap(cell);
                let Value::Large(large) = value else {
                    continue;
                };
                let stored = column.as_str();
                let old = match base.cells.iter().find(|(name, _)| name == stored) {
                    Some((_, old)) => self.large_of(&table.stored, stored, old).await?,
                    None => None,
                };
                let delta = old.and_then(|old| large_delta::extend(base.at.seq, &old, large));
                if let Some(delta) = delta {
                    *value = Value::Nullable(None);
                    op.deltas.push(CellDelta {
                        column: column.clone(),
                        depth,
                        key: row_key.2.clone(),
                        delta,
                    });
                } else {
                    trees = true;
                }
            }
            if trees {
                op.access_proof = Some(AccessProof {
                    key: row_key.2.clone(),
                    seq: base.at.seq,
                });
            }
        }
        Ok(())
    }

    /// Ask the upstream for a row whole: a `ResendWhole` of it, which it
    /// answers with the row whole or its eviction (SPEC 19.8). Until it arrives
    /// this store holds a stale version, so the watermarks that may count
    /// it as held are forgotten and none is stored (see `Client::whole`). `seq`: a version of the row
    /// an own commit produced, which this store must hold too (0 for none).
    /// Ask for each of `rows` whole, in one `ResendWhole`: rows an answer
    /// left out though this store's view of the read admits them
    /// (`evict_unanswered`). Unlike [`Self::ask_whole`], no resume point is
    /// forgotten (jazz#6459): the store still holds each row at a version
    /// the server shipped, as the points that count it say. If the row
    /// changed, the server ships its new version whole; if it is gone for
    /// this reader, its eviction forgets the points that hold it, as any
    /// eviction does. Results still settle no watermark while a row is
    /// owed.
    async fn ask_whole_all(&self, rows: &[WholeRow]) -> Result<(), Error> {
        let client = &mut *self.client_mut().expect("client");
        let asked: Vec<_> = rows
            .iter()
            .filter(|row| {
                let owed = client.whole.entry((*row).clone()).or_default();
                // Not already asked for, in a message still to go out.
                *owed == 0 && !client.port.queues.outbox.borrow().iter().any(|message| {
                    matches!(message, SyncMessage::ResendWhole { rows } if rows.iter().any(
                        |held| held.0 == row.0 && held.1 == row.1 && held.2 == row.2 && held.3 == 0
                    ))
                })
            })
            .map(|(table, id, key)| (table.clone(), *id, key.clone(), 0))
            .collect();
        if !asked.is_empty() {
            client
                .port
                .queues
                .outbox
                .borrow_mut()
                .push(SyncMessage::ResendWhole { rows: asked });
        }
        Ok(())
    }

    async fn ask_whole(&self, (table, id, key): WholeRow, seq: u64) -> Result<(), Error> {
        self.forget_watermarks_holding(&table, &[id]).await?;
        let client = &mut *self.client_mut().expect("client");
        let owed = client
            .whole
            .entry((table.clone(), id, key.clone()))
            .or_default();
        *owed = (*owed).max(seq);
        let asked = client.port.queues.outbox.borrow().iter().any(|message| {
            matches!(message, SyncMessage::ResendWhole { rows } if rows.iter().any(|held| {
                held.0 == table && held.1 == id && held.2 == key && held.3 == seq
            }))
        });
        if !asked {
            client
                .port
                .queues
                .outbox
                .borrow_mut()
                .push(SyncMessage::ResendWhole {
                    rows: vec![(table, id, key, seq)],
                });
        }
        Ok(())
    }

    /// Name the writer of each of this relay's unsettled versions among
    /// `images` by its commit's [`Order`], which a session orders it by.
    async fn mark_written(&self, images: &mut [Image]) -> Result<(), Error> {
        if self.client().is_none() {
            return Ok(());
        }
        for image in images
            .iter_mut()
            .filter(|image| !image.at.accepted() && image.written.is_none())
        {
            let row = RowUuid::from_bytes(image.id);
            image.written = writer_of_bytes(
                &self
                    .current_writer(&image.table, row, &image.key, image.at)
                    .await?,
            )
            .map(|(node, tx)| (image.at.seq, node, tx));
        }
        Ok(())
    }

    /// Drop the pending versions this replica shows of other writers: a
    /// new link may be to another upstream (another identity, or its relay
    /// wiped), which may not hold them, and the one it reaches ships its
    /// own again as it answers the reads. Each such row
    /// goes back to the newest accepted version this replica holds. One
    /// under this replica's own pending writes keeps its baseline: those
    /// writes show over it until they settle, and replay over it till then.
    async fn forget_upstream_band(&self) -> Result<(), Error> {
        let from = band_start(PENDING);
        let tables: Vec<String> = self.physical().tables.keys().cloned().collect();
        for table in &tables {
            let held = self
                .images_where(table, false, "_clock >= ?1", &[&from])
                .await?;
            for image in held {
                let row_key = (
                    table.clone(),
                    RowUuid::from_bytes(image.id),
                    image.key.clone(),
                );
                let overlaid = self
                    .client()
                    .is_some_and(|client| client.baselines.contains_key(&row_key));
                if overlaid || self.own_version(&image) {
                    continue;
                }
                let row = RowUuid::from_bytes(image.id);
                let under = self
                    .images_where(
                        table,
                        true,
                        "id = ?1 AND _branch = ?2 AND _clock >= 0 AND _clock < ?3 ORDER BY _clock DESC LIMIT 1",
                        &[&image.id.to_vec(), &image.key, &from],
                    ).await?
                    .pop();
                self.drop_row(table, row, &image.key, Pos::UNSETTLED)
                    .await?;
                if let Some(under) = under {
                    self.forget_history_version(table, row, &image.key, rank(&under))
                        .await?;
                    self.put_image(&under, false).await?;
                }
            }
        }
        Ok(())
    }

    /// Whether a pending commit writes any branch of `row`'s row.
    fn pending_on_row(&self, row: &RowKey) -> bool {
        self.client()
            .is_some_and(|client| client.pending.borrow().on_id(row).next().is_some())
    }

    async fn receive_image(&self, mut image: Image) -> Result<bool, Error> {
        // An upstream ships accepted versions and unsettled ones, each at
        // the commit HLC it holds the commit at (bounded at its ingest) and
        // named by its writer.
        if image.at.accepted() {
            image.written = None;
        } else {
            let Some((_, node, tx)) = image.written else {
                return Err(unsupported("an unsettled version with no writer"));
            };
            image.written = Some((image.at.seq, node, tx));
            // A write made after this one was seen orders after it.
            self.observe_hlc(image.at.seq);
        }
        let at = rank(&image);
        let row = RowUuid::from_bytes(image.id);
        let overlaid = (image.table.clone(), row, image.key.clone());
        let old = match self.client().expect("client").baselines.get(&overlaid) {
            None => None,
            Some(None) => Some(None),
            Some(Some(old)) => Some(Some(rank(old))),
        };
        if let Some(old) = old {
            match old {
                Some(held) if held == at && image.floor.is_some() => {
                    self.client_mut()
                        .expect("client")
                        .baselines
                        .insert(overlaid, Some(image));
                }
                Some(held) if held >= at && held.0.accepted() => {
                    self.put_image(&image, true).await?;
                    return Ok(false);
                }
                // A relay's older unsettled version (an as-of answer).
                Some(held) if relay_older(held, at) => {
                    if self.non_durable.get() {
                        self.put_image(&image, true).await?;
                    }
                    return Ok(false);
                }
                // The replaced server version stays as history. A relay's
                // unsettled version gives way to a settled one, as the
                // relay's store moved on from it.
                Some(held) => {
                    let relay_newer = !held.0.accepted() && held < at;
                    let older = self
                        .client_mut()
                        .expect("client")
                        .baselines
                        .get_mut(&overlaid)
                        .expect("baseline")
                        .replace(image)
                        .expect("held baseline");
                    if held.0.accepted() || self.non_durable.get() && relay_newer {
                        self.put_image(&older, true).await?;
                    }
                }
                None => {
                    self.client_mut()
                        .expect("client")
                        .baselines
                        .insert(overlaid, Some(image));
                }
            }
            return Ok(true);
        }
        self.merge_image(&image).await?;
        Ok(false)
    }
}

// ---- server ---------------------------------------------------------------

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Whether this store may serve a session of `identity`. A store
    /// configured as a user serves only that user: it relays what its
    /// sessions write under its own identity, so another user's writes
    /// would be attributed to this one. Another identity is refused with
    /// [`Reason::IdentityMismatch`]. A system store (a server) serves any
    /// identity.
    pub fn check_serves(&self, identity: AuthorSubject) -> Result<(), Error> {
        let own = self.inner.identity.author;
        if matches!(own, AuthorSubject::Authenticated(_)) && identity != own {
            return Err(Error::with_reason(
                ErrorCode::Protocol,
                Reason::IdentityMismatch,
                format!(
                    "a store configured as {} serves only its own identity, not {}",
                    own.canonical(),
                    identity.canonical()
                ),
            ));
        }
        Ok(())
    }

    /// Whether this store may serve a session of `identity` pinned to
    /// `bundle` ([`Self::check_serves`] first). A bundle this store has not
    /// published, or whose write schema it has not admitted, is refused, and
    /// so is an unpinned session of a user once createJazz publishes
    /// bundles here.
    pub async fn check_session_pin(
        &self,
        identity: AuthorSubject,
        bundle: Option<&crate::catalogue::BundleId>,
    ) -> Result<(), Error> {
        let _operation = self.write_operation().await;
        self.check_session_pin_under_lease(identity, bundle).await
    }

    async fn check_session_pin_under_lease(
        &self,
        identity: AuthorSubject,
        bundle: Option<&crate::catalogue::BundleId>,
    ) -> Result<(), Error> {
        self.check_serves(identity)?;
        let inner = self.inner.without_overlay();
        if let Some(bundle) = bundle
            && inner.bundle(bundle).await?.is_none()
        {
            let published = crate::catalogue::bundle(&inner.conn, bundle)
                .await?
                .is_some();
            return Err(Error::new(
                ErrorCode::Schema,
                if published {
                    format!(
                        "permissions bundle {bundle} is published, but this store never admitted its write schema"
                    )
                } else {
                    format!("permissions bundle {bundle} is not published on this store")
                },
            ));
        }
        // A core's backend (createJazz) pins every session it opens. An
        // unpinned policy session would be governed by this store's own
        // permissions, which nothing deploys, so a tightening or rollback
        // would never reach it.
        if bundle.is_none()
            && identity != AuthorSubject::SYSTEM
            && (inner.pins_required.get() || crate::catalogue::serves_bundles(&inner.conn).await?)
        {
            return Err(Error::new(
                ErrorCode::Protocol,
                "this app is served through createJazz: connect through its backend, \
                 which pins each session to the permissions it deployed",
            ));
        }
        Ok(())
    }

    /// Serve a client over `transport` as `identity`, once
    /// [`Self::check_serves`] allows it.
    pub async fn accept_subscriber(
        &self,
        transport: Box<dyn Transport>,
        identity: AuthorSubject,
    ) -> Result<SubscriberId, Error> {
        self.accept_subscriber_with_claims(transport, identity, None)
            .await
    }

    /// [`Self::accept_subscriber`] for a connection that authenticated
    /// with its own claims.
    pub async fn accept_subscriber_with_claims(
        &self,
        transport: Box<dyn Transport>,
        identity: AuthorSubject,
        claims: Option<BTreeMap<String, Value>>,
    ) -> Result<SubscriberId, Error> {
        self.accept_pinned_subscriber(transport, identity, claims, None)
            .await
    }

    /// [`Self::accept_subscriber_with_claims`], pinned to published bundle
    /// `bundle` (see [`crate::catalogue`]): the session is governed by its
    /// policies, whatever this store's own schema allows. A bundle this
    /// store has not published, or whose write schema it has not admitted,
    /// is refused.
    pub async fn accept_pinned_subscriber(
        &self,
        transport: Box<dyn Transport>,
        identity: AuthorSubject,
        claims: Option<BTreeMap<String, Value>>,
        bundle: Option<crate::catalogue::BundleId>,
    ) -> Result<SubscriberId, Error> {
        let _operation = self.write_operation().await;
        self.check_session_pin_under_lease(identity, bundle.as_ref())
            .await?;
        let inner = self.inner.without_overlay();
        // One relay tier only (SPEC 9 §9.5).
        debug_assert!(
            !inner.non_durable.get(),
            "a non-durable client serves no sessions"
        );
        let generation = self.inner.accepted.get() + 1;
        self.inner.accepted.set(generation);
        let mut session = Session::new(identity);
        session.watch.composite_tables = Some(inner.composite_tables.clone());
        session.claims = claims;
        session.bundle = bundle;
        session.generation = generation;
        let port = Rc::new(SessionPort {
            transport: RefCell::new(transport),
            deferred: session.deferred_pulls.clone(),
            failed: session.store_failed_pulls.clone(),
        });
        let slot = {
            let mut sessions = inner.sessions.borrow_mut();
            if let Some(slot) = sessions.iter().position(|session| !session.open) {
                sessions[slot] = session;
                slot
            } else {
                sessions.push(session);
                sessions.len() - 1
            }
        };
        let id = SubscriberId { slot, generation };
        self.inner.transports.borrow_mut().insert(id, port);
        Ok(id)
    }

    /// Observe successful joins, live reads and unsubscribes for this exact connection.
    pub fn observe_subscriber_registrations(
        &self,
        subscriber: SubscriberId,
        observer: RegistrationObserver,
        restored: bool,
    ) {
        self.inner
            .session_control(SessionControl::Observe(subscriber, observer, restored));
    }

    /// Reads processed after the restore tick must open eagerly.
    pub fn finish_subscriber_restore(&self, subscriber: SubscriberId) {
        self.inner
            .session_control(SessionControl::Restored(subscriber));
    }

    /// When a host without periodic idle ticks should continue answering chunk pulls.
    pub fn next_chunk_pull_tick_ms(&self) -> Option<u32> {
        let ports = self.inner.transports.borrow();
        if ports
            .values()
            .any(|port| !port.deferred.borrow().is_empty())
        {
            return Some(0);
        }
        let at = self.inner.store_retry.borrow().not_before?;
        if !ports.values().any(|port| !port.failed.borrow().is_empty()) {
            return None;
        }
        let delay = at.saturating_sub(self.inner.clock_for_test.get().unwrap_or_else(now_ms));
        Some(if delay > STORE_RETRY_MS.1 {
            0
        } else {
            delay.max(0) as u32
        })
    }

    /// The handle of the session in `slot`.
    fn subscriber_at(&self, slot: usize) -> SubscriberId {
        SubscriberId {
            slot,
            generation: self.inner.without_overlay().sessions.borrow()[slot].generation,
        }
    }

    /// The client went away: drop its subscriptions, watches and pending
    /// replies now. A reconnect is a new subscriber that resumes from its
    /// last settled seq.
    pub fn disconnect_subscriber(&self, subscriber: SubscriberId) {
        if self
            .inner
            .transports
            .borrow_mut()
            .remove(&subscriber)
            .is_some()
        {
            self.inner
                .session_control(SessionControl::Disconnect(subscriber));
        }
    }

    /// Pending commits replayed over restored baselines since this store
    /// opened (for tests and metrics): settling a commit replays the
    /// pending commits sharing its rows, not every one still pending.
    pub fn replayed_commits(&self) -> u64 {
        self.inner.replayed_commits.get()
    }

    /// Echoes the serving passes examined to match the images they ship
    /// against the writers' own commits (for tests and metrics): one per
    /// image a session's commits could have produced, however many commits
    /// one tick applied for it.
    #[doc(hidden)]
    pub fn echo_probes(&self) -> u64 {
        self.inner.echo_probes.get()
    }

    /// Fates the upstream has given this replica's own commits (not ones
    /// it relays for its sessions) since it opened, and how many of its
    /// own commits are still pending: a read is queued behind those, and
    /// the server answers it after their fates (see
    /// `binding_host::CoverageBudget`).
    #[doc(hidden)]
    pub fn own_upload_progress(&self) -> (u64, u64) {
        self.inner
            .pending
            .borrow()
            .as_ref()
            .map_or((0, 0), |queue| {
                let queue = queue.borrow();
                let own = queue
                    .iter()
                    .filter(|p| !queue.relayed_fates.contains_key(&p.tx))
                    .count();
                (queue.settled_upstream, own as u64)
            })
    }

    /// The settled count of [`Self::own_upload_progress`] alone, without
    /// counting what is pending.
    #[doc(hidden)]
    pub fn settled_upstream(&self) -> u64 {
        self.inner
            .pending
            .borrow()
            .as_ref()
            .map_or(0, |queue| queue.borrow().settled_upstream)
    }

    /// The latest encryption stage in force this store knows: its
    /// upstream's (a replica stores it, so it survives a restart), or on an
    /// authority the one its host set. `None` (never told one) reads as
    /// `Accept`. Rows accepted under a stricter stage the stage was lowered
    /// from are judged by [`Db::encryption_stages`]. See
    /// `8_sync_protocol.md`, Encryption stage.
    pub fn encryption_stage(&self) -> Option<crate::protocol::EncryptionStage> {
        self.inner
            .without_overlay()
            .encryption_stage
            .borrow()
            .as_ref()
            .map(|stages| stages.current)
    }

    /// [`Db::encryption_stage`] with the stricter stages it was lowered
    /// from, each with the position through which it held.
    pub fn encryption_stages(&self) -> Option<crate::protocol::EncryptionStages> {
        self.inner
            .without_overlay()
            .encryption_stage
            .borrow()
            .clone()
    }

    /// Whether this replica's upstream connection sends the encryption
    /// stage: `None` until the connection's `Welcome` arrived (and with no
    /// upstream), then whether its link negotiated
    /// [`crate::wire::FEATURE_ENCRYPTION_STAGE`]. A core that sends it does
    /// so right after the `Welcome`, so with `Some(true)` and no stage held
    /// yet ([`Db::encryption_stage`] `None`) the stage is on its way; with
    /// `Some(false)` the core predates the stage, which reads as `Accept`.
    pub fn upstream_sends_encryption_stage(&self) -> Option<bool> {
        let inner = self.inner.without_overlay();
        let client = inner.client()?;
        client.context?;
        if !client.port.connected() {
            return None;
        }
        let transport = client.port.transport.borrow();
        let transport = transport.as_ref()?.borrow();
        // A link that never reported its features says nothing either way.
        if !transport.features_known() {
            return None;
        }
        Some(transport.features() & crate::wire::FEATURE_ENCRYPTION_STAGE != 0)
    }

    /// Counts the changes of [`Db::encryption_stage`], from 0, so a caller
    /// notices one by comparing without subscribing.
    pub fn encryption_stage_version(&self) -> u64 {
        self.inner.without_overlay().encryption_stage_version.get()
    }

    /// Set the encryption stage this store, an authority, tells its
    /// sessions that negotiated it, never lowered from a stricter one; an
    /// upstream's replaces it.
    pub fn set_encryption_stage(&self, stage: crate::protocol::EncryptionStage) {
        self.set_encryption_stages(stage.into());
    }

    /// [`Db::set_encryption_stage`], with the stricter stages it was
    /// lowered from.
    pub fn set_encryption_stages(&self, stages: crate::protocol::EncryptionStages) {
        self.inner.without_overlay().hold_encryption_stage(stages);
    }

    /// The authority position this store has accepted everything through
    /// (on a replica, as far as it knows): the cut an encryption stage
    /// records.
    pub fn accepted_through(&self) -> u64 {
        self.inner.without_overlay().served_through()
    }

    /// Sessions currently served (for tests and metrics).
    pub fn open_subscribers(&self) -> usize {
        self.inner.transports.borrow().len()
    }

    /// Sessions the server ended since the last call, with why: for what
    /// they sent (a message it cannot decode or serve), because what it
    /// had for them could not be sent (a full queue, or a message it cannot
    /// encode), or because fanning out to them failed. The host closes their links and tells each peer why; each
    /// is already disconnected. Empty unless the host tracks them
    /// ([`Db::track_closed_subscribers`]).
    pub fn take_closed_subscribers(&self) -> Vec<(SubscriberId, Error)> {
        self.inner
            .closed
            .borrow_mut()
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    /// Keep the sessions the server ends, with why, for
    /// [`Db::take_closed_subscribers`]: for a host that takes them, as
    /// often as it ticks.
    pub fn track_closed_subscribers(&self) {
        self.inner.closed.borrow_mut().get_or_insert_with(Vec::new);
    }

    /// Serve one session's inbound messages for this tick.
    async fn serve_session(&self, index: usize) -> Result<(), Error> {
        let (inbound, failed): (Vec<SyncMessage>, bool) = {
            let inner = self.inner.without_overlay();
            let session = &mut inner.sessions.borrow_mut()[index];
            if !session.open {
                return Ok(());
            }
            // The rest of a split message a full queue held back goes out
            // as it drains, ahead of anything this tick sends.
            let subscriber = SubscriberId {
                slot: index,
                generation: session.generation,
            };
            let Some(transport) = self.inner.transports.borrow().get(&subscriber).cloned() else {
                return Ok(());
            };
            let mut transport = transport.transport.borrow_mut();
            if let Err(TransportError::Failed(error)) = transport.flush() {
                return Err(Error::new(ErrorCode::Protocol, error));
            }
            let mut inbound = std::mem::take(&mut session.backlog);
            inbound.extend(
                std::iter::from_fn(|| transport.try_recv())
                    .inspect(|message| log_message("session→store", message)),
            );
            let failed = transport.take_failure().is_some();
            (inbound.into(), failed)
        };
        // A client that sent what this server cannot decode is
        // disconnected; nothing it sent is served.
        if failed {
            return Err(Error::new(
                ErrorCode::Protocol,
                "sync message the server cannot decode",
            ));
        }
        let mut inbound: VecDeque<SyncMessage> = inbound.into();
        self.serve_due_first_loads(index).await?;
        // Relayed reads the upstream answered (or can no longer answer)
        // are served from this store first, in the order they came.
        self.inner.without_overlay().relayed_refusals(index);
        let (relayed, answers) = self.inner.without_overlay().relayed_fetches_ready(index);
        // The upstream's answers list their results' rows (as of `at`, for
        // a pinned read): cached rows they left out are not served as the
        // reader's (INV-SYNC-14).
        for (query, binding, include_deleted, view, listed, through) in answers {
            self.evict_unanswered(
                query,
                binding,
                include_deleted,
                &view,
                &listed,
                through,
                false,
            )
            .await?;
        }
        for message in relayed.into_iter().rev() {
            inbound.push_front(message);
        }
        if let Some(pulls) = self
            .inner
            .without_overlay()
            .parked_pulls_ready(index)
            .await?
        {
            inbound.push_front(SyncMessage::ChunkRequests { pulls });
        }
        // Pulls an earlier answer deferred, once what it sent has drained.
        {
            let inner = self.inner.without_overlay();
            let session = &mut inner.sessions.borrow_mut()[index];
            if session.outbox.is_empty() && !session.deferred_pulls.borrow().is_empty() {
                let pulls = session.deferred_pulls.take();
                inbound.push_front(SyncMessage::ChunkRequests { pulls });
            }
        }
        // Writes held back by the ingress limit, and what the session sent
        // after them, in order. A read is never answered ahead of a commit
        // sent before it that it could observe (INV-SYNC-49); a read that
        // depends on no table the held commits write, and an unsubscribe
        // or advice request, overtakes them, so a client uploading a large
        // value can still read everything else.
        let mut held: VecDeque<SyncMessage> = VecDeque::new();
        let mut barrier = HeldWrites::default();
        while let Some(message) = inbound.pop_front() {
            if !held.is_empty() && !self.overtakes(index, &barrier, &message).await {
                self.note_held(&mut barrier, &message);
                held.push_back(message);
                continue;
            }
            if let SyncMessage::Read { id, .. } = &message {
                self.inner.without_overlay().sessions.borrow_mut()[index]
                    .backlog_reads
                    .1
                    .remove(id);
            }
            // A commit writing a row a cross-shard part holds waits until
            // the part lands (or its hold is released), as does every
            // commit but a fixed part's while a reopened shard waits out
            // its offset bound; what the session sent after it waits
            // behind it (SPEC 15).
            if let SyncMessage::Commit { id, ops, .. } = &message
                && self
                    .inner
                    .without_overlay()
                    .commit_waits(crate::db::shard::CommitRef::from(id), ops)
                    .await?
            {
                self.note_held(&mut barrier, &message);
                held.push_back(message);
                continue;
            }
            if let SyncMessage::PushChunks { nodes } = &message {
                let bytes: usize = nodes.iter().map(|node| node.bytes.len()).sum();
                let inner = self.inner.without_overlay();
                let policy = self.inner.staging_policy.get();
                let session = &mut inner.sessions.borrow_mut()[index];
                if session.ingress.0.elapsed() >= std::time::Duration::from_millis(policy.window_ms)
                {
                    session.ingress = (Instant::now(), 0);
                }
                // Over the staging policy's budget: this push and
                // everything after it wait for a later window, so its
                // commit still follows it. A first push larger than the
                // whole budget is let through rather than held forever.
                if session.ingress.1 > 0
                    && (session.ingress.1 + bytes) as u64 > policy.incoming_bytes_per_window
                {
                    inner.wakes.wake_at(
                        session.ingress.0 + std::time::Duration::from_millis(policy.window_ms),
                    );
                    held.push_back(message);
                    continue;
                }
                session.ingress.1 += bytes;
            }
            // A session on a schema version this server has not
            // admitted (a draft awaiting its lens) waits: serving it
            // under another version would expose rows it may not read
            // that way. Once it knows every version the authority
            // deployed, its commits do not wait: they are refused
            // (INV-SYNC-52).
            // So does a commit naming stored tables or columns it does not
            // hold yet: a version it has not admitted wrote it.
            let refuses = matches!(message, SyncMessage::Commit { .. })
                && self.inner.without_overlay().knows_deployed();
            let unheld = matches!(&message, SyncMessage::Commit { ops, .. } if !self.inner.without_overlay().holds_names(ops));
            if !refuses && !matches!(message, SyncMessage::Join { .. }) {
                let inner = self.inner.without_overlay();
                if inner.session_unadmitted(index) || unheld {
                    inbound.push_front(message);
                    held.extend(inbound);
                    // The commits it holds that way are refused now: a
                    // refused commit changes nothing a read could observe.
                    inner.refuse_undeployed(index, &mut held);
                    break;
                }
            }
            // A read the server cannot serve is refused to the client,
            // which would otherwise wait on it.
            let read = match &message {
                SyncMessage::Read { id, .. } => Some(*id),
                _ => None,
            };
            let fetch = matches!(
                message,
                SyncMessage::Read {
                    span: ReadSpan::Once { .. },
                    ..
                }
            )
            .then(|| message.clone());
            // A message served while the chunk store fetches the nodes it
            // needs is served again once they arrive.
            let again = (fetch.is_none() && self.inner.without_overlay().chunks.store().is_some())
                .then(|| message.clone());
            let registration = match &message {
                SyncMessage::Join { .. }
                | SyncMessage::Read {
                    span: ReadSpan::Live,
                    ..
                }
                | SyncMessage::Unsubscribe { .. } => self.inner.without_overlay().sessions.borrow()
                    [index]
                    .registrations
                    .as_ref()
                    .map(|observer| (observer.clone(), message.clone())),
                _ => None,
            };
            match (self.serve(index, message).await, read) {
                (Ok(()), _) => {
                    if let Some((observe, message)) = registration {
                        observe(&message);
                    }
                }
                (Err(error), _)
                    if crate::large::is_missing(&error)
                        && again.is_some()
                        && self.inner.without_overlay().chunks.has_fetch() =>
                {
                    held.push_back(again.expect("a copy"));
                }
                // A relay's read whose large values it is still fetching
                // from its upstream is served again once they arrive,
                // from its store: the upstream is not asked again.
                (Err(error), Some(id))
                    if crate::large::is_missing(&error)
                        && fetch.is_some()
                        && self.awaiting_chunks() =>
                {
                    self.inner.without_overlay().sessions.borrow_mut()[index]
                        .fetched_upstream
                        .insert(id);
                    let fetch = fetch.expect("a fetch");
                    self.note_held(&mut barrier, &fetch);
                    held.push_back(fetch);
                }
                (Err(error), Some(id)) => {
                    self.inner.without_overlay().sessions.borrow_mut()[index]
                        .outbox
                        .push(SyncMessage::Refused {
                            id,
                            code: error.code,
                            message: error.message,
                        });
                }
                (Err(error), None) => return Err(error),
            }
        }
        let inner = self.inner.without_overlay();
        if !held.is_empty() {
            inner.sessions.borrow_mut()[index].backlog = held;
        }
        // Tell the client when its declared version's admission changes:
        // the `Welcome` it is still owed tells it first.
        let unadmitted = inner.session_unadmitted(index);
        let session = &mut inner.sessions.borrow_mut()[index];
        if session.open && !session.welcome_owed && session.told_unadmitted != unadmitted {
            session.told_unadmitted = unadmitted;
            session.outbox.push(SyncMessage::SchemaAdmission {
                admitted: !unadmitted,
            });
        }
        Ok(())
    }

    /// Whether `message` may be served ahead of what session `index` has
    /// held: an unsubscribe of a read not itself held, an advice request
    /// (advisory, it changes nothing), or a read that depends on no table
    /// the held commits write.
    async fn overtakes(&self, index: usize, barrier: &HeldWrites, message: &SyncMessage) -> bool {
        match message {
            SyncMessage::Unsubscribe { id } => !barrier.reads.contains(id),
            SyncMessage::CheckAllowed { .. } => true,
            // A read frozen at a snapshot may name the held commits
            // themselves, which the server cannot resolve until they apply.
            SyncMessage::Read { view, .. } if frozen_at(view).is_some() => {
                barrier.tables.is_some() && !barrier.commits
            }
            SyncMessage::Read { .. } => {
                let Some(written) = &barrier.tables else {
                    return false;
                };
                self.read_dependencies(index, message)
                    .await
                    .is_some_and(|reads| reads.is_disjoint(written))
            }
            _ => false,
        }
    }

    /// Record what a message held for session `index` may change.
    fn note_held(&self, barrier: &mut HeldWrites, message: &SyncMessage) {
        match message {
            SyncMessage::PushChunks { .. }
            | SyncMessage::HeldChunks { .. }
            | SyncMessage::ChunkRequests { .. } => {}
            SyncMessage::Read { id, .. } => {
                barrier.reads.insert(*id);
            }
            SyncMessage::Unsubscribe { .. } | SyncMessage::CheckAllowed { .. } => {}
            SyncMessage::Commit { ops, .. } => {
                barrier.commits = true;
                let schema = self.inner.without_overlay().stored_view();
                for op in ops {
                    let stored = schema.stored_table(op.table()).map(str::to_owned);
                    match (&mut barrier.tables, stored) {
                        (Some(tables), Ok(table)) => {
                            tables.insert(table);
                        }
                        (tables, _) => *tables = None,
                    }
                }
            }
            // Anything else (a schema change, say) may change what every
            // later read sees: nothing overtakes it.
            _ => barrier.tables = None,
        }
    }

    /// The stored tables a read session `index` sent depends on, read as
    /// that session (its policies and claims); `None` when they cannot be
    /// told, so the read is not let ahead of anything.
    async fn read_dependencies(
        &self,
        index: usize,
        message: &SyncMessage,
    ) -> Option<BTreeSet<String>> {
        let SyncMessage::Read {
            id, query, binding, ..
        } = message
        else {
            return None;
        };
        {
            let inner = self.inner.without_overlay();
            let owner = inner.owner();
            let cache = &mut inner.sessions.borrow_mut()[index].backlog_reads;
            if !cache.0.as_ref().is_some_and(|at| Rc::ptr_eq(at, &owner)) {
                *cache = (Some(owner), HashMap::new());
            }
            if let Some(known) = cache.1.get(id) {
                return known.clone();
            }
        }
        let (identity, policy, claims) = {
            let inner = self.inner.without_overlay();
            let session = &inner.sessions.borrow()[index];
            (
                session.identity,
                inner.session_policy(index),
                session.claims.clone(),
            )
        };
        let vouched = claims
            .filter(|_| identity != AuthorSubject::SYSTEM)
            .map(|claims| (identity, claims));
        let db = self.session_db(index).await;
        let tables = self
            .with_claims(vouched, async || {
                let prepared = db.prepare_query_bound(query, binding.clone()).ok()?;
                let inner = self.inner.without_overlay();
                let namespace = inner.read_namespace(&prepared).await.ok()?;
                inner.read_dependencies(&prepared, policy, namespace).ok()
            })
            .await;
        // An unadmitted version may be admitted without the owner schema
        // changing: what it resolved to then is not kept.
        let inner = self.inner.without_overlay();
        if !inner.session_unadmitted(index) {
            inner.sessions.borrow_mut()[index]
                .backlog_reads
                .1
                .insert(*id, tables.clone());
        }
        tables
    }

    /// Server half of a tick: take every session's messages (commits apply
    /// in arrival order), let fan-out run, then send each session the
    /// images its subscriptions and commits touched, as of now.
    async fn server_tick(&self) -> Result<(), Error> {
        let sessions = self.inner.without_overlay().sessions.borrow().len();
        if sessions == 0 {
            return Ok(());
        }
        crate::large::expire_receipts(&self.inner.without_overlay().conn, now_ms()).await?;
        self.inner
            .without_overlay()
            .retry_store_failed_pulls_when_due();
        for index in 0..sessions {
            // What one session sent that the server cannot serve (or a
            // storage failure serving it) ends that session alone: the
            // others are still served and fanned out this tick.
            if let Err(error) = self.serve_session(index).await {
                let subscriber = self.subscriber_at(index);
                self.inner.transports.borrow_mut().remove(&subscriber);
                SessionControl::Disconnect(subscriber).apply(self.inner.without_overlay());
                if let Some(closed) = self.inner.closed.borrow_mut().as_mut() {
                    closed.push((subscriber, error));
                }
            }
        }
        self.notify().await;
        let inner = self.inner.without_overlay();
        // From here the tick ships to its sessions: what one session's
        // followed key finds, the next session's finds too, unless a row
        // changed on the connection meanwhile (checked on every use).
        let _follow_memo = FollowMemo::arm(&inner.follow_memo, FollowAt::of(&inner.conn).await);
        let through = inner.served_through();
        let relaying = inner.relays_upstream();
        let mut cache: HashMap<(String, RowUuid, Pos), Vec<Image>> = HashMap::new();
        // Rows written since the last tick, with the watch keys they match.
        let written = inner.since_tick.take();
        let written: BTreeSet<_> = written.into_iter().collect();
        // The column sets of the composite watches open sessions hold on a
        // written table: a written row matches a composite watch over each
        // set its cells hold.
        let mut composite_sets: HashMap<&str, BTreeSet<Vec<String>>> = HashMap::new();
        for (table, ..) in &written {
            if composite_sets.contains_key(table.as_str()) {
                continue;
            }
            // No session follows the table on several columns: no set to
            // gather from them.
            if !inner.composite_tables.any(table) {
                composite_sets.insert(table, BTreeSet::new());
                continue;
            }
            #[cfg(any(test, feature = "testing"))]
            self.inner
                .composite_scans
                .set(self.inner.composite_scans.get() + 1);
            let sets: BTreeSet<Vec<String>> = inner
                .sessions
                .borrow()
                .iter()
                .filter(|session| session.open)
                .flat_map(|session| session.watch.composite_sets(table))
                .cloned()
                .collect();
            composite_sets.insert(table, sets);
        }
        let mut written_keys: Vec<((String, RowUuid, Vec<u8>), Vec<u64>)> = Vec::new();
        // Gathered before anything is fanned out: if that fails, the rows
        // go back for the next tick rather than being lost to every
        // session.
        let gathered = async {
            for (table, row, key) in &written {
                let mut keys = vec![wk((
                    table.clone(),
                    "id".to_owned(),
                    watch_key(&Sql::Blob(row.0.as_bytes().to_vec())),
                ))];
                if let Some(image) = inner.current_image(table, *row, key).await? {
                    let sets = &composite_sets[table.as_str()];
                    let mut cells: Vec<(String, Vec<Sql>)> =
                        Vec::with_capacity(image.cells.len() + 1);
                    if !sets.is_empty() {
                        cells.push(("id".to_owned(), vec![Sql::Blob(row.0.as_bytes().to_vec())]));
                    }
                    for (column, cell) in &image.cells {
                        // A chunked cell keys as each cell this store
                        // holds its value as, as a watch on it was made
                        // ([`Store::stored_forms`]).
                        let forms = inner.stored_forms(cell).await?;
                        for form in &forms {
                            // An array cell matches a reverse array
                            // relation's watch on each element it holds.
                            for element in array_elements(form).unwrap_or_default() {
                                keys.push(wk((table.clone(), column.clone(), watch_key(&element))));
                            }
                            keys.push(wk((table.clone(), column.clone(), watch_key(form))));
                        }
                        if !sets.is_empty() {
                            cells.push((column.clone(), forms));
                        }
                    }
                    // A column with no form here is missing from the
                    // row's composite keys, as a NULL one is.
                    cells.retain(|(_, forms)| !forms.is_empty());
                    if !sets.is_empty() {
                        for cells in combinations(&cells) {
                            keys.extend(composite_keys(table, sets.iter(), &cells));
                        }
                    }
                    // A mark, copy or resolution row ships to whoever holds its
                    // target row (SPEC 8 §8.4): it matches the target's id watch.
                    if let Some(target) = inner.merge_row_target(&image).await? {
                        keys.push(target);
                    }
                }
                written_keys.push(((table.clone(), *row, key.clone()), keys));
            }
            Ok::<(), Error>(())
        }
        .await;
        if let Err(error) = gathered {
            let mut again: Vec<_> = written.into_iter().collect();
            again.extend(inner.since_tick.take());
            *inner.since_tick.borrow_mut() = again;
            return Err(error);
        }
        drop(composite_sets);
        let written_tables: BTreeSet<&str> = written_keys
            .iter()
            .map(|((table, ..), _)| table.as_str())
            .collect();
        let mut policy_tables: HashMap<
            (Option<crate::catalogue::BundleId>, String),
            BTreeSet<String>,
        > = HashMap::new();
        let mut written_values: HashMap<(String, String), BTreeSet<String>> = HashMap::new();
        let dropped = inner.fan.borrow().dropped.clone();
        for index in 0..sessions {
            if !inner.sessions.borrow()[index].open {
                continue;
            }
            // What fails while fanning out to one session (a storage
            // failure, a value it cannot judge) ends that session alone,
            // as serving what it sent does: the others are still served
            // this tick. Its state may be half taken for this tick, so it
            // is closed, never left to drift; it reconnects and resumes.
            let fanned = async {
                if fanout::session_fanout_fails(index) {
                    return Err(Error::new(ErrorCode::Storage, "fan-out failed for this test"));
                }
                // Held supporting rows whose readability may have changed: their
                // table's read policy reads a written table, or the row itself
                // was written.
                let mut recheck: Vec<(String, RowUuid, Vec<u8>)> = Vec::new();
                if !written_tables.is_empty() {
                    let identity = inner.sessions.borrow()[index].identity;
                    let bundle = inner.sessions.borrow()[index].bundle;
                    let policies = inner.session_policies(index);
                    let tables: Vec<String> = inner.sessions.borrow()[index]
                        .held
                        .tables()
                        .cloned()
                        .collect();
                    for table in tables {
                        let cached = (bundle, table.clone());
                        if !policy_tables.contains_key(&cached) {
                            let deps = inner.read_policy_tables(&policies, &table, identity)?;
                            policy_tables.insert(cached.clone(), deps);
                        }

                        let deps: Vec<&String> = policy_tables[&cached]
                            .iter()
                            .filter(|dep| written_tables.contains(dep.as_str()))
                            .collect();
                        let touched = !deps.is_empty()
                            && inner
                                .policy_touched(
                                    &policies,
                                    &table,
                                    identity,
                                    &deps,
                                    &written_keys,
                                    &mut written_values,
                                )
                                .await?;
                        let sessions = inner.sessions.borrow();
                        let Some(held) = sessions[index].held.of(&table) else {
                            continue;
                        };
                        if touched {
                            recheck.extend(
                                held.keys()
                                    .map(|(row, key)| (table.clone(), *row, key.clone())),
                            );
                        } else if written_tables.contains(table.as_str()) {
                            for ((t, row, key), _) in &written_keys {
                                if *t == table && held.contains_key(&(*row, key.clone())) {
                                    recheck.push((table.clone(), *row, key.clone()));
                                }
                            }
                        }
                    }
                }
                // The session's branch views over a base: a head row written
                // over a base row, or a base row written under a head row, masks
                // (or stops masking) that base row, if the reader may see it
                // through the view; no other reader learns of it.
                // Each held by the subscription whose view it masks for.
                let masks: Vec<(u64, fanout::ViewMask)> = inner.sessions.borrow()[index]
                    .subs
                    .iter()
                    .filter_map(|(id, (_, group, ..))| Some((*id, group.upgrade()?)))
                    .flat_map(|(id, group)| {
                        let masks = group.borrow().masks().to_vec();
                        masks.into_iter().map(move |mask| (id, mask))
                    })
                    .collect();
                let mut masking: Vec<(u64, String, RowUuid, Vec<u8>)> = Vec::new();
                // Rows written this tick, and rows whose masking an earlier
                // tick deferred: a base row whose large values this store has
                // not received yet cannot be judged, so its masking waits for
                // them (they were requested when it was judged); the rest of
                // the session, and every other session, is served now.
                let deferred = std::mem::take(&mut inner.sessions.borrow_mut()[index].deferred_masks);
                let to_judge: BTreeSet<(String, RowUuid, Vec<u8>)> = written_keys
                    .iter()
                    .map(|(written, _)| written.clone())
                    .chain(deferred)
                    .collect();
                for (table, row, key) in to_judge {
                    let judged = async {
                        let mut found = Vec::new();
                        for (owner, mask) in masks.iter().filter(|(_, mask)| mask.table == table) {
                            let has_head = if key == mask.head {
                                true
                            } else if key == mask.base {
                                inner.current_image(&table, row, &mask.head).await?.is_some()
                                    || inner.is_withheld(&table, row, &mask.head).await?
                            } else {
                                continue;
                            };
                            if has_head
                                && !inner
                                    .masked(
                                        inner.session_policy(index),
                                        &inner.session_policies(index),
                                        mask,
                                        &[row],
                                    )
                                    .await?
                                    .is_empty()
                            {
                                found.push((*owner, table.clone(), row, mask.head.clone()));
                            }
                        }
                        Ok::<_, Error>(found)
                    };
                    match judged.await {
                        Ok(found) => masking.extend(found),
                        Err(error) if crate::large::is_missing(&error) => {
                            inner.sessions.borrow_mut()[index]
                                .deferred_masks
                                .insert((table, row, key));
                        }
                        Err(error) => return Err(error),
                    }
                }
                if recheck.is_empty()
                    && masking.is_empty()
                    && inner.sessions.borrow()[index].idle()
                    && !inner.sessions.borrow()[index].catalogue_owed
                    && self.stage_owed(index).is_none()
                    && !(relaying && inner.owes_positions(index, through))
                    && !written_keys.iter().any(|(_, keys)| {
                        keys.iter()
                            .any(|k| inner.sessions.borrow()[index].watch.contains(k))
                    })
                {
                    return Ok(());
                }
                let policy = inner.session_policy(index);
                let policies = inner.session_policies(index);
                let names = inner
                    .session_schema(index)
                    .await
                    .unwrap_or_else(|| inner.owner());
                let mut touched = std::mem::take(&mut inner.sessions.borrow_mut()[index].touched);
                let refused = std::mem::take(&mut inner.sessions.borrow_mut()[index].refused);
                let committed = std::mem::take(&mut inner.sessions.borrow_mut()[index].committed);
            // The rows each accepted commit wrote, by seq: its fate carries
            // their merge annotations (the writer installs its own image).
            let committed_rows: Vec<(u64, (String, RowUuid, Vec<u8>))> = committed
                .iter()
                .filter(|(.., at)| at.0.accepted())
                .map(|(table, row, key, at)| (at.0.seq, (table.clone(), *row, key.clone())))
                .collect();
                let mut echoes = std::mem::take(&mut inner.sessions.borrow_mut()[index].echoes);
                let asked_whole = std::mem::take(&mut inner.sessions.borrow_mut()[index].asked_whole);
                echoes.retain(|echo| {
                    !asked_whole.contains(&(echo.table.clone(), echo.row, echo.key.clone()))
                });
                let mut watch = std::mem::take(&mut inner.sessions.borrow_mut()[index].watch);
                let mut held_rows = std::mem::take(&mut inner.sessions.borrow_mut()[index].held);
                let mut unreadable = std::mem::take(&mut inner.sessions.borrow_mut()[index].unreadable);
                for (table, row, key) in recheck {
                    let can = inner.current_image(&table, row, &key).await?.is_some()
                        && readable(inner, &policies, &table, row, &key, policy).await?;
                    if held_rows.recheck(&table, row, &key, can) {
                        touched.insert((table, row, key));
                    }
                }
                let merges_here = inner.merges_on_link(self.session_features(index));
                let merges_table = inner.merge_table().ok().map(|table| table.stored);
                // Merge rows admitted through a head copy the session may read,
                // not by R19 on their own key ([`Store::merge_row_through_head`]).
                let mut through_head: HashSet<(String, RowUuid, Vec<u8>)> = HashSet::new();
                let view_bases = if merges_here {
                    inner.session_view_bases(index)
                } else {
                    Vec::new()
                };
                let views_awaiting = view_bases.iter().any(|view| view.awaiting);
                // Merge rows refused while a view waited: admitted now if a
                // head reads them, once no view waits.
                if !views_awaiting {
                    let rechecks =
                        std::mem::take(&mut inner.sessions.borrow_mut()[index].merge_rechecks);
                    for (table, row, key) in rechecks {
                        if let Some(merge) = inner.current_image(&table, row, &key).await?
                            && inner
                                .merge_row_through_head(&merge, &view_bases, (&policies, policy))
                                .await?
                        {
                            through_head.insert((table.clone(), row, key.clone()));
                            touched.insert((table, row, key));
                        }
                    }
                }
                for ((table, row, key), keys) in &written_keys {
                    // Merge rows travel only over a link that takes part in
                    // encrypted text merges.
                    if merges_table.as_ref() == Some(table)
                        && (!merges_here
                            || !(keys.iter().any(|k| watch.contains(k))
                                && readable(inner, &policies, table, *row, key, policy).await?))
                    {
                        // The base's mark or resolution of a cell a head copy
                        // the session may read inherits ships with it, read
                        // through the head (R19, SPEC 11): a resolution of it
                        // that arrives later reaches a reader of the head who
                        // may not read the base row.
                        if merges_here
                            && keys.iter().any(|k| watch.contains(k))
                            && let Some(merge) = inner.current_image(table, *row, key).await?
                            && inner
                                .merge_row_through_head(&merge, &view_bases, (&policies, policy))
                                .await?
                        {
                            through_head.insert((table.clone(), *row, key.clone()));
                            touched.insert((table.clone(), *row, key.clone()));
                            continue;
                        }
                        if merges_here && views_awaiting && keys.iter().any(|k| watch.contains(k)) {
                            inner.sessions.borrow_mut()[index]
                                .merge_rechecks
                                .insert((table.clone(), *row, key.clone()));
                        }
                        // A merge row this reader may not read (R19) ships
                        // nothing, not even an eviction: it would tell of a
                        // merge on a row the reader no longer sees.
                        continue;
                    }
                    if keys.iter().any(|k| watch.contains(k)) {
                        // A version the replica already knows it may not read
                        // (evicted, or hidden in a view) ships again only once
                        // it may.
                        let known = (table.clone(), *row, key.clone());
                        let hidden = held_rows
                            .of(table)
                            .and_then(|rows| rows.get(&(*row, key.clone())))
                            .is_some_and(|(can, _)| !can);
                        if hidden || unreadable.contains(&known) {
                            let can = inner.current_image(table, *row, key).await?.is_some()
                                && readable(inner, &policies, table, *row, key, policy).await?;
                            if can {
                                unreadable.remove(&known);
                                touched.insert(known);
                            }
                        } else {
                            touched.insert(known);
                        }
                        // A row that joins a watched correlation (a new child)
                        // is watched for whoever watches the correlation.
                        let row_key = watch.row(table, *row.0.as_bytes());
                        watch.share(&keys[1..], row_key);
                    }
                }
                let mut evictions = Vec::new();
                let mut settled = Vec::new();
                let subs: Vec<(u64, fanout::Queue, Weak<fanout::GroupSlot>, bool)> =
                    inner.sessions.borrow_mut()[index]
                        .subs
                        .iter_mut()
                        .map(|(id, (q, g, windowed, opened))| {
                            (*id, q.clone(), g.clone(), *windowed || !*opened)
                        })
                        .collect();
                let mut images = Vec::new();
                // Seqs of shipped history versions: their tx ids go first.
                let mut history_seqs = BTreeSet::new();
                // Branch views opening (or reset) this tick: the head rows that
                // mask base rows they match ship with them.
                let mut opening_masks = Vec::new();
                for (id, queue, group, list) in subs {
                    let events: Vec<SubscriptionEvent> = queue.borrow_mut().drain_all();
                    if events.is_empty() {
                        continue;
                    }
                    inner.sessions.borrow_mut()[index]
                        .outbox
                        .extend(events.iter().filter_map(|event| store_refusal(id, event)));
                    if events
                        .iter()
                        .any(|event| matches!(event, SubscriptionEvent::Delta { reset: true, .. }))
                        && let Some(group) = group.upgrade()
                    {
                        opening_masks
                            .extend(group.borrow().masks().iter().map(|mask| (id, mask.clone())));
                    }
                    // A relay's result settles once its upstream answered.
                    let answered = events
                        .iter()
                        .any(|event| matches!(event, SubscriptionEvent::Delta { settled: true, .. }));
                    let global = events.iter().any(|event| {
                        matches!(event, SubscriptionEvent::Delta { settled: true, tier, .. } if *tier == DurabilityTier::Global)
                    });
                    let first = images.len();
                    let resume = inner.sessions.borrow_mut()[index].resume.remove(&id);
                    let support = inner.sessions.borrow()[index]
                        .support
                        .get(&id)
                        .cloned()
                        .filter(|support| !support.is_empty());
                    // A flat join's joined sources, by stored table: their rows
                    // ship with each occurrence.
                    let joined_tables = match group.upgrade() {
                        Some(group) => group
                            .borrow()
                            .query()
                            .flat_join
                            .iter()
                            .flat_map(|flat| &flat.sources)
                            .map(|source| {
                                let table = &source.table;
                                names
                                    .stored_table(history_source_table(table).unwrap_or(table))
                                    .map(str::to_owned)
                            })
                            .collect::<Result<Vec<_>, Error>>()?,
                        None => Vec::new(),
                    };
                    // Rows a resumed client already holds, as of the seq it
                    // resumes from: not shipped, but watched again, and their
                    // supporting rows followed (and shipped where they changed).
                    let mut held = Vec::new();
                    // Rows the session holds through another read, with support
                    // to follow: not shipped, but their support watched for
                    // this read too (see `held_by_session`).
                    let mut session_kept = Vec::new();
                    // Unchanged for a resumed client: a version it held as of
                    // `since` that was in the result then. A row whose
                    // membership inputs changed may have entered the result
                    // without changing: its seq alone cannot say, so the result
                    // as of `since` does. Only the opening snapshot is judged
                    // so: a row a later commit in this tick added joined after
                    // that judgement.
                    let held_as_of = |row: &SubscriptionOutputRow, reset: bool| {
                        resume.as_ref().is_some_and(|resume| {
                            reset
                                && row.seq <= Pos::at(resume.since)
                                && !resume.merged.contains(&row.id)
                                && resume
                                    .prior
                                    .as_ref()
                                    .is_none_or(|prior| prior.contains(&row.id))
                        })
                    };
                    // Held through another of the session's reads: a row
                    // another live subscription watches is kept current on the
                    // replica, so a version at or below the connection's settled
                    // position is one the replica holds. An opening leaves it
                    // out as it would a resumed client's held row (and this
                    // subscription watches it too, so it stays current when the
                    // other one ends). An offset page's subscription covers
                    // every row before its window (`remote_query`), so the next
                    // page ships only its own rows while the previous one is
                    // live. Not on a relay, whose connection position follows
                    // its upstream's rather than what it shipped. Not for a
                    // table with branch views either: a row watch covers every
                    // branch of an id, but the replica holds versions per
                    // branch, so another view's read holding the id says
                    // nothing about this view's version.
                    let session_settled = (!relaying)
                        .then_some(inner.sessions.borrow()[index].connection_settled)
                        .flatten();
                    let held_by_session =
                        |watch: &Watches, stored: &str, row: &SubscriptionOutputRow, reset: bool| {
                            reset
                                && session_settled.is_some_and(|settled| row.seq <= Pos::at(settled))
                                && names
                                    .table(&row.table)
                                    .is_ok_and(|table| table.branch_by.is_empty())
                                && watch.held_by_other(id, id_watch(stored, *row.id.0.as_bytes()))
                        };
                    // Every image this subscription's events ship or touch, read
                    // a chunk of rows per statement: an opening snapshot ships
                    // every row of its result.
                    let mut current: BTreeMap<String, Vec<(RowUuid, Pos)>> = BTreeMap::new();
                    let mut versions: BTreeMap<String, Vec<(RowUuid, Pos)>> = BTreeMap::new();
                    let mut joined_rows = Vec::new();
                    let mut leaving: BTreeMap<&str, Vec<RowUuid>> = BTreeMap::new();
                    for event in &events {
                        let SubscriptionEvent::Delta {
                            added,
                            updated,
                            removed,
                            reset,
                            ..
                        } = event
                        else {
                            continue;
                        };
                        for row in added.iter().chain(updated.iter()) {
                            joined_rows.extend(
                                joined_tables
                                    .iter()
                                    .map(String::as_str)
                                    .zip(row.joined_rows()),
                            );
                            let history = history_source_table(&row.table);
                            let unchanged = history.is_none()
                                && support.is_none()
                                && (held_as_of(row, *reset)
                                    || held_by_session(
                                        &watch,
                                        names.stored_table(&row.table)?,
                                        row,
                                        *reset,
                                    ));
                            if unchanged
                                || cache.contains_key(&(row.table.to_string(), row.id, row.seq))
                            {
                                continue;
                            }
                            let wanted = if history.is_some() {
                                &mut versions
                            } else {
                                &mut current
                            };
                            wanted
                                .entry(row.table.to_string())
                                .or_default()
                                .push((row.id, row.seq));
                        }
                        for gone in removed {
                            let table = names.stored_table(
                                history_source_table(&gone.table).unwrap_or(&gone.table),
                            )?;
                            leaving.entry(table).or_default().push(gone.row_uuid);
                            for (table, joined) in joined_tables.iter().zip(&gone.joined) {
                                leaving.entry(table).or_default().push(joined.row);
                            }
                        }
                    }
                    for (table, versions) in current {
                        let stored = names.stored_table(&table)?;
                        for ((row, at), found) in inner.images_at(stored, false, &versions).await? {
                            cache.insert((table.clone(), row, at), found);
                        }
                    }
                    // A history row's version and its row's current images; its
                    // seq goes to `history_seqs` once found, and again each time
                    // the row ships from the cache.
                    let mut fresh = HashSet::new();
                    for (table, versions) in versions {
                        let stored =
                            names.stored_table(history_source_table(&table).unwrap_or(&table))?;
                        for ((row, at), found) in inner
                            .history_versions_each(stored, &versions, &mut history_seqs)
                            .await?
                        {
                            fresh.insert((table.clone(), row, at));
                            cache.insert((table.clone(), row, at), found);
                        }
                    }
                    let mut joined_images = inner
                        .joined_images(&joined_rows, &mut history_seqs)
                        .await?
                        .into_iter();
                    let mut leaving_images = HashMap::new();
                    for (table, rows) in leaving {
                        leaving_images.insert(table, inner.rows_images(table, rows).await?);
                    }
                    for event in events {
                        let SubscriptionEvent::Delta {
                            added,
                            updated,
                            removed,
                            reset,
                            ..
                        } = event
                        else {
                            continue;
                        };
                        for row in added.iter().chain(updated.iter()) {
                            for _ in row.joined_rows().iter().take(joined_tables.len()) {
                                images.extend(joined_images.next().unwrap_or_default());
                            }
                            // A history row is a version of its source table.
                            let history = history_source_table(&row.table);
                            let table = names
                                .stored_table(history.unwrap_or(&row.table))?
                                .to_owned();
                            let unchanged = history.is_none() && held_as_of(row, reset);
                            let session_held = history.is_none()
                                && !unchanged
                                && held_by_session(&watch, &table, row, reset);
                            let id_key = watch.row(&table, *row.id.0.as_bytes());
                            watch.hold(id, id_key);
                            if (unchanged || session_held) && support.is_none() {
                                continue;
                            }
                            let key = (row.table.to_string(), row.id, row.seq);
                            if session_held {
                                // Its support is followed for this read too,
                                // shipping only what the session does not watch.
                                session_kept.extend(cache[&key].iter().cloned());
                                continue;
                            }
                            if history.is_some() && !fresh.remove(&key) {
                                history_seqs.insert(row.seq.seq);
                            }
                            if unchanged {
                                held.extend(cache[&key].iter().cloned());
                            } else {
                                images.extend(cache[&key].iter().cloned());
                            }
                        }
                        for gone in removed {
                            let rid = gone.row_uuid.0.as_bytes().to_vec();
                            let table = names.stored_table(
                                history_source_table(&gone.table).unwrap_or(&gone.table),
                            )?;
                            // It ships once more as it is now (or its eviction),
                            // and this subscription no longer covers it.
                            watch.release_key(
                                id,
                                wk((
                                    table.to_owned(),
                                    "id".to_owned(),
                                    watch_key(&Sql::Blob(rid)),
                                )),
                            );
                            let mut touch = |table: &str, row: RowUuid| {
                                for image in leaving_images[table].get(&row).into_iter().flatten() {
                                    touched.insert((image.table.clone(), row, image.key.clone()));
                                }
                            };
                            touch(table, gone.row_uuid);
                            // A joined row may have left for its permissions.
                            for (table, joined) in joined_tables.iter().zip(&gone.joined) {
                                touch(table, joined.row);
                            }
                        }
                    }
                    for image in &images[first..] {
                        let row_key = watch.row(&image.table, image.id);
                        watch.hold(id, row_key);
                    }
                    // Rows the client held in the result as of `since` that are
                    // in it no more, though they need not have changed (their
                    // membership inputs did). The opening's listing evicts them
                    // from the replica, as a fresh opening would, unless another
                    // of the session's subscriptions still watches one, or it was
                    // deleted: that one ships as it is now, or its eviction.
                    if let (Some(prior), Some(group)) = (
                        resume.as_ref().and_then(|resume| resume.prior.as_ref()),
                        group.upgrade(),
                    ) {
                        let (table, now) = {
                            let group = group.borrow();
                            (
                                group.root().to_owned(),
                                group
                                    .rows
                                    .iter()
                                    .map(|row| row.id)
                                    .collect::<HashSet<RowUuid>>(),
                            )
                        };
                        let watched = |row: &RowUuid| {
                            watch.held_by_other(
                                id,
                                wk((
                                    table.clone(),
                                    "id".to_owned(),
                                    watch_key(&Sql::Blob(row.0.as_bytes().to_vec())),
                                )),
                            )
                        };
                        let gone = inner
                            .rows_images(
                                &table,
                                prior.iter().filter(|row| !now.contains(row)).copied(),
                            )
                            .await?;
                        // A prior read under another bundle's policies is the
                        // one the client names (its read context): a client
                        // may name any bundle. A deletion it learns of, so,
                        // must be of a row the session's own policies read as
                        // of `since`; the listing drops the others anyway.
                        let then = resume.as_ref().is_some_and(|resume| resume.then.is_some());
                        let policies = inner.session_policies(index);
                        for (row, images) in gone {
                            let watched = watched(&row);
                            for image in images {
                                // A deletion is a change the client learns of
                                // as such; it leaves the result by itself.
                                let deleted = image.deleted
                                    && (!then
                                        || readable_version(
                                            inner,
                                            &policies,
                                            &table,
                                            row,
                                            &image.key,
                                            Pos::at(resume.as_ref().map_or(0, |resume| resume.since)),
                                            policy,
                                        )
                                        .await?);
                                if watched || deleted {
                                    touched.insert((table.clone(), row, image.key));
                                }
                            }
                        }
                    }
                    if let Some(support) = support {
                        let shipped: Vec<Image> = images[first..].to_vec();
                        let floor = resume.as_ref().map(|resume| Floor {
                            since: resume.since,
                            diff: resume.prior.is_some(),
                        });
                        let mut extra = Vec::new();
                        let mut gone = Vec::new();
                        let mut followed = HashMap::new();
                        let mut follow = Follow {
                            owner: id,
                            identity: policy,
                            policies: inner.session_policies(index),
                            then: resume.as_ref().and_then(|resume| resume.then.clone()),
                            out: &mut extra,
                            watch: &mut watch,
                            held: &mut held_rows,
                            gone: &mut gone,
                            followed: &mut followed,
                        };
                        // A shipped row may point at rows the client never had:
                        // its support is followed whole. A held one's changed
                        // since the floor.
                        for image in &shipped {
                            inner
                                .follow_support(&support, image, None, &mut follow)
                                .await?;
                        }
                        for image in &held {
                            inner
                                .follow_support(&support, image, floor, &mut follow)
                                .await?;
                        }
                        for image in &session_kept {
                            inner
                                .follow_support(&support, image, None, &mut follow)
                                .await?;
                        }
                        images.extend(extra);
                        touched.extend(gone);
                    }
                    // The opening and every window delta list the result's
                    // rows, so the client can drop stale cached ones.
                    let window = list.then(|| group.upgrade()).flatten().map(|group| {
                        group
                            .borrow()
                            .rows
                            .iter()
                            .map(|row| *row.id.0.as_bytes())
                            .collect()
                    });
                    if answered {
                        // A relayed result is settled as far as its upstream
                        // read is, which may pass the connection's position.
                        let relaying = inner.relays_upstream();
                        let through = match inner.sessions.borrow_mut()[index].settles.get_mut(&id) {
                            Some(settle) if relaying => {
                                let client = inner.client();
                                let at = client
                                    .as_ref()
                                    .map_or(through, |client| client.settled_through(&settle.key));
                                // Served from this store, the result settles
                                // at this store's tier; its upstream read's
                                // global answer settles it globally too.
                                let upstream =
                                    client.is_some_and(|client| client.settled_globally(&settle.key));
                                settle.sent = Some(at);
                                settle.global |= global || upstream;
                                at
                            }
                            // Served here with no server: once relaying
                            // again, its upstream read's settles reach the
                            // session as they move.
                            Some(settle) => {
                                settle.sent.get_or_insert(0);
                                settle.global |= global;
                                through
                            }
                            None => through,
                        };
                        let global = inner.sessions.borrow()[index]
                            .settles
                            .get(&id)
                            .map_or(global, |settle| settle.global);
                        settled.push(SyncMessage::Settled {
                            id,
                            through,
                            members: window,
                            global,
                        });
                        // Its first `Holds` on this connection goes with its
                        // opening, even if it holds nothing, and none before
                        // it: what the replica kept stands until then.
                        watch.opened(id);
                        // The settled opening listed the result.
                        if let Some((.., opened)) = inner.sessions.borrow_mut()[index].subs.get_mut(&id)
                        {
                            *opened = true;
                        }
                    }
                }
                // A masking head row's readability is rechecked as policies'
                // inputs change: access regained ships its image, which lifts
                // the replica's marker of it. A write to a masking row the
                // client already knows is hidden ships nothing: each edit of a
                // version it may not read would otherwise reach it (SPEC 8.4).
                for (owner, table, row, key) in masking {
                    let can = inner.current_image(&table, row, &key).await?.is_some()
                        && readable(inner, &policies, &table, row, &key, policy).await?;
                    let hidden_before = held_rows
                        .of(&table)
                        .and_then(|rows| rows.get(&(row, key.clone())))
                        .is_some_and(|(could, _)| !could);
                    held_rows.keep(owner, &table, row, &key, can);
                    if can || !hidden_before {
                        touched.insert((table, row, key));
                    }
                }
                // An opening ships every masking row as of now: the client's
                // copy may predate a change of access (a resume included).
                // A row whose base row's chunks have not arrived is judged
                // again once they have, as a written row's is.
                for (owner, mask) in &opening_masks {
                    let (masking, waiting) = inner
                        .masking_rows_or_waiting(policy, &inner.session_policies(index), mask)
                        .await?;
                    #[cfg(any(test, feature = "testing"))]
                    inner
                        .opening_mask_deferrals
                        .set(inner.opening_mask_deferrals.get() + waiting.len());
                    inner.sessions.borrow_mut()[index].deferred_masks.extend(
                        waiting
                            .into_iter()
                            .map(|row| (mask.table.clone(), row, mask.head.clone())),
                    );
                    for (table, row, key) in masking {
                        let can = inner.current_image(&table, row, &key).await?.is_some()
                            && readable(inner, &policies, &table, row, &key, policy).await?;
                        held_rows.keep(*owner, &table, row, &key, can);
                        touched.insert((table, row, key));
                    }
                }
                // This tick's versions of the client's own commits the global
                // authority accepted and confirms as written (their echoes go
                // with their real `Fate`s).
                let accepted_fates: HashSet<TxId> = inner.sessions.borrow()[index]
                    .outbox
                    .iter()
                    .filter_map(|message| match message {
                        SyncMessage::Fate {
                            id,
                            outcome: Outcome::Accepted { .. },
                            global: true,
                        } => Some(*id),
                        _ => None,
                    })
                    .collect();
                let own_versions: HashSet<(String, RowUuid, Vec<u8>, Pos)> = echoes
                    .iter()
                    .filter(|echo| accepted_fates.contains(&echo.id))
                    .map(|echo| (echo.table.clone(), echo.row, echo.key.clone(), echo.at))
                    .collect();
                // The client's write-only rows: written by this tick's accepted
                // commits, unreadable to it now, still at one of those commits'
                // own confirmed versions, unreadable to it (or absent) both just
                // before and just after each of them, and in a table none of its
                // live reads reads. Its writes took no read access away, nor did
                // anything since, and no live result of its stops matching the
                // authority's for it (INV-SYNC-14): it keeps the exact versions
                // it wrote, as a cold copy, rather than an eviction. Any other
                // written row it may not read is evicted: one its write moved
                // out of its read scope, one another writer's version
                // superseded, one a live read of its covers, or one a relay or a
                // replica with no server accepted. (Where a latest-only table
                // pruned an earlier of several own versions of the row in one
                // tick, that version counts as unreadable.)
                // The tables the session's live reads read, built only once a
                // written row asks: most sessions get no accepted write in a tick.
            let covered_now = |inner: &Store<Driver>| -> BTreeSet<String> {
                    inner.sessions.borrow()[index]
                        .subs
                        .values()
                        .filter_map(|(_, group, ..)| group.upgrade())
                        .flat_map(|group| group.borrow().tables().clone())
                        .collect()
                };
                let mut covered: Option<BTreeSet<String>> = None;
                let mut write_only: HashSet<(String, RowUuid, Vec<u8>)> = HashSet::new();
                {
                    let mut written: BTreeMap<(String, RowUuid, Vec<u8>), Vec<Pos>> = BTreeMap::new();
                    for (table, row, key, at) in &committed {
                        if at.0.accepted() {
                            written
                                .entry((table.clone(), *row, key.clone()))
                                .or_default()
                                .push(at.0);
                        }
                    }
                    'rows: for ((table, row, key), ats) in written {
                        // A live read of the table reconciles the row: checked
                        // first, so a burst into a read table costs no extra
                        // store lookup per row (R62).
                        if covered
                            .get_or_insert_with(|| covered_now(inner))
                            .contains(&table)
                        {
                            continue;
                        }
                        let Some(current) = inner.current_image(&table, row, &key).await? else {
                            continue;
                        };
                        let own = current.at.accepted()
                            && own_versions.contains(&(table.clone(), row, key.clone(), current.at));
                        if !own || readable(inner, &policies, &table, row, &key, policy).await? {
                            continue;
                        }
                        for at in ats {
                            let before = Pos::at(at.seq.saturating_sub(1));
                            for cut in [before, at] {
                                if readable_version(inner, &policies, &table, row, &key, cut, policy)
                                    .await?
                                {
                                    continue 'rows;
                                }
                            }
                        }
                        write_only.insert((table, row, key));
                    }
                }
                // Rows that left a result, and rows a commit wrote: the current
                // image if the client may read it, else an eviction (hidden
                // while a version of it still exists). The client's write-only
                // rows ship below, as written.
                // Ids the replica holds no version of any more: nobody watches
                // them.
                let mut gone = Vec::new();
                // The session's views over a live base, for rows asked for
                // whole: built once per tick, and only when one was asked.
                let live_views: Vec<ViewBase> = if asked_whole.is_empty() {
                    Vec::new()
                } else {
                    inner
                        .session_view_bases(index)
                        .into_iter()
                        .filter(|view| view.cut.is_none())
                        .collect()
                };
                for (table, row, key) in touched {
                    if write_only.contains(&(table.clone(), row, key.clone())) {
                        continue;
                    }
                    // A row the replica asked for whole (`ResendWhole`) is
                    // judged as the session reads it: a base row one of its
                    // live branch views shows it, unmasked, ships rather
                    // than being evicted as a direct read of its own key
                    // would be (SPEC 11: read policy over the effective
                    // view). Only a view over a live base: its result is
                    // judged on the base's current version, the one that
                    // ships. A frozen base's result holds the row as of its
                    // cut, which says nothing of the current version.
                    let asked = asked_whole.contains(&(table.clone(), row, key.clone()));
                    let hidden = match inner.current_image(&table, row, &key).await? {
                        Some(image)
                            if through_head.contains(&(table.clone(), row, key.clone()))
                                || readable(inner, &policies, &table, row, &key, policy).await?
                                || (asked
                                    && inner
                                        .seen_through_view((&table, row, &key), &live_views)
                                        .await?
                                    // Defensive: the view's own query, run
                                    // again, shows the row at the version
                                    // that ships (no test reaches a stale
                                    // result here).
                                    && inner
                                        .live_view_shows((&table, row, &key), image.at, &live_views)
                                        .await?) =>
                        {
                            unreadable.remove(&(table.clone(), row, key.clone()));
                            images.push(image);
                            continue;
                        }
                        // Hidden only where it masks: the head of one of the
                        // session's branch views over a base. Elsewhere the
                        // replica just drops the row and keeps no marker.
                        Some(_) => masks
                            .iter()
                            .chain(&opening_masks)
                            .any(|(_, mask)| mask.table == table && mask.head == key),
                        None => inner.is_withheld(&table, row, &key).await?,
                    };
                    // A version that exists but is unreadable leaves the id
                    // watched: the replica may hold the row on another branch
                    // (a branch view's base, the main row under a draft). A
                    // relay's marker stands for such a version too. A relay may
                    // not hold the version it evicts at all, while its session
                    // holds the row on another branch: any version of the id
                    // here keeps it watched (#4484).
                    if inner.is_withheld(&table, row, &key).await?
                        || inner.holds_id(&table, row).await?
                    {
                        unreadable.insert((table.clone(), row, key.clone()));
                    } else {
                        gone.push((table.clone(), *row.0.as_bytes()));
                    }
                    evictions.push(SyncMessage::AccessLost {
                        table,
                        id: *row.0.as_bytes(),
                        key,
                        hidden,
                    });
                }
                // A refused commit's rows ship as they are now where the client
                // may read them, so its replica drops the refused write's
                // overlay for the authority's version. A refusal takes no read
                // access away: a row the client may not read gets no eviction,
                // so a write-only row it wrote keeps its accepted version. A
                // cold copy of a row it lost access to stays until a covering
                // read reconciles it (INV-SYNC-14), as without the refusal.
                for (table, row, key) in refused {
                    if let Some(current) = inner.current_image(&table, row, &key).await?
                        && readable(inner, &policies, &table, row, &key, policy).await?
                    {
                        unreadable.remove(&(table.clone(), row, key.clone()));
                        images.push(current);
                    }
                }
                // Superseded versions of the client's own commits land in its
                // history, while the row stays readable. A write-only row ships
                // each version this tick's own commits made of it, the current
                // one included, each confirmed by its commit's `Fate` as
                // written: a later restore can need the founder's accepted
                // creation stamp. Echoes of superseded rows drop in one pass
                // after the loop (R62).
                let mut superseded_rows = HashSet::new();
                for (table, row, key, at) in committed {
                    let current = inner.current_image(&table, row, &key).await?;
                    let superseded = current.as_ref().is_some_and(|current| {
                        current.at != at.0 || at.1.is_some_and(|_| rank(current).1 != at.1)
                    });
                    let own_write_only = write_only.contains(&(table.clone(), row, key.clone()));
                    if own_write_only {
                        if !own_versions.contains(&(table.clone(), row, key.clone(), at.0)) {
                            continue;
                        }
                        if let Some(current) = current.filter(|_| !superseded) {
                            images.push(current);
                            continue;
                        }
                    } else {
                        if superseded {
                            superseded_rows.insert((table.clone(), row, key.clone()));
                        }
                        if !(superseded
                            && readable(inner, &policies, &table, row, &key, policy).await?)
                        {
                            continue;
                        }
                    }
                    let id = row.0.as_bytes().to_vec();
                    let w =
                        at.1.map_or_else(Vec::new, |(node, tx)| writer_bytes(node, tx));
                    images.extend(
                        inner
                            .images_where(
                                &table,
                                true,
                                "id = ?1 AND _branch = ?2 AND _clock = ?3 AND _writer = ?4",
                                &[&id, &key, &at.0.t(), &w],
                            )
                            .await?,
                    );
                }
                if !superseded_rows.is_empty() {
                    echoes.retain(|e| {
                        !superseded_rows.contains(&(e.table.clone(), e.row, e.key.clone()))
                    });
                }
                // An eviction is the row's state as of now, after every event
                // drained above: a version of it a result shipped earlier in the
                // tick is stale. Shipped, it would also reach the writer as a
                // held row of its commit's Fate, which goes after the evictions
                // and would reinstate the row (INV-SYNC-14).
                let evicted: HashSet<(&str, [u8; 16], &[u8])> = evictions
                    .iter()
                    .filter_map(|eviction| match eviction {
                        SyncMessage::AccessLost { table, id, key, .. } => {
                            Some((table.as_str(), *id, key.as_slice()))
                        }
                        _ => None,
                    })
                    .collect();
                if !evicted.is_empty() {
                    images.retain(|image| {
                        !evicted.contains(&(image.table.as_str(), image.id, image.key.as_slice()))
                    });
                }
                for (table, id) in &gone {
                    watch.forget(id_watch(table, *id));
                }
                unreadable
                    .retain(|(table, row, _)| watch.contains(&id_watch(table, *row.0.as_bytes())));
                // A relayed result whose upstream read settled further, with no
                // change to its rows here, is told so: its rows may have arrived
                // through another read, held back until this one settled them.
                // One this store served is told once its upstream read's answer
                // is the global authority's, and is never downgraded.
                let relaying = inner.relays_upstream();
                let state = inner;
                if let Some(client) = state.client().filter(|_| relaying) {
                    for (&id, settle) in state.sessions.borrow_mut()[index].settles.iter_mut() {
                        let at = client.settled_through(&settle.key);
                        let global = !settle.global && client.settled_globally(&settle.key);
                        if let Some(sent) = settle.sent.filter(|&sent| sent < at || global) {
                            let through = at.max(sent);
                            settle.global |= global;
                            settle.sent = Some(through);
                            settled.push(SyncMessage::Settled {
                                id,
                                through,
                                members: None,
                                global: settle.global,
                            });
                        }
                    }
                }
                let mut out = Vec::new();
                // Rows travel by stored names: the versions they are stored by
                // reach the client first, in the `Welcome` it is owed.
                if let Some(catalogue) = inner.catalogue_for(index).await? {
                    let unadmitted = inner.session_unadmitted(index);
                    let context = inner.read_context(index);
                    let session = &mut inner.sessions.borrow_mut()[index];
                    out.push(if std::mem::take(&mut session.welcome_owed) {
                        session.told_unadmitted = unadmitted;
                        SyncMessage::Welcome {
                            admitted: !unadmitted,
                            catalogue,
                            context,
                        }
                    } else {
                        SyncMessage::Catalogue(catalogue)
                    });
                }
                // The encryption stage follows the `Welcome`, and again
                // each time it changes.
                if let Some(version) = self.stage_owed(index)
                    && let Some(stages) = self.stages_to_tell()
                {
                    inner.sessions.borrow_mut()[index].stage_told = Some(version);
                    out.push(SyncMessage::EncryptionStage(stages));
                }
                // Encrypted text merges (SPEC 8 §8.3, §8.4): annotations and
                // merge rows with the rows, and with each accepted fate its
                // commit's marks and eager inputs. A relay ships a cell it
                // cannot annotate `Unknown`, and the row again once it can.
                // A row the reader lost takes its merge rows with it (R19): they
                // read as their target row.
                if inner.merges_on_link(self.session_features(index)) {
                    let mut lost = Vec::new();
                    for eviction in &evictions {
                        if let SyncMessage::AccessLost { table, id, key, .. } = eviction {
                            lost.extend(
                                inner
                                    .merge_rows_of_target(table, RowUuid::from_bytes(*id), key)
                                    .await?,
                            );
                        }
                    }
                    evictions.extend(lost);
                }
                let mut merges = Vec::new();
                let mut fate_extras: HashMap<TxId, MergeExtras> = HashMap::new();
                if !inner.sessions.borrow()[index].merge_fetches.is_empty() {
                    self.retry_merge_fetches(index).await?;
                }
                if inner.merges_on_link(self.session_features(index)) {
                    let reader = (&*policies, policy);
                    // Rows shipped with a cell of unknown origin ship again once
                    // their annotations arrived.
                    let awaited = std::mem::take(&mut inner.sessions.borrow_mut()[index].merge_awaited);
                    for (table, row, key) in awaited {
                        let Some(image) = inner.current_image(&table, row, &key).await? else {
                            continue;
                        };
                        if !inner.merge_known(&image).await? {
                            inner.sessions.borrow_mut()[index]
                                .merge_awaited
                                .insert((table, row, key));
                        } else if readable(inner, &policies, &table, row, &key, policy).await? {
                            images.push(image);
                        }
                    }
                    let (extras, unknown) =
                        inner.merge_extras(&images, reader, &view_bases).await?;
                    for i in unknown {
                        let image = &images[i];
                        let named = (image.table.clone(), image.id, image.key.clone());
                        inner.ask_annotated(named).await?;
                        inner.sessions.borrow_mut()[index].merge_awaited.insert((
                            image.table.clone(),
                            RowUuid::from_bytes(image.id),
                            image.key.clone(),
                        ));
                    }
                    history_seqs.extend(extras.history.iter().copied());
                    merges = extras.merges;
                    images.extend(extras.images);
                    let fates: Vec<(TxId, u64)> = inner.sessions.borrow()[index]
                        .outbox
                        .iter()
                        .filter_map(|message| match message {
                            SyncMessage::Fate {
                                id,
                                outcome: Outcome::Accepted { at, .. },
                                ..
                            } => Some((*id, *at)),
                            _ => None,
                        })
                        .collect();
                    for (id, at) in fates {
                    let written: Vec<(String, RowUuid, Vec<u8>)> = committed_rows
                        .iter()
                        .filter(|(seq, _)| *seq == at)
                        .map(|(_, row)| row.clone())
                        .collect();
                        let extras = inner
                        .with_tx_ids(inner.fate_extras(at, &written, reader).await?)
                            .await?;
                        if !extras.is_empty() {
                            fate_extras.insert(id, extras);
                        }
                    }
                }
                let tx_ids = if history_seqs.is_empty() {
                    Vec::new()
                } else {
                    inner.tx_ids(&history_seqs).await?
                };
                {
                    let session = &mut inner.sessions.borrow_mut()[index];
                    session.watch = watch;
                    session.held = held_rows;
                    session.unreadable = unreadable;
                    let mut seen = HashSet::new();
                    images.retain(|image| {
                        seen.insert((image.table.clone(), image.id, image.key.clone(), image.at))
                    });
                    // The writer's own rows, still at the version its commit
                    // produced and exactly as it holds them, settle by its Fate.
                    let mut as_written: BTreeMap<TxId, Vec<AsWritten>> = BTreeMap::new();
                    let fated: HashSet<TxId> = session
                        .outbox
                        .iter()
                        .filter_map(|message| match message {
                            SyncMessage::Fate {
                                id,
                                outcome: Outcome::Accepted { .. },
                                ..
                            } => Some(*id),
                            _ => None,
                        })
                        .collect();
                    echoes.retain(|echo| fated.contains(&echo.id));
                    let mut echo_probes = 0;
                    if !echoes.is_empty() {
                        // By version, each in the order it was echoed: a tick that
                        // applied N commits of one writer matches its N images in
                        // one pass, not N scans of N echoes.
                        let mut by_version: HashMap<(&str, [u8; 16], &[u8], Pos), Vec<usize>> =
                            HashMap::with_capacity(echoes.len());
                        for (i, echo) in echoes.iter().enumerate() {
                            by_version
                                .entry((
                                    echo.table.as_str(),
                                    *echo.row.0.as_bytes(),
                                    echo.key.as_slice(),
                                    echo.at,
                                ))
                                .or_default()
                                .push(i);
                        }
                        let mut taken = vec![false; echoes.len()];
                        images.retain(|image| {
                            if !image.at.accepted() {
                                return true;
                            }
                            echo_probes += 1;
                            let version = (
                                image.table.as_str(),
                                image.id,
                                image.key.as_slice(),
                                image.at,
                            );
                            let Some(&at) = by_version
                                .get(&version)
                                .and_then(|candidates| candidates.iter().find(|&&i| !taken[i]))
                            else {
                                return true;
                            };
                            taken[at] = true;
                            let echo = &echoes[at];
                            as_written
                                .entry(echo.id)
                                .or_default()
                                .push(AsWritten::of(echo.op, image));
                            hold_shipped(&mut session.shipped, image, echo.at);
                            false
                        });
                        for message in &mut session.outbox {
                            if let SyncMessage::Fate {
                                id,
                                outcome: Outcome::Accepted { as_written: h, .. },
                                ..
                            } = message
                                && let Some(mut rows) = as_written.remove(id)
                            {
                                rows.sort_unstable_by(|a, b| (a.op, &a.key).cmp(&(b.op, &b.key)));
                                *h = rows;
                            }
                        }
                    }
                    out.extend(rows_messages(images, tx_ids, ROWS_MESSAGE_BYTES));
                    out.extend(evictions);
                    // What each read holds reaches the replica before any listing
                    // that would drop a row it holds.
                    out.extend(session.watch.take_holds());
                    // A fate's merge rows and inputs go as rows just ahead of it,
                    // joined with it into one message at the end.
                    for message in std::mem::take(&mut session.outbox) {
                        if let SyncMessage::Fate { id, .. } = &message
                            && let Some(extras) = fate_extras.get_mut(id)
                        {
                            out.push(SyncMessage::Rows {
                                images: std::mem::take(&mut extras.images),
                                tx_ids: std::mem::take(&mut extras.tx_ids),
                                merges: Vec::new(),
            fates: Vec::new(),
                            });
                        }
                        out.push(message);
                    }
                    out.extend(settled);
                    // The connection's position follows the tick's rows, settles
                    // and fates, when it moved: a read's settle no longer moves what
                    // the replica knows, and rows shipped past that position would
                    // otherwise wait for a later tick's to show.
                    let delivers = out.iter().any(|message| {
                        matches!(
                            message,
                            SyncMessage::Rows { .. }
                                | SyncMessage::AccessLost { .. }
                                | SyncMessage::Settled { .. }
                                | SyncMessage::Fate { .. }
                        )
                    });
                    // A relay also passes on each move of its upstream's position
                    // to a session it has delivered to: that position arrives on
                    // its own, after rows the relay may already have served.
                    let forwards = relaying && session.connection_settled.is_some();
                    if (delivers || forwards) && session.connection_settled != Some(through) {
                        session.connection_settled = Some(through);
                        out.push(SyncMessage::ConnectionSettled { through });
                    }
                    self.inner
                        .echo_probes
                        .set(self.inner.echo_probes.get() + echo_probes);
                }
                // A relay's versions of the session's own commits it still
                // uploads are the session's pending writes, which it holds as
                // it wrote them: shipped at the relay's seqs, they would stand
                // in for them as another writer's. The session gets the version
                // they sit on instead, the base its pending writes replay over.
                let own: HashSet<u64> = inner.client().map_or_else(HashSet::new, |client| {
                    client
                        .pending
                        .borrow()
                        .relayed_fates
                        .iter()
                        .filter(|(_, sessions)| sessions.iter().any(|(s, _, _)| *s == index))
                        .map(|(seq, _)| *seq)
                        .collect()
                });
                if !own.is_empty() {
                    // This relay's versions of those commits, by their writers.
                    // Named by their writer: the session's commits it carries.
                    let orders: HashSet<Order> = own
                        .iter()
                        .filter_map(|seq| inner.own_order.borrow().get(seq).copied())
                        .collect();
                    let is_own = |image: &Image| {
                        !image.at.accepted() && image.written.is_some_and(|w| orders.contains(&w))
                    };
                    let mut shipped = HashSet::new();
                    for message in &mut out {
                        let SyncMessage::Rows { images, .. } =
                            message
                        else {
                            continue;
                        };
                        let mut bases = Vec::new();
                        for image in images.iter().filter(|image| is_own(image)) {
                            if !shipped.insert((image.table.clone(), image.id, image.key.clone())) {
                                continue;
                            }
                            let id = image.id.to_vec();
                            // Unsettled versions order by their commits'
                            // `Order`, not by seq: the base is the latest other
                            // commit's version, else the newest accepted one.
                            let row_key = (
                                image.table.clone(),
                                RowUuid::from_bytes(image.id),
                                image.key.clone(),
                            );
                            let other = inner.client().and_then(|client| {
                                client
                                    .pending
                                    .borrow()
                                    .iter()
                                    .filter(|p| !own.contains(&p.tx) && p.rows.contains(&row_key))
                                    .max_by_key(|p| p.order())
                                    .map(|p| p.tx)
                            });
                            let base = match other {
                                Some(tx) => inner
                                    .images_where(
                                        &image.table,
                                        true,
                                        "id = ?1 AND _branch = ?2 AND _clock = ?3 AND _writer = ?4",
                                        &[
                                            &id,
                                            &image.key,
                                            &inner.own_pos(tx).t(),
                                            &inner.own_writer(tx),
                                        ],
                                    ).await?
                                    .into_iter()
                                    .next(),
                                // Only the newest is finished (see
                                // `upstream_baseline`).
                                None => match inner
                                    .raw_images_where(
                                        &image.table,
                                        true,
                                        "id = ?1 AND _branch = ?2 AND _clock >= 0 AND _clock < ?3 ORDER BY _clock DESC",
                                        &[&id, &image.key, &band_start(PENDING)],
                                    ).await?
                                    .into_iter()
                                    .next()
                                {
                                    Some(mut base) => {
                                        inner.finish_image(&mut base).await?;
                                        Some(base)
                                    }
                                    None => None,
                                },
                            };
                            // Read access is the base version's own: the
                            // session's pending write may be what lets it read
                            // the row now.
                            if let Some(base) = base {
                                let row = RowUuid::from_bytes(base.id);
                                if readable_version(
                                    inner,
                                    &policies,
                                    &base.table,
                                    row,
                                    &base.key,
                                    base.at,
                                    policy,
                                )
                                .await?
                                {
                                    bases.push(base);
                                }
                            }
                        }
                        images.retain(|image| !is_own(image));
                        // The bases ship with their merge rows and annotations,
                        // as any image does (SPEC 8 §8.4).
                        if inner.merges_on_link(self.session_features(index)) && !bases.is_empty() {
                            let (extras, unknown) = inner
                                .merge_extras(&bases, (&*policies, policy), &[])
                                .await?;
                            for i in unknown {
                                let base = &bases[i];
                                inner
                                    .ask_annotated((base.table.clone(), base.id, base.key.clone()))
                                    .await?;
                            }
                            merges.extend(extras.merges);
                            bases.extend(extras.images);
                        }
                        for base in bases {
                            if !images.iter().any(|image| {
                                image.table == base.table
                                    && image.id == base.id
                                    && image.key == base.key
                                    && image.at == base.at
                            }) {
                                images.push(base);
                            }
                        }
                    }
                    out.retain(|message| {
                        !matches!(message, SyncMessage::Rows { images, tx_ids, merges, fates }
                                if images.is_empty() && tx_ids.is_empty() && merges.is_empty() && fates.is_empty())
                    });
                }
                for message in &mut out {
                    if let SyncMessage::Rows { images, .. } = message {
                        inner.mark_written(images).await?;
                    }
                }
                // Chunked cells go as deltas over the version of their row the
                // replica holds (SPEC 19.8). Whatever ships last of a version,
                // its image or its eviction, is what the replica knows of it.
                let mut shipped = std::mem::take(&mut inner.sessions.borrow_mut()[index].shipped);
                let mut unreadable = std::mem::take(&mut inner.sessions.borrow_mut()[index].unreadable);
                for message in &mut out {
                    match message {
                        SyncMessage::Rows { images, .. } => {
                            for image in images.iter_mut() {
                                unreadable.remove(&(
                                    image.table.clone(),
                                    RowUuid::from_bytes(image.id),
                                    image.key.clone(),
                                ));
                                inner.ship_deltas(&mut shipped, image).await?;
                            }
                        }
                        SyncMessage::AccessLost { table, id, key, .. } => {
                            shipped.remove(&(table.clone(), *id, key.clone()));
                            let row = RowUuid::from_bytes(*id);
                            if inner.current_image(table, row, key).await?.is_some()
                                || inner.is_withheld(table, row, key).await?
                            {
                                unreadable.insert((table.clone(), row, key.clone()));
                            }
                        }
                        _ => {}
                    }
                }
                let subscriber = {
                    let session = &mut inner.sessions.borrow_mut()[index];
                    session.shipped = shipped;
                    session.unreadable = unreadable;
                    SubscriberId {
                        slot: index,
                        generation: session.generation,
                    }
                };
                // Rows carry annotations and fates for their marks (SPEC 8 §8.3, §8.4.1).
                let out = with_fate_extras(with_merges(out, merges), fate_extras);
                let versioned_rows = self.session_features(index) & FEATURE_ROWS_V1 != 0;
                for mut message in out {
                    if !versioned_rows {
                        strip_history_floors(&mut message);
                    }
                    // A failed or backed-up client is dropped, never waited
                    // on: one slow client must not stall the others, and its
                    // replica is coherent only with every message. It
                    // reconnects and resumes from its last settled seq. The
                    // host tells it why (see `take_closed_subscribers`): a
                    // backed-up one may reconnect, one sent a message that
                    // cannot be encoded would fail the same way again.
                    // Logged once sent: a message the session never got is not.
                    let logged = log_enabled().then(|| message.clone());
                    let Some(transport) = self.inner.transports.borrow().get(&subscriber).cloned()
                    else {
                        break;
                    };
                    let sent = transport.transport.borrow_mut().send(message);
                    if let Some(message) = &logged
                        && sent.is_ok()
                    {
                        log_message("store→session", message);
                    }
                    if let Err(error) = sent {
                        if let Some(message) = &logged {
                            tracing::debug!(
                                target: "jazz::sync",
                                hop = "store→session",
                                kind = message.kind(),
                                %error,
                                "send failed: the session closes",
                            );
                        }
                        let code = match error {
                            TransportError::Backpressure => ErrorCode::Backpressure,
                            TransportError::Failed(_) => ErrorCode::Protocol,
                        };
                        if let Some(closed) = inner.closed.borrow_mut().as_mut() {
                            closed.push((
                                subscriber,
                                Error::new(code, format!("could not send to this session: {error}")),
                            ));
                        }
                        self.inner.transports.borrow_mut().remove(&subscriber);
                        let released = inner.sessions.borrow_mut()[index].close(&dropped);
                        for (query, binding, include_deleted, view) in released {
                            inner.release_remote(
                                &query,
                                &binding,
                                include_deleted,
                                &view,
                                RemoteReach::REMOTE,
                            );
                        }
                        inner.forget_relayed(index);
                        break;
                    }
                }
                Ok::<(), Error>(())
            }
            .await;
            if let Err(error) = fanned {
                let subscriber = self.subscriber_at(index);
                tracing::warn!(
                    target: "jazz::sync",
                    slot = index,
                    %error,
                    "fanning out failed: the session closes",
                );
                self.inner.transports.borrow_mut().remove(&subscriber);
                SessionControl::Disconnect(subscriber).apply(inner);
                if let Some(closed) = inner.closed.borrow_mut().as_mut() {
                    closed.push((subscriber, error));
                }
            }
        }
        Ok(())
    }

    /// A handle that reads and writes through session `index`'s schema.
    /// Session `index`'s relayed LocalFirst subscriptions whose first-load
    /// wait ran out, or whose upstream can no longer answer (its link
    /// failed), before the upstream answered: from now on each is this
    /// store's result, settled at once, as when the upstream cannot answer.
    /// The upstream subscription it keeps fills the store when it answers.
    async fn serve_due_first_loads(&self, index: usize) -> Result<(), Error> {
        let now = Instant::now();
        let due: Vec<(u64, FirstLoadWait)> = {
            let inner = self.inner.without_overlay();
            let unanswerable = inner
                .client()
                .is_none_or(|client| !may_wait(client.hint.get()));
            let session = &mut inner.sessions.borrow_mut()[index];
            let ids: Vec<u64> = session
                .first_load
                .iter()
                .filter(|(_, wait)| unanswerable || wait.until <= now)
                .map(|(id, _)| *id)
                .collect();
            let due = ids
                .into_iter()
                .filter_map(|id| session.first_load.remove(&id).map(|wait| (id, wait)))
                .collect();
            if let Some(next) = session.first_load.values().map(|wait| wait.until).min() {
                inner.wakes.wake_at(next);
                if let Some(client) = inner.client() {
                    inner.wakes.note_link(client.hint.get());
                }
            }
            due
        };
        for (id, wait) in due {
            let policy = {
                let inner = self.inner.without_overlay();
                // Answered and sent meanwhile: it already lists the
                // upstream's result.
                if !matches!(
                    inner.sessions.borrow()[index].subs.get(&id),
                    Some((.., false))
                ) {
                    continue;
                }
                inner.session_policy(index)
            };
            let db = self.session_db(index).await;
            let inner = db.inner.without_overlay();
            let authority = inner.authority.get();
            let (queue, group) = inner
                .subscribe_member(
                    &wait.prepared,
                    policy,
                    wait.read,
                    SettledBy::Always(authority),
                    fanout::Backlog::Replica,
                    false,
                )
                .await?;
            let session = &mut inner.sessions.borrow_mut()[index];
            if let Some((_, _, windowed, _)) = session.subs.remove(&id) {
                session.subs.insert(id, (queue, group, windowed, false));
                let dropped = inner.fan.borrow().dropped.clone();
                dropped.set(dropped.get() + 1);
            }
        }
        Ok(())
    }

    /// A handle on this store under its stored view, which replicated
    /// writes apply under, governed by session `index`'s policies: its
    /// bundle's when it is pinned.
    async fn stored_db_for(&self, index: usize) -> Db<Driver> {
        let inner = self.inner.without_overlay();
        let view = inner.session_stored_view(index).await;
        Db {
            inner: self.inner.clone(),
            view: Some(view),
            defer_fetches: self.defer_fetches,
            origin: None,
        }
    }

    /// The schema whose policies this handle's reads and writes are
    /// governed by: its view's, else the current schema's.
    fn view_policies(&self) -> Rc<Schema> {
        let schema = self.operation_schema();
        schema.policies_from.clone().unwrap_or(schema)
    }

    /// The read a session's result settled under another bundle ran as
    /// (see [`Store::settled_view`]): `query` prepared as `prepare` prepares
    /// it, on a handle that reads by that bundle's policies.
    async fn settled_under(
        &self,
        index: usize,
        since: Option<&Since>,
        context: Option<[u8; 32]>,
        prepare: impl FnOnce(&Db<Driver>) -> Result<PreparedQuery, Error>,
    ) -> Result<Option<Then>, Error> {
        let Some(settled) = since
            .and_then(|since| since.context)
            .filter(|settled| Some(*settled) != context)
        else {
            return Ok(None);
        };
        let Some((view, policies)) = self
            .inner
            .without_overlay()
            .settled_view(index, settled)
            .await?
        else {
            return Ok(None);
        };
        let db = Db {
            inner: self.inner.clone(),
            view: Some(view),
            defer_fetches: self.defer_fetches,
            origin: None,
        };
        // A query the old bundle's schema cannot prepare (a renamed table
        // or column) opens fresh.
        let Ok(prepared) = prepare(&db) else {
            return Ok(None);
        };
        Ok(Some(Then { prepared, policies }))
    }

    async fn session_db(&self, index: usize) -> Db<Driver> {
        let view = self.inner.without_overlay().session_schema(index).await;
        Db {
            inner: self.inner.clone(),
            view,
            defer_fetches: self.defer_fetches,
            origin: None,
        }
    }

    /// Answer session `index`'s `FetchMergeInputs` from this store: a
    /// `Rows` with what the reader may read of the inputs (SPEC 8
    /// §8.4). `false`: this store lacks some of them (a relay), and nothing
    /// was sent, unless `partial` (the relay's upstream has answered).
    async fn answer_merge_fetch(
        &self,
        index: usize,
        fetch: &MergeFetch,
        partial: bool,
    ) -> Result<bool, Error> {
        let inner = self.inner.without_overlay();
        let row = RowUuid::from_bytes(fetch.row);
        // Only an encrypted text cell has merge inputs.
        if !inner.sealed_columns(&fetch.table).contains(&fetch.column) {
            return Ok(true);
        }
        let policy = inner.session_policy(index);
        let policies = inner.session_policies(index);
        let mut extras = MergeExtras::default();
        inner
            .merge_inputs(
                (&fetch.table, row, &fetch.branch),
                &fetch.column,
                fetch.at,
                (&policies, policy),
                false,
                true,
                &inner.session_view_bases(index),
                &mut extras,
            )
            .await?;
        if extras.incomplete && !partial {
            return Ok(false);
        }
        let extras = inner.with_tx_ids(extras).await?;
        if !extras.is_empty() {
            inner.sessions.borrow_mut()[index]
                .outbox
                .push(SyncMessage::Rows {
                    images: extras.images,
                    tx_ids: extras.tx_ids,
                    merges: extras.merges,
                    fates: Vec::new(),
                });
        }
        Ok(true)
    }

    /// Session `index`'s parked `FetchMergeInputs` (a relay's), answered
    /// once its store holds the inputs, or as they are once the upstream
    /// has had `MERGE_FETCH_WAIT` to answer.
    async fn retry_merge_fetches(&self, index: usize) -> Result<(), Error> {
        let parked = std::mem::take(
            &mut self.inner.without_overlay().sessions.borrow_mut()[index].merge_fetches,
        );
        let mut still = Vec::new();
        for (fetch, since) in parked {
            let partial = since.elapsed() >= MERGE_FETCH_WAIT;
            if !self.answer_merge_fetch(index, &fetch, partial).await? {
                still.push((fetch, since));
            }
        }
        self.inner.without_overlay().sessions.borrow_mut()[index]
            .merge_fetches
            .extend(still);
        Ok(())
    }

    /// The [`Db::encryption_stage_version`] session `index` is owed: the
    /// store's ([`Self::stages_to_tell`]), once the session was welcomed
    /// over a link that negotiated [`crate::wire::FEATURE_ENCRYPTION_STAGE`],
    /// unless it was sent it already.
    fn stage_owed(&self, index: usize) -> Option<u64> {
        let inner = self.inner.without_overlay();
        let version = inner.encryption_stage_version.get();
        self.stages_to_tell()?;
        {
            let sessions = inner.sessions.borrow();
            let session = &sessions[index];
            if !session.open
                || session.welcome_owed
                || session.known_catalogue.is_none()
                || session.stage_told == Some(version)
            {
                return None;
            }
        }
        (self.session_features(index) & crate::wire::FEATURE_ENCRYPTION_STAGE != 0)
            .then_some(version)
    }

    /// The encryption stage this store tells its sessions: the one it
    /// holds; with none, `Accept` on an authority with no upstream (what a
    /// stage never set means, so a client waiting for its core's stage is
    /// never left waiting), and on a replica or relay whose upstream link
    /// was welcomed without [`crate::wire::FEATURE_ENCRYPTION_STAGE`] (an
    /// upstream that will send none, which its own clients read as
    /// `Accept`); otherwise nothing, so a replica or relay passes on only
    /// what its upstream sent.
    fn stages_to_tell(&self) -> Option<crate::protocol::EncryptionStages> {
        let inner = self.inner.without_overlay();
        if let Some(stages) = inner.encryption_stage.borrow().clone() {
            return Some(stages);
        }
        (inner.publishes_catalogue() || self.upstream_sends_encryption_stage() == Some(false))
            .then(|| crate::protocol::EncryptionStage::Accept.into())
    }

    /// The optional wire features session `index`'s link negotiated.
    fn session_features(&self, index: usize) -> crate::wire::WireFeatures {
        let subscriber = {
            let inner = self.inner.without_overlay();
            let sessions = inner.sessions.borrow();
            SubscriberId {
                slot: index,
                generation: sessions[index].generation,
            }
        };
        self.inner
            .transports
            .borrow()
            .get(&subscriber)
            .map_or(crate::wire::FEATURE_NONE, |port| {
                port.transport.borrow().features()
            })
    }

    async fn serve(&self, index: usize, message: SyncMessage) -> Result<(), Error> {
        let (identity, claims) = {
            let inner = self.inner.without_overlay();
            let session = &inner.sessions.borrow()[index];
            (session.identity, session.claims.clone())
        };
        let claims = claims.filter(|_| identity != AuthorSubject::SYSTEM);
        let vouched = claims.clone().map(|claims| (identity, claims));
        self.with_claims(vouched, async || {
            self.serve_as(index, message, claims).await
        })
        .await
    }

    /// Restore this author's prior claims when the request finishes or is cancelled.
    async fn with_claims<R>(
        &self,
        vouched: Option<(AuthorSubject, BTreeMap<String, Value>)>,
        f: impl AsyncFnOnce() -> R,
    ) -> R {
        let Some((author, claims)) = vouched else {
            return f().await;
        };
        struct Restore<'a, Driver: SqlConnection + Send> {
            db: &'a Db<Driver>,
            author: AuthorSubject,
            previous: Option<BTreeMap<String, Value>>,
        }
        impl<Driver: SqlConnection + Send> Drop for Restore<'_, Driver> {
            fn drop(&mut self) {
                let mut claims = self.db.inner.claims.borrow_mut();
                match self.previous.take() {
                    Some(previous) => claims.insert(self.author, previous),
                    None => claims.remove(&self.author),
                };
            }
        }
        let previous = self.inner.claims.borrow_mut().insert(author, claims);
        let _restore = Restore {
            db: self,
            author,
            previous,
        };
        f().await
    }

    async fn serve_as(
        &self,
        index: usize,
        message: SyncMessage,
        claims: Option<BTreeMap<String, Value>>,
    ) -> Result<(), Error> {
        let identity = self.inner.without_overlay().sessions.borrow()[index].identity;
        // A subscription's group keeps the session's claims for later runs.
        let with_claims = |prepared: PreparedQuery| match &claims {
            Some(claims) => prepared.with_identity_claims(identity, claims.clone()),
            None => prepared,
        };
        let policy = self.inner.without_overlay().session_policy(index);
        let policies = self.inner.without_overlay().session_policies(index);
        // Queries and held rows name tables and columns as the client's
        // schema version does; commits by stored names (see below).
        let db = self.session_db(index).await;
        let active_schema = db.operation_schema();
        match message {
            SyncMessage::Read {
                id,
                query,
                binding,
                include_deleted,
                tier,
                wait,
                view,
                since,
                span: ReadSpan::Live,
            } => {
                let local = tier == ReadTier::LocalOnly;
                let prepared = with_claims(db.prepare_query_bound(&query, binding)?);
                let windowed = crate::db::is_windowed(&query);
                // The result is kept in the read's view: a branch view's
                // head over its live or frozen base (SPEC 11.5).
                let viewed = {
                    let opts = ReadOpts {
                        read_view: crate::protocol::ReadViewSpec {
                            source: (*view).clone(),
                            include_deleted,
                        },
                        ..ReadOpts::default()
                    };
                    // A session's read is served as this store holds it.
                    ReadSpec {
                        position: Position::Current,
                        ..ReadSpec::of(&opts, db.inner.without_overlay()).await?
                    }
                };
                let resume_read = viewed.clone();
                // A relay serves what its upstream lists, settled once the
                // upstream answers: its own store may be cold. A Remote
                // read waits for that answer however long it takes, its
                // link down or no server at all: only the authority
                // confirms a remote result. A LocalFirst one with a
                // first-load wait waits for it while the upstream may
                // answer, and is served from this store once the wait runs
                // out or the upstream can no longer answer. Any other
                // LocalFirst read serves this store, settled at once, as a
                // one-shot one does: a zero wait is `FirstLoad::Deliver`,
                // never "until the upstream answers". The upstream
                // subscription it keeps fills the store, and the read
                // follows it as deltas. Settled here, it stays at this
                // store's tier: the upstream's global answer is not
                // forwarded to it.
                let upstream = db
                    .inner
                    .without_overlay()
                    .client()
                    .map(|client| may_wait(client.hint.get()));
                let attached = if upstream.is_some() && !local {
                    db.attach_remote(&prepared, include_deleted, &view, RemoteReach::REMOTE)
                        .await
                } else {
                    None
                };
                let strict = tier == ReadTier::Remote && wait.is_none();
                let relayed = attached
                    .as_ref()
                    .filter(|_| strict || (upstream == Some(true) && wait.is_some()));
                if relayed.is_some()
                    && let Some(until) = wait.and_then(wait_until)
                {
                    let inner = self.inner.without_overlay();
                    inner.sessions.borrow_mut()[index].first_load.insert(
                        id,
                        FirstLoadWait {
                            until,
                            prepared: prepared.clone(),
                            read: viewed.clone(),
                        },
                    );
                    inner.wakes.wake_at(until);
                    if let Some(client) = inner.client() {
                        inner.wakes.note_link(client.hint.get());
                    }
                }
                let inner = db.inner.without_overlay();
                let namespace = inner.identity_namespace(&active_schema).await?;
                let support = Rc::new(inner.support_of(&active_schema, &query, namespace)?);
                let authority = inner.authority.get();
                let dormant = inner.sessions.borrow()[index].restoring
                    && upstream.is_none()
                    && since.is_none();
                let subscribed = inner
                    .subscribe_member(
                        &prepared,
                        policy,
                        ReadSpec {
                            // A Remote one leaves out this replica's pending
                            // versions: only the authority confirms them.
                            settled_only: relayed.is_some() && tier == ReadTier::Remote,
                            ..viewed
                        },
                        match relayed {
                            // Settled as far as its upstream read is now.
                            Some((_, signal)) => SettledBy::Link(signal.clone()),
                            None => SettledBy::Always(authority),
                        },
                        fanout::Backlog::Replica,
                        dormant,
                    )
                    .await;
                if attached.is_some() {
                    match &subscribed {
                        Ok(_) => {
                            let read = (
                                prepared.query.clone(),
                                prepared.binding.clone(),
                                include_deleted,
                                (*view).clone(),
                            );
                            inner.sessions.borrow_mut()[index].relayed.insert(id, read);
                            // A read with an upstream read settles as far as
                            // that read (never short of the connection's
                            // position) while this store relays: with no
                            // server it serves the read itself and settles it
                            // here, and once one is back, as far again.
                            if let Some((key, _)) = attached.as_ref() {
                                inner.sessions.borrow_mut()[index].settles.insert(
                                    id,
                                    RelayedSettle {
                                        key: key.clone(),
                                        sent: None,
                                        global: false,
                                        remote: tier == ReadTier::Remote,
                                        refused: false,
                                    },
                                );
                            }
                        }
                        Err(_) => inner.release_remote(
                            &prepared.query,
                            &prepared.binding,
                            include_deleted,
                            &view,
                            RemoteReach::REMOTE,
                        ),
                    }
                }
                let (queue, group) = subscribed?;
                inner.sessions.borrow_mut()[index]
                    .subs
                    .insert(id, (queue, group, windowed, false));
                // A session reads by its bundle's policies and its claims: it
                // resumes only from a result settled under the same ones
                // (others may have shown other rows), else opens fresh.
                // One settled under another bundle with the same claims (a
                // deploy re-pins the session to a new one) resumes from what
                // that bundle's policies showed.
                let context = inner.read_context(index);
                let then = db
                    .settled_under(index, since.as_ref(), context, |db| {
                        Ok(with_claims(
                            db.prepare_query_bound(&query, prepared.binding.clone())?,
                        ))
                    })
                    .await?;
                if let Some(since) =
                    since.filter(|since| since.context == context || then.is_some())
                {
                    let resume = inner
                        .resume_from(
                            &prepared,
                            policy,
                            &resume_read,
                            &support,
                            Settled {
                                since: since.through,
                                then: then.as_ref(),
                            },
                            false,
                        )
                        .await?;
                    if let Some(resume) = resume {
                        inner.sessions.borrow_mut()[index].resume.insert(id, resume);
                    }
                }
                inner.sessions.borrow_mut()[index]
                    .support
                    .insert(id, support);
            }
            // A cell's merge inputs the replica lacks (SPEC 8 §8.4), under
            // the row's read policy. A relay that cannot answer whole yet
            // asks its upstream and answers once it can.
            SyncMessage::FetchMergeInputs {
                table,
                branch,
                row,
                column,
                at,
            } => {
                if !self
                    .inner
                    .without_overlay()
                    .merges_on_link(self.session_features(index))
                {
                    return Err(unsupported(
                        "FetchMergeInputs over a link that did not negotiate encrypted text merges",
                    ));
                }
                let fetch = MergeFetch {
                    table,
                    branch,
                    row,
                    column,
                    at,
                };
                if !self.answer_merge_fetch(index, &fetch, false).await? {
                    let inner = self.inner.without_overlay();
                    inner.fetch_merge_upstream(&fetch);
                    let fetches = &mut inner.sessions.borrow_mut()[index].merge_fetches;
                    if fetches.len() >= MAX_PARKED_MERGE_FETCHES {
                        fetches.remove(0);
                    }
                    fetches.push((fetch, Instant::now()));
                }
            }
            // Rows the replica could not apply a delta to: each ships
            // whole (or as an eviction), as the replica lacks the version
            // the delta was made over.
            SyncMessage::ResendWhole { rows } => {
                let inner = self.inner.without_overlay();
                let identity = inner.sessions.borrow()[index].identity;
                // A seq names a version this session's own commit produced:
                // any other is not the session's to ask for (it may be one
                // the session could not read when it was current).
                let mut own = Vec::with_capacity(rows.len());
                for (.., seq) in &rows {
                    let at = Pos::at(*seq);
                    own.push((*seq > 0 && inner.committed_by(at, &identity).await?).then_some(at));
                }
                let session = &mut inner.sessions.borrow_mut()[index];
                for ((table, id, key, _), own) in rows.into_iter().zip(own) {
                    session.shipped.remove(&(table.clone(), id, key.clone()));
                    let row = (table, RowUuid::from_bytes(id), key);
                    if let Some(at) = own {
                        session
                            .committed
                            .push((row.0.clone(), row.1, row.2.clone(), (at, None)));
                    }
                    session.asked_whole.insert(row.clone());
                    session.touched.insert(row);
                }
            }
            // Declares the version the client reads by, and owes the
            // `Welcome` with the catalogue the client lacks.
            SyncMessage::Join { version, known } => {
                let inner = self.inner.without_overlay();
                let session = &mut inner.sessions.borrow_mut()[index];
                session.version = Some(crate::ids::SchemaVersionId::from_bytes(version));
                session.schema = None;
                session.known_catalogue = Some(known.into_iter().collect());
                session.catalogue_owed = true;
                session.told = None;
                session.welcome_owed = true;
            }
            SyncMessage::Unsubscribe { id } => {
                let inner = self.inner.without_overlay();
                inner.sessions.borrow_mut()[index].support.remove(&id);
                inner.sessions.borrow_mut()[index].first_load.remove(&id);
                inner.sessions.borrow_mut()[index].resume.remove(&id);
                inner.sessions.borrow_mut()[index].settles.remove(&id);
                // Rows only this subscription covered go cold: the client
                // keeps them, unwatched, until a subscription covers them
                // again and its opening brings them up to date.
                inner.sessions.borrow_mut()[index].watch.release(id);
                inner.sessions.borrow_mut()[index].held.release(id);
                if let Some((query, binding, include_deleted, view)) =
                    inner.sessions.borrow_mut()[index].relayed.remove(&id)
                {
                    inner.release_remote(
                        &query,
                        &binding,
                        include_deleted,
                        &view,
                        RemoteReach::REMOTE,
                    );
                }
                let removed = inner.sessions.borrow_mut()[index].subs.remove(&id);
                if let Some((queue, group, ..)) = removed {
                    let dropped = inner.fan.borrow().dropped.clone();
                    dropped.set(dropped.get() + 1);
                    // Rows the result lost since the last tick were not
                    // re-checked yet: the client may still hold them.
                    let events: Vec<SubscriptionEvent> = queue.borrow_mut().drain_all();
                    if let Some(group) = group.upgrade() {
                        let table = group.borrow().root().to_owned();
                        for event in events {
                            let SubscriptionEvent::Delta { removed, .. } = event else {
                                continue;
                            };
                            for gone in removed {
                                let id = gone.row_uuid.0.as_bytes().to_vec();
                                for image in
                                    inner.images_where(&table, false, "id = ?1", &[&id]).await?
                                {
                                    inner.sessions.borrow_mut()[index].touched.insert((
                                        table.clone(),
                                        gone.row_uuid,
                                        image.key,
                                    ));
                                }
                            }
                        }
                    }
                }
            }
            SyncMessage::CheckAllowed { id, action, acting } => {
                // As for a commit: a trusted link may ask for a session it
                // vouches for; a session link only for its own.
                let result = match (async {
                    let who = commit_who(policy, &acting)?;
                    {
                        self.inner
                            .without_overlay()
                            .check_acts_pinned(index, policy, who)
                            .await
                            .map(|()| who)
                    }
                })
                .await
                {
                    Ok(who) => {
                        let identity = match who {
                            Who::Session(author) => Some(author),
                            _ => policy,
                        };
                        let vouched = vouched(policy, who, acting);
                        self.with_claims(vouched, async || {
                            self.advise(identity, index, action).await
                        })
                        .await
                    }
                    Err(_) => PermissionAdvice::Denied,
                };
                self.inner.without_overlay().sessions.borrow_mut()[index]
                    .outbox
                    .push(SyncMessage::CheckAllowedResult { id, result });
            }
            SyncMessage::Read {
                id,
                query,
                binding,
                include_deleted,
                tier,
                wait,
                view,
                since,
                span: ReadSpan::Once { at },
            } => {
                // The position the read is as of, counted at this store:
                // refused before anything is asked or served.
                let pinned = at.map(Pos::at);
                // A relay asks its upstream first for a Remote read, then
                // serves it from its store once the answer's rows are in
                // it; the read waits for that answer while the link is down
                // or there is no server, since only the authority confirms
                // a remote result. A read with a wait is asked the same way
                // while the upstream may answer, and served once it does or
                // the wait runs out. Any other LocalFirst read is served
                // now, and its upstream's answer refreshes the store for
                // the next. A read as of a snapshot reference is this
                // store's: the reference names commits it settled.
                let snapshot = frozen_at(&view).cloned();
                let (relay, refresh) = if matches!(*view, ReadViewSourceSpec::Snapshot { .. }) {
                    (None, false)
                } else {
                    let inner = self.inner.without_overlay();
                    let answered = inner.sessions.borrow_mut()[index]
                        .fetched_upstream
                        .remove(&id);
                    let client = inner.client();
                    let upstream = client
                        .as_ref()
                        .is_some_and(|client| may_wait(client.hint.get()));
                    let waits = upstream && tier != ReadTier::LocalOnly && wait.is_some();
                    let strict = client.is_some() && tier == ReadTier::Remote && wait.is_none();
                    (
                        (!answered && (strict || waits)).then_some(strict),
                        upstream && !answered && tier == ReadTier::LocalFirst && !waits,
                    )
                };
                if refresh {
                    let prepared = db.prepare_query_bound(&query, binding.clone())?;
                    let inner = self.inner.without_overlay();
                    let upstream = {
                        let client = &mut *inner.client_mut().expect("client");
                        let upstream = client.next_id;
                        client.next_id += 1;
                        upstream
                    };
                    let upstream_since = inner
                        .register_once_read(
                            upstream,
                            &remote_query(&prepared.query),
                            &prepared.binding,
                            include_deleted,
                            &view,
                            at,
                        )
                        .await;
                    let client = &mut *inner.client_mut().expect("client");
                    client
                        .port
                        .queues
                        .outbox
                        .borrow_mut()
                        .push(SyncMessage::Read {
                            id: upstream,
                            query: Box::new(remote_query(&prepared.query).into_owned()),
                            binding: prepared.binding.clone(),
                            include_deleted,
                            tier: ReadTier::Remote,
                            wait: None,
                            view: view.clone(),
                            since: upstream_since,
                            span: ReadSpan::Once { at },
                        });
                }
                if let Some(strict) = relay {
                    let prepared = db.prepare_query_bound(&query, binding.clone())?;
                    let inner = self.inner.without_overlay();
                    let upstream = {
                        let client = &mut *inner.client_mut().expect("client");
                        let upstream = client.next_id;
                        client.next_id += 1;
                        upstream
                    };
                    let upstream_since = inner
                        .register_once_read(
                            upstream,
                            &remote_query(&prepared.query),
                            &prepared.binding,
                            include_deleted,
                            &view,
                            at,
                        )
                        .await;
                    let client = &mut *inner.client_mut().expect("client");
                    client.answers.insert(upstream, None);
                    let ask = SyncMessage::Read {
                        id: upstream,
                        query: Box::new(remote_query(&prepared.query).into_owned()),
                        binding: prepared.binding.clone(),
                        include_deleted,
                        tier: ReadTier::Remote,
                        wait: None,
                        view: view.clone(),
                        since: upstream_since,
                        span: ReadSpan::Once { at },
                    };
                    client.port.queues.outbox.borrow_mut().push(ask.clone());
                    let until = wait.and_then(wait_until);
                    if !strict {
                        if let Some(until) = until {
                            inner.wakes.wake_at(until);
                        }
                        inner.wakes.note_link(client.hint.get());
                    }
                    client.relayed_fetches.push(RelayedFetch {
                        upstream,
                        session: index,
                        ask,
                        strict,
                        until,
                        message: SyncMessage::Read {
                            id,
                            query,
                            binding,
                            include_deleted,
                            tier,
                            wait,
                            view,
                            since,
                            span: ReadSpan::Once { at },
                        },
                    });
                    return Ok(());
                }
                let prepared = with_claims(db.prepare_query_bound(&query, binding)?);
                let inner = db.inner.without_overlay();
                // A history read ships versions of its source table.
                let history = history_source_table(&query.table);
                let table = active_schema
                    .stored_table(history.unwrap_or(&query.table))?
                    .to_owned();
                // A strict Remote read leaves out this replica's pending
                // versions, and the cached rows its upstream no longer lists
                // for it: only the authority confirms them. One with a wait
                // (a serializable snapshot) takes this replica's view.
                let strict = tier == ReadTier::Remote && wait.is_none() && inner.client().is_some();
                // The commits a snapshot reference names, as this store
                // settled them: the reader resolves the reference with them.
                let mut named = Vec::new();
                for dot in snapshot.iter().flat_map(|snapshot| &snapshot.dots) {
                    let (node, tx) = (*dot.node.as_bytes(), dot.time.0);
                    // At the authority's position or this store's own.
                    if let Some(Some(at)) = inner.settled(node, tx).await? {
                        named.push((at, node, tx));
                    }
                }
                let opts = ReadOpts {
                    read_view: crate::protocol::ReadViewSpec {
                        source: *view,
                        include_deleted,
                    },
                    ..ReadOpts::default()
                };
                let viewed = match ReadSpec::of(&opts, inner).await {
                    // A session's read is served as this store holds it.
                    Ok(viewed) => ReadSpec {
                        position: Position::Current,
                        ..viewed
                    },
                    Err(error) => {
                        inner.sessions.borrow_mut()[index]
                            .outbox
                            .push(SyncMessage::Refused {
                                id,
                                code: error.code,
                                message: error.message,
                            });
                        return Ok(());
                    }
                };
                let read = ReadSpec {
                    position: Position::Current,
                    cut: viewed.cut.or(pinned.map(Cut::at)),
                    include_deleted,
                    settled_only: strict,
                    view: viewed.view,
                    splices: Vec::new(),
                    local_only: false,
                };
                let owner = inner.owner();
                let schema = prepared.source_schema(&owner);
                let namespace = inner.identity_namespace(schema).await?;
                let support = inner.support_of(schema, &prepared.query, namespace)?;
                let resume = if at.is_none()
                    && matches!(opts.read_view.source, ReadViewSourceSpec::Current)
                {
                    // Only from a result settled under this session's bundle
                    // and claims.
                    let context = inner.read_context(index);
                    let then = db
                        .settled_under(index, since.as_ref(), context, |db| {
                            Ok(with_claims(
                                db.prepare_query_bound(&query, prepared.binding.clone())?,
                            ))
                        })
                        .await?;
                    match since.filter(|since| since.context == context || then.is_some()) {
                        Some(since) => {
                            inner
                                .resume_from(
                                    &prepared,
                                    policy,
                                    &read,
                                    &support,
                                    Settled {
                                        since: since.through,
                                        then: then.as_ref(),
                                    },
                                    prepared.request_claims.is_some(),
                                )
                                .await?
                        }
                        None => None,
                    }
                } else {
                    None
                };
                // The answer ships stored images, never these rows' cells:
                // an authority that never has to fetch a leaf (no chunk
                // store, or one whose lookups always answer at once,
                // including that a leaf is not there) does not decode
                // them. A relay does, and so does an authority whose chunk
                // store answers only later: there a missing chunk is what
                // makes the read wait for the fetch before it answers.
                let local = inner.client().is_none() && inner.chunks.never_fetches();
                // A relayed read that admits its rows by other rows is
                // served the rows its upstream listed, read without its
                // window. Taken once the rows are read: a read still
                // waiting for chunks fails before that, and is served again.
                let listing = inner.sessions.borrow()[index]
                    .fetched_listed
                    .get(&id)
                    .cloned();
                let run = match &listing {
                    Some(_) => listed_read(&prepared),
                    None => std::borrow::Cow::Borrowed(&prepared),
                };
                let mut rows = if local && !session_read_decodes_cells() {
                    inner.run_without_cells(&run, policy, &read).await?
                } else {
                    inner.run(&run, policy, &read).await?
                };
                inner.sessions.borrow_mut()[index]
                    .fetched_listed
                    .remove(&id);
                if let Some((through, listed)) = &listing {
                    listed_only(&query, &mut rows, *through, listed);
                }
                let unchanged: HashSet<RowUuid> = rows
                    .iter()
                    .filter(|row| {
                        resume.as_ref().is_some_and(|resume| {
                            row.seq <= Pos::at(resume.since)
                                && !resume.merged.contains(&row.id)
                                && resume
                                    .prior
                                    .as_ref()
                                    .is_none_or(|prior| prior.contains(&row.id))
                        })
                    })
                    .map(|row| row.id)
                    .collect();
                let mut images = Vec::new();
                // Seqs of shipped history versions, for their tx ids.
                let mut seqs = BTreeSet::new();
                // A flat join ships each occurrence's joined rows.
                let joined_tables = query
                    .flat_join
                    .iter()
                    .flat_map(|flat| &flat.sources)
                    .map(|source| {
                        let table = &source.table;
                        active_schema
                            .stored_table(history_source_table(table).unwrap_or(table))
                            .map(str::to_owned)
                    })
                    .collect::<Result<Vec<_>, Error>>()?;
                let joined: Vec<_> = rows
                    .iter()
                    .flat_map(|row| {
                        joined_tables
                            .iter()
                            .map(String::as_str)
                            .zip(row.joined_rows())
                    })
                    .collect();
                images.extend(
                    inner
                        .joined_images(&joined, &mut seqs)
                        .await?
                        .into_iter()
                        .flatten(),
                );
                if history.is_some() {
                    let versions = rows.iter().map(|row| (row.id, row.seq));
                    inner
                        .history_versions(&table, versions, &mut images, &mut seqs)
                        .await?;
                } else {
                    let versions: Vec<(RowUuid, Pos)> =
                        rows.iter().map(|row| (row.id, row.seq)).collect();
                    let found = inner.version_images(&table, &versions).await?;
                    for version in &versions {
                        images.extend(found[version].iter().cloned());
                    }
                }
                // Deduplicate the supporting-row walk within this answer.
                // These temporary watches are discarded when it settles;
                // only live reads keep rows current beyond their answer.
                let mut extra = Vec::new();
                let mut watch = Watches::default();
                let mut held = Kept::default();
                let (mut gone, mut followed) = (Vec::new(), HashMap::new());
                let mut follow = Follow {
                    owner: id,
                    identity: policy,
                    policies: inner.session_policies(index),
                    then: resume.as_ref().and_then(|resume| resume.then.clone()),
                    out: &mut extra,
                    watch: &mut watch,
                    held: &mut held,
                    gone: &mut gone,
                    followed: &mut followed,
                };
                for image in &images {
                    let floor = unchanged
                        .contains(&RowUuid::from_bytes(image.id))
                        .then(|| {
                            resume.as_ref().map(|resume| Floor {
                                since: resume.since,
                                diff: resume.prior.is_some(),
                            })
                        })
                        .flatten();
                    inner
                        .follow_support(&support, image, floor, &mut follow)
                        .await?;
                }
                images.retain(|image| !unchanged.contains(&RowUuid::from_bytes(image.id)));
                images.extend(extra);
                // A dependency may have lost access since the checkpoint.
                // Send that correction before acknowledging completeness.
                let mut lost = Vec::new();
                for (table, row, key) in gone {
                    match inner.current_image(&table, row, &key).await? {
                        Some(image)
                            if readable(inner, &policies, &table, row, &key, policy).await? =>
                        {
                            images.push(image)
                        }
                        _ => lost.push(SyncMessage::AccessLost {
                            table,
                            id: *row.0.as_bytes(),
                            key,
                            hidden: false,
                        }),
                    }
                }
                // Under a branch view over a base, the head rows that mask
                // base rows its query matches.
                let schema = prepared.schema.clone().unwrap_or_else(|| inner.owner());
                let mut hidden = Vec::new();
                let masks = if read.view.as_ref().is_some_and(|view| view.base.is_some()) {
                    let tables = inner.read_dependencies_in(
                        &prepared,
                        policy,
                        &read,
                        inner.read_namespace(&prepared).await?,
                    )?;
                    fanout::view_masks(&schema, &prepared, &read, &tables)
                } else {
                    Vec::new()
                };
                for mask in &masks {
                    for (table, row, key) in inner
                        .masking_rows(policy, &inner.session_policies(index), mask)
                        .await?
                    {
                        match inner.current_image(&table, row, &key).await? {
                            Some(image)
                                if readable(inner, &policies, &table, row, &key, policy)
                                    .await? =>
                            {
                                images.push(image)
                            }
                            _ => hidden.push(SyncMessage::AccessLost {
                                table,
                                id: *row.0.as_bytes(),
                                key,
                                hidden: true,
                            }),
                        }
                    }
                }
                // Encrypted text merges: annotations and merge rows with the
                // answer's rows; a relay ships a cell it cannot annotate
                // `Unknown` and asks for the row whole (SPEC 8 §8.4, §8.13).
                let mut merges = Vec::new();
                if inner.merges_on_link(self.session_features(index)) {
                    // The answer's rows are what the reader reads through
                    // its view.
                    let rows: std::rc::Rc<HashSet<RowUuid>> = std::rc::Rc::new(
                        images
                            .iter()
                            .map(|image| RowUuid::from_bytes(image.id))
                            .collect(),
                    );
                    let views: Vec<ViewBase> = masks
                        .iter()
                        .map(|mask| ViewBase {
                            table: mask.table.clone(),
                            head: mask.head.clone(),
                            base: mask.base.clone(),
                            rows: ViewRows::Answer(rows.clone()),
                            cut: mask.base_read.cut.clone(),
                            awaiting: false,
                        })
                        .collect();
                    let (extras, unknown) = inner
                        .merge_extras(&images, (&*policies, policy), &views)
                        .await?;
                    // Shipped flagged `Unknown`: the replica treats the
                    // cells as pending inputs and asks again (SPEC 8 §8.13).
                    for i in unknown {
                        let image = &images[i];
                        inner
                            .ask_annotated((image.table.clone(), image.id, image.key.clone()))
                            .await?;
                    }
                    seqs.extend(extras.history.iter().copied());
                    merges = extras.merges;
                    images.extend(extras.images);
                }
                let mut tx_ids = inner.tx_ids(&seqs).await?;
                tx_ids.extend(named);
                let through = at.unwrap_or_else(|| inner.served_through());
                let authority = inner.client().is_none();
                // Name the writers first: a failure leaves the session as it was.
                inner.mark_written(&mut images).await?;
                let session = &mut inner.sessions.borrow_mut()[index];
                session.unsettled.extend(images.iter().filter_map(|image| {
                    let row = RowUuid::from_bytes(image.id);
                    let key = (image.table.clone(), row, image.key.clone());
                    (!image.at.accepted()).then_some((key, image.at))
                }));
                session.outbox.extend(lost);
                session.outbox.extend(hidden);
                session.outbox.extend(with_merges(
                    rows_messages(images, tx_ids, ROWS_MESSAGE_BYTES),
                    merges,
                ));
                session.outbox.push(SyncMessage::Settled {
                    id,
                    through,
                    members: Some(rows.iter().map(|r| *r.id.0.as_bytes()).collect()),
                    // A strict read at a relay is served once its upstream
                    // answered, from the settled rows alone.
                    global: authority || strict,
                });
            }
            SyncMessage::Commit {
                id,
                clock,
                kind,
                ops,
                acting,
            } => {
                let (node, tx) = (*id.node.as_bytes(), id.time.0);
                // A commit keeps its writer's id at every hop: a link may
                // send one only as a node its identity writes as. A
                // trusted link (a relay forwarding its sessions' commits)
                // may send any.
                let identity = self.inner.without_overlay().sessions.borrow()[index].identity;
                // No session commits as a thin client's writer node: those
                // are the server's, derived per author (`origin_node`).
                if policy.is_some()
                    && (is_origin_node(node)
                        || !self
                            .inner
                            .without_overlay()
                            .claim_node(node, &identity)
                            .await?)
                {
                    let inner = self.inner.without_overlay();
                    let through = inner.served_through();
                    inner.sessions.borrow_mut()[index]
                        .outbox
                        .push(SyncMessage::Fate {
                            id,
                            outcome: Outcome::Refused {
                                through,
                                error: WireError::Rejected {
                                    reason: None,
                                    message: "commit names a node another identity writes as"
                                        .to_owned(),
                                },
                            },
                            global: true,
                        });
                    return Ok(());
                }
                // Its ops name tables and columns by stored names,
                // whichever version wrote them: they apply under the stored
                // view, and one naming what this store does not hold was
                // written under a version it has not deployed.
                let db = self.stored_db_for(index).await;
                // A resend after a reconnect gets the recorded fate, or for
                // a latest-only commit whose entry was dropped, the accepted
                // fate it had (SPEC 4 §4.9).
                let known = match self.inner.without_overlay().applied_fate(node, tx).await? {
                    None if self.inner.without_overlay().dropped(node, tx, &ops).await? => {
                        Some(Ok(()))
                    }
                    known => known,
                };
                let resent = known.is_some();
                // A cross-shard part that already landed holds nothing (its
                // gateway may hold it again for the resend).
                if resent {
                    let part = crate::db::shard::CommitRef { node, tx };
                    let inner = self.inner.without_overlay();
                    inner.forget_hold(part).await?;
                    inner.shard.borrow_mut().landed(part);
                }
                // A commit written under a version this server has not
                // deployed is refused at once, loudly: the app that wrote
                // it was released ahead of its schema (INV-SYNC-52).
                if known.is_none()
                    && (self.inner.without_overlay().session_unadmitted(index)
                        || !self.inner.without_overlay().holds_names(&ops))
                {
                    self.inner
                        .without_overlay()
                        .refuse_undeployed_commit(index, id);
                    return Ok(());
                }
                // What the commit prunes goes by the version its session
                // wrote under (SPEC 4 §4.9): a rolled-back deployment's
                // sessions prune nothing. A relay's link carries its
                // sessions' commits, which prune by the link's version (a
                // known limit: a relay serves one deployment's schema).
                let retention = {
                    let inner = self.inner.without_overlay();
                    inner.retention_of(
                        inner
                            .written_version(index)
                            .unwrap_or(inner.owner_version.get()),
                    )
                };
                let decided = (async {
                    Ok(match known {
                        // A resend's writer may not hold what the commit made of
                        // its rows (its fate was lost, or it reopened while
                        // waiting for rows it could not install): they ship as
                        // they are, unless newer versions do.
                        Some(result) => {
                            let landed = match (
                                &result,
                                self.inner.without_overlay().settled(node, tx).await?,
                            ) {
                                (Ok(()), Some(Some(at))) => Some(at),
                                // Dropped: its rows ship as they are now.
                                (Ok(()), None) => {
                                    let inner = self.inner.without_overlay();
                                    Some(Pos::at(inner.served_through()))
                                }
                                _ => None,
                            };
                            let rows = match landed {
                                Some(at) => (async {
                                    let ops = ops
                                        .into_iter()
                                        .map(from_wire)
                                        .collect::<Result<Vec<_>, _>>()?;
                                    self.inner.without_overlay().resent_rows(&ops, at).await
                                })
                                .await
                                .unwrap_or_default(),
                                None => Vec::new(),
                            };
                            (result, rows, Vec::new())
                        }
                        None => match (async {
                            // A writer that does not take part in encrypted
                            // text merges would build on values as sent and
                            // drop other writers' edits (E2EE §5.7).
                            if let Some(column) =
                                self.inner.without_overlay().authored_sealed_text(&ops)
                                && self.session_features(index)
                                    & crate::wire::FEATURE_ENCRYPTED_TEXT_MERGE
                                    == 0
                            {
                                return Err((
                                    encrypted_text_merge_unsupported(&column),
                                    Vec::new(),
                                ));
                            }
                            let who =
                                commit_who(policy, &acting).map_err(|error| (error, Vec::new()))?;
                            {
                                self.inner
                                    .without_overlay()
                                    .check_acts_pinned(index, policy, who)
                                    .await
                                    .map_err(|error| (error, Vec::new()))?;
                                let (ops, mut roots) = db
                                    .resolve_deltas(policy, ops)
                                    .await
                                    .map_err(|error| (error, Vec::new()))?;
                                roots.extend(
                                    db.proof_roots(policy, &ops)
                                        .await
                                        .map_err(|error| (error, Vec::new()))?,
                                );
                                let possession = crate::large::Possession {
                                    author: receipt_author(&identity),
                                    checked: policy.is_some(),
                                    roots,
                                    settle: Default::default(),
                                };
                                let vouched = vouched(policy, who, acting);
                                self.with_claims(vouched, async || {
                                    db.authorize_commit(
                                        who,
                                        policy,
                                        kind,
                                        ops,
                                        (node, tx),
                                        clock,
                                        possession,
                                        &retention,
                                        false,
                                    )
                                    .await
                                })
                                .await
                            }
                        })
                        .await
                        {
                            // The accepted commit recorded its fate atomically.
                            Ok((rows, echoable)) => (Ok(()), rows, echoable),
                            // Its large values need nodes the chunk store is
                            // still fetching: it is applied again once they
                            // arrive, not refused.
                            Err((error, _))
                                if crate::large::is_missing(&error)
                                    && self.inner.without_overlay().chunks.has_fetch() =>
                            {
                                return Err(error);
                            }
                            Err((error, rows)) => {
                                let inner = self.inner.without_overlay();
                                // Read back by the names the current schema
                                // gives what the commit named by stored ones.
                                let error = Error {
                                    message: inner.by_current_names(&error.message),
                                    ..error
                                };
                                let result = Err(wire_error(&error));
                                inner.record_fate(node, tx, &result).await?;
                                inner.record_settled(node, tx, None).await?;
                                // A refusal is no history's record: a thin
                                // writer's ages out (SPEC 8 §8.14).
                                if is_origin_node(node) {
                                    inner.note_origin_entry(node, tx, true).await?;
                                }
                                (result, rows, Vec::new())
                            }
                        },
                    })
                })
                .await;
                let (result, rows, echoable) = decided?;
                let inner = self.inner.without_overlay();
                // An accepted commit's fate carries the seq it landed at (a
                // resend gets the recorded one), so the replica learns it.
                // Where it landed: this store's own position (the
                // authority's, or a relay's own unsettled one), or for a
                // resend of one a relay already settled upstream, the
                // authority's.
                let landed = match (&result, inner.settled(node, tx).await?) {
                    (Ok(()), Some(Some(at))) => at,
                    _ => Pos::at(inner.served_through()),
                };
                let through = landed.seq;
                // The time this store's clock stamped the commit's writes
                // with, when it just applied it.
                let accepted_at = match inner.last_stamp.get() {
                    (seq, at) if seq == through && !resent && result.is_ok() => Some(at as u64),
                    _ => None,
                };
                // A resend of a commit this relay already settled upstream,
                // past what the relay knows: its Global fate, and the rows
                // that ship with it, wait for the relay's position (see
                // `HeldFate`), as the first fate did.
                let mut held = (result.is_ok()
                    && landed.accepted()
                    && inner
                        .client()
                        .is_some_and(|client| client.holds_fates(landed.seq)))
                .then(HeldShipping::default);
                {
                    let session = &mut inner.sessions.borrow_mut()[index];
                    let holding = held.is_some();
                    let (committed, touched) = match held.as_mut() {
                        Some(held) => (&mut held.committed, &mut held.touched),
                        None => (&mut Vec::new(), &mut Vec::new()),
                    };
                    if result.is_ok() {
                        committed.extend(rows.iter().map(|(table, row, key)| {
                            (
                                table.clone(),
                                *row,
                                key.clone(),
                                versioned(landed, node, tx),
                            )
                        }));
                    }
                    // An accepted commit's rows reconcile as any written row
                    // (and its write-only rows as written); a refused one's
                    // only refresh what the client may read.
                    if result.is_ok() {
                        touched.extend(rows.iter().cloned());
                    } else {
                        session.refused.extend(rows.iter().cloned());
                    }
                    if !holding {
                        session.committed.append(committed);
                        session.touched.extend(touched.drain(..));
                    }
                }
                // A relay's accepted commit is final once its upstream
                // accepts the upload carrying it: the session waits for that
                // fate, not this store's. A relay its host says has no
                // server is the last word on it.
                let upload = result
                    .is_ok()
                    .then(|| inner.client())
                    .flatten()
                    .filter(|_| !landed.accepted())
                    .and_then(|client| client.local_tx(&id))
                    .filter(|tx| {
                        inner
                            .client()
                            .is_some_and(|c| c.pending.borrow().contains(*tx))
                    });
                if let Some(local) = upload {
                    let client = &mut *inner.client_mut().expect("client");
                    client
                        .pending
                        .borrow_mut()
                        .relayed_fates
                        .entry(local)
                        .or_default()
                        .push((index, id, rows));
                    inner.push_durability_ack(index, SyncMessage::Stored { id });
                } else {
                    // A replica's own last word (it has no server) orders
                    // the commit at its own position, but is not the
                    // authority's.
                    let global = landed.accepted();
                    // The rows the writer likely holds as they now are go
                    // as written: fan-out drops their images if still
                    // current, and the writer checks each by its digest.
                    // A replica's last word ships its versions instead.
                    if result.is_ok() && global {
                        let session = &mut inner.sessions.borrow_mut()[index];
                        let echoes = match held.as_mut() {
                            Some(held) => &mut held.echoes,
                            None => &mut session.echoes,
                        };
                        for Echoable { row: row_key, op } in echoable {
                            let (table, row, key) = row_key;
                            echoes.push(Echo {
                                id,
                                op,
                                table,
                                row,
                                key,
                                at: landed,
                            });
                        }
                    }
                    let accepted = result.is_ok();
                    let outcome = match result {
                        Ok(()) => Outcome::accepted(through, accepted_at),
                        Err(error) => Outcome::Refused { through, error },
                    };
                    let fate = SyncMessage::Fate {
                        id,
                        outcome,
                        global,
                    };
                    // A replica's own acceptance is the session's `Local`:
                    // it promises the commit is in this store. A refusal
                    // or the authority's verdict promises nothing local, so
                    // it goes at once, even ahead of held acceptances: a
                    // session settles each commit by its own fate, and a
                    // refusal must reach it while persisting keeps failing.
                    if let Some(held) = held {
                        inner
                            .client_mut()
                            .expect("a relay holds fates")
                            .held_fates
                            .push(HeldFate {
                                at: landed.seq,
                                session: index,
                                fate,
                                touched: held.touched,
                                committed: held.committed,
                                echoes: held.echoes,
                            });
                    } else if accepted && !global {
                        inner.push_durability_ack(index, fate);
                    } else {
                        inner.sessions.borrow_mut()[index].outbox.push(fate);
                    }
                }
            }
            SyncMessage::ChunkRequests { pulls } => {
                let Answered {
                    replies,
                    parked,
                    deferred,
                    store_failed,
                } = db.answer_pulls(policy, pulls).await?;
                let inner = self.inner.without_overlay();
                let session = &mut inner.sessions.borrow_mut()[index];
                session.outbox.extend(replies);
                session.parked_pulls.extend(parked);
                session.deferred_pulls.borrow_mut().extend(deferred);
                // No batch asks again on a store no batch fetches for:
                // the tick does, after a wait ([`StoreRetry`]).
                if let Some((pull, error)) = store_failed.first()
                    && inner.chunks.never_fetches()
                {
                    let now = inner.now_ms();
                    if inner.store_retry.borrow_mut().failed(now) {
                        tracing::warn!(
                            target: "jazz::sync",
                            table = %pull.table,
                            row = ?RowUuid::from_bytes(pull.id),
                            root = %crate::compile::hex(&pull.root),
                            pulls = store_failed.len(),
                            "the chunk store failed to answer a pull; asked again after a wait: {}",
                            error.message
                        );
                    }
                }
                session
                    .store_failed_pulls
                    .borrow_mut()
                    .extend(store_failed.into_iter().map(|(pull, _)| pull));
            }
            SyncMessage::PushChunks { nodes } => {
                let inner = self.inner.without_overlay();
                let author = receipt_author(&inner.sessions.borrow()[index].identity);
                let resumes = self.session_features(index) & crate::wire::FEATURE_CHUNK_RESUME != 0;
                let bytes: u64 = nodes.iter().map(|node| node.bytes.len() as u64).sum();
                let expires = inner.receipt_expiry(&author, resumes, bytes);
                // A relay pushes what its sessions push on to its upstream,
                // ahead of the commits that name it.
                let relay = inner.client().is_some();
                // What a relay's upstream must still store before the
                // session's push is acknowledged (end to end).
                let mut pending = HashSet::new();
                let stored_upstream = inner
                    .client()
                    .map(|client| client.stored_upstream.clone())
                    .unwrap_or_default();
                inner
                    .conn
                    .clone()
                    .scope("jazz_lv_push", async |conn| {
                        for node in nodes {
                            if relay
                                && !stored_upstream.contains(&node.hash)
                                && !crate::large::settled_here(conn, &node.hash).await?
                            {
                                pending.insert(node.hash);
                            }
                            // A node that fails authentication is dropped; a
                            // commit that needs it is then rejected for missing
                            // chunks.
                            let request = node.request();
                            let received = crate::large::receive_pushed(
                                conn,
                                &inner.chunks,
                                &request,
                                node.bytes,
                                expires,
                                &author,
                            )
                            .await;
                            if relay && received.is_ok() {
                                crate::large::mark_unpushed(
                                    conn,
                                    &jazz_types::large_values::ContentHash(request.object_hash),
                                )
                                .await?;
                            } else if received.is_err() {
                                // Dropped: its commit is refused for it,
                                // so nothing waits on it upstream.
                                pending.remove(&request.object_hash);
                            }
                        }
                        Ok(())
                    })
                    .await?;
                inner.sessions.borrow_mut()[index].pushes.push_back(pending);
                inner.flush_push_acks(index);
            }
            SyncMessage::HeldChunks { id, hashes } => {
                let inner = self.inner.without_overlay();
                let author = receipt_author(&inner.sessions.borrow()[index].identity);
                let now = now_ms();
                let max_age =
                    i64::try_from(self.inner.staging_policy.get().max_age_ms).unwrap_or(i64::MAX);
                let held = crate::large::held_receipts(
                    &inner.conn,
                    &hashes,
                    &author,
                    now,
                    now.saturating_add(max_age),
                )
                .await?;
                // Held counts as a push: a relay acknowledges it once its
                // upstream stored the held nodes too.
                let mut pending = HashSet::new();
                if let Some(stored_upstream) =
                    inner.client().map(|client| client.stored_upstream.clone())
                {
                    for (index, hash) in hashes.iter().enumerate() {
                        if held[index / 8] & (1 << (index % 8)) != 0
                            && !stored_upstream.contains(hash)
                            && !crate::large::settled_here(&inner.conn, hash).await?
                        {
                            pending.insert(*hash);
                        }
                    }
                }
                {
                    let session = &mut inner.sessions.borrow_mut()[index];
                    session.outbox.push(SyncMessage::Held { id, held });
                    session.pushes.push_back(pending);
                }
                inner.flush_push_acks(index);
            }
            other => return Err(unsupported(format!("server received {other:?}"))),
        }
        Ok(())
    }

    /// Validate (serializable) and apply one uploaded commit as `identity`.
    /// Returns the rows the client must hear about either way: the rows it
    /// wrote, so a rejected client rebases onto the authority's versions.
    #[allow(clippy::type_complexity)]
    /// A commit's deltas made whole over the versions they name (SPEC
    /// 19.8), each only where `identity` may read that version: naming a
    /// version must not copy what the writer cannot read into its write.
    async fn resolve_deltas(
        &self,
        identity: Option<AuthorSubject>,
        mut ops: Vec<WireOp>,
    ) -> Result<(Vec<WireOp>, BTreeSet<[u8; 32]>), Error> {
        let active_schema = self.operation_schema();
        let policies = self.view_policies();
        let mut roots = BTreeSet::new();
        let unresolved = || {
            Error::new(
                ErrorCode::WriteRejected,
                "a large-value delta names no version of its row the writer may read",
            )
        };
        // A delta stands in for its op's cell, which holds the NULL it
        // replaces, once per column. Checked on the commit alone, before
        // anything stored is read.
        let malformed = |what: &str| {
            Error::new(
                ErrorCode::WriteRejected,
                format!("a large-value delta {what}"),
            )
        };
        for op in &mut ops {
            let mut columns = BTreeSet::new();
            for delta in &op.deltas {
                if !columns.insert(delta.column.as_str()) {
                    return Err(malformed("names a column another delta of its op names"));
                }
                let cell = match &mut op.write {
                    WireWrite::Insert { cells, .. }
                    | WireWrite::Update { cells, .. }
                    | WireWrite::Upsert { cells, .. }
                    | WireWrite::Restore {
                        cells: Some(cells), ..
                    } => cells.get_mut(&delta.column),
                    _ => None,
                };
                let placeholder = cell.is_some_and(|cell| {
                    let (inner, depth) = large_delta::unwrap(cell);
                    matches!(inner, Value::Nullable(None)) && depth == delta.depth
                });
                if !placeholder {
                    return Err(malformed("stands in for no NULL cell of its op"));
                }
            }
        }
        let inner = self.inner.without_overlay();
        for op in &mut ops {
            let deltas = std::mem::take(&mut op.deltas);
            for delta in deltas {
                let table = active_schema.table(op.table())?;
                let stored = table.stored_name(&delta.column).to_owned();
                let (row, cells) = match &mut op.write {
                    WireWrite::Insert { row, cells, .. }
                    | WireWrite::Update { row, cells, .. }
                    | WireWrite::Upsert { row, cells, .. }
                    | WireWrite::Restore {
                        row,
                        cells: Some(cells),
                        ..
                    } => (RowUuid::from_bytes(*row), cells),
                    _ => return Err(unresolved()),
                };
                let seq = delta.delta.seq;
                if !still_readable_version(
                    inner,
                    &policies,
                    &table.stored,
                    row,
                    &delta.key,
                    Pos::at(seq),
                    identity,
                )
                .await?
                {
                    return Err(unresolved());
                }
                let base = inner
                    .version_image(&table.stored, row, &delta.key, Pos::at(seq))
                    .await?
                    .ok_or_else(unresolved)?;
                let (_, old) = base
                    .cells
                    .iter()
                    .find(|(name, _)| *name == stored)
                    .ok_or_else(unresolved)?;
                let old = inner
                    .large_of(&table.stored, &stored, old)
                    .await?
                    .ok_or_else(unresolved)?;
                let value = large_delta::apply(&old, &delta.delta).ok_or_else(unresolved)?;
                roots.insert(value.root.object_hash.0);
                let cell = cells.get_mut(&delta.column).ok_or_else(unresolved)?;
                *cell = large_delta::wrap(Value::Large(Box::new(value)), delta.depth);
            }
        }
        Ok((ops, roots))
    }

    /// Answer pulls (SPEC 19.8): each only where `identity` may read the
    /// version it cites and that version holds its root, and only with
    /// nodes of that tree. Everything else comes back missing, so naming
    /// a hash never reads another row's content. A node only in an
    /// asynchronous chunk store fails the whole batch as missing before
    /// anything is sent: it is answered again once its nodes are fetched.
    ///
    /// One answer carries at most about [`ANSWER_PULL_BYTES`], each node
    /// once: the pulls (and wanted nodes) past it come back deferred, to
    /// be answered once the session's outbox has drained.
    ///
    /// Pulls the chunk store failed to answer are neither missing (the
    /// reader would not ask again until a new version or a reconnect) nor
    /// held (they would hold the session's backlog for the outage): they
    /// come back as `store_failed`, asked again with the store. A node this
    /// store has lost or holds damaged (its chunk store answered it does
    /// not hold it, or its bytes do not match their hash) is missing:
    /// asking again would not cure it.
    async fn answer_pulls(
        &self,
        identity: Option<AuthorSubject>,
        pulls: Vec<WirePull>,
    ) -> Result<Answered, Error> {
        let policies = self.view_policies();
        #[cfg_attr(not(any(test, feature = "testing")), allow(unused_mut))]
        let inner = self.inner.without_overlay();
        let mut replies = Vec::new();
        let mut parked = Vec::new();
        let mut deferred = Vec::new();
        let mut nodes = Vec::new();
        let mut missing = Vec::new();
        let mut size = 0;
        let mut answered = 0;
        let mut sent = std::collections::HashSet::new();
        let mut fetching = false;
        let mut store_failed = Vec::new();
        for pull in pulls {
            if answered >= ANSWER_PULL_BYTES {
                deferred.push(pull);
                continue;
            }
            let row = RowUuid::from_bytes(pull.id);
            // Named as this store counts it: accepted, or its own.
            let at = Some(pull.at);
            // Pulls name the version's table as it is stored, as rows do.
            let image = match (
                policies.by_stored(&pull.table).map(|t| t.stored.as_str()),
                at,
            ) {
                (Some(table), Some(at))
                    if still_readable_version(
                        inner, &policies, table, row, &pull.key, at, identity,
                    )
                    .await? =>
                {
                    inner
                        .version_image(table, row, &pull.key, at)
                        .await?
                        .map(|image| (table, image))
                }
                _ => None,
            };
            let holds = match &image {
                Some((table, image)) => inner.large_roots(table, image).await?.contains(&pull.root),
                None => false,
            };
            if !holds {
                missing.extend(pull.nodes.into_iter().map(|hash| WireChunkRef { hash }));
                continue;
            }
            let span = pull.span.map(|(start, end)| start..end);
            #[cfg(any(test, feature = "testing"))]
            if let Some(remaining) = self.inner.failing_pulls.get().checked_sub(1) {
                self.inner.failing_pulls.set(remaining);
                store_failed.push((
                    pull,
                    Error::new(ErrorCode::Storage, "a pull failure injected by a test"),
                ));
                continue;
            }
            let found = crate::large::pulled(
                &inner.conn,
                &inner.chunks,
                &pull.root,
                &pull.nodes,
                span.clone(),
                PULL_BYTES.min(ANSWER_PULL_BYTES - answered),
                &mut sent,
            )
            .await;
            let (found, foreign, absent, rest, damaged) = match found {
                Err(error) if crate::large::is_missing(&error) => {
                    fetching = true;
                    continue;
                }
                // The chunk store failed to answer for them (a token, a
                // permission, the network): asked again with the store.
                Err(error) if error.code == ErrorCode::Storage => {
                    store_failed.push((pull, error));
                    continue;
                }
                found => found?,
            };
            missing.extend(foreign.into_iter().map(|hash| WireChunkRef { hash }));
            // Lost or damaged here: asking again does not cure it, so the
            // reader is told now, and the damage is reported here.
            for (hash, error) in damaged {
                tracing::warn!(
                    target: "jazz::sync",
                    table = %pull.table,
                    row = ?RowUuid::from_bytes(pull.id),
                    root = %crate::compile::hex(&pull.root),
                    node = %crate::compile::hex(&hash),
                    "a pulled large-value node is answered missing: {}",
                    error.message
                );
                missing.push(WireChunkRef { hash });
            }
            if !rest.is_empty() {
                deferred.push(WirePull {
                    nodes: rest,
                    span: None,
                    ..pull.clone()
                });
            }
            // A relay fetches what it lacks from its upstream, through the
            // version it received, and answers once it arrives; what its
            // upstream cannot answer is missing here too.
            let (fetch, absent): (Vec<_>, Vec<_>) = match inner.client() {
                Some(client) if client.port.connected() => absent.into_iter().partition(|hash| {
                    !client
                        .port
                        .queues
                        .unavailable
                        .borrow()
                        .contains(&ChunkRequest { object_hash: *hash })
                }),
                _ => (Vec::new(), absent),
            };
            missing.extend(absent.into_iter().map(|hash| WireChunkRef { hash }));
            if !fetch.is_empty() {
                inner.chunks.add_demand(
                    fetch.iter().map(|hash| ChunkRequest { object_hash: *hash }),
                    span.clone().map(|span| (pull.root, span)),
                );
                parked.push(WirePull {
                    nodes: fetch,
                    ..pull.clone()
                });
            }
            for (hash, bytes) in found {
                size += bytes.len();
                answered += bytes.len();
                nodes.push(WireChunk { hash, bytes });
                if size >= CHUNK_BATCH_BYTES {
                    replies.push(SyncMessage::Chunks {
                        nodes: std::mem::take(&mut nodes),
                        missing: Vec::new(),
                    });
                    size = 0;
                }
            }
        }
        if fetching {
            return Err(crate::large::missing());
        }
        replies.push(SyncMessage::Chunks { nodes, missing });
        Ok(Answered {
            replies,
            parked,
            deferred,
            store_failed,
        })
    }

    /// The roots of the chunked values of the versions a commit's ops name
    /// as their access proofs, each where `identity` may read it: the trees
    /// the writer holds without pushing them (SPEC 19.4). A proof naming a
    /// version it may not read, or this store lacks, counts for nothing.
    async fn proof_roots(
        &self,
        identity: Option<AuthorSubject>,
        ops: &[WireOp],
    ) -> Result<BTreeSet<[u8; 32]>, Error> {
        let active_schema = self.operation_schema();
        let policies = self.view_policies();
        let inner = self.inner.without_overlay();
        let mut roots = BTreeSet::new();
        for op in ops {
            let Some(proof) = &op.access_proof else {
                continue;
            };
            let (Ok(table), Some(row)) = (active_schema.stored_table(op.table()), wire_row(op))
            else {
                continue;
            };
            if !still_readable_version(
                inner,
                &policies,
                table,
                row,
                &proof.key,
                Pos::at(proof.seq),
                identity,
            )
            .await?
            {
                continue;
            }
            if let Some(image) = inner
                .version_image(table, row, &proof.key, Pos::at(proof.seq))
                .await?
            {
                roots.extend(inner.large_roots(table, &image).await?);
            }
        }
        Ok(roots)
    }

    /// Checks the cross-shard part `(node, tx)`, writing `ops`, as its
    /// writer's session `identity` (with `claims`, acting as `acting`)
    /// would commit it here now, without writing anything: every check
    /// its landing would run (SPEC 15 §15.3). A shard checks a part when
    /// it holds it; since every other writer of its rows waits while the
    /// hold stands, the part then lands as checked.
    pub async fn check_part(
        &self,
        identity: AuthorSubject,
        claims: Option<BTreeMap<String, Value>>,
        acting: Acting,
        (node, tx): ([u8; 16], u64),
        ops: Vec<WireOp>,
    ) -> Result<(), Error> {
        let _operation = self.write_operation().await;
        if !self.inner.without_overlay().holds_names(&ops) {
            return Err(schema_version_not_deployed());
        }
        let policy = Some(identity);
        let who = commit_who(policy, &acting)?;
        // Checked as an unpinned session's commit: under the stored view and
        // the current deployment's policies. A part names no bundle, so a
        // writer pinned to an older bundle is checked by the current one.
        let db = {
            let view = self.inner.stored_view();
            Db {
                inner: self.inner.clone(),
                view: Some(view),
                origin: None,
                defer_fetches: self.defer_fetches,
            }
        };
        let (ops, mut roots) = db.resolve_deltas(policy, ops).await?;
        roots.extend(db.proof_roots(policy, &ops).await?);
        let possession = crate::large::Possession {
            author: receipt_author(&identity),
            checked: true,
            roots,
            settle: Default::default(),
        };
        // A shard is no relay, so the writer's clock orders nothing here:
        // the part lands at the position its gateway fixes.
        let clock = 0;
        let retention = {
            let inner = &self.inner;
            inner.retention_of(inner.owner_version.get())
        };
        self.with_claims(claims.map(|claims| (identity, claims)), async || {
            db.authorize_commit(
                who,
                policy,
                WireKind::Mergeable,
                ops,
                (node, tx),
                clock,
                possession,
                &retention,
                true,
            )
            .await
        })
        .await
        .map(drop)
        .map_err(|(error, _)| error)
    }

    /// Applies an uploaded commit, or with `trial` only checks it: it
    /// applies and every check runs, then nothing of it is kept.
    #[allow(clippy::too_many_arguments)]
    async fn authorize_commit(
        &self,
        who: Who,
        identity: Option<AuthorSubject>,
        mut kind: WireKind,
        ops: Vec<WireOp>,
        id: ([u8; 16], u64),
        clock: u64,
        possession: crate::large::Possession,
        retention: &BTreeSet<String>,
        trial: bool,
    ) -> Result<(Vec<RowKey>, Vec<Echoable>), (Error, Vec<RowKey>)> {
        let active_schema = self.operation_schema();
        // A clock past what this store counts (its own plus the offset
        // bound) is held there: the commit stores, relays and orders at the
        // bounded clock, so a far-ahead writer's commits never order past
        // every later write, here or after a restart (INV-SYNC-50).
        let clock = self.inner.without_overlay().bounded_hlc(clock);
        // Each base by the op it travels on; the ops apply without them.
        let bases: Vec<(usize, WireBase)> = ops
            .iter()
            .enumerate()
            .flat_map(|(index, op)| op.bases.iter().map(move |base| (index, base.clone())))
            .collect();
        let probes = crate::db::row_history::BaseProbe::of(&ops);
        let ops: Vec<StagedOp> = match ops.into_iter().map(from_wire).collect::<Result<_, _>>() {
            Ok(ops) => ops,
            Err(error) => return Err((error, Vec::new())),
        };
        let mentioned = async |inner: &Store<Driver>| -> Vec<(String, RowUuid, Vec<u8>)> {
            let mut out = Vec::new();
            for op in &ops {
                let (Some(row), Ok(table)) = (op.row(), active_schema.stored_table(op.table()))
                else {
                    continue;
                };
                let id = row.0.as_bytes().to_vec();
                for image in inner
                    .images_where(table, false, "id = ?1", &[&id])
                    .await
                    .unwrap_or_default()
                {
                    out.push((table.to_owned(), row, image.key));
                }
            }
            out
        };
        // A relay uploads what its sessions commit as its own. A
        // serializable one goes up as serializable, and its upstream
        // validates it; this store applies it optimistically meanwhile, as
        // any replica applies its own.
        let relay = self.is_client();
        let forward = matches!(kind, WireKind::Serializable { .. }) && relay;
        let upload = match std::mem::replace(&mut kind, WireKind::Mergeable) {
            WireKind::Serializable {
                snapshot,
                reads,
                own,
            } if forward => self
                .inner
                .without_overlay()
                .relayed_serializable(snapshot, reads, own)
                .map_err(|e| (e, Vec::new()))?,
            unchanged => {
                kind = unchanged;
                Kind::Mergeable
            }
        };
        if let WireKind::Serializable {
            snapshot,
            reads,
            own,
        } = &kind
        {
            // Reads are validated by the policies the session read by: its
            // bundle's when it is pinned to one, not the store's current ones.
            let policies = self.view_policies();
            let inner = self.inner.without_overlay();
            // The sender's own commits its snapshot included, by local seq
            // and where each settled here (earlier on this connection, so
            // before this one).
            let mut settled = BTreeMap::new();
            for &tx in own {
                if let Some(seq) = inner
                    .settled(id.0, tx)
                    .await
                    .map_err(|e| (e, Vec::new()))?
                    .flatten()
                {
                    settled.insert(tx, seq);
                }
            }
            // The session's snapshot is the authority seq its server
            // served it at.
            let base = Pos::at(*snapshot);
            let in_snapshot = |at: Pos| at <= base || settled.values().any(|s| *s == at);
            for op in &ops {
                if let Some(row) = op.row()
                    && (async {
                        let table = active_schema.stored_table(op.table())?;
                        inner.newest_seq(table, row).await
                    })
                    .await
                    .map_err(|e| (e, Vec::new()))?
                    .is_some_and(|seq| !in_snapshot(seq))
                {
                    let rows = mentioned(inner).await;
                    return Err((Error::serialization_conflict(), rows));
                }
            }
            for read in reads {
                // A read is evaluated in the version it was made in.
                let Some(schema) = inner.governed_by(
                    crate::ids::SchemaVersionId::from_bytes(read.version),
                    policies.clone(),
                ) else {
                    return Err((schema_version_not_deployed(), mentioned(inner).await));
                };
                let prepared = PreparedQuery {
                    query: read.query.clone(),
                    binding: read.binding.clone(),
                    shape: Shape([0; 16]),
                    binding_id: Binding([0; 16]),
                    request_claims: None,
                    schema: Some(schema),
                    planned: None,
                };
                // A branch read is evaluated through its view (jazz#5806):
                // the head's rows, or the base's it inherits. A snapshot (a
                // historic read) is never a transaction's read.
                let view = match &read.view {
                    ReadViewSourceSpec::Current => None,
                    ReadViewSourceSpec::Snapshot { .. } => {
                        return Err((
                            Error::new(
                                ErrorCode::Protocol,
                                "a serializable read names a snapshot view",
                            ),
                            Vec::new(),
                        ));
                    }
                    source @ ReadViewSourceSpec::BranchView { .. } => {
                        let opts = ReadOpts {
                            read_view: crate::protocol::ReadViewSpec {
                                source: source.clone(),
                                include_deleted: read.include_deleted,
                            },
                            ..ReadOpts::for_read_tier(ReadTier::LocalOnly)
                        };
                        ReadSpec::of(&opts, inner)
                            .await
                            .map_err(|e| (e, Vec::new()))?
                            .view
                    }
                };
                let spec = ReadSpec {
                    include_deleted: read.include_deleted,
                    view,
                    ..ReadSpec::default()
                };
                let now: Vec<([u8; 16], Option<Pos>)> = inner
                    .read_versions(&prepared, identity, &spec)
                    .await
                    .map_err(|e| (e, Vec::new()))?
                    .iter()
                    .map(|(row, at)| (*row.0.as_bytes(), Some(at.0)))
                    .collect();
                // A row the sender read at an own commit is compared where
                // that commit settled, and one a relay names by the commit
                // that wrote it (a relay's own, or another session's it
                // shipped the sender) where that settled.
                let mut then: Vec<([u8; 16], Option<Pos>)> = Vec::new();
                for &(row, by, seq) in &read.rows {
                    let at = match by {
                        // Only the authority validates: a position it
                        // never numbered matches nothing.
                        None => Some(Pos::from_t(i64::try_from(seq).unwrap_or(-1)))
                            .filter(|at| at.accepted() && seq <= MAX_SEQ),
                        Some(node) if node == id.0 => settled.get(&seq).copied(),
                        Some(node) => inner
                            .settled(node, seq)
                            .await
                            .map_err(|e| (e, Vec::new()))?
                            .flatten(),
                    };
                    then.push((row, at));
                }
                if now != then {
                    let rows = mentioned(inner).await;
                    return Err((Error::serialization_conflict(), rows));
                }
            }
        }
        let prepared = match ops
            .iter()
            .map(|op| {
                self.inner
                    .without_overlay()
                    .admit_stored_write(active_schema.clone(), op.clone())
            })
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(ops) => ops,
            Err(error) => return Err((error, mentioned(self.inner.without_overlay()).await)),
        };
        // What each row was built on (SPEC 4 §4.6), before anything is
        // applied: a base on a rejected commit rejects the upload. A relay
        // renames the bases for its upstream; the authority resolves them.
        let by_row = self.inner.without_overlay().row_ops(&ops);
        // What a serializable upload's latest-only writes were built on,
        // which `built` keeps none of (INV-TX-20).
        let latest = if matches!(kind, WireKind::Serializable { .. }) && !relay {
            match self
                .inner
                .without_overlay()
                .latest_only_bases(id, identity.as_ref(), &prepared, &bases)
                .await
            {
                Ok(latest) => latest,
                Err(error) => {
                    return Err((error, mentioned(self.inner.without_overlay()).await));
                }
            }
        } else {
            HashMap::new()
        };
        let (bases, mut built, landed) = {
            let inner = self.inner.without_overlay();
            let resolved = if let Err(error) = inner.check_bases(&prepared, &by_row, &bases) {
                Err(error)
            } else if relay {
                // Where the bases landed in this relay's own history, for
                // the echo inference alone (see `Echoable`).
                (async {
                    let landed = inner.relay_landed(id, &prepared, &bases).await?;
                    {
                        inner
                            .relay_bases(id, &prepared, bases)
                            .await
                            .map(|bases| (bases, HashMap::new(), landed))
                    }
                })
                .await
            } else {
                (async {
                    let built = inner
                        .resolve_bases(id, identity.as_ref(), &prepared, &bases)
                        .await?;
                    // A text merge or chunked edit over a truncated base
                    // has nothing to apply over (SPEC 4 §4.10).
                    inner.refuse_truncated_bases(&probes, &built).await?;
                    Ok((Vec::new(), built, HashMap::new()))
                })
                .await
            };
            match resolved {
                Ok(resolved) => resolved,
                Err(error) => return Err((error, mentioned(inner).await)),
            }
        };
        // Each written row's version before the commit, for the echo
        // inference: a write over the version its writer built on, or an
        // insert of a row there was none of, left it as its writer holds it.
        let previous = {
            let inner = self.inner.without_overlay();
            let mut previous = HashMap::new();
            for (table, row) in by_row.keys() {
                let versions = inner
                    .current_versions(table, *row)
                    .await
                    .map_err(|e| (e, Vec::new()))?;
                for (key, seq) in versions {
                    previous.insert((table.clone(), *row, key), seq);
                }
            }
            previous
        };
        let (seq, prior, part, conn) = {
            let inner = self.inner.without_overlay();
            // A cross-shard part lands where all its parts do: at the
            // position its gateway fixed, under commits this shard accepted
            // since its hold. None of those wrote its rows: every other
            // writer of them waited while the hold stood (sessions in
            // `serve_session`, local writes in `Db::wait_for_rows`), so it always
            // lands (INV-SHARD-19).
            let part = crate::db::shard::CommitRef {
                node: id.0,
                tx: id.1,
            };
            let fixed = inner.shard.borrow().fixed(part);
            // A held part lands only at the position its commit was fixed
            // at: landing it anywhere else would split the commit across
            // shards (INV-SHARD-27). A session's commit waits for its fix
            // (`commit_waits`), so only a caller that skipped that gets here.
            // A trial (`check_part` of a queued hold once granted) lands
            // nothing, so it runs before the fix.
            if !trial && fixed.is_none() && inner.shard.borrow().awaits(part) {
                return Err((
                    Error::new(
                        ErrorCode::Protocol,
                        "a held cross-shard part lands only once its position is fixed",
                    ),
                    Vec::new(),
                ));
            }
            // Every other writer of a held part's rows waited while its hold
            // stood (INV-SHARD-19), so none of them is newer than its fixed
            // position. Checked in debug builds.
            #[cfg(debug_assertions)]
            if let Some(at) = fixed {
                for op in &ops {
                    let Some(row) = op.row() else { continue };
                    let newest = (async {
                        let table = active_schema.stored_table(op.table())?;
                        inner.newest_seq(table, row).await
                    })
                    .await
                    .map_err(|e| (e, Vec::new()))?;
                    debug_assert!(
                        newest.is_none_or(|newest| newest.seq <= at),
                        "a row of a fixed cross-shard part was written above its position (INV-SHARD-19)"
                    );
                }
            }
            let seq = fixed.unwrap_or_else(|| inner.next_seq());
            let prior = inner.seq.get();
            // A relay holds the session's commit at its clock as bounded
            // at ingest (`bounded_hlc`), which can be below the session's
            // own: the versions it stores for the session are at that
            // position, written by the session (SPEC 8 §8.13).
            if relay {
                inner.observe_hlc(clock);
                inner
                    .own_order
                    .borrow_mut()
                    .insert(seq, (clock, id.0, id.1));
            }
            let conn = inner.conn.clone();
            (seq, prior, part, conn)
        };
        // The unit lands in one scope: its writes, its fate and settlement,
        // its hold's release, the relay's upload record and the bases it
        // was built on. Any failure undoes all of it.
        self.inner
            .without_overlay()
            .cover_commit_seq()
            .await
            .map_err(|e| (e, Vec::new()))?;
        let inherit_policies = self.view_policies();
        // A serializable upload is first-committer-wins against what each
        // written row was built on (INV-TX-20), checked where it lands.
        let serializable = matches!(kind, WireKind::Serializable { .. });
        let mut merged = HashSet::new();
        let landed_unit = conn
            .db_scope_then("upload", async || {
                let inner = self.inner.without_overlay();
                let mark = inner.changed.borrow().len();
                // The unit's write checks run at its end, grounded (SPEC 7).
                inner.start_unit_heads();
                inner.defer_checks();
                // The unit was made over the sender's image (SPEC 4, INV-HIST-8);
                // text merges read what each row was built on.
                inner.merging.set(true);
                inner.possession.replace(Some(Rc::new(possession)));
                inner.merge_bases.replace(std::mem::take(&mut built));
                inner.as_sent.borrow_mut().clear();
                inner.forget_decisions();
                inner.start_decision_log();
                inner.deciding.set(!relay);
                inner.serializable_unit.set(serializable);
                let applied = (async {
                    inner.note_inherited_merge_bases(&prepared).await?;
                    inner
                        .check_inherited_merge_bases(&inherit_policies, identity)
                        .await?;
                    for op in &prepared {
                        let applied = inner.apply_as(op, who, seq, None, Some(retention)).await;
                        // What the write's text merges derived (a spliced
                        // value, a consolidation's new nodes) is bound by
                        // the write itself. Kept, a later write of a value
                        // over the same tree would store those nodes again,
                        // and every later bind would scan them.
                        inner.clear_derived();
                        applied?;
                    }
                    // Encrypted text cells whose merge decision said
                    // "merge" get their marks with the writes (E2EE §5.7).
                    // Only the authority decides: a relay forwards and
                    // never records marks.
                    if relay {
                        inner.forget_decisions();
                    } else {
                        inner.insert_marks(seq, Some(retention)).await?;
                    }
                    inner.finish_checks(seq).await?;
                    if serializable {
                        inner
                            .check_serializable_bases(&ops, &prepared, &latest, seq)
                            .await?;
                    }
                    inner.settle_possession().await
                })
                .await;
                inner.possession.take();
                inner.merging.set(false);
                built = inner.merge_bases.take();
                inner.inherited_merge_bases.take();
                inner.forget_decisions();
                inner.deciding.set(false);
                inner.serializable_unit.set(false);
                // Rows a text merge changed are not as their writer sent them
                // (an unmerged text write notes no value as sent).
                merged = inner
                    .as_sent
                    .borrow()
                    .iter()
                    .filter(|(_, columns)| columns.values().any(Option::is_some))
                    .map(|(row, _)| row.clone())
                    .collect();
                // A refused write tells the sender which of its rows it
                // mentioned, read once the unit is undone.
                if let Err(error) = applied {
                    inner.as_sent.borrow_mut().clear();
                    inner.abandon_checks();
                    inner.changed.borrow_mut().truncate(mark);
                    return Scoped::Undo(Err((error, true)));
                }
                if trial {
                    inner.as_sent.borrow_mut().clear();
                    inner.changed.borrow_mut().truncate(mark);
                    return Scoped::Undo(Ok(Vec::new()));
                }
                let recorded = (async {
                    inner.record_fate(id.0, id.1, &Ok(())).await?;
                    inner
                        .record_settled(id.0, id.1, Some(inner.own_pos(seq)))
                        .await?;
                    if !relay {
                        inner.prune_transactions(id, &ops, retention).await?;
                    }
                    inner.forget_hold(part).await
                })
                .await;
                if let Err(error) = recorded {
                    inner.changed.borrow_mut().truncate(mark);
                    return Scoped::Undo(Err((error, false)));
                }
                inner.seq.set(inner.seq.get().max(seq));
                // The relay's own upload record and the rows the sender hears
                // about are read before the commit is released, so a storage
                // error rejects it whole instead of leaving it applied but not
                // relayed. The authority keeps what each version was built on
                // (INV-HIST-21); a relay passes the bases on instead.
                let finished = (async {
                    if relay {
                        self.record_stored_upload(
                            ops.clone(),
                            seq,
                            upload,
                            Some(Relayed {
                                origin: id,
                                clock,
                                bases,
                            }),
                            None,
                            Some(retention),
                        )
                        .await?;
                    }
                    let rows = self.inner.without_overlay().written_rows(&ops, seq).await?;
                    if !relay {
                        let inner = self.inner.without_overlay();
                        inner
                            .record_bases(&prepared, &by_row, &built, seq, &rows)
                            .await?;
                        inner.record_as_sent(seq, id.0, &built, &rows).await?;
                    }
                    Ok(rows)
                })
                .await;
                match finished {
                    Ok(rows) => Scoped::Keep(Ok(rows)),
                    Err(error) => {
                        let inner = self.inner.without_overlay();
                        inner.as_sent.borrow_mut().clear();
                        inner.changed.borrow_mut().truncate(mark);
                        inner.seq.set(prior);
                        Scoped::Undo(Err((error, false)))
                    }
                }
            })
            .await;
        let rows = match landed_unit.map_err(|e| (e, Vec::new()))? {
            Ok(rows) => {
                if !trial {
                    self.inner.without_overlay().log_landed_decisions();
                }
                rows
            }
            Err((error, true)) => {
                return Err((error, mentioned(self.inner.without_overlay()).await));
            }
            Err((error, false)) => return Err((error, Vec::new())),
        };
        if trial {
            return Ok((Vec::new(), Vec::new()));
        }
        let inner = self.inner.without_overlay();
        inner
            .shard
            .borrow_mut()
            .landed(crate::db::shard::CommitRef {
                node: id.0,
                tx: id.1,
            });
        let on = if relay {
            landed
        } else {
            built
                .iter()
                .map(|(row_key, built)| {
                    let (Built::Seq(seq) | Built::On(seq)) = *built;
                    (row_key.clone(), Pos::at(seq))
                })
                .collect()
        };
        let echoable = echoable(&ops, &by_row, &rows, &on, &previous, &merged);
        self.notify().await;
        Ok((rows, echoable))
    }

    /// A relay still holding sessions' fates (see [`HeldFate`]) after its
    /// tick asks its upstream for its position: an empty one-shot read of a
    /// held commit's table (else of another table), whose settle the
    /// upstream follows with the connection's position
    /// (`ConnectionSettled`). A link that delivers nothing sends none by
    /// itself, so a fate held across a reconnect, or for a resend after a
    /// restart, would otherwise wait for unrelated reads.
    ///
    /// Asked at once on each link. Answered with fates still held (the
    /// upstream's position lags where they landed: a sharded gateway, a
    /// cross-shard hold), asked again after a wait doubling from
    /// [`POSITION_PROBE_FIRST_MS`] to [`POSITION_PROBE_LAST_MS`], and to
    /// [`POSITION_PROBE_SLOW_MS`] once held for
    /// [`POSITION_PROBE_SLOW_AFTER_MS`], when it is also logged once.
    /// Refused (the link cannot read that table, as with schema skew),
    /// another table is asked at once; once every table was refused on a
    /// link, it asks nothing more there.
    async fn ask_position_for_held_fates(&self) -> Result<(), Error> {
        let inner = self.inner.without_overlay();
        let now = inner.hlc_clock_ms();
        let table = {
            let Some(mut client) = inner.client_mut() else {
                return Ok(());
            };
            let client = &mut *client;
            if client.held_fates.is_empty() {
                if let Some((_, read, _)) =
                    client.position_probe.take().and_then(|probe| probe.asking)
                {
                    client.answers.remove(&read);
                }
                return Ok(());
            }
            if client.hint.get().detached {
                return Ok(());
            }
            let connection = client.connection;
            let held = client.held_fates.len();
            let probe = client.position_probe.get_or_insert(PositionProbe {
                since: now,
                logged: false,
                asking: None,
                refused: (connection, BTreeSet::new()),
                wait: POSITION_PROBE_FIRST_MS,
                next: Some(now),
            });
            if !probe.logged && now.saturating_sub(probe.since) >= POSITION_PROBE_SLOW_AFTER_MS {
                probe.logged = true;
                tracing::warn!(
                    target: "jazz::sync",
                    held,
                    held_ms = now.saturating_sub(probe.since),
                    "a relay holds its sessions' Global fates: its upstream's position does \
                     not cover where their commits landed",
                );
            }
            // A new link: what an older one refused or was asked no longer
            // counts, and it is asked at once.
            if probe.refused.0 != connection {
                probe.refused = (connection, BTreeSet::new());
                if let Some((_, read, _)) = probe.asking.take() {
                    client.answers.remove(&read);
                }
                probe.wait = POSITION_PROBE_FIRST_MS;
                probe.next = Some(now);
            }
            if let Some((_, read, table)) = probe.asking.take() {
                match client.answers.get(&read) {
                    // Still asking.
                    Some(None) => {
                        probe.asking = Some((connection, read, table));
                        return Ok(());
                    }
                    // Answered below the held fates: ask again after the wait.
                    Some(Some(Ok(_))) => {
                        probe.next = Some(now + probe.wait);
                        let cap = if now.saturating_sub(probe.since) >= POSITION_PROBE_SLOW_AFTER_MS
                        {
                            POSITION_PROBE_SLOW_MS
                        } else {
                            POSITION_PROBE_LAST_MS
                        };
                        probe.wait = (probe.wait * 2).min(cap);
                    }
                    // Refused: another table, at once.
                    Some(Some(Err(_))) => {
                        probe.refused.1.insert(table);
                        probe.next = Some(now);
                    }
                    // Its answer slot went with its link.
                    None => probe.next = Some(now),
                }
                client.answers.remove(&read);
            }
            match probe.next {
                None => return Ok(()),
                Some(at) if now < at => {
                    // Never further off than a wait: a clock stepped back
                    // (a device's time changed) would otherwise put the
                    // ask off by the step.
                    let at = at.min(now + probe.wait);
                    probe.next = Some(at);
                    inner
                        .wakes
                        .wake_at(Instant::now() + std::time::Duration::from_millis(at - now));
                    return Ok(());
                }
                Some(_) => {}
            }
            // A held commit's table first, then the others by name; none
            // the link refused.
            let tables = &inner.owner().tables;
            let held_tables = client.held_fates.iter().filter_map(|held| {
                let (stored, ..) = held.touched.first()?;
                tables
                    .values()
                    .find(|table| &table.stored == stored)
                    .map(|table| table.name.clone())
            });
            let mut others: Vec<String> = tables.values().map(|table| table.name.clone()).collect();
            others.sort();
            let Some(table) = held_tables
                .chain(others)
                .find(|table| !probe.refused.1.contains(table))
            else {
                // Every table refused on this link: nothing to ask it.
                probe.next = None;
                tracing::warn!(
                    target: "jazz::sync",
                    held,
                    "a relay holding its sessions' Global fates cannot ask its upstream \
                     for its position: the link refused every table",
                );
                return Ok(());
            };
            probe.next = None;
            table
        };
        let query = Query::from(table.as_str()).limit(0);
        let binding = BTreeMap::new();
        let id = {
            let client = &mut *inner.client_mut().expect("client");
            let id = client.next_id;
            client.next_id += 1;
            client.answers.insert(id, None);
            let connection = client.connection;
            if let Some(probe) = client.position_probe.as_mut() {
                probe.asking = Some((connection, id, table));
            }
            id
        };
        let since = inner
            .register_once_read(
                id,
                &query,
                &binding,
                false,
                &ReadViewSourceSpec::Current,
                None,
            )
            .await;
        let client = &mut *inner.client_mut().expect("client");
        client
            .port
            .queues
            .outbox
            .borrow_mut()
            .push(SyncMessage::Read {
                id,
                query: Box::new(query),
                binding,
                include_deleted: false,
                tier: ReadTier::Remote,
                wait: None,
                view: Box::new(ReadViewSourceSpec::Current),
                since,
                span: ReadSpan::Once { at: None },
            });
        Ok(())
    }

    /// One tick for both roles.
    pub(crate) async fn sync_tick(&self) -> Result<(), Error> {
        let _operation = self.write_operation().await;
        self.server_tick().await?;
        self.client_tick().await?;
        // Relayed fates and reads the upstream just answered go out now.
        let ready = self
            .inner
            .without_overlay()
            .client_mut()
            .is_some_and(|mut client| std::mem::take(&mut client.relay_ready));
        if ready {
            self.server_tick().await?;
            // Chunks a relayed read found missing go upstream now.
            if self.owes_chunk_requests() {
                self.client_send().await?;
            }
        }
        let inner = self.inner.as_ref();
        if !Rc::ptr_eq(&self.inner.published_schema.borrow(), &inner.owner()) {
            self.inner.publish_schema();
        }
        Ok(())
    }
}

/// Who an uploaded commit is applied as. A session link writes under its
/// own identity (a session it names is checked as the link) and may not
/// attribute to another author; a trusted link (no policy identity) writes
/// as the session it names (impersonation: checked as it), or unchecked,
/// attributed to the author it names or as itself.
/// The session and claims a trusted link (no `policy` of its own) vouches
/// for: its session writes and preflights are checked with them.
fn vouched(
    policy: Option<AuthorSubject>,
    who: Who,
    acting: Acting,
) -> Option<(AuthorSubject, BTreeMap<String, Value>)> {
    match (who, acting) {
        (Who::Session(author), Acting::Session { claims, .. }) if policy.is_none() => {
            Some((author, claims))
        }
        _ => None,
    }
}

/// The rows of an applied commit its writer likely holds as they now are:
/// rows written over the version they were built on (`on`, by where it
/// landed here) or, built on nothing, created by its ops alone where there
/// was no version, with no text merge changing what was sent. The writer checks each by its
/// digest, so a row it holds otherwise costs a round trip, never a wrong
/// cache. A row a `Move` writes is not inferred (it spans two branches).
fn echoable(
    ops: &[StagedOp],
    by_row: &conflicts::RowOps,
    rows: &[RowKey],
    on: &HashMap<RowKey, Pos>,
    previous: &HashMap<RowKey, Pos>,
    merged: &HashSet<RowKey>,
) -> Vec<Echoable> {
    rows.iter()
        .filter(|row| !merged.contains(*row))
        .filter_map(|row_key @ (table, row, _)| {
            let indexes = by_row.get(&(table.clone(), *row))?;
            if indexes
                .iter()
                .any(|&i| matches!(ops[i], StagedOp::Move(..)))
            {
                return None;
            }
            let built = on.get(row_key).copied();
            // With no base, the writer held no image: inserts, or upserts
            // of an unbranched row, made a new row from the ops alone. An
            // upsert into a branch may copy a parent branch's version (and
            // its create stamp), which the writer may hold otherwise. (Ops
            // are by row, not branch key: every op on the row must qualify.)
            let new_row = indexes.iter().all(|&i| match ops[i] {
                StagedOp::Insert(..) => true,
                StagedOp::Upsert(..) => row_key.2.is_empty(),
                _ => false,
            });
            if built.is_none() && !new_row {
                return None;
            }
            (previous.get(row_key).copied() == built).then(|| Echoable {
                row: row_key.clone(),
                op: indexes[0] as u32,
            })
        })
        .collect()
}

fn commit_who(policy: Option<AuthorSubject>, acting: &Acting) -> Result<Who, Error> {
    let session = matches!(acting, Acting::Session { .. });
    let author = acting
        .author()
        .map(AuthorSubject::from_canonical)
        .transpose()
        .map_err(|error| Error::new(ErrorCode::WriteRejected, error.to_string()))?;
    match (policy, author) {
        // A node's own writes (it names itself as the system at that node)
        // over a session link are that session's: the link decides.
        (Some(session), Some(AuthorSubject::SystemAt(_))) => Ok(Who::Session(session)),
        // A session link cannot vouch for the sessions it writes as: their
        // writes are checked as the link's own.
        (Some(link), Some(_)) if session => Ok(Who::Session(link)),
        (Some(session), Some(author)) if author != session => Err(Error::new(
            ErrorCode::WriteRejected,
            "attribution requires a trusted serving node",
        )),
        (Some(session), _) => Ok(Who::Session(session)),
        (None, Some(author)) if session && author != AuthorSubject::SYSTEM => {
            Ok(Who::Session(author))
        }
        (None, Some(author)) if author != AuthorSubject::SYSTEM => Ok(Who::Attributed(author)),
        (None, _) => Ok(Who::Local),
    }
}

/// Where a client's permission advice ids start: random, below 2^51 so the
/// ids stay exact as JavaScript numbers, and never 0 (the id of advice
/// asked without a client).
pub(super) fn fresh_advice_base() -> u64 {
    let (high, _) = uuid::Uuid::new_v4().as_u64_pair();
    (high >> 13) | 1
}

/// [`readable`] for the version of the row at `at`.
async fn readable_version<Driver: SqlConnection + Send>(
    inner: &Store<Driver>,
    policies: &Schema,
    table: &str,
    row: RowUuid,
    key: &[u8],
    at: Pos,
    identity: Option<AuthorSubject>,
) -> Result<bool, Error> {
    let Some(author) = identity else {
        return Ok(true);
    };
    let table = owned_table(policies, table)?;
    inner
        .check_version(
            policies,
            table,
            row,
            key,
            (at, None),
            author,
            Operation::Select,
        )
        .await
}

/// Whether `identity` may read the version of `row` at `at`: the row as it
/// stands, and the version as of some cut at which it was the row's
/// version (SPEC 19.9, INV-RLS-13). Checked at the ends of the span it was
/// current over: now, while it is current; its own position; and the last
/// position before it was superseded. Losing read access to the row takes
/// effect at once for every version.
///
/// So a reader granted access after the row's last write (a share row made
/// later) reads the current version's content, though nothing granted it
/// as of that version's position, and still may once a later write
/// supersedes it: a delta or access proof staged over it then counts and
/// the commit rebases like any other (#5249). A version superseded before
/// the grant stays unreadable. A relay judges "current" by its own store,
/// which may lag; its upstream judges again.
impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Check each inherited merge base noted for the upload being applied
    /// ([`Store::note_inherited_merge_bases`]): it must be a version of the
    /// base row this store holds and the writer may read (as an access proof
    /// must, SPEC 19.4), or merging over it would disclose what it held.
    /// Anything else rejects the commit, with one error whether the version
    /// is absent or unreadable, and never falls back to writing the value as
    /// sent: a store that cannot read the base's version (a shard that does
    /// not hold the base key) fails the write closed. A trusted link
    /// (`identity` `None`) is not checked.
    pub(crate) async fn check_inherited_merge_bases(
        &self,
        policies: &Schema,
        identity: Option<AuthorSubject>,
    ) -> Result<(), Error> {
        let inherited: Vec<_> = self
            .inherited_merge_bases
            .borrow()
            .iter()
            .map(|((table, row, _), (from, built, _))| (table.clone(), *row, from.clone(), *built))
            .collect();
        for (table, row, from, built) in inherited {
            let (crate::db::sync::Built::Seq(seq) | crate::db::sync::Built::On(seq)) = built;
            let at = Pos::at(seq);
            let held = self.version_image(&table, row, &from, at).await?.is_some();
            let readable = match identity {
                None => true,
                Some(identity) => {
                    still_readable_version(self, policies, &table, row, &from, at, Some(identity))
                        .await?
                }
            };
            if !held || !readable {
                return Err(Error::new(
                    ErrorCode::WriteRejected,
                    "a branch-view write names a base version of the row it copied that it cannot use: \
                     another row's, on another branch than the view's base, or one it may not read or this store does not hold",
                ));
            }
        }
        Ok(())
    }
}

async fn still_readable_version<Driver: SqlConnection + Send>(
    inner: &Store<Driver>,
    policies: &Schema,
    table: &str,
    row: RowUuid,
    key: &[u8],
    at: Pos,
    identity: Option<AuthorSubject>,
) -> Result<bool, Error> {
    if !readable(inner, policies, table, row, key, identity).await? {
        return Ok(false);
    }
    if inner
        .current_image(table, row, key)
        .await?
        .is_some_and(|current| current.at == at)
    {
        return Ok(true);
    }
    if readable_version(inner, policies, table, row, key, at, identity).await? {
        return Ok(true);
    }
    // The version's last position before it was superseded: the row as of
    // there is this version, with the grants as they stood then.
    match inner.superseded_at(table, row, key, at).await? {
        Some(next) if next.seq > at.seq + 1 => {
            readable_version(
                inner,
                policies,
                table,
                row,
                key,
                Pos::at(next.seq - 1),
                identity,
            )
            .await
        }
        _ => Ok(false),
    }
}

/// Whether `identity` may read a row of stored table `table`, by
/// `policies`' policies (the session's: see [`Store::session_policies`]).
async fn readable<Driver: SqlConnection + Send>(
    inner: &Store<Driver>,
    policies: &Schema,
    table: &str,
    row: RowUuid,
    key: &[u8],
    identity: Option<AuthorSubject>,
) -> Result<bool, Error> {
    let Some(author) = identity else {
        return Ok(true);
    };
    let table = owned_table(policies, table)?;
    inner
        .check_in(policies, table, row, key, author, Operation::Select)
        .await
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Whether tests make every branch view read as waiting for chunks.
    fn views_awaiting_for_test(&self) -> bool {
        #[cfg(any(test, feature = "testing"))]
        {
            self.views_awaiting_for_test.get()
        }
        #[cfg(not(any(test, feature = "testing")))]
        {
            false
        }
    }

    /// The branch views over a base session `index`'s live reads read
    /// through ([`ViewBase`]).
    pub(crate) fn session_view_bases(&self, index: usize) -> Vec<ViewBase> {
        self.sessions.borrow()[index]
            .subs
            .values()
            .filter_map(|(_, weak, ..)| Some((weak.clone(), weak.upgrade()?)))
            .flat_map(|(weak, group)| {
                let group = group.borrow();
                group
                    .masks()
                    .iter()
                    .filter(|mask| mask.table == group.root())
                    .map(|mask| ViewBase {
                        table: mask.table.clone(),
                        head: mask.head.clone(),
                        base: mask.base.clone(),
                        rows: ViewRows::Live(weak.clone()),
                        cut: mask.base_read.cut.clone(),
                        awaiting: group.awaiting() || self.views_awaiting_for_test(),
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }
}

/// [`readable`] for a row the caller just read from this store, at `key`.
async fn readable_existing<Driver: SqlConnection + Send>(
    inner: &Store<Driver>,
    policies: &Schema,
    table: &str,
    row: RowUuid,
    key: &[u8],
    identity: Option<AuthorSubject>,
) -> Result<bool, Error> {
    let Some(author) = identity else {
        return Ok(true);
    };
    let table = owned_table(policies, table)?;
    inner
        .check_in_existing(policies, table, row, key, author, Operation::Select)
        .await
}

/// The current schema's table stored as `stored`.
fn owned_table<'a>(schema: &'a Schema, stored: &str) -> Result<&'a Table, Error> {
    schema
        .by_stored(stored)
        .ok_or_else(|| query_error(format!("unknown table {stored}")))
}

/// What a session's held messages may change, so a later read that cannot
/// observe it is served ahead of them.
struct HeldWrites {
    /// Stored tables the held commits write; `None` once something is held
    /// whose effect on reads is not known.
    tables: Option<BTreeSet<String>>,
    /// A commit is held: a snapshot read may name it.
    commits: bool,
    /// Held reads, which their unsubscribes must not overtake.
    reads: HashSet<u64>,
}

impl Default for HeldWrites {
    fn default() -> Self {
        Self {
            tables: Some(BTreeSet::new()),
            commits: false,
            reads: HashSet::new(),
        }
    }
}

/// The author a session's receipts are kept under: its identity.
fn receipt_author(identity: &AuthorSubject) -> Vec<u8> {
    identity.canonical().as_bytes().to_vec()
}

/// The row a write names.
fn wire_row(op: &WireOp) -> Option<RowUuid> {
    match &op.write {
        WireWrite::Insert { row, .. }
        | WireWrite::Update { row, .. }
        | WireWrite::Upsert { row, .. }
        | WireWrite::Delete { row, .. }
        | WireWrite::Restore { row, .. }
        | WireWrite::Move { row, .. } => Some(RowUuid::from_bytes(*row)),
    }
}

/// Record that the replica holds `image`, when it has chunked cells: its
/// later versions' go as deltas over it (SPEC 19.8).
fn hold_shipped(shipped: &mut HashMap<(String, [u8; 16], Vec<u8>), Pos>, image: &Image, at: Pos) {
    if image.deleted
        || !image
            .cells
            .iter()
            .any(|(_, cell)| matches!(cell, Cell::Large(_)))
    {
        return;
    }
    let seq = shipped
        .entry((image.table.clone(), image.id, image.key.clone()))
        .or_insert(at);
    *seq = (*seq).max(at);
}

// ---- reads through the binding entry point -------------------------------

/// A row a read left out because the client's encryption hooks could not
/// open it (protocol §4.3): the read is incomplete by this row. A rewritten
/// query's filters and window apply after rows are opened, so such a row
/// may also be one the query would not have matched.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnreadableRow {
    pub table: String,
    pub id: RowUuid,
    /// The first column that could not be opened, when one was.
    pub column: Option<String>,
    /// The protocol's code (`key-unavailable`, `key-pending`, ...).
    pub code: &'static str,
}

/// What a serialized one-shot read returns.
#[derive(Debug)]
pub enum SerializedReadResult {
    Rows(Vec<CurrentRow>),
    /// A read with array relations: its root rows, each carrying its
    /// related rows nested in its cells.
    Relation(RelationSnapshot),
}

/// A relation read's rows; roots first.
#[derive(Debug)]
pub struct RelationSnapshot {
    pub rows: Vec<CurrentRow>,
    pub root_count: usize,
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// The bindings' one-shot read: a postcard query, optionally inside an
    /// open transaction. On a client a Remote read, or a local-first read
    /// that waits for the server, fetches first and then reads locally.
    /// `request_scope` reads as that identity, with those claims.
    /// `coverage`: the read must be covered by the server, and fails once
    /// the check says the caller's budget is spent (see [`Db::fetch`]).
    pub async fn all_serialized_query(
        &self,
        query: &[u8],
        opts: ReadOpts,
        open_tx: Option<OpenTransactionId>,
        request_scope: Option<(AuthorSubject, BTreeMap<String, Value>)>,
        coverage: Option<&dyn Fn() -> bool>,
    ) -> Result<SerializedReadResult, Error> {
        Ok(self
            .all_serialized_query_reporting(query, opts, open_tx, request_scope, coverage)
            .await?
            .0)
    }

    /// [`Db::all_serialized_query`], with the rows the read left out because
    /// the client's encryption hooks could not open them: the result is
    /// incomplete by those rows (protocol §4.3). Empty without hooks, and
    /// for a read in an open transaction, which is strict (protocol §4.4).
    pub async fn all_serialized_query_reporting(
        &self,
        query: &[u8],
        opts: ReadOpts,
        open_tx: Option<OpenTransactionId>,
        request_scope: Option<(AuthorSubject, BTreeMap<String, Value>)>,
        coverage: Option<&dyn Fn() -> bool>,
    ) -> Result<(SerializedReadResult, Vec<UnreadableRow>), Error> {
        let mut prepared = self.prepare_client_query(query)?;
        // An explicit identity reads what its policies let it see.
        let identity = request_scope.as_ref().map(|(author, _)| *author);
        if let Some((author, claims)) = request_scope {
            prepared = prepared.with_identity_claims(author, claims);
        }
        // Relations arrive as nested rows in their parent's cells, so a
        // relation read's snapshot is its root rows alone.
        let relation = !prepared.query.array_subqueries.is_empty();
        let result = |rows: Vec<CurrentRow>| {
            if relation {
                SerializedReadResult::Relation(RelationSnapshot {
                    root_count: rows.len(),
                    rows,
                })
            } else {
                SerializedReadResult::Rows(rows)
            }
        };
        // What the last local run left out; a run that failed and is tried
        // again replaces it.
        let unreadable = std::cell::RefCell::new(Vec::new());
        let reported = |rows: Vec<CurrentRow>| (result(rows), unreadable.take());
        if let Some(tx) = open_tx {
            let rows = self
                .tx_ref(tx)
                .all_prepared_with_options(&prepared, identity, &opts, coverage)
                .await?;
            return Ok((result(rows), Vec::new()));
        }
        // A branch view's head is current over a frozen base too: only a
        // snapshot read is wholly this store's.
        let frozen = matches!(opts.read_view.source, ReadViewSourceSpec::Snapshot { .. });
        let non_durable = self.inner.non_durable.get();
        let mut fetched = None;
        if self.is_client()
            && let Some(reach) = remote_reach(&opts, non_durable, frozen)
            && let Some(deadline) = remote_deadline(&opts, non_durable, true)
        {
            self.remote_shape(&prepared.query)?;
            // A Remote read waits for the server while offline.
            let strict = opts.tier == ReadTier::Remote;
            fetched = self
                .fetch(
                    &prepared,
                    None,
                    opts.read_view.include_deleted,
                    reach,
                    deadline,
                    coverage,
                    strict,
                    &opts.read_view.source,
                )
                .await?;
        }
        let opts = ReadOpts {
            first_load: FirstLoad::Deliver,
            ..opts
        };
        let read = async || {
            // Coverage and chunk waits may outlive a policy revision. Resolve
            // identity-read policies on every local evaluation attempt.
            let prepared = match identity {
                Some(_) => self.execution_query(&prepared),
                None => std::borrow::Cow::Borrowed(&prepared),
            };
            let inner = self.inner.without_overlay();
            (async {
                let mut spec = ReadSpec::of(&opts, inner).await?;
                {
                    // It reads as far as the answer it fetched settled.
                    if let Some((at, _)) = &fetched
                        && spec.position == Position::Known
                    {
                        spec.position = Position::At(*at);
                    }
                    let run = match &fetched {
                        Some(_) => listed_read(&prepared),
                        None => std::borrow::Cow::Borrowed(&*prepared),
                    };
                    let (mut roots, left_out) = inner
                        .run_for_reader_reporting(&run, identity, &spec, false)
                        .await?;
                    if let Some((at, listed)) = &fetched {
                        listed_only(&prepared.query, &mut roots, at.seq, listed);
                    }
                    *unreadable.borrow_mut() = left_out;
                    inner
                        .nest_relations(&prepared, identity, &spec, roots)
                        .await
                }
            })
            .await
        };
        // Offloaded leaves are fetched from the chunk store in place. Only
        // a client waits for chunks beyond that: a server runs this read on
        // its store thread (a thin session's), which also runs the ticks
        // that would deliver them, so there a wait would never end and the
        // read is refused as missing instead.
        let wait = |error: &Error| {
            crate::large::is_missing(error) && self.is_client() && self.awaiting_chunks()
        };
        match self.fetching(&[], read).await {
            Err(error) if wait(&error) => {}
            read => return read.map(reported),
        }
        // A row whose large values are still being fetched answers once
        // their chunks arrive, while the upstream that will send them is
        // connected (a reloaded tab's rows come from its relay first).
        let mut attempt = Box::pin(read());
        poll_fn(
            |cx| match std::task::ready!(std::future::Future::poll(attempt.as_mut(), cx)) {
                Err(error) if wait(&error) => {
                    attempt.set(read());
                    Poll::Pending
                }
                read => Poll::Ready(read.map(&reported)),
            },
        )
        .await
    }
}

/// Durability acks a store holds back from its sessions until its host
/// has persisted the store ([`Db::defer_durability_acks`]).
#[derive(Default)]
pub(crate) struct HeldAcks {
    /// Acks held so far: the number the next one gets.
    pub(super) issued: u64,
    /// Each held ack, by number, with the session it is for.
    held: VecDeque<(u64, SubscriberId, SyncMessage)>,
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Send `message`, which tells session `index` one of its commits is
    /// in this store, or hold it until the host has persisted the store.
    pub(crate) fn push_durability_ack(&self, index: usize, message: SyncMessage) {
        let generation = self.sessions.borrow()[index].generation;
        match self.held_acks.borrow_mut().as_mut() {
            Some(acks) => {
                let subscriber = SubscriberId {
                    slot: index,
                    generation,
                };
                acks.held.push_back((acks.issued, subscriber, message));
                acks.issued += 1;
            }
            None => self.sessions.borrow_mut()[index].outbox.push(message),
        }
    }
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Hold every ack that tells a session one of its commits is in this
    /// store (a relay's `Stored`, a replica's own acceptance) until the
    /// host reports the store persisted ([`Self::persisted`]). For a host
    /// whose file writes complete only after the commit returns, as an
    /// IndexedDB-backed browser file's do: without it a session would
    /// count as `Local` a commit that a failed or unfinished write can
    /// still lose (INV-SYNC-55).
    pub fn defer_durability_acks(&self) {
        self.inner
            .held_acks
            .borrow_mut()
            .get_or_insert_with(HeldAcks::default);
    }

    /// The point a persist starting now covers, while any ack is held:
    /// pass it to [`Self::persisted`] once everything committed so far is
    /// in the host's storage. `None` when nothing waits for a persist.
    pub fn persist_point(&self) -> Option<u64> {
        let held = self.inner.held_acks.borrow();
        let acks = held.as_ref()?;
        let point = if self.inner.operation.try_lock().is_some() {
            acks.issued
        } else {
            self.inner.prior_ack_point.get()
        };
        acks.held
            .front()
            .filter(|(at, _, _)| *at < point)
            .map(|_| point)
    }

    /// Everything committed before `point` ([`Self::persist_point`]) is in
    /// the host's storage: send the acks held for it to their sessions
    /// (dropping those of sessions that went away). Whether any was sent:
    /// the host then ticks to deliver them.
    pub fn persisted(&self, point: u64) -> bool {
        let mut held = self.inner.held_acks.borrow_mut();
        let Some(acks) = held.as_mut() else {
            return false;
        };
        let mut released = Vec::new();
        while acks.held.front().is_some_and(|(at, _, _)| *at < point) {
            let (_, to, message) = acks.held.pop_front().expect("front checked");
            if self.inner.transports.borrow().contains_key(&to) {
                released.push((to, message));
            }
        }
        drop(held);
        if released.is_empty() {
            return false;
        }
        self.inner
            .session_control(SessionControl::Acknowledge(released));
        true
    }
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Mark this store as a non-durable foreground over a durable relay:
    /// its own store starts empty each time, so a subscription's opening,
    /// whatever its tier, waits for the upstream's answer (the relay's
    /// stored view, or its upstream's once that answers).
    pub async fn set_non_durable_client(&self) {
        let _operation = self.write_operation().await;
        let inner = self.inner.without_overlay();
        debug_assert!(
            inner.sessions.borrow().is_empty(),
            "a non-durable client serves no sessions"
        );
        inner.non_durable.set(true);
        if inner.client().is_some() {
            inner
                .me
                .set(inner.own_code().await.expect("intern this replica's node"));
        }
    }
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Test diagnostics: pending txs, overlaid rows, fates.
    pub fn sync_debug(&self) -> String {
        let inner = &self.inner;
        let Some(_lease) = self.inner.operation.try_lock() else {
            return "database operation in progress".to_owned();
        };
        let Some(client) = inner.client() else {
            return "not a client".to_owned();
        };
        format!(
            "pending {:?} sent {} unsent {} baseline {:?} fates {:?} connected {}",
            client
                .pending
                .borrow()
                .iter()
                .map(|p| p.tx)
                .collect::<Vec<_>>(),
            client.sent.len(),
            client.port.queues.unsent.borrow().len(),
            client
                .baselines
                .keys()
                .map(|(t, r, _)| (t.clone(), *r))
                .collect::<Vec<_>>(),
            client
                .fates
                .iter()
                .map(|(tx, r)| (*tx, r.is_ok()))
                .collect::<BTreeMap<_, _>>(),
            client.port.connected(),
        )
    }
}

/// What [`Db::answer_pulls`] made of a session's pulls.
struct Answered {
    replies: Vec<SyncMessage>,
    /// A relay's pulls of nodes it is fetching from its upstream.
    parked: Vec<WirePull>,
    /// Pulls past the answer's byte budget.
    deferred: Vec<WirePull>,
    /// Pulls the chunk store failed to answer, with why.
    store_failed: Vec<(WirePull, Error)>,
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// The chunk store is asked again: every session's pulls it failed to
    /// answer are answered again with it (as deferred pulls, once the
    /// session's outbox drains). Whether there were any.
    pub(crate) fn retry_store_failed_pulls(&self) -> bool {
        let mut any = false;
        for index in 0..self.sessions.borrow().len() {
            let pulls = self.sessions.borrow()[index].store_failed_pulls.take();
            if pulls.is_empty() {
                continue;
            }
            any = true;
            // Answered again, they want from the store what it holds of
            // them (their offloaded leaves), as any pull does.
            self.sessions.borrow()[index]
                .deferred_pulls
                .borrow_mut()
                .extend(pulls);
        }
        any
    }

    /// On a store no batch fetches for, answer the pulls that failed with
    /// a storage error again when their wait is over ([`StoreRetry`]).
    /// With no wait on and no pull waiting or being answered again, the
    /// store has answered: its next failure waits the shortest wait again.
    /// Any other store's pulls are left to its batches.
    fn retry_store_failed_pulls_when_due(&self) {
        if !self.chunks.never_fetches() {
            return;
        }
        let now = self.now_ms();
        if self.store_retry.borrow_mut().due(now) {
            self.retry_store_failed_pulls();
        } else if self.store_retry.borrow().failures > 0
            && self.store_retry.borrow().not_before.is_none()
            && self.sessions.borrow().iter().all(|session| {
                session.store_failed_pulls.borrow().is_empty()
                    && session.deferred_pulls.borrow().is_empty()
            })
        {
            self.store_retry.replace(StoreRetry::default());
        }
    }
}

/// What a remote reader is told of `event` on its read `id`: a read whose
/// rows the chunk store failed to give ends at the client with why, rather
/// than waiting on rows that never come. Only store failures are sent
/// here; other rejections reach remote readers as they did before.
fn store_refusal(id: u64, event: &SubscriptionEvent) -> Option<SyncMessage> {
    match event {
        // A closing store refuses as a failing one did (and `Closed` crosses
        // the wire as `Storage`).
        SubscriptionEvent::Rejected { code, message, .. }
            if matches!(code, ErrorCode::Storage | ErrorCode::Closed) =>
        {
            Some(SyncMessage::Refused {
                id,
                code: *code,
                message: message.clone(),
            })
        }
        _ => None,
    }
}

#[cfg(feature = "testing")]
thread_local! {
    static SESSION_READ_CELLS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Make the authority decode a session read's cells, as a relay does, so
/// a test can compare its answers with and without them.
#[cfg(feature = "testing")]
#[doc(hidden)]
pub fn decode_session_read_cells_for_test(decode: bool) {
    SESSION_READ_CELLS.with(|cell| cell.set(decode));
}

fn session_read_decodes_cells() -> bool {
    #[cfg(feature = "testing")]
    return SESSION_READ_CELLS.with(std::cell::Cell::get);
    #[cfg(not(feature = "testing"))]
    false
}

const PRUNED_TXS_DDL: &str = "CREATE TABLE IF NOT EXISTS _jazz_pruned_txs \
     (n INTEGER PRIMARY KEY, waiting INTEGER, through INTEGER NOT NULL)";

/// What a store was last seen to hold, and the connection's rollback count
/// ([`crate::values::rollbacks`]) when it was seen.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Known {
    pub(crate) holds: bool,
    pub(crate) rollbacks: u64,
}

#[cfg(feature = "testing")]
thread_local! {
    static PRUNED_TXS_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many times this thread asked `sqlite_master` whether a store holds
/// `_jazz_pruned_txs`.
#[cfg(feature = "testing")]
#[doc(hidden)]
pub fn pruned_txs_lookups_for_test() -> usize {
    PRUNED_TXS_LOOKUPS.with(std::cell::Cell::get)
}

/// Whether `_jazz_pruned_txs` exists, asked of `sqlite_master` only when
/// `known` cannot answer: every new commit to latest-only tables asks. The
/// table is never dropped and only this connection writes the store, so an
/// answer goes stale only by this connection's own `CREATE` (which records
/// the new answer, [`pruned_txs_created`]) or by a rollback undoing that
/// `CREATE` (which moves the rollback count, and the table is read again).
/// [`PRUNED_TXS_DDL`] has one user, which records it: anything else that
/// came to create the table on an open connection would have to as well.
async fn has_pruned_txs<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    known: &std::cell::Cell<Option<Known>>,
) -> Result<bool, Error> {
    let rollbacks = crate::values::rollbacks(conn);
    if let Some(known) = known.get()
        && known.rollbacks == rollbacks
    {
        return Ok(known.holds);
    }
    #[cfg(feature = "testing")]
    PRUNED_TXS_LOOKUPS.with(|count| count.set(count.get() + 1));
    let holds = conn
        .cached_row(
            "SELECT count(*) > 0 FROM sqlite_master \
             WHERE type = 'table' AND name = '_jazz_pruned_txs'",
            [],
            |r| r.get(0),
        )
        .await
        .map_err(storage)?;
    known.set(Some(Known { holds, rollbacks }));
    Ok(holds)
}

/// Record that `_jazz_pruned_txs` was just created on `conn`.
fn pruned_txs_created<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    known: &std::cell::Cell<Option<Known>>,
) {
    known.set(Some(Known {
        holds: true,
        rollbacks: crate::values::rollbacks(conn),
    }));
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Table `name`'s catalogue identity as `consulted.inner` stores it,
    /// for a composite support key: `None` while this store does not know
    /// it, or when `inner` is not a scalar `uuid` column, whose cells could
    /// not equal it.
    fn identity_cell(
        schema: &Schema,
        consulted: &crate::values::Table,
        inner: &str,
        name: &str,
        namespace: Option<[u8; 16]>,
    ) -> Option<Sql> {
        use crate::records::ValueType;
        let uuid = inner == "id"
            || (!crate::compile::is_array(consulted, inner)
                && consulted.columns.iter().any(|column| {
                    let mut ty = &column.ty;
                    while let ValueType::Nullable(inner) = ty {
                        ty = inner;
                    }
                    column.name == inner && column.tags.is_none() && matches!(ty, ValueType::Uuid)
                }));
        let target = schema.table(name).ok()?;
        if !uuid {
            return None;
        }
        namespace.map(|namespace| {
            Sql::Blob(
                crate::names::identity(namespace, &target.stored, None)
                    .as_bytes()
                    .to_vec(),
            )
        })
    }

    /// The namespace used by policies whose names come from `schema`.
    /// A replica can bind identities once it knows both the namespace and the names.
    pub(super) async fn identity_namespace(
        &self,
        schema: &Schema,
    ) -> Result<Option<[u8; 16]>, Error> {
        let Some(namespace) = self.stored_namespace().await? else {
            return Ok(None);
        };
        // The owner's version id is kept; hashing a schema per check is not.
        let version = if std::ptr::eq(schema, &*self.owner()) {
            self.owner_version.get()
        } else {
            schema.version
        };
        Ok(self.names_confirmed(&version).then_some(namespace))
    }
}

#[cfg(test)]
mod tests {
    /// Alice's read may reach its deadline before the host arms it. Test
    /// the scheduler directly to reproduce the boundary without sleeping.
    #[test]
    fn scheduling_an_elapsed_deadline_wakes_the_host_immediately() {
        let wakes = super::Wakes::default();
        let requests = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let recorded = std::rc::Rc::clone(&requests);
        *wakes.hook.borrow_mut() = Some(Box::new(move |at| recorded.borrow_mut().push(at)));
        let elapsed = super::Instant::now();
        let later = elapsed + std::time::Duration::from_secs(60);
        wakes.wake_at(later);
        wakes.wake_at(elapsed);
        assert_eq!(requests.borrow().as_slice(), &[Some(later), None]);
        assert_eq!(wakes.armed.get(), Some(later));
    }

    /// A known catalogue version's bytes are what they were before versions
    /// decoded one by one (pinned from `main`, where `CatalogueVersion`
    /// held a `SchemaVersion`), and decode back to `Known`.
    #[test]
    fn a_known_catalogue_versions_bytes_are_unchanged() {
        let json = br#"{"tables":{"notes":{"columns":[{"name":"title","column_type":{"type":"Text"},"nullable":false}],"policies":{"select":{"using":{"type":"True"},"with_check":null},"insert":{"using":null,"with_check":{"type":"True"}},"update":{"using":{"type":"True"},"with_check":{"type":"True"}},"delete":{"using":{"type":"True"},"with_check":null}}}}}"#;
        let schema =
            jazz_model::model::public_schema_convert::decode_public_schema_json(json).unwrap();
        let version = super::CatalogueVersion {
            schema: super::CatalogueSchema::Known(crate::protocol::SchemaVersion::new(schema)),
            names: vec![(
                "notes".into(),
                "notes".into(),
                vec![("title".into(), "title".into())],
            )],
        };
        let golden = concat!(
            "10da442a8fd3d15524aedf5ca236ddbfcace027b227461626c6573223a7b226e6f746573223a7b22",
            "636f6c756d6e73223a5b7b226e616d65223a227469746c65222c22636f6c756d6e5f74797065223a",
            "7b2274797065223a2254657874227d2c226e756c6c61626c65223a66616c73657d5d2c22706f6c69",
            "63696573223a7b2273656c656374223a7b227573696e67223a7b2274797065223a2254727565227d",
            "2c22776974685f636865636b223a6e756c6c7d2c22696e73657274223a7b227573696e67223a6e75",
            "6c6c2c22776974685f636865636b223a7b2274797065223a2254727565227d7d2c22757064617465",
            "223a7b227573696e67223a7b2274797065223a2254727565227d2c22776974685f636865636b223a",
            "7b2274797065223a2254727565227d7d2c2264656c657465223a7b227573696e67223a7b22747970",
            "65223a2254727565227d2c22776974685f636865636b223a6e756c6c7d7d7d7d7d01056e6f746573",
            "056e6f74657301057469746c65057469746c65",
        );
        let bytes = postcard::to_allocvec(&version).unwrap();
        let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, golden);
        let decoded: super::CatalogueVersion = postcard::from_bytes(&bytes).unwrap();
        assert!(matches!(decoded.schema, super::CatalogueSchema::Known(_)));
        assert_eq!(decoded, version);
    }

    /// Pulls a chunk store fails while a wait is on share that wait; each
    /// failed round doubles the next wait, up to the longest, however many
    /// rounds fail.
    #[test]
    fn a_store_retry_wait_is_shared_doubles_and_stops_at_the_longest() {
        let mut retry = super::StoreRetry::default();
        assert!(!retry.due(i64::MAX), "no wait is on");
        retry.failed(0);
        retry.failed(500);
        assert!(!retry.due(999));
        assert!(
            retry.due(1_000),
            "the second failure joined the first's wait"
        );
        assert!(!retry.due(i64::MAX), "a wait is over once");
        let mut now = 1_000;
        for wait in [2_000, 4_000, 8_000, 16_000, 32_000, 60_000, 60_000] {
            retry.failed(now);
            assert!(!retry.due(now + wait - 1), "{wait}");
            now += wait;
            assert!(retry.due(now), "{wait}");
        }
        retry.failures = u32::MAX;
        assert!(retry.failed(now));
        assert!(!retry.failed(now), "a wait is on");
        assert!(!retry.due(now + 59_999));
        assert!(retry.due(now + 60_000));
    }

    /// A clock set back while a wait is on does not lengthen it past the
    /// longest wait: the wait is over once it ends further off than that.
    #[test]
    fn a_store_retry_wait_is_not_lengthened_by_a_clock_set_back() {
        let mut retry = super::StoreRetry::default();
        let now = 10_000_000;
        retry.failed(now);
        assert!(!retry.due(now - 59_000), "within the longest wait");
        assert!(
            retry.due(now - 60_000),
            "an hour back is not an hour's wait"
        );
        retry.failed(now);
        assert!(retry.due(now - 3_600_000));
    }

    /// Whether `_jazz_pruned_txs` exists is read once and then answered from
    /// memory; a rollback that undoes its `CREATE` makes it read again, so a
    /// resend after that rollback is answered as on a store that never
    /// pruned (no "no such table" error, no stale "exists").
    #[test]
    fn the_pruned_table_bit_follows_a_rolled_back_create() {
        let conn = Storage::open_in_memory().unwrap();
        let known = std::cell::Cell::new(None);
        let on_disk = |conn: &Storage| -> bool {
            crate::options::block_on(conn.query_row(
                "SELECT count(*) > 0 FROM sqlite_master WHERE name = '_jazz_pruned_txs'",
                [],
                |r| r.get(0),
            ))
            .unwrap()
        };
        assert!(!crate::options::block_on(super::has_pruned_txs(&conn, &known)).unwrap());

        conn.begin_savepoint("upload").unwrap();
        crate::options::block_on(conn.execute_batch(super::PRUNED_TXS_DDL)).unwrap();
        super::pruned_txs_created(&conn, &known);
        assert!(crate::options::block_on(super::has_pruned_txs(&conn, &known)).unwrap());
        conn.end_savepoint("upload", false).unwrap();
        assert!(!on_disk(&conn));
        assert!(
            !crate::options::block_on(super::has_pruned_txs(&conn, &known)).unwrap(),
            "the rolled-back CREATE is still believed"
        );

        crate::options::block_on(conn.execute_batch(super::PRUNED_TXS_DDL)).unwrap();
        super::pruned_txs_created(&conn, &known);
        assert!(crate::options::block_on(super::has_pruned_txs(&conn, &known)).unwrap());
        // A rollback that undid nothing of it keeps the table.
        conn.begin_savepoint("other").unwrap();
        conn.end_savepoint("other", false).unwrap();
        assert!(on_disk(&conn));
        assert!(crate::options::block_on(super::has_pruned_txs(&conn, &known)).unwrap());
    }

    /// A thin client's writer node carries its mark; a node minted as raw
    /// random bytes (alpha.59) that reads as version 8 does not.
    #[test]
    fn only_a_derived_writer_node_reads_as_a_thin_clients() {
        use jazz_types::ids::AuthorSubject;
        let author = AuthorSubject::for_test_bytes([1; 16]);
        let derived = super::origin_node(&author, [7; 16]);
        assert!(super::is_origin_node(derived));
        assert_ne!(derived, super::origin_node(&author, [8; 16]));
        assert_ne!(
            derived,
            super::origin_node(&AuthorSubject::for_test_bytes([2; 16]), [7; 16])
        );
        // Version 8, RFC 9562 variant, untagged.
        let legacy = [
            0x3a, 0x51, 0x0c, 0x9e, 0x44, 0x02, 0x8f, 0x13, 0xa7, 0x60, 0x11, 0xd2, 0x5e, 0x09,
            0xbb, 0x4c,
        ];
        assert!(!super::is_origin_node(legacy));
        assert!(!super::is_origin_node(
            *jazz_types::ids::NodeUuid::random_from([0x88; 16]).as_bytes()
        ));
    }

    /// The writer node of a client that bounds its resends, as stored and
    /// sent (a durable encoding): a client node tagged `jzRB` derives one
    /// tagged `jzTB`, any other one tagged `jzTW`, both pinned to the byte.
    /// A unit test: the derivation is not reachable from a public API that
    /// shows its bytes.
    #[test]
    fn a_client_that_bounds_its_resends_derives_a_writer_node_of_its_own() {
        use jazz_types::ids::AuthorSubject;
        let author = AuthorSubject::for_test_bytes([1; 16]);
        let mut client = [7u8; 16];
        client[..4].copy_from_slice(b"jzRB");
        let client = super::marked_v8(client);
        assert!(super::bounds_resends(client));
        assert!(!super::bounds_resends([7; 16]));
        let bounded = super::origin_node(&author, client);
        let unbounded = super::origin_node(&author, [7; 16]);
        assert!(super::is_origin_node(bounded) && super::is_bounded_origin_node(bounded));
        assert!(super::is_origin_node(unbounded) && !super::is_bounded_origin_node(unbounded));
        let hex = |node: [u8; 16]| node.iter().map(|b| format!("{b:02x}")).collect::<String>();
        assert_eq!(hex(bounded), "6a7a54420ca787b39ab8eca2ca4480e8");
        assert_eq!(hex(unbounded), "6a7a5457cf8b8a358e3c406d91a700d7");
    }

    /// Only a chunk store's failure becomes a refusal, carrying the
    /// error's own message, not its text with the code in front.
    #[test]
    fn only_store_failures_are_refused_to_remote_readers() {
        let rejected = |code| super::SubscriptionEvent::Rejected {
            code,
            message: "bucket unreachable".to_owned(),
            reason: format!("{code:?}: bucket unreachable"),
        };
        match super::store_refusal(7, &rejected(super::ErrorCode::Storage)) {
            Some(super::SyncMessage::Refused { id, code, message }) => {
                assert_eq!(id, 7);
                assert_eq!(code, super::ErrorCode::Storage);
                assert_eq!(message, "bucket unreachable");
            }
            other => panic!("{other:?}"),
        }
        assert!(super::store_refusal(7, &rejected(super::ErrorCode::Query)).is_none());
        assert!(super::store_refusal(7, &super::SubscriptionEvent::Closed).is_none());
    }

    use super::*;

    /// A serializable commit's reads, at a branch view or not.
    fn serializable(view: ReadViewSourceSpec) -> WireKind {
        WireKind::Serializable {
            snapshot: 7,
            reads: vec![WireRead {
                version: [1; 16],
                query: Query::from("todos"),
                binding: BTreeMap::new(),
                include_deleted: false,
                rows: vec![([2; 16], None, 5)],
                view,
            }],
            own: vec![3],
        }
    }

    fn draft_over_main() -> ReadViewSourceSpec {
        let branch = |byte: u8| {
            crate::protocol::BranchSelector::new([(
                "branch_id",
                Value::Uuid(uuid::Uuid::from_bytes([byte; 16])),
            )])
        };
        ReadViewSourceSpec::BranchView {
            head: branch(2),
            base: Some(crate::protocol::BranchViewBase::current(branch(1))),
        }
    }

    /// `WireKind` as it was encoded before branch reads (jazz#5806).
    #[derive(Serialize, Deserialize)]
    enum OldWireKind {
        Mergeable,
        Serializable {
            snapshot: u64,
            reads: Vec<OldWireRead>,
            own: Vec<u64>,
        },
    }

    #[derive(Serialize, Deserialize)]
    struct OldWireRead {
        version: [u8; 16],
        query: Query,
        binding: BTreeMap<String, Value>,
        include_deleted: bool,
        rows: Vec<([u8; 16], Option<[u8; 16]>, u64)>,
    }

    /// A serializable commit whose reads all went through the root view
    /// encodes exactly as before, so a peer without
    /// `FEATURE_SERIALIZABLE_BRANCH_READS` takes it; one with a branch read
    /// travels as the appended `SerializableViews`, which keeps each read's
    /// view and which such a peer cannot decode (hence the feature gate).
    #[test]
    fn a_branch_read_commit_travels_as_serializable_views() {
        let old = OldWireKind::Serializable {
            snapshot: 7,
            reads: vec![OldWireRead {
                version: [1; 16],
                query: Query::from("todos"),
                binding: BTreeMap::new(),
                include_deleted: false,
                rows: vec![([2; 16], None, 5)],
            }],
            own: vec![3],
        };
        let root = serializable(ReadViewSourceSpec::Current);
        assert!(!root.reads_branch_views());
        assert_eq!(
            postcard::to_allocvec(&root).unwrap(),
            postcard::to_allocvec(&old).unwrap()
        );
        assert!(matches!(
            postcard::to_allocvec(&WireKind::Mergeable)
                .unwrap()
                .as_slice(),
            [0]
        ));

        let viewed = serializable(draft_over_main());
        assert!(viewed.reads_branch_views());
        let bytes = postcard::to_allocvec(&viewed).unwrap();
        assert_eq!(bytes[0], 2, "the appended SerializableViews variant");
        let WireKind::Serializable { reads, .. } = postcard::from_bytes(&bytes).unwrap() else {
            panic!("not serializable");
        };
        assert_eq!(reads[0].view, draft_over_main());
        assert!(postcard::from_bytes::<OldWireKind>(&bytes).is_err());

        // A views list that does not match the reads is malformed.
        let WireKindRepr::SerializableViews {
            snapshot,
            reads,
            own,
            mut views,
        } = WireKindRepr::from(serializable(draft_over_main()))
        else {
            panic!("not SerializableViews");
        };
        views.push(ReadViewSourceSpec::Current);
        let malformed = postcard::to_allocvec(&WireKindRepr::SerializableViews {
            snapshot,
            reads,
            own,
            views,
        })
        .unwrap();
        assert!(postcard::from_bytes::<WireKind>(&malformed).is_err());
    }

    fn holds(message: &SyncMessage) -> (u64, Vec<[u8; 16]>, Vec<[u8; 16]>) {
        let SyncMessage::Holds { id, added, removed } = message else {
            panic!("not a Holds: {message:?}");
        };
        let ids = |rows: &[(String, [u8; 16])]| rows.iter().map(|(_, id)| *id).collect();
        (*id, ids(added), ids(removed))
    }

    /// A read is told nothing it holds before its opening (an unsettled
    /// delta at a relay may hold rows ahead of it, and the replica takes
    /// the first `Holds` for all of them), then all it holds, then each
    /// change.
    #[test]
    fn holds_wait_for_the_opening_then_carry_changes() {
        let mut watch = Watches::default();
        let (a, b) = ([1; 16], [2; 16]);
        let key_a = watch.row("rooms", a);
        watch.hold(7, key_a);
        assert!(watch.take_holds().is_empty(), "not opened yet");

        watch.opened(7);
        let key_b = watch.row("rooms", b);
        watch.hold(7, key_b);
        let told = watch.take_holds();
        assert_eq!(told.len(), 1);
        assert_eq!(holds(&told[0]), (7, vec![a, b], vec![]), "all it holds");
        assert!(watch.take_holds().is_empty(), "nothing changed since");

        watch.release_key(7, key_a);
        let told = watch.take_holds();
        assert_eq!(holds(&told[0]), (7, vec![], vec![a]), "what it lost");

        // An opened read that holds nothing is still told so.
        watch.opened(8);
        let told = watch.take_holds();
        assert_eq!(holds(&told[0]), (8, vec![], vec![]));
    }

    #[test]
    fn replace_name_rewrites_only_whole_names() {
        assert_eq!(
            replace_name("todos, todos_old and (todos)", "todos", "tasks"),
            "tasks, todos_old and (tasks)"
        );
        assert_eq!(
            replace_name("title~ab12cd`", "title~ab12cd", "name"),
            "name`"
        );
        assert_eq!(
            replace_name("xtitle~ab12cd", "title~ab12cd", "name"),
            "xtitle~ab12cd"
        );
    }

    fn image(id: u8, seq: u64, body: usize) -> Image {
        Image {
            written: None,
            floor: None,
            purged: false,
            table: "notes".to_owned(),
            id: [id; 16],
            key: Vec::new(),
            at: Pos::at(seq),
            deleted: false,
            content: true,
            cells: vec![("body".to_owned(), Cell::Blob(vec![0; body]))],
        }
    }

    fn shipped(messages: &[SyncMessage]) -> Vec<Vec<(u8, u64)>> {
        messages
            .iter()
            .map(|message| match message {
                SyncMessage::Rows { images, .. } => images
                    .iter()
                    .map(|image| (image.id[0], image.at.seq))
                    .collect(),
                other => panic!("not Rows: {other:?}"),
            })
            .collect()
    }

    #[test]
    fn a_position_is_one_order_preserving_integer_on_disk_and_on_the_wire() {
        let positions = [
            Pos::at(0),
            Pos::at(1),
            Pos::at(MAX_SEQ),
            Pos::pending(0),
            Pos::pending(7),
            Pos::pending(MAX_SEQ),
        ];
        for pair in positions.windows(2) {
            assert!(pair[0] < pair[1] && pair[0].t() < pair[1].t(), "{pair:?}");
        }
        for at in positions {
            assert!(at.t() >= 0 && at.t() < 1 << 53, "{at:?} is JavaScript-safe");
            assert_eq!(Pos::from_t(at.t()), at);
            let bytes = postcard::to_allocvec(&at).unwrap();
            assert_eq!(bytes, postcard::to_allocvec(&(at.t() as u64)).unwrap());
            assert_eq!(postcard::from_bytes::<Pos>(&bytes).unwrap(), at);
        }
        // An accepted position is its seq, as every scalar wire position is.
        assert_eq!(Pos::at(42).t(), 42);
        // A pending position is the pending flag over its writer's clock.
        assert_eq!(Pos::pending(42).t(), (1 << SEQ_BITS) | 42);
        assert!(Pos::pending(0) > Pos::at(MAX_SEQ));
        let past = postcard::to_allocvec(&(2u64 << SEQ_BITS)).unwrap();
        assert!(
            postcard::from_bytes::<Pos>(&past).is_err(),
            "no kind past pending"
        );
    }

    /// An authority seq a peer sends, where it names an accepted version,
    /// is refused past the accepted band instead of being masked into
    /// another seq.
    #[test]
    fn a_peers_accepted_seq_past_the_band_is_refused_on_decode() {
        fn decodes<T: Serialize + for<'de> Deserialize<'de>>(value: &T) -> bool {
            postcard::from_bytes::<T>(&postcard::to_allocvec(value).unwrap()).is_ok()
        }
        let read = |since| SyncMessage::Read {
            id: 1,
            query: Box::new(crate::query::Query::from("notes")),
            binding: BTreeMap::new(),
            include_deleted: false,
            tier: ReadTier::Remote,
            wait: None,
            view: Box::new(ReadViewSourceSpec::Current),
            since: Some(Since {
                through: since,
                context: None,
            }),
            span: ReadSpan::Live,
        };
        let serializable = |snapshot| WireKind::Serializable {
            snapshot,
            reads: Vec::new(),
            own: Vec::new(),
        };
        let proof = |seq| AccessProof {
            key: Vec::new(),
            seq,
        };
        let delta = |seq| WireDelta {
            seq,
            base: 0,
            edits: Vec::new(),
        };
        for (seq, ok) in [(MAX_SEQ, true), (MAX_SEQ + 1, false), (u64::MAX, false)] {
            assert_eq!(decodes(&read(seq)), ok, "since {seq}");
            assert_eq!(decodes(&serializable(seq)), ok, "snapshot {seq}");
            assert_eq!(decodes(&proof(seq)), ok, "access proof {seq}");
            assert_eq!(decodes(&delta(seq)), ok, "delta {seq}");
            assert_eq!(decodes(&BuiltOn::Seq(seq)), ok, "built on {seq}");
            let commit = SyncMessage::Commit {
                id: tx_id([1; 16], 1),
                clock: seq,
                ops: Vec::new(),
                acting: Acting::Own,
                kind: WireKind::Mergeable,
            };
            assert_eq!(decodes(&commit), ok, "commit clock {seq}");
        }
    }

    #[test]
    fn rows_over_the_bound_split_between_commits_in_seq_order() {
        let images = vec![
            image(1, 3, 100),
            image(2, 1, 100),
            image(3, 3, 100),
            image(4, 2, 100),
        ];
        let tx_ids = vec![(Pos::at(1), [9; 16], 1)];
        let messages = rows_messages(images, tx_ids.clone(), 300);
        // seq 1 and 2 fit together; seq 3's two versions stay together.
        assert_eq!(
            shipped(&messages),
            [vec![(2, 1), (4, 2)], vec![(1, 3), (3, 3)]]
        );
        let SyncMessage::Rows { tx_ids: first, .. } = &messages[0] else {
            unreachable!()
        };
        assert_eq!(first, &tx_ids, "the tx ids go with the first part");
    }

    #[test]
    fn one_commit_over_the_bound_still_travels_whole() {
        let images = vec![image(1, 5, 300), image(2, 5, 300)];
        assert_eq!(
            shipped(&rows_messages(images, Vec::new(), 250)),
            [vec![(1, 5), (2, 5)]]
        );
    }

    #[test]
    fn rows_under_the_bound_keep_their_order_in_one_message() {
        let images = vec![image(1, 3, 10), image(2, 1, 10)];
        assert_eq!(
            shipped(&rows_messages(images, Vec::new(), 250)),
            [vec![(1, 3), (2, 1)]]
        );
        assert!(rows_messages(Vec::new(), Vec::new(), 250).is_empty());
    }

    #[test]
    fn a_joiner_refuses_a_split_message_over_its_ceiling() {
        let bytes = postcard::to_allocvec(&SyncMessage::Unsubscribe { id: 7 }).unwrap();
        let parts = [
            [&[PART], &bytes[..1]].concat(),
            [&[LAST_PART], &bytes[1..]].concat(),
        ];
        let mut joiner = FrameJoiner::with_ceiling(bytes.len());
        assert!(joiner.push(&parts[0]).unwrap().is_none());
        assert!(matches!(
            joiner.push(&parts[1]).unwrap(),
            Some(SyncMessage::Unsubscribe { id: 7 })
        ));
        let mut joiner = FrameJoiner::with_ceiling(bytes.len() - 1);
        assert!(joiner.push(&parts[0]).unwrap().is_none());
        assert!(joiner.push(&parts[1]).is_err());
    }

    fn refusal() -> Error {
        Error::new(ErrorCode::Query, "refused")
    }

    /// A live read's per-connection state moves only on messages of the
    /// connection it is on. White-box: each connection owns its transport,
    /// so no public path delivers an older connection's message to compare
    /// against; the rule is checked on the state itself.
    #[test]
    fn a_link_read_moves_only_on_its_own_connection() {
        let mut link = LinkRead::new(Some(2));
        assert!(matches!(link.phase, Phase::Unsent));
        link.sent(1);
        assert!(
            matches!(link.phase, Phase::Unsent),
            "an older link sent nothing"
        );
        link.sent(2);
        assert!(matches!(link.phase, Phase::Sent));
        // An older connection's messages are ignored.
        assert_eq!(link.told(1), None);
        assert!(!link.answered(1, true));
        assert!(!link.refused(1, refusal()));
        assert!(matches!(link.phase, Phase::Sent) && !link.told);
        // The current one's move it on: told, then answered.
        assert_eq!(link.told(2), Some(true));
        assert_eq!(
            link.told(2),
            Some(false),
            "only the first Holds is the first"
        );
        assert!(link.answered(2, false));
        assert_eq!(link.answer(), Some(false));
        assert!(link.refusal().is_none());
    }

    /// The one reset (a dropped link, or a new one) forgets everything the
    /// last connection said. White-box for the same reason as above: the
    /// dropped link's messages have no public way back in.
    #[test]
    fn a_link_read_starts_over_on_each_reset() {
        let mut link = LinkRead::new(Some(1));
        link.told(1);
        link.answered(1, true);
        // The link dropped: nothing it sends moves the read any more.
        link.reset_for(None);
        assert!(matches!(link.phase, Phase::Unsent) && !link.told);
        assert!(!link.answered(1, true));
        assert_eq!(link.told(1), None);
        // A new link starts it over.
        link.reset_for(Some(2));
        assert!(link.refused(2, refusal()));
        assert!(link.refusal().is_some());
        assert!(link.answer().is_none());
        // An answer on the same connection lifts the refusal (one it took
        // from the last link's catalogue, say).
        assert!(link.answered(2, true));
        assert!(link.refusal().is_none());
        assert_eq!(link.answer(), Some(true));
    }

    /// A refusal this store makes of its own link stands with no link up,
    /// and lifts only on the connection whose catalogue it mirrors.
    /// White-box: the window between a new link and its `Welcome` is not
    /// observable through the public API.
    #[test]
    fn a_link_refused_by_this_store_lifts_on_its_catalogue() {
        let mut link = LinkRead::new(None);
        link.refuse_link(refusal());
        assert!(link.refusal().is_some(), "refused with no link up");
        link.unrefused(1);
        assert!(link.refusal().is_some(), "no link lifts it");
        link.reset_for(Some(3));
        link.refuse_link(refusal());
        link.unrefused(3);
        assert!(matches!(link.phase, Phase::Sent));
    }

    /// What subscribers see: the current connection's answer (first loads,
    /// relays) resets with each connection; the last confirmed answer, and
    /// its tier, stands until another answer replaces it. White-box: it
    /// pins `ReadSignal` as `LiveRead::publish` writes it, which the
    /// integration tests in `sync_read_state` observe only through events.
    #[test]
    fn a_live_read_keeps_its_last_confirmed_answer_across_resets() {
        let mut live = LiveRead {
            refs: 1,
            reach: RemoteReach::REMOTE,
            link: LinkRead::new(Some(1)),
            confirmed: None,
            signal: Rc::new(ReadSignal::default()),
            visible: None,
            holds: HashMap::new(),
            released: HashMap::new(),
            settled_here: false,
        };
        live.publish();
        assert!(!live.signal.confirmed() && !live.signal.answered());
        assert!(live.answered(1, true));
        assert!(live.signal.answered_globally() && live.signal.confirmed_globally());
        // An outage: no answer on any link, the last one still confirmed.
        live.reset_for(None);
        assert!(!live.signal.answered());
        assert!(live.signal.confirmed_globally());
        // A refusal on the next link is reported, and the last answer stands.
        live.reset_for(Some(2));
        live.refused(2, refusal());
        assert!(live.signal.refusal().is_some());
        assert!(live.signal.confirmed_globally());
        // The next answer replaces it: here, a non-global upstream's.
        live.reset_for(Some(3));
        assert!(live.signal.refusal().is_none());
        assert!(live.answered(3, false));
        assert!(live.signal.confirmed() && !live.signal.confirmed_globally());
        // An older link's answer changes nothing.
        assert!(!live.answered(2, true));
        assert!(!live.signal.confirmed_globally());
    }

    /// Alice's store writes the authority namespace inside a savepoint that
    /// rolls back. Only a committed namespace can be read afterward.
    ///
    /// A unit test: no public call rolls back a savepoint after the
    /// namespace is written in it, so this drives the store's own
    /// savepoint and reads its stored metadata.
    #[test]
    fn a_rolled_back_savepoint_forgets_the_namespace_it_wrote() {
        use crate::db::{Db, DbConfig, DbIdentity};
        use crate::ids::{AuthorSubject, NodeUuid};
        use crate::options::block_on;
        use crate::storage::Scoped;
        use jazz_model::model::public_schema::SchemaBuilder;

        let schema = crate::schema::JazzSchema::new(&SchemaBuilder::new().build()).unwrap();
        let alice = block_on(Db::open(DbConfig::new(
            schema,
            DbIdentity {
                node: NodeUuid::from_bytes([1; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        let store = alice.inner.as_ref();
        assert_eq!(block_on(store.stored_namespace()).unwrap(), None);

        block_on(store.conn.db_scope_then("namespace", async || {
            store.persist_namespace([7; 16]).await.unwrap();
            assert_eq!(store.stored_namespace().await.unwrap(), Some([7; 16]));
            Scoped::Undo(())
        }))
        .unwrap();
        assert_eq!(block_on(store.stored_namespace()).unwrap(), None);

        block_on(store.conn.db_scope_then("namespace", async || {
            store.persist_namespace([8; 16]).await.unwrap();
            Scoped::Keep(())
        }))
        .unwrap();
        assert_eq!(block_on(store.stored_namespace()).unwrap(), Some([8; 16]));
    }

    /// A store that read "no namespace" remembers that absence, so its
    /// reads stop asking SQLite; when the namespace then arrives
    /// (`persist_namespace`, its only writer), the next read returns it.
    /// Lower-level: the cached absence lives in the store's facts, which
    /// no public API shows apart from the reads it saves.
    #[test]
    fn a_namespace_persisted_after_reading_none_is_read_next() {
        use crate::db::{Db, DbConfig, DbIdentity};
        use crate::ids::{AuthorSubject, NodeUuid};
        use crate::options::block_on;
        use jazz_model::model::public_schema::SchemaBuilder;

        let schema = crate::schema::JazzSchema::new(&SchemaBuilder::new().build()).unwrap();
        let alice = block_on(Db::open(DbConfig::new(
            schema,
            DbIdentity {
                node: NodeUuid::from_bytes([1; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        let store = alice.inner.as_ref();
        assert_eq!(block_on(store.stored_namespace()).unwrap(), None);
        assert_eq!(
            block_on(store.stored_namespace()).unwrap(),
            None,
            "the absence is read again from what the store knows"
        );
        block_on(store.persist_namespace([9; 16])).unwrap();
        assert_eq!(block_on(store.stored_namespace()).unwrap(), Some([9; 16]));
    }

    /// Alice's store keeps each node's code in memory once it is
    /// interned, and forgets one interned inside a savepoint that rolls
    /// back: the code it held may go to another node, so a kept one would
    /// name the wrong node.
    ///
    /// A unit test: node codes are internal to the store (no public call
    /// shows them), and no public call rolls back right after interning
    /// one, so this drives the store's own savepoint.
    ///
    /// ```text
    /// savepoint: intern bob -> code c, roll back
    /// intern carol -> may take c
    /// intern bob   -> a code of its own, as `_jazz_nodes` says
    /// ```
    #[test]
    fn a_rolled_back_savepoint_forgets_the_node_codes_it_interned() {
        use crate::db::{Db, DbConfig, DbIdentity};
        use crate::ids::{AuthorSubject, NodeUuid};
        use crate::options::block_on;
        use crate::storage::Scoped;
        use jazz_model::model::public_schema::SchemaBuilder;

        let schema = crate::schema::JazzSchema::new(&SchemaBuilder::new().build()).unwrap();
        let alice = block_on(Db::open(DbConfig::new(
            schema,
            DbIdentity {
                node: NodeUuid::from_bytes([1; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        let store = alice.inner.as_ref();
        let (bob, carol) = ([0xb0; 16], [0xca; 16]);
        let stored = |node: [u8; 16]| -> Option<i64> {
            block_on(store.conn.cached_row(
                "SELECT n FROM _jazz_nodes WHERE node = ?1",
                [node.to_vec()],
                |r| r.get(0),
            ))
            .optional()
            .unwrap()
        };

        block_on(store.conn.db_scope_then("node", async || {
            let code = store.node_code(bob).await.unwrap();
            assert_eq!(store.node_code(bob).await.unwrap(), code, "kept");
            Scoped::Undo(())
        }))
        .unwrap();
        assert_eq!(stored(bob), None, "the savepoint rolled bob's row back");

        let carol_code = block_on(store.node_code(carol)).unwrap();
        let bob_code = block_on(store.node_code(bob)).unwrap();
        assert_ne!(bob_code, carol_code);
        assert_eq!(stored(bob), Some(bob_code));
        assert_eq!(stored(carol), Some(carol_code));
        assert_eq!(block_on(store.node_code(bob)).unwrap(), bob_code);
    }
}
