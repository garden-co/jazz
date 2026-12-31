//! Versioned transport frames for link negotiation, channel payloads and protocol errors.

pub mod channels;

use postcard::{take_from_bytes, to_allocvec};
use serde::{Deserialize, Serialize};

use crate::ids::{AuthorSubject, NodeUuid};
use crate::protocol_limits::{MAX_WIRE_BATCH_FRAMES, validate_wire_frame_len};

/// Current Jazz wire protocol version.
///
/// This is the sole supported wire version. It is independent of the v1
/// storage, catalogue, and binding formats: those labels name their own
/// formats and are not wire-protocol compatibility aliases.
pub const WIRE_PROTOCOL_VERSION: u16 = 6;

/// Frozen v6 full-frame artifact rejection corpus. NAPI and WASM execute every
/// frame in the complete Rust message/Hello fixtures, plus these explicit
/// rejection cases, through this module's production decoders. This is
/// test-only input, not a second wire format.
#[cfg(any(test, feature = "testing"))]
pub const WIRE_FRAME_ARTIFACT_CORPUS: &str =
    include_str!("../fixtures/wire_frame_artifact_corpus_v6.json");

/// No optional features.
pub const FEATURE_NONE: WireFeatures = 0;
/// Message frame payloads may be LZ4-compressed at the transport frame seam.
#[cfg(feature = "transport-compression-lz4")]
const FEATURE_PAYLOAD_LZ4: WireFeatures = 1 << 3;
/// Message frame payloads may be Zstandard-compressed at the transport frame seam.
#[cfg(any(
    test,
    feature = "transport-compression-zstd",
    all(target_arch = "wasm32", feature = "transport-compression-ruzstd")
))]
const FEATURE_PAYLOAD_ZSTD: WireFeatures = 1 << 4;
/// Authority-owned authorization scope hydration.  Unlike the first receipt
/// experiment this never accepts caller supplied support query identities.
pub const FEATURE_AUTHORIZATION_SCOPE_VIEWS: WireFeatures = 1 << 7;
/// The endpoint understands a server-admitted, scope-isolated client-relay
/// link.  This is a transport-admission capability only: a peer's advertised
/// role and semantic frames never create the capability.
pub const FEATURE_SCOPE_ISOLATED_CLIENT_RELAY: WireFeatures = 1 << 9;
/// The peer is a thin client, or serves thin clients: it exchanges
/// [`WireFrame::ThinRequest`] and [`WireFrame::ThinResponse`] (SPEC 8.14).
pub const FEATURE_THIN_RESULTS: WireFeatures = 1 << 10;
/// The peer keeps an idle link audible: a server sends
/// [`WireFrame::Heartbeat`] on its keepalive cadence to a client that
/// advertised this, so a client whose platform hides WebSocket pings (a
/// browser) can tell a link that went silently dead from a quiet one.
pub const FEATURE_HEARTBEAT: WireFeatures = 1 << 11;
/// The peer validates (an authority) or forwards (a relay) serializable
/// commits whose reads went through a branch view: a client sends a commit
/// whose reads name their views (`WireKind::SerializableViews` in the sync
/// layer) only over a link that negotiated this (jazz#5806).
pub const FEATURE_SERIALIZABLE_BRANCH_READS: WireFeatures = 1 << 12;
/// The peer decodes and serves the text prefix/suffix predicates
/// (`Predicate::StartsWith`/`EndsWith`, Postcard tags 13/14, and
/// `RelationPredicate::StartsWith`/`EndsWith`, tags 11/12). A peer without
/// it cannot decode a message holding one and drops the link, so a client
/// sends a read or commit using them only over a link that negotiated this,
/// and refuses it locally otherwise.
pub const FEATURE_TEXT_AFFIX_PREDICATES: WireFeatures = 1 << 13;
/// The peer reads an error frame that names its reason
/// ([`WireReasonedError`]): a client advertises this in its `Hello`, and a
/// server then says why it refused the client's credential
/// ([`WireErrorReason`]) instead of leaving the client to read it out of the
/// message. Decided by what the client offered, not by
/// negotiation, so a server can use it for errors before its own hello; a
/// server never advertises it (SPEC 8, "Typed error reasons").
pub const FEATURE_TYPED_ERROR_REASON: WireFeatures = 1 << 14;

/// The replica accepts the ReplaceHolds sync message (v1, tag 21) on an existing link.
pub const FEATURE_REPLACE_HOLDS: WireFeatures = 1 << 15;

/// The thin server decodes and serves
/// [`crate::thin::ThinOp::UpdateLargeValuesWithOptions`] (partial-value
/// updates through a branch view, thin op tag 18). A server without it
/// cannot decode that op and drops the link, so a thin client sends it only
/// over a link that negotiated this, and otherwise refuses the branch-view
/// edit locally as not supported by the server.
pub const FEATURE_THIN_VIEW_PARTIAL_UPDATES: WireFeatures = 1 << 16;

/// The peer takes part in encrypted text merges (E2EE §5.7, SPEC 8
/// §8.1.1): it ships and receives `__e2ee_merge_resolutions` rows with
/// their target rows, merge annotations (Rows v1 or legacy `MergeRows`)
/// and `FetchMergeInputs` (tag 22). A client whose app declares an
/// encrypted text column refuses to open on a link without it, and the
/// authority refuses a commit that authors such a column from one
/// (`encrypted-text-merge-unsupported`). Every build advertises it.
pub const FEATURE_ENCRYPTED_TEXT_MERGE: WireFeatures = 1 << 17;

/// The peer reads the encryption stage message (tag 24,
/// [`crate::protocol::EncryptionStages`]); a peer without it cannot decode
/// one, so it is sent only over links that negotiated this.
///
/// Every build advertises it ([`current_wire_features`]), whatever its
/// binding: the E2EE §2.13 rules that act on the stage live in the shared
/// Rust E2EE client (`jazz-e2ee`, `jazz-e2ee-client`, which reads
/// `Db::encryption_stages`), linked by every binding that writes encrypted
/// records (WASM, NAPI, the FFI behind Swift, Kotlin and Go, React
/// Native's native relay). A build without that client writes no
/// encrypted records, so no stage rule applies to it.
pub const FEATURE_ENCRYPTION_STAGE: WireFeatures = 1 << 18;

/// The peer receives versioned metadata on `Rows` (sync message tag 8).
pub const FEATURE_ROWS_V1: WireFeatures = 1 << 19;

/// The replica reads `CurrentHidden` (sync message tag 25): a history or
/// past read lists older versions of a row whose current version the reader
/// may not read, and the replica keeps them as history: its reads of current rows skip the row. A
/// replica without it is sent no current version for such a row, and takes
/// the newest version it lists for the current one.
pub const FEATURE_HIDDEN_CURRENT: WireFeatures = 1 << 22;

/// The client reads [`WireFrame::Accepted`] and [`WireFrame::Progress`]
/// before the server's `Hello`: a client advertises this in its `Hello`, and
/// a server then answers with `Accepted` before it does any store-dependent
/// work, so the client can tell a core that is busy from one it cannot
/// reach. Decided by what the client offered, not by negotiation; a server
/// never advertises it. A client without it (any older one) gets no early
/// frame, and a server that predates it never sends one.
pub const FEATURE_EARLY_ACCEPT: WireFeatures = 1 << 20;

/// Exact snapshot positions v1. Authorities close before answering pinned
/// sync reads and understand thin CloseSnapshot (postcard tag 19).
/// Opt in explicitly. Ordinary reads retain their existing clamping rules.
pub const FEATURE_EXACT_SNAPSHOTS: WireFeatures = 1 << 23;

/// The peer reads a null of a column a migration made required as the
/// default its schema version has for it (SPEC 10.11, and
/// `catalogue-null-default-v1` in the catalogue). A server with such a
/// default refuses peers without this feature.
pub const FEATURE_NULL_DEFAULTS: WireFeatures = 1 << 24;

/// Existing peers stop on UnsupportedFeature/Never. Updated apps also
/// recognize the prefix to distinguish an update from other protocol errors.
pub const NULL_DEFAULTS_REQUIRED: &str =
    "update_required: update the app to sync with an m.require migration";

/// The replica says which of its commits its relay may send (sync messages
/// tag 28 and 29, E2EE protocol §5.4): a relay that holds no encryption keys
/// asks it about every sealed commit, and sends those of a replica without
/// this at once.
pub const FEATURE_HOLDS_UPLOADS: WireFeatures = 1 << 27;

/// The peer acknowledges stored large-value pushes: a server sends
/// `ChunksStored` (sync message tag 30) to a client that negotiated this,
/// once the nodes of its `PushChunks` are stored, and the client counts
/// its upload's progress by them. Without it, a client counts what it
/// handed to its transport. Acknowledgements are end to end: a relay
/// acknowledges a session's push once its own upstream stored the nodes
/// (or, an upstream without this feature, was handed them), so a client
/// behind a local relay (a browser's worker, React Native's) sees its
/// upload reach the server.
pub const FEATURE_CHUNK_ACKS: WireFeatures = 1 << 28;

/// The peer resumes interrupted large-value pushes: a client sends
/// `HeldChunks` (sync message tag 31) before pushing again the nodes of a
/// commit whose push started on an earlier link, and the server answers
/// `Held` (tag 32), naming those it holds under that session's own
/// unexpired receipts. A session that negotiated this also gets the
/// staging policy's longer resumable receipt age, within its author's
/// quota. Without it, a client pushes every node again.
pub const FEATURE_CHUNK_RESUME: WireFeatures = 1 << 29;

/// Bitset of optional protocol features advertised by one peer.
pub type WireFeatures = u64;

/// One transport frame exchanged between Jazz runtimes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireFrame {
    /// Capability and version negotiation frame.
    Hello(WireHello),
    /// Structured protocol/session error.
    Error(WireError),
    /// One ordered channel extent. Postcard-v1 enum tag 2 within wire v6.
    Channel(WireChannelEnvelope),
    /// Receiver-consumption byte grant. Postcard-v1 enum tag 3 within wire v6.
    ChannelCredit(WireChannelCredit),
    /// A thin client's request. Postcard-v1 enum tag 4 within wire v6; only
    /// after both peers negotiated [`FEATURE_THIN_RESULTS`].
    ThinRequest(crate::thin::ThinRequest),
    /// The server's answer to a thin request. Postcard-v1 enum tag 5 within
    /// wire v6; only after both peers negotiated [`FEATURE_THIN_RESULTS`].
    ThinResponse(crate::thin::ThinResponse),
    /// A piece of a thin request or response too large for one frame.
    /// Postcard-v1 enum tag 6 within wire v6; only after both peers
    /// negotiated [`FEATURE_THIN_RESULTS`].
    ThinPart(crate::thin::ThinPart),
    /// Proof of life on an otherwise quiet link, server to client. Carries
    /// nothing and needs no answer. Postcard-v1 enum tag 7 within wire v6;
    /// only after both peers negotiated [`FEATURE_HEARTBEAT`].
    Heartbeat,
    /// "I have this connection": a server's first frame to a client whose
    /// `Hello` offered [`FEATURE_EARLY_ACCEPT`], sent before it touches
    /// anything that waits on its store (encoding `wire-early-accept-v1`).
    /// Carries nothing. Postcard-v1 enum tag 8 within wire v6; sent before
    /// the server's own `Hello`, and only to a client that offered the
    /// feature.
    Accepted,
    /// What a server is waiting on while it opens the session, after
    /// [`WireFrame::Accepted`] and before its own `Hello`
    /// (encoding `wire-early-accept-v1`). Postcard-v1 enum tag 9 within wire
    /// v6; only to a client that offered [`FEATURE_EARLY_ACCEPT`].
    Progress(WireProgress),
}

/// What a server is doing while it has accepted a connection and not yet
/// answered its `Hello` (encoding `wire-early-accept-v1`, pinned by
/// `crates/jazz/layers/protocol/fixtures/wire_early_accept_v1.json`).
/// Postcard-v1: the stage's enum tag as a varint, then `waited_ms` as a
/// varint. Append-only. The TypeScript carrier (the only client that offers
/// the feature) reads only `waited_ms` and treats any stage as busy; this
/// type's derived decoding refuses a stage tag it doesn't know, so a Rust
/// client that offers the feature must add a fallback first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireProgress {
    /// What the server is waiting on.
    pub stage: WireProgressStage,
    /// How long the server has held this connection since accepting it.
    pub waited_ms: u64,
}

/// What a server waits on while it opens a session. Postcard-v1 enum tags.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireProgressStage {
    /// Checking the credential and opening the session (tag 0).
    OpeningSession,
    /// The same, and the server's store has been slow to answer: the core
    /// is alive and busy with storage IO, not unreachable (tag 1).
    CoreBusy,
}

/// Why a server refused a client's credential, or asked it to authenticate
/// again. Encoding `wire-error-reason-v1`: postcard-v1 enum tags, pinned by
/// `crates/jazz/layers/protocol/fixtures/wire_reasoned_error_v1.json`. Append-only.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireErrorReason {
    /// The credential expired (tag 0).
    Expired,
    /// No credential was presented (tag 1).
    Missing,
    /// The credential is not valid for this app (tag 2).
    Invalid,
    /// The app turned this auth mode off (tag 3).
    Disabled,
    /// The identity was revoked or reassigned (tag 4).
    Revoked,
    /// A planned re-authentication: the session reached the expiry the
    /// app's auth gave it; connect again (tag 5).
    Reauthenticate,
    /// The app accepts only post-quantum (composite) sign-in for this
    /// device account; an Ed25519-only client must update (tag 6).
    PostQuantumRequired,
}

impl WireErrorReason {
    /// The reason with this postcard-v1 tag, if this build knows it.
    fn from_tag(tag: u32) -> Option<Self> {
        Some(match tag {
            0 => Self::Expired,
            1 => Self::Missing,
            2 => Self::Invalid,
            3 => Self::Disabled,
            4 => Self::Revoked,
            5 => Self::Reauthenticate,
            6 => Self::PostQuantumRequired,
            _ => return None,
        })
    }
}

/// The body of a [`WireFrame::Error`] that names its reason (encoding
/// `wire-error-reason-v1`): the `Error` body (code, retry, message) followed
/// by the [`WireErrorReason`] tag, under the same frame tag (1). The message
/// is length-prefixed, so the reason is unambiguous. Sent only to a client
/// whose `Hello` offered [`FEATURE_TYPED_ERROR_REASON`]: no new frame tag,
/// since a server's frames after its hello are told apart from sync messages
/// by their first byte, and every other tag is a sync message's.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireReasonedError {
    /// As [`WireError::code`].
    code: WireErrorCode,
    /// As [`WireError::retry`].
    retry: WireRetry,
    /// As [`WireError::message`].
    message: String,
    /// Why.
    reason: WireErrorReason,
}

/// Which independently bounded transport resource this grant releases.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireCreditKind {
    /// Bytes removed from a physical frame queue.
    Frames,
    /// Decoded byte-message buffers whose last owner released them.
    Messages {
        /// Number of released buffer reservations.
        count: u32,
        /// Whether these buffers used the bulk byte window.
        bulk: bool,
    },
}

/// Uncompressed connection-scoped receiver buffer credit; never authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireChannelCredit {
    /// Admitted protocol version.
    protocol_version: u16,
    /// Admitted capability bits.
    features: WireFeatures,
    /// Immutable admitted session metadata.
    session: Option<WireSession>,
    /// Credit class (Writes also represents the shared large-value bulk pool).
    class: channels::ChannelClass,
    /// Contiguous grant sequence in this connection direction.
    sequence: u64,
    /// Exact returned physical-byte charges, including the tiny-frame floor.
    consumed_bytes: u64,
    /// Physical queue capacity or retained decoded byte-message capacity.
    kind: WireCreditKind,
}

/// Authenticated metadata around one independently compressed channel extent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireChannelEnvelope {
    /// Admitted wire protocol version.
    protocol_version: u16,
    /// Admitted features with exactly the active directional codec bit.
    features: WireFeatures,
    /// Immutable admitted session metadata.
    session: Option<WireSession>,
    /// Explicit postcard-v1 channel metadata and bounded payload.
    extent: channels::ChannelFrame,
}

/// Link role advertised during handshake.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WirePeerRole {
    /// End-user or local application runtime.
    Client,
    /// Durable server or authority runtime.
    Core,
    /// Local relay/cache runtime without independent fate authority.
    Relay,
}

/// Handshake payload used to negotiate a common wire version and feature set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireHello {
    /// Lowest protocol version this peer can speak.
    min_protocol_version: u16,
    /// Highest protocol version this peer can speak.
    max_protocol_version: u16,
    /// Optional features supported by this peer.
    pub features: WireFeatures,
    /// Runtime/link role for topology and admission decisions.
    pub role: WirePeerRole,
    /// Authority endpoint bound by the authenticated handshake when the
    /// authorization-scope view feature is offered.  Semantic sync frames
    /// never self-assert this identity.
    #[serde(default)]
    pub authority: Option<WireAuthorityEndpoint>,
}

/// Fresh, authenticated authority endpoint identity for one negotiated link.
///
/// The session/admission layer allocates this nonce before constructing the
/// eventual sync connection; receipts use it to reject reconnect replay.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireAuthorityEndpoint {
    /// Stable authority node identity authenticated by the transport.
    pub node: NodeUuid,
    /// Fresh non-resumable epoch for this accepted connection.
    pub epoch: u64,
}

impl WireAuthorityEndpoint {
    /// Allocate a nonzero random incarnation, independent of process lifetime.
    /// Epochs identify connections; their numeric order has no meaning. A
    /// process-local counter would reuse durable receipt identities on restart.
    pub fn fresh(node: NodeUuid) -> Self {
        Self::fresh_with_entropy(node, rand::random::<u64>)
    }

    fn fresh_with_entropy(node: NodeUuid, mut entropy: impl FnMut() -> u64) -> Self {
        loop {
            let epoch = entropy();
            if epoch != 0 {
                return Self { node, epoch };
            }
        }
    }
}

impl WireHello {
    /// Construct a hello frame for the current implementation.
    pub fn current(role: WirePeerRole, features: WireFeatures) -> Self {
        Self {
            min_protocol_version: WIRE_PROTOCOL_VERSION,
            max_protocol_version: WIRE_PROTOCOL_VERSION,
            features,
            role,
            authority: None,
        }
    }

    /// Attach the endpoint allocated by authenticated session admission.
    pub fn with_authority(mut self, node: NodeUuid, epoch: u64) -> Self {
        self.authority = Some(WireAuthorityEndpoint { node, epoch });
        self
    }
}

/// Agreed version and optional features for one peer link.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WireNegotiated {
    /// Highest mutually supported protocol version.
    pub protocol_version: u16,
    /// Intersection of both peers' optional features.
    pub features: WireFeatures,
}

/// Session metadata carried by message frames after handshake/admission.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireSession {
    /// Binding/server assigned resumable session id.
    session_id: String,
    /// Monotone session incarnation. Reconnects that abandon prior ordering use a new epoch.
    epoch: u64,
    /// Authenticated user identity for client links, once admission succeeds.
    identity: Option<AuthorSubject>,
}

impl std::fmt::Debug for WireSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let fingerprint = jazz_types::sha256::hash(self.session_id.as_bytes()).to_hex();
        let identity_fingerprint = self.identity.map(|identity| {
            jazz_types::sha256::hash(identity.canonical().as_bytes()).to_hex()[..12].to_owned()
        });
        f.debug_struct("WireSession")
            .field("session_id_len", &self.session_id.len())
            .field("session_id_fingerprint", &&fingerprint[..12])
            .field("epoch", &self.epoch)
            .field("identity_fingerprint", &identity_fingerprint)
            .finish()
    }
}

/// Structured wire error code.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireErrorCode {
    /// Peers do not share a supported protocol version.
    UnsupportedProtocolVersion,
    /// A required feature was not negotiated.
    UnsupportedFeature,
    /// The frame could not be decoded or violates the envelope contract.
    MalformedFrame,
    /// Authentication or authorization failed.
    AuthFailed,
    /// Receiver is currently overloaded.
    Backpressure,
    /// Internal implementation error.
    Internal,
    /// The runtime has not completed bootstrap yet; reconnect later.
    NotReady,
}

/// Retry guidance for bindings and transports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireRetry {
    /// Retrying the same operation cannot succeed.
    Never,
    /// Retry after refreshing credentials or re-running admission.
    AfterAuth,
    /// Retry after reconnecting/resuming the session.
    AfterResume,
    /// Retry later with transport backoff.
    Later,
}

/// Structured protocol/session error frame.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireError {
    /// Machine-readable error code.
    pub code: WireErrorCode,
    /// Binding-facing retry guidance.
    pub retry: WireRetry,
    /// Human-readable diagnostic. Not part of semantic compatibility.
    pub message: String,
    /// Why, when the server said so ([`WireReasonedError`]). Not part of the
    /// plain `Error` body: [`encode_frame`] leaves it out, as every peer
    /// decodes it; [`encode_error_frame_for_client`] adds it for a client
    /// that reads it.
    #[serde(skip)]
    pub reason: Option<WireErrorReason>,
}

impl WireError {
    /// Construct a wire error.
    pub fn new(code: WireErrorCode, retry: WireRetry, message: impl Into<String>) -> Self {
        Self {
            code,
            retry,
            message: message.into(),
            reason: None,
        }
    }

    /// This error, naming why.
    pub fn with_reason(mut self, reason: WireErrorReason) -> Self {
        self.reason = Some(reason);
        self
    }

    /// Whether this error ends a link without ending the client: the peer is
    /// overloaded or still bootstrapping and asks to be reconnected with
    /// backoff. `Later` alone is not enough, since an authentication or
    /// malformed-frame error can carry it and retrying those cannot succeed.
    pub fn asks_reconnect_later(&self) -> bool {
        self.retry == WireRetry::Later
            && matches!(
                self.code,
                WireErrorCode::Backpressure | WireErrorCode::NotReady
            )
    }
}

/// Serialize a wire frame with the canonical Jazz frame codec.
pub fn encode_frame(frame: &WireFrame) -> Result<Vec<u8>, postcard::Error> {
    to_allocvec(frame)
}

/// Whether encoded frame bytes are a [`WireFrame::Error`], judged by its
/// pinned postcard-v1 enum tag (1) alone. Lets a receiver tell a server's
/// refusal it cannot decode (a code it does not know) from other bytes.
pub fn is_wire_error_frame(bytes: &[u8]) -> bool {
    bytes.first() == Some(&1)
}

/// Decode a thin frame joined from [`crate::thin::ThinPart`]s, which may be
/// over a wire frame but not over [`crate::thin::MAX_THIN_MESSAGE_BYTES`].
pub fn decode_postcard_frame(bytes: &[u8]) -> Result<WireFrame, postcard::Error> {
    if bytes.len() > crate::thin::MAX_THIN_MESSAGE_BYTES {
        return Err(postcard::Error::DeserializeUnexpectedEnd);
    }
    decode_postcard_exact(bytes)
}

/// Decode a wire frame serialized by [`encode_frame`].
pub fn decode_frame(bytes: &[u8]) -> Result<WireFrame, postcard::Error> {
    if validate_wire_frame_len(bytes.len()).is_err() {
        return Err(postcard::Error::DeserializeUnexpectedEnd);
    }
    decode_postcard_exact(bytes)
}

/// Decode a frame as a client that offered [`FEATURE_TYPED_ERROR_REASON`]
/// does: an `Error` frame may end with its reason (`wire-error-reason-v1`).
/// Every other receiver uses [`decode_frame`], which refuses those bytes.
pub fn decode_frame_with_error_reason(bytes: &[u8]) -> Result<WireFrame, postcard::Error> {
    decode_frame(bytes).or_else(|error| {
        // The reason as a raw tag: one this build does not know (a newer
        // server) leaves the error unnamed, and the message decides.
        let (tag, code, retry, message, reason) =
            decode_postcard_exact::<(u32, WireErrorCode, WireRetry, String, u32)>(bytes)
                .map_err(|_| error.clone())?;
        if tag != ERROR_FRAME_TAG {
            return Err(error);
        }
        Ok(WireFrame::Error(WireError {
            code,
            retry,
            message,
            reason: WireErrorReason::from_tag(reason),
        }))
    })
}

/// `WireFrame::Error`'s postcard-v1 enum tag in this wire version.
const ERROR_FRAME_TAG: u32 = 1;

/// Encode `error` for a client whose `Hello` offered `client_features`: with
/// its reason ([`WireReasonedError`]) when the client reads one, otherwise as
/// the [`WireFrame::Error`] every client reads.
pub fn encode_error_frame_for_client(
    error: &WireError,
    client_features: WireFeatures,
) -> Result<Vec<u8>, postcard::Error> {
    match error.reason {
        Some(reason) if client_features & FEATURE_TYPED_ERROR_REASON != 0 => to_allocvec(&(
            ERROR_FRAME_TAG,
            WireReasonedError {
                code: error.code,
                retry: error.retry,
                message: error.message.clone(),
                reason,
            },
        )),
        _ => encode_frame(&WireFrame::Error(error.clone())),
    }
}

pub use crate::postcard_exact::decode_postcard_exact;
pub use crate::postcard_exact::encodes_exactly;

/// Decode one canonical WebSocket carrier of raw wire frames without first
/// allocating an attacker-declared outer `Vec`.
///
/// A batch is postcard's `Vec<Vec<u8>>` spelling: a canonical outer count,
/// followed by a canonical byte length and payload for each frame. The count
/// and every frame length are admitted before their corresponding allocation;
/// the carrier also has to consume its complete input. This is the shared
/// boundary for every WebSocket adapter, so no adapter can accidentally use
/// postcard's general-purpose `Vec` decoder before enforcing the protocol
/// cardinality limit.
pub fn decode_websocket_frame_batch(bytes: &[u8]) -> Result<Vec<Vec<u8>>, postcard::Error> {
    if validate_wire_frame_len(bytes.len()).is_err() {
        return Err(postcard::Error::DeserializeUnexpectedEnd);
    }

    let mut remaining = bytes;
    let count = take_canonical_postcard_usize(&mut remaining)?;
    if count == 0 || count > MAX_WIRE_BATCH_FRAMES {
        return Err(postcard::Error::DeserializeBadEncoding);
    }

    let mut frames = Vec::with_capacity(count);
    for _ in 0..count {
        let frame_len = take_canonical_postcard_usize(&mut remaining)?;
        if validate_wire_frame_len(frame_len).is_err() {
            return Err(postcard::Error::DeserializeUnexpectedEnd);
        }
        if frame_len > remaining.len() {
            return Err(postcard::Error::DeserializeUnexpectedEnd);
        }
        let (frame, tail) = remaining.split_at(frame_len);
        frames.push(frame.to_vec());
        remaining = tail;
    }

    if remaining.is_empty() {
        Ok(frames)
    } else {
        Err(postcard::Error::DeserializeBadEncoding)
    }
}

/// Encode one canonical, complete WebSocket carrier of raw wire frames.
///
/// The physical carrier ceiling includes postcard's outer count and each
/// frame-length prefix, so a raw frame at the frame ceiling can still be too
/// large to carry by itself.
pub fn encode_websocket_frame_batch(frames: &[Vec<u8>]) -> Result<Vec<u8>, postcard::Error> {
    if frames.is_empty()
        || frames.len() > MAX_WIRE_BATCH_FRAMES
        || frames
            .iter()
            .any(|frame| validate_wire_frame_len(frame.len()).is_err())
    {
        return Err(postcard::Error::SerializeBufferFull);
    }

    let encoded = to_allocvec(frames)?;
    if validate_wire_frame_len(encoded.len()).is_err() {
        return Err(postcard::Error::SerializeBufferFull);
    }
    Ok(encoded)
}

fn take_canonical_postcard_usize(bytes: &mut &[u8]) -> Result<usize, postcard::Error> {
    let source = *bytes;
    let (value, remaining) = take_from_bytes::<usize>(source)?;
    let consumed = source.len() - remaining.len();
    if !encodes_exactly(&value, &source[..consumed]) {
        return Err(postcard::Error::DeserializeBadEncoding);
    }
    *bytes = remaining;
    Ok(value)
}

/// Optional transport compression features enabled for this process.
fn runtime_transport_compression_features() -> WireFeatures {
    let Ok(value) = std::env::var("JAZZ_TRANSPORT_COMPRESSION") else {
        return default_transport_compression_features();
    };
    match value.to_ascii_lowercase().as_str() {
        "0" | "false" | "off" | "none" | "disabled" => FEATURE_NONE,
        "lz4" => cfg_lz4_feature(),
        "zstd" | "zstd-3" => cfg_zstd_feature(),
        "1" | "true" | "on" | "auto" => cfg_lz4_feature() | cfg_zstd_feature(),
        _ => FEATURE_NONE,
    }
}

fn default_transport_compression_features() -> WireFeatures {
    #[cfg(any(
        all(not(target_arch = "wasm32"), feature = "transport-compression-zstd"),
        all(
            target_arch = "wasm32",
            any(
                feature = "transport-compression-zstd",
                feature = "transport-compression-ruzstd"
            )
        )
    ))]
    {
        FEATURE_PAYLOAD_ZSTD
    }
    #[cfg(not(any(
        all(not(target_arch = "wasm32"), feature = "transport-compression-zstd"),
        all(
            target_arch = "wasm32",
            any(
                feature = "transport-compression-zstd",
                feature = "transport-compression-ruzstd"
            )
        )
    )))]
    {
        FEATURE_NONE
    }
}

/// Base sync frame features plus any runtime-enabled transport compression.
pub fn current_wire_features() -> WireFeatures {
    FEATURE_AUTHORIZATION_SCOPE_VIEWS
        | FEATURE_SCOPE_ISOLATED_CLIENT_RELAY
        | FEATURE_SERIALIZABLE_BRANCH_READS
        | FEATURE_TEXT_AFFIX_PREDICATES
        | FEATURE_REPLACE_HOLDS
        | FEATURE_ENCRYPTION_STAGE
        | FEATURE_ROWS_V1
        | FEATURE_HIDDEN_CURRENT
        | FEATURE_ENCRYPTED_TEXT_MERGE
        | FEATURE_HOLDS_UPLOADS
        | FEATURE_NULL_DEFAULTS
        | FEATURE_CHUNK_ACKS
        | FEATURE_CHUNK_RESUME
        | runtime_transport_compression_features()
}

fn cfg_lz4_feature() -> WireFeatures {
    #[cfg(feature = "transport-compression-lz4")]
    {
        FEATURE_PAYLOAD_LZ4
    }
    #[cfg(not(feature = "transport-compression-lz4"))]
    {
        FEATURE_NONE
    }
}

fn cfg_zstd_feature() -> WireFeatures {
    #[cfg(feature = "transport-compression-zstd")]
    {
        FEATURE_PAYLOAD_ZSTD
    }
    #[cfg(not(feature = "transport-compression-zstd"))]
    {
        FEATURE_NONE
    }
}

/// Binding-supplied byte transport for one wire-framed peer link.
///
/// Implementations own the actual socket, worker port, or host channel. The
/// core only sees already-buffered postcard frame bytes and never blocks inside
/// this trait.
pub trait WireTransport {
    /// Hand an encoded [`WireFrame`] to the binding's wire.
    fn send_frame(&mut self, frame: Vec<u8>) -> Result<(), TransportError>;
    /// Pull the next encoded [`WireFrame`] staged by the binding, if any.
    fn try_recv_frame(&mut self) -> Option<Vec<u8>>;
    /// The optional features this link negotiated in its `Hello`, once the
    /// binding knows them. None by default.
    fn features(&self) -> WireFeatures {
        FEATURE_NONE
    }
    /// Whether [`Self::features`] reports what the link negotiated, rather
    /// than none for want of knowing: what a link lacks is read as absent
    /// (an upstream that predates a feature) only once this is true. False
    /// by default, so a binding that never reports its features fails
    /// closed.
    fn features_known(&self) -> bool {
        false
    }
    /// Whether the carrier has stopped for good (its socket pump ended),
    /// though whoever owns the link may not have observed that yet. A send
    /// failing on a closed carrier is a lost link, not a broken message.
    /// False by default: a binding whose sends never fail need not say.
    fn is_closed(&self) -> bool {
        false
    }
}

impl WireTransport for Box<dyn WireTransport + Send> {
    fn send_frame(&mut self, frame: Vec<u8>) -> Result<(), TransportError> {
        (**self).send_frame(frame)
    }

    fn try_recv_frame(&mut self) -> Option<Vec<u8>> {
        (**self).try_recv_frame()
    }

    fn features(&self) -> WireFeatures {
        (**self).features()
    }

    fn features_known(&self) -> bool {
        (**self).features_known()
    }

    fn is_closed(&self) -> bool {
        (**self).is_closed()
    }
}

/// Fallible local transport result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransportError {
    /// Bounded local queue cannot accept more data right now.
    Backpressure,
    /// The local transport failed before accepting the message.
    Failed(String),
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Backpressure => f.write_str("backpressure"),
            Self::Failed(why) => f.write_str(why),
        }
    }
}

/// The wire version 2.0.0-alpha.58 and alpha.59 spoke. Its `WireFrame` put
/// `Message` at enum tag 1 and `Error` at tag 2; the `WireError` body (code,
/// retry, message) and its baseline codes are unchanged since.
const ALPHA_59_WIRE_PROTOCOL_VERSION: u16 = 3;

/// `WireFrame::Error`'s enum tag in `ALPHA_59_WIRE_PROTOCOL_VERSION`.
const ALPHA_59_ERROR_FRAME_TAG: u32 = 2;

/// Encode `error` as a `WireFrame::Error` a peer whose `Hello` advertised
/// `peer_max_version` as its highest wire version decodes: in the
/// `ALPHA_59_WIRE_PROTOCOL_VERSION` layout for a released alpha.59 peer, in
/// this version's otherwise. Only a version refusal needs this; nothing else
/// is ever sent to a peer on another version.
pub fn encode_error_frame_for_peer(
    error: &WireError,
    peer_max_version: u16,
) -> Result<Vec<u8>, postcard::Error> {
    if peer_max_version == ALPHA_59_WIRE_PROTOCOL_VERSION {
        return to_allocvec(&(ALPHA_59_ERROR_FRAME_TAG, error));
    }
    encode_frame(&WireFrame::Error(error.clone()))
}

fn check_wire_protocol_range(min: u16, max: u16) -> Result<(), WireError> {
    if min == WIRE_PROTOCOL_VERSION && max == WIRE_PROTOCOL_VERSION {
        return Ok(());
    }
    Err(WireError::new(
        WireErrorCode::UnsupportedProtocolVersion,
        WireRetry::Never,
        format!(
            "unsupported wire protocol advertisement: remote {min}..={max}, expected {}..={}",
            WIRE_PROTOCOL_VERSION, WIRE_PROTOCOL_VERSION
        ),
    ))
}

/// The cross-version prefix of a `Hello` frame: the `WireFrame::Hello` tag and
/// the advertised `min_protocol_version..=max_protocol_version` range.
///
/// This prefix is the only part every wire version shares; the `WireError`
/// body and its baseline codes are shared too, but `WireFrame::Error`'s tag is
/// not (see [`encode_error_frame_for_peer`]). Everything after the
/// range is scoped to the advertised version, so a receiver reads the range
/// before it decodes the rest (SPEC 8 §8.1.1, "Forward compatibility of tagged
/// unions"). Returns `None` when the bytes do not start with that prefix.
pub fn wire_hello_version_range(bytes: &[u8]) -> Option<(u16, u16)> {
    let (tag, rest) = take_from_bytes::<u32>(bytes).ok()?;
    if tag != 0 {
        return None;
    }
    let ((min, max), _) = take_from_bytes::<(u16, u16)>(rest).ok()?;
    Some((min, max))
}

/// Decode a peer's handshake frame, reporting a foreign wire version as
/// `UnsupportedProtocolVersion` before decoding the version-scoped body.
///
/// A peer on another wire version may lay out the rest of its `Hello`
/// differently. Decoding that body with this version's layout would turn a
/// version mismatch into `MalformedFrame` and hide the actionable error from
/// both sides.
pub fn decode_hello_frame(bytes: &[u8]) -> Result<WireHello, WireError> {
    if let Some((min, max)) = wire_hello_version_range(bytes) {
        check_wire_protocol_range(min, max)?;
    }
    match decode_frame(bytes) {
        Ok(WireFrame::Hello(hello)) => Ok(hello),
        Ok(_) => Err(WireError::new(
            WireErrorCode::MalformedFrame,
            WireRetry::Never,
            "expected the first wire frame to be WireFrame::Hello",
        )),
        Err(error) => Err(WireError::new(
            WireErrorCode::MalformedFrame,
            WireRetry::Never,
            format!("malformed WireFrame::Hello: {error}"),
        )),
    }
}

/// Negotiate the sole wire version and optional feature intersection.
pub fn negotiate_wire(
    remote: &WireHello,
    local_features: WireFeatures,
) -> Result<WireNegotiated, WireError> {
    check_wire_protocol_range(remote.min_protocol_version, remote.max_protocol_version)?;
    let features = remote.features & local_features;
    Ok(WireNegotiated {
        protocol_version: WIRE_PROTOCOL_VERSION,
        features,
    })
}

#[cfg(test)]
mod tests {
    // The entropy boundary needs a controlled internal test: a real process
    // restart cannot deterministically assert random allocation or zero retry.
    #[test]
    fn authority_incarnations_use_fresh_entropy_across_allocator_restarts() {
        let node = super::NodeUuid::from_bytes([91; 16]);
        let mut first_process = [0, 900].into_iter();
        let old = super::WireAuthorityEndpoint::fresh_with_entropy(node, || {
            first_process.next().expect("retry zero")
        });
        let mut restarted_process = [0, 7].into_iter();
        let fresh = super::WireAuthorityEndpoint::fresh_with_entropy(node, || {
            restarted_process.next().expect("retry zero after restart")
        });
        assert_eq!(old.epoch, 900);
        assert_eq!(fresh.epoch, 7);
        assert_eq!(old.node, fresh.node);
        assert_ne!(old, fresh);
    }

    use std::collections::BTreeMap;

    use serde_json::json;

    use super::*;
    use crate::protocol_limits::MAX_WIRE_FRAME_BYTES;

    /// A serializable transaction's aggregate read travels with the result it
    /// observed (garden-co/jazz#3768). The wire form of `PredicateRead` ends
    /// with `aggregate_result` as a postcard option of length-prefixed bytes:
    /// `00` when absent, `01 <len> <jazz.aggregate-read-result.v1 bytes>` when
    /// present. The layout is pinned here because a serializer's default is
    /// not a contract; the result bytes themselves are opaque at this layer.
    #[test]
    fn predicate_read_aggregate_result_wire_bytes_are_pinned() {
        use crate::query::{BindingId, Query, ShapeId};
        use jazz_model::tx::{AggregateReadResult, PredicateRead};
        let read = |aggregate_result| PredicateRead {
            table: "t".to_owned(),
            shape_id: ShapeId(uuid::Uuid::from_bytes([0x44; 16])),
            shape: Query::from("t"),
            binding_id: BindingId(uuid::Uuid::from_bytes([0x55; 16])),
            binding_values: BTreeMap::new(),
            aggregate_result,
        };
        let hex =
            |bytes: &[u8]| -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() };
        let without = postcard::to_allocvec(&read(None)).unwrap();
        let result = AggregateReadResult(vec![0x01, 0xab, 0xcd]);
        let with = postcard::to_allocvec(&read(Some(result.clone()))).unwrap();
        assert_eq!(hex(&without), PREDICATE_READ_WITHOUT_RESULT_HEX);
        assert_eq!(hex(&with), PREDICATE_READ_WITH_RESULT_HEX);
        assert_eq!(&without[..without.len() - 1], &with[..without.len() - 1]);
        assert_eq!(&with[without.len() - 1..], [0x01, 0x03, 0x01, 0xab, 0xcd]);
        assert_eq!(
            decode_postcard_exact::<PredicateRead>(&with).unwrap(),
            read(Some(result))
        );
        // A present result cannot be cut short or padded.
        assert!(decode_postcard_exact::<PredicateRead>(&with[..with.len() - 1]).is_err());
        let mut padded = with.clone();
        padded.push(0);
        assert!(decode_postcard_exact::<PredicateRead>(&padded).is_err());
    }

    const PREDICATE_READ_WITHOUT_RESULT_HEX: &str = "01741044444444444444444444444444444444017400000000000000000000000000000010555555555555555555555555555555550000";
    const PREDICATE_READ_WITH_RESULT_HEX: &str = "017410444444444444444444444444444444440174000000000000000000000000000000105555555555555555555555555555555500010301abcd";

    /// Wire layout is tested internally because enum tags are not a query API.
    #[test]
    fn wire_v5_peer_role_tags() {
        for (role, tag, name) in [
            (WirePeerRole::Client, 0, "client"),
            (WirePeerRole::Core, 1, "core"),
            (WirePeerRole::Relay, 2, "relay"),
        ] {
            assert_eq!(postcard::to_allocvec(&role).unwrap(), vec![tag]);
            assert_eq!(postcard::from_bytes::<WirePeerRole>(&[tag]).unwrap(), role);
            assert_eq!(serde_json::to_value(role).unwrap(), name);
        }
        assert!(postcard::from_bytes::<WirePeerRole>(&[3]).is_err());
        assert!(serde_json::from_str::<WirePeerRole>(r#""unknown""#).is_err());
    }

    #[test]
    fn hello_json_shape_is_stable() {
        let frame = WireFrame::Hello(WireHello::current(WirePeerRole::Client, 0));

        assert_eq!(
            serde_json::to_value(frame).unwrap(),
            json!({
                "Hello": {
                    "min_protocol_version": WIRE_PROTOCOL_VERSION,
                    "max_protocol_version": WIRE_PROTOCOL_VERSION,
                    "features": 0,
                    "role": "client",
                    "authority": null
                }
            })
        );
    }

    #[test]
    fn wire_session_debug_stays_bounded() {
        let session = WireSession {
            session_id: "credential-bearing-session-id".repeat(10_000),
            epoch: 3,
            identity: Some(AuthorSubject::for_test_bytes([0x42; 16])),
        };
        let distinct_session = WireSession {
            session_id: "credential-bearing-session-ix".repeat(10_000),
            ..session.clone()
        };
        let session_debug = format!("{session:?}");
        assert!(session_debug.contains("session_id_len: 290000"));
        assert!(session_debug.len() < 256);
        assert!(!session_debug.contains("credential-bearing-session-id"));
        assert_ne!(session_debug, format!("{distinct_session:?}"));
    }

    #[test]
    fn frame_round_trips_through_postcard_codec() {
        let frame = WireFrame::Error(WireError::new(
            WireErrorCode::Backpressure,
            WireRetry::Later,
            "receiver overloaded",
        ));

        let encoded = encode_frame(&frame).unwrap();
        let decoded = decode_frame(&encoded).unwrap();

        assert_eq!(decoded, frame);
    }

    #[test]
    fn canonical_wire_decoders_reject_suffixes_and_overlong_varints() {
        let frame = WireFrame::Error(WireError::new(
            WireErrorCode::Backpressure,
            WireRetry::Later,
            "receiver overloaded",
        ));
        let mut frame_bytes = encode_frame(&frame).expect("frame encodes");
        frame_bytes.push(0);
        assert!(
            postcard::from_bytes::<WireFrame>(&frame_bytes).is_ok(),
            "planted sensitivity: postcard accepts a valid prefix and ignores its suffix"
        );
        assert_eq!(
            decode_frame(&frame_bytes),
            Err(postcard::Error::DeserializeBadEncoding),
            "a physical frame is exactly one postcard value"
        );

        let canonical_frame = encode_frame(&frame).expect("frame encodes");
        assert_eq!(canonical_frame[0], 1, "WireFrame::Error is tag 1");
        let nonminimal_frame = [vec![0x81, 0], canonical_frame[1..].to_vec()].concat();
        assert!(
            postcard::from_bytes::<WireFrame>(&nonminimal_frame).is_ok(),
            "planted sensitivity: postcard accepts the overlong 02 -> 82 00 tag"
        );
        assert_eq!(
            decode_frame(&nonminimal_frame),
            Err(postcard::Error::DeserializeBadEncoding),
            "the frozen frame codec admits only canonical varints"
        );
    }

    #[test]
    fn websocket_batch_decoder_bounds_and_canonicalizes_before_outer_allocation() {
        // This stays internal because it verifies the untrusted WebSocket
        // carrier before an adapter has accepted any frame bytes.
        let valid = [0x01, 0x01, 0x42];
        assert_eq!(
            decode_websocket_frame_batch(&valid).expect("canonical batch decodes"),
            vec![vec![0x42]],
        );

        assert!(
            decode_websocket_frame_batch(&[0]).is_err(),
            "empty batch rejects"
        );

        // The outer count is rejected while it is still only a postcard
        // varint; no attacker-declared Vec<Vec<u8>> has been allocated.
        let count_flood = postcard::to_allocvec(&vec![Vec::<u8>::new(); MAX_WIRE_BATCH_FRAMES + 1])
            .expect("encode count flood below physical byte cap");
        assert!(
            decode_websocket_frame_batch(&count_flood).is_err(),
            "count flood rejects before element decoding"
        );

        // `postcard` accepts these overlong lengths, but the frozen carrier
        // contract admits only the encoder's shortest spelling.
        assert!(
            decode_websocket_frame_batch(&[0x81, 0x00, 0x01, 0x42]).is_err(),
            "noncanonical outer count rejects"
        );
        assert!(
            decode_websocket_frame_batch(&[0x01, 0x81, 0x00, 0x42]).is_err(),
            "noncanonical frame length rejects"
        );
        assert!(
            decode_websocket_frame_batch(&[0x01, 0x80]).is_err(),
            "truncated frame length rejects"
        );
        assert!(
            decode_websocket_frame_batch(&[0x01, 0x02, 0x42]).is_err(),
            "truncated frame body rejects"
        );

        let mut oversized_frame = vec![0x01];
        oversized_frame.extend(
            postcard::to_allocvec(&(MAX_WIRE_FRAME_BYTES + 1))
                .expect("encode oversized frame length"),
        );
        assert!(
            decode_websocket_frame_batch(&oversized_frame).is_err(),
            "oversized frame rejects before frame allocation"
        );

        let mut suffixed = valid.to_vec();
        suffixed.push(0);
        assert!(
            decode_websocket_frame_batch(&suffixed).is_err(),
            "trailing carrier bytes reject"
        );
    }

    #[test]
    fn websocket_batch_encoder_accounts_for_postcard_carrier_prefixes() {
        // 2^21 - 4 remains a three-byte postcard length, so the outer count
        // plus length prefix exactly fill the 2 MiB physical carrier limit.
        let largest_singleton = vec![0x42; MAX_WIRE_FRAME_BYTES - 4];
        let encoded = encode_websocket_frame_batch(std::slice::from_ref(&largest_singleton))
            .expect("largest singleton carrier fits exactly");
        assert_eq!(encoded.len(), MAX_WIRE_FRAME_BYTES);
        assert_eq!(
            decode_websocket_frame_batch(&encoded).expect("decode exact carrier"),
            vec![largest_singleton],
        );

        assert!(
            encode_websocket_frame_batch(&[vec![0x42; MAX_WIRE_FRAME_BYTES]]).is_err(),
            "a raw frame at the raw-frame ceiling cannot carry its postcard prefixes"
        );
    }

    #[test]
    fn oversized_wire_frame_rejects_before_postcard_decode() {
        let oversized = vec![0_u8; MAX_WIRE_FRAME_BYTES + 1];

        assert!(decode_frame(&oversized).is_err());
    }

    #[cfg(all(not(target_arch = "wasm32"), feature = "transport-compression-zstd"))]
    #[test]
    fn native_default_transport_compression_advertises_zstd() {
        assert_eq!(
            default_transport_compression_features(),
            FEATURE_PAYLOAD_ZSTD
        );
    }

    /// Pin the v6 envelope and extent bytes a peer decodes as a delivery frame.
    #[test]
    fn channel_frame_matches_the_wire_fixture() {
        let frame = WireFrame::Channel(WireChannelEnvelope {
            protocol_version: WIRE_PROTOCOL_VERSION,
            features: FEATURE_NONE,
            session: None,
            extent: channels::ChannelFrame {
                channel: 2,
                generation: 1,
                sequence: 0,
                class: channels::ChannelClass::Delivery,
                first: true,
                last: true,
                message_len: 3,
                decoded_len: 3,
                payload: b"abc".to_vec(),
            },
        });
        let mut bytes = hex::decode("02060000020100020101030303616263").unwrap();
        assert_eq!(encode_frame(&frame).unwrap(), bytes);
        assert_eq!(decode_frame(&bytes).unwrap(), frame);
        bytes.push(0);
        assert!(decode_frame(&bytes).is_err());
    }

    /// Pin the exact v6 bytes of the credit grant a peer reads from the wire.
    #[test]
    fn channel_credit_frame_matches_the_wire_fixture() {
        let frame = WireFrame::ChannelCredit(WireChannelCredit {
            protocol_version: WIRE_PROTOCOL_VERSION,
            features: FEATURE_NONE,
            session: None,
            class: channels::ChannelClass::Requests,
            sequence: 0,
            consumed_bytes: 16_384,
            kind: WireCreditKind::Frames,
        });
        let bytes = hex::decode("03060000010080800100").unwrap();
        assert_eq!(encode_frame(&frame).unwrap(), bytes);
        assert_eq!(decode_frame(&bytes).unwrap(), frame);
    }

    /// Compare streaming canonical validation with a full decode and re-encode.
    #[test]
    fn canonical_postcard_check_matches_allocating_re_encode() {
        fn allocating_exact<T: serde::de::DeserializeOwned + Serialize>(bytes: &[u8]) -> bool {
            match postcard::take_from_bytes::<T>(bytes) {
                Ok((value, rest)) => {
                    rest.is_empty()
                        && postcard::to_allocvec(&value).is_ok_and(|encoded| encoded == bytes)
                }
                Err(_) => false,
            }
        }
        fn streaming_exact<T: serde::de::DeserializeOwned + Serialize>(bytes: &[u8]) -> bool {
            decode_postcard_exact::<T>(bytes).is_ok()
        }
        fn mutations_agree<T: serde::de::DeserializeOwned + Serialize>(canonical: &[u8]) {
            let check = |bytes: &[u8]| {
                assert_eq!(
                    allocating_exact::<T>(bytes),
                    streaming_exact::<T>(bytes),
                    "canonical check diverges on {bytes:02x?}"
                );
            };
            assert!(streaming_exact::<T>(canonical));
            for i in 0..=canonical.len() {
                check(&canonical[..i]);
                for byte in 0..=u8::MAX {
                    let mut inserted = canonical.to_vec();
                    inserted.insert(i, byte);
                    check(&inserted);
                    if i < canonical.len() {
                        let mut substituted = canonical.to_vec();
                        substituted[i] = byte;
                        check(&substituted);
                    }
                    if i + 1 < canonical.len() {
                        let mut overlong = canonical.to_vec();
                        overlong[i] = byte | 0x80;
                        overlong.insert(i + 1, 0);
                        check(&overlong);
                    }
                }
                if i < canonical.len() {
                    let mut removed = canonical.to_vec();
                    removed.remove(i);
                    check(&removed);
                }
            }
        }

        let hello = WireFrame::Hello(WireHello::current(WirePeerRole::Client, 0));
        mutations_agree::<WireFrame>(&encode_frame(&hello).unwrap());

        type Map = std::collections::BTreeMap<u32, String>;
        let map: Map = [(1, "a".to_owned()), (2, "b".to_owned())].into();
        mutations_agree::<Map>(&postcard::to_allocvec(&map).unwrap());
        let duplicate_key = [vec![2u8], vec![1, 1, b'a'], vec![1, 1, b'b']].concat();
        let unsorted_keys = [vec![2u8], vec![2, 1, b'b'], vec![1, 1, b'a']].concat();
        assert!(!streaming_exact::<Map>(&duplicate_key));
        assert!(!streaming_exact::<Map>(&unsorted_keys));
        let set: std::collections::BTreeSet<u64> = [1, 300, 70_000].into();
        mutations_agree::<std::collections::BTreeSet<u64>>(&postcard::to_allocvec(&set).unwrap());
    }

    #[test]
    fn negotiation_requires_an_exact_v6_advertisement_and_intersects_features() {
        let remote = WireHello {
            min_protocol_version: 6,
            max_protocol_version: 6,
            features: FEATURE_AUTHORIZATION_SCOPE_VIEWS | FEATURE_PAYLOAD_ZSTD,
            role: WirePeerRole::Relay,
            authority: None,
        };

        let negotiated = negotiate_wire(
            &remote,
            FEATURE_AUTHORIZATION_SCOPE_VIEWS | FEATURE_SCOPE_ISOLATED_CLIENT_RELAY,
        )
        .unwrap();

        assert_eq!(
            negotiated,
            WireNegotiated {
                protocol_version: WIRE_PROTOCOL_VERSION,
                features: FEATURE_AUTHORIZATION_SCOPE_VIEWS
            }
        );
    }

    #[test]
    fn negotiation_rejects_version_ranges_even_when_they_include_v6() {
        for (min_protocol_version, max_protocol_version) in
            [(0, 6), (3, 6), (4, 6), (5, 6), (6, 15)]
        {
            let remote = WireHello {
                min_protocol_version,
                max_protocol_version,
                features: FEATURE_NONE,
                role: WirePeerRole::Core,
                authority: None,
            };

            let err = negotiate_wire(&remote, FEATURE_NONE).unwrap_err();

            assert_eq!(err.code, WireErrorCode::UnsupportedProtocolVersion);
            assert_eq!(err.retry, WireRetry::Never);
        }
    }

    /// Alice's v6 Core rejects Bob's v5 Core, which carries read-tier durability
    /// tags but predates linear row-state history, before any payload decoding.
    /// Internal boundary coverage is required because old bytes cannot be authored by v6 APIs.
    #[test]
    fn wire_v6_rejects_v5_read_tier_peers_before_linear_history_decode() {
        let old = decode_frame(&[0, 5, 5, 0, 1, 0]).unwrap();
        let WireFrame::Hello(hello) = old else {
            panic!("historical Hello")
        };
        let error = negotiate_wire(&hello, FEATURE_NONE).unwrap_err();
        assert_eq!(error.code, WireErrorCode::UnsupportedProtocolVersion);
        assert_eq!(error.retry, WireRetry::Never);
    }

    /// Alice's v6 Core rejects Bob's v4 Core, which predates linear row-state
    /// history and the compact durability tags, before any row payload decoding.
    #[test]
    fn wire_v6_rejects_dag_history_v4_peers() {
        let old = decode_frame(&[0, 4, 4, 0, 1, 0]).unwrap();
        let WireFrame::Hello(hello) = old else {
            panic!("historical Hello")
        };
        let error = negotiate_wire(&hello, FEATURE_NONE).unwrap_err();
        assert_eq!(error.code, WireErrorCode::UnsupportedProtocolVersion);
        assert_eq!(error.retry, WireRetry::Never);
    }

    /// Alice's v6 Core rejects Bob's v3 Core before predecessor snapshot decoding.
    #[test]
    fn wire_v6_rejects_single_predecessor_v3_peers() {
        let hello = WireHello {
            min_protocol_version: 3,
            max_protocol_version: 3,
            features: 0,
            role: WirePeerRole::Core,
            authority: None,
        };
        assert!(negotiate_wire(&hello, 0).is_err());
    }

    /// Alice's v6 Core rejects Bob's v2 Core before policy snapshot decoding.
    /// This internal boundary test pins negotiation, which row equality cannot observe.
    #[test]
    fn wire_v6_rejects_v2_before_policy_snapshot_decode() {
        assert_eq!(WIRE_PROTOCOL_VERSION, 6);
        let remote = WireHello {
            min_protocol_version: 2,
            max_protocol_version: 2,
            features: current_wire_features(),
            role: WirePeerRole::Core,
            authority: None,
        };
        let error = negotiate_wire(&remote, current_wire_features()).unwrap_err();
        assert_eq!(error.code, WireErrorCode::UnsupportedProtocolVersion);
        assert_eq!(error.retry, WireRetry::Never);
        let current = WireHello::current(WirePeerRole::Core, current_wire_features());
        assert_eq!(
            negotiate_wire(&current, current_wire_features())
                .unwrap()
                .protocol_version,
            6
        );
    }

    #[test]
    fn wire_v6_rejects_v14_without_compatibility_negotiation() {
        assert_eq!(WIRE_PROTOCOL_VERSION, 6);
        let remote = WireHello {
            min_protocol_version: 14,
            max_protocol_version: 14,
            features: 0,
            role: WirePeerRole::Core,
            authority: None,
        };

        let error = negotiate_wire(&remote, 0)
            .expect_err("current wire protocol must not negotiate with an old peer");

        assert_eq!(error.code, WireErrorCode::UnsupportedProtocolVersion);
        assert_eq!(error.retry, WireRetry::Never);
    }

    #[test]
    fn wire_v6_rejects_v15_peer_before_payload_decode() {
        let v15_peer = WireHello {
            min_protocol_version: 15,
            max_protocol_version: 15,
            features: current_wire_features(),
            role: WirePeerRole::Core,
            authority: None,
        };

        let error = negotiate_wire(&v15_peer, current_wire_features())
            .expect_err("v15 encoding must fail during the v6 handshake");

        assert_eq!(WIRE_PROTOCOL_VERSION, 6);
        assert_eq!(error.code, WireErrorCode::UnsupportedProtocolVersion);
        assert_eq!(error.retry, WireRetry::Never);
    }

    /// Bob's later wire version keeps the cross-version `Hello` prefix but may
    /// lay out the rest differently. Alice reads only the prefix and reports a
    /// version mismatch instead of a malformed frame (#2468).
    #[test]
    fn hello_version_range_is_read_before_the_version_scoped_body() {
        let current = encode_frame(&WireFrame::Hello(WireHello::current(
            WirePeerRole::Core,
            current_wire_features(),
        )))
        .unwrap();
        assert_eq!(
            wire_hello_version_range(&current),
            Some((WIRE_PROTOCOL_VERSION, WIRE_PROTOCOL_VERSION))
        );
        assert_eq!(
            decode_hello_frame(&current).unwrap().role,
            WirePeerRole::Core
        );

        let next = WIRE_PROTOCOL_VERSION + 1;
        for (min, max) in [(next, next), (WIRE_PROTOCOL_VERSION, next), (1, 1)] {
            let mut foreign = postcard::to_allocvec(&(0u32, min, max)).unwrap();
            foreign.extend_from_slice(&[0x7f, 0xff, 0xff, 0x03, 0x2a]);
            assert!(
                decode_frame(&foreign).is_err(),
                "body is not this version's layout"
            );
            assert_eq!(wire_hello_version_range(&foreign), Some((min, max)));
            let error = decode_hello_frame(&foreign).unwrap_err();
            assert_eq!(error.code, WireErrorCode::UnsupportedProtocolVersion);
            assert_eq!(error.retry, WireRetry::Never);
        }
    }

    #[test]
    fn hello_decoder_keeps_exact_decoding_for_this_version() {
        let mut suffixed = encode_frame(&WireFrame::Hello(WireHello::current(
            WirePeerRole::Client,
            FEATURE_NONE,
        )))
        .unwrap();
        suffixed.push(0);
        assert_eq!(
            decode_hello_frame(&suffixed).unwrap_err().code,
            WireErrorCode::MalformedFrame
        );

        let error_frame = encode_frame(&WireFrame::Error(WireError::new(
            WireErrorCode::Internal,
            WireRetry::Never,
            "",
        )))
        .unwrap();
        assert_eq!(wire_hello_version_range(&error_frame), None);
        assert_eq!(
            decode_hello_frame(&error_frame).unwrap_err().code,
            WireErrorCode::MalformedFrame
        );
        assert_eq!(wire_hello_version_range(&[]), None);
        assert_eq!(wire_hello_version_range(&[0, 6]), None);
    }

    /// The bytes every wire version shares: the `Hello` version prefix and the
    /// complete `Error` frame with its baseline codes and retries. A peer that
    /// rejects a foreign version answers with these, so they can never change
    /// in any later version (SPEC 8 §8.1.1, #2468).
    #[test]
    fn cross_version_handshake_bytes_are_frozen() {
        let hello = encode_frame(&WireFrame::Hello(WireHello::current(
            WirePeerRole::Client,
            FEATURE_NONE,
        )))
        .unwrap();
        assert_eq!(
            &hello[..3],
            &[0, WIRE_PROTOCOL_VERSION as u8, WIRE_PROTOCOL_VERSION as u8]
        );

        let codes = [
            (WireErrorCode::UnsupportedProtocolVersion, 0u8),
            (WireErrorCode::UnsupportedFeature, 1),
            (WireErrorCode::MalformedFrame, 2),
            (WireErrorCode::AuthFailed, 3),
            (WireErrorCode::Backpressure, 4),
            (WireErrorCode::Internal, 5),
            (WireErrorCode::NotReady, 6),
        ];
        let retries = [
            (WireRetry::Never, 0u8),
            (WireRetry::AfterAuth, 1),
            (WireRetry::AfterResume, 2),
            (WireRetry::Later, 3),
        ];
        for (code, code_tag) in codes {
            for (retry, retry_tag) in retries {
                let frame = WireFrame::Error(WireError::new(code, retry, "v"));
                let bytes = encode_frame(&frame).unwrap();
                assert_eq!(bytes, [1, code_tag, retry_tag, 1, b'v']);
                assert_eq!(decode_frame(&bytes).unwrap(), frame);
            }
        }
        for unassigned in [[1, 7, 0, 0], [1, 0, 4, 0]] {
            assert!(decode_frame(&unassigned).is_err());
        }
    }

    #[test]
    fn negotiation_keeps_directional_scope_capability_without_remote_authority() {
        let feature = FEATURE_AUTHORIZATION_SCOPE_VIEWS;
        let unbound = WireHello::current(WirePeerRole::Core, feature);
        assert_eq!(
            negotiate_wire(&unbound, feature).unwrap().features & feature,
            feature
        );
        let accepted = WireHello::current(WirePeerRole::Core, feature)
            .with_authority(NodeUuid::from_bytes([0x71; 16]), 9);
        assert_ne!(
            negotiate_wire(&accepted, feature).unwrap().features & feature,
            0
        );
    }

    /// An alpha.59 peer's decoder (packages/jazz-tools `decodeWireError` at
    /// 2.0.0-alpha.59) reads tag 2, then code, retry and message. A current
    /// peer gets this version's frame.
    #[test]
    fn version_refusal_is_encoded_in_the_peers_error_layout() {
        let error = WireError::new(
            WireErrorCode::UnsupportedProtocolVersion,
            WireRetry::Never,
            "upgrade",
        );
        let alpha_59 = encode_error_frame_for_peer(&error, ALPHA_59_WIRE_PROTOCOL_VERSION).unwrap();
        assert_eq!(alpha_59, [&[2u8, 0, 0, 7][..], b"upgrade"].concat());

        let current = encode_error_frame_for_peer(&error, WIRE_PROTOCOL_VERSION).unwrap();
        assert_eq!(decode_frame(&current).unwrap(), WireFrame::Error(error));
    }

    /// `wire-error-reason-v1` (`fixtures/wire_reasoned_error_v1.json`): a
    /// client that offered `FEATURE_TYPED_ERROR_REASON` gets the error with
    /// its reason in exactly these bytes, and reads it back as an `Error`
    /// naming why; any other client gets the `Error` bytes it always got.
    #[test]
    fn a_refusal_names_its_reason_only_to_a_client_that_reads_one() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures/wire_reasoned_error_v1.json")).unwrap();
        let hex = |value: &serde_json::Value| {
            let text = value.as_str().unwrap();
            (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect::<Vec<u8>>()
        };
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 7, "one case per WireErrorReason");
        // A reason tag from a newer server leaves the error unnamed.
        let mut newer = hex(&cases[0]["reasoned_hex"]);
        *newer.last_mut().unwrap() = 99;
        let WireFrame::Error(read) = decode_frame_with_error_reason(&newer).unwrap() else {
            panic!("an error frame")
        };
        assert_eq!(read.reason, None);
        assert_eq!(read.message, cases[0]["message"].as_str().unwrap());
        for case in cases {
            let error = WireError::new(
                serde_json::from_value(case["code"].clone()).unwrap(),
                serde_json::from_value(case["retry"].clone()).unwrap(),
                case["message"].as_str().unwrap(),
            )
            .with_reason(serde_json::from_value(case["reason"].clone()).unwrap());
            let reasoned = hex(&case["reasoned_hex"]);
            let plain = hex(&case["plain_hex"]);
            assert_eq!(
                encode_error_frame_for_client(&error, FEATURE_TYPED_ERROR_REASON).unwrap(),
                reasoned,
                "{case}"
            );
            assert_eq!(
                encode_error_frame_for_client(&error, current_wire_features()).unwrap(),
                plain,
                "{case}"
            );
            assert!(is_wire_error_frame(&reasoned) && is_wire_error_frame(&plain));
            assert_eq!(
                decode_frame_with_error_reason(&reasoned).unwrap(),
                WireFrame::Error(error.clone())
            );
            // A receiver that did not offer the feature refuses the bytes.
            assert!(decode_frame(&reasoned).is_err());
            // The plain bytes carry no reason; everything else is the same.
            let mut unnamed = error.clone();
            unnamed.reason = None;
            assert_eq!(
                decode_frame(&plain).unwrap(),
                WireFrame::Error(unnamed.clone())
            );
            assert_eq!(
                decode_frame_with_error_reason(&plain).unwrap(),
                WireFrame::Error(unnamed.clone())
            );
            assert_eq!(encode_frame(&WireFrame::Error(error)).unwrap(), plain);
        }
    }

    /// `wire-early-accept-v1` (`fixtures/wire_early_accept_v1.json`): the
    /// bytes of the frames a core sends before its hello to a client that
    /// offered `FEATURE_EARLY_ACCEPT`.
    #[test]
    fn early_accept_frames_have_pinned_bytes() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures/wire_early_accept_v1.json")).unwrap();
        assert_eq!(fixture["feature"]["value"], FEATURE_EARLY_ACCEPT);
        // No negotiation ever returns it: the server only reads the offer.
        assert_eq!(current_wire_features() & FEATURE_EARLY_ACCEPT, 0);
        for case in fixture["cases"].as_array().unwrap() {
            let text = case["hex"].as_str().unwrap();
            let bytes: Vec<u8> = (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect();
            let frame = match case["frame"].as_str().unwrap() {
                "Accepted" => WireFrame::Accepted,
                _ => WireFrame::Progress(WireProgress {
                    stage: match case["stage"].as_str().unwrap() {
                        "OpeningSession" => WireProgressStage::OpeningSession,
                        _ => WireProgressStage::CoreBusy,
                    },
                    waited_ms: case["waited_ms"].as_u64().unwrap(),
                }),
            };
            assert_eq!(encode_frame(&frame).unwrap(), bytes, "{case}");
            assert_eq!(decode_frame(&bytes).unwrap(), frame, "{case}");
        }
    }
}
