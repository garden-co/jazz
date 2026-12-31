//! The pinned SQLite sync wire corpus: `fixtures/sqlite_sync_wire_v1.json`.
//!
//! After the `Hello`, a connection carries postcard [`SyncMessage`] frames
//! (and, server to client, `WireFrame::Error`) in websocket frame batches.
//! The corpus holds one real frame of every `SyncMessage` variant, recorded
//! from a scenario that sends each of them through the production encoder,
//! plus a rejected `Fate` with and without its reason name, `Hello` and
//! `Error` frames, and frames a reader must reject. The
//! jazz-tools node test `wire-frame-artifact-corpus.test.ts` runs every one
//! through the NAPI and WASM artifacts
//! ([`jazz::db::validate_frame_batch_for_corpus`]); this file checks that
//! each pinned frame still decodes to its variant and re-encodes to the
//! same bytes, so a change to the message layout fails here first.
//!
//! The wire has not shipped yet: until alpha.60 a layout change re-runs the
//! producer (`JAZZ_WRITE_SQLITE_SYNC_WIRE_CORPUS=1`). After it, a change
//! needs a new wire version and corpus beside this one.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::db::{
    Acting, CorpusReader, Db, DbConfig, DbIdentity, FrameJoiner, InsertOptions, Outcome, ReadOpts,
    ReadSpan, ReadTier, Reason, RemoteLinkHint, SyncMessage, Transport, UpdateOptions,
    WireError as SyncWireError, WireKind, WriteIdentity, block_on, encode_frames,
    encode_frames_for_peer, validate_frame_batch_for_corpus,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::model::transaction::OpenTransactionId;
use jazz::protocol::{BranchSelector, BranchViewBase, ReadViewSourceSpec};
use jazz::protocol::{LensOp, MigrationLens, PermissionAdviceAction, TableLens};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};
use jazz::wire::{
    TransportError, WireError, WireErrorCode, WireFrame, WireHello, WirePeerRole, WireRetry,
    current_wire_features, decode_websocket_frame_batch, encode_frame,
    encode_websocket_frame_batch,
};
use serde::{Deserialize, Serialize};

use common::{compile_schema, read_and_allow_all_writes, session_eq};

const CORPUS: &str = "sqlite_sync_wire_v1.json";
const FORMAT: &str = "jazz-sqlite-sync-wire-corpus-v1";

fn encode_shape(message: SyncMessage, shape: &str) -> Vec<Vec<u8>> {
    let mut features = current_wire_features();
    if shape == "MergeRows/fate" {
        features &= !jazz::wire::FEATURE_ROWS_V1;
    }
    encode_frames_for_peer(message, features).unwrap()
}

/// Pin the negotiated v1 extension that replaces all of Alice's holds for read 7.
#[test]
fn replace_holds_v1_bytes() {
    let message = SyncMessage::ReplaceHolds {
        id: 7,
        rows: vec![("notes".into(), [1; 16])],
    };
    let bytes = [b"\x15\x07\x01\x05notes".as_slice(), &[1; 16]].concat();
    assert_eq!(
        encode_frames(message).unwrap(),
        std::slice::from_ref(&bytes)
    );
    assert!(matches!(
        jazz::db::decode_message(&bytes),
        Ok(SyncMessage::ReplaceHolds { id: 7, .. })
    ));
}

/// Pin `CurrentHidden` (tag 25, only with `FEATURE_HIDDEN_CURRENT`): the
/// current version of note `[1; 16]` on the main branch is at seq 300, and
/// the reader may not read it.
#[test]
fn current_hidden_bytes() {
    let message = SyncMessage::CurrentHidden(jazz::db::HiddenCurrent {
        table: "notes".into(),
        id: [1; 16],
        key: Vec::new(),
        at: 300,
    });
    let bytes = [b"\x19\x05notes".as_slice(), &[1; 16], b"\x00\xac\x02"].concat();
    assert_eq!(
        encode_frames(message.clone()).unwrap(),
        std::slice::from_ref(&bytes)
    );
    let Ok(SyncMessage::CurrentHidden(decoded)) = jazz::db::decode_message(&bytes) else {
        panic!("not a CurrentHidden");
    };
    assert_eq!((decoded.table.as_str(), decoded.at), ("notes", 300));
}

/// Pin `FEATURE_HIDDEN_CURRENT` as bit 22 of the features a `Hello`
/// offers: a peer sends `CurrentHidden` (tag 25) only to one offering it,
/// and bit 20 is the early-accept feature's, so a peer offering that one
/// must not be taken for one that decodes tag 25.
#[test]
fn hidden_current_feature_bit() {
    assert_eq!(jazz::wire::FEATURE_HIDDEN_CURRENT, 0x40_0000);
    assert_ne!(
        current_wire_features() & jazz::wire::FEATURE_HIDDEN_CURRENT,
        0
    );
    let hello = encode_frame(&WireFrame::Hello(WireHello::current(
        WirePeerRole::Client,
        jazz::wire::FEATURE_HIDDEN_CURRENT,
    )))
    .unwrap();
    // Tag 0, versions 6..=6, features 1 << 22 (varint 80 80 80 02), a client.
    assert_eq!(hex(&hello), "000606808080020000");
}

/// The negotiated span is the last field of a Read. Keep the original
/// once-historical corpus frame byte-for-byte for an older peer.
#[test]
fn pinned_read_v1_bytes() {
    use jazz::db::{PinnedRead, decode_message};

    let corpus = corpus();
    let entry = corpus
        .frames
        .iter()
        .find(|frame| frame.name == "Read/once-historical")
        .unwrap();
    let legacy = decode_websocket_frame_batch(&unhex(&entry.batch_hex))
        .unwrap()
        .remove(0);
    let prefix = legacy
        .strip_suffix(b"\x01\x01\x84\x80\xc0\xda\xcc\xfc\x0e")
        .unwrap();
    let older = current_wire_features() & !jazz::wire::FEATURE_HIDDEN_CURRENT;
    for (mode, tag) in [(PinnedRead::Past, 0), (PinnedRead::Complete, 1)] {
        let mut message = decode_message(&legacy).unwrap();
        let SyncMessage::Read {
            span: ReadSpan::Once { mode: slot, .. },
            ..
        } = &mut message
        else {
            panic!("expected a one-shot read");
        };
        assert_eq!(slot.replace(mode), None);
        let bytes = [prefix, b"\x02\x84\x80\xc0\xda\xcc\xfc\x0e", &[tag]].concat();
        assert_eq!(
            encode_frames(message.clone()).unwrap(),
            std::slice::from_ref(&bytes)
        );
        assert!(matches!(decode_message(&bytes).unwrap(),
            SyncMessage::Read { span: ReadSpan::Once { at: Some(_), mode: Some(decoded) }, .. } if decoded == mode
        ));
        let fallback = encode_frames_for_peer(message, older);
        match mode {
            PinnedRead::Past => assert!(fallback.is_err()),
            PinnedRead::Complete => assert_eq!(fallback.unwrap(), std::slice::from_ref(&legacy)),
        }
    }
    let invalid = [prefix, b"\x02\x84\x80\xc0\xda\xcc\xfc\x0e\x02"].concat();
    assert!(decode_message(&invalid).is_err());
}

/// Every `SyncMessage` variant, in declaration order. A message too
/// large for one frame travels in parts below the message layer
/// (binding_host's frame-split test covers it).
const VARIANTS: [&str; 21] = [
    "Read",
    "Unsubscribe",
    "ResendWhole",
    "Settled",
    "Commit",
    "ChunkRequests",
    "PushChunks",
    "Chunks",
    "Rows",
    "AccessLost",
    "Refused",
    "Fate",
    "CheckAllowed",
    "CheckAllowedResult",
    "SchemaAdmission",
    "Stored",
    "Join",
    "Catalogue",
    "Welcome",
    "ConnectionSettled",
    "Holds",
];

#[derive(Debug, Serialize, Deserialize)]
struct Corpus {
    format: String,
    /// One recorded frame per variant.
    messages: Vec<Message>,
    /// Recorded `Fate` frames of rejected commits, one per shape of
    /// rejection: with a reason name and without one.
    fates: Vec<Fate>,
    /// Complete batches a reader accepts that are not sync messages.
    frames: Vec<Batch>,
    /// Batches a reader must reject.
    rejections: Vec<Batch>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Message {
    variant: String,
    reader: String,
    frame_hex: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct Fate {
    name: String,
    /// The rejection's reason name, or `None` for a rejection without one.
    reason: Option<String>,
    reader: String,
    frame_hex: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct Batch {
    name: String,
    reader: String,
    batch_hex: String,
}

fn reader(name: &str) -> CorpusReader {
    match name {
        "server-opening" => CorpusReader::ServerOpening,
        "server" => CorpusReader::Server,
        "client" => CorpusReader::Client,
        other => panic!("unknown corpus reader {other}"),
    }
}

fn variant(message: &SyncMessage) -> String {
    format!("{message:?}")
        .chars()
        .take_while(char::is_ascii_alphanumeric)
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

fn corpus() -> Corpus {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures")
        .join(CORPUS);
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

#[test]
fn every_pinned_sync_frame_decodes_to_its_variant_and_reencodes_exactly() {
    let corpus = corpus();
    assert_eq!(corpus.format, FORMAT);
    let variants: Vec<&str> = corpus.messages.iter().map(|m| m.variant.as_str()).collect();
    assert_eq!(variants, VARIANTS, "one frame of every variant, in order");
    for message in &corpus.messages {
        let bytes = unhex(&message.frame_hex);
        let decoded: SyncMessage = postcard::from_bytes(&bytes).unwrap_or_else(|error| {
            panic!(
                "{}: the pinned frame no longer decodes ({error}); the sync wire layout changed",
                message.variant
            )
        });
        assert_eq!(variant(&decoded), message.variant);
        assert_eq!(
            encode_frames(decoded).unwrap().remove(0),
            bytes,
            "{}: re-encoding changed the bytes; the sync wire layout changed",
            message.variant
        );
    }
}

/// A commit too large for one frame travels in parts: the pinned split
/// commit joins back into exactly the pinned `Commit`.
#[test]
fn the_pinned_split_commit_joins_into_the_pinned_commit() {
    let corpus = corpus();
    let commit = corpus
        .messages
        .iter()
        .find(|m| m.variant == "Commit")
        .unwrap();
    let split = corpus
        .frames
        .iter()
        .find(|f| f.name == "a split commit in one batch")
        .expect("a split commit is pinned");
    let frames = decode_websocket_frame_batch(&unhex(&split.batch_hex)).unwrap();
    assert_eq!(frames.len(), 2, "in two parts");
    let mut joiner = FrameJoiner::default();
    assert!(joiner.push(&frames[0]).unwrap().is_none(), "a leading part");
    let joined = joiner.push(&frames[1]).unwrap().expect("the last part");
    assert_eq!(
        postcard::to_allocvec(&joined).unwrap(),
        unhex(&commit.frame_hex)
    );
}

/// The rejected-fate layout (a reason name beside the message) is pinned by
/// real frames: each still decodes to a rejection with its reason name and
/// re-encodes to the same bytes.
#[test]
fn every_pinned_rejected_fate_decodes_with_its_reason_and_reencodes_exactly() {
    let corpus = corpus();
    let reasons: Vec<Option<&str>> = corpus.fates.iter().map(|f| f.reason.as_deref()).collect();
    assert_eq!(
        reasons,
        [Some(Reason::ClientClockTooFarAhead.as_str()), None],
        "a rejection with a reason name and one without"
    );
    for fate in &corpus.fates {
        let bytes = unhex(&fate.frame_hex);
        let decoded: SyncMessage = postcard::from_bytes(&bytes).unwrap_or_else(|error| {
            panic!(
                "{}: the pinned frame no longer decodes ({error}); the fate layout changed",
                fate.name
            )
        });
        let SyncMessage::Fate {
            outcome:
                Outcome::Refused {
                    error: SyncWireError::Rejected { reason, message },
                    ..
                },
            ..
        } = &decoded
        else {
            panic!("{}: not a rejected fate: {decoded:?}", fate.name);
        };
        assert_eq!(reason, &fate.reason, "{}", fate.name);
        assert!(!message.is_empty(), "{}", fate.name);
        assert_eq!(
            encode_frames(decoded).unwrap().remove(0),
            bytes,
            "{}: re-encoding changed the bytes; the fate layout changed",
            fate.name
        );
    }
}

/// The shapes one frame per variant misses are pinned too: each still
/// decodes to its shape and re-encodes to the same bytes.
#[test]
fn every_pinned_message_shape_decodes_and_reencodes_exactly() {
    let corpus = corpus();
    for name in SHAPES {
        let entry = corpus
            .frames
            .iter()
            .find(|frame| frame.name == name)
            .unwrap_or_else(|| panic!("{name} is not pinned"));
        let frames = jazz::wire::decode_websocket_frame_batch(&unhex(&entry.batch_hex)).unwrap();
        let [bytes] = frames.as_slice() else {
            panic!("{name}: one frame");
        };
        let decoded = jazz::db::decode_message(bytes).unwrap_or_else(|error| {
            panic!("{name}: the pinned frame no longer decodes ({error}); the layout changed")
        });
        assert_eq!(shape(&decoded), Some(name));
        assert_eq!(
            &encode_shape(decoded, name).remove(0),
            bytes,
            "{name}: re-encoding changed the bytes; the layout changed"
        );
    }
}

#[test]
fn the_corpus_validator_accepts_every_frame_and_rejects_every_rejection() {
    let corpus = corpus();
    let features = current_wire_features();
    for message in &corpus.messages {
        let batch = encode_websocket_frame_batch(&[unhex(&message.frame_hex)]).unwrap();
        validate_frame_batch_for_corpus(&batch, reader(&message.reader), features)
            .unwrap_or_else(|error| panic!("{}: {error}", message.variant));
    }
    for fate in &corpus.fates {
        let batch = encode_websocket_frame_batch(&[unhex(&fate.frame_hex)]).unwrap();
        validate_frame_batch_for_corpus(&batch, reader(&fate.reader), features)
            .unwrap_or_else(|error| panic!("{}: {error}", fate.name));
    }
    for frame in &corpus.frames {
        validate_frame_batch_for_corpus(&unhex(&frame.batch_hex), reader(&frame.reader), features)
            .unwrap_or_else(|error| panic!("{}: {error}", frame.name));
    }
    for rejection in &corpus.rejections {
        assert!(
            validate_frame_batch_for_corpus(
                &unhex(&rejection.batch_hex),
                reader(&rejection.reader),
                features,
            )
            .is_err(),
            "{} was accepted",
            rejection.name
        );
    }
}

// ---- producing the corpus --------------------------------------------------

type Recorded = Rc<RefCell<BTreeMap<String, (String, Vec<u8>)>>>;

/// One side of a duplex link that sends every message through the
/// production frame encoder and hands the peer the decoded frames,
/// recording the first frame of each variant.
struct Recording {
    outbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    /// The reader of what this side sends.
    peer: &'static str,
    recorded: Recorded,
}

impl Transport for Recording {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        for frame in encode_frames(message).unwrap() {
            let decoded: SyncMessage = postcard::from_bytes(&frame).unwrap();
            // The pinned Commit is the first that relays a session's write
            // built on an unsettled commit, else the first.
            let relayed = matches!(
                &decoded,
                SyncMessage::Commit { ops, .. }
                    if ops.iter().flat_map(|op| &op.bases).any(|base| matches!(base.on, jazz::db::BuiltOn::Commit { .. }))
            );
            let mut recorded = self.recorded.borrow_mut();
            if let SyncMessage::Fate {
                outcome:
                    Outcome::Refused {
                        error: SyncWireError::Rejected { reason, .. },
                        ..
                    },
                ..
            } = &decoded
            {
                recorded
                    .entry(rejected_fate_key(reason.as_deref()))
                    .or_insert_with(|| (self.peer.to_owned(), frame.clone()));
            }
            if let Some(shape) = shape(&decoded) {
                recorded
                    .entry(shape.to_owned())
                    .or_insert_with(|| (self.peer.to_owned(), frame.clone()));
            }
            let pinned = recorded
                .entry(variant(&decoded))
                .or_insert_with(|| (self.peer.to_owned(), frame.clone()));
            let pinned_relayed = matches!(
                postcard::from_bytes(&pinned.1),
                Ok(SyncMessage::Commit { ops, .. })
                    if ops.iter().flat_map(|op: &jazz::db::WireOp| &op.bases).any(|base| matches!(base.on, jazz::db::BuiltOn::Commit { .. }))
            );
            if relayed && !pinned_relayed {
                *pinned = (self.peer.to_owned(), frame.clone());
            }
            drop(recorded);
            self.outbound.borrow_mut().push_back(decoded);
        }
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

/// Message shapes the one frame per variant leaves unpinned: a one-shot
/// `Read` (fresh, resumed, or historical), `Rows` carrying the commits behind
/// history versions, a `Catalogue` carrying versions with their stored
/// names and a lens's cells, a trusted link's `Commit`s acting as an
/// attributed author and as a session, a live `Read` in a branch view
/// over a live base, over a frozen base, and of a head alone, and a hidden
/// `AccessLost` (a branch view's row whose head version the reader may not
/// read), and serializable `Commit`s with a snapshot the authority served
/// and one a worker with no server numbered; then the encrypted text merge
/// messages, and an `EncryptionStage` carrying a stage lowered from
/// stricter ones (tag 24, `encryption-stage-v1`).
const SHAPES: [&str; 19] = [
    "Read/once",
    "Rows/tx_ids",
    "Catalogue/versions",
    "Commit/attributed",
    "Commit/session",
    "Read/live-branch-view",
    "Read/live-branch-view-frozen",
    "Read/live-branch-head",
    "AccessLost/hidden",
    "Commit/serializable",
    "Rows/pending",
    "Read/once-resumed",
    "Read/once-historical",
    "Read/live-resumed-pinned",
    "Welcome/pinned",
    "FetchMergeInputs",
    "MergeRows/fate",
    "Rows/v1/history-floor",
    "EncryptionStage/lowered",
];

fn shape(message: &SyncMessage) -> Option<&'static str> {
    match message {
        SyncMessage::Read {
            since: Some(since),
            span: ReadSpan::Live,
            ..
        } if since.context.is_some() => Some(SHAPES[13]),
        SyncMessage::Welcome {
            context: Some(_), ..
        } => Some(SHAPES[14]),
        SyncMessage::Read {
            since,
            span: ReadSpan::Once { at, .. },
            ..
        } if since.is_some() && at.is_none() => Some(SHAPES[11]),
        SyncMessage::Read {
            span: ReadSpan::Once { at, .. },
            ..
        } if at.is_some() => Some(SHAPES[12]),
        SyncMessage::Read {
            since,
            span: ReadSpan::Once { at, .. },
            ..
        } if since.is_none() && at.is_none() => Some(SHAPES[0]),
        SyncMessage::Rows { images, .. } if images.iter().any(|image| image.floor.is_some()) => {
            Some(SHAPES[17])
        }
        SyncMessage::Rows { fates, .. } if !fates.is_empty() => Some(SHAPES[16]),
        SyncMessage::Rows { tx_ids, .. } if !tx_ids.is_empty() => Some(SHAPES[1]),
        SyncMessage::Rows { images, .. } if images.iter().any(|image| !image.at.accepted()) => {
            Some(SHAPES[10])
        }
        SyncMessage::Catalogue(catalogue)
            if !catalogue.versions.is_empty() && !catalogue.cells.is_empty() =>
        {
            Some(SHAPES[2])
        }
        SyncMessage::Commit {
            acting: Acting::Attributed { author },
            ..
        } if *author == user(1).canonical() => Some(SHAPES[3]),
        SyncMessage::Commit {
            acting: Acting::Session { claims, .. },
            ..
        } if !claims.is_empty() => Some(SHAPES[4]),
        SyncMessage::Read {
            view,
            span: ReadSpan::Live,
            ..
        } if matches!(
            **view,
            ReadViewSourceSpec::BranchView {
                base: Some(BranchViewBase::Current(_)),
                ..
            }
        ) =>
        {
            Some(SHAPES[5])
        }
        SyncMessage::Read {
            view,
            span: ReadSpan::Live,
            ..
        } => match **view {
            ReadViewSourceSpec::BranchView {
                base: Some(BranchViewBase::Snapshot { .. }),
                ..
            } => Some(SHAPES[6]),
            ReadViewSourceSpec::BranchView { base: None, .. } => Some(SHAPES[7]),
            _ => None,
        },
        SyncMessage::AccessLost { hidden: true, .. } => Some(SHAPES[8]),
        SyncMessage::FetchMergeInputs { .. } => Some(SHAPES[15]),
        SyncMessage::EncryptionStage(stages) if !stages.earlier.is_empty() => Some(SHAPES[18]),
        SyncMessage::Commit {
            kind: WireKind::Serializable { .. },
            ..
        } => Some(SHAPES[9]),
        _ => None,
    }
}

/// The two-frame split of `frame` a reader joins: the transport's part
/// markers (0xFF a leading part, 0xFE the last) ahead of each half. A real
/// split happens past 2 MiB; the joiner reads a small one the same way.
fn split(frame: &[u8]) -> [Vec<u8>; 2] {
    let (head, tail) = frame.split_at(frame.len() / 2);
    [[&[0xFF], head].concat(), [&[0xFE], tail].concat()]
}

/// The recording key of the first rejected fate with `reason`.
fn rejected_fate_key(reason: Option<&str>) -> String {
    format!("rejected Fate ({})", reason.unwrap_or("no reason"))
}

fn connect(client: &Db, server: &Db, author: AuthorSubject, recorded: &Recorded) {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    block_on(client.connect_upstream(Box::new(Recording {
        outbound: up.clone(),
        inbound: down.clone(),
        peer: "server",
        recorded: recorded.clone(),
    })));
    server
        .accept_subscriber(
            Box::new(Recording {
                outbound: down,
                inbound: up,
                peer: "client",
                recorded: recorded.clone(),
            }),
            author,
        )
        .unwrap();
}

fn user(n: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x40 + n; 16])
}

fn subject(n: u8) -> Value {
    Value::String(user(n).principal_parts().1)
}

const ME: [&str; 2] = ["identity", "subject"];

/// `notes.kind`: an enum, which rows carry by variant name whatever tags a
/// store keeps it as.
fn kind() -> ColumnType {
    ColumnType::Enum {
        variants: vec!["note".to_owned(), "todo".to_owned()],
    }
}

/// `notes(owner, body, kind)`, readable by their owner. `draft` adds a column,
/// a schema version the server has not admitted.
fn schema(draft: bool) -> JazzSchema {
    let mut notes = TableSchemaBuilder::new("notes")
        .column("owner", ColumnType::Text)
        .column("body", ColumnType::Bytea)
        .column("kind", kind());
    if draft {
        notes = notes.column("title", ColumnType::Text);
    }
    compile_schema(
        &SchemaBuilder::new()
            .table(notes.policies(read_and_allow_all_writes(session_eq("owner", &ME))))
            .build(),
    )
}

/// `schema(false)` with `first_owner`, a lens's copy of `owner`.
fn schema_with_copy() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("owner", ColumnType::Text)
                    .column("body", ColumnType::Bytea)
                    .column("kind", kind())
                    .column("first_owner", ColumnType::Text)
                    .nullable_column("label", ColumnType::Text)
                    .policies(read_and_allow_all_writes(session_eq("owner", &ME))),
            )
            .build(),
    )
}

fn note(owner: u8, body: Vec<u8>) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("owner".to_owned(), subject(owner)),
        ("body".to_owned(), Value::Bytes(body)),
        ("kind".to_owned(), Value::String("todo".to_owned())),
    ])
}

/// Every store in the scenario reads this wall clock, so commit clocks and
/// the frames that carry them are the same on every run.
const CORPUS_NOW_MS: u64 = 1_800_000_000_000;

fn open(node: u8, author: AuthorSubject, draft: bool) -> Db {
    block_on(Db::open(
        DbConfig::new(
            schema(draft),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author,
            },
        )
        .with_clock(|| CORPUS_NOW_MS),
    ))
    .unwrap()
}

fn pump(dbs: &[&Db]) {
    for _ in 0..12 {
        for db in dbs {
            block_on(db.tick()).unwrap();
        }
    }
}

fn drive<T>(dbs: &[&Db], future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..100 {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        for db in dbs {
            block_on(db.tick()).unwrap();
        }
    }
    panic!("did not complete");
}

/// Just over the inline limit, so it travels as chunks; uniform, so the
/// pinned frames stay small.
fn large(seed: u8) -> Vec<u8> {
    vec![seed; jazz::large_values::INLINE_VALUE_MAX_BYTES + 1]
}

/// A scenario that sends every `SyncMessage` variant at least once.
fn record() -> BTreeMap<String, (String, Vec<u8>)> {
    let recorded: Recorded = Rc::default();
    let server = block_on(Db::open_history_complete(
        DbConfig::new(
            schema(false),
            DbIdentity {
                node: NodeUuid::from_bytes([1; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )
        .with_clock(|| CORPUS_NOW_MS),
    ))
    .unwrap();
    let shared = RowUuid::from_bytes([0x11; 16]);
    block_on(server.insert(
        "notes",
        note(1, large(1)),
        InsertOptions {
            row_id: Some(shared),
            ..Default::default()
        },
    ))
    .unwrap();
    block_on(server.update("notes", shared, note(1, large(2)), UpdateOptions::default())).unwrap();

    // Join, Welcome, Read (live), Rows, Settled, ChunkRequests, Chunks: a
    // client subscribes and pulls the large value it reads.
    let alice = open(0x51, user(1), false);
    connect(&alice, &server, user(1), &recorded);
    let notes = alice.prepare_query(&Query::from("notes")).unwrap();
    let stream = block_on(alice.subscribe(&notes, ReadOpts::default())).unwrap();
    pump(&[&alice, &server, &alice]);
    let _ = block_on(alice.all(&notes, ReadOpts::default())).unwrap();
    pump(&[&alice, &server, &alice]);
    // Read (live, in a branch view over a live base).
    let selector = |byte: u8| {
        BranchSelector::new([("branch", Value::Uuid(uuid::Uuid::from_bytes([byte; 16])))])
    };
    let in_draft = ReadOpts::default().branch_view(
        selector(0xd1),
        Some(BranchViewBase::Current(selector(0xd2))),
    );
    let drafted = block_on(alice.subscribe(&notes, in_draft)).unwrap();
    pump(&[&alice, &server, &alice]);
    drop(drafted);
    // Read (live, in a branch view over a frozen base, and of a head alone).
    let frozen = block_on(alice.capture_snapshot()).unwrap();
    let over_frozen = ReadOpts::default().branch_view(
        selector(0xd1),
        Some(BranchViewBase::Snapshot {
            branch: selector(0xd2),
            snapshot: frozen,
        }),
    );
    let drafted = block_on(alice.subscribe(&notes, over_frozen)).unwrap();
    pump(&[&alice, &server, &alice]);
    drop(drafted);
    let head = ReadOpts::default().branch_view(selector(0xd1), None);
    let drafted = block_on(alice.subscribe(&notes, head)).unwrap();
    pump(&[&alice, &server, &alice]);
    drop(drafted);

    // PushChunks, Commit, Fate: a write with a new large value.
    let mine = RowUuid::from_bytes([0x12; 16]);
    block_on(alice.insert(
        "notes",
        note(1, large(3)),
        InsertOptions {
            row_id: Some(mine),
            ..Default::default()
        },
    ))
    .unwrap();
    pump(&[&alice, &server, &alice]);

    // Commit acting as an attributed author, then as a session with its
    // claims: a backend over a trusted link writes for alice.
    let backend = open(0x55, AuthorSubject::SYSTEM, false);
    connect(&backend, &server, AuthorSubject::SYSTEM, &recorded);
    jazz::db::block_on(backend.set_identity_claims(
        user(1),
        BTreeMap::from([(
            jazz::query::provider_claim_key("sub"),
            Value::String("alice".to_owned()),
        )]),
    ));
    for identity in [
        WriteIdentity::Attribution(user(1)),
        backend.session_as_bound(user(1)),
    ] {
        block_on(backend.insert(
            "notes",
            note(1, vec![8]),
            InsertOptions {
                identity,
                ..Default::default()
            },
        ))
        .unwrap();
        pump(&[&backend, &server, &backend]);
    }

    // Read (once), Settled with members: a serializable
    // transaction's second read is pinned to its snapshot, so after a
    // newer write it answers from history.
    let open_tx = OpenTransactionId::new();
    block_on(alice.begin_serializable(open_tx)).unwrap();
    let _ = drive(
        &[&alice, &server, &alice],
        alice.tx_ref(open_tx).all_prepared(&notes),
    );
    block_on(server.update("notes", shared, note(1, large(4)), UpdateOptions::default())).unwrap();
    pump(&[&alice, &server, &alice]);
    let _ = drive(
        &[&alice, &server, &alice],
        alice.tx_ref(open_tx).all_prepared(&notes),
    );
    alice.abandon_transaction_handle(open_tx).unwrap();

    // Commit (serializable): a transaction that read the notes writes one,
    // at the snapshot the authority served.
    let open_tx = OpenTransactionId::new();
    block_on(alice.begin_serializable(open_tx)).unwrap();
    let _ = drive(
        &[&alice, &server, &alice],
        alice.tx_ref(open_tx).all_prepared(&notes),
    );
    drive(
        &[&alice, &server, &alice],
        alice
            .tx_ref(open_tx)
            .insert("notes", note(1, vec![9]), InsertOptions::default()),
    )
    .unwrap();
    drive(
        &[&alice, &server, &alice],
        alice.commit_serializable_handle(open_tx),
    )
    .unwrap();
    pump(&[&alice, &server, &alice]);

    // Rows (a relay's unsettled version): a worker with no server keeps
    // its own write pending, and ships it to its tab in its own band.
    let wendy = open(0x57, user(1), false);
    jazz::db::block_on(wendy.set_remote_link_hint(RemoteLinkHint::NoServer));
    let tab = open(0x58, user(1), false);
    jazz::db::block_on(tab.set_non_durable_client());
    jazz::db::block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
    connect(&tab, &wendy, user(1), &recorded);
    let tab_notes = tab.prepare_query(&Query::from("notes")).unwrap();
    // Read (once, fresh): the tab's first read has no checkpoint to resume.
    let open_tx = OpenTransactionId::new();
    block_on(tab.begin_serializable(open_tx)).unwrap();
    let _ = drive(
        &[&tab, &wendy, &tab],
        tab.tx_ref(open_tx).all_prepared(&tab_notes),
    );
    tab.abandon_transaction_handle(open_tx).unwrap();
    let _tab_stream = block_on(tab.subscribe(&tab_notes, ReadOpts::default())).unwrap();
    pump(&[&tab, &wendy, &tab]);
    block_on(wendy.insert("notes", note(1, vec![10]), InsertOptions::default())).unwrap();
    pump(&[&tab, &wendy, &tab]);

    // A history subscription ships superseded versions, with the commits
    // behind them.
    let history = alice
        .prepare_query(
            &Query::from("history.notes").filter(eq(col("id"), lit(Value::Uuid(shared.0)))),
        )
        .unwrap();
    let _history = block_on(alice.subscribe(&history, ReadOpts::default())).unwrap();
    pump(&[&alice, &server, &alice]);

    // CheckAllowed, CheckAllowedResult.
    let id = alice.request_permission_advice(
        PermissionAdviceAction::Read {
            table: "notes".to_owned(),
            row: shared,
        },
        None,
    );
    let _ = drive(&[&alice, &server, &alice], alice.permission_advice(id));

    // The server gives the shared note away while alice holds it: evicted.
    block_on(server.update(
        "notes",
        shared,
        BTreeMap::from([("owner".to_owned(), subject(2))]),
        UpdateOptions::default(),
    ))
    .unwrap();
    pump(&[&alice, &server, &alice]);

    // Unsubscribe.
    drop(stream);
    pump(&[&alice, &server, &alice]);

    // ResendWhole, AccessLost: alice's own note is deleted while she is
    // away; she reconnects holding it.
    block_on(server.delete("notes", mine, Default::default())).unwrap();
    connect(&alice, &server, user(1), &recorded);
    pump(&[&alice, &server, &alice]);

    // A Welcome tells a client on a schema version the server has not
    // admitted so.
    let bob = open(0x52, user(2), true);
    connect(&bob, &server, user(2), &recorded);
    pump(&[&bob, &server, &bob]);

    // Stored: a worker relays its tab's write upstream.
    let worker = open(0x53, user(1), false);
    connect(&worker, &server, user(1), &recorded);
    let tab = open(0x54, user(1), false);
    jazz::db::block_on(tab.set_non_durable_client());
    connect(&tab, &worker, user(1), &recorded);
    let tabs = block_on(tab.insert("notes", note(1, vec![5]), InsertOptions::default()))
        .unwrap()
        .row_uuid();
    pump(&[&tab, &worker, &server, &worker, &tab]);
    // Commit with bases and an origin: the tab edits its note twice before
    // the first edit settles, and the worker relays both.
    for body in [6, 7] {
        block_on(tab.update("notes", tabs, note(1, vec![body]), UpdateOptions::default())).unwrap();
    }
    pump(&[&tab, &worker, &server, &worker, &tab]);

    // Fate rejected with a reason: alice stamps a write further ahead of
    // the server's clock than the skew tolerance allows.
    let now = CORPUS_NOW_MS;
    block_on(alice.insert(
        "notes",
        note(1, vec![6]),
        InsertOptions {
            updated_at_ms: Some(now + jazz::db::SKEW_TOLERANCE_MS as u64 + 60_000),
            ..Default::default()
        },
    ))
    .unwrap();
    pump(&[&alice, &server, &alice]);

    // Fate rejected without a reason: another author claims alice's node.
    let mallory = open(0x51, user(2), false);
    connect(&mallory, &server, user(2), &recorded);
    block_on(mallory.insert("notes", note(2, vec![7]), InsertOptions::default())).unwrap();
    pump(&[&mallory, &server, &mallory]);

    // Catalogue with versions, cells and defaults: the server admits a
    // version whose lens copies a column and adds one with a default while
    // alice is connected.
    let copied = schema_with_copy();
    let lens = MigrationLens::new(
        schema(false).version_id(),
        copied.version_id(),
        vec![TableLens {
            source_table: "notes".into(),
            target_table: "notes".into(),
            ops: vec![
                LensOp::CopyColumn {
                    from: "owner".into(),
                    to: "first_owner".into(),
                },
                LensOp::AddColumn {
                    column: "label".into(),
                    default: Value::Nullable(Some(Box::new(Value::String("inbox".into())))),
                },
            ],
        }],
    )
    .unwrap();
    block_on(server.admit_schema_with_lenses(copied.clone(), &[lens])).unwrap();
    pump(&[&alice, &server, &alice]);

    // Schema: alice writes through a view of the version she just
    // mirrored, so her commit uploads under it, between switches.
    let view = block_on(alice.register_schema_view(copied)).unwrap();
    let mut copied_note = note(1, vec![8]);
    copied_note.insert("first_owner".to_owned(), subject(1));
    block_on(view.insert("notes", copied_note, InsertOptions::default())).unwrap();
    pump(&[&alice, &server, &alice]);

    // SchemaAdmission: the server admits the draft bob declared.
    let draft = schema(true);
    let adds_title = MigrationLens::new(
        schema(false).version_id(),
        draft.version_id(),
        vec![TableLens {
            source_table: "notes".into(),
            target_table: "notes".into(),
            ops: vec![LensOp::AddColumn {
                column: "title".into(),
                default: Value::String(String::new()),
            }],
        }],
    )
    .unwrap();
    block_on(server.admit_schema_with_lenses(draft, &[adds_title])).unwrap();
    pump(&[&bob, &server, &bob]);

    // Refused: a subscription the server cannot serve. No replica sends
    // one (it prepares queries against the same schema), so a raw session
    // does, joining on the schema version alice announced.
    let join = postcard::from_bytes::<SyncMessage>(&recorded.borrow()["Join"].1).unwrap();
    let inbound = Rc::new(RefCell::new(VecDeque::from([
        join,
        SyncMessage::Read {
            id: 1,
            query: Box::new(Query::from("missing")),
            binding: BTreeMap::new(),
            include_deleted: false,
            tier: ReadTier::LocalFirst,
            wait: None,
            view: Box::new(ReadViewSourceSpec::Current),
            since: None,
            span: ReadSpan::Live,
        },
    ])));
    server
        .accept_subscriber(
            Box::new(Recording {
                outbound: Rc::default(),
                inbound,
                peer: "client",
                recorded: recorded.clone(),
            }),
            user(3),
        )
        .unwrap();
    pump(&[&server]);

    // ResendWhole: a replica asks for a row whole when a shipped delta does not
    // apply over the version it holds, which takes a corrupted delta to
    // provoke; its frame is pinned as a replica encodes it.
    let hold = SyncMessage::ResendWhole {
        rows: vec![("notes".to_owned(), [0x11; 16], Vec::new(), 0)],
    };
    let [frame] = encode_frames(hold).unwrap().try_into().unwrap();
    recorded
        .borrow_mut()
        .insert("ResendWhole".to_owned(), ("server".to_owned(), frame));

    // A session pinned to a permissions bundle: its Welcome names the
    // bundle, and a reconnecting replica resumes a live read from the seq
    // it settled through under that bundle. Pinned as a server and a
    // replica encode them, from the frames recorded above.
    let bundle = [0xb1; 32];
    let pinned = {
        let recorded = recorded.borrow();
        let decode = |name: &str| postcard::from_bytes::<SyncMessage>(&recorded[name].1).unwrap();
        let SyncMessage::Welcome {
            admitted,
            catalogue,
            ..
        } = decode("Welcome")
        else {
            unreachable!()
        };
        let SyncMessage::Read {
            id,
            query,
            binding,
            include_deleted,
            tier,
            wait,
            view,
            ..
        } = decode("Read")
        else {
            unreachable!()
        };
        [
            (
                "Welcome/pinned",
                "client",
                SyncMessage::Welcome {
                    admitted,
                    catalogue,
                    context: Some(bundle),
                },
            ),
            (
                "Read/live-resumed-pinned",
                "server",
                SyncMessage::Read {
                    id,
                    query,
                    binding,
                    include_deleted,
                    tier,
                    wait,
                    view,
                    since: Some(jazz::db::Since {
                        through: 7,
                        context: Some(bundle),
                    }),
                    span: ReadSpan::Live,
                },
            ),
        ]
    };
    for (name, reader, message) in pinned {
        let [frame] = encode_frames(message).unwrap().try_into().unwrap();
        recorded
            .borrow_mut()
            .insert(name.to_owned(), (reader.to_owned(), frame));
    }

    hidden_in_a_view(&recorded);

    // Alice's fresh client records a plain one-shot, then repeats it using
    // the checkpoint saved from the first response.
    let alice = open(0x59, user(1), false);
    connect(&alice, &server, user(1), &recorded);
    let notes = alice.prepare_query(&Query::from("notes")).unwrap();
    for _ in 0..2 {
        drive(
            &[&alice, &server, &alice],
            alice.all(&notes, ReadOpts::for_read_tier(ReadTier::Remote)),
        )
        .unwrap();
    }
    let mut recorded = recorded.borrow().clone();
    // Pin optional protocol extensions using the production encoder,
    // independently of the features the recording session negotiated.
    for message in merge_messages()
        .into_iter()
        .chain([history_floors_message()])
    {
        let name = shape(&message).expect("a pinned shape");
        let [frame] = <[Vec<u8>; 1]>::try_from(encode_shape(message, name)).unwrap();
        let reader = if name == SHAPES[15] {
            "server"
        } else {
            "client"
        };
        recorded.insert(name.to_owned(), (reader.to_owned(), frame));
    }
    // The encryption stage (tag 24) travels only over a link that
    // negotiated it, after the `Welcome`: pinned as the production encoder
    // writes it.
    let stage = encryption_stage_message();
    let name = shape(&stage).expect("a pinned shape");
    let [frame] = <[Vec<u8>; 1]>::try_from(encode_frames(stage).unwrap()).unwrap();
    recorded.insert(name.to_owned(), ("client".to_owned(), frame));
    recorded
}

/// An `EncryptionStage`: `unpublished-only` from 40, after `refuse` (from
/// 7 and 9) was lowered at 12 (E2EE §2.13).
fn encryption_stage_message() -> SyncMessage {
    use jazz::protocol::{EarlierEncryptionStage, EncryptionStage, EncryptionStages};
    SyncMessage::EncryptionStage(EncryptionStages {
        current: EncryptionStage::UnpublishedOnly { from: 40 },
        earlier: vec![EarlierEncryptionStage {
            stage: EncryptionStage::Refuse {
                unpublished_from: 7,
                from: 9,
            },
            through: 12,
        }],
    })
}

/// A `FetchMergeInputs`, and a `MergeRows` carrying a mark row, the
/// marked version's annotation and the writer's fate (SPEC 8 §8.3, §8.4).
fn merge_messages() -> [SyncMessage; 2] {
    use jazz::db::{CellOrigin, Image, MergeAnnotation, Pos, SyncCell};
    let id = [0xd0; 16];
    [
        SyncMessage::FetchMergeInputs {
            table: "docs".to_owned(),
            branch: Vec::new(),
            row: id,
            column: "body".to_owned(),
            at: 7,
        },
        SyncMessage::Rows {
            images: vec![Image {
                table: "__e2ee_merge_resolutions".to_owned(),
                id: [0xe0; 16],
                key: Vec::new(),
                at: Pos::at(7),
                deleted: false,
                content: true,
                cells: vec![
                    ("role".to_owned(), SyncCell::Text(b"mark".to_vec())),
                    ("at".to_owned(), SyncCell::Int(7)),
                ],
                written: None,
                floor: None,
                purged: false,
            }],
            tx_ids: Vec::new(),
            // Every origin a replica is told, one cell each.
            merges: [
                ("body", CellOrigin::Pending(Vec::new(), 7)),
                ("notes", CellOrigin::Resolved(vec![0x2a], 5)),
                ("summary", CellOrigin::Stored(Vec::new(), 7)),
                ("draft", CellOrigin::Unknown),
            ]
            .into_iter()
            .map(|(column, origin)| MergeAnnotation {
                table: "docs".to_owned(),
                id,
                key: Vec::new(),
                at: 7,
                column: column.to_owned(),
                origin,
            })
            .collect(),
            fates: vec![(
                jazz::tx::TxId::new(jazz::time::TxTime(3), NodeUuid::from_bytes([0x51; 16])),
                Outcome::Accepted {
                    at: 7,
                    accepted_at: Some(CORPUS_NOW_MS),
                    as_written: Vec::new(),
                },
                true,
            )],
        },
    ]
}

fn history_floors_message() -> SyncMessage {
    use jazz::db::{Image, Pos};
    SyncMessage::Rows {
        images: vec![Image {
            table: "notes".into(),
            id: [1; 16],
            key: Vec::new(),
            at: Pos::at(7),
            deleted: true,
            content: false,
            cells: Vec::new(),
            written: None,
            floor: Some(Pos::at(7)),
            purged: true,
        }],
        tx_ids: Vec::new(),
        merges: Vec::new(),
        fates: Vec::new(),
    }
}

/// Pin Rows v1, the negotiated extension that tells Bob to erase
/// the history of an erased note as he applies its tombstone.
#[test]
fn history_floors_v1_bytes() {
    let bytes = [
        b"\x08\xff\xff\xff\xff\x0f\x01\x01\x05notes".as_slice(),
        &[1; 16],
        b"\x00\x07\x01\x00\x00\x00\x00\x00\x00\x01\x00\x07\x01",
    ]
    .concat();
    assert_eq!(
        encode_frames(history_floors_message()).unwrap(),
        std::slice::from_ref(&bytes)
    );
    assert!(matches!(
        jazz::db::decode_message(&bytes),
        Ok(SyncMessage::Rows { images, .. })
            if images[0].purged && images[0].floor == Some(jazz::db::Pos::at(7))
    ));
}

/// Alice's upgraded peer receives merge annotations, a fate, and a
/// truncation cutoff in one Rows message.
#[test]
fn versioned_rows_carry_merge_metadata_and_a_history_floor_together() {
    let [_, mut rows] = merge_messages();
    let SyncMessage::Rows { images, .. } = &mut rows else {
        unreachable!("the fixture is a row batch");
    };
    images[0].floor = Some(jazz::db::Pos::at(6));
    let bytes = postcard::to_allocvec(&rows).unwrap();
    assert_eq!(bytes[0], 8);
    let following = postcard::to_allocvec(&SyncMessage::Unsubscribe { id: 7 }).unwrap();
    let pair = [bytes.as_slice(), &following].concat();
    let (decoded, remaining) = postcard::take_from_bytes::<SyncMessage>(&pair).unwrap();
    assert_eq!(remaining, following);
    assert!(matches!(
        &decoded,
        SyncMessage::Rows { images, merges, fates, .. }
            if images[0].floor == Some(jazz::db::Pos::at(6))
                && merges.len() == 4 && fates.len() == 1
    ));
    assert_eq!(encode_frames(decoded).unwrap(), [bytes]);
}

/// Pin the encrypted-text-merge messages' tags: `FetchMergeInputs` is
/// postcard variant 22, `MergeRows` 23 (SPEC 8 §8.1.1), after
/// `ReplaceHolds` (21).
#[test]
fn merge_message_tags_follow_replace_holds() {
    let [fetch, rows] = merge_messages();
    let fetch = encode_frames(fetch).unwrap().remove(0);
    assert_eq!(
        fetch,
        [b"\x16\x04docs\x00".as_slice(), &[0xd0; 16], b"\x04body\x07"].concat()
    );
    assert_eq!(encode_shape(rows, "MergeRows/fate").remove(0)[0], 0x17);
    // The origins' tags (`CellOrigin`, append-only).
    use jazz::db::CellOrigin;
    for (origin, bytes) in [
        (CellOrigin::Unmarked, vec![0]),
        (CellOrigin::Stored(vec![9], 7), vec![1, 1, 9, 7]),
        (CellOrigin::Pending(Vec::new(), 7), vec![2, 0, 7]),
        (CellOrigin::Resolved(Vec::new(), 7), vec![3, 0, 7]),
        (CellOrigin::Unknown, vec![4]),
    ] {
        assert_eq!(postcard::to_allocvec(&origin).unwrap(), bytes, "{origin:?}");
    }
    assert!(matches!(
        jazz::db::decode_message(&fetch),
        Ok(SyncMessage::FetchMergeInputs { at: 7, .. })
    ));
}

/// Pin the messages between a relay that holds back sealed commits and its
/// replicas: `HeldUploads` is postcard variant 28, `SettleUpload` 29 (SPEC 8
/// §8.1.1), with every verdict (append-only).
#[test]
fn held_upload_messages_v1_bytes() {
    use jazz::db::{AskedUpload, HeldUploads, SettledUpload, UploadVerdict, WireOp, WireWrite};
    let id = |tx| jazz::tx::TxId::new(jazz::time::TxTime(tx), NodeUuid::from_bytes([0x51; 16]));
    let ops = || {
        vec![WireOp::from(WireWrite::Insert {
            table: "notes".to_owned(),
            row: [1; 16],
            cells: BTreeMap::from([("body".to_owned(), Value::Bytes(vec![7, 8]))]),
            target: jazz::db::WireTarget::Root,
            at: None,
        })]
    };
    // The commit (3, node 0x51…), and one insert of `body` = [7, 8] into row
    // 0x01… of `notes`, with neither base, proof nor delta.
    let named = |tx: &str| format!("{tx}10{}", "51".repeat(16));
    let insert = format!(
        "01{}{}{}{}",
        "00056e6f746573",
        "01".repeat(16),
        "0104626f6479",
        "070207080000000000"
    );
    let (three, four, five) = (named("03"), named("04"), named("05"));
    let held = SyncMessage::HeldUploads(HeldUploads {
        held: vec![AskedUpload {
            id: id(3),
            ops: ops(),
            whole: true,
            may_have_gone: true,
        }],
        gone: vec![id(4)],
        refused: vec![(id(5), true)],
    });
    let settled = |verdict| SyncMessage::SettleUpload(SettledUpload { id: id(3), verdict });
    for (name, message, bytes) in [
        (
            "held",
            held,
            format!("1c01{three}{insert}010101{four}01{five}01"),
        ),
        ("send", settled(UploadVerdict::Send), format!("1d{three}00")),
        (
            "whole",
            settled(UploadVerdict::Whole),
            format!("1d{three}01"),
        ),
        (
            "resealed",
            settled(UploadVerdict::Resealed(ops())),
            format!("1d{three}02{insert}"),
        ),
        (
            "refused",
            settled(UploadVerdict::Refused(SyncWireError::Rejected {
                reason: Some("write-discarded".to_owned()),
                message: "no".to_owned(),
            })),
            format!("1d{three}0301010f77726974652d646973636172646564026e6f"),
        ),
    ] {
        let frame = encode_frames(message).unwrap().remove(0);
        assert_eq!(hex(&frame), bytes, "{name}");
        let decoded = jazz::db::decode_message(&frame).unwrap();
        assert_eq!(encode_frames(decoded).unwrap(), [frame], "{name}");
    }
}

/// AccessLost (hidden): a draft's row over a base row alice reads, whose
/// draft version she may not read, hides the row in her view of the draft.
fn hidden_in_a_view(recorded: &Recorded) {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("drafts")
                    .column("branch_id", ColumnType::Uuid)
                    .column("owner", ColumnType::Text)
                    .branch_by("branch_id")
                    .policies(read_and_allow_all_writes(session_eq("owner", &ME))),
            )
            .build(),
    );
    let config = |node: u8, author| {
        DbConfig::new(
            schema.clone(),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author,
            },
        )
        .with_clock(|| CORPUS_NOW_MS)
    };
    let server = block_on(Db::open(config(0x61, AuthorSubject::SYSTEM))).unwrap();
    jazz::db::block_on(server.set_authority()).unwrap();
    let selector = |byte: u8| {
        BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes([byte; 16])))])
    };
    let (base, head) = (selector(0xe1), selector(0xe2));
    let row = RowUuid::from_bytes([0x13; 16]);
    block_on(server.insert(
        "drafts",
        BTreeMap::from([("owner".to_owned(), subject(1))]),
        InsertOptions {
            row_id: Some(row),
            target: jazz::db::ExactWriteTarget::Branch(base.clone()),
            ..Default::default()
        },
    ))
    .unwrap();
    block_on(server.update(
        "drafts",
        row,
        BTreeMap::from([("owner".to_owned(), subject(2))]),
        UpdateOptions {
            target: jazz::db::WriteTarget::BranchView {
                head: head.clone(),
                base: Some(BranchViewBase::Current(base.clone())),
            },
            ..Default::default()
        },
    ))
    .unwrap();
    let alice = block_on(Db::open(config(0x62, user(1)))).unwrap();
    connect(&alice, &server, user(1), recorded);
    let drafts = alice.prepare_query(&Query::from("drafts")).unwrap();
    let view = ReadOpts::default().branch_view(head, Some(BranchViewBase::Current(base)));
    let _view = block_on(alice.subscribe(&drafts, view)).unwrap();
    pump(&[&alice, &server, &alice]);
}

/// Writes `fixtures/sqlite_sync_wire_v1.json` when
/// `JAZZ_WRITE_SQLITE_SYNC_WIRE_CORPUS=1`. Until alpha.60 ships, re-run it
/// for a sync message layout change; after, add a new corpus instead.
#[test]
#[ignore = "#1787: manual wire corpus producer; run for a sync wire layout change"]
fn produce_sqlite_sync_wire_corpus_v1() {
    assert_eq!(
        std::env::var("JAZZ_WRITE_SQLITE_SYNC_WIRE_CORPUS").as_deref(),
        Ok("1"),
        "set JAZZ_WRITE_SQLITE_SYNC_WIRE_CORPUS=1 to overwrite the pinned corpus"
    );
    let mut recorded = record();
    let missing: Vec<&str> = VARIANTS
        .iter()
        .copied()
        .filter(|v| !recorded.contains_key(*v))
        .collect();
    assert!(missing.is_empty(), "the scenario never sent {missing:?}");
    let fates: Vec<Fate> = [Some(Reason::ClientClockTooFarAhead.as_str()), None]
        .into_iter()
        .map(|reason| {
            let name = rejected_fate_key(reason);
            let (reader, frame) = recorded
                .remove(&name)
                .unwrap_or_else(|| panic!("the scenario never sent a {name}"));
            Fate {
                name,
                reason: reason.map(str::to_owned),
                reader,
                frame_hex: hex(&frame),
            }
        })
        .collect();
    let messages: Vec<Message> = VARIANTS
        .iter()
        .map(|v| {
            let (reader, frame) = recorded.remove(*v).unwrap();
            Message {
                variant: (*v).to_owned(),
                reader,
                frame_hex: hex(&frame),
            }
        })
        .collect();

    let batch = |frames: &[Vec<u8>]| hex(&encode_websocket_frame_batch(frames).unwrap());
    let hello = |role| {
        encode_frame(&WireFrame::Hello(WireHello::current(
            role,
            current_wire_features(),
        )))
        .unwrap()
    };
    let error = encode_frame(&WireFrame::Error(WireError::new(
        WireErrorCode::MalformedFrame,
        WireRetry::Never,
        "malformed frame",
    )))
    .unwrap();
    let shapes: Vec<(&str, String, Vec<u8>)> = SHAPES
        .iter()
        .map(|name| {
            let (reader, frame) = recorded
                .remove(*name)
                .unwrap_or_else(|| panic!("the scenario never sent a {name}"));
            (*name, reader, frame)
        })
        .collect();
    let rows = shapes[1].2.clone();
    let whole_commit = unhex(&messages[4].frame_hex);
    let mut commit = whole_commit.clone();
    commit.truncate(commit.len() / 2);
    let subscribe = unhex(&messages[0].frame_hex);
    let unsubscribe = unhex(&messages[1].frame_hex);
    // Wire v5 hellos are refused; the frame comes from the v6 corpus.
    let v6_corpus: serde_json::Value =
        serde_json::from_str(jazz::wire::WIRE_FRAME_ARTIFACT_CORPUS).unwrap();
    let v5_hello = v6_corpus["rejections"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == "unsupported exact-v5 hello")
        .unwrap()["frame_hex"]
        .as_str()
        .unwrap()
        .to_owned();
    let entry = |name: &str, reader: &str, batch_hex: String| Batch {
        name: name.to_owned(),
        reader: reader.to_owned(),
        batch_hex,
    };
    let corpus =
        Corpus {
            format: FORMAT.to_owned(),
            messages,
            fates,
            frames: vec![
                entry(
                    "client hello",
                    "server-opening",
                    batch(&[hello(WirePeerRole::Client)]),
                ),
                entry("core hello", "client", batch(&[hello(WirePeerRole::Core)])),
                entry(
                    "relay hello",
                    "server-opening",
                    batch(&[hello(WirePeerRole::Relay)]),
                ),
                entry(
                    "two messages in one batch",
                    "server",
                    batch(&[subscribe.clone(), unsubscribe]),
                ),
                entry("structured error", "client", batch(&[error])),
                entry(
                    "a split message in one batch",
                    "client",
                    batch(&split(&rows)),
                ),
                entry(
                    "a split commit in one batch",
                    "server",
                    batch(&split(&whole_commit)),
                ),
            ]
            .into_iter()
            .chain(shapes.iter().map(|(name, reader, frame)| {
                entry(name, reader, batch(std::slice::from_ref(frame)))
            }))
            .collect(),
            rejections: vec![
                entry(
                    "unknown sync message discriminant",
                    "server",
                    batch(&[vec![0x7f]]),
                ),
                entry(
                    "unknown sync message discriminant",
                    "client",
                    batch(&[vec![0x7f]]),
                ),
                entry("truncated commit", "server", batch(&[commit])),
                entry(
                    "a sync message with bytes after it",
                    "server",
                    batch(&[[subscribe.as_slice(), &[0]].concat()]),
                ),
                entry(
                    "a client hello followed by a message in the opening batch",
                    "server-opening",
                    batch(&[hello(WirePeerRole::Client), subscribe.clone()]),
                ),
                entry(
                    "a sync message as the opening batch",
                    "server-opening",
                    batch(std::slice::from_ref(&subscribe)),
                ),
                entry(
                    "unsupported Groove-era v5 hello",
                    "server-opening",
                    batch(&[unhex(&v5_hello)]),
                ),
                entry(
                    "a client-bound frame with tag 0 that is not a hello",
                    "client",
                    batch(&[subscribe]),
                ),
                entry(
                    "a client-bound frame with tag 1 that is not an error",
                    "client",
                    batch(&[vec![1, 0xff]]),
                ),
                entry("not a websocket frame batch", "server", hex(&[0xff, 0xff])),
                entry(
                    "a split message's last part with no part before it",
                    "client",
                    batch(&[split(&rows)[1].clone()]),
                ),
                entry(
                    "a whole message between a split message's parts",
                    "client",
                    batch(&{
                        let [head, tail] = split(&rows);
                        [head, rows.clone(), tail]
                    }),
                ),
            ],
        };
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures")
        .join(CORPUS);
    std::fs::write(path, serde_json::to_string_pretty(&corpus).unwrap() + "\n").unwrap();
}

/// Pin `ChunksStored` (tag 25, appended after `EncryptionStage`): sent
/// only over a link that negotiated `FEATURE_CHUNK_ACKS`, so no existing
/// tag moves and an older peer never sees it.
#[test]
fn chunk_acks_follow_the_encryption_stage() {
    let message = SyncMessage::ChunksStored { through: 300 };
    let frame = encode_frames(message).unwrap().remove(0);
    assert_eq!(frame, [0x19, 0xac, 0x02]);
    assert!(matches!(
        jazz::db::decode_message(&frame),
        Ok(SyncMessage::ChunksStored { through: 300 })
    ));
    assert_eq!(jazz::wire::FEATURE_CHUNK_ACKS, 1 << 20);
}

/// Pin `HeldChunks` (tag 26) and `Held` (tag 27): sent only over a link
/// that negotiated `FEATURE_CHUNK_RESUME`.
#[test]
fn resume_messages_follow_the_chunk_acks() {
    let ask = SyncMessage::HeldChunks {
        id: 2,
        hashes: vec![[0xab; 32]],
    };
    let frame = encode_frames(ask).unwrap().remove(0);
    assert_eq!(frame, [&[0x1a, 0x02, 0x01][..], &[0xab; 32]].concat());
    assert!(matches!(
        jazz::db::decode_message(&frame),
        Ok(SyncMessage::HeldChunks { id: 2, hashes }) if hashes == vec![[0xab; 32]]
    ));
    let answer = SyncMessage::Held {
        id: 2,
        held: vec![0b101],
    };
    let frame = encode_frames(answer).unwrap().remove(0);
    assert_eq!(frame, [0x1b, 0x02, 0x01, 0x05]);
    assert!(matches!(
        jazz::db::decode_message(&frame),
        Ok(SyncMessage::Held { id: 2, held }) if held == vec![0b101]
    ));
    assert_eq!(jazz::wire::FEATURE_CHUNK_RESUME, 1 << 21);
    // A tag past the last this build reads is refused, not misread.
    assert!(jazz::db::decode_message(&[0x1c, 0x00]).is_err());
}
