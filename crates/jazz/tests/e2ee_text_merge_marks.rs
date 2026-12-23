//! Core decides text merges on encrypted columns exactly as on plaintext
//! ones, and records them as marks (E2EE protocol §5.7,
//! `INV-E2EE-MERGE-1`, `-2` and `-5`; SPEC 4 §4.3).
//!
//! Each schedule runs twice: against an app whose `docs.body` is a
//! plaintext `text` column, and against the same app with `body` an
//! encrypted text column (its stored `bytes` with the `text` strategy),
//! whose clients write it through a reversible stand-in for encryption.
//! Then:
//!
//! - **Decision equivalence.** The encrypted authority's mark rows are
//!   exactly plaintext Core's merge decisions: one per cell and seq where
//!   plaintext Core decided to merge, naming by ref exactly the values it
//!   read (and, for a cell written more than once in one commit, what the
//!   commit sent before its last write).
//! - **Derived equivalence.** Folding the merge over the marks' inputs, as a
//!   key holder will, gives the row's current value on main and through the
//!   draft view the value plaintext Core stored there.
//! - **History is untouched.** Every encrypted version stores exactly what
//!   its writer sent.
//!
//! ```text
//!               schedule ──┬──► plaintext Core ──► merge decisions (refs it read)
//!                          │                                    ║ equal
//!                          └──► encrypted Core ──► mark rows ═══╝
//! ```

use jazz_types::legacy_test_future::ResultFutureExt;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::{
    CellOrigin, CellRef, Db, DbConfig, DbIdentity, ExactWriteTarget, InsertOptions,
    LargeValueUpdate, Outcome, ReadOpts, ReadTier, SyncMessage, Transport, TransportError,
    UpdateOptions, WriteIdentity, WriteTarget, block_on, copy_digest, decode_chain, inputs_digest,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::deployment::artifact::system_tables::{
    MERGE_RESOLUTIONS, merge_resolutions_table,
};
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, RowDescriptor, Schema, TableName,
    TableSchema,
};

use crate::common::{allow_all_policies, compile_schema};

// ---- the two apps ----

/// How `body` is written and read: in plain text, or sealed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Body {
    Plain,
    Sealed,
}

/// The stand-in for a cell cipher: a marker byte (`S` for a string, `N`
/// for NULL) and the plaintext XORed with a constant. Core never looks.
fn seal(text: Option<&str>) -> Vec<u8> {
    match text {
        None => vec![b'N'],
        Some(text) => std::iter::once(b'S')
            .chain(text.bytes().map(|b| b ^ 0x5a))
            .collect(),
    }
}

/// The cell-record framing around a resolution's value (E2EE_CRYPTO_FORMAT,
/// "Cell record, version 1"): the record header, an epoch, and a `test`
/// envelope around the stand-in ciphertext. Core checks framing only.
const FRAMING: usize = 81;

fn framed(bytes: &[u8]) -> Vec<u8> {
    let mut out = b"JE2E\x01\x15jazz.e2ee.cell-record\x00\x00\x00\x01".to_vec();
    out.extend_from_slice(b"00000000-0000-4000-8000-000000000000");
    out.extend_from_slice(b"JE2E\x01\x04test\x00\x00\x00\x01");
    debug_assert_eq!(out.len(), FRAMING);
    out.extend_from_slice(bytes);
    out
}

fn unseal(bytes: &[u8]) -> Option<String> {
    match bytes.split_first() {
        Some((b'N', [])) => None,
        Some((b'S', rest)) => {
            Some(String::from_utf8(rest.iter().map(|b| b ^ 0x5a).collect()).unwrap())
        }
        _ => panic!("not a sealed cell: {bytes:?}"),
    }
}

impl Body {
    fn schema(self, strategy: ColumnMergeStrategy) -> JazzSchema {
        let body = match self {
            Body::Plain => ColumnDescriptor::new("body", ColumnType::Text),
            Body::Sealed => ColumnDescriptor::new("body", ColumnType::Bytea),
        }
        .merge_strategy(strategy);
        let mut schema = Schema::from([(
            TableName::new("docs"),
            TableSchema {
                columns: RowDescriptor::new(vec![
                    ColumnDescriptor::new("branch_id", ColumnType::Uuid),
                    body,
                    ColumnDescriptor::new("title", ColumnType::Text),
                ]),
                indexed_columns: None,
                composite_indexes: Vec::new(),
                policies: allow_all_policies(),
                sharding: None,
                branch_by: vec!["branch_id".into()],
                history: Default::default(),
            },
        )]);
        if self == Body::Sealed {
            // R19: a merge row reads as its target row, on its branch.
            let mut merges = merge_resolutions_table();
            merges.policies = jazz::tools::TablePolicies::new().with_select(
                jazz::tools::PolicyExpr::InheritsFrom {
                    operation: jazz::tools::Operation::Select,
                    table_column: "tableId".to_owned(),
                    id_column: "rowId".to_owned(),
                    tables: vec!["docs".to_owned()],
                    branch_column: Some("branch".to_owned()),
                },
            );
            schema.insert(TableName::from(MERGE_RESOLUTIONS), merges);
        }
        compile_schema(&schema)
    }

    fn value(self, text: &str) -> Value {
        match self {
            Body::Plain => Value::String(text.to_owned()),
            Body::Sealed => Value::Bytes(seal(Some(text))),
        }
    }

    /// The plaintext a stored `body` holds.
    fn text(self, value: &Value) -> Option<String> {
        match (self, value) {
            (Body::Plain, Value::String(text)) => Some(text.clone()),
            (Body::Sealed, Value::Bytes(bytes)) => unseal(bytes),
            (_, other) => panic!("`body` is {other:?}"),
        }
    }
}

// ---- a network: an authority and clients that sync when pumped ----

/// The messages one end of a link sent.
type Log = Rc<RefCell<Vec<SyncMessage>>>;

struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    /// Everything this end sent.
    log: Log,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.log.borrow_mut().push(message.clone());
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    /// Both ends run this build, encrypted text merges included.
    fn features(&self) -> jazz::wire::WireFeatures {
        jazz::wire::current_wire_features()
    }
}

/// Link `client` to `server`, which serves it as `author`; what each end
/// sent.
fn link(server: &Db, client: &Db, author: AuthorSubject) -> (Log, Log) {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let (sent, received) = (Rc::default(), Rc::default());
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        log: Rc::clone(&sent),
    })));
    server
        .accept_subscriber(
            Box::new(Pipe {
                out: down,
                inbound: up,
                log: Rc::clone(&received),
            }),
            author,
        )
        .unwrap();
    std::mem::forget(upstream);
    (sent, received)
}

fn branch(byte: u8) -> BranchSelector {
    BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes([byte; 16])))])
}

fn main_branch() -> BranchSelector {
    branch(0x10)
}

fn draft() -> BranchSelector {
    branch(0x20)
}

fn row() -> RowUuid {
    RowUuid::from_bytes([0xd0; 16])
}

fn on_main() -> WriteTarget {
    WriteTarget::BranchView {
        head: main_branch(),
        base: None,
    }
}

fn live_draft() -> WriteTarget {
    WriteTarget::BranchView {
        head: draft(),
        base: Some(BranchViewBase::Current(main_branch())),
    }
}

fn view_of(target: &WriteTarget) -> ReadOpts {
    match target {
        WriteTarget::BranchView { head, base } => {
            ReadOpts::default().branch_view(head.clone(), base.clone())
        }
        WriteTarget::Root => ReadOpts::default(),
    }
}

struct Net {
    body: Body,
    strategy: ColumnMergeStrategy,
    core: Db,
    clients: Vec<Db>,
    /// What each client sent up, and what the authority sent it.
    logs: Vec<(Log, Log)>,
    _subs: Vec<jazz::db::SubscriptionStream>,
}

impl Net {
    /// An authority and `clients` clients, each subscribed to the doc on
    /// main and through the live draft view; the doc seeded on main.
    fn new(body: Body, clients: usize, seed: &str) -> Self {
        Self::with(body, ColumnMergeStrategy::Text, clients, seed)
    }

    fn with(body: Body, strategy: ColumnMergeStrategy, clients: usize, seed: &str) -> Self {
        let open = |node: u8, author: AuthorSubject| {
            block_on(Db::open(DbConfig::new(
                body.schema(strategy),
                DbIdentity {
                    node: NodeUuid::from_bytes([node; 16]),
                    author,
                },
            )))
            .unwrap()
        };
        let core = open(0xc0, AuthorSubject::SYSTEM);
        block_on(core.set_authority()).unwrap();
        block_on(core.insert(
            "docs",
            BTreeMap::from([
                ("body".to_owned(), body.value(seed)),
                ("title".to_owned(), Value::String("t".to_owned())),
            ]),
            InsertOptions {
                row_id: Some(row()),
                target: ExactWriteTarget::Branch(main_branch()),
                ..Default::default()
            },
        ))
        .unwrap();
        let mut net = Net {
            body,
            strategy,
            core,
            clients: Vec::new(),
            logs: Vec::new(),
            _subs: Vec::new(),
        };
        for i in 0..clients {
            let node = 0x50 + i as u8;
            let db = open(node, AuthorSubject::for_test_bytes([node; 16]));
            let logs = net.connect(&db, AuthorSubject::for_test_bytes([node; 16]));
            net.logs.push(logs);
            for target in [on_main(), live_draft()] {
                let query = db
                    .prepare_query(&Query::from("docs").filter(eq(col("id"), lit(row().0))))
                    .unwrap();
                net._subs.push(
                    block_on(db.subscribe(
                        &query,
                        ReadOpts {
                            tier: ReadTier::Remote,
                            ..view_of(&target)
                        },
                    ))
                    .unwrap(),
                );
            }
            net.clients.push(db);
        }
        net.sync(&(0..clients).collect::<Vec<_>>());
        net
    }

    fn connect(&self, client: &Db, author: AuthorSubject) -> (Log, Log) {
        link(&self.core, client, author)
    }

    /// A client that is not connected and holds nothing.
    fn bare_client(&self, node: u8) -> Db {
        block_on(Db::open(DbConfig::new(
            self.body.schema(self.strategy),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author: AuthorSubject::for_test_bytes([node; 16]),
            },
        )))
        .unwrap()
    }

    /// The rows client `i` was told it holds as written, by Fate, and the
    /// rows it asked for whole.
    fn as_written(&self, i: usize) -> (Vec<usize>, usize) {
        let (sent, received) = &self.logs[i];
        let fates = received
            .borrow()
            .iter()
            .filter_map(|message| match message {
                SyncMessage::Fate {
                    outcome: Outcome::Accepted { as_written, .. },
                    ..
                } => Some(as_written.len()),
                // A fate that settles marks travels with them (SPEC 8 §8.3).
                SyncMessage::Rows { fates, .. } => {
                    fates.iter().find_map(|(_, outcome, _)| match outcome {
                        Outcome::Accepted { as_written, .. } => Some(as_written.len()),
                        _ => None,
                    })
                }
                _ => None,
            })
            .collect();
        let whole = sent
            .borrow()
            .iter()
            .map(|message| match message {
                SyncMessage::ResendWhole { rows } => rows.len(),
                _ => 0,
            })
            .sum();
        (fates, whole)
    }

    /// Only clients `online` talk to the authority; the others keep their
    /// writes and hear nothing (offline).
    fn sync(&self, online: &[usize]) {
        for _ in 0..12 {
            for &i in online {
                block_on(self.clients[i].tick()).unwrap();
            }
            block_on(self.core.tick()).unwrap();
        }
        for &i in online {
            block_on(self.clients[i].tick()).unwrap();
        }
    }

    fn cells(&self, body: Option<&str>, title: Option<&str>) -> BTreeMap<String, Value> {
        let mut cells = BTreeMap::new();
        if let Some(body) = body {
            cells.insert("body".to_owned(), self.body.value(body));
        }
        if let Some(title) = title {
            cells.insert("title".to_owned(), Value::String(title.to_owned()));
        }
        cells
    }

    /// Client `i` writes `row` through `target`.
    fn write(&self, i: usize, target: WriteTarget, body: Option<&str>, title: Option<&str>) {
        block_on(self.clients[i].update(
            "docs",
            row(),
            self.cells(body, title),
            UpdateOptions {
                target,
                ..Default::default()
            },
        ))
        .unwrap();
    }

    /// Client `i` makes two writes in one transaction through `target`:
    /// (body, title) each.
    fn write_pair(&self, i: usize, target: WriteTarget, writes: [(Option<&str>, Option<&str>); 2]) {
        let tx = block_on(self.clients[i].mergeable_tx()).unwrap();
        for (body, title) in writes {
            block_on(tx.update(
                "docs",
                row(),
                self.cells(body, title),
                UpdateOptions {
                    target: target.clone(),
                    ..Default::default()
                },
            ))
            .unwrap();
        }
        block_on(tx.commit()).unwrap();
    }

    /// Client `i` writes `body` twice in one transaction.
    fn write_twice(&self, i: usize, first: &str, second: &str) {
        let tx = block_on(self.clients[i].mergeable_tx()).unwrap();
        for text in [first, second] {
            block_on(tx.update(
                "docs",
                row(),
                self.cells(Some(text), None),
                UpdateOptions {
                    target: on_main(),
                    ..Default::default()
                },
            ))
            .unwrap();
        }
        block_on(tx.commit()).unwrap();
    }

    /// Client `i` edits `body` as an editor does (`editedFrom`, SPEC 4
    /// §4.3): from the value it showed, through `target`. On the encrypted
    /// app the client's store merges the edit over the effective value it
    /// holds, then seals it (E2EE §5.7, "Writers"); here every value a
    /// client holds is the effective one, as no mark is pending at it.
    fn text_edit(&self, i: usize, target: WriteTarget, text: &str, from: &str) {
        let db = &self.clients[i];
        match self.body {
            Body::Plain => {
                block_on(db.update_with_large_value_mutations(
                    "docs",
                    row(),
                    BTreeMap::new(),
                    vec![LargeValueUpdate::TextEdit {
                        column: "body".to_owned(),
                        text: text.to_owned(),
                        edited_from: from.to_owned(),
                    }],
                    UpdateOptions {
                        target,
                        ..Default::default()
                    },
                ))
                .unwrap();
            }
            Body::Sealed => {
                // The effective value the view shows, derived as the
                // client's store derives it.
                let held = self.effective_at(&target).unwrap_or_default();
                let merged = if held == from {
                    text.to_owned()
                } else {
                    jazz_text::merge3(format(self.strategy), from, &held, text)
                };
                self.write(i, target, Some(&merged), None);
            }
        }
    }

    /// `body` as `db` reads it through `target` (stored, not derived).
    fn read(&self, db: &Db, target: &WriteTarget) -> Option<String> {
        let query = db
            .prepare_query(&Query::from("docs").filter(eq(col("id"), lit(row().0))))
            .unwrap();
        let rows = block_on(db.all(
            &query,
            ReadOpts {
                tier: ReadTier::LocalOnly,
                ..view_of(target)
            },
        ))
        .unwrap();
        self.body.text(&rows.first()?.cell("body")?)
    }

    /// Plaintext Core's merge decisions for `body`, or the encrypted
    /// authority's (every one of which must be a mark).
    fn decisions(&self) -> Vec<Decision> {
        self.core
            .merge_decisions_for_test()
            .into_iter()
            .filter(|d| d.column.starts_with("body"))
            .map(|d| Decision {
                row: d.row,
                branch: d.branch,
                at: d.at,
                base: d.base,
                held: d.held,
                sent: d.sent,
                chain: d
                    .chain
                    .iter()
                    .map(|bytes| match self.body {
                        Body::Plain => Some(String::from_utf8(bytes.clone()).unwrap()),
                        Body::Sealed => unseal(bytes),
                    })
                    .collect(),
            })
            .collect()
    }

    /// The encrypted authority's mark rows, as decisions.
    fn marks(&self) -> Vec<Decision> {
        let query = self
            .core
            .prepare_query(&Query::from(MERGE_RESOLUTIONS))
            .unwrap();
        let mut marks: Vec<Decision> = block_on(self.core.all(&query, ReadOpts::default()))
            .unwrap()
            .into_iter()
            .filter(|row| row.cell("role") == Some(Value::String("mark".to_owned())))
            .map(|mark| {
                let bytes = |name: &str| match mark.cell(name) {
                    Some(Value::Bytes(bytes)) => Some(bytes),
                    Some(Value::Nullable(Some(inner))) => match *inner {
                        Value::Bytes(bytes) => Some(bytes),
                        other => panic!("`{name}` is {other:?}"),
                    },
                    Some(Value::Nullable(None)) | None => None,
                    other => panic!("`{name}` is {other:?}"),
                };
                let cell = |name: &str| CellRef::decode(&bytes(name).unwrap()).unwrap();
                assert_eq!(mark.cell("role"), Some(Value::String("mark".to_owned())));
                assert_eq!(mark.cell("kind"), Some(Value::Nullable(None)));
                assert_eq!(mark.cell("value"), Some(Value::Nullable(None)));
                let chain = bytes("chain").map_or_else(Vec::new, |chain| {
                    let chain = decode_chain(&chain).unwrap();
                    assert!(!chain.is_empty(), "an empty chain is stored as NULL");
                    chain
                });
                let (base, held, sent) = (cell("base"), cell("held"), cell("sent"));
                assert_eq!(
                    bytes("inputs").unwrap(),
                    inputs_digest(&base, &held, &sent, &chain).to_vec(),
                    "the inputs digest is over the refs and chain"
                );
                let Some(Value::Uuid(row)) = mark.cell("rowId") else {
                    panic!("rowId")
                };
                let Some(Value::I64(at)) = mark.cell("at") else {
                    panic!("at")
                };
                Decision {
                    row: RowUuid(row),
                    branch: bytes("branch").unwrap(),
                    at: at as u64,
                    base,
                    held,
                    sent,
                    chain: chain.iter().map(|bytes| unseal(bytes)).collect(),
                }
            })
            .collect();
        marks.sort_by_key(|mark| mark.at);
        marks
    }

    /// `decisions` with every seq replaced by the version's rank among the
    /// row's versions on main and the draft.
    fn ranked(&self, decisions: Vec<Decision>) -> Vec<Decision> {
        let mut seqs: Vec<u64> = [None, Some(draft()), Some(main_branch())]
            .iter()
            .flat_map(|branch| {
                self.core
                    .write_conflicts("docs", row(), branch.as_ref())
                    .unwrap()
                    .into_iter()
                    .map(|write| write.seq)
            })
            .collect();
        seqs.sort_unstable();
        seqs.dedup();
        let rank = |seq: u64| seqs.binary_search(&seq).expect("a version of the row") as u64;
        let cell = |cell: CellRef| match cell {
            CellRef::Sent(key, seq) => CellRef::Sent(key, rank(seq)),
            CellRef::Effective(key, seq) => CellRef::Effective(key, rank(seq)),
        };
        decisions
            .into_iter()
            .map(|d| Decision {
                at: rank(d.at),
                base: cell(d.base),
                held: cell(d.held),
                sent: cell(d.sent),
                ..d
            })
            .collect()
    }

    /// The encrypted authority's copy rows: (head key, seq, the base
    /// version whose cell the copy carries).
    fn copies(&self) -> Vec<(Vec<u8>, u64, CellRef)> {
        let query = self
            .core
            .prepare_query(&Query::from(MERGE_RESOLUTIONS))
            .unwrap();
        block_on(self.core.all(&query, ReadOpts::default()))
            .unwrap()
            .into_iter()
            .filter(|row| row.cell("role") == Some(Value::String("copy".to_owned())))
            .map(|copy| {
                let bytes = |name: &str| match copy.cell(name) {
                    Some(Value::Bytes(bytes)) => bytes,
                    Some(Value::Nullable(Some(inner))) => match *inner {
                        Value::Bytes(bytes) => bytes,
                        other => panic!("`{name}` is {other:?}"),
                    },
                    other => panic!("`{name}` is {other:?}"),
                };
                let base = CellRef::decode(&bytes("base")).unwrap();
                assert_eq!(bytes("inputs"), copy_digest(&base).to_vec());
                for empty in ["held", "sent", "chain", "kind", "value"] {
                    assert_eq!(copy.cell(empty), Some(Value::Nullable(None)), "{empty}");
                }
                let Some(Value::I64(at)) = copy.cell("at") else {
                    panic!("at")
                };
                (bytes("branch"), at as u64, base)
            })
            .collect()
    }

    /// Resolve the mark at `at` on main as a key holder would, with the
    /// merged value framed as a cell record: a session's insert under R20.
    fn resolve(&self, at: u64) {
        let main = branch_key(&main_branch());
        let merged = self.derive(&main, at);
        let mark = self
            .marks()
            .into_iter()
            .find(|mark| mark.branch == main && mark.at == at)
            .unwrap();
        let some = |bytes: Vec<u8>| Value::Nullable(Some(Box::new(Value::Bytes(bytes))));
        let Some(Value::Uuid(table_id)) = self.mark_cell(at, "tableId") else {
            panic!("tableId")
        };
        let Some(Value::Uuid(column_id)) = self.mark_cell(at, "columnId") else {
            panic!("columnId")
        };
        block_on(self.core.insert(
            MERGE_RESOLUTIONS,
            BTreeMap::from([
                ("tableId".to_owned(), Value::Uuid(table_id)),
                ("branch".to_owned(), Value::Bytes(main)),
                ("rowId".to_owned(), Value::Uuid(row().0)),
                ("columnId".to_owned(), Value::Uuid(column_id)),
                ("at".to_owned(), Value::I64(at as i64)),
                ("role".to_owned(), Value::String("resolution".to_owned())),
                ("base".to_owned(), Value::Nullable(None)),
                ("held".to_owned(), Value::Nullable(None)),
                ("sent".to_owned(), Value::Nullable(None)),
                ("chain".to_owned(), Value::Nullable(None)),
                (
                    "inputs".to_owned(),
                    Value::Bytes(inputs_digest(&mark.base, &mark.held, &mark.sent, &[]).to_vec()),
                ),
                (
                    "kind".to_owned(),
                    Value::Nullable(Some(Box::new(Value::String("merged".to_owned())))),
                ),
                ("value".to_owned(), some(framed(&seal(merged.as_deref())))),
            ]),
            InsertOptions {
                identity: WriteIdentity::session(
                    AuthorSubject::for_test_bytes([0x50; 16]),
                    Default::default(),
                ),
                ..Default::default()
            },
        ))
        .unwrap();
    }

    fn mark_cell(&self, at: u64, name: &str) -> Option<Value> {
        let query = self
            .core
            .prepare_query(&Query::from(MERGE_RESOLUTIONS))
            .unwrap();
        block_on(self.core.all(&query, ReadOpts::default()))
            .unwrap()
            .into_iter()
            .find(|row| row.cell("at") == Some(Value::I64(at as i64)))
            .and_then(|row| row.cell(name))
    }

    /// A resolved mark's stored merged value.
    fn resolution(&self, key: &[u8], at: u64) -> Option<String> {
        let query = self
            .core
            .prepare_query(&Query::from(MERGE_RESOLUTIONS))
            .unwrap();
        let row = block_on(self.core.all(&query, ReadOpts::default()))
            .unwrap()
            .into_iter()
            .find(|row| {
                row.cell("role") == Some(Value::String("resolution".to_owned()))
                    && row.cell("at") == Some(Value::I64(at as i64))
                    && row.cell("branch") == Some(Value::Bytes(key.to_vec()))
            })
            .expect("the resolution");
        match row.cell("value") {
            Some(Value::Nullable(Some(inner))) => match *inner {
                Value::Bytes(bytes) => unseal(&bytes[FRAMING..]),
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        }
    }

    // ---- what a key holder derives (E2EE §5.7, "Effective value") ----

    /// The value a ref names, effective for an `Effective` ref.
    fn effective(&self, cell: &CellRef) -> Option<String> {
        let (key, seq) = match cell {
            CellRef::Sent(key, seq) => return self.sent(key, *seq),
            CellRef::Effective(key, seq) => (key, *seq),
        };
        match block_on(
            self.core
                .cell_origin_for_test("docs", row(), key, "body", seq),
        )
        .unwrap()
        {
            CellOrigin::Unmarked => self.sent(key, seq),
            CellOrigin::Stored(key, version) => self.sent(&key, version),
            CellOrigin::Pending(key, mark) => self.derive(&key, mark),
            CellOrigin::Resolved(key, mark) => {
                let stored = self.resolution(&key, mark);
                assert_eq!(
                    stored,
                    self.derive(&key, mark),
                    "the resolution is the merge"
                );
                stored
            }
            CellOrigin::Unknown => unreachable!("the authority knows every origin"),
        }
    }

    /// The effective value a view onto `target` shows: its head's current
    /// version's, or else its base's (main).
    fn effective_at(&self, target: &WriteTarget) -> Option<String> {
        let (key, seq) = match current_seq(&self.core, target) {
            Some(seq) => (target_key(target), seq),
            None => (
                branch_key(&main_branch()),
                current_seq(&self.core, &on_main()).expect("main holds the row"),
            ),
        };
        self.effective(&CellRef::Effective(key, seq))
    }

    fn stored(&self, cell: &CellRef) -> Option<Value> {
        block_on(
            self.core
                .stored_by_ref_for_test("docs", row(), "body", cell),
        )
        .unwrap()
    }

    fn sent(&self, key: &[u8], seq: u64) -> Option<String> {
        self.body.text(
            &self
                .stored(&CellRef::Sent(key.to_vec(), seq))
                .expect("a stored cell"),
        )
    }

    /// The merged value of the mark at `at` on branch `key`: plaintext
    /// Core's fold over the commit's writes of the cell.
    fn derive(&self, key: &[u8], at: u64) -> Option<String> {
        let mark = self
            .marks()
            .into_iter()
            .find(|mark| mark.branch == key && mark.at == at)
            .expect("the mark");
        let mut base = self.effective(&mark.base);
        let mut held = self.effective(&mark.held);
        let mut sent = mark.chain.clone();
        sent.push(self.effective(&mark.sent));
        for sent in sent {
            held = merge(
                format(self.strategy),
                base.as_deref(),
                held.as_deref(),
                sent.as_deref(),
            );
            base = sent;
        }
        held
    }
}

/// Plaintext Core's rule on decrypted values (E2EE §5.7, "The merge
/// function"): a NULL on either side stands as sent; otherwise a three-way
/// text merge, NULL base as "", the write as sent past the budget.
fn merge(
    format: jazz_text::TextFormat,
    base: Option<&str>,
    held: Option<&str>,
    sent: Option<&str>,
) -> Option<String> {
    let (Some(held), Some(sent)) = (held, sent) else {
        return sent.map(str::to_owned);
    };
    Some(
        jazz_text::try_merge3_within(
            format,
            base.unwrap_or(""),
            held,
            sent,
            jazz_text::MERGE_WORK_BUDGET,
        )
        .unwrap_or_else(|| sent.to_owned()),
    )
}

fn format(strategy: ColumnMergeStrategy) -> jazz_text::TextFormat {
    match strategy {
        ColumnMergeStrategy::Markdown => jazz_text::TextFormat::Markdown,
        ColumnMergeStrategy::Html => jazz_text::TextFormat::Html,
        _ => jazz_text::TextFormat::Plain,
    }
}

/// A merge decision, by cell and seq, with the chain's plaintexts.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Decision {
    row: RowUuid,
    branch: Vec<u8>,
    at: u64,
    base: CellRef,
    held: CellRef,
    sent: CellRef,
    chain: Vec<Option<String>>,
}

thread_local! {
    /// The marks and copy rows equivalence runs on this thread checked.
    static SEEN: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

/// Run `schedule` against both apps and check the three properties above.
/// Returns the decisions, for the schedule's own expectations.
fn equivalent(clients: usize, seed: &str, schedule: impl Fn(&Net)) -> Vec<Decision> {
    equivalent_in(ColumnMergeStrategy::Text, clients, seed, schedule)
}

/// [`equivalent`] for a `markdown` or `html` column too.
fn equivalent_in(
    strategy: ColumnMergeStrategy,
    clients: usize,
    seed: &str,
    schedule: impl Fn(&Net),
) -> Vec<Decision> {
    let plain = Net::with(Body::Plain, strategy, clients, seed);
    schedule(&plain);
    let sealed = Net::with(Body::Sealed, strategy, clients, seed);
    schedule(&sealed);

    // Seqs come from each authority's clock, so the two runs number their
    // versions differently: compare each version by its rank in the row's
    // history instead.
    let decided = plain.ranked(plain.decisions());
    let marks = sealed.ranked(sealed.marks());
    SEEN.with(|seen| {
        let (m, c) = seen.get();
        seen.set((m + marks.len(), c + sealed.copies().len()));
    });
    assert_eq!(
        marks, decided,
        "a mark exactly where plaintext Core decided to merge, naming what it read"
    );
    assert_eq!(
        sealed.ranked(sealed.decisions()),
        marks,
        "every encrypted decision is a mark"
    );

    for target in [on_main(), live_draft()] {
        let expected = plain.read(&plain.core, &target);
        assert_eq!(
            sealed.effective_at(&target),
            expected,
            "the derived value through {target:?}"
        );
    }
    // History is the writes as sent: the encrypted authority's stored value
    // is the last write's ciphertext, never a merge (INV-E2EE-MERGE-2).
    for mark in &sealed.marks() {
        assert!(
            sealed.stored(&mark.sent).is_some(),
            "the version a mark names stores its value as sent"
        );
    }
    decided
}

fn branch_key(branch: &BranchSelector) -> Vec<u8> {
    jazz::db::branch_key_for_test(branch)
}

fn target_key(target: &WriteTarget) -> Vec<u8> {
    match target {
        WriteTarget::BranchView { head, .. } => branch_key(head),
        WriteTarget::Root => Vec::new(),
    }
}

/// The seq of the row's version on the head of `target`, if it has one.
fn current_seq(core: &Db, target: &WriteTarget) -> Option<u64> {
    let head = match target {
        WriteTarget::BranchView { head, .. } => Some(head),
        WriteTarget::Root => None,
    };
    core.write_conflicts("docs", row(), head)
        .unwrap()
        .last()
        .map(|write| write.seq)
}

// ---- schedules ----

/// Nothing concurrent: every write takes the fast path, and there is no
/// mark (E2EE §5.7, "Fast path").
#[test]
fn the_fast_path_writes_no_mark() {
    let decided = equivalent(2, "The cat sat.", |net| {
        net.write(0, on_main(), Some("The black cat sat."), None);
        net.sync(&[0, 1]);
        net.write(1, on_main(), Some("The black cat slept."), None);
        net.sync(&[0, 1]);
        // A concurrent write to another column is not a merge.
        net.write(0, on_main(), None, Some("alice"));
        net.write(1, on_main(), Some("The black cat slept!"), None);
        net.sync(&[0]);
        net.sync(&[1]);
    });
    assert_eq!(decided, []);
}

/// Two concurrent edits of the text: the later one merges.
#[test]
fn concurrent_edits_mark_where_plaintext_merges() {
    for (strategy, seed, alice, bob) in [
        (
            ColumnMergeStrategy::Markdown,
            "Some *text* here.",
            "Some *text* here, [linked](http://x).",
            "Some **text** here.",
        ),
        (
            ColumnMergeStrategy::Html,
            "<p>The cat sat.</p>",
            "<p>The <i>black</i> cat sat.</p>",
            "<p>The cat sat &amp; slept.",
        ),
    ] {
        let decided = equivalent_in(strategy, 2, seed, |net| {
            net.write(0, on_main(), Some(alice), None);
            net.write(1, on_main(), Some(bob), None);
            net.sync(&[0]);
            net.sync(&[1]);
        });
        assert_eq!(decided.len(), 1, "{strategy:?}");
    }
    let decided = equivalent(2, "The cat sat.", |net| {
        net.write(0, on_main(), Some("The black cat sat."), None);
        net.write(1, on_main(), Some("The cat slept."), None);
        net.sync(&[0]);
        net.sync(&[1]);
    });
    assert_eq!(decided.len(), 1);
    let mark = &decided[0];
    assert!(
        matches!(mark.base, CellRef::Effective(_, 0)),
        "the seed: {mark:?}"
    );
    assert_eq!(mark.sent, CellRef::Sent(mark.branch.clone(), mark.at));
}

/// An offline chain merges each write over what its writer saw: the first
/// over the version it was built on, the next over the first as sent.
#[test]
fn an_offline_chain_marks_each_write_over_what_its_writer_saw() {
    let decided = equivalent(2, "Hello", |net| {
        net.write(0, on_main(), Some("Hello world"), None);
        net.write(0, on_main(), None, Some("left alone"));
        net.write(0, on_main(), Some("Hello big world"), None);
        net.write(1, on_main(), Some("Hello!"), None);
        net.sync(&[1]);
        net.write(1, on_main(), Some("Hi! Hello!"), None);
        net.sync(&[1]);
        net.sync(&[0, 1]);
    });
    assert_eq!(decided.len(), 2, "{decided:#?}");
    assert!(matches!(decided[0].base, CellRef::Effective(..)));
    assert_eq!(
        decided[1].base,
        CellRef::Sent(decided[0].branch.clone(), decided[0].at),
        "the chain's later write merges over the earlier one as sent"
    );
}

/// Two writes of the text in one commit: plaintext Core folds the second
/// over the first as sent, so the mark keeps what the first sent.
#[test]
fn a_commit_writing_the_text_twice_keeps_its_first_value_in_the_mark() {
    let decided = equivalent(2, "one two", |net| {
        net.write_twice(0, "one two three", "one two three four");
        net.write(1, on_main(), Some("zero one two"), None);
        net.sync(&[1]);
        net.sync(&[0, 1]);
    });
    assert_eq!(decided.len(), 1, "{decided:#?}");
    assert_eq!(decided[0].chain, [Some("one two three".to_owned())]);
}

/// Concurrent first edits through a live branch view: the first copy is
/// built on the very version it lands over, so it stands as sent; the
/// second lands over the first's head version and merges over the base
/// branch's version both copied, which the mark names on the base branch.
#[test]
fn concurrent_first_copies_through_a_live_view_mark_over_the_base_branch() {
    for (strategy, seed, alice, bob) in [
        (
            ColumnMergeStrategy::Text,
            "alpha omega",
            "alpha alice omega",
            "alpha omega bob",
        ),
        (
            ColumnMergeStrategy::Markdown,
            "# alpha\n\n- omega",
            "# alpha **alice**\n\n- omega",
            "# alpha\n\n- omega\n- bob",
        ),
        (
            ColumnMergeStrategy::Html,
            "<p>alpha</p><p>omega</p>",
            "<p>alpha <b>alice</b></p><p>omega</p>",
            "<p>alpha</p><p>omega &amp; bob</p>",
        ),
    ] {
        let decided = equivalent_in(strategy, 2, seed, |net| {
            net.write(0, live_draft(), Some(alice), None);
            net.write(1, live_draft(), Some(bob), None);
            net.sync(&[0]);
            net.sync(&[1]);
        });
        // Alice's copy was built on the very version it lands over: no mark.
        assert_eq!(decided.len(), 1, "{strategy:?}: {decided:#?}");
        let main = branch_key(&main_branch());
        assert!(
            matches!(&decided[0].base, CellRef::Effective(key, _) if *key == main),
            "{decided:#?}"
        );
        assert_eq!(decided[0].branch, branch_key(&draft()));
    }
}

/// Bob saves the draft's first text twice before he hears of alice's: his
/// second save is built on his copy, which merged over hers, so it merges
/// too, over the text his copy sent.
#[test]
fn a_save_over_a_merged_first_copy_marks_over_what_the_copy_sent() {
    let decided = equivalent(2, "alpha omega", |net| {
        net.write(0, live_draft(), Some("alpha alice omega"), None);
        net.write(1, live_draft(), Some("alpha omega bob"), None);
        net.write(1, live_draft(), Some("alpha omega bob again"), None);
        net.sync(&[0]);
        net.sync(&[1]);
    });
    let [copy, again] = &decided[..] else {
        panic!("{decided:#?}");
    };
    assert_eq!(again.base, copy.sent, "{decided:#?}");
}

/// A first copy through a live view after the base moved: the copy merges
/// the base's newer edit, as plaintext Core does.
#[test]
fn a_copy_over_a_moved_live_base_marks_over_the_version_it_copied() {
    equivalent(2, "alpha omega", |net| {
        net.write(0, live_draft(), Some("alpha alice omega"), None);
        net.write(1, on_main(), Some("alpha omega main"), None);
        net.sync(&[1]);
        net.sync(&[0, 1]);
    });
}

/// Through a view frozen at a capture: a first copy stands on the cut (no
/// mark); a second, concurrent one merges over the cut version.
#[test]
fn copies_through_a_frozen_view_mark_over_the_cut() {
    equivalent(2, "alpha omega", |net| {
        let frozen = WriteTarget::BranchView {
            head: draft(),
            base: Some(BranchViewBase::Snapshot {
                branch: main_branch(),
                snapshot: block_on(net.core.capture_snapshot()).unwrap(),
            }),
        };
        net.write(1, on_main(), Some("alpha main omega"), None);
        net.sync(&[1]);
        net.write(0, frozen.clone(), Some("alpha alice omega"), None);
        net.write(1, frozen, Some("alpha omega bob"), None);
        net.sync(&[0]);
        net.sync(&[1]);
    });
}

/// `editedFrom` through a branch view applies to the value the view shows
/// and is decided as any write of the column.
#[test]
fn text_edits_through_a_branch_view_are_decided_as_writes() {
    equivalent(2, "alpha omega", |net| {
        net.text_edit(0, live_draft(), "alpha alice omega", "alpha omega");
        net.text_edit(1, live_draft(), "alpha omega bob", "alpha omega");
        net.sync(&[0]);
        net.sync(&[1]);
        net.text_edit(
            0,
            live_draft(),
            "ALPHA alice omega bob",
            "alpha alice omega bob",
        );
        net.sync(&[0, 1]);
    });
}

/// A write that got a mark is stored exactly as its writer sent it, so its
/// fate can name it as written and the writer fetches nothing whole (SPEC 8
/// §8.3, `INV-SYNC-53`); a plaintext merge changes the value, and the row
/// ships instead. Only an offline chain's later link can be as written and
/// merged: its row's version before it is its own earlier link.
#[test]
fn a_marked_write_stays_as_written() {
    for body in [Body::Plain, Body::Sealed] {
        let net = Net::new(body, 2, "The cat sat.");
        net.write(0, on_main(), Some("The black cat sat."), None);
        net.write(1, on_main(), Some("The cat sat down."), None);
        net.sync(&[0]);
        // Bob's first link lands (missing Alice's edit); before he hears
        // of it, he writes again over it.
        block_on(net.clients[1].tick()).unwrap();
        block_on(net.core.tick()).unwrap();
        net.write(1, on_main(), Some("The cat sat down here."), None);
        net.sync(&[1]);
        let (fates, whole) = net.as_written(1);
        let expected = match body {
            Body::Plain => vec![0, 0],
            Body::Sealed => vec![0, 1],
        };
        assert_eq!(fates, expected, "{body:?}");
        assert_eq!(whole, 0, "{body:?}");
        let marks = match body {
            Body::Plain => net.decisions(),
            Body::Sealed => net.marks(),
        };
        assert_eq!(marks.len(), 2, "{body:?}: both links merge");
        assert_eq!(
            net.read(&net.clients[1], &on_main()).as_deref(),
            Some(match body {
                Body::Plain => "The black cat sat down here.",
                // Until clients derive (step 7), the writer holds its write.
                Body::Sealed => "The cat sat down here.",
            }),
            "{body:?}"
        );
    }
}

/// A chain that ends at a blind link (a write over no image of the row)
/// saw nothing before it: a version below it is not missed, so a later
/// link takes the fast path where the whole-row read merged (SPEC 4
/// §4.3). That merge could only give the write back as sent.
#[test]
fn a_chain_ending_at_a_blind_link_takes_the_fast_path() {
    equivalent(2, "The cat sat.", |net| {
        // Carol has never seen the row: her upsert is blind.
        let carol = net.bare_client(0x5c);
        // Connected, but subscribed to nothing: she holds no image of it.
        net.connect(&carol, AuthorSubject::for_test_bytes([0x5c; 16]));
        for _ in 0..4 {
            block_on(carol.tick()).unwrap();
            block_on(net.core.tick()).unwrap();
        }
        net.write(1, on_main(), Some("The cat slept."), None);
        net.sync(&[1]);
        block_on(carol.upsert(
            "docs",
            row(),
            net.cells(Some("A dog sat."), Some("t")),
            jazz::db::UpsertOptions {
                target: on_main(),
                ..Default::default()
            },
        ))
        .unwrap();
        block_on(carol.update(
            "docs",
            row(),
            net.cells(Some("A dog sat down."), None),
            UpdateOptions {
                target: on_main(),
                ..Default::default()
            },
        ))
        .unwrap();
        for _ in 0..12 {
            block_on(carol.tick()).unwrap();
            block_on(net.core.tick()).unwrap();
        }
        assert!(
            net.core.blind_link_fast_paths_for_test() > 0,
            "the whole-row read would have merged here"
        );
    });
}

/// Only the authority decides: a session's merging write through a relay
/// gets its mark in the authority's store, and none in the relay's (E2EE
/// §5.7, "Relays and shards"), on a branch too.
#[test]
fn a_relay_records_no_mark() {
    let net = Net::new(Body::Sealed, 1, "alpha omega");
    let relay_author = AuthorSubject::for_test_bytes([0x70; 16]);
    let relay = net.bare_client(0x70);
    net.connect(&relay, relay_author);
    let tab = net.bare_client(0x71);
    block_on(tab.set_non_durable_client());
    link(&relay, &tab, relay_author);
    let both = |tab: &Db| {
        for _ in 0..12 {
            block_on(tab.tick()).unwrap();
            block_on(relay.tick()).unwrap();
            block_on(net.core.tick()).unwrap();
        }
    };
    let frozen = WriteTarget::BranchView {
        head: draft(),
        base: Some(BranchViewBase::Snapshot {
            branch: main_branch(),
            snapshot: block_on(net.core.capture_snapshot()).unwrap(),
        }),
    };
    for target in [on_main(), frozen.clone()] {
        let query = tab
            .prepare_query(&Query::from("docs").filter(eq(col("id"), lit(row().0))))
            .unwrap();
        // The frozen view needs the authority's state at its cut first.
        both(&tab);
        std::mem::forget(
            block_on(tab.subscribe(
                &query,
                ReadOpts {
                    tier: ReadTier::Remote,
                    ..view_of(&target)
                },
            ))
            .unwrap(),
        );
    }
    both(&tab);
    // The tab edits main and copies into the draft over the cut, each
    // concurrently with the client.
    block_on(tab.update(
        "docs",
        row(),
        net.cells(Some("alpha omega tab"), None),
        UpdateOptions {
            target: on_main(),
            ..Default::default()
        },
    ))
    .unwrap();
    net.write(0, on_main(), Some("alpha client omega"), None);
    net.write(0, frozen.clone(), Some("alpha draft omega"), None);
    net.sync(&[0]);
    block_on(tab.update(
        "docs",
        row(),
        net.cells(Some("alpha omega draft tab"), None),
        UpdateOptions {
            target: frozen,
            ..Default::default()
        },
    ))
    .unwrap();
    // The relay hears of the client's writes before the tab's arrive, so
    // the tab's copy lands on the relay over the client's head version:
    // where the authority decides a merge.
    for _ in 0..6 {
        block_on(relay.tick()).unwrap();
        block_on(net.core.tick()).unwrap();
    }
    both(&tab);
    assert_eq!(net.marks().len(), 2, "the authority marks both");
    assert_eq!(
        relay.merge_decisions_for_test(),
        [],
        "the relay decides nothing"
    );
    let held = block_on(
        relay.all(
            &relay
                .prepare_query(&Query::from(MERGE_RESOLUTIONS))
                .unwrap(),
            ReadOpts {
                tier: ReadTier::LocalOnly,
                ..Default::default()
            },
        ),
    )
    .unwrap();
    // It holds the authority's marks, received with the rows they target
    // (SPEC 8 §8.13), and records none of its own.
    let mut held: Vec<u64> = held
        .iter()
        .map(|row| match row.cell("at") {
            Some(Value::I64(at)) => at as u64,
            other => panic!("at: {other:?}"),
        })
        .collect();
    held.sort_unstable();
    let marks: Vec<u64> = net.marks().iter().map(|mark| mark.at).collect();
    assert_eq!(held, marks, "the relay holds exactly the authority's marks");
}

/// A large document written twice in one commit: the mark's chain is
/// chunked like any large cell, never kept inline in the row.
#[test]
fn a_chain_of_large_values_is_chunked() {
    let large = |seed: char| -> String { (0..40_000).map(|i| format!("{seed}{i} ")).collect() };
    let (first, second) = (large('a'), large('b'));
    let first = format!("{first}end");
    let second = format!("{first} {second}");
    let decided = equivalent(2, "start", |net| {
        net.write_twice(0, &first, &second);
        net.write(1, on_main(), Some("start here"), None);
        net.sync(&[1]);
        net.sync(&[0, 1]);
    });
    assert_eq!(decided.len(), 1);
    assert_eq!(decided[0].chain, [Some(first.clone())]);
    let net = Net::new(Body::Sealed, 2, "start");
    net.write_twice(0, &first, &second);
    net.write(1, on_main(), Some("start here"), None);
    net.sync(&[1]);
    net.sync(&[0, 1]);
    let marks = block_on(
        net.core.all(
            &net.core
                .prepare_query(&Query::from(MERGE_RESOLUTIONS))
                .unwrap(),
            ReadOpts::default(),
        ),
    )
    .unwrap();
    assert_eq!(marks.len(), 1);
    let inline = net
        .core
        .stored_bytes_for_test(MERGE_RESOLUTIONS, marks[0].row_uuid(), "chain")
        .unwrap();
    assert!(inline < 1024, "the chain is stored inline: {inline} bytes");
}

/// A write of another column through a branch view copies a body whose
/// base-branch version has a mark: the copy carries the base's cell as
/// stored, so Core records a copy row naming that version, and the cell's
/// effective value is the base's (E2EE §5.7, "Inherited cells"). Through a
/// live and a frozen view, with the mark pending and resolved.
#[test]
fn a_copy_of_an_unauthored_marked_cell_derives_from_the_base_branch() {
    for (frozen, resolved) in [(false, false), (false, true), (true, false), (true, true)] {
        let copied = std::cell::Cell::new(0);
        equivalent(2, "the cat sat", |net| {
            net.write(0, on_main(), Some("the black cat sat"), None);
            net.write(1, on_main(), Some("the cat sat down"), None);
            net.sync(&[0]);
            net.sync(&[1]);
            net.sync(&[0, 1]);
            if resolved && net.body == Body::Sealed {
                net.resolve(net.marks()[0].at);
            }
            let view = if frozen {
                let cut = block_on(net.core.capture_snapshot()).unwrap();
                // Main moves past the cut: the frozen copy still carries
                // the marked version.
                net.write(1, on_main(), Some("the cat sat down here"), Some("later"));
                net.sync(&[0, 1]);
                WriteTarget::BranchView {
                    head: draft(),
                    base: Some(BranchViewBase::Snapshot {
                        branch: main_branch(),
                        snapshot: cut,
                    }),
                }
            } else {
                live_draft()
            };
            net.write(0, view, None, Some("x"));
            net.sync(&[0, 1]);
            if net.body == Body::Sealed {
                let copies = net.copies();
                copied.set(copies.len());
                let marked = net.marks()[0].at;
                assert!(
                    matches!(&copies[..], [(key, _, CellRef::Effective(from, at))]
                        if *key == branch_key(&draft())
                            && *from == branch_key(&main_branch())
                            && *at == marked),
                    "{copies:?}"
                );
            }
        });
        assert_eq!(copied.get(), 1, "frozen: {frozen}, resolved: {resolved}");
    }
}

/// The base mark resolves only after the copy: the copy's cell follows it
/// (the resolution lands on the base, where the copy row points), through
/// a live and a frozen view. Then the head writes the cell itself: its
/// origin is the head's own version, and the copy row is no longer
/// followed.
#[test]
fn a_copy_follows_a_later_resolution_until_the_head_writes_the_cell() {
    for frozen in [false, true] {
        equivalent(2, "the cat sat", |net| {
            net.write(0, on_main(), Some("the black cat sat"), None);
            net.write(1, on_main(), Some("the cat sat down"), None);
            net.sync(&[0]);
            net.sync(&[1]);
            net.sync(&[0, 1]);
            let view = if frozen {
                WriteTarget::BranchView {
                    head: draft(),
                    base: Some(BranchViewBase::Snapshot {
                        branch: main_branch(),
                        snapshot: block_on(net.core.capture_snapshot()).unwrap(),
                    }),
                }
            } else {
                live_draft()
            };
            net.write(0, view.clone(), None, Some("x"));
            net.sync(&[0, 1]);
            let then_write = |net: &Net| {
                net.write(
                    0,
                    view.clone(),
                    Some("the black cat sat down, in the draft"),
                    None,
                );
                net.sync(&[0, 1]);
            };
            if net.body != Body::Sealed {
                then_write(net);
                return;
            }
            let draft_key = branch_key(&draft());
            let main = branch_key(&main_branch());
            let mark = net.marks()[0].at;
            let copy = current_seq(&net.core, &live_draft()).unwrap();
            let origin = |image| {
                block_on(
                    net.core
                        .cell_origin_for_test("docs", row(), &draft_key, "body", image),
                )
                .unwrap()
            };
            assert_eq!(origin(copy), CellOrigin::Pending(main.clone(), mark));
            net.resolve(mark);
            assert_eq!(origin(copy), CellOrigin::Resolved(main.clone(), mark));
            assert_eq!(
                net.effective_at(&live_draft()),
                net.derive(&main, mark),
                "frozen: {frozen}"
            );
            // The head writes the cell: its own version is the origin.
            then_write(net);
            let written = current_seq(&net.core, &live_draft()).unwrap();
            assert_eq!(
                origin(written),
                CellOrigin::Stored(draft_key.clone(), written)
            );
        });
    }
}

/// One commit copies the row into the draft (writing its title) and then
/// writes its body there: the body write holds the copied cell, so it
/// merges with main's pending mark as plaintext Core merges with main's
/// value, and the copy row is not recorded for a cell the commit authors.
#[test]
fn a_commit_that_copies_then_writes_the_cell_merges_over_the_copy() {
    let decided = equivalent(3, "the cat sat", |net| {
        net.write(1, on_main(), Some("the black cat sat"), None);
        net.write(2, on_main(), Some("the cat sat down"), None);
        net.sync(&[1]);
        net.sync(&[2]);
        net.sync(&[1, 2]);
        let tx = block_on(net.clients[0].mergeable_tx()).unwrap();
        for (body, title) in [(None, Some("x")), (Some("the cat sat on a mat"), None)] {
            block_on(tx.update(
                "docs",
                row(),
                net.cells(body, title),
                UpdateOptions {
                    target: live_draft(),
                    ..Default::default()
                },
            ))
            .unwrap();
        }
        block_on(tx.commit()).unwrap();
        net.sync(&[0, 1, 2]);
        if net.body == Body::Sealed {
            assert_eq!(net.copies(), [], "the commit authors the cell");
        }
    });
    assert_eq!(
        decided.len(),
        2,
        "main's merge and the draft's: {decided:#?}"
    );
}

/// The authority's own write through a view (a trusted backend's) copies
/// too, and records its copy row in its own commit.
#[test]
fn the_authority_s_own_copy_records_a_copy_row() {
    let copied = std::cell::Cell::new(0);
    equivalent(2, "the cat sat", |net| {
        net.write(0, on_main(), Some("the black cat sat"), None);
        net.write(1, on_main(), Some("the cat sat down"), None);
        net.sync(&[0]);
        net.sync(&[1]);
        block_on(net.core.update(
            "docs",
            row(),
            net.cells(None, Some("backend")),
            UpdateOptions {
                target: live_draft(),
                ..Default::default()
            },
        ))
        .unwrap();
        net.sync(&[0, 1]);
        if net.body == Body::Sealed {
            copied.set(net.copies().len());
        }
    });
    assert_eq!(copied.get(), 1);
}

/// SPEC 8 §8.4: a draft row whose body is inherited from a pending main
/// cell ships to a draft reader with its annotation (the origin on main),
/// its own copy row and main's mark: a relay or replica holds the evidence
/// that the cell is marked even without the annotation.
#[test]
fn an_inherited_cell_ships_with_its_copy_row_and_the_base_mark() {
    let net = Net::new(Body::Sealed, 2, "the cat sat");
    net.write(0, on_main(), Some("the black cat sat"), None);
    net.write(1, on_main(), Some("the cat sat down"), None);
    net.sync(&[0]);
    net.sync(&[1]);
    let mark = net.marks().last().unwrap().at;
    block_on(net.core.update(
        "docs",
        row(),
        net.cells(None, Some("backend")),
        UpdateOptions {
            target: live_draft(),
            ..Default::default()
        },
    ))
    .unwrap();
    net.sync(&[0, 1]);
    let (head, at, _) = net.copies().pop().expect("a copy row");
    assert_eq!(head, branch_key(&draft()));
    let merges = net.core.stored_column_for_test(MERGE_RESOLUTIONS, "id").0;
    let received = net.logs[0].1.borrow();
    let carried = received.iter().any(|message| {
        let SyncMessage::Rows {
            images,
            merges: annotations,
            ..
        } = message
        else {
            return false;
        };
        let roles: Vec<Option<jazz::db::SyncCell>> = images
            .iter()
            .filter(|image| image.table == merges)
            .map(|image| {
                image
                    .cells
                    .iter()
                    .find(|(name, _)| name.starts_with("role"))
                    .map(|(_, cell)| cell.clone())
            })
            .collect();
        annotations.iter().any(|annotation| {
            annotation.key == head
                && annotation.at == at
                && annotation.origin == CellOrigin::Pending(branch_key(&main_branch()), mark)
        }) && roles.contains(&Some(jazz::db::SyncCell::Text(b"copy".to_vec())))
            && roles.contains(&Some(jazz::db::SyncCell::Text(b"mark".to_vec())))
    });
    assert!(carried, "{received:#?}");
}

/// A copy of a cell whose origin has no mark needs nothing: no copy row.
#[test]
fn a_copy_of_an_unmarked_cell_records_nothing() {
    let net = Net::new(Body::Sealed, 2, "the cat sat");
    net.write(0, on_main(), Some("the black cat sat"), None);
    net.sync(&[0, 1]);
    net.write(1, live_draft(), None, Some("x"));
    net.sync(&[0, 1]);
    assert_eq!(net.copies(), []);
    assert_eq!(net.marks(), []);
}

/// Rows without marks cost one lookup and no history read to tell; a cell
/// with a mark reads only the versions written since it.
#[test]
fn an_unmarked_cell_costs_one_lookup_and_no_history_read() {
    let net = Net::new(Body::Sealed, 2, "The cat sat.");
    let main = branch_key(&main_branch());
    let before = net.core.origin_costs_for_test();
    assert_eq!(
        block_on(
            net.core
                .cell_origin_for_test("docs", row(), &main, "body", 1)
        )
        .unwrap(),
        CellOrigin::Unmarked
    );
    let after = net.core.origin_costs_for_test();
    assert_eq!((after.0 - before.0, after.1 - before.1), (1, 0));

    net.write(0, on_main(), Some("The black cat sat."), None);
    net.write(1, on_main(), Some("The cat slept."), None);
    net.sync(&[0]);
    net.sync(&[1]);
    let marked = net.marks()[0].at;
    for _ in 0..5 {
        net.write(0, on_main(), None, Some("t"));
        net.sync(&[0, 1]);
    }
    let image = current_seq(&net.core, &on_main()).unwrap();
    let before = net.core.origin_costs_for_test();
    assert_eq!(
        block_on(
            net.core
                .cell_origin_for_test("docs", row(), &main, "body", image)
        )
        .unwrap(),
        CellOrigin::Pending(main.clone(), marked)
    );
    let after = net.core.origin_costs_for_test();
    assert_eq!(
        (after.0 - before.0, after.1 - before.1),
        (1, 5),
        "one lookup, then the five versions written since the mark"
    );
    // A write of the column after the mark ends the walk there.
    net.write(0, on_main(), Some("The black cat slept!"), None);
    net.sync(&[0, 1]);
    let written = current_seq(&net.core, &on_main()).unwrap();
    assert_eq!(
        block_on(
            net.core
                .cell_origin_for_test("docs", row(), &main, "body", written)
        )
        .unwrap(),
        CellOrigin::Stored(main.clone(), written)
    );
}

/// Core cannot see a NULL in an encrypted cell, so it marks where plaintext
/// Core would have declined for a NULL; the client's rule gives the value
/// as sent (E2EE §5.7, "The merge function", rule 1).
#[test]
fn a_null_sent_over_a_concurrent_edit_marks_and_derives_as_sent() {
    let net = Net::new(Body::Sealed, 2, "The cat sat.");
    net.write(0, on_main(), Some("The black cat sat."), None);
    block_on(net.clients[1].update(
        "docs",
        row(),
        BTreeMap::from([("body".to_owned(), Value::Bytes(seal(None)))]),
        UpdateOptions {
            target: on_main(),
            ..Default::default()
        },
    ))
    .unwrap();
    net.sync(&[0]);
    net.sync(&[1]);
    let marks = net.marks();
    assert_eq!(marks.len(), 1);
    let main = branch_key(&main_branch());
    assert_eq!(net.derive(&main, marks[0].at), None, "the NULL stands");

    // A write that missed the NULL merges over it as held: it stands as
    // sent.
    net.write(0, on_main(), Some("fresh"), None);
    net.sync(&[0]);
    let marks = net.marks();
    assert_eq!(marks.len(), 2);
    assert_eq!(net.derive(&main, marks[1].at).as_deref(), Some("fresh"));
}

/// Randomized schedules of three clients on main, through a live view and
/// through a frozen one (cut after the seed): body, title and both, a cell
/// written twice in one commit, and partial syncs, on each strategy. Each
/// must be equivalent (above). `MARKS_RANDOM_N` / `MARKS_RANDOM_START` run
/// more seeds.
#[test]
fn randomized_schedules_are_equivalent() {
    fn schedule(seed: u64) -> impl Fn(&Net) {
        move |net: &Net| {
            let mut s = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut next = |n: u64| {
                s ^= s << 13;
                s ^= s >> 7;
                s ^= s << 17;
                s % n
            };
            const WORDS: &[&str] = &[
                "the", "cat", "sat", "on", "a", "mat", "and", "slept", "dog", "ran",
            ];
            let text = |next: &mut dyn FnMut(u64) -> u64| -> String {
                let len = 2 + next(6);
                (0..len)
                    .map(|_| WORDS[next(WORDS.len() as u64) as usize])
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            let frozen = WriteTarget::BranchView {
                head: draft(),
                base: Some(BranchViewBase::Snapshot {
                    branch: main_branch(),
                    snapshot: block_on(net.core.capture_snapshot()).unwrap(),
                }),
            };
            let clients = net.clients.len();
            for step in 0..14 {
                let i = next(clients as u64) as usize;
                // Main alone first, so a view's first write (a copy) often
                // finds a mark on main.
                let (target, view) = match next(4) {
                    _ if step < 7 => (on_main(), false),
                    0 => (live_draft(), true),
                    1 => (frozen.clone(), true),
                    _ => (on_main(), false),
                };
                // Through a view, a title-only write half the time: a copy
                // of the body it carries unauthored.
                let op = match next(10) {
                    _ if view && next(2) == 0 => 5,
                    op => op,
                };
                match op {
                    0..=4 => net.write(i, target, Some(&text(&mut next)), None),
                    5 => net.write(i, target, None, Some(&next(100).to_string())),
                    6 => {
                        let body = text(&mut next);
                        net.write(i, target, Some(&body), Some(&next(100).to_string()));
                    }
                    7 if view => {
                        // One commit through the view: the title (a copy,
                        // when the draft has no version yet), then the body.
                        let body = text(&mut next);
                        let title = next(100).to_string();
                        net.write_pair(i, target, [(None, Some(&title)), (Some(&body), None)]);
                    }
                    7 => {
                        let (first, second) = (text(&mut next), text(&mut next));
                        net.write_twice(i, &first, &second);
                    }
                    _ => {
                        let online: Vec<usize> = (0..clients).filter(|_| next(2) == 0).collect();
                        net.sync(&online);
                    }
                }
            }
            let all: Vec<usize> = (0..clients).collect();
            net.sync(&all);
            net.sync(&all);
        }
    }
    let var = |name: &str, default: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    };
    let (n, start) = (var("MARKS_RANDOM_N", 24), var("MARKS_RANDOM_START", 1));
    SEEN.with(|seen| seen.set((0, 0)));
    for seed in start..start + n {
        let strategy = match seed % 3 {
            0 => ColumnMergeStrategy::Markdown,
            1 => ColumnMergeStrategy::Text,
            _ => ColumnMergeStrategy::Html,
        };
        let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            equivalent_in(strategy, 3, "the cat sat", schedule(seed));
        }));
        if let Err(panic) = run {
            eprintln!("seed {seed} ({strategy:?}) diverged");
            std::panic::resume_unwind(panic);
        }
    }
    let (marks, copies) = SEEN.with(|seen| seen.get());
    eprintln!("{n} schedules: {marks} marks, {copies} copy rows");
    assert!(
        marks > 0 && copies > 0,
        "the schedules exercise marks and copies"
    );
}

/// E2EE §5.7, "Inherited cells": deleting an inherited row through a branch
/// view copies it into the head as a tombstone carrying the base version's
/// cells as stored, so an encrypted text cell whose origin on the base is
/// a mark records a copy row, as an update's copy does.
#[test]
fn a_delete_through_a_live_view_records_a_copy_row() {
    // The sealed app alone: through the draft view the row then reads
    // deleted, which the equivalence helper's own derivation does not model.
    let net = Net::with(Body::Sealed, ColumnMergeStrategy::Text, 2, "the cat sat");
    net.write(0, on_main(), Some("the black cat sat"), None);
    net.write(1, on_main(), Some("the cat sat down"), None);
    net.sync(&[0]);
    net.sync(&[1]);
    net.sync(&[0, 1]);
    assert!(net.copies().is_empty());
    block_on(net.clients[0].delete(
        "docs",
        row(),
        jazz::db::DeleteOptions {
            target: live_draft(),
            ..Default::default()
        },
    ))
    .unwrap();
    net.sync(&[0, 1]);
    let copies = net.copies();
    let marked = net.marks()[0].at;
    assert!(
        matches!(&copies[..], [(key, _, CellRef::Effective(from, at))]
            if *key == branch_key(&draft())
                && *from == branch_key(&main_branch())
                && *at == marked),
        "{copies:?}"
    );
}
