//! Core accepts and refuses resolution rows of `__e2ee_merge_resolutions`
//! exactly as R20 says (E2EE protocol §1.3, R20, §5.7;
//! `INV-E2EE-MERGE-4`, `-5`).
//!
//! The app: `docs`, whose `body` is an encrypted text column (its stored
//! `bytes` with the `text` strategy), readable by its owner (alice), its
//! coeditor (bob) and its reader (carol), and updatable by alice and bob.
//! Alice and bob edit `body` concurrently, so the authority records marks;
//! then sessions insert resolutions, directly at the authority or through
//! sync, and the authority accepts or refuses them:
//!
//! ```text
//!   alice ──edit──► core          bob (offline) ──edit──► core ──► mark at S
//!   alice ──resolution(S)──► core ──R20──► accepted, or refused:
//! ```
//!
//! ```text
//!   1. authorization-denied   the target's update policy, first
//!   2. no-such-pending        no mark at the cell and seq
//!   3. already-resolved       the first resolution stands
//!   4. stale-inputs           the digest is not the mark's
//!   5. malformed              framing only
//! ```

use jazz_types::legacy_test_future::ResultFutureExt;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::{
    Acting, CellOrigin, Db, DbConfig, DbIdentity, Error, InsertOptions, Outcome, ReadOpts,
    ReadTier, Reason, SyncMessage, Transport, TransportError, UpdateOptions, WireError, WireKind,
    WireOp, WireTarget, WireWrite, WriteIdentity, block_on,
    shard::{CommitRef, Held, HeldRow},
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::time::TxTime;
use jazz::tools::deployment::artifact::system_tables::{
    MERGE_RESOLUTIONS, merge_resolutions_table,
};
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, PolicyExpr, RowDescriptor, Schema,
    TableName, TablePolicies, TableSchema,
};
use jazz::tx::TxId;

use crate::common::{compile_schema, session_eq};

// ---- people ----

/// Alice owns the doc, Bob coedits it, Carol only reads it, and Mallory may
/// not even read it.
const ALICE: u8 = 0x51;
const BOB: u8 = 0x52;
const CAROL: u8 = 0x53;
const MALLORY: u8 = 0x54;

fn author(who: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([who; 16])
}

fn account(who: u8) -> Value {
    Value::Uuid(author(who).account_id().expect("a test account").0)
}

fn session(who: u8) -> WriteIdentity {
    WriteIdentity::session(author(who), Default::default())
}

// ---- the app ----

/// The stand-in for a cell cipher: `S` and the plaintext XORed with a
/// constant. Core never looks.
fn seal(text: &str) -> Vec<u8> {
    std::iter::once(b'S')
        .chain(text.bytes().map(|b| b ^ 0x5a))
        .collect()
}

/// `bytes` framed as a cell record (E2EE_CRYPTO_FORMAT, "Cell record,
/// version 1"): the record header, an epoch and a `test` envelope holding
/// them. Framing is all Core checks.
fn framed(bytes: &[u8]) -> Vec<u8> {
    let mut out = b"JE2E\x01\x15jazz.e2ee.cell-record\x00\x00\x00\x01".to_vec();
    out.extend_from_slice(b"00000000-0000-4000-8000-000000000000");
    out.extend_from_slice(b"JE2E\x01\x04test\x00\x00\x00\x01");
    out.extend_from_slice(bytes);
    out
}

fn readers() -> PolicyExpr {
    PolicyExpr::or(vec![
        session_eq("owner", &["user"]),
        session_eq("coeditor", &["user"]),
        session_eq("reader", &["user"]),
    ])
}

fn writers() -> PolicyExpr {
    PolicyExpr::or(vec![
        session_eq("owner", &["user"]),
        session_eq("coeditor", &["user"]),
    ])
}

/// The app, with `with_check` as `docs`' update `WITH CHECK` (the writers,
/// by default).
fn schema(using: PolicyExpr, with_check: Option<PolicyExpr>) -> JazzSchema {
    let docs = TableSchema {
        columns: RowDescriptor::new(vec![
            ColumnDescriptor::new("owner", ColumnType::Uuid),
            ColumnDescriptor::new("coeditor", ColumnType::Uuid),
            ColumnDescriptor::new("reader", ColumnType::Uuid),
            ColumnDescriptor::new("body", ColumnType::Bytea)
                .merge_strategy(ColumnMergeStrategy::Text),
            ColumnDescriptor::new("title", ColumnType::Text),
        ]),
        indexed_columns: None,
        composite_indexes: Vec::new(),
        policies: TablePolicies::new()
            .with_select(readers())
            .with_insert(PolicyExpr::True)
            .with_update(Some(using), with_check.unwrap_or_else(writers))
            .with_delete(PolicyExpr::True),
        specialised_indexes: Vec::new(),
        sharding: None,
        branch_by: Vec::new(),
        history: Default::default(),
    };
    compile_schema(&Schema::from([
        (TableName::new("docs"), docs),
        (
            TableName::from(MERGE_RESOLUTIONS),
            merge_resolutions_table(),
        ),
    ]))
}

fn row() -> RowUuid {
    RowUuid::from_bytes([0xd0; 16])
}

// ---- a network: an authority and clients that sync when pumped ----

type Log = Rc<RefCell<Vec<SyncMessage>>>;

struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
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

    /// Every feature this build speaks, encrypted text merges included.
    fn features(&self) -> jazz::wire::WireFeatures {
        jazz::wire::current_wire_features()
    }
}

/// Link `client` to `server`, which serves it as `author`: what the server
/// sent it.
fn link(server: &Db, client: &Db, author: AuthorSubject) -> Log {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let received = Log::default();
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        log: Log::default(),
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
    received
}

/// A mark row, as the authority stores it.
#[derive(Clone, Debug)]
struct Mark {
    cells: BTreeMap<String, Value>,
}

impl Mark {
    fn at(&self) -> u64 {
        match self.cells["at"] {
            Value::I64(at) => at as u64,
            ref other => panic!("at {other:?}"),
        }
    }
}

struct Net {
    core: Db,
    /// Alice, bob, carol.
    clients: Vec<Db>,
    received: Vec<Log>,
    _subs: Vec<jazz::db::SubscriptionStream>,
}

impl Net {
    fn new() -> Self {
        Self::with(None)
    }

    fn with(with_check: Option<PolicyExpr>) -> Self {
        Self::with_policies(writers(), with_check)
    }

    fn with_policies(using: PolicyExpr, with_check: Option<PolicyExpr>) -> Self {
        let open = |node: u8, author: AuthorSubject| {
            block_on(Db::open(DbConfig::new(
                schema(using.clone(), with_check.clone()),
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
                ("owner".to_owned(), account(ALICE)),
                ("coeditor".to_owned(), account(BOB)),
                ("reader".to_owned(), account(CAROL)),
                ("body".to_owned(), Value::Bytes(seal("alpha omega"))),
                ("title".to_owned(), Value::String("t".to_owned())),
            ]),
            InsertOptions {
                row_id: Some(row()),
                ..Default::default()
            },
        ))
        .unwrap();
        let mut net = Net {
            core,
            clients: Vec::new(),
            received: Vec::new(),
            _subs: Vec::new(),
        };
        for who in [ALICE, BOB, CAROL] {
            let db = open(who, author(who));
            net.received.push(link(&net.core, &db, author(who)));
            let query = db
                .prepare_query(&Query::from("docs").filter(eq(col("id"), lit(row().0))))
                .unwrap();
            net._subs.push(
                block_on(db.subscribe(
                    &query,
                    ReadOpts {
                        tier: ReadTier::Remote,
                        ..Default::default()
                    },
                ))
                .unwrap(),
            );
            net.clients.push(db);
        }
        net.sync(&[0, 1, 2]);
        net
    }

    /// Only clients `online` talk to the authority.
    fn sync(&self, online: &[usize]) {
        for _ in 0..12 {
            for &i in online {
                block_on(self.clients[i].tick()).unwrap();
            }
            block_on(self.core.tick()).unwrap();
        }
    }

    fn write(&self, i: usize, body: &str) {
        block_on(self.clients[i].update(
            "docs",
            row(),
            BTreeMap::from([("body".to_owned(), Value::Bytes(seal(body)))]),
            UpdateOptions::default(),
        ))
        .unwrap();
    }

    /// Alice and bob edit `body` concurrently, bob last: the authority
    /// marks bob's write. Returns the new mark.
    fn concurrent_edits(&self, owner: &str, coeditor: &str) -> Mark {
        let before = self.marks().len();
        self.write(0, owner);
        self.sync(&[0]);
        self.write(1, coeditor);
        self.sync(&[0, 1, 2]);
        let marks = self.marks();
        assert_eq!(marks.len(), before + 1, "the concurrent write is marked");
        marks.last().unwrap().clone()
    }

    /// The merge table's rows of `role`, by `at`.
    fn rows(&self, role: &str) -> Vec<BTreeMap<String, Value>> {
        let query = self
            .core
            .prepare_query(&Query::from(MERGE_RESOLUTIONS))
            .unwrap();
        let mut rows: Vec<BTreeMap<String, Value>> =
            block_on(self.core.all(&query, ReadOpts::default()))
                .unwrap()
                .into_iter()
                .filter(|row| row.cell("role") == Some(Value::String(role.to_owned())))
                .map(|row| {
                    [
                        "tableId", "branch", "rowId", "columnId", "at", "role", "base", "held",
                        "sent", "chain", "inputs", "kind", "value",
                    ]
                    .into_iter()
                    .map(|name| (name.to_owned(), row.cell(name).unwrap()))
                    .collect()
                })
                .collect();
        rows.sort_by_key(|row| match row["at"] {
            Value::I64(at) => at,
            _ => 0,
        });
        rows
    }

    fn marks(&self) -> Vec<Mark> {
        self.rows("mark")
            .into_iter()
            .map(|cells| Mark { cells })
            .collect()
    }

    /// `who`'s resolution insert at the authority.
    fn resolve_as(&self, who: WriteIdentity, cells: BTreeMap<String, Value>) -> Result<(), Error> {
        block_on(self.core.insert(
            MERGE_RESOLUTIONS,
            cells,
            InsertOptions {
                identity: who,
                ..Default::default()
            },
        ))
        .map(|_| ())
    }

    /// Where `body`'s origin is in the row's current image.
    fn origin(&self) -> CellOrigin {
        let seq = self.marks().iter().map(Mark::at).max().expect("a mark");
        block_on(
            self.core
                .cell_origin_for_test("docs", row(), &[], "body", seq),
        )
        .unwrap()
    }
}

/// A `merged` resolution of `mark` with `text`, framed right.
fn resolution(mark: &Mark, text: &str) -> BTreeMap<String, Value> {
    let some = |value: Value| Value::Nullable(Some(Box::new(value)));
    let mut cells: BTreeMap<String, Value> = ["tableId", "branch", "rowId", "columnId", "at"]
        .into_iter()
        .map(|name| (name.to_owned(), mark.cells[name].clone()))
        .collect();
    cells.extend([
        ("role".to_owned(), Value::String("resolution".to_owned())),
        ("base".to_owned(), Value::Nullable(None)),
        ("held".to_owned(), Value::Nullable(None)),
        ("sent".to_owned(), Value::Nullable(None)),
        ("chain".to_owned(), Value::Nullable(None)),
        ("inputs".to_owned(), mark.cells["inputs"].clone()),
        ("kind".to_owned(), some(Value::String("merged".to_owned()))),
        ("value".to_owned(), some(Value::Bytes(framed(&seal(text))))),
    ]);
    cells
}

fn with(mut cells: BTreeMap<String, Value>, name: &str, value: Value) -> BTreeMap<String, Value> {
    cells.insert(name.to_owned(), value);
    cells
}

fn reason(result: Result<(), Error>) -> Option<Reason> {
    result.expect_err("refused").reason
}

#[track_caller]
fn assert_denied(result: Result<(), Error>) -> String {
    let error = result.expect_err("refused");
    assert!(error.is_authorization_denied(), "{error:?}");
    error.message
}

// ---- acceptance ----

/// Alice, who may update the target row, resolves its pending mark: the
/// mark counts as resolved, and the row's versions, images and history
/// stay byte for byte as they were (`INV-E2EE-MERGE-5`).
#[test]
fn a_writer_of_the_target_row_resolves_its_pending_mark() {
    let net = Net::new();
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    assert!(matches!(net.origin(), CellOrigin::Pending(..)));
    let before = block_on(net.core.stored_rows_for_test("docs")).unwrap();
    net.resolve_as(
        session(ALICE),
        resolution(&mark, "alpha owner omega coeditor"),
    )
    .unwrap();
    assert!(matches!(net.origin(), CellOrigin::Resolved(..)));
    assert_eq!(
        block_on(net.core.stored_rows_for_test("docs")).unwrap(),
        before,
        "a resolution changes no version, image or history"
    );
    let resolutions = net.rows("resolution");
    assert_eq!(resolutions.len(), 1);
    assert_eq!(
        resolutions[0]["value"],
        Value::Nullable(Some(Box::new(Value::Bytes(framed(&seal(
            "alpha owner omega coeditor"
        ))))))
    );
}

/// Bob resolves a mark `unreadable`, with no value: accepted.
#[test]
fn an_unreadable_resolution_carries_no_value() {
    let net = Net::new();
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    let cells = with(
        with(
            resolution(&mark, ""),
            "kind",
            Value::Nullable(Some(Box::new(Value::String("unreadable".to_owned())))),
        ),
        "value",
        Value::Nullable(None),
    );
    net.resolve_as(session(BOB), cells).unwrap();
    assert!(matches!(net.origin(), CellOrigin::Resolved(..)));
}

/// Bob resolves first, and that is final; alice's later one, of any value, is
/// refused `already-resolved`, even when it is also stale or malformed
/// (check 3 comes before 4 and 5).
#[test]
fn the_first_resolution_wins() {
    let net = Net::new();
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    net.resolve_as(session(BOB), resolution(&mark, "first"))
        .unwrap();
    for cells in [
        resolution(&mark, "second"),
        with(
            resolution(&mark, "second"),
            "inputs",
            Value::Bytes(vec![0; 16]),
        ),
        with(resolution(&mark, "second"), "value", Value::Nullable(None)),
    ] {
        assert_eq!(
            reason(net.resolve_as(session(ALICE), cells)),
            Some(Reason::AlreadyResolved)
        );
    }
    let resolutions = net.rows("resolution");
    assert_eq!(resolutions.len(), 1);
    assert_eq!(
        resolutions[0]["value"],
        Value::Nullable(Some(Box::new(Value::Bytes(framed(&seal("first"))))))
    );
}

/// Each mark resolves on its own, whatever the state of the cell's other
/// marks: there is no ordering check.
#[test]
fn independent_marks_resolve_in_any_order() {
    let net = Net::new();
    let first = net.concurrent_edits("alpha one omega", "alpha omega two");
    let second = net.concurrent_edits("alpha three omega", "alpha omega four");
    assert!(first.at() < second.at());
    net.resolve_as(session(ALICE), resolution(&second, "later"))
        .unwrap();
    net.resolve_as(session(BOB), resolution(&first, "earlier"))
        .unwrap();
    assert_eq!(net.rows("resolution").len(), 2);
}

// ---- refusals, in R20's order ----

/// Check 1 comes first: mallory (no read) and carol (read only) may not
/// update the target row, so they are refused `authorization-denied` with one message, whether a mark exists
/// or not, its inputs match or not and its framing is right or not. So a
/// probe tells a non-reader nothing about marks.
#[test]
fn a_session_without_update_rights_learns_nothing_about_marks() {
    let net = Net::new();
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    let good = resolution(&mark, "probe");
    let probes = [
        good.clone(),
        with(good.clone(), "at", Value::I64(mark.at() as i64 + 1_000)),
        with(good.clone(), "inputs", Value::Bytes(vec![0; 16])),
        with(good.clone(), "value", Value::Nullable(None)),
        with(
            good.clone(),
            "rowId",
            Value::Uuid(uuid::Uuid::from_bytes([0xee; 16])),
        ),
        with(
            good.clone(),
            "columnId",
            Value::Uuid(uuid::Uuid::from_bytes([0xee; 16])),
        ),
        with(
            good.clone(),
            "tableId",
            Value::Uuid(uuid::Uuid::from_bytes([0xee; 16])),
        ),
    ];
    // A non-reader and a read-only member alike.
    for who in [MALLORY, CAROL] {
        let messages: Vec<String> = probes
            .iter()
            .map(|cells| assert_denied(net.resolve_as(session(who), cells.clone())))
            .collect();
        assert!(
            messages.iter().all(|message| *message == messages[0]),
            "every refusal reads alike: {messages:#?}"
        );
    }
    // After a resolution, too: a probe cannot tell a resolved mark.
    net.resolve_as(session(ALICE), good.clone()).unwrap();
    assert_denied(net.resolve_as(session(MALLORY), good));
    assert_eq!(net.rows("resolution").len(), 1);
}

/// Check 2: alice's resolution of a seq with no mark is refused
/// `no-such-pending`, before its inputs or framing are looked at.
#[test]
fn a_resolution_of_no_mark_is_refused_no_such_pending() {
    let net = Net::new();
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    let elsewhere = with(
        resolution(&mark, "x"),
        "at",
        Value::I64(mark.at() as i64 + 1_000),
    );
    assert_eq!(
        reason(net.resolve_as(session(ALICE), elsewhere.clone())),
        Some(Reason::NoSuchPending)
    );
    // Before stale inputs and framing (checks 4 and 5).
    let stale = with(elsewhere, "inputs", Value::Bytes(vec![0; 16]));
    assert_eq!(
        reason(net.resolve_as(session(ALICE), stale.clone())),
        Some(Reason::NoSuchPending)
    );
    assert_eq!(
        reason(net.resolve_as(session(ALICE), with(stale, "value", Value::Nullable(None)))),
        Some(Reason::NoSuchPending)
    );
}

/// Check 4: alice's resolution naming other inputs than the mark's is
/// refused `stale-inputs`, before its framing is looked at.
#[test]
fn a_resolution_of_other_inputs_is_refused_stale_inputs() {
    let net = Net::new();
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    let stale = with(resolution(&mark, "x"), "inputs", Value::Bytes(vec![7; 16]));
    assert_eq!(
        reason(net.resolve_as(session(ALICE), stale.clone())),
        Some(Reason::StaleInputs)
    );
    // Before framing (check 5).
    assert_eq!(
        reason(net.resolve_as(session(ALICE), with(stale, "value", Value::Nullable(None)))),
        Some(Reason::StaleInputs)
    );
    assert!(net.rows("resolution").is_empty());
}

/// Framing only: `value` is present exactly for `merged`, and is framed as
/// a cell record; a resolution names no inputs of its own.
#[test]
fn a_misframed_resolution_is_refused_malformed() {
    let net = Net::new();
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    let good = resolution(&mark, "x");
    let some = |value: Value| Value::Nullable(Some(Box::new(value)));
    for cells in [
        with(good.clone(), "value", Value::Nullable(None)),
        with(good.clone(), "kind", Value::Nullable(None)),
        with(
            good.clone(),
            "kind",
            some(Value::String("other".to_owned())),
        ),
        with(
            good.clone(),
            "kind",
            some(Value::String("unreadable".to_owned())),
        ),
        with(
            good.clone(),
            "value",
            some(Value::Bytes(seal("not framed"))),
        ),
        with(good.clone(), "value", some(Value::Bytes(Vec::new()))),
        with(good.clone(), "base", some(Value::Bytes(vec![1]))),
        with(
            good.clone(),
            "chain",
            some(Value::Bytes(vec![0, 0, 0, 1, 0, 0, 0, 0])),
        ),
        with(good.clone(), "role", Value::String("other".to_owned())),
    ] {
        assert_eq!(
            reason(net.resolve_as(session(ALICE), cells.clone())),
            Some(Reason::Malformed),
            "{cells:?}"
        );
    }
    assert!(net.rows("resolution").is_empty());
    net.resolve_as(session(ALICE), good).unwrap();
}

/// Bob, once removed as coeditor, can no longer update the row and is
/// refused, as is a deleted target, exactly like a row that never existed.
#[test]
fn a_removed_member_and_a_deleted_row_are_refused_alike() {
    let net = Net::new();
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    block_on(net.core.update(
        "docs",
        row(),
        BTreeMap::from([("coeditor".to_owned(), account(MALLORY))]),
        UpdateOptions::default(),
    ))
    .unwrap();
    let removed = assert_denied(net.resolve_as(session(BOB), resolution(&mark, "x")));
    block_on(net.core.delete("docs", row(), Default::default())).unwrap();
    let deleted = assert_denied(net.resolve_as(session(ALICE), resolution(&mark, "x")));
    let absent = assert_denied(net.resolve_as(
        session(ALICE),
        with(
            resolution(&mark, "x"),
            "rowId",
            Value::Uuid(uuid::Uuid::from_bytes([0xee; 16])),
        ),
    ));
    assert_eq!(removed, deleted);
    assert_eq!(deleted, absent);
    assert!(net.rows("resolution").is_empty());
}

/// `WITH CHECK` sees the row as the no-op update would leave it: stamped
/// `$updatedBy` by alice, the resolver, though bob wrote it last. A check
/// over the committed image as is would refuse her.
#[test]
fn with_check_sees_the_resolvers_update_stamp() {
    let net = Net::with(Some(session_eq("$updatedBy.account", &["user"])));
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    net.resolve_as(session(ALICE), resolution(&mark, "x"))
        .unwrap();
}

/// A `WITH CHECK` the update would fail refuses the resolution, though
/// `USING` passes: the check fails closed. Here the row was locked (by
/// title) after the merged write.
#[test]
fn a_failing_with_check_refuses_the_resolution() {
    let net = Net::with(Some(PolicyExpr::and(vec![
        writers(),
        PolicyExpr::Not(Box::new(PolicyExpr::eq_literal(
            "title",
            jazz::tools::Value::Text("locked".to_owned()),
        ))),
    ])));
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    block_on(net.core.update(
        "docs",
        row(),
        BTreeMap::from([("title".to_owned(), Value::String("locked".to_owned()))]),
        UpdateOptions::default(),
    ))
    .unwrap();
    assert_denied(net.resolve_as(session(ALICE), resolution(&mark, "x")));
    assert!(net.rows("resolution").is_empty());
}

/// Check 1 is "whoever may update the row may resolve" (P1): for each
/// update policy and row state below, and each of alice, bob, carol and
/// mallory, R20's check 1 passes exactly when that session's no-op update
/// authoring `body` passes, made right after on the same state. Policies
/// read the row's owner, coeditor and title and its update stamp; the
/// state moves between rounds (the title locked, bob removed). A
/// differential, so that check 1 cannot drift from the update check.
#[test]
fn check_one_agrees_with_a_no_op_update() {
    let not_locked = || {
        PolicyExpr::Not(Box::new(PolicyExpr::eq_literal(
            "title",
            jazz::tools::Value::Text("locked".to_owned()),
        )))
    };
    let owner = || session_eq("owner", &["user"]);
    let policies = [
        (writers(), None),
        (
            writers(),
            Some(PolicyExpr::and(vec![writers(), not_locked()])),
        ),
        (PolicyExpr::and(vec![writers(), not_locked()]), None),
        (writers(), Some(session_eq("$updatedBy.account", &["user"]))),
        (writers(), Some(PolicyExpr::True)),
        (
            PolicyExpr::or(vec![
                owner(),
                PolicyExpr::and(vec![session_eq("coeditor", &["user"]), not_locked()]),
            ]),
            None,
        ),
        // Update clauses that admit everyone: only the read policy keeps
        // mallory out, as it keeps her from updating (read-for-write).
        (PolicyExpr::True, Some(PolicyExpr::True)),
    ];
    let states: [(&str, Option<&str>, u8); 4] = [
        ("t", None, BOB),
        ("locked", None, BOB),
        ("t", Some("removed"), MALLORY),
        ("locked", Some("removed"), MALLORY),
    ];
    let (mut compared, mut passed) = (0, 0);
    for (case, (using, with_check)) in policies.into_iter().enumerate() {
        let net = Net::with_policies(using, with_check);
        let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
        let body = |net: &Net| {
            let docs = net.core.prepare_query(&Query::from("docs")).unwrap();
            block_on(net.core.all(&docs, ReadOpts::default())).unwrap()[0]
                .cell("body")
                .unwrap()
        };
        for (title, _, coeditor) in states {
            block_on(net.core.update(
                "docs",
                row(),
                BTreeMap::from([
                    ("title".to_owned(), Value::String(title.to_owned())),
                    ("coeditor".to_owned(), account(coeditor)),
                ]),
                UpdateOptions::default(),
            ))
            .unwrap();
            for who in [ALICE, BOB, CAROL, MALLORY] {
                let resolved = net.resolve_as(session(who), resolution(&mark, "x"));
                let check_one = match &resolved {
                    Ok(()) => true,
                    Err(error) => !error.is_authorization_denied(),
                };
                let updated = block_on(net.core.update(
                    "docs",
                    row(),
                    BTreeMap::from([("body".to_owned(), body(&net))]),
                    UpdateOptions {
                        identity: session(who),
                        ..Default::default()
                    },
                ));
                assert_eq!(
                    check_one,
                    updated.is_ok(),
                    "policy {case}, title {title}, coeditor {coeditor:#x}, session {who:#x}: \
                     resolution {resolved:?}, update {updated:?}"
                );
                compared += 1;
                passed += usize::from(check_one);
            }
        }
    }
    assert_eq!(compared, 7 * 4 * 4);
    assert!(
        0 < passed && passed < compared,
        "both outcomes occur: {passed}"
    );
}

// ---- who writes what ----

/// Marks and copies are Core's alone: alice's, the system's and a trusted
/// write attributed to alice are refused at the authority, and alice's
/// replica refuses hers before upload. And no writer ever updates or
/// deletes a row of the table.
#[test]
fn only_core_writes_marks_and_copies_and_no_one_changes_a_row() {
    let net = Net::new();
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    for role in ["mark", "copy"] {
        let cells = with(
            with(mark.cells.clone(), "role", Value::String(role.to_owned())),
            "at",
            Value::I64(mark.at() as i64 + 10),
        );
        for who in [
            session(ALICE),
            WriteIdentity::default(),
            WriteIdentity::Attribution(author(ALICE)),
        ] {
            assert_denied(net.resolve_as(who, cells.clone()));
        }
    }
    // A replica refuses one at once, without waiting for the authority.
    for role in ["mark", "copy"] {
        let cells = with(mark.cells.clone(), "role", Value::String(role.to_owned()));
        let error =
            block_on(net.clients[0].insert(MERGE_RESOLUTIONS, cells, InsertOptions::default()))
                .expect_err("a replica stages no mark or copy");
        assert!(error.is_authorization_denied(), "{error:?}");
    }
    // The system is no resolver either (the backend holds no keys).
    assert_denied(net.resolve_as(WriteIdentity::default(), resolution(&mark, "x")));
    net.resolve_as(session(ALICE), resolution(&mark, "x"))
        .unwrap();

    let query = net
        .core
        .prepare_query(&Query::from(MERGE_RESOLUTIONS))
        .unwrap();
    let ids: Vec<RowUuid> = block_on(net.core.all(&query, ReadOpts::default()))
        .unwrap()
        .iter()
        .map(|row| row.row_uuid())
        .collect();
    assert_eq!(ids.len(), 2, "the mark and its resolution");
    for id in ids {
        for identity in [WriteIdentity::default(), session(ALICE)] {
            let update = block_on(net.core.update(
                MERGE_RESOLUTIONS,
                id,
                BTreeMap::from([("at".to_owned(), Value::I64(1))]),
                UpdateOptions {
                    identity: identity.clone(),
                    ..Default::default()
                },
            ))
            .expect_err("no writer updates a merge row");
            assert!(update.message.contains("never updated"), "{update:?}");
            let delete = block_on(net.core.delete(
                MERGE_RESOLUTIONS,
                id,
                jazz::db::DeleteOptions {
                    identity,
                    ..Default::default()
                },
            ))
            .expect_err("no writer deletes a merge row");
            assert!(delete.message.contains("never deleted"), "{delete:?}");
        }
    }
}

// ---- through sync: only the authority decides ----

/// What the authority said of the commits a client uploaded: `Ok` or the
/// refusal's reason.
fn fates(received: &Log) -> Vec<Result<(), Option<String>>> {
    received
        .borrow()
        .iter()
        .filter_map(|message| match message {
            SyncMessage::Fate { outcome, .. } => Some(match outcome {
                Outcome::Accepted { .. } => Ok(()),
                Outcome::Refused { error, .. } => Err(match error {
                    WireError::Rejected { reason, .. } => reason.clone(),
                    other => Some(format!("{other:?}")),
                }),
            }),
            _ => None,
        })
        .collect()
}

/// A client stages a resolution as any write, and the authority decides on
/// upload: carol's (read only) is refused `authorization_denied`, alice's
/// accepted, and bob's, second, refused `already-resolved`.
///
/// ```text
///   carol ──resolution──► core ──✗ authorization_denied
///   alice ──resolution──► core ──✓
///   bob   ──resolution──► core ──✗ already-resolved
/// ```
#[test]
fn the_authority_decides_uploaded_resolutions() {
    let net = Net::new();
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    let upload = |i: usize, text: &str| {
        let before = fates(&net.received[i]).len();
        block_on(net.clients[i].insert(
            MERGE_RESOLUTIONS,
            resolution(&mark, text),
            InsertOptions::default(),
        ))
        .unwrap();
        net.sync(&[0, 1, 2]);
        fates(&net.received[i])[before..].to_vec()
    };
    assert_eq!(
        upload(2, "reader"),
        vec![Err(Some("authorization_denied".to_owned()))]
    );
    assert_eq!(upload(0, "owner"), vec![Ok(())]);
    assert_eq!(
        upload(1, "coeditor"),
        vec![Err(Some("already-resolved".to_owned()))]
    );
    assert_eq!(net.rows("resolution").len(), 1);
}

/// A resolution is its commit's only write (R20). A commit that batches
/// two resolutions, or bundles one with an update of the doc, whichever
/// comes first, is refused `malformed`, and nothing of it lands: by the
/// authority, when such a commit arrives on the wire anyway (an old or
/// misbehaving client), and by alice's replica, which never uploads one.
/// Alone, the same resolution is accepted.
///
/// ```text
///   alice ──[resolution(A), resolution(B)]──► core ──✗ malformed
///   alice ──[update doc, resolution(A)]─────► core ──✗ malformed
///   alice's replica: [update doc, resolution(A)] ──✗ malformed (no upload)
///   alice ──[resolution(A)]─────────────────► core ──✓
/// ```
#[test]
fn a_resolution_is_its_commits_only_write() {
    let net = Net::new();
    let first = net.concurrent_edits("alpha one omega", "alpha omega two");
    let second = net.concurrent_edits("alpha three omega", "alpha omega four");
    let title = || BTreeMap::from([("title".to_owned(), Value::String("bundled".to_owned()))]);
    // A write of a commit: a resolution, or `Err` for the doc update.
    type Write = Result<BTreeMap<String, Value>, ()>;
    let bundles = || -> Vec<Vec<Write>> {
        vec![
            vec![Ok(resolution(&first, "a")), Ok(resolution(&second, "b"))],
            vec![Ok(resolution(&first, "a")), Ok(resolution(&first, "a"))],
            vec![Err(()), Ok(resolution(&first, "a"))],
            vec![Ok(resolution(&first, "a")), Err(())],
        ]
    };

    // On the wire, as alice's session: each bundle one commit.
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Log::default();
    net.core
        .accept_subscriber(
            Box::new(Pipe {
                out: Rc::new(RefCell::new(VecDeque::new())),
                inbound: up.clone(),
                log: down.clone(),
            }),
            author(ALICE),
        )
        .unwrap();
    let stored = |table: &str, cells: BTreeMap<String, Value>| -> BTreeMap<String, Value> {
        cells
            .into_iter()
            .map(|(name, value)| (crate::common::stored(&net.core, table, &name), value))
            .collect()
    };
    for (tx, bundle) in bundles().into_iter().enumerate() {
        let ops = bundle
            .into_iter()
            .enumerate()
            .map(|(i, write)| {
                WireOp::from(match write {
                    Ok(cells) => WireWrite::Insert {
                        table: MERGE_RESOLUTIONS.to_owned(),
                        row: [0x90 + tx as u8 * 4 + i as u8; 16],
                        cells: stored(MERGE_RESOLUTIONS, cells),
                        target: WireTarget::Root,
                        at: None,
                    },
                    Err(()) => WireWrite::Update {
                        table: "docs".to_owned(),
                        row: *row().0.as_bytes(),
                        cells: stored("docs", title()),
                        target: WireTarget::Root,
                        at: None,
                    },
                })
            })
            .collect();
        up.borrow_mut().push_back(SyncMessage::Commit {
            clock: 0,
            id: TxId::new(TxTime(tx as u64 + 1), NodeUuid::from_bytes([0x5f; 16])),
            kind: WireKind::Mergeable,
            ops,
            acting: Acting::Own,
        });
    }
    block_on(net.core.tick()).unwrap();
    assert_eq!(
        fates(&down),
        vec![Err(Some("malformed".to_owned())); 4],
        "the authority refuses every bundle"
    );

    // Alice's replica refuses each before it is staged whole.
    for writes in bundles() {
        let tx = block_on(net.clients[0].mergeable_tx()).unwrap();
        let staged = (|| -> Result<(), Error> {
            for write in writes.clone() {
                match write {
                    Ok(cells) => {
                        block_on(tx.insert(MERGE_RESOLUTIONS, cells, InsertOptions::default()))?;
                    }
                    Err(()) => {
                        block_on(tx.update("docs", row(), title(), UpdateOptions::default()))?;
                    }
                }
            }
            block_on(tx.commit()).map(|_| ())
        })();
        assert_eq!(
            reason(staged),
            Some(Reason::Malformed),
            "replica: {writes:?}"
        );
    }
    net.sync(&[0, 1, 2]);
    assert!(net.rows("resolution").is_empty(), "nothing of them landed");
    let docs = net.core.prepare_query(&Query::from("docs")).unwrap();
    assert_eq!(
        block_on(net.core.all(&docs, ReadOpts::default())).unwrap()[0].cell("title"),
        Some(Value::String("t".to_owned())),
        "nor did the bundled update"
    );

    let before = fates(&net.received[0]).len();
    block_on(net.clients[0].insert(
        MERGE_RESOLUTIONS,
        resolution(&first, "a"),
        InsertOptions::default(),
    ))
    .unwrap();
    net.sync(&[0, 1, 2]);
    assert_eq!(fates(&net.received[0])[before..], [Ok(())]);
    assert_eq!(net.rows("resolution").len(), 1);
}

/// Alice and Bob resolve overlapping marks concurrently, one commit per
/// mark: every mark ends up resolved exactly once. The overlapping mark's
/// later commit is refused `already-resolved` (which then names exactly
/// that mark), and no other resolution is lost with it.
///
/// ```text
///   alice ──A──► ──B──►            core: A ✓  B ✓ (alice's)
///   bob   ──B──► ──C──►            core: B ✗ already-resolved  C ✓
/// ```
#[test]
fn concurrent_resolvers_resolve_each_mark_exactly_once() {
    let net = Net::new();
    let marks = [
        net.concurrent_edits("alpha one omega", "alpha omega two"),
        net.concurrent_edits("alpha three omega", "alpha omega four"),
        net.concurrent_edits("alpha five omega", "alpha omega six"),
    ];
    let before: Vec<usize> = (0..2).map(|i| fates(&net.received[i]).len()).collect();
    // Both stage their commits offline, then sync together.
    for (i, owned) in [(0, [0, 1]), (1, [1, 2])] {
        for m in owned {
            block_on(net.clients[i].insert(
                MERGE_RESOLUTIONS,
                resolution(&marks[m], &format!("by {i}")),
                InsertOptions::default(),
            ))
            .unwrap();
        }
    }
    net.sync(&[0, 1, 2]);
    let outcomes: Vec<_> = (0..2)
        .map(|i| fates(&net.received[i])[before[i]..].to_vec())
        .collect();
    let refused: Vec<_> = outcomes.iter().flatten().filter(|f| f.is_err()).collect();
    assert_eq!(
        refused,
        vec![&Err(Some("already-resolved".to_owned()))],
        "{outcomes:?}"
    );
    let resolutions = net.rows("resolution");
    assert_eq!(resolutions.len(), 3, "{outcomes:?}");
    for mark in &marks {
        assert_eq!(
            resolutions
                .iter()
                .filter(|r| r["at"] == mark.cells["at"])
                .count(),
            1,
            "mark at {} resolved exactly once",
            mark.at()
        );
    }
}

// ---- placement ----

/// Merge rows are placed with their target row (E2EE §5.7, "Relays and
/// shards"; SPEC 15 `INV-SHARD-7`): a part that inserts a resolution holds
/// the target row, so it queues behind a part holding that row, though its
/// own row is free.
#[test]
fn a_resolution_is_placed_and_held_with_its_target_row() {
    let net = Net::new();
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    let own = [0xab; 16];
    let op = WireOp::from(WireWrite::Insert {
        table: MERGE_RESOLUTIONS.to_owned(),
        row: own,
        cells: resolution(&mark, "x"),
        target: WireTarget::Root,
        at: None,
    });
    let placed = block_on(net.core.shard().placement(std::slice::from_ref(&op))).unwrap();
    assert_eq!(placed.len(), 1);
    assert_eq!(
        placed[0].row,
        *row().0.as_bytes(),
        "placed by the target row"
    );
    assert_ne!(placed[0].row, own);
    // Any other row is placed by its own key.
    let doc = WireOp::from(WireWrite::Delete {
        table: placed[0].table.clone(),
        row: *row().0.as_bytes(),
        target: WireTarget::Root,
        at: None,
    });
    let doc_placement = block_on(net.core.shard().placement(&[doc])).unwrap();
    assert_eq!(
        doc_placement,
        [HeldRow {
            table: placed[0].table.clone(),
            row: *row().0.as_bytes(),
        }]
    );
    let holder = CommitRef {
        node: [1; 16],
        tx: 1,
    };
    let resolver = CommitRef {
        node: [2; 16],
        tx: 1,
    };
    assert!(matches!(
        block_on(net.core.shard().hold(holder, &doc_placement, b"doc")).unwrap(),
        Held::At(_)
    ));
    assert_eq!(
        block_on(net.core.shard().hold(resolver, &placed, b"resolution")).unwrap(),
        Held::Queued,
        "the resolution waits for the part holding its target row"
    );
}

/// Alice's and Bob's concurrent edits leave a mark, and Alice resolves it.
/// Erasing the doc takes its merge rows with it: the mark and the
/// resolution hold the erased body's ciphertext, so none of them stays
/// (SPEC 4 §4.11).
#[test]
fn an_erasure_takes_the_rows_marks_and_resolutions_with_it() {
    let net = Net::new();
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    net.resolve_as(
        session(ALICE),
        resolution(&mark, "alpha owner omega coeditor"),
    )
    .unwrap();
    assert_eq!(net.rows("mark").len(), 1);
    assert_eq!(net.rows("resolution").len(), 1);
    block_on(net.core.tick()).unwrap();

    let erasure = block_on(net.core.erase_rows("docs", &[row()])).unwrap();

    assert_eq!(erasure.rows, [row()]);
    assert!(net.rows("mark").is_empty());
    assert!(net.rows("resolution").is_empty());
    let docs = net.core.prepare_query(&Query::from("docs")).unwrap();
    assert!(
        block_on(net.core.all(&docs, ReadOpts::default()))
            .unwrap()
            .is_empty()
    );
}

/// Carol's trusted replica holds ciphertext in both the doc and its merge
/// rows. The purged doc tombstone removes the merge rows from her replica.
#[test]
fn a_purged_doc_tombstone_scrubs_a_replicas_merge_rows() {
    let net = Net::new();
    let mark = net.concurrent_edits("alpha owner omega", "alpha omega coeditor");
    net.resolve_as(
        session(ALICE),
        resolution(&mark, "alpha owner omega coeditor"),
    )
    .unwrap();
    let trusted = block_on(Db::open(DbConfig::new(
        schema(writers(), None),
        DbIdentity {
            node: NodeUuid::from_bytes([0xce; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap();
    let _received = link(&net.core, &trusted, AuthorSubject::SYSTEM);
    let docs = trusted.prepare_query(&Query::from("docs")).unwrap();
    let _watch = block_on(trusted.subscribe(&docs, ReadOpts::default())).unwrap();
    let sync = || {
        for _ in 0..8 {
            block_on(trusted.tick()).unwrap();
            block_on(net.core.tick()).unwrap();
        }
        block_on(trusted.tick()).unwrap();
    };
    let merges = trusted
        .prepare_query(&Query::from(MERGE_RESOLUTIONS))
        .unwrap();
    let held_merges = || {
        block_on(trusted.all(&merges, ReadOpts::default()))
            .unwrap()
            .len()
    };

    sync();
    assert_eq!(held_merges(), 2);
    block_on(net.core.erase_rows("docs", &[row()])).unwrap();
    sync();

    assert_eq!(held_merges(), 0);
}
