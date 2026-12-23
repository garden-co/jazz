//! A relay settles a session's one-shot read at the position its upstream's
//! answer is complete through, not at its own later position: a position
//! it learned since (its own commit's fate, another read's settle) is not
//! the answer's. A tab behind a worker therefore never reads `authority`
//! with a cut its answer does not back, and never stores a resume point
//! past it.

use crate::common::duplex_transport::duplex;
use crate::common::{allow_all_policies, compile_schema};

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::db::{Db, DbConfig, DbIdentity, RemoteLinkHint, SyncMessage, Transport, block_on};
use jazz::e2ee::LedgerRead;
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::query::{ArraySubquery, ArraySubqueryRequirement, Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};
use jazz::wire::TransportError;

const CORE: u8 = 0xc0;
const WORKER: u8 = 0xb0;

fn schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("other")
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("projects")
                    .column("status", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("tasks")
                    .column("title", ColumnType::Text)
                    .fk_column("project", "projects")
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn open(node: u8, author: AuthorSubject) -> Db {
    block_on(Db::open(
        DbConfig::new(
            schema(),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author,
            },
        )
        .with_clock(|| jazz::db::shard::HLC_EPOCH_MS),
    ))
    .unwrap()
}

fn author(node: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([node; 16])
}

fn insert(db: &Db, table: &str, text: &str) {
    let cells = BTreeMap::from([("body".to_owned(), Value::String(text.to_owned()))]);
    block_on(db.insert(table, cells, Default::default())).unwrap();
}

/// The worker's end of its upstream link: delivers nothing the core sent
/// while `held`.
struct Hold {
    inner: Box<dyn Transport>,
    held: Rc<Cell<bool>>,
}

impl Transport for Hold {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        if self.held.get() {
            return None;
        }
        self.inner.try_recv()
    }
}

/// The worker's end of the tab's session: records the `global` of each
/// `Settled` it sends the tab, and the resume point (`since`) of each
/// one-shot `Read` the tab sends it.
struct Tap {
    inner: Box<dyn Transport>,
    settled: Rc<RefCell<Vec<bool>>>,
    since: Rc<RefCell<Vec<Option<u64>>>>,
}

impl Transport for Tap {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if let SyncMessage::Settled { global, .. } = &message {
            self.settled.borrow_mut().push(*global);
        }
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        let message = self.inner.try_recv()?;
        if let SyncMessage::Read {
            since,
            span: jazz::db::ReadSpan::Once { .. },
            ..
        } = &message
        {
            self.since
                .borrow_mut()
                .push(since.as_ref().map(|since| since.through));
        }
        Some(message)
    }
}

/// The authority, a worker relaying to it, and a tab behind the worker.
struct Net {
    core: Db,
    worker: Db,
    tab: Db,
    held: Rc<Cell<bool>>,
    settled: Rc<RefCell<Vec<bool>>>,
    since: Rc<RefCell<Vec<Option<u64>>>>,
    _links: (jazz::db::Upstream, jazz::db::Upstream),
}

impl Net {
    fn new() -> Self {
        let core = open(CORE, AuthorSubject::SYSTEM);
        let worker = open(WORKER, author(WORKER));
        let held = Rc::new(Cell::new(false));
        let (client_side, server_side) = duplex();
        let up = block_on(worker.connect_upstream(Box::new(Hold {
            inner: client_side,
            held: Rc::clone(&held),
        })));
        block_on(core.accept_subscriber(server_side, author(WORKER))).unwrap();
        block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
        let tab = open(WORKER + 1, author(WORKER));
        block_on(tab.set_non_durable_client());
        let (client_side, server_side) = duplex();
        let tab_up = block_on(tab.connect_upstream(client_side));
        block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
        let settled = Rc::new(RefCell::new(Vec::new()));
        let since = Rc::new(RefCell::new(Vec::new()));
        block_on(worker.accept_subscriber(
            Box::new(Tap {
                inner: server_side,
                settled: Rc::clone(&settled),
                since: Rc::clone(&since),
            }),
            author(WORKER),
        ))
        .unwrap();
        let net = Self {
            core,
            worker,
            tab,
            held,
            settled,
            since,
            _links: (up, tab_up),
        };
        net.pump();
        net
    }

    fn pump(&self) {
        block_on(self.tab.tick()).unwrap();
        block_on(self.worker.tick()).unwrap();
        block_on(self.core.tick()).unwrap();
        block_on(self.worker.tick()).unwrap();
        block_on(self.tab.tick()).unwrap();
    }

    fn pump_without_core(&self) {
        block_on(self.tab.tick()).unwrap();
        block_on(self.worker.tick()).unwrap();
        block_on(self.tab.tick()).unwrap();
    }
}

/// A ledger read of `query` in a new serializable transaction of the tab:
/// strict (`ledger_read_from_authority`) or best-effort.
fn tab_read(net: &Net, query: &Query, strict: bool) -> LedgerRead {
    let open = OpenTransactionId::new();
    block_on(net.tab.begin_serializable(open)).unwrap();
    let prepared = net.tab.prepare_query(query).unwrap();
    let tx = net.tab.tx_ref(open);
    let mut read = pin!(async {
        if strict {
            tx.ledger_read_from_authority(&prepared).await
        } else {
            tx.ledger_read(&prepared).await
        }
    });
    let mut cx = Context::from_waker(Waker::noop());
    let mut answer = None;
    for _ in 0..20 {
        if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
            answer = Some(result.unwrap());
            break;
        }
        net.pump();
    }
    net.tab.abandon_transaction_handle(open).unwrap();
    answer.expect("the ledger read answers within 20 rounds")
}

/// What the worker commits while its upstream's answer waits in its inbox.
#[derive(Clone, Copy, Debug)]
enum WorkerWrite {
    /// A row of another table: its fate moves the worker's position past
    /// the answer, but nothing the read returns.
    Unrelated,
    /// A note: the worker's store then holds a row of the result accepted
    /// past the answer.
    InResult,
}

/// The tab ledger-reads `notes` through the worker. The core answers the
/// worker's ask at position 1 and the answer waits in the worker's inbox
/// while the core accepts a second note (2), which the worker never holds,
/// and then a commit of the worker's own (3). The worker takes the answer,
/// its commit's fate and the new position in one tick, and serves the tab.
/// Returns the tab's answer.
///
/// ```text
/// tab ──ledger read──► worker ──Read──► core: Settled{through 1} (held)
/// core accepts "second" (2); worker commits (3), its fate held too
/// worker takes all three ──Settled──► tab
/// ```
fn answer_after_the_worker_moved_past_it(
    net: &Net,
    strict: bool,
    write: WorkerWrite,
) -> LedgerRead {
    insert(&net.core, "notes", "first");
    net.pump();
    let open = OpenTransactionId::new();
    block_on(net.tab.begin_serializable(open)).unwrap();
    let prepared = net.tab.prepare_query(&Query::from("notes")).unwrap();
    let tx = net.tab.tx_ref(open);
    let mut read = pin!(async {
        if strict {
            tx.ledger_read_from_authority(&prepared).await
        } else {
            tx.ledger_read(&prepared).await
        }
    });
    let mut cx = Context::from_waker(Waker::noop());
    assert!(read.as_mut().poll(&mut cx).is_pending());
    // The tab asks the worker; the worker asks the core.
    block_on(net.tab.tick()).unwrap();
    block_on(net.worker.tick()).unwrap();
    assert!(read.as_mut().poll(&mut cx).is_pending());
    // The core answers at 1; the answer waits in the worker's inbox.
    net.held.set(true);
    block_on(net.core.tick()).unwrap();
    insert(&net.core, "notes", "second");
    block_on(net.core.tick()).unwrap();
    match write {
        WorkerWrite::Unrelated => insert(&net.worker, "other", "unrelated"),
        WorkerWrite::InResult => insert(&net.worker, "notes", "worker's"),
    }
    block_on(net.worker.tick()).unwrap();
    block_on(net.core.tick()).unwrap();
    net.held.set(false);
    let mut answer = None;
    for _ in 0..20 {
        block_on(net.worker.tick()).unwrap();
        block_on(net.tab.tick()).unwrap();
        if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
            answer = Some(result.unwrap());
            break;
        }
    }
    net.tab.abandon_transaction_handle(open).unwrap();
    answer.expect("the worker serves the tab")
}

/// Contract: a tab's ledger read the worker served after its upstream
/// answered it at 1 settles at 1, though the worker's own position has
/// moved to 3: it reports `authority` with the cut its answer backs, and
/// the note the authority accepted at 2 is not claimed. The resume point
/// the tab stores is no later than that cut; its next read, served
/// afresh, has both notes.
#[test]
fn a_relay_settles_a_one_shot_at_its_upstreams_answer() {
    relay_settles_at_its_upstreams_answer(false);
}

/// The same for a strict read (`ledger_read_from_authority`).
#[test]
fn a_relay_settles_a_strict_one_shot_at_its_upstreams_answer() {
    relay_settles_at_its_upstreams_answer(true);
}

fn relay_settles_at_its_upstreams_answer(strict: bool) {
    let net = Net::new();
    let answer = answer_after_the_worker_moved_past_it(&net, strict, WorkerWrite::Unrelated);
    assert!(answer.authority, "strict={strict}");
    assert_eq!(answer.through, 1, "strict={strict}: the answer's cut");
    assert_eq!(answer.rows.len(), 1, "strict={strict}");

    for _ in 0..3 {
        net.pump();
    }
    net.since.borrow_mut().clear();
    let next = tab_read(&net, &Query::from("notes"), strict);
    let asked = net.since.borrow().clone();
    assert!(!asked.is_empty(), "strict={strict}: the tab asked again");
    assert!(
        asked
            .iter()
            .all(|since| since.is_none_or(|since| since <= 1)),
        "strict={strict}: resumed from {asked:?}, past the answer's cut"
    );
    assert!(next.authority, "strict={strict}");
    assert_eq!(next.rows.len(), 2, "strict={strict}: both notes");
}

/// Contract: when the worker's store holds a row of the result accepted
/// past its upstream's answer (its own note, at 3), the answer does not
/// back what the worker serves: the worker settles at its own position,
/// not globally, and the tab's read reports that the authority did not
/// answer it (it lacks the note accepted at 2).
#[test]
fn a_relay_answer_with_rows_past_its_upstreams_answer_is_not_global() {
    for strict in [false, true] {
        let net = Net::new();
        let answer = answer_after_the_worker_moved_past_it(&net, strict, WorkerWrite::InResult);
        assert!(!answer.authority, "strict={strict}");
        assert_eq!(
            answer.rows.len(),
            2,
            "strict={strict}: first and the worker's"
        );
        assert!(
            net.settled.borrow().iter().any(|global| !global),
            "strict={strict}: settled as the worker's own"
        );
    }
}

/// Contract: a tab's read that admits its rows by other rows (tasks of an
/// open project) is answered by the core with the rows it left out, which
/// the worker then asks for whole. If the worker's link fails before they
/// arrive, the worker serves the tab from its store, and that answer is not
/// the global authority's, though the core answered it globally. Once they
/// arrive, it is.
///
/// ```text
/// tab ──Read──► worker ──Read──► core ──Settled{global, left out}──► worker
/// worker ──asks whole──► core (unanswered); link fails
/// worker ──Settled{!global}──► tab
/// ```
#[test]
fn a_relays_answer_whose_owed_rows_never_arrived_is_not_global() {
    for fail in [false, true] {
        let net = Net::new();
        let project = block_on(net.worker.insert(
            "projects",
            BTreeMap::from([("status".into(), Value::from("open"))]),
            Default::default(),
        ))
        .unwrap()
        .row_uuid();
        let task = block_on(net.worker.insert(
            "tasks",
            BTreeMap::from([
                ("title".into(), Value::from("t")),
                ("project".into(), Value::Uuid(project.0)),
            ]),
            Default::default(),
        ))
        .unwrap()
        .row_uuid();
        net.pump();
        net.pump();
        block_on(net.core.update(
            "projects",
            project,
            BTreeMap::from([("status".into(), Value::from("closed"))]),
            Default::default(),
        ))
        .unwrap();
        net.pump();
        net.settled.borrow_mut().clear();

        let query = Query::from("tasks")
            .filter(eq(col("id"), lit(Value::Uuid(task.0))))
            .array_subquery(
                ArraySubquery::new("project", "projects", "id", "project")
                    .filter(eq(col("status"), lit(Value::from("open"))))
                    .requirement(ArraySubqueryRequirement::AtLeastOne),
            );
        let open = OpenTransactionId::new();
        block_on(net.tab.begin_serializable(open)).unwrap();
        let prepared = net.tab.prepare_query(&query).unwrap();
        let tx = net.tab.tx_ref(open);
        let mut read = pin!(tx.ledger_read(&prepared));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(read.as_mut().poll(&mut cx).is_pending());
        // The tab asks the worker, the worker asks the core, the core
        // answers, and the worker asks for the rows left out whole.
        block_on(net.tab.tick()).unwrap();
        block_on(net.worker.tick()).unwrap();
        block_on(net.core.tick()).unwrap();
        block_on(net.worker.tick()).unwrap();
        block_on(net.tab.tick()).unwrap();
        assert!(read.as_mut().poll(&mut cx).is_pending());
        assert!(
            net.settled.borrow().is_empty(),
            "fail={fail}: the worker waits for the rows it asked for whole"
        );
        if fail {
            block_on(net.worker.set_remote_link_hint(RemoteLinkHint::Failed));
        }
        let mut answer = None;
        for _ in 0..20 {
            if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
                answer = Some(result.unwrap());
                break;
            }
            if fail {
                net.pump_without_core();
            } else {
                net.pump();
            }
        }
        let answer = answer.expect("the worker serves the tab");
        net.tab.abandon_transaction_handle(open).unwrap();
        let settled = net.settled.borrow().clone();
        assert_eq!(settled, vec![!fail], "fail={fail}");
        assert_eq!(answer.authority, !fail, "fail={fail}");
        assert!(answer.rows.is_empty(), "fail={fail}");
    }
}

fn cells(text: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("body".to_owned(), Value::String(text.to_owned()))])
}

/// What the worker does to the note it holds while the core's answer waits
/// in its inbox.
#[derive(Clone, Copy, Debug)]
enum Change {
    /// Renamed out of the read's filter, accepted by the core.
    MoveOut,
    /// Deleted, accepted by the core.
    Delete,
    /// Renamed out of the filter, still pending when the worker serves.
    PendingMoveOut,
}

/// The tab ledger-reads `notes where body = "x"` through the worker, which
/// already holds the matching note. The core answers at 1, with the note.
/// While the answer waits in the worker's inbox, the worker changes the
/// note (`change`); the worker then takes the answer (and the change's
/// fate, when accepted) in one tick and serves the tab. Returns the tab's
/// answer and the `global` of each `Settled` the worker sent it.
///
/// ```text
/// tab ──ledger read──► worker ──Read──► core: Settled{through 1, [note]} (held)
/// worker renames/deletes the note (accepted at 2, or still pending)
/// worker takes the answer ──Settled──► tab
/// ```
fn note_changed_past_the_answer(strict: bool, change: Change) -> (LedgerRead, Vec<bool>) {
    let net = Net::new();
    let id = block_on(net.core.insert("notes", cells("x"), Default::default()))
        .unwrap()
        .row_uuid();
    net.pump();
    let query = Query::from("notes").filter(eq(col("body"), lit("x")));
    // A first read through the worker: it holds the note.
    let first = tab_read(&net, &query, strict);
    assert_eq!(first.rows.len(), 1);
    for _ in 0..3 {
        net.pump();
    }
    net.settled.borrow_mut().clear();

    let open = OpenTransactionId::new();
    block_on(net.tab.begin_serializable(open)).unwrap();
    let prepared = net.tab.prepare_query(&query).unwrap();
    let tx = net.tab.tx_ref(open);
    let mut read = pin!(async {
        if strict {
            tx.ledger_read_from_authority(&prepared).await
        } else {
            tx.ledger_read(&prepared).await
        }
    });
    let mut cx = Context::from_waker(Waker::noop());
    assert!(read.as_mut().poll(&mut cx).is_pending());
    block_on(net.tab.tick()).unwrap();
    block_on(net.worker.tick()).unwrap();
    assert!(read.as_mut().poll(&mut cx).is_pending());
    net.held.set(true);
    block_on(net.core.tick()).unwrap();
    match change {
        Change::MoveOut | Change::PendingMoveOut => {
            block_on(
                net.worker
                    .update("notes", id, cells("y"), Default::default()),
            )
            .unwrap();
        }
        Change::Delete => {
            block_on(net.worker.delete("notes", id, Default::default())).unwrap();
        }
    }
    if !matches!(change, Change::PendingMoveOut) {
        block_on(net.worker.tick()).unwrap();
        block_on(net.core.tick()).unwrap();
    }
    net.held.set(false);
    let mut answer = None;
    for _ in 0..20 {
        block_on(net.worker.tick()).unwrap();
        block_on(net.tab.tick()).unwrap();
        if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
            answer = Some(result.unwrap());
            break;
        }
    }
    net.tab.abandon_transaction_handle(open).unwrap();
    let settled = net.settled.borrow().clone();
    (answer.expect("the worker serves the tab"), settled)
}

/// Contract: a row that left the result after the upstream's answer (the
/// worker renamed it out of the filter, or deleted it, and the core
/// accepted that) is missing from what the worker serves, though the
/// answer at 1 lists it. Nothing the worker serves is past the answer,
/// but its store is: the worker settles as its own, and the tab's read is
/// not the authority's.
#[test]
fn a_row_that_left_the_result_after_the_answer_is_not_the_authoritys() {
    for strict in [false, true] {
        for change in [Change::MoveOut, Change::Delete] {
            let (answer, settled) = note_changed_past_the_answer(strict, change);
            assert!(!answer.authority, "strict={strict} {change:?}");
            assert!(
                settled.iter().all(|global| !global),
                "strict={strict} {change:?}: {settled:?}"
            );
        }
    }
}

/// Contract: the same while the worker's rename is still pending: its own
/// pending version takes the row out of what it serves, and the tab's read
/// is not the authority's.
#[test]
fn a_pending_move_out_at_the_relay_is_not_the_authoritys() {
    for strict in [false, true] {
        let (answer, settled) = note_changed_past_the_answer(strict, Change::PendingMoveOut);
        assert!(!answer.authority, "strict={strict}");
        assert!(
            settled.iter().all(|global| !global),
            "strict={strict}: {settled:?}"
        );
    }
}

/// Contract: a related row's change after the answer counts too. The tab
/// reads tasks of an open project; the core answers with the task. While
/// the answer waits, the worker closes the project and the core accepts it.
/// The worker serves no task, but the answer listed it: the tab's read is
/// not the authority's.
#[test]
fn a_related_row_changed_after_the_answer_is_not_the_authoritys() {
    for strict in [false, true] {
        let net = Net::new();
        let project = block_on(net.core.insert(
            "projects",
            BTreeMap::from([("status".into(), Value::from("open"))]),
            Default::default(),
        ))
        .unwrap()
        .row_uuid();
        block_on(net.core.insert(
            "tasks",
            BTreeMap::from([
                ("title".into(), Value::from("t")),
                ("project".into(), Value::Uuid(project.0)),
            ]),
            Default::default(),
        ))
        .unwrap();
        net.pump();
        let query = Query::from("tasks").array_subquery(
            ArraySubquery::new("project", "projects", "id", "project")
                .filter(eq(col("status"), lit(Value::from("open"))))
                .requirement(ArraySubqueryRequirement::AtLeastOne),
        );
        let first = tab_read(&net, &query, strict);
        assert_eq!(first.rows.len(), 1, "strict={strict}");
        for _ in 0..3 {
            net.pump();
        }
        net.settled.borrow_mut().clear();
        let open = OpenTransactionId::new();
        block_on(net.tab.begin_serializable(open)).unwrap();
        let prepared = net.tab.prepare_query(&query).unwrap();
        let tx = net.tab.tx_ref(open);
        let mut read = pin!(async {
            if strict {
                tx.ledger_read_from_authority(&prepared).await
            } else {
                tx.ledger_read(&prepared).await
            }
        });
        let mut cx = Context::from_waker(Waker::noop());
        assert!(read.as_mut().poll(&mut cx).is_pending());
        block_on(net.tab.tick()).unwrap();
        block_on(net.worker.tick()).unwrap();
        assert!(read.as_mut().poll(&mut cx).is_pending());
        net.held.set(true);
        block_on(net.core.tick()).unwrap();
        block_on(net.worker.update(
            "projects",
            project,
            BTreeMap::from([("status".into(), Value::from("closed"))]),
            Default::default(),
        ))
        .unwrap();
        block_on(net.worker.tick()).unwrap();
        block_on(net.core.tick()).unwrap();
        net.held.set(false);
        let mut answer = None;
        for _ in 0..20 {
            block_on(net.worker.tick()).unwrap();
            block_on(net.tab.tick()).unwrap();
            if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
                answer = Some(result.unwrap());
                break;
            }
        }
        net.tab.abandon_transaction_handle(open).unwrap();
        let answer = answer.expect("the worker serves the tab");
        assert!(!answer.authority, "strict={strict}");
        let settled = net.settled.borrow().clone();
        assert!(
            settled.iter().all(|global| !global),
            "strict={strict}: {settled:?}"
        );
    }
}

/// Contract: after the worker settled the tab's read at its upstream's
/// answer (1, while the worker moved on to 3), the tab's next reads (a
/// present read, and a read at a snapshot another read pinned first),
/// each twice so the second resumes from what the first stored, see both
/// notes, and resume from no later than what an answer backed.
#[test]
fn reads_after_a_relayed_answer_resume_without_skipping_rows() {
    for strict in [false, true] {
        for pinned in [false, true] {
            let net = Net::new();
            let answer =
                answer_after_the_worker_moved_past_it(&net, strict, WorkerWrite::Unrelated);
            assert_eq!(answer.through, 1);
            for _ in 0..3 {
                net.pump();
            }
            for round in 0..2 {
                net.since.borrow_mut().clear();
                let open = OpenTransactionId::new();
                block_on(net.tab.begin_serializable(open)).unwrap();
                let tx = net.tab.tx_ref(open);
                let mut cx = Context::from_waker(Waker::noop());
                if pinned {
                    let other = net.tab.prepare_query(&Query::from("other")).unwrap();
                    let mut pin_read = pin!(tx.all_prepared(&other));
                    let mut done = false;
                    for _ in 0..20 {
                        if let Poll::Ready(result) = pin_read.as_mut().poll(&mut cx) {
                            result.unwrap();
                            done = true;
                            break;
                        }
                        net.pump();
                    }
                    assert!(done, "the pinning read answers");
                }
                let prepared = net.tab.prepare_query(&Query::from("notes")).unwrap();
                let mut read = pin!(async {
                    if strict {
                        tx.ledger_read_from_authority(&prepared).await
                    } else {
                        tx.ledger_read(&prepared).await
                    }
                });
                let mut next = None;
                for _ in 0..20 {
                    if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
                        next = Some(result.unwrap());
                        break;
                    }
                    net.pump();
                }
                let next = next.expect("answered");
                net.tab.abandon_transaction_handle(open).unwrap();
                let case = format!("strict={strict} pinned={pinned} round={round}");
                assert_eq!(next.rows.len(), 2, "{case}: both notes");
                assert!(
                    !next.authority || next.rows.iter().all(|(_, at)| *at <= next.through),
                    "{case}"
                );
            }
        }
    }
}
