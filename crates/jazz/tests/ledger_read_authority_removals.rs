//! A relay that settles a session's one-shot read at its upstream's answer
//! (see `ledger_read_authority_relay`) serves it from its own store. A row
//! that store dropped or hid after the answer, without holding a newer
//! version of it, leaves no trace in the tables' positions; the relay
//! counts such removals per table, and an answer whose read depends on a
//! table with a removal since it arrived is the relay's own, not the
//! authority's. A removal the answer itself caused (the relay dropping a
//! row the answer no longer lists) is the answer's, and leaves it global.
//!
//! The read depends on the tables it reads and those its includes and
//! relations read.

use crate::common::{allow_all_policies, compile_schema};

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::db::{
    Db, DbConfig, DbIdentity, ReadOpts, ReadTier, RemoteLinkHint, SyncMessage, Transport, block_on,
    duplex,
};
use jazz::e2ee::LedgerRead;
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{ArraySubquery, ArraySubqueryRequirement, Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnType, HistoryPolicy, OpenTransactionId, PolicyExpr, SchemaBuilder, TablePolicies,
    TableSchemaBuilder,
};
use jazz::wire::TransportError;

const CORE: u8 = 0xc0;
const WORKER: u8 = 0xb0;
const ALICE: u8 = 0xa1;

fn author(node: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([node; 16])
}

fn subject(node: u8) -> String {
    author(node).principal_parts().1
}

/// `column = session.identity.subject`.
fn is_me(column: &str) -> PolicyExpr {
    PolicyExpr::eq_session(column, vec!["identity".into(), "subject".into()])
}

/// Notes, other rows, and tasks of a project; everyone reads and writes
/// them.
fn open_schema() -> JazzSchema {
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

/// Tasks of a project, and projects read by whoever holds a grant.
fn granted_schema() -> JazzSchema {
    let granted = PolicyExpr::Exists {
        table: "grants".to_owned(),
        condition: Box::new(is_me("grantee")),
    };
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("other")
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("grants")
                    .column("grantee", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("projects")
                    .column("status", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(granted)
                            .with_insert(PolicyExpr::True)
                            .with_update(Some(PolicyExpr::True), PolicyExpr::True)
                            .with_delete(PolicyExpr::True),
                    ),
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

/// Notes with an owner and a reviewer, read by either; the reviewer also
/// reads the history of alice's notes they reviewed.
fn reviewed_schema() -> JazzSchema {
    let alices = PolicyExpr::eq_literal("owner", jazz::tools::Value::Text(subject(ALICE)));
    let history = HistoryPolicy::now_past(Some(alices), Some(is_me("reviewer")));
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("owner", ColumnType::Text)
                    .column("reviewer", ColumnType::Text)
                    .column("title", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::Or(vec![is_me("owner"), is_me("reviewer")]))
                            .with_insert(PolicyExpr::True)
                            .with_update(Some(PolicyExpr::True), PolicyExpr::True)
                            .with_history(HistoryPolicy::Rule(history)),
                    ),
            )
            .build(),
    )
}

fn open(schema: JazzSchema, node: u8, author: AuthorSubject) -> Db {
    block_on(Db::open(
        DbConfig::new(
            schema,
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author,
            },
        )
        .with_clock(|| jazz::db::shard::HLC_EPOCH_MS),
    ))
    .unwrap()
}

fn text(column: &str, value: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([(column.to_owned(), Value::String(value.to_owned()))])
}

fn insert(db: &Db, table: &str, cells: BTreeMap<String, Value>) -> RowUuid {
    block_on(db.insert(table, cells, Default::default()))
        .unwrap()
        .row_uuid()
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

    fn features(&self) -> jazz::wire::WireFeatures {
        self.inner.features()
    }

    fn features_known(&self) -> bool {
        self.inner.features_known()
    }
}

/// The worker's end of the tab's session: records the `global` of each
/// `Settled` it sends the tab.
struct Tap {
    inner: Box<dyn Transport>,
    settled: Rc<RefCell<Vec<bool>>>,
}

impl Transport for Tap {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if let SyncMessage::Settled { global, .. } = &message {
            self.settled.borrow_mut().push(*global);
        }
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inner.try_recv()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        self.inner.features()
    }

    fn features_known(&self) -> bool {
        self.inner.features_known()
    }
}

/// The authority, a worker relaying to it, and a tab behind the worker,
/// over links that negotiated this build's wire features (the authority
/// tells a replica holding a row's history that its current version is
/// hidden only over one that did).
struct Net {
    core: Db,
    worker: Db,
    tab: Db,
    held: Rc<Cell<bool>>,
    settled: Rc<RefCell<Vec<bool>>>,
    _links: (jazz::db::Upstream, jazz::db::Upstream),
}

impl Net {
    fn new(schema: fn() -> JazzSchema) -> Self {
        Self::with(schema, author(WORKER), author(WORKER))
    }

    /// The worker runs as `relay`, and the tab connects to it as `tab`: a
    /// worker serves its own identity, and a system one (a server relaying
    /// to its upstream) serves any, under each one's read policies.
    fn with(schema: fn() -> JazzSchema, relay: AuthorSubject, tab: AuthorSubject) -> Self {
        let core = open(schema(), CORE, AuthorSubject::SYSTEM);
        let worker = open(schema(), WORKER, relay);
        let held = Rc::new(Cell::new(false));
        let (client_side, server_side) = duplex();
        let up = block_on(worker.connect_upstream(Box::new(Hold {
            inner: client_side,
            held: Rc::clone(&held),
        })));
        block_on(core.accept_subscriber(server_side, relay)).unwrap();
        block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
        let tab_identity = tab;
        let tab = open(schema(), WORKER + 1, tab_identity);
        block_on(tab.set_non_durable_client());
        let (client_side, server_side) = duplex();
        let tab_up = block_on(tab.connect_upstream(client_side));
        block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
        let settled = Rc::new(RefCell::new(Vec::new()));
        block_on(worker.accept_subscriber(
            Box::new(Tap {
                inner: server_side,
                settled: Rc::clone(&settled),
            }),
            tab_identity,
        ))
        .unwrap();
        let net = Self {
            core,
            worker,
            tab,
            held,
            settled,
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

    fn settle(&self) {
        for _ in 0..3 {
            self.pump();
        }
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

/// The tab ledger-reads `query` through the worker. The core answers the
/// worker's ask; while the answer waits in the worker's inbox, `meanwhile`
/// runs (it may tick the core and the worker, whose upstream inbox stays
/// held). The worker then takes everything held in one tick and serves the
/// tab. Returns the tab's answer and the `global` of each `Settled` the
/// worker sent it.
///
/// ```text
/// tab ──ledger read──► worker ──Read──► core: Settled{through n} (held)
/// meanwhile: the core and the worker move on (held)
/// worker takes all of it ──Settled──► tab
/// ```
fn served_after(
    net: &Net,
    query: &Query,
    strict: bool,
    meanwhile: impl FnOnce(&mut Context<'_>),
) -> (LedgerRead, Vec<bool>) {
    served_after_in(net, query, strict, false, meanwhile)
}

/// [`served_after`]; `pinned`, in a transaction whose snapshot a read of
/// `other` pinned first, so the read is answered and served as of it.
fn served_after_in(
    net: &Net,
    query: &Query,
    strict: bool,
    pinned: bool,
    meanwhile: impl FnOnce(&mut Context<'_>),
) -> (LedgerRead, Vec<bool>) {
    let open = OpenTransactionId::new();
    block_on(net.tab.begin_serializable(open)).unwrap();
    let tx = net.tab.tx_ref(open);
    if pinned {
        let other = net.tab.prepare_query(&Query::from("other")).unwrap();
        pump_until(net, pin!(tx.all_prepared(&other))).unwrap();
        net.settle();
    }
    net.settled.borrow_mut().clear();
    let prepared = net.tab.prepare_query(query).unwrap();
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
    // The core answers; the answer waits in the worker's inbox.
    net.held.set(true);
    block_on(net.core.tick()).unwrap();
    meanwhile(&mut cx);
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

fn assert_not_global(answer: &LedgerRead, settled: &[bool], case: &str) {
    assert!(!answer.authority, "{case}");
    assert!(settled.iter().all(|global| !global), "{case}: {settled:?}");
}

/// Contract: the core deletes the note (2) after answering the tab's read
/// at 1 with it. The worker learns of the deletion only through another
/// one-shot of its own, answered at 2 without the note, which drops the
/// note from its store: no version of it past the answer is left. The
/// worker takes both answers in one tick; what it serves the tab lacks the
/// note the answer at 1 lists, and the tab's read is not the authority's;
/// also for a read pinned at a snapshot taken before the deletion, which
/// the worker serves as of it.
///
/// ```text
/// tab ──ledger read──► worker ──Read──► core: Settled{1, [note]} (held)
/// core deletes the note (2); worker's own read: Settled{2, []} (held)
/// worker takes both: the note leaves its store ──Settled{!global}──► tab
/// ```
#[test]
fn a_row_another_answer_dropped_after_the_answer_is_not_the_authoritys() {
    for (strict, pinned) in [(false, false), (true, false), (false, true), (true, true)] {
        let net = Net::new(open_schema);
        let id = insert(&net.core, "notes", text("body", "x"));
        net.pump();
        let query = Query::from("notes").filter(eq(col("body"), lit("x")));
        assert_eq!(tab_read(&net, &query, strict).rows.len(), 1);
        net.settle();
        let own_query = postcard::to_allocvec(&Query::from("notes")).unwrap();
        let mut own = pin!(net.worker.all_serialized_query(
            &own_query,
            ReadOpts::for_read_tier(ReadTier::Remote),
            None,
            None,
            None,
        ));
        let (answer, settled) = served_after_in(&net, &query, strict, pinned, |cx| {
            block_on(net.core.delete("notes", id, Default::default())).unwrap();
            block_on(net.core.tick()).unwrap();
            // The worker's own read of every note, answered at 2.
            assert!(own.as_mut().poll(cx).is_pending());
            block_on(net.worker.tick()).unwrap();
            block_on(net.core.tick()).unwrap();
        });
        assert_not_global(
            &answer,
            &settled,
            &format!("strict={strict} pinned={pinned}"),
        );
    }
}

/// Contract: the note the worker reviews becomes unreadable to it (2) after
/// the core answered the tab's read at 1 with it. The core tells the
/// worker, whose live query holds the note, that it lost access, and the
/// worker drops it. What the worker serves the tab lacks the note, and the
/// tab's read is not the authority's.
///
/// ```text
/// tab ──ledger read──► worker ──Read──► core: Settled{1, [note]} (held)
/// core: the note's reviewer changes (2) ──AccessLost──► worker (held)
/// worker takes both: the note leaves its store ──Settled{!global}──► tab
/// ```
#[test]
fn a_row_the_relay_lost_access_to_after_the_answer_is_not_the_authoritys() {
    for strict in [false, true] {
        let net = Net::new(reviewed_schema);
        let (answer, settled) = reviewed_note_lost_after_the_answer(&net, strict, Lost::Access);
        assert_not_global(&answer, &settled, &format!("strict={strict}"));
    }
}

/// Contract: the same, where the worker's live query holds the note's
/// history: the core tells it the current version (2) is hidden from it,
/// and the worker keeps the version it holds, for history, but hides it
/// from reads of current rows; nothing newer is written. What it serves
/// the tab lacks the note, and the tab's read is not the authority's.
///
/// ```text
/// tab ──ledger read──► worker ──Read──► core: Settled{1, [note]} (held)
/// core: the note's reviewer changes (2) ──CurrentHidden{2}──► worker (held)
/// worker takes both: the note is hidden ──Settled{!global}──► tab
/// ```
#[test]
fn a_row_hidden_from_the_relay_after_the_answer_is_not_the_authoritys() {
    for strict in [false, true] {
        let net = Net::new(reviewed_schema);
        let (answer, settled) = reviewed_note_lost_after_the_answer(&net, strict, Lost::Hidden);
        assert_not_global(&answer, &settled, &format!("strict={strict}"));
    }
}

/// How the worker learns it may no longer read the note's current version.
#[derive(Clone, Copy)]
enum Lost {
    /// Its live query of the note is told it lost access.
    Access,
    /// Its live query of the note's history is told the current version
    /// is hidden.
    Hidden,
}

/// Alice's note, reviewed by the worker; the tab reads every note through
/// the worker, and the core takes the worker off the note after answering
/// at 1. The worker learns it as `lost` says.
fn reviewed_note_lost_after_the_answer(
    net: &Net,
    strict: bool,
    lost: Lost,
) -> (LedgerRead, Vec<bool>) {
    let reviewed = |reviewer: &str| {
        BTreeMap::from([
            ("owner".to_owned(), Value::String(subject(ALICE))),
            ("reviewer".to_owned(), Value::String(reviewer.to_owned())),
            ("title".to_owned(), Value::String("t".to_owned())),
        ])
    };
    let id = insert(&net.core, "notes", reviewed(&subject(WORKER)));
    let the_note = |table: &str| {
        let query = Query::from(table).filter(eq(col("id"), lit(Value::Uuid(id.0))));
        net.worker.prepare_query(&query).unwrap()
    };
    let table = match lost {
        Lost::Access => "notes",
        Lost::Hidden => "history.notes",
    };
    let _live = block_on(net.worker.subscribe(&the_note(table), ReadOpts::default())).unwrap();
    net.settle();
    let query = Query::from("notes");
    assert_eq!(tab_read(net, &query, strict).rows.len(), 1);
    net.settle();
    served_after(net, &query, strict, |_| {
        block_on(
            net.core
                .update("notes", id, reviewed(""), Default::default()),
        )
        .unwrap();
        block_on(net.core.tick()).unwrap();
    })
}

/// Contract: a row the worker drops because the answer itself no longer
/// lists it is the answer's doing: the worker held a note the core has
/// deleted since, and the core's answer at 2, without it, drops it. What
/// the worker serves is what the answer lists, and the tab's read is the
/// authority's.
///
/// ```text
/// tab ──ledger read──► worker (holds the note) ──Read──► core (deleted it at 2)
/// core: Settled{2, []} ──► worker drops the note ──Settled{global}──► tab
/// ```
#[test]
fn a_row_the_answer_itself_dropped_leaves_it_the_authoritys() {
    for strict in [false, true] {
        let net = Net::new(open_schema);
        let id = insert(&net.core, "notes", text("body", "x"));
        net.pump();
        let query = Query::from("notes").filter(eq(col("body"), lit("x")));
        assert_eq!(tab_read(&net, &query, strict).rows.len(), 1);
        net.settle();
        block_on(net.core.delete("notes", id, Default::default())).unwrap();
        block_on(net.core.tick()).unwrap();
        let (answer, settled) = served_after(&net, &query, strict, |_| {});
        assert!(answer.authority, "strict={strict}");
        assert!(answer.rows.is_empty(), "strict={strict}");
        assert!(settled.contains(&true), "strict={strict}: {settled:?}");
    }
}

/// A project with one task.
fn project_with_a_task(net: &Net) -> RowUuid {
    let project = insert(&net.core, "projects", text("status", "open"));
    insert(
        &net.core,
        "tasks",
        BTreeMap::from([
            ("title".into(), Value::from("t")),
            ("project".into(), Value::Uuid(project.0)),
        ]),
    );
    net.settle();
    project
}

/// Contract: a table the read reaches only through an include counts: the
/// tab reads tasks with their project included; after the core's answer,
/// the worker changes the project and the core accepts it. The worker
/// serves the project past the answer, and the tab's read is not the
/// authority's.
#[test]
fn an_included_row_changed_after_the_answer_is_not_the_authoritys() {
    for strict in [false, true] {
        let net = Net::new(open_schema);
        let project = project_with_a_task(&net);
        let query = Query::from("tasks").include("project");
        assert_eq!(tab_read(&net, &query, strict).rows.len(), 1);
        net.settle();
        let (answer, settled) = served_after(&net, &query, strict, |_| {
            block_on(net.worker.update(
                "projects",
                project,
                text("status", "closed"),
                Default::default(),
            ))
            .unwrap();
            block_on(net.worker.tick()).unwrap();
            block_on(net.core.tick()).unwrap();
        });
        assert_not_global(&answer, &settled, &format!("strict={strict}"));
    }
}

/// Tasks, each with its open project as an optional relation: a task
/// without one stays in the result.
fn tasks_with_open_project() -> Query {
    Query::from("tasks").array_subquery(
        ArraySubquery::new("project", "projects", "id", "project")
            .filter(eq(col("status"), lit(Value::from("open"))))
            .requirement(ArraySubqueryRequirement::Optional),
    )
}

/// Contract: a table the read reaches only through an optional relation
/// counts: the tab reads tasks with their open project; after the core's
/// answer, the worker closes the project and the core accepts it. The task
/// stays in the result, without its project; the tab's read is not the
/// authority's.
#[test]
fn an_optional_related_row_changed_after_the_answer_is_not_the_authoritys() {
    for strict in [false, true] {
        let net = Net::new(open_schema);
        let project = project_with_a_task(&net);
        let query = tasks_with_open_project();
        assert_eq!(tab_read(&net, &query, strict).rows.len(), 1);
        net.settle();
        let (answer, settled) = served_after(&net, &query, strict, |_| {
            block_on(net.worker.update(
                "projects",
                project,
                text("status", "closed"),
                Default::default(),
            ))
            .unwrap();
            block_on(net.worker.tick()).unwrap();
            block_on(net.core.tick()).unwrap();
        });
        assert_not_global(&answer, &settled, &format!("strict={strict}"));
    }
}

/// How the note leaves `body = "x"` after the tab's transaction pinned
/// its snapshot.
#[derive(Clone, Copy, Debug)]
enum Left {
    /// The worker renames it, and the core accepts that.
    MovedOut,
    /// The worker deletes it, and the core accepts that.
    Deleted,
    /// The core deletes it; the worker learns that from another one-shot
    /// of its own, whose listing drops it.
    Evicted,
}

/// Contract: the tab pins its transaction's snapshot S (a read of
/// `other`), the note then leaves `body = "x"` past S (`left`), and the tab
/// ledger-reads `body = "x"` at S. At S the note is in the result: the
/// tab's read lists it, or is not the authority's.
///
/// ```text
/// tab pins S; the note leaves the result past S
/// tab ──ledger read at S──► worker ──Read{at S}──► core: Settled{S, [note]}
/// worker serves from its store as of S ──Settled──► tab: note, or not authority
/// ```
#[test]
fn a_pinned_read_after_the_row_left_the_result_lists_it_or_is_not_the_authoritys() {
    for strict in [false, true] {
        for left in [Left::MovedOut, Left::Deleted, Left::Evicted] {
            let net = Net::new(open_schema);
            let id = insert(&net.core, "notes", text("body", "x"));
            net.pump();
            let query = Query::from("notes").filter(eq(col("body"), lit("x")));
            assert_eq!(tab_read(&net, &query, strict).rows.len(), 1);
            net.settle();
            let open = OpenTransactionId::new();
            block_on(net.tab.begin_serializable(open)).unwrap();
            let tx = net.tab.tx_ref(open);
            let other = net.tab.prepare_query(&Query::from("other")).unwrap();
            {
                let pin_read = pin!(tx.all_prepared(&other));
                pump_until(&net, pin_read).unwrap();
            }
            let all = postcard::to_allocvec(&Query::from("notes")).unwrap();
            match left {
                Left::MovedOut => {
                    block_on(
                        net.worker
                            .update("notes", id, text("body", "y"), Default::default()),
                    )
                    .unwrap();
                }
                Left::Deleted => {
                    block_on(net.worker.delete("notes", id, Default::default())).unwrap();
                }
                Left::Evicted => {
                    block_on(net.core.delete("notes", id, Default::default())).unwrap();
                    let mut own = pin!(net.worker.all_serialized_query(
                        &all,
                        ReadOpts::for_read_tier(ReadTier::Remote),
                        None,
                        None,
                        None,
                    ));
                    pump_until(&net, own.as_mut()).unwrap();
                }
            }
            net.settle();
            let prepared = net.tab.prepare_query(&query).unwrap();
            let mut read = pin!(async {
                if strict {
                    tx.ledger_read_from_authority(&prepared).await
                } else {
                    tx.ledger_read(&prepared).await
                }
            });
            let answer = pump_until(&net, read.as_mut()).unwrap();
            net.tab.abandon_transaction_handle(open).unwrap();
            assert!(
                !answer.authority || answer.rows.len() == 1,
                "strict={strict} {left:?}: authority={} rows={}",
                answer.authority,
                answer.rows.len()
            );
        }
    }
}

/// `future`, polled with every hop pumped between polls until it completes
/// (a bounded number of rounds: every hop answers within a few ticks).
fn pump_until<F: Future>(net: &Net, mut future: std::pin::Pin<&mut F>) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..30 {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        net.pump();
    }
    panic!("not done within 30 rounds")
}

/// Contract: a system worker serves alice's tab under her read policies,
/// evaluated over the rows the worker holds for itself; the rows those
/// policies read need not be among them. Its answers to her are its own,
/// never the authority's, before and after a row her policies read
/// changes. Here she reads tasks with their open project, readable through
/// her grant, and the worker deletes the grant after the core's answer.
///
/// ```text
/// alice's tab ──ledger read──► system worker ──Read──► core: Settled{n, [task]} (held)
/// worker deletes alice's grant, accepted (held)
/// worker serves under alice's policies ──Settled{!global}──► tab
/// ```
#[test]
fn a_relations_policy_row_changed_after_the_answer_is_not_the_authoritys() {
    for strict in [false, true] {
        let net = Net::with(granted_schema, AuthorSubject::SYSTEM, author(ALICE));
        let grant = insert(&net.core, "grants", text("grantee", &subject(ALICE)));
        project_with_a_task(&net);
        let query = tasks_with_open_project();
        let first = tab_read(&net, &query, strict);
        assert_eq!(first.rows.len(), 1, "strict={strict}");
        assert!(!first.authority, "strict={strict}");
        net.settle();
        let (answer, settled) = served_after(&net, &query, strict, |_| {
            block_on(net.worker.delete("grants", grant, Default::default())).unwrap();
            block_on(net.worker.tick()).unwrap();
            block_on(net.core.tick()).unwrap();
        });
        assert_not_global(&answer, &settled, &format!("strict={strict}"));
    }
}

fn table(name: &str) -> TableSchemaBuilder {
    TableSchemaBuilder::new(name)
}

/// Read by whoever `select` admits; anyone writes.
fn select_only(select: PolicyExpr) -> TablePolicies {
    TablePolicies::new()
        .with_select(select)
        .with_insert(PolicyExpr::True)
        .with_update(Some(PolicyExpr::True), PolicyExpr::True)
        .with_delete(PolicyExpr::True)
}

/// `table` holds a row whose `column` is the reader.
fn exists_mine(table: &str, column: &str) -> PolicyExpr {
    PolicyExpr::Exists {
        table: table.to_owned(),
        condition: Box::new(is_me(column)),
    }
}

/// Chained policies: projects are read through a grant, and grants only
/// through a membership.
fn chained_schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                table("other")
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                table("members")
                    .column("who", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                table("grants")
                    .column("grantee", ColumnType::Text)
                    .policies(select_only(exists_mine("members", "who"))),
            )
            .table(
                table("projects")
                    .column("status", ColumnType::Text)
                    .policies(select_only(exists_mine("grants", "grantee"))),
            )
            .table(
                table("tasks")
                    .column("title", ColumnType::Text)
                    .fk_column("project", "projects")
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

/// Contract: the same with chained policies. Alice reads tasks that
/// require their open project; the project is hers through a grant, the
/// grant through a membership. After the core's answer, the worker deletes
/// her membership. Her reads through the system worker are not the
/// authority's, before or after.
#[test]
fn a_chained_policy_row_removed_after_the_answer_is_not_the_authoritys() {
    for strict in [false, true] {
        let net = Net::with(chained_schema, AuthorSubject::SYSTEM, author(ALICE));
        let member = insert(&net.core, "members", text("who", &subject(ALICE)));
        insert(&net.core, "grants", text("grantee", &subject(ALICE)));
        project_with_a_task(&net);
        let query = Query::from("tasks").array_subquery(
            ArraySubquery::new("project", "projects", "id", "project")
                .filter(eq(col("status"), lit(Value::from("open"))))
                .requirement(ArraySubqueryRequirement::AtLeastOne),
        );
        let first = tab_read(&net, &query, strict);
        assert!(!first.authority, "strict={strict}: first read");
        net.settle();
        let (answer, settled) = served_after(&net, &query, strict, |_| {
            block_on(net.worker.delete("members", member, Default::default())).unwrap();
            block_on(net.worker.tick()).unwrap();
            block_on(net.core.tick()).unwrap();
        });
        assert_not_global(&answer, &settled, &format!("strict={strict}"));
    }
}

/// Tasks of a project, projects of an org, and orgs read through a grant.
fn nested_schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                table("other")
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                table("grants")
                    .column("grantee", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                table("orgs")
                    .column("name", ColumnType::Text)
                    .policies(select_only(exists_mine("grants", "grantee"))),
            )
            .table(
                table("projects")
                    .column("status", ColumnType::Text)
                    .fk_column("org", "orgs")
                    .policies(allow_all_policies()),
            )
            .table(
                table("tasks")
                    .column("title", ColumnType::Text)
                    .fk_column("project", "projects")
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

/// Contract: the same with a policy two relations down. Alice reads tasks
/// with their project and the project's org, both optional or both
/// required; the org is hers through a grant, which the worker deletes
/// after the core's answer. Her reads through the system worker are not
/// the authority's, before or after.
#[test]
fn a_nested_relations_policy_row_removed_after_the_answer_is_not_the_authoritys() {
    for required in [false, true] {
        let requirement = if required {
            ArraySubqueryRequirement::AtLeastOne
        } else {
            ArraySubqueryRequirement::Optional
        };
        let query = Query::from("tasks").array_subquery(
            ArraySubquery::new("project", "projects", "id", "project")
                .requirement(requirement)
                .nested(ArraySubquery::new("org", "orgs", "id", "org").requirement(requirement)),
        );
        for strict in [false, true] {
            let case = format!("required={required} strict={strict}");
            let net = Net::with(nested_schema, AuthorSubject::SYSTEM, author(ALICE));
            let grant = insert(&net.core, "grants", text("grantee", &subject(ALICE)));
            let org = insert(&net.core, "orgs", text("name", "o"));
            let project = insert(
                &net.core,
                "projects",
                BTreeMap::from([
                    ("status".into(), Value::from("open")),
                    ("org".into(), Value::Uuid(org.0)),
                ]),
            );
            insert(
                &net.core,
                "tasks",
                BTreeMap::from([
                    ("title".into(), Value::from("t")),
                    ("project".into(), Value::Uuid(project.0)),
                ]),
            );
            net.settle();
            let first = tab_read(&net, &query, strict);
            assert!(!first.authority, "{case}: first read");
            net.settle();
            let (answer, settled) = served_after(&net, &query, strict, |_| {
                block_on(net.worker.delete("grants", grant, Default::default())).unwrap();
                block_on(net.worker.tick()).unwrap();
                block_on(net.core.tick()).unwrap();
            });
            assert_not_global(&answer, &settled, &case);
        }
    }
}

/// The worker's end of its upstream link: sends no commit while `held`.
struct NoCommits {
    inner: Box<dyn Transport>,
    held: Rc<Cell<bool>>,
}

impl Transport for NoCommits {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if self.held.get() && matches!(message, SyncMessage::Commit { .. }) {
            return Ok(());
        }
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inner.try_recv()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        self.inner.features()
    }

    fn features_known(&self) -> bool {
        self.inner.features_known()
    }
}

/// Contract: a row whose upstream's unsettled version a replica drops for
/// the accepted one under it is no removal. The tab pins a read's snapshot,
/// then holds the worker's unsettled edit of a second note (its commit not
/// sent on). The tab takes the worker's answer to its read at the
/// snapshot, then connects to the worker anew before the read completes:
/// it drops the unsettled version and shows the accepted one under it. Its
/// read lists the note the answer lists, and is the authority's.
///
/// ```text
/// worker edits the second note (unsettled, kept from the core) ──► tab
/// tab ──ledger read──► worker ──Read──► core ──Settled{1, [note]}──► tab
/// tab connects anew: the second note goes back to its accepted version
/// ```
#[test]
fn an_unsettled_version_dropped_after_the_answer_leaves_it_the_authoritys() {
    for strict in [false, true] {
        let core = open(open_schema(), CORE, AuthorSubject::SYSTEM);
        let worker = open(open_schema(), WORKER, author(WORKER));
        let held = Rc::new(Cell::new(false));
        let (client_side, server_side) = duplex();
        let _up = block_on(worker.connect_upstream(Box::new(NoCommits {
            inner: client_side,
            held: Rc::clone(&held),
        })));
        block_on(core.accept_subscriber(server_side, author(WORKER))).unwrap();
        block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
        let tab = open(open_schema(), WORKER + 1, author(WORKER));
        block_on(tab.set_non_durable_client());
        let attach = || {
            let (client_side, server_side) = duplex();
            let up = block_on(tab.connect_upstream(client_side));
            block_on(worker.accept_subscriber(server_side, author(WORKER))).unwrap();
            up
        };
        let tab_up = attach();
        block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
        let pump = || {
            for _ in 0..3 {
                block_on(tab.tick()).unwrap();
                block_on(worker.tick()).unwrap();
                block_on(core.tick()).unwrap();
                block_on(worker.tick()).unwrap();
                block_on(tab.tick()).unwrap();
            }
        };
        insert(&core, "notes", text("body", "x"));
        let second = insert(&core, "notes", text("body", "z"));
        let all = tab.prepare_query(&Query::from("notes")).unwrap();
        let _live =
            block_on(tab.subscribe(&all, ReadOpts::for_read_tier(ReadTier::Remote))).unwrap();
        pump();
        // The read's snapshot, pinned before the worker's edit.
        let open = OpenTransactionId::new();
        block_on(tab.begin_serializable(open)).unwrap();
        let tx = tab.tx_ref(open);
        let other = tab.prepare_query(&Query::from("other")).unwrap();
        {
            let mut pinning = pin!(tx.all_prepared(&other));
            let mut cx = Context::from_waker(Waker::noop());
            while pinning.as_mut().poll(&mut cx).is_pending() {
                pump();
            }
        }
        held.set(true);
        block_on(worker.update("notes", second, text("body", "w"), Default::default())).unwrap();
        pump();
        let bodies = |db: &Db| -> Vec<String> {
            let mut bodies: Vec<String> =
                block_on(db.all(&all, ReadOpts::for_read_tier(ReadTier::LocalOnly)))
                    .unwrap()
                    .iter()
                    .filter_map(|row| match row.cells().find(|(name, _)| *name == "body") {
                        Some((_, Some(Value::String(text)))) => Some(text.clone()),
                        _ => None,
                    })
                    .collect();
            bodies.sort();
            bodies
        };
        assert_eq!(
            bodies(&tab),
            ["w", "x"],
            "strict={strict}: the tab shows the worker's edit"
        );

        let query = Query::from("notes").filter(eq(col("body"), lit("x")));
        let prepared = tab.prepare_query(&query).unwrap();
        let mut read = pin!(async {
            if strict {
                tx.ledger_read_from_authority(&prepared).await
            } else {
                tx.ledger_read(&prepared).await
            }
        });
        let mut cx = Context::from_waker(Waker::noop());
        assert!(read.as_mut().poll(&mut cx).is_pending());
        // The tab asks; the worker asks the core, takes its answer and
        // serves the tab, which takes it.
        block_on(tab.tick()).unwrap();
        block_on(worker.tick()).unwrap();
        block_on(core.tick()).unwrap();
        block_on(worker.tick()).unwrap();
        block_on(tab.tick()).unwrap();
        // A new link: the tab drops the worker's unsettled version.
        assert!(tab.detach_connection(&tab_up));
        let _tab_up = attach();
        block_on(tab.tick()).unwrap();
        assert_eq!(
            bodies(&tab),
            ["x", "z"],
            "strict={strict}: back to the accepted version"
        );
        let answer = match read.as_mut().poll(&mut cx) {
            Poll::Ready(answer) => answer.unwrap(),
            Poll::Pending => panic!("strict={strict}: the read had its answer"),
        };
        tab.abandon_transaction_handle(open).unwrap();
        assert!(answer.authority, "strict={strict}");
        assert_eq!(answer.rows.len(), 1, "strict={strict}");
    }
}

/// Contract: a system worker settles alice's tab's subscription globally
/// only with the rows the authority lists for her. Alice's project is hers
/// through a grant, the grant through a membership; her tab subscribes to
/// tasks that require their open project, and the core moves on after.
#[test]
fn a_system_relays_subscription_for_another_identity_settles_globally_only_complete() {
    let net = Net::with(chained_schema, AuthorSubject::SYSTEM, author(ALICE));
    insert(&net.core, "members", text("who", &subject(ALICE)));
    insert(&net.core, "grants", text("grantee", &subject(ALICE)));
    project_with_a_task(&net);
    let query = Query::from("tasks").array_subquery(
        ArraySubquery::new("project", "projects", "id", "project")
            .filter(eq(col("status"), lit(Value::from("open"))))
            .requirement(ArraySubqueryRequirement::AtLeastOne),
    );
    let at_core = block_on(net.core.all_nested(
        &net.core.prepare_query(&query).unwrap(),
        ReadOpts::default(),
        Some(author(ALICE)),
    ))
    .unwrap()
    .len();
    let prepared = net.tab.prepare_query(&query).unwrap();
    net.settled.borrow_mut().clear();
    let _live = block_on(
        net.tab
            .subscribe(&prepared, ReadOpts::for_read_tier(ReadTier::Remote)),
    )
    .unwrap();
    net.settle();
    // A later write upstream settles the subscription again.
    insert(&net.core, "other", text("body", "z"));
    net.settle();
    let rows = block_on(net.tab.all_nested(
        &prepared,
        ReadOpts::for_read_tier(ReadTier::LocalOnly),
        None,
    ))
    .unwrap()
    .len();
    let settled = net.settled.borrow().clone();
    assert!(!settled.is_empty(), "the worker settled the subscription");
    assert!(
        rows == at_core || settled.iter().all(|global| !global),
        "settled globally with {rows} of {at_core} rows: {settled:?}"
    );
}
