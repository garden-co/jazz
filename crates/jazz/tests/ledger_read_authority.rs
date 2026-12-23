//! A ledger read says whether the global authority answered it
//! ([`jazz::e2ee::LedgerRead::authority`]): its rows are then complete
//! through its cut. A `LocalFirst` read whose link cannot answer is answered
//! by the replica instead, at the cut it knows, and says so. Behind a relay
//! (a worker serving its tabs), the relay's `Settled` carries whether its
//! upstream settled the read globally, so a tab's read reports the same.

use crate::common::duplex_transport::duplex;
use crate::common::{allow_all_policies, compile_schema};

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::db::{Db, DbConfig, DbIdentity, RemoteLinkHint, SyncMessage, Transport, block_on};
use jazz::e2ee::LedgerRead;
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};
use jazz::wire::TransportError;

const CORE: u8 = 0xc0;
const ALICE: u8 = 0xa0;
const WORKER: u8 = 0xb0;

fn schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("body", ColumnType::Text)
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

fn note(db: &Db, text: &str) {
    let cells = BTreeMap::from([("body".to_owned(), Value::String(text.to_owned()))]);
    block_on(db.insert("notes", cells, Default::default())).unwrap();
}

/// Records the `Settled` messages one side sends.
struct Tap {
    inner: Box<dyn Transport>,
    settled: Rc<RefCell<VecDeque<SyncMessage>>>,
}

impl Transport for Tap {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if matches!(message, SyncMessage::Settled { .. }) {
            self.settled.borrow_mut().push_back(message.clone());
        }
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inner.try_recv()
    }
}

/// A ledger read of every note in a new serializable transaction of `db`,
/// with `pump` run between polls until it answers (a bounded number of
/// rounds: every hop answers within a few ticks).
fn ledger_read(db: &Db, pump: impl Fn()) -> LedgerRead {
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    let prepared = db.prepare_query(&Query::from("notes")).unwrap();
    let tx = db.tx_ref(open);
    let mut read = pin!(tx.ledger_read(&prepared));
    let mut context = Context::from_waker(Waker::noop());
    let mut answer = None;
    for _ in 0..20 {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            answer = Some(result.unwrap());
            break;
        }
        pump();
    }
    db.abandon_transaction_handle(open).unwrap();
    answer.expect("the ledger read answers within 20 rounds")
}

/// Contract: alice's ledger read, answered by the authority over her live
/// link, reports `authority`. With her link failed, the same read is
/// answered by her replica at the cut it knows: it leaves out the note the
/// authority accepted since, and reports that the authority did not answer.
///
/// ```text
/// alice ──ledger read──► core ──Settled{global}──► alice: authority
/// alice (link failed) ──ledger read──► replica: not authority
/// ```
#[test]
fn a_clients_ledger_read_reports_whether_the_authority_answered() {
    let core = open(CORE, AuthorSubject::SYSTEM);
    let alice = open(ALICE, author(ALICE));
    let (client_side, server_side) = duplex();
    let _up = block_on(alice.connect_upstream(client_side));
    block_on(core.accept_subscriber(server_side, author(ALICE))).unwrap();
    block_on(alice.set_remote_link_hint(RemoteLinkHint::Live));
    let pump = || {
        block_on(alice.tick()).unwrap();
        block_on(core.tick()).unwrap();
        block_on(alice.tick()).unwrap();
    };
    note(&core, "first");
    pump();

    let read = ledger_read(&alice, pump);
    assert!(read.authority, "the authority answered over a live link");
    assert_eq!(read.rows.len(), 1);

    note(&core, "second");
    block_on(alice.set_remote_link_hint(RemoteLinkHint::Failed));
    let read = ledger_read(&alice, || {});
    assert!(!read.authority, "the replica answered: the link failed");
    assert_eq!(
        read.rows.len(),
        1,
        "the replica's cut predates the second note"
    );
}

/// The authority, one worker relaying to its upstream, and a tab behind it
/// (a non-durable foreground connected as the worker's identity). What the
/// worker sends the tab's session is tapped for its `Settled` messages.
struct Net {
    core: Db,
    worker: Db,
    tab: Db,
    to_tab: Rc<RefCell<VecDeque<SyncMessage>>>,
    _links: (jazz::db::Upstream, jazz::db::Upstream),
}

impl Net {
    fn new() -> Self {
        let core = open(CORE, AuthorSubject::SYSTEM);
        let worker = open(WORKER, author(WORKER));
        let (client_side, server_side) = duplex();
        let up = block_on(worker.connect_upstream(client_side));
        block_on(core.accept_subscriber(server_side, author(WORKER))).unwrap();
        block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
        let tab = open(WORKER + 1, author(WORKER));
        block_on(tab.set_non_durable_client());
        let (client_side, server_side) = duplex();
        let tab_up = block_on(tab.connect_upstream(client_side));
        block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
        let to_tab = Rc::new(RefCell::new(VecDeque::new()));
        block_on(worker.accept_subscriber(
            Box::new(Tap {
                inner: server_side,
                settled: Rc::clone(&to_tab),
            }),
            author(WORKER),
        ))
        .unwrap();
        let net = Self {
            core,
            worker,
            tab,
            to_tab,
            _links: (up, tab_up),
        };
        net.pump();
        net
    }

    /// Every hop, the authority included.
    fn pump(&self) {
        block_on(self.tab.tick()).unwrap();
        block_on(self.worker.tick()).unwrap();
        block_on(self.core.tick()).unwrap();
        block_on(self.worker.tick()).unwrap();
        block_on(self.tab.tick()).unwrap();
    }

    /// The tab and the worker only: the authority answers nothing.
    fn pump_without_core(&self) {
        block_on(self.tab.tick()).unwrap();
        block_on(self.worker.tick()).unwrap();
        block_on(self.tab.tick()).unwrap();
    }

    /// The `global` of each `Settled` the worker sent the tab since the
    /// last call.
    fn settled_globals(&self) -> Vec<bool> {
        self.to_tab
            .borrow_mut()
            .drain(..)
            .filter_map(|message| match message {
                SyncMessage::Settled { global, .. } => Some(global),
                _ => None,
            })
            .collect()
    }
}

/// Contract: a tab's ledger read that its worker served once the authority
/// answered it reports `authority`: the worker's `Settled` says its upstream
/// settled the read globally. With the worker's own link failed, the worker
/// answers from its store at the cut it knows, which leaves out the note
/// the authority accepted since; the tab's read reports that the authority
/// did not answer.
///
/// ```text
/// tab ──ledger read──► worker ──Read──► core
/// core ──Settled{global}──► worker ──Settled{global}──► tab: authority
/// tab ──ledger read──► worker (link failed): its store, not authority
/// ```
#[test]
fn a_tabs_ledger_read_reports_whether_the_authority_answered_through_its_worker() {
    let net = Net::new();
    note(&net.core, "first");
    net.pump();

    let read = ledger_read(&net.tab, || net.pump());
    assert!(
        read.authority,
        "the worker served the read once the authority answered it"
    );
    assert_eq!(read.rows.len(), 1);
    assert!(net.settled_globals().contains(&true));

    note(&net.core, "second");
    block_on(net.worker.set_remote_link_hint(RemoteLinkHint::Failed));
    let read = ledger_read(&net.tab, || net.pump_without_core());
    assert!(!read.authority, "the worker answered from its own store");
    assert_eq!(
        read.rows.len(),
        1,
        "the worker's cut predates the second note"
    );
}

/// Contract: a one-shot read a relay answers from its own store is not the
/// global authority's (`Settled.global` is false), whether it never asked
/// its upstream (its link already failed) or asked and stopped waiting
/// before the answer came (the link failed meanwhile).
///
/// ```text
/// tab ──Read──► worker (link failed) ──Settled{!global}──► tab
/// tab ──Read──► worker ──Read──► core (unanswered)
///                 worker (link fails) ──Settled{!global}──► tab
/// ```
#[test]
fn a_relays_one_shot_answered_from_its_own_store_is_not_global() {
    // Never asked upstream.
    let net = Net::new();
    note(&net.core, "first");
    net.pump();
    net.settled_globals();
    block_on(net.worker.set_remote_link_hint(RemoteLinkHint::Failed));
    let read = ledger_read(&net.tab, || net.pump_without_core());
    assert!(!read.authority);
    let globals = net.settled_globals();
    assert!(!globals.is_empty(), "the worker answered the tab");
    assert!(globals.iter().all(|global| !global), "{globals:?}");

    // Asked upstream, given up before the answer: the authority is never
    // ticked, and the worker's link fails while the read waits.
    let net = Net::new();
    note(&net.core, "first");
    net.pump();
    net.settled_globals();
    let open = OpenTransactionId::new();
    block_on(net.tab.begin_serializable(open)).unwrap();
    let prepared = net.tab.prepare_query(&Query::from("notes")).unwrap();
    let tx = net.tab.tx_ref(open);
    let mut read = pin!(tx.ledger_read(&prepared));
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..3 {
        assert!(read.as_mut().poll(&mut context).is_pending());
        net.pump_without_core();
    }
    assert!(
        net.settled_globals().is_empty(),
        "the worker waits for its upstream's answer"
    );
    block_on(net.worker.set_remote_link_hint(RemoteLinkHint::Failed));
    let mut answer = None;
    for _ in 0..10 {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            answer = Some(result.unwrap());
            break;
        }
        net.pump_without_core();
    }
    let answer = answer.expect("the worker gives up waiting and answers");
    assert!(!answer.authority);
    let globals = net.settled_globals();
    assert!(!globals.is_empty(), "the worker answered the tab");
    assert!(globals.iter().all(|global| !global), "{globals:?}");
    net.tab.abandon_transaction_handle(open).unwrap();
}

fn bodies_of(read: &LedgerRead) -> Vec<String> {
    let mut out: Vec<String> = read
        .rows
        .iter()
        .map(|(row, _)| match row.cell("body") {
            Some(Value::String(body)) => body,
            other => panic!("body {other:?}"),
        })
        .collect();
    out.sort();
    out
}

fn hold(core: &Db) -> (jazz::db::shard::CommitRef, u64) {
    let part = jazz::db::shard::CommitRef {
        node: [9; 16],
        tx: 1,
    };
    match block_on(core.shard().hold(part, &[], b"part")).unwrap() {
        jazz::db::shard::Held::At(at) => (part, at),
        other => panic!("not held: {other:?}"),
    }
}

/// Contract: while a cross-shard hold stands and the authority has
/// numbered a write above it, a tab's ledger read through its worker is
/// answered at the settled cut, below the hold, with only settled rows,
/// and reports that the authority did not answer it: the worker holds the
/// version above the hold that the authority sent. The worker's own read
/// reports `authority`. Once the hold goes, the tab's read reports
/// `authority` again, with every row.
///
/// ```text
/// core: hold at h, note above h ──► worker
/// tab ──ledger read──► worker: cut < h, settled rows, not authority
/// hold released: tab ──ledger read──► every row, authority
/// ```
#[test]
fn a_relayed_ledger_read_under_a_hold_is_not_the_authoritys() {
    let net = Net::new();
    note(&net.core, "before");
    net.pump();
    let (part, held) = hold(&net.core);
    note(&net.core, "core above the hold");
    for _ in 0..3 {
        net.pump();
    }
    assert_eq!(net.core.shard().served_through(), held - 1);
    net.settled_globals();

    let read = ledger_read(&net.tab, || net.pump());
    assert!(read.through < held, "cut below the hold: {}", read.through);
    assert_eq!(bodies_of(&read), ["before"]);
    assert!(
        !read.authority,
        "a relayed read under a hold with a write above it is not the authority's"
    );
    assert!(net.settled_globals().iter().all(|global| !global));
    let read = ledger_read(&net.worker, || net.pump());
    assert!(read.through < held);
    assert_eq!(bodies_of(&read), ["before"]);
    assert!(read.authority);

    block_on(net.core.shard().release(part)).unwrap();
    for _ in 0..3 {
        net.pump();
    }
    let read = ledger_read(&net.tab, || net.pump());
    assert!(read.through > held);
    assert!(read.authority);
    assert_eq!(bodies_of(&read), ["before", "core above the hold"]);
}
