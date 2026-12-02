//! A relay judges, for each session it serves, whether a written row masks
//! a base row in that session's branch views. Judging reads the base row,
//! and a base row whose large values the relay has not received yet cannot
//! be read. That defers the row's masking for that session alone: the tick
//! goes on, every other session is served in it, and the masking follows
//! once the chunks arrive. A failure fanning out to one session ends that
//! session alone.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, ExactWriteTarget, InsertOptions, ReadOpts, ReadTier, SubscriberId,
    SubscriptionStream, SyncMessage, Transport, TransportError, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase};
use jazz::query::{OrderDirection, Query};
use jazz::records::Value;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use crate::common::{allow_all_policies, compile_schema};

/// Large enough to travel chunked: replicas pull its chunks on demand.
const LARGE: usize = 300 * 1024;

fn open(node: u8, author: AuthorSubject) -> Db {
    let notes = TableSchemaBuilder::new("notes")
        .column("branch_id", ColumnType::Uuid)
        .column("title", ColumnType::Text)
        .column("body", ColumnType::Text)
        .branch_by("branch_id")
        .policies(allow_all_policies());
    let tasks = TableSchemaBuilder::new("tasks")
        .column("title", ColumnType::Text)
        .policies(allow_all_policies());
    let schema = compile_schema(&SchemaBuilder::new().table(notes).table(tasks).build());
    block_on(Db::open(DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )))
    .unwrap()
}

fn user() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x55; 16])
}

fn branch(byte: u8) -> BranchSelector {
    BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes([byte; 16])))])
}

fn body(seed: u8) -> String {
    (0..LARGE)
        .map(|n| (b'a' + ((n * 7 + seed as usize) % 26) as u8) as char)
        .collect()
}

/// A duplex; its server side counts the row images it ships.
struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    shipped: Option<Shipped>,
}

type Shipped = Rc<RefCell<Vec<String>>>;

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if let (Some(shipped), SyncMessage::Rows { images, .. }) = (&self.shipped, &message) {
            shipped
                .borrow_mut()
                .extend(images.iter().map(|image| format!("{:?}", image.id)));
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

fn connect(server: &Db, client: &Db) -> SubscriberId {
    connect_counting(server, client).0
}

/// [`connect`], also handing back the ids of the row images the server
/// ships on this link.
fn connect_counting(server: &Db, client: &Db) -> (SubscriberId, Shipped) {
    let shipped = Shipped::default();
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        shipped: None,
    })));
    std::mem::forget(upstream);
    let subscriber = server
        .accept_subscriber(
            Box::new(Pipe {
                out: down,
                inbound: up,
                shipped: Some(shipped.clone()),
            }),
            user(),
        )
        .unwrap();
    (subscriber, shipped)
}

fn put(db: &Db, on: &BranchSelector, row: u8, title: &str, text: String) {
    block_on(db.insert(
        "notes",
        BTreeMap::from([
            ("title".to_owned(), Value::String(title.to_owned())),
            ("body".to_owned(), Value::String(text)),
        ]),
        InsertOptions {
            row_id: Some(RowUuid::from_bytes([row; 16])),
            target: ExactWriteTarget::Branch(on.clone()),
            ..Default::default()
        },
    ))
    .unwrap();
}

fn titles(db: &Db, opts: ReadOpts) -> Vec<String> {
    let query = Query::from("notes")
        .select(["title"])
        .order_by("title", OrderDirection::Asc);
    let prepared = db.prepare_query(&query).unwrap();
    block_on(db.all(
        &prepared,
        ReadOpts {
            tier: ReadTier::LocalOnly,
            ..opts
        },
    ))
    .unwrap()
    .iter()
    .map(|row| match row.cell("title") {
        Some(Value::String(title)) => title,
        other => panic!("{other:?}"),
    })
    .collect()
}

fn subscribe(db: &Db, opts: ReadOpts) -> SubscriptionStream {
    let prepared = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.subscribe(&prepared, opts)).unwrap()
}

/// Every hop, in order, each tick expected to succeed.
fn pump(core: &Db, relay: &Db, tabs: &[&Db]) {
    for _ in 0..12 {
        for tab in tabs {
            block_on(tab.tick()).unwrap();
        }
        block_on(relay.tick()).unwrap();
        block_on(core.tick()).unwrap();
        block_on(relay.tick()).unwrap();
        for tab in tabs {
            block_on(tab.tick()).unwrap();
        }
    }
}

/// A core, a relay, and two tabs on the relay: alice's, served first in
/// each relay tick, and bob's. The view alice opens is a draft over main.
fn world() -> (Db, Db, Db, Db, Shipped, ReadOpts) {
    let core = open(0x01, AuthorSubject::SYSTEM);
    block_on(core.set_authority()).unwrap();
    let relay = open(0x02, user());
    let alice = open(0x03, user());
    let bob = open(0x04, user());
    connect(&core, &relay);
    connect(&relay, &alice);
    let (_, to_bob) = connect_counting(&relay, &bob);
    let (main, draft) = (branch(0xa1), branch(0xa2));
    let view = ReadOpts::default().branch_view(draft, Some(BranchViewBase::Current(main)));
    (core, relay, alice, bob, to_bob, view)
}

/// Main's row 0x45 and the draft's version of it, both with a chunked
/// body, and a task for bob, all written at the core.
fn write_rows(core: &Db) {
    let (main, draft) = (branch(0xa1), branch(0xa2));
    put(core, &main, 0x45, "on main", body(1));
    put(core, &draft, 0x45, "on draft", body(2));
    block_on(core.insert(
        "tasks",
        BTreeMap::from([("title".to_owned(), Value::String("task".to_owned()))]),
        InsertOptions {
            row_id: Some(RowUuid::from_bytes([0x46; 16])),
            ..Default::default()
        },
    ))
    .unwrap();
}

fn follow_tasks(bob: &Db) -> SubscriptionStream {
    let tasks = bob.prepare_query(&Query::from("tasks")).unwrap();
    block_on(bob.subscribe(&tasks, ReadOpts::default())).unwrap()
}

/// Alice's draft view needs the relay to judge whether the draft's row
/// masks main's, which reads main's row, whose chunks the relay does not
/// have yet. That waits for the chunks; bob is still served in that very
/// relay tick, and alice sees the draft's version once they arrive.
///
/// ```
/// core ──versions (no chunks)──► relay ─┬─ alice: mask waits for chunks
///                                       └─ bob: task shipped, same tick
/// core ──chunks──► relay ──mask──► alice: "on draft"
/// ```
///
/// Bob's link counts the images the relay ships on it: a local read
/// after one tick could not tell "served in that tick" from "served
/// later".
#[test]
fn a_mask_waiting_for_chunks_holds_back_no_other_session() {
    let (core, relay, alice, bob, to_bob, view) = world();
    let _alice_view = subscribe(&alice, view.clone());
    let _bob_tasks = follow_tasks(&bob);
    pump(&core, &relay, &[&alice, &bob]);

    write_rows(&core);
    block_on(core.tick()).unwrap();
    to_bob.borrow_mut().clear();
    block_on(relay.tick()).expect("a missing chunk ends no relay tick");
    assert_eq!(relay.large_value_nodes_for_test().unwrap().0, 0);
    assert_eq!(
        *to_bob.borrow(),
        [format!("{:?}", [0x46u8; 16])],
        "bob is served his task in that tick"
    );
    // While the masking waits, alice sees neither version: never main's
    // row and the draft's side by side.
    block_on(alice.tick()).unwrap();
    assert!(titles(&alice, view.clone()).is_empty());

    pump(&core, &relay, &[&alice, &bob]);
    assert_eq!(titles(&alice, view), ["on draft"]);
}

/// The same when alice opens her draft view after the rows reached the
/// relay: the opening's masking waits for the chunks rather than ending
/// her session, and bob is served meanwhile.
///
/// ```
/// core ──versions (no chunks)──► relay ──task──► bob
/// alice ──opens view──► relay: opening mask waits for chunks
/// core ──chunks──► relay ──mask──► alice: "on draft"
/// ```
#[test]
fn an_opening_mask_waiting_for_chunks_closes_no_session() {
    let (core, relay, alice, bob, to_bob, view) = world();
    relay.track_closed_subscribers();
    // Alice follows both branches' titles alone, so the relay holds main's
    // and the draft's rows without their chunks.
    let titles_only = alice
        .prepare_query(&Query::from("notes").select(["title"]))
        .unwrap();
    let _main_titles = block_on(alice.subscribe(
        &titles_only,
        ReadOpts::default().branch_view(branch(0xa1), None),
    ))
    .unwrap();
    let _draft_titles = block_on(alice.subscribe(
        &titles_only,
        ReadOpts::default().branch_view(branch(0xa2), None),
    ))
    .unwrap();
    let _bob_tasks = follow_tasks(&bob);
    pump(&core, &relay, &[&alice, &bob]);
    write_rows(&core);
    pump(&core, &relay, &[&alice, &bob]);
    assert_eq!(*to_bob.borrow(), [format!("{:?}", [0x46u8; 16])]);
    assert_eq!(relay.large_value_nodes_for_test().unwrap().0, 0);

    let _alice_view = subscribe(&alice, view.clone());
    pump(&core, &relay, &[&alice, &bob]);
    assert!(
        relay.take_closed_subscribers().is_empty(),
        "no session closes for a missing chunk"
    );
    assert_eq!(titles(&alice, view), ["on draft"]);
}

/// Any other failure fanning out to one session ends that session alone:
/// bob, after alice, is still served in that tick, and alice's session is
/// closed (its state for the tick may be half spent), to reconnect and
/// resume. The failure is injected: no public input makes fanning out
/// fail deterministically.
#[test]
fn a_failure_fanning_out_to_one_session_ends_that_session_alone() {
    let server = open(0x11, AuthorSubject::SYSTEM);
    block_on(server.set_authority()).unwrap();
    server.track_closed_subscribers();
    let alice = open(0x12, user());
    let bob = open(0x13, user());
    let alices = connect(&server, &alice);
    connect(&server, &bob);
    let main = branch(0xb1);
    let on_main = ReadOpts::default().branch_view(main.clone(), None);
    let _alice_read = subscribe(&alice, on_main.clone());
    let _bob_read = subscribe(&bob, on_main.clone());
    for _ in 0..6 {
        block_on(alice.tick()).unwrap();
        block_on(bob.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    assert!(server.take_closed_subscribers().is_empty());

    put(&server, &main, 0x46, "new", "small".to_owned());
    jazz::db::fail_session_fanout_for_test(alices.slot());
    block_on(server.tick()).expect("one session's failure ends no tick");
    block_on(bob.tick()).unwrap();
    assert_eq!(titles(&bob, on_main), ["new"]);
    let closed = server.take_closed_subscribers();
    assert_eq!(closed.len(), 1, "{closed:?}");
    assert_eq!(closed[0].0, alices);
    assert_eq!(server.open_subscribers(), 1);
}
