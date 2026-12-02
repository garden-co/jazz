//! A relay judges, for each session it serves, whether a written row masks
//! a base row in that session's branch views. Judging reads the base row,
//! and a base row whose large values the relay has not received yet cannot
//! be read. That defers the row's masking for that session alone: the tick
//! goes on, every other session is served in it, and the masking follows
//! once the chunks arrive.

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

/// A core, a relay, and two tabs on the relay. The first tab, served
/// first in each relay tick, views a draft over main. The second reads main.
fn world() -> (Db, Db, Db, Db, Shipped, ReadOpts, ReadOpts) {
    let core = open(0x01, AuthorSubject::SYSTEM);
    block_on(core.set_authority()).unwrap();
    let relay = open(0x02, user());
    let drafting = open(0x03, user());
    let reading = open(0x04, user());
    connect(&core, &relay);
    connect(&relay, &drafting);
    let (_, to_reading) = connect_counting(&relay, &reading);
    let (main, draft) = (branch(0xa1), branch(0xa2));
    let view = ReadOpts::default().branch_view(draft, Some(BranchViewBase::Current(main.clone())));
    let on_main = ReadOpts::default().branch_view(main, None);
    (core, relay, drafting, reading, to_reading, view, on_main)
}

/// The draft tab's mask cannot be judged until the relay has the base
/// row's chunks; the other tab still gets what it reads in that very tick.
#[test]
fn a_mask_waiting_for_chunks_holds_back_no_other_session() {
    let (core, relay, drafting, reading, to_reading, view, _) = world();
    let _draft_view = subscribe(&drafting, view.clone());
    let tasks = reading.prepare_query(&Query::from("tasks")).unwrap();
    let _tasks = block_on(reading.subscribe(&tasks, ReadOpts::default())).unwrap();
    pump(&core, &relay, &[&drafting, &reading]);

    // Main's row, and the draft's version of it, with a chunked body. The
    // relay receives the versions; their chunks stay at the core until
    // someone asks for them. A task for the other tab lands with them.
    let (main, draft) = (branch(0xa1), branch(0xa2));
    put(&core, &main, 0x45, "on main", body(1));
    put(&core, &draft, 0x45, "on draft", body(2));
    block_on(core.insert(
        "tasks",
        BTreeMap::from([("title".to_owned(), Value::String("task".to_owned()))]),
        InsertOptions {
            row_id: Some(RowUuid::from_bytes([0x46; 16])),
            ..Default::default()
        },
    ))
    .unwrap();
    block_on(core.tick()).unwrap();
    to_reading.borrow_mut().clear();
    // The relay applies the versions and serves both tabs, the draft tab
    // first. Judging its mask reads main's row and finds its chunks
    // missing: that must not end the tick before the other tab is served.
    block_on(relay.tick()).expect("a missing chunk ends no relay tick");
    assert_eq!(relay.large_value_nodes_for_test().unwrap().0, 0);
    assert_eq!(
        *to_reading.borrow(),
        [format!("{:?}", [0x46u8; 16])],
        "the other tab is served its task in that tick"
    );

    // Once the chunks arrive, the deferred masking goes out: the draft tab
    // sees the draft's version over main's, never both.
    pump(&core, &relay, &[&drafting, &reading]);
    assert_eq!(titles(&drafting, view), ["on draft"]);
}

/// Any other failure fanning out to one session ends that session alone:
/// the session after it is still served in that tick, and the failed one
/// is closed (its state for the tick may be half spent), to reconnect and
/// resume.
#[test]
fn a_failure_fanning_out_to_one_session_ends_that_session_alone() {
    let server = open(0x11, AuthorSubject::SYSTEM);
    block_on(server.set_authority()).unwrap();
    server.track_closed_subscribers();
    let first = open(0x12, user());
    let second = open(0x13, user());
    let failing = connect(&server, &first);
    connect(&server, &second);
    let main = branch(0xb1);
    let on_main = ReadOpts::default().branch_view(main.clone(), None);
    let _first_read = subscribe(&first, on_main.clone());
    let _second_read = subscribe(&second, on_main.clone());
    for _ in 0..6 {
        block_on(first.tick()).unwrap();
        block_on(second.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    assert!(server.take_closed_subscribers().is_empty());

    put(&server, &main, 0x46, "new", "small".to_owned());
    jazz::db::fail_session_fanout_for_test(failing.slot());
    block_on(server.tick()).expect("one session's failure ends no tick");
    block_on(second.tick()).unwrap();
    assert_eq!(titles(&second, on_main), ["new"]);
    let closed = server.take_closed_subscribers();
    assert_eq!(closed.len(), 1, "{closed:?}");
    assert_eq!(closed[0].0, failing);
    assert_eq!(server.open_subscribers(), 1);
}
