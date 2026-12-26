//! What a replica knows of its upstream moves by `ConnectionSettled`
//! alone (SPEC 8 §8.4): a read's `Settled` speaks for that read and a
//! commit's `Fate` for that commit. Every upstream sends the connection's
//! position after a tick's rows, settles and fates, so an unsharded
//! server's clients run the code a sharded gateway's do. Until it arrives,
//! the replica's own commits accepted past what it knows are named by
//! transaction.
//!
//! Each live result reads as of its own read's settle (or the connection's
//! position, when further), and a one-shot read as of the connection's:
//! while the store holds others' accepted versions past it, never part of
//! a commit its upstream has not settled for it, always with this
//! replica's own writes. Here an interposer holds messages back the way a
//! sharded gateway does when one read's shards are behind another's.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, InsertOptions, ReadOpts, ReadTier, RemoteLinkHint,
    SerializedReadResult, SubscriberId, SubscriptionEvent, SubscriptionStream, SyncMessage,
    Transport, TransportError, Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::model::transaction::OpenTransactionId;
use jazz::protocol::{ReadViewSourceSpec, ReadViewSpec};
use jazz::query::{ArraySubquery, Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};
use jazz::tx::DurabilityTier;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use common::{allow_all_policies, compile_schema};

fn open(node: u8, author: AuthorSubject) -> Db {
    block_on(Db::open(config(node, author))).unwrap()
}

/// A replica kept in a file, reopened as a restarted app would.
fn open_file(path: &std::path::Path, node: u8, author: AuthorSubject) -> Db {
    block_on(Db::open_at(
        config(node, author),
        path,
        jazz::db::FileOptions::default(),
    ))
    .unwrap()
}

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "jazz-connection-settled-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

fn config(node: u8, author: AuthorSubject) -> DbConfig {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("docs")
                    .column("room", ColumnType::Text)
                    .column("title", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("comments")
                    .column("doc", ColumnType::Uuid)
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    );
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author,
    };
    DbConfig::new(schema, identity)
}

fn user(n: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([n; 16])
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn doc(room: &str, title: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("room".to_owned(), Value::String(room.to_owned())),
        ("title".to_owned(), Value::String(title.to_owned())),
    ])
}

type Hold = Rc<RefCell<Option<Box<dyn Fn(&SyncMessage) -> bool>>>>;

/// The server side of a link: logs what it sends down and holds back
/// what `hold` matches.
struct Down {
    to_client: Rc<RefCell<VecDeque<SyncMessage>>>,
    from_client: Rc<RefCell<VecDeque<SyncMessage>>>,
    log: Rc<RefCell<Vec<SyncMessage>>>,
    hold: Hold,
    held: Rc<RefCell<Vec<SyncMessage>>>,
}

impl Transport for Down {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.log.borrow_mut().push(message.clone());
        if self
            .hold
            .borrow()
            .as_ref()
            .is_some_and(|hold| hold(&message))
        {
            self.held.borrow_mut().push(message);
        } else {
            self.to_client.borrow_mut().push_back(message);
        }
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.from_client.borrow_mut().pop_front()
    }
}

struct Up {
    to_server: Rc<RefCell<VecDeque<SyncMessage>>>,
    from_server: Rc<RefCell<VecDeque<SyncMessage>>>,
    sent: Rc<RefCell<Vec<SyncMessage>>>,
}

impl Transport for Up {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.sent.borrow_mut().push(message.clone());
        self.to_server.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.from_server.borrow_mut().pop_front()
    }
}

struct Link {
    _upstream: Upstream,
    /// The client's session at the server.
    subscriber: SubscriberId,
    /// What the client sent up.
    sent: Rc<RefCell<Vec<SyncMessage>>>,
    to_client: Rc<RefCell<VecDeque<SyncMessage>>>,
    log: Rc<RefCell<Vec<SyncMessage>>>,
    hold: Hold,
    held: Rc<RefCell<Vec<SyncMessage>>>,
}

impl Link {
    fn hold(&self, hold: impl Fn(&SyncMessage) -> bool + 'static) {
        *self.hold.borrow_mut() = Some(Box::new(hold));
    }

    /// Hold the connection's position back.
    fn hold_position(&self) {
        self.hold(|m| matches!(m, SyncMessage::ConnectionSettled { .. }));
    }

    /// Let everything held through, in order.
    fn release(&self) {
        *self.hold.borrow_mut() = None;
        let held = std::mem::take(&mut *self.held.borrow_mut());
        self.to_client.borrow_mut().extend(held);
    }

    /// The upstream read id of the next read the client settles.
    fn next_read(&self, settle: impl FnOnce()) -> u64 {
        let from = self.log.borrow().len();
        settle();
        self.log.borrow()[from..]
            .iter()
            .find_map(|m| match m {
                SyncMessage::Settled { id, .. } => Some(*id),
                _ => None,
            })
            .expect("the read settled")
    }
}

fn connect(server: &Db, client: &Db, identity: AuthorSubject) -> Link {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let log = Rc::new(RefCell::new(Vec::new()));
    let hold: Hold = Rc::new(RefCell::new(None));
    let held = Rc::new(RefCell::new(Vec::new()));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let upstream = block_on(client.connect_upstream(Box::new(Up {
        to_server: up.clone(),
        from_server: down.clone(),
        sent: sent.clone(),
    })));
    let subscriber = server
        .accept_subscriber(
            Box::new(Down {
                to_client: down.clone(),
                from_client: up,
                log: log.clone(),
                hold: hold.clone(),
                held: held.clone(),
            }),
            identity,
        )
        .unwrap();
    Link {
        _upstream: upstream,
        subscriber,
        sent,
        to_client: down,
        log,
        hold,
        held,
    }
}

/// `future`, polled while the two ticks, for what waits on the server.
fn drive<T>(server: &Db, client: &Db, future: impl std::future::Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..50 {
        if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        block_on(client.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    panic!("did not complete");
}

fn pump(server: &Db, client: &Db) {
    for _ in 0..6 {
        block_on(client.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    block_on(client.tick()).unwrap();
}

fn insert(db: &Db, n: u8, room: &str, title: &str) {
    block_on(db.insert(
        "docs",
        doc(room, title),
        InsertOptions {
            row_id: Some(row(n)),
            ..Default::default()
        },
    ))
    .unwrap();
}

/// One commit writing a doc in each of two rooms, as a cross-shard one
/// would.
fn insert_both(db: &Db, a: (u8, &str), b: (u8, &str)) {
    let tx = OpenTransactionId::new();
    block_on(db.begin_mergeable(tx)).unwrap();
    for (n, room, title) in [(a.0, "a", a.1), (b.0, "b", b.1)] {
        block_on(db.tx_ref(tx).insert(
            "docs",
            doc(room, title),
            InsertOptions {
                row_id: Some(row(n)),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    block_on(db.commit_mergeable_handle(tx)).unwrap();
}

/// A live result of one room's docs, as the titles it shows.
struct Room {
    stream: SubscriptionStream,
    rows: BTreeMap<RowUuid, String>,
}

impl Room {
    fn open(client: &Db, room: &str) -> Self {
        let query = Query::from("docs").filter(eq(col("room"), lit(Value::String(room.into()))));
        let prepared = client.prepare_query(&query).unwrap();
        let stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
        Self {
            stream,
            rows: BTreeMap::new(),
        }
    }

    fn titles(&mut self) -> BTreeSet<String> {
        while let Some(event) = self.stream.try_next_event() {
            let SubscriptionEvent::Delta {
                reset,
                added,
                updated,
                removed,
                ..
            } = event
            else {
                continue;
            };
            if reset {
                self.rows.clear();
            }
            for gone in removed {
                self.rows.remove(&gone.row_uuid);
            }
            for row in added.into_iter().chain(updated) {
                let title = match row.row.cell("title") {
                    Some(Value::String(title)) => title,
                    other => panic!("title {other:?}"),
                };
                self.rows.insert(row.row.row_uuid(), title);
            }
        }
        self.rows.values().cloned().collect()
    }
}

fn titles(list: &[&str]) -> BTreeSet<String> {
    list.iter().map(|t| (*t).to_owned()).collect()
}

/// Every doc's title, read once as the replica's own store holds them.
fn local_titles(client: &Db) -> BTreeSet<String> {
    let prepared = client.prepare_query(&Query::from("docs")).unwrap();
    let opts = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..ReadOpts::default()
    };
    block_on(client.all(&prepared, opts))
        .unwrap()
        .iter()
        .map(|row| match row.cell("title") {
            Some(Value::String(title)) => title,
            other => panic!("title {other:?}"),
        })
        .collect()
}

#[test]
fn an_unsharded_server_sends_the_connection_position_after_its_settles() {
    let server = open(0, AuthorSubject::SYSTEM);
    let client = open(1, user(1));
    let link = connect(&server, &client, user(1));
    let mut room = Room::open(&client, "a");
    pump(&server, &client);
    insert(&server, 1, "a", "from the server");
    link.log.borrow_mut().clear();
    pump(&server, &client);
    assert_eq!(room.titles(), titles(&["from the server"]));
    let log = link.log.borrow();
    let settled = log
        .iter()
        .rposition(|m| matches!(m, SyncMessage::Settled { .. }))
        .expect("the read settled the write");
    let Some(SyncMessage::ConnectionSettled { through }) = log.get(settled + 1) else {
        panic!("no connection position after the settle: {log:?}");
    };
    let Some(SyncMessage::Settled { through: read, .. }) = log.get(settled) else {
        unreachable!();
    };
    assert_eq!(through, read, "unsharded, both name the server's seq");
    // A tick with nothing to deliver sends nothing.
    drop(log);
    link.log.borrow_mut().clear();
    pump(&server, &client);
    assert!(link.log.borrow().is_empty(), "{:?}", link.log.borrow());
}

#[test]
fn a_settle_alone_leaves_what_the_replica_knows() {
    let server = open(0, AuthorSubject::SYSTEM);
    let client = open(1, user(1));
    let link = connect(&server, &client, user(1));
    let _room = Room::open(&client, "a");
    pump(&server, &client);
    let before = block_on(client.capture_snapshot()).unwrap();
    link.hold_position();
    insert(&server, 1, "a", "from the server");
    pump(&server, &client);
    let held = block_on(client.capture_snapshot()).unwrap();
    assert_eq!(
        held.global_base, before.global_base,
        "a read's settle is not the connection's position"
    );
    link.release();
    pump(&server, &client);
    let after = block_on(client.capture_snapshot()).unwrap();
    assert!(after.global_base > before.global_base);
}

#[test]
fn own_commits_accepted_past_the_known_position_are_named_by_transaction() {
    let server = open(0, AuthorSubject::SYSTEM);
    let client = open(1, user(1));
    let link = connect(&server, &client, user(1));
    let _room = Room::open(&client, "a");
    pump(&server, &client);
    link.hold_position();
    insert(&client, 1, "a", "mine");
    pump(&server, &client);
    let held = block_on(client.capture_snapshot()).unwrap();
    assert_eq!(
        held.dots.len(),
        1,
        "accepted, but past what the replica knows: named by tx"
    );
    // The authority resolves the snapshot as the client reads it.
    let at = |db: &Db| {
        let prepared = db.prepare_query(&Query::from("docs")).unwrap();
        let opts = ReadOpts {
            read_view: ReadViewSpec {
                source: ReadViewSourceSpec::Snapshot {
                    snapshot: held.clone(),
                },
                include_deleted: false,
            },
            ..ReadOpts::default()
        };
        block_on(db.all(&prepared, opts)).unwrap().len()
    };
    assert_eq!((at(&client), at(&server)), (1, 1));
    link.release();
    pump(&server, &client);
    let after = block_on(client.capture_snapshot()).unwrap();
    assert!(after.dots.is_empty(), "the connection's position covers it");
    assert!(after.global_base > held.global_base);
}

/// Room b's read is settled past a commit to both rooms; room a's is not,
/// nor is the connection. Each shows the commit only once its own read is
/// settled through it: never half of it.
#[test]
fn each_live_result_reads_as_of_its_own_settle() {
    let server = open(0, AuthorSubject::SYSTEM);
    let client = open(1, user(1));
    let link = connect(&server, &client, user(1));
    let mut a = Room::open(&client, "a");
    let read_a = link.next_read(|| pump(&server, &client));
    let mut b = Room::open(&client, "b");
    pump(&server, &client);
    insert(&server, 1, "a", "a before");
    pump(&server, &client);
    assert_eq!(a.titles(), titles(&["a before"]));

    link.hold(move |m| match m {
        SyncMessage::Settled { id, .. } => *id == read_a,
        SyncMessage::ConnectionSettled { .. } => true,
        _ => false,
    });
    insert_both(&server, (2, "a both"), (3, "b both"));
    pump(&server, &client);
    assert_eq!(
        b.titles(),
        titles(&["b both"]),
        "b's read is settled past it"
    );
    assert_eq!(
        a.titles(),
        titles(&["a before"]),
        "a's read is not: its rows arrived, but show as of its settle"
    );
    assert_eq!(
        local_titles(&client),
        titles(&["a before"]),
        "a one-shot read reads as of the connection's position"
    );

    link.release();
    pump(&server, &client);
    assert_eq!(a.titles(), titles(&["a before", "a both"]));
    assert_eq!(
        local_titles(&client),
        titles(&["a before", "a both", "b both"])
    );
}

/// A result reading as of an earlier position still shows this replica's
/// own writes: pending, then accepted past the position.
#[test]
fn own_writes_show_through_a_lagging_position() {
    let server = open(0, AuthorSubject::SYSTEM);
    let client = open(1, user(1));
    let link = connect(&server, &client, user(1));
    let mut a = Room::open(&client, "a");
    let read_a = link.next_read(|| pump(&server, &client));
    link.hold(move |m| match m {
        SyncMessage::Settled { id, .. } => *id == read_a,
        SyncMessage::ConnectionSettled { .. } => true,
        _ => false,
    });
    // Others' versions past the position put the result through a cut.
    insert(&server, 1, "a", "theirs");
    pump(&server, &client);
    assert_eq!(a.titles(), titles(&[]));

    insert(&client, 2, "a", "mine");
    assert_eq!(a.titles(), titles(&["mine"]), "pending");
    pump(&server, &client);
    assert_eq!(a.titles(), titles(&["mine"]), "accepted past the position");
    assert_eq!(local_titles(&client), titles(&["mine"]));

    link.release();
    pump(&server, &client);
    assert_eq!(a.titles(), titles(&["mine", "theirs"]));
}

/// Polls `future` once, without waiting.
fn poll<T>(future: Pin<&mut impl Future<Output = T>>) -> Poll<T> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

fn pump3(server: &Db, relay: &Db, tab: &Db) {
    for _ in 0..8 {
        block_on(tab.tick()).unwrap();
        block_on(relay.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    block_on(relay.tick()).unwrap();
    block_on(tab.tick()).unwrap();
}

/// A relay (a browser's SharedWorker) serves its tabs' live results as
/// its store holds them, each settled as far as its own upstream read:
/// the tab reads each as of that settle, the way a direct client does.
/// The upstream's position, arriving after the rows, reaches the tab on
/// its own.
#[test]
fn a_relay_forwards_each_reads_settle_and_the_connection_position() {
    let server = open(0, AuthorSubject::SYSTEM);
    let relay = open(1, user(1));
    let tab = open(2, user(1));
    jazz::db::block_on(tab.set_non_durable_client());
    let link = connect(&server, &relay, user(1));
    let _tab_link = connect(&relay, &tab, user(1));
    let mut a = Room::open(&tab, "a");
    let read_a = link.next_read(|| pump3(&server, &relay, &tab));
    let mut b = Room::open(&tab, "b");
    pump3(&server, &relay, &tab);
    insert(&server, 1, "a", "a before");
    pump3(&server, &relay, &tab);
    assert_eq!(a.titles(), titles(&["a before"]));

    link.hold(move |m| match m {
        SyncMessage::Settled { id, .. } => *id == read_a,
        SyncMessage::ConnectionSettled { .. } => true,
        _ => false,
    });
    insert_both(&server, (2, "a both"), (3, "b both"));
    pump3(&server, &relay, &tab);
    assert_eq!(
        b.titles(),
        titles(&["b both"]),
        "b's upstream read is settled past it"
    );
    assert_eq!(
        a.titles(),
        titles(&["a before"]),
        "a's is not: the relay holds its rows, the tab shows them as of a's settle"
    );

    link.release();
    pump3(&server, &relay, &tab);
    assert_eq!(a.titles(), titles(&["a before", "a both"]));
    assert_eq!(b.titles(), titles(&["b both"]));
}

/// One of the upstream's messages a relay held back moves on its own:
/// the relay passes on the read's settle, or the connection's position,
/// and the tab's result shows the rows the relay already holds for it.
fn relay_passes_on(release: fn(&SyncMessage) -> bool) {
    let server = open(0, AuthorSubject::SYSTEM);
    let relay = open(1, user(1));
    let tab = open(2, user(1));
    jazz::db::block_on(tab.set_non_durable_client());
    let link = connect(&server, &relay, user(1));
    let _tab_link = connect(&relay, &tab, user(1));
    let mut a = Room::open(&tab, "a");
    let read_a = link.next_read(|| pump3(&server, &relay, &tab));
    let _b = Room::open(&tab, "b");
    pump3(&server, &relay, &tab);
    insert(&server, 1, "a", "a before");
    pump3(&server, &relay, &tab);

    link.hold(move |m| match m {
        SyncMessage::Settled { id, .. } => *id == read_a,
        SyncMessage::ConnectionSettled { .. } => true,
        _ => false,
    });
    insert_both(&server, (2, "a both"), (3, "b both"));
    pump3(&server, &relay, &tab);
    assert_eq!(a.titles(), titles(&["a before"]));
    let held = std::mem::take(&mut *link.held.borrow_mut());
    let (go, stay): (Vec<_>, Vec<_>) = held.into_iter().partition(release);
    assert!(!go.is_empty(), "something to release");
    *link.held.borrow_mut() = stay;
    link.to_client.borrow_mut().extend(go);
    pump3(&server, &relay, &tab);
    assert_eq!(a.titles(), titles(&["a before", "a both"]));
}

#[test]
fn a_relay_passes_on_a_reads_settle_alone() {
    relay_passes_on(|m| matches!(m, SyncMessage::Settled { .. }));
}

#[test]
fn a_relay_passes_on_the_connection_position_alone() {
    relay_passes_on(|m| matches!(m, SyncMessage::ConnectionSettled { .. }));
}

/// A tab with no live results still learns the upstream's position from
/// its relay, and its Global commit only with it: the relay holds the
/// tab's fate until its own position covers where the commit landed, so
/// the tab is never told Global for a commit its relay's reads cannot yet
/// show it (a read through the relay is answered at the relay's position).
/// Until December 2026 the relay passed the fate on at once and the tab
/// named the commit as accepted past what it knew.
#[test]
fn a_relay_holds_a_tabs_fate_until_its_position_arrives() {
    let server = open(0, AuthorSubject::SYSTEM);
    let relay = open(1, user(1));
    let tab = open(2, user(1));
    jazz::db::block_on(tab.set_non_durable_client());
    let link = connect(&server, &relay, user(1));
    let _tab_link = connect(&relay, &tab, user(1));
    pump3(&server, &relay, &tab);
    link.hold_position();
    insert(&tab, 1, "a", "mine");
    let mut global = std::pin::pin!(tab.wait_for_pending_writes(DurabilityTier::Global));
    pump3(&server, &relay, &tab);
    assert!(
        poll(global.as_mut()).is_pending(),
        "the relay holds the fate while its position is held"
    );
    link.release();
    pump3(&server, &relay, &tab);
    assert!(matches!(poll(global.as_mut()), Poll::Ready(Ok(()))));
    let after = block_on(tab.capture_snapshot()).unwrap();
    assert!(after.dots.is_empty(), "the relay passed the position on");
}

/// A held fate outlives the relay's upstream link: detached and connected
/// again, the relay passes the tab's fate on once the new connection's
/// position covers it.
#[test]
fn a_relay_holds_a_tabs_fate_across_a_reconnect() {
    let server = open(0, AuthorSubject::SYSTEM);
    let relay = open(1, user(1));
    let tab = open(2, user(1));
    jazz::db::block_on(tab.set_non_durable_client());
    let link = connect(&server, &relay, user(1));
    let _tab_link = connect(&relay, &tab, user(1));
    pump3(&server, &relay, &tab);
    link.hold_position();
    insert(&tab, 1, "a", "mine");
    let mut global = std::pin::pin!(tab.wait_for_pending_writes(DurabilityTier::Global));
    pump3(&server, &relay, &tab);
    assert!(poll(global.as_mut()).is_pending());

    assert!(relay.detach_connection(&link._upstream));
    pump3(&server, &relay, &tab);
    assert!(
        poll(global.as_mut()).is_pending(),
        "still held while detached"
    );
    let _again = connect(&server, &relay, user(1));
    pump3(&server, &relay, &tab);
    assert!(matches!(poll(global.as_mut()), Poll::Ready(Ok(()))));
    assert_eq!(local_titles(&tab), titles(&["mine"]));
    let after = block_on(tab.capture_snapshot()).unwrap();
    assert!(after.dots.is_empty());
}

/// A relay restarted with its upstream's fate for a tab's commit recorded
/// but the position that covers it not yet learnt answers the tab's resend
/// from its record: that fate waits for the position too.
#[test]
fn a_restarted_relay_holds_a_resent_commits_fate_until_its_position_arrives() {
    let path = scratch("resend");
    let server = open(0, AuthorSubject::SYSTEM);
    let tab = open(2, user(1));
    jazz::db::block_on(tab.set_non_durable_client());
    {
        let relay = open_file(&path, 1, user(1));
        let link = connect(&server, &relay, user(1));
        let tab_link = connect(&relay, &tab, user(1));
        pump3(&server, &relay, &tab);
        link.hold_position();
        insert(&tab, 1, "a", "mine");
        pump3(&server, &relay, &tab);
        assert_eq!(
            local_titles(&server),
            titles(&["mine"]),
            "the authority accepted the upload"
        );
        assert!(tab.detach_connection(&tab_link._upstream));
    }
    // Reopened, the relay knows where the commit landed but not a position
    // that covers it; the tab resends its commit to it.
    let relay = open_file(&path, 1, user(1));
    let link = connect(&server, &relay, user(1));
    link.hold_position();
    let _tab_link = connect(&relay, &tab, user(1));
    let mut global = std::pin::pin!(tab.wait_for_pending_writes(DurabilityTier::Global));
    pump3(&server, &relay, &tab);
    assert!(
        poll(global.as_mut()).is_pending(),
        "the resend's fate waits for the relay's position"
    );
    link.release();
    pump3(&server, &relay, &tab);
    assert!(matches!(poll(global.as_mut()), Poll::Ready(Ok(()))));
    assert_eq!(local_titles(&tab), titles(&["mine"]));
}

/// A relay whose host says there is no server learns no later position:
/// it passes on the fates it held rather than hold them forever.
#[test]
fn a_relay_with_no_server_passes_on_the_fates_it_held() {
    let server = open(0, AuthorSubject::SYSTEM);
    let relay = open(1, user(1));
    let tab = open(2, user(1));
    jazz::db::block_on(tab.set_non_durable_client());
    let link = connect(&server, &relay, user(1));
    let _tab_link = connect(&relay, &tab, user(1));
    pump3(&server, &relay, &tab);
    link.hold_position();
    insert(&tab, 1, "a", "mine");
    let mut global = std::pin::pin!(tab.wait_for_pending_writes(DurabilityTier::Global));
    pump3(&server, &relay, &tab);
    assert!(poll(global.as_mut()).is_pending());
    block_on(relay.set_remote_link_hint(RemoteLinkHint::NoServer));
    pump3(&server, &relay, &tab);
    assert!(matches!(poll(global.as_mut()), Poll::Ready(Ok(()))));
}

/// The tables of the relay's asks for its upstream's position (empty
/// one-shot reads) on `link`, in the order asked.
fn position_asks(link: &Link) -> Vec<String> {
    link.sent
        .borrow()
        .iter()
        .filter_map(|m| match m {
            SyncMessage::Read { query, .. } if query.limit == Some(0) => Some(query.table.clone()),
            _ => None,
        })
        .collect()
}

/// A relay holding a tab's fate, with the authority's position held back
/// on its link, its clock stopped at `CLOCK`.
fn relay_holding_a_fate() -> (Db, Db, Db, Link, Link) {
    let server = open(0, AuthorSubject::SYSTEM);
    let relay = open(1, user(1));
    relay.set_clock_for_test(Some(CLOCK));
    let tab = open(2, user(1));
    jazz::db::block_on(tab.set_non_durable_client());
    let link = connect(&server, &relay, user(1));
    let tab_link = connect(&relay, &tab, user(1));
    pump3(&server, &relay, &tab);
    link.hold_position();
    insert(&tab, 1, "a", "mine");
    pump3(&server, &relay, &tab);
    (server, relay, tab, link, tab_link)
}

/// The relay's stopped clock (Unix ms).
const CLOCK: i64 = 1_800_000_000_000;

/// The upstream's position can lag where a commit landed (a sharded
/// gateway's, or a cross-shard hold's): a relay whose ask for its position
/// is answered below a fate it holds asks again after a wait, by its
/// clock, until the position covers it, rather than wait for unrelated
/// traffic.
#[test]
fn a_relay_asks_again_for_its_position_while_it_lags_a_held_fate() {
    let (server, relay, tab, link, _tab_link) = relay_holding_a_fate();
    let mut global = std::pin::pin!(tab.wait_for_pending_writes(DurabilityTier::Global));
    assert!(poll(global.as_mut()).is_pending());
    assert_eq!(position_asks(&link), ["docs"], "asked once, at once");
    // The positions sent so far, its first ask's answer included, lagged
    // the commit: they never cover it. Later ones get through. The
    // position moves on (the lagging shard caught up), but the link
    // delivers nothing that would carry it.
    *link.hold.borrow_mut() = None;
    assert!(!link.held.borrow().is_empty(), "the first ask was answered");
    link.held.borrow_mut().clear();
    insert(&server, 5, "b", "theirs");
    for _ in 0..3 {
        pump3(&server, &relay, &tab);
    }
    assert!(poll(global.as_mut()).is_pending());
    assert_eq!(position_asks(&link).len(), 1, "not again before its wait");
    relay.set_clock_for_test(Some(CLOCK + 100));
    pump3(&server, &relay, &tab);
    assert_eq!(position_asks(&link).len(), 2, "asked again after 100 ms");
    assert!(matches!(poll(global.as_mut()), Poll::Ready(Ok(()))));
}

/// A relay's clock stepped back (a device's time changed) puts its next
/// ask off by no more than a wait, not by the step.
#[test]
fn a_relay_clock_stepped_back_does_not_put_off_its_next_ask() {
    let (server, relay, tab, link, _tab_link) = relay_holding_a_fate();
    let mut global = std::pin::pin!(tab.wait_for_pending_writes(DurabilityTier::Global));
    *link.hold.borrow_mut() = None;
    link.held.borrow_mut().clear();
    insert(&server, 5, "b", "theirs");
    pump3(&server, &relay, &tab);
    assert_eq!(position_asks(&link).len(), 1);
    // An hour back, before the next ask was due.
    let back = CLOCK - 3_600_000;
    relay.set_clock_for_test(Some(back));
    pump3(&server, &relay, &tab);
    assert_eq!(position_asks(&link).len(), 1, "not again before a wait");
    relay.set_clock_for_test(Some(back + 200));
    pump3(&server, &relay, &tab);
    assert_eq!(position_asks(&link).len(), 2, "asked again a wait later");
    assert!(matches!(poll(global.as_mut()), Poll::Ready(Ok(()))));
}

/// While its fates stay held, a relay's asks back off: the wait doubles
/// to 5 s, and past a minute of holding to a minute.
#[test]
fn a_relay_asks_less_often_the_longer_its_position_lags() {
    let (server, relay, tab, link, _tab_link) = relay_holding_a_fate();
    let mut global = std::pin::pin!(tab.wait_for_pending_writes(DurabilityTier::Global));
    let mut asked_at = Vec::new();
    for second in 0..=260_i64 {
        relay.set_clock_for_test(Some(CLOCK + second * 1_000));
        pump3(&server, &relay, &tab);
        while asked_at.len() < position_asks(&link).len() {
            asked_at.push(second);
        }
    }
    assert!(
        poll(global.as_mut()).is_pending(),
        "the position never came"
    );
    let within = |from: i64, to: i64| asked_at.iter().filter(|&&s| from <= s && s < to).count();
    // 100 ms doubling to 5 s: asked about a dozen times in the first minute.
    assert!(within(0, 60) >= 10, "{asked_at:?}");
    // Then the wait grows to a minute, and stays there: it keeps asking.
    let late: Vec<_> = asked_at
        .windows(2)
        .filter(|pair| pair[0] >= 60)
        .map(|pair| pair[1] - pair[0])
        .collect();
    assert_eq!(late, [5, 10, 20, 40, 60, 60], "{asked_at:?}");
    assert!(within(120, 261) <= 3, "{asked_at:?}");
}

/// A link that refuses the relay's ask for its position (it cannot read
/// that table, as with schema skew) carries no position: the relay asks
/// with another table at once, and once the link refused every table it
/// asks it nothing more, rather than retry the same refusal. A new link
/// is asked again.
#[test]
fn a_relay_asks_another_table_when_its_ask_is_refused_then_stops() {
    let server = open(0, AuthorSubject::SYSTEM);
    let relay = open(1, user(1));
    relay.set_clock_for_test(Some(CLOCK));
    let tab = open(2, user(1));
    jazz::db::block_on(tab.set_non_durable_client());
    let link = connect(&server, &relay, user(1));
    let _tab_link = connect(&relay, &tab, user(1));
    pump3(&server, &relay, &tab);
    // The link's answers to the relay's asks are refusals instead.
    let sent = link.sent.clone();
    link.hold(move |m| match m {
        SyncMessage::ConnectionSettled { .. } => true,
        SyncMessage::Settled { id, .. } => sent.borrow().iter().any(|asked| {
            matches!(asked, SyncMessage::Read { id: asked, query, .. }
                if asked == id && query.limit == Some(0))
        }),
        _ => false,
    });
    let refuse = |link: &Link| {
        let held = std::mem::take(&mut *link.held.borrow_mut());
        for message in held {
            if let SyncMessage::Settled { id, .. } = message {
                link.to_client.borrow_mut().push_back(SyncMessage::Refused {
                    id,
                    code: jazz::db::ErrorCode::Query,
                    message: "this link cannot read that table".to_owned(),
                });
            }
        }
    };
    insert(&tab, 1, "a", "mine");
    let mut global = std::pin::pin!(tab.wait_for_pending_writes(DurabilityTier::Global));
    pump3(&server, &relay, &tab);
    assert_eq!(position_asks(&link), ["docs"]);
    refuse(&link);
    pump3(&server, &relay, &tab);
    assert_eq!(
        position_asks(&link),
        ["docs", "comments"],
        "another table, at once"
    );
    refuse(&link);
    pump3(&server, &relay, &tab);
    relay.set_clock_for_test(Some(CLOCK + 600_000));
    for _ in 0..3 {
        pump3(&server, &relay, &tab);
    }
    assert_eq!(
        position_asks(&link),
        ["docs", "comments"],
        "nothing more once every table was refused"
    );
    assert!(poll(global.as_mut()).is_pending());

    assert!(relay.detach_connection(&link._upstream));
    let again = connect(&server, &relay, user(1));
    pump3(&server, &relay, &tab);
    assert_eq!(position_asks(&again), ["docs"], "a new link is asked");
    assert!(matches!(poll(global.as_mut()), Poll::Ready(Ok(()))));
}

/// A relay whose upstream turns out to serve another authority history
/// learns no later position of the one that accepted its sessions'
/// commits: it passes the fates it held on.
#[test]
fn a_relay_whose_upstream_changed_authority_passes_on_the_fates_it_held() {
    let authority = |node| {
        block_on(Db::open_history_complete(config(
            node,
            AuthorSubject::SYSTEM,
        )))
        .unwrap()
    };
    let server = authority(0);
    let relay = open(1, user(1));
    let tab = open(2, user(1));
    jazz::db::block_on(tab.set_non_durable_client());
    let link = connect(&server, &relay, user(1));
    let _tab_link = connect(&relay, &tab, user(1));
    pump3(&server, &relay, &tab);
    link.hold_position();
    insert(&tab, 1, "a", "mine");
    let mut global = std::pin::pin!(tab.wait_for_pending_writes(DurabilityTier::Global));
    pump3(&server, &relay, &tab);
    assert!(poll(global.as_mut()).is_pending());

    assert!(relay.detach_connection(&link._upstream));
    // Another authority history: a store with its own namespace.
    let other = authority(9);
    insert(&other, 7, "b", "elsewhere");
    let other_link = connect(&other, &relay, user(1));
    pump3(&other, &relay, &tab);
    assert_eq!(
        relay
            .upstream_refusal(&other_link._upstream)
            .map(|error| error.code),
        Some(jazz::db::ErrorCode::AuthorityChanged)
    );
    assert!(matches!(poll(global.as_mut()), Poll::Ready(Ok(()))));
}

/// `db`'s Remote read of every doc, as a binding makes it (`Db::all` alone
/// never asks the server): its rows' ids and titles.
fn remote_read(db: &Db) -> Pin<Box<impl Future<Output = Vec<(RowUuid, Value)>> + '_>> {
    Box::pin(async move {
        let query = postcard::to_allocvec(&Query::from("docs")).unwrap();
        let remote = ReadOpts::for_read_tier(ReadTier::Remote);
        let result = db.all_serialized_query(&query, remote, None, None, None);
        let SerializedReadResult::Rows(rows) = result.await.unwrap() else {
            panic!("a row query");
        };
        rows.iter()
            .map(|row| (row.row_uuid(), row.cell("title").unwrap()))
            .collect()
    })
}

/// What a Remote read asked after `write` answers, when the connection's
/// position reaches the relay after the write's fate and the read's answer:
/// nothing until then, unless it is wrong. `arrive` lets the position in.
fn remote_read_after(
    write: impl FnOnce(&Db),
    arrive: impl FnOnce(&Db, &Db, &Db, Link),
) -> Vec<(RowUuid, Value)> {
    let server = open(0, AuthorSubject::SYSTEM);
    let relay = open(1, user(1));
    let tab = open(2, user(1));
    block_on(tab.set_non_durable_client());
    let link = connect(&server, &relay, user(1));
    let _tab_link = connect(&relay, &tab, user(1));
    insert(&server, 9, "a", "old");
    let mut warm = remote_read(&tab);
    assert!(poll(warm.as_mut()).is_pending());
    pump3(&server, &relay, &tab);
    assert!(poll(warm.as_mut()).is_ready());
    link.hold_position();
    write(&tab);
    let mut read = remote_read(&tab);
    assert!(poll(read.as_mut()).is_pending());
    pump3(&server, &relay, &tab);
    if let Poll::Ready(rows) = poll(read.as_mut()) {
        return rows;
    }
    arrive(&server, &relay, &tab, link);
    match poll(read.as_mut()) {
        Poll::Ready(rows) => rows,
        Poll::Pending => panic!("still waiting once the position arrived"),
    }
}

fn position_arrives(server: &Db, relay: &Db, tab: &Db, link: Link) {
    link.release();
    pump3(server, relay, tab);
}

fn title(title: &str) -> Value {
    Value::String(title.to_owned())
}

/// A Remote read a session asked for after its own write sees it: its relay
/// holds the write's fate until the connection's position arrives, and the
/// read's answer with it. Answered first, the session would leave the write
/// out as still pending, though the server's answer has it.
///
/// ```
/// server --Fate, Rows, Settled--> relay            tab: write pending
/// server --ConnectionSettled----> relay --Fate, Rows, Settled--> tab
/// ```
#[test]
fn a_relayed_remote_read_sees_the_sessions_own_insert() {
    let mut rows = remote_read_after(|tab| insert(tab, 1, "a", "mine"), position_arrives);
    rows.sort_by_key(|(id, _)| *id.0.as_bytes());
    assert_eq!(rows, [(row(1), title("mine")), (row(9), title("old"))]);
}

#[test]
fn a_relayed_remote_read_sees_the_sessions_own_update() {
    let write = |tab: &Db| {
        let cells = BTreeMap::from([("title".to_owned(), title("new"))]);
        block_on(tab.update("docs", row(9), cells, Default::default())).unwrap();
    };
    let rows = remote_read_after(write, position_arrives);
    assert_eq!(rows, [(row(9), title("new"))]);
}

#[test]
fn a_relayed_remote_read_sees_the_sessions_own_delete() {
    let write = |tab: &Db| {
        block_on(tab.delete("docs", row(9), Default::default())).unwrap();
    };
    let rows = remote_read_after(write, position_arrives);
    assert_eq!(rows, []);
}

/// The link drops before the position arrives: the next one brings it, and
/// the read ends with it.
#[test]
fn a_relayed_remote_read_waiting_for_a_fate_ends_after_a_reconnect() {
    let mut rows = remote_read_after(
        |tab| insert(tab, 1, "a", "mine"),
        |server, relay, tab, link| {
            assert!(relay.detach_connection(&link._upstream));
            pump3(server, relay, tab);
            let _again = connect(server, relay, user(1));
            pump3(server, relay, tab);
        },
    );
    rows.sort_by_key(|(id, _)| *id.0.as_bytes());
    assert_eq!(rows, [(row(1), title("mine")), (row(9), title("old"))]);
}

/// No position can come any more (the relay's host says it has no server):
/// the relay passes the fate on, and the answer it already had with it.
#[test]
fn a_relayed_remote_read_waiting_for_a_fate_ends_without_a_server() {
    let rows = remote_read_after(
        |tab| insert(tab, 1, "a", "mine"),
        |server, relay, tab, link| {
            assert!(relay.detach_connection(&link._upstream));
            block_on(relay.set_remote_link_hint(RemoteLinkHint::NoServer));
            pump3(server, relay, tab);
        },
    );
    assert_eq!(rows.len(), 2);
}

/// Only the writer's reads wait for its fate: another session of the same
/// relay is answered at once.
#[test]
fn a_held_fate_delays_no_other_sessions_remote_read() {
    let (server, relay, tab, link, _tab_link) = relay_holding_a_fate();
    let other = open(3, user(1));
    block_on(other.set_non_durable_client());
    let _other_link = connect(&relay, &other, user(1));
    let mut read = remote_read(&other);
    let mut own = remote_read(&tab);
    assert!(poll(read.as_mut()).is_pending());
    assert!(poll(own.as_mut()).is_pending());
    for _ in 0..8 {
        for db in [&other, &tab, &relay, &server, &relay, &other, &tab] {
            block_on(db.tick()).unwrap();
        }
    }
    assert!(matches!(poll(read.as_mut()), Poll::Ready(rows) if rows.len() == 1));
    assert!(poll(own.as_mut()).is_pending(), "its writer's waits");
    link.release();
    pump3(&server, &relay, &tab);
    assert!(matches!(poll(own.as_mut()), Poll::Ready(rows) if rows.len() == 1));
}

/// A session that closes takes the fates its relay held for it along: the
/// next session the relay serves, in the same slot, is not handed them.
#[test]
fn a_closed_sessions_held_fates_go_with_it() {
    let server = open(0, AuthorSubject::SYSTEM);
    let relay = open(1, user(1));
    let tab = open(2, user(1));
    jazz::db::block_on(tab.set_non_durable_client());
    let link = connect(&server, &relay, user(1));
    let tab_link = connect(&relay, &tab, user(1));
    pump3(&server, &relay, &tab);
    link.hold_position();
    insert(&tab, 1, "a", "mine");
    pump3(&server, &relay, &tab);
    let fates = |link: &Link| {
        link.log
            .borrow()
            .iter()
            .filter(|m| matches!(m, SyncMessage::Fate { .. }))
            .count()
    };
    assert_eq!(fates(&tab_link), 0, "held");

    relay.disconnect_subscriber(tab_link.subscriber);
    let next = open(3, user(1));
    jazz::db::block_on(next.set_non_durable_client());
    let next_link = connect(&relay, &next, user(1));
    link.release();
    pump3(&server, &relay, &next);
    assert_eq!(
        fates(&next_link),
        0,
        "the next session is not handed the closed one's fate"
    );
}

/// Reopened, a replica still names its own commits accepted past what it
/// knows by transaction: its settled-transaction records say which.
#[test]
fn a_restart_keeps_own_commits_accepted_past_the_known_position() {
    let path = scratch("own");
    let server = open(0, AuthorSubject::SYSTEM);
    let held = {
        let client = open_file(&path, 1, user(1));
        let link = connect(&server, &client, user(1));
        let _room = Room::open(&client, "a");
        pump(&server, &client);
        link.hold_position();
        insert(&client, 1, "a", "mine");
        pump(&server, &client);
        let held = block_on(client.capture_snapshot()).unwrap();
        assert_eq!(held.dots.len(), 1);
        held
    };
    let client = open_file(&path, 1, user(1));
    let reopened = block_on(client.capture_snapshot()).unwrap();
    assert_eq!(reopened.global_base, held.global_base);
    assert_eq!(reopened.dots, held.dots, "still named by transaction");
    let _link = connect(&server, &client, user(1));
    let _room = Room::open(&client, "a");
    pump(&server, &client);
    let after = block_on(client.capture_snapshot()).unwrap();
    assert!(after.dots.is_empty(), "the connection's position covers it");
}

/// Reopened, a replica reads others' versions it holds past what it knows
/// as of `known`, as before the restart, until its upstream settles them.
#[test]
fn a_restart_reads_held_versions_as_of_the_known_position() {
    let path = scratch("foreign");
    let server = open(0, AuthorSubject::SYSTEM);
    {
        let client = open_file(&path, 1, user(1));
        let link = connect(&server, &client, user(1));
        let mut a = Room::open(&client, "a");
        pump(&server, &client);
        insert(&server, 1, "a", "settled");
        pump(&server, &client);
        assert_eq!(a.titles(), titles(&["settled"]));
        link.hold(|m| {
            matches!(
                m,
                SyncMessage::Settled { .. } | SyncMessage::ConnectionSettled { .. }
            )
        });
        insert(&server, 2, "a", "unsettled");
        pump(&server, &client);
        assert_eq!(local_titles(&client), titles(&["settled"]));
    }
    let client = open_file(&path, 1, user(1));
    assert_eq!(
        local_titles(&client),
        titles(&["settled"]),
        "the store holds the newer version, read as of known"
    );
    let mut a = Room::open(&client, "a");
    let link = connect(&server, &client, user(1));
    // The reopened result's rows arrive a drain before its settle does.
    link.hold(|m| {
        matches!(
            m,
            SyncMessage::Settled { .. } | SyncMessage::ConnectionSettled { .. }
        )
    });
    pump(&server, &client);
    assert_eq!(a.titles(), titles(&["settled"]), "not settled yet");
    link.release();
    pump(&server, &client);
    assert_eq!(
        a.titles(),
        titles(&["settled", "unsettled"]),
        "the open result shows it once settled"
    );
    assert_eq!(local_titles(&client), titles(&["settled", "unsettled"]));
}

/// A serializable transaction begun while this replica's own commit is
/// accepted past what it knows reads that commit, and the authority
/// validates its reads as they were read: the commit is accepted.
#[test]
fn a_serializable_commit_over_own_writes_accepted_past_the_position_holds() {
    let server = open(0, AuthorSubject::SYSTEM);
    let client = open(1, user(1));
    let link = connect(&server, &client, user(1));
    let _room = Room::open(&client, "a");
    pump(&server, &client);
    link.hold_position();
    insert(&client, 1, "a", "mine");
    pump(&server, &client);
    assert_eq!(block_on(client.capture_snapshot()).unwrap().dots.len(), 1);

    let open = OpenTransactionId::new();
    block_on(client.begin_serializable(open)).unwrap();
    let query = Query::from("docs").filter(eq(col("room"), lit(Value::String("a".into()))));
    let prepared = client.prepare_query(&query).unwrap();
    let read = drive(
        &server,
        &client,
        client.tx_ref(open).all_prepared(&prepared),
    )
    .unwrap();
    assert_eq!(
        read.len(),
        1,
        "the transaction reads its own accepted write"
    );
    block_on(client.tx_ref(open).update(
        "docs",
        row(1),
        doc("a", "mine, edited"),
        Default::default(),
    ))
    .unwrap();
    drive(&server, &client, client.commit_serializable_handle(open)).unwrap();
    pump(&server, &client);
    link.release();
    pump(&server, &client);
    let on_server = |db: &Db| {
        let prepared = db.prepare_query(&Query::from("docs")).unwrap();
        block_on(db.all(&prepared, ReadOpts::default()))
            .unwrap()
            .iter()
            .map(|row| format!("{:?}", row.cell("title")))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        on_server(&server),
        vec![format!("{:?}", Some(Value::String("mine, edited".into())))],
        "the authority accepted it"
    );
}

/// A row that arrives before its read's settle and the connection's
/// position, which follow in a later drain (one server tick can reach the
/// client across several), is hidden until they arrive, then shown.
#[test]
fn a_row_shown_once_its_settle_arrives_in_a_later_drain() {
    let server = open(0, AuthorSubject::SYSTEM);
    let client = open(1, user(1));
    let link = connect(&server, &client, user(1));
    let mut a = Room::open(&client, "a");
    let read_a = link.next_read(|| pump(&server, &client));
    assert_eq!(a.titles(), titles(&[]));
    link.hold(move |m| match m {
        SyncMessage::Settled { id, .. } => *id == read_a,
        SyncMessage::ConnectionSettled { .. } => true,
        _ => false,
    });
    insert(&server, 1, "a", "theirs");
    pump(&server, &client);
    assert_eq!(a.titles(), titles(&[]), "its settle has not arrived");
    link.release();
    pump(&server, &client);
    assert_eq!(a.titles(), titles(&["theirs"]), "the live result shows it");
}

/// A one-shot read its upstream answered shows what it fetched, though
/// the connection's position has not reached it yet.
#[test]
fn a_one_shot_read_shows_the_rows_it_fetched() {
    let server = open(0, AuthorSubject::SYSTEM);
    let client = open(1, user(1));
    let link = connect(&server, &client, user(1));
    pump(&server, &client);
    link.hold_position();
    insert(&server, 1, "a", "theirs");
    let query = postcard::to_allocvec(&Query::from("docs")).unwrap();
    let opts = ReadOpts {
        tier: ReadTier::Remote,
        ..ReadOpts::default()
    };
    let read = client.all_serialized_query(&query, opts, None, None, None);
    let rows = match drive(&server, &client, read).unwrap() {
        jazz::db::SerializedReadResult::Rows(rows) => rows,
        other => panic!("{other:?}"),
    };
    assert_eq!(rows.len(), 1, "the fetched row shows");
    assert_eq!(
        local_titles(&client),
        titles(&[]),
        "a local read reads as of the connection's position"
    );
    link.release();
    pump(&server, &client);
    assert_eq!(local_titles(&client), titles(&["theirs"]));
}

/// A live result's array relations read as of the same position as its
/// rows: a related row past its read's settle shows once the settle does.
#[test]
fn related_rows_read_as_of_the_results_settle() {
    let server = open(0, AuthorSubject::SYSTEM);
    let client = open(1, user(1));
    let link = connect(&server, &client, user(1));
    let query =
        Query::from("docs").array_subquery(ArraySubquery::new("comments", "comments", "doc", "id"));
    let prepared = client.prepare_query(&query).unwrap();
    let mut stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    let read = link.next_read(|| pump(&server, &client));
    insert(&server, 1, "a", "doc");
    pump(&server, &client);
    let mut comments = BTreeMap::new();
    let mut count = |stream: &mut SubscriptionStream| {
        while let Some(event) = stream.try_next_event() {
            if let SubscriptionEvent::Delta { added, updated, .. } = event {
                for row in added.into_iter().chain(updated) {
                    let Some(Value::Array(list)) = row.row.cell("comments") else {
                        panic!("a comments array");
                    };
                    comments.insert(row.row.row_uuid(), list.len());
                }
            }
        }
        comments.get(&row(1)).copied()
    };
    assert_eq!(count(&mut stream), Some(0));

    link.hold(move |m| match m {
        SyncMessage::Settled { id, .. } => *id == read,
        SyncMessage::ConnectionSettled { .. } => true,
        _ => false,
    });
    block_on(server.insert(
        "comments",
        BTreeMap::from([
            ("doc".to_owned(), Value::Uuid(row(1).0)),
            ("body".to_owned(), Value::String("first".into())),
        ]),
        InsertOptions::default(),
    ))
    .unwrap();
    pump(&server, &client);
    // A one-shot read's relations read as of its position too.
    let local = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..ReadOpts::default()
    };
    let bytes = postcard::to_allocvec(&query).unwrap();
    let nested = |opts: ReadOpts| match block_on(
        client.all_serialized_query(&bytes, opts, None, None, None),
    )
    .unwrap()
    {
        jazz::db::SerializedReadResult::Relation(snapshot) => snapshot.rows,
        jazz::db::SerializedReadResult::Rows(rows) => rows,
    };
    let docs = nested(local.clone());
    assert_eq!(
        docs[0].cell("comments"),
        Some(Value::Array(Vec::new())),
        "a one-shot read leaves the comment out until the position reaches it"
    );
    assert_eq!(
        count(&mut stream),
        Some(0),
        "the comment arrived past the result's settle"
    );
    link.release();
    pump(&server, &client);
    assert_eq!(count(&mut stream), Some(1));
    let docs = nested(local);
    assert!(
        matches!(docs[0].cell("comments"), Some(Value::Array(list)) if list.len() == 1),
        "then it shows"
    );
}

/// A relay with no server numbers no accepted positions: a tab's result
/// it serves settles at the authority position the relay last synced,
/// while the relay's own write stays pending.
#[test]
fn a_relay_with_no_server_settles_its_tabs_at_the_authority_position_it_holds() {
    let server = open(0, AuthorSubject::SYSTEM);
    let relay = open(1, user(1));
    let tab = open(2, user(1));
    jazz::db::block_on(tab.set_non_durable_client());
    jazz::db::block_on(relay.set_remote_link_hint(jazz::db::RemoteLinkHint::NoServer));
    let tab_link = connect(&relay, &tab, user(1));
    let mut a = Room::open(&tab, "a");
    pump3(&server, &relay, &tab);
    insert(&relay, 1, "a", "the relay's");
    tab_link.log.borrow_mut().clear();
    pump3(&server, &relay, &tab);
    assert_eq!(a.titles(), titles(&["the relay's"]));
    let settled: Vec<u64> = tab_link
        .log
        .borrow()
        .iter()
        .filter_map(|m| match m {
            SyncMessage::Settled { through, .. } => Some(*through),
            _ => None,
        })
        .collect();
    assert!(!settled.is_empty(), "the tab's result settles");
    assert!(
        settled.iter().all(|&at| at == 0),
        "settled at the authority's position the relay holds: {settled:?}"
    );
}

/// A relay whose host reports no server after a tab subscribed serves
/// that read itself from then on: its settles stay at the authority's seq
/// it knew, however many writes of its own it holds pending.
#[test]
fn a_relay_that_loses_its_server_settles_earlier_reads_at_the_authority_position() {
    let server = open(0, AuthorSubject::SYSTEM);
    let relay = open(1, user(1));
    let tab = open(2, user(1));
    jazz::db::block_on(tab.set_non_durable_client());
    let _link = connect(&server, &relay, user(1));
    let tab_link = connect(&relay, &tab, user(1));
    let mut a = Room::open(&tab, "a");
    insert(&server, 20, "c", "the server's");
    pump3(&server, &relay, &tab);
    jazz::db::block_on(relay.set_remote_link_hint(jazz::db::RemoteLinkHint::NoServer));
    let known = server.seq_high_water();
    // The relay's own writes, pending: they number no accepted position.
    for n in 10..15 {
        insert(&relay, n, "b", "elsewhere");
    }
    insert(&relay, 1, "a", "the relay's");
    tab_link.log.borrow_mut().clear();
    pump3(&server, &relay, &tab);
    assert_eq!(a.titles(), titles(&["the relay's"]));
    let settled: Vec<u64> = tab_link
        .log
        .borrow()
        .iter()
        .filter_map(|m| match m {
            SyncMessage::Settled { through, .. } => Some(*through),
            _ => None,
        })
        .collect();
    assert!(
        !settled.is_empty() && settled.iter().all(|&seq| seq <= known),
        "every settle at most the authority's seq {known}: {settled:?}"
    );
}

/// A read a tab opened while its relay had no server settles as far as
/// the relay's upstream read once the server is back, ahead of the
/// connection's position.
#[test]
fn a_relay_back_from_no_server_forwards_its_reads_upstream_settles() {
    let server = open(0, AuthorSubject::SYSTEM);
    let relay = open(1, user(1));
    let tab = open(2, user(1));
    jazz::db::block_on(tab.set_non_durable_client());
    let link = connect(&server, &relay, user(1));
    jazz::db::block_on(relay.set_remote_link_hint(jazz::db::RemoteLinkHint::NoServer));
    let _tab_link = connect(&relay, &tab, user(1));
    let mut a = Room::open(&tab, "a");
    pump3(&server, &relay, &tab);
    jazz::db::block_on(relay.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
    pump3(&server, &relay, &tab);
    link.hold_position();
    insert(&server, 1, "a", "the server's");
    pump3(&server, &relay, &tab);
    assert_eq!(a.titles(), titles(&["the server's"]));
}

/// Two writers insert the same explicit row id. The other's version
/// reaches this replica before its own commit's fate: its pending insert
/// still overlays it, and the refusing fate then drops it whole.
#[test]
fn a_pending_insert_overlays_another_writers_row_of_the_same_id_until_its_fate() {
    let server = open(0, AuthorSubject::SYSTEM);
    let client = open(1, user(1));
    let link = connect(&server, &client, user(1));
    let _all = Room::open(&client, "a");
    pump(&server, &client);
    insert(&server, 1, "a", "theirs");
    insert(&client, 1, "a", "mine");
    link.hold(|m| matches!(m, SyncMessage::Fate { .. }));
    pump(&server, &client);
    let current = |client: &Db| -> BTreeSet<String> {
        let prepared = client.prepare_query(&Query::from("docs")).unwrap();
        client
            .read(&prepared)
            .unwrap()
            .iter()
            .map(|row| match row.cell("title") {
                Some(Value::String(title)) => title,
                other => panic!("title {other:?}"),
            })
            .collect()
    };
    assert_eq!(current(&client), titles(&["mine"]), "until its fate");
    link.release();
    pump(&server, &client);
    assert_eq!(current(&client), titles(&["theirs"]), "refused, it drops");
}
