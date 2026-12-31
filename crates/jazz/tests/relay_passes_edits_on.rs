//! A tab's edit was made on top of another edit its worker knows nothing of:
//! the worker lost its store, and nobody sends that edit again. Only the
//! server can tell what became of it, so the worker passes the new edit on
//! instead of refusing it (SPEC 4 §4.6, "Base of a write"; jazz#6847).

use crate::common;
use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};
use jazz::db::{
    Db, DbConfig, DbIdentity, ErrorCode, ReadOpts, Reason, RemoteLinkHint, SubscriptionStream,
    Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{MigrationLens, TableLens};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, HistoryRetention, RowDescriptor, Schema,
    TableName, TableSchema,
};
use std::collections::BTreeMap;
use std::time::Duration;

/// How long a worker waits for a lost edit in these tests: until the test
/// ends the wait (see `Net::end_the_wait`), however slow the machine.
const WAIT: Duration = Duration::from_secs(600);

/// The user both tabs and their worker are signed in as.
fn user() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

/// What `notes(body)` keeps.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Notes {
    /// Every version; concurrent edits of `body` merge.
    Merged,
    /// Every version of a `body` too long to travel whole.
    Long,
    /// Every version; the later edit of `body` wins.
    Whole,
    /// The latest version only.
    LatestOnly,
}

impl Notes {
    fn schema(self) -> JazzSchema {
        let body = ColumnDescriptor::new("body", ColumnType::Text);
        let body = match self {
            Notes::Merged => body.merge_strategy(ColumnMergeStrategy::Text),
            _ => body,
        };
        let mut table =
            TableSchema::with_policies(RowDescriptor::new(vec![body]), allow_all_policies());
        if self == Notes::LatestOnly {
            table.history = HistoryRetention::Latest;
        }
        compile_schema(&Schema::from([(TableName::new("notes"), table)]))
    }

    fn open(self, node: u8, author: AuthorSubject) -> Db {
        let node = NodeUuid::from_bytes([node; 16]);
        let db = block_on(Db::open(DbConfig::new(
            self.schema(),
            DbIdentity { node, author },
        )))
        .unwrap();
        db.track_upstream_rejections();
        db
    }

    /// Four lines; long ones for `Long`.
    fn text(self, lines: [&str; 4]) -> String {
        let mut x = 5u64;
        let mut long = || {
            let letters = (0..100_000).map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (b'a' + (x % 26) as u8) as char
            });
            letters.collect::<String>()
        };
        lines
            .map(|line| match self {
                Notes::Long => format!("{line}{}\n", long()),
                _ => format!("{line}\n"),
            })
            .concat()
    }
}

fn connect(client: &Db, server: &Db) -> Upstream {
    let (a, b) = duplex();
    let up = block_on(client.connect_upstream(a));
    block_on(server.accept_subscriber(b, user())).unwrap();
    up
}

fn pump(dbs: &[&Db]) {
    for _ in 0..30 {
        for db in dbs.iter().chain(dbs.iter().rev()) {
            block_on(db.tick()).unwrap();
        }
    }
}

fn hold(db: &Db) -> SubscriptionStream {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.subscribe(&query, ReadOpts::default())).unwrap()
}

fn body(db: &Db) -> String {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    match rows[0].cell("body") {
        Some(Value::String(body)) => body,
        other => panic!("{other:?}"),
    }
}

fn write(db: &Db, row: RowUuid, body: &str) {
    let cells = BTreeMap::from([("body".to_owned(), Value::String(body.to_owned()))]);
    block_on(db.update("notes", row, cells, Default::default())).unwrap();
}

/// How often `tab` was told an edit is refused for what it was made on.
#[track_caller]
fn told(tab: &Db) -> usize {
    let told = tab.take_upstream_rejections();
    for told in &told {
        let why = (told.error.code, told.error.reason);
        let built_on = (ErrorCode::WriteRejected, Some(Reason::PredecessorRejected));
        assert_eq!(why, built_on, "{}", told.error);
    }
    told.len()
}

struct Net {
    notes: Notes,
    server: Db,
    worker: Db,
    up: Upstream,
    alice: Db,
    bob: Db,
    links: Vec<Upstream>,
    row: RowUuid,
    _views: [SubscriptionStream; 2],
}

impl Net {
    /// Alice's and Bob's tabs share a worker; all have the note.
    fn new(notes: Notes) -> Net {
        let server = notes.open(0xc0, AuthorSubject::SYSTEM);
        block_on(server.set_authority()).unwrap();
        let first = notes.text(["one", "two", "three", "four"]);
        let cells = BTreeMap::from([("body".to_owned(), Value::String(first.clone()))]);
        let row = block_on(server.insert("notes", cells, Default::default()))
            .unwrap()
            .row_uuid();
        let worker = notes.open(3, user());
        let [alice, bob] = [11, 12].map(|node| {
            let tab = notes.open(node, user());
            block_on(tab.set_non_durable_client());
            block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
            tab
        });
        let _views = [&alice, &bob].map(hold);
        let up = connect(&worker, &server);
        block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
        let links = [&alice, &bob].map(|tab| connect(tab, &worker)).into();
        pump(&[&alice, &bob, &worker, &server]);
        assert_eq!((body(&alice), body(&bob)), (first.clone(), first));
        Net {
            notes,
            server,
            worker,
            up,
            alice,
            bob,
            links,
            row,
            _views,
        }
    }

    fn worker_offline(&self) {
        self.worker.detach_connection(&self.up);
        block_on(self.worker.set_remote_link_hint(RemoteLinkHint::Failed));
    }

    fn worker_online(&mut self) {
        self.up = connect(&self.worker, &self.server);
        block_on(self.worker.set_remote_link_hint(RemoteLinkHint::Live));
    }

    /// The worker's store is lost: another one starts, offline, and no tab
    /// is connected to it yet.
    fn lose_the_worker(&mut self, node: u8) {
        for link in self.links.drain(..) {
            self.alice.detach_connection(&link);
            self.bob.detach_connection(&link);
        }
        self.worker = self.notes.open(node, user());
        block_on(self.worker.set_remote_link_hint(RemoteLinkHint::Failed));
        self.worker.set_base_wait_for_test(WAIT);
    }

    /// The worker's wait is over at its next tick.
    fn end_the_wait(&self) {
        self.worker.set_base_wait_for_test(Duration::ZERO);
    }

    /// Alice's tab reaches the worker, which waits as long as it ever does.
    fn alice_connects_and_waits(&mut self) {
        self.links.push(connect(&self.alice, &self.worker));
        self.sync();
        self.end_the_wait();
        self.sync();
    }

    fn bob_connects(&mut self) {
        self.links.push(connect(&self.bob, &self.worker));
        self.sync();
    }

    fn sync(&self) {
        pump(&[&self.alice, &self.bob, &self.worker, &self.server]);
    }

    /// Offline, Bob edits line one and Alice line three on top of that; the
    /// worker loses both. With `reached`, Bob's edit is at the server by
    /// another way, and his tab is gone.
    fn lose_both_edits(&mut self, reached: bool) {
        self.worker_offline();
        let bobs = self.notes.text(["one bob", "two", "three", "four"]);
        write(&self.bob, self.row, &bobs);
        pump(&[&self.bob, &self.worker, &self.alice]);
        assert_eq!(body(&self.alice), bobs);
        let both = self.notes.text(["one bob", "two", "three alice", "four"]);
        write(&self.alice, self.row, &both);
        pump(&[&self.alice, &self.worker]);
        self.lose_the_worker(4);
        if reached {
            let direct = connect(&self.bob, &self.server);
            pump(&[&self.bob, &self.server]);
            assert_eq!(body(&self.server), bobs);
            self.bob.detach_connection(&direct);
        }
    }
}

/// Bob's edit is at the server, but the new worker cannot know. Alice's edit
/// on top of it lands once the wait is over, and nobody is told it failed.
///
/// ```text
/// Bob's tab ───────────────his edit────────────────► server
/// Alice's tab ──her edit, on his──► new worker ────► server
/// ```
///
/// A worker that is offline when the wait ends refuses her edit, and she is
/// told: it does not know how the app's current version keeps the table.
#[test]
fn an_edit_on_one_only_the_server_has_lands() {
    for notes in [Notes::Merged, Notes::Long] {
        for online in [true, false] {
            let mut net = Net::new(notes);
            net.lose_both_edits(true);
            if online {
                net.worker_online();
            }
            net.alice_connects_and_waits();
            assert_eq!(told(&net.alice), usize::from(!online), "{notes:?}");
            assert_eq!(net.alice.pending_upload_count(), 0, "{notes:?}");
            if !online {
                net.worker_online();
                net.sync();
            }
            let alices = if online { "three alice" } else { "three" };
            let end = notes.text(["one bob", "two", alices, "four"]);
            for db in [&net.server, &net.worker, &net.alice] {
                assert!(body(db) == end, "{notes:?}, online {online}");
            }
            assert_eq!(told(&net.alice), 0, "{notes:?}: told once");
        }
    }
}

/// Bob's edit never reached the server, and his tab is gone. Alice's edit is
/// refused, by the server or by a worker that is offline, and she is told,
/// once.
#[test]
fn an_edit_on_one_nobody_has_is_refused_and_told() {
    for notes in [Notes::Merged, Notes::Long] {
        for online in [true, false] {
            let mut net = Net::new(notes);
            net.lose_both_edits(false);
            if online {
                net.worker_online();
            }
            net.alice_connects_and_waits();
            assert_eq!(told(&net.alice), 1, "{notes:?}, online {online}");
            assert_eq!(net.alice.pending_upload_count(), 0, "{notes:?}");
            if !online {
                net.worker_online();
                net.sync();
            }
            let first = notes.text(["one", "two", "three", "four"]);
            for db in [&net.server, &net.worker, &net.alice] {
                assert!(body(db) == first, "{notes:?}, online {online}");
            }
            assert_eq!(told(&net.alice), 0, "{notes:?}: told once");
        }
    }
}

/// Alice's first edit is at the server; she made the second before she heard,
/// and the worker lost it. The new worker does not know the first, and the
/// second lands all the same. A table that keeps only the latest version
/// refuses it, and she is told (see below).
#[test]
fn an_edit_on_the_tab_s_own_earlier_one_lands() {
    for notes in [Notes::Merged, Notes::Long, Notes::LatestOnly] {
        let mut net = Net::new(notes);
        let first = notes.text(["one alice", "two", "three", "four"]);
        write(&net.alice, net.row, &first);
        block_on(net.alice.tick()).unwrap();
        pump(&[&net.worker, &net.server]);
        assert!(body(&net.server) == first, "{notes:?}");
        let second = notes.text(["one alice", "two", "three alice", "four"]);
        write(&net.alice, net.row, &second);
        net.worker_offline();
        pump(&[&net.alice, &net.worker]);
        assert_eq!(net.alice.pending_upload_count(), 1, "{notes:?}");

        net.lose_the_worker(4);
        net.worker_online();
        net.alice_connects_and_waits();
        let (end, refused) = match notes {
            Notes::LatestOnly => (first, 1),
            _ => (second, 0),
        };
        assert_eq!(told(&net.alice), refused, "{notes:?}");
        for db in [&net.server, &net.worker, &net.alice] {
            assert!(body(db) == end, "{notes:?}");
        }
    }
}

/// In a table that keeps only the latest version the server takes any edit.
/// Were Alice's passed on, Bob's older one would replace it once his tab is
/// back, and she would never hear. So the worker refuses what she made on top
/// of his edit, and what she made on top of that, and tells her of each.
#[test]
fn a_latest_only_edit_is_refused_and_told_rather_than_overwritten() {
    let mut net = Net::new(Notes::LatestOnly);
    net.lose_both_edits(false);
    write(&net.alice, net.row, "alice again");
    net.worker_online();
    net.alice_connects_and_waits();
    assert_eq!(told(&net.alice), 2);
    net.bob_connects();
    let bobs = Notes::LatestOnly.text(["one bob", "two", "three", "four"]);
    for db in [&net.server, &net.alice, &net.bob] {
        assert_eq!(body(db), bobs);
    }
    assert_eq!((told(&net.alice), told(&net.bob)), (0, 0));
}

/// The same when the worker that refused Alice's first edit is lost before
/// her second reaches it: the next one knows neither edit, nor the refusal.
#[test]
fn a_latest_only_edit_on_a_refused_one_is_told_after_another_restart() {
    let mut net = Net::new(Notes::LatestOnly);
    net.lose_both_edits(false);
    net.links.push(connect(&net.alice, &net.worker));
    pump(&[&net.alice, &net.worker]);
    assert_eq!(told(&net.alice), 0, "it waits");
    net.end_the_wait();
    pump(&[&net.worker]);
    write(&net.alice, net.row, "alice again");
    block_on(net.alice.tick()).unwrap();
    assert_eq!(told(&net.alice), 1, "the first");
    assert_eq!(net.alice.pending_upload_count(), 1, "the second");

    net.lose_the_worker(5);
    net.worker_online();
    net.alice_connects_and_waits();
    assert_eq!(told(&net.alice), 1, "the second");
    net.bob_connects();
    let bobs = Notes::LatestOnly.text(["one bob", "two", "three", "four"]);
    for db in [&net.server, &net.alice, &net.bob] {
        assert_eq!(body(db), bobs);
    }
}

/// The app switched the table to the latest version only, and the worker,
/// which starts offline, has not heard. It refuses Alice's edit rather than
/// keep it for a server that would take it and then let Bob's replace it.
#[test]
fn an_offline_worker_refuses_an_edit_to_a_table_switched_to_latest_only() {
    for online in [false, true] {
        let mut net = Net::new(Notes::Whole);
        let (from, to) = (Notes::Whole.schema(), Notes::LatestOnly.schema());
        let same = TableLens {
            source_table: "notes".into(),
            target_table: "notes".into(),
            ops: Vec::new(),
        };
        let lens = MigrationLens::new(from.version_id(), to.version_id(), vec![same]).unwrap();
        net.lose_both_edits(false);
        block_on(net.server.admit_schema_with_lenses(to, &[lens])).unwrap();
        if online {
            net.worker_online();
        }
        net.alice_connects_and_waits();
        assert_eq!(told(&net.alice), 1, "online {online}");
        if !online {
            net.worker_online();
        }
        net.bob_connects();
        let bobs = net.notes.text(["one bob", "two", "three", "four"]);
        for db in [&net.server, &net.alice, &net.bob] {
            assert_eq!(body(db), bobs, "online {online}");
        }
    }
}

/// Alice types on while a worker that lost its store connects. Her second
/// edit was made on her first, which only the server has.
///
/// ```text
/// Alice's tab ──first──► worker ✗ ──► server
/// Alice's tab ──second, on the first──► new worker ··· its list ··· ──► server
/// ```
fn alice_types_on(notes: Notes) -> Net {
    let mut net = Net::new(notes);
    write(
        &net.alice,
        net.row,
        &notes.text(["one alice", "two", "three", "four"]),
    );
    block_on(net.alice.tick()).unwrap();
    pump(&[&net.worker, &net.server]);
    write(
        &net.alice,
        net.row,
        &notes.text(["one alice", "two alice", "three", "four"]),
    );
    net.worker_offline();
    pump(&[&net.alice, &net.worker]);
    assert_eq!(net.alice.pending_upload_count(), 1, "{notes:?}");
    net.lose_the_worker(4);
    net.links.push(connect(&net.alice, &net.worker));
    net.sync();
    net
}

/// Her second edit waits until the new worker has heard from the server, and
/// a third behind it: both land in order, and count as not uploaded until
/// then. In a table that keeps only the latest version both are refused.
#[test]
fn an_edit_on_the_tab_s_own_waits_for_the_server_s_list() {
    for notes in [Notes::Merged, Notes::Long, Notes::LatestOnly] {
        let mut net = alice_types_on(notes);
        let third = notes.text(["one alice", "two alice", "three alice", "four"]);
        write(&net.alice, net.row, &third);
        net.sync();
        assert_eq!(net.alice.pending_upload_count(), 2, "{notes:?}");
        assert_eq!(net.worker.pending_upload_count(), 0, "{notes:?}: held");
        assert_eq!(told(&net.alice), 0, "{notes:?}");

        net.worker_online();
        net.sync();
        let (end, refused) = match notes {
            Notes::LatestOnly => (notes.text(["one alice", "two", "three", "four"]), 2),
            _ => (third, 0),
        };
        assert_eq!(told(&net.alice), refused, "{notes:?}");
        assert_eq!(net.alice.pending_upload_count(), 0, "{notes:?}");
        for db in [&net.server, &net.worker, &net.alice] {
            assert!(body(db) == end, "{notes:?}");
        }
    }
}

/// The worker sends the edit on in the same tick that brings it the server's
/// list: nothing else wakes it before the wait is over.
#[test]
fn an_edit_that_waited_goes_up_with_the_server_s_list() {
    let mut net = alice_types_on(Notes::Merged);
    net.worker_online();
    for db in [&net.worker, &net.server, &net.worker, &net.server] {
        block_on(db.tick()).unwrap();
    }
    let end = net.notes.text(["one alice", "two alice", "three", "four"]);
    assert_eq!(body(&net.server), end);
}

/// Alice's tab loses the worker during the wait. Her edit still counts as not
/// uploaded, and lands once she is back.
#[test]
fn an_edit_that_waits_is_not_lost_with_its_link() {
    let mut net = alice_types_on(Notes::Merged);
    let link = net.links.pop().unwrap();
    assert!(net.alice.detach_connection(&link));
    net.worker_online();
    net.sync();
    assert_eq!(net.alice.pending_upload_count(), 1);
    assert_eq!(told(&net.alice), 0);

    net.links.push(connect(&net.alice, &net.worker));
    net.sync();
    assert_eq!(net.alice.pending_upload_count(), 0);
    assert_eq!(told(&net.alice), 0);
    let end = net.notes.text(["one alice", "two alice", "three", "four"]);
    assert_eq!(body(&net.server), end);
}

/// A worker that stays offline refuses her edit once the wait is over; one
/// that has no server at all does so at once.
#[test]
fn an_edit_on_the_tab_s_own_waits_no_longer_than_it_helps() {
    let net = alice_types_on(Notes::Merged);
    assert_eq!(told(&net.alice), 0, "it waits");
    net.end_the_wait();
    net.sync();
    assert_eq!(told(&net.alice), 1);
    assert_eq!(net.alice.pending_upload_count(), 0);

    let mut net = alice_types_on(Notes::Merged);
    assert_eq!(told(&net.alice), 0, "it waits");
    net.lose_the_worker(5);
    block_on(net.worker.set_remote_link_hint(RemoteLinkHint::NoServer));
    net.links.push(connect(&net.alice, &net.worker));
    net.sync();
    assert_eq!(told(&net.alice), 1, "at once");
}
