//! A large value's nodes cross each link once, however its answer is cut
//! into messages and however often reads run while they arrive (SPEC 19.8).
//!
//! These tests hold the line between two stores and hand messages over one
//! at a time, so a read runs again while the rest of an answer is still on
//! its way, as over a real connection. They count what crosses the line,
//! which no public API shows: the repeated download was invisible to reads.

use crate::common;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::Range;
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, Error, InsertOptions, ReadOpts, SubscriptionStream, SyncMessage,
    Transport, TransportError, WirePull, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use common::{allow_all_policies, compile_schema, exists, outer_eq, session_eq};

/// A photo larger than one answer (4 MiB) carries.
const PHOTO: usize = 4_750_000;

/// `Chunks` messages before an answer's last carry at least this.
const FRAME: usize = 1 << 20;

/// Rounds after which a read that still waits counts as stuck.
const ROUNDS: usize = 400;

fn user(n: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([n; 16])
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn open(node: u8, author: AuthorSubject) -> Db {
    let photos = TableSchemaBuilder::new("photos")
        .column("name", ColumnType::Text)
        .column("content", ColumnType::Bytea)
        .policies(allow_all_policies());
    // Readable by whoever a grant names.
    let grants = TableSchemaBuilder::new("grants")
        .fk_column("photo", "private")
        .column("reader", ColumnType::Text)
        .policies(allow_all_policies());
    let private = TableSchemaBuilder::new("private")
        .column("content", ColumnType::Bytea)
        .policies(allow_all_policies().with_select(exists(
            "grants",
            vec![
                outer_eq("photo", "id"),
                session_eq("reader", &["identity", "subject"]),
            ],
        )));
    let schema = SchemaBuilder::new()
        .table(photos)
        .table(grants)
        .table(private)
        .build();
    block_on(Db::open(DbConfig::new(
        compile_schema(&schema),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )))
    .unwrap()
}

/// Bytes without repeats, so the chunker cuts them into many leaves.
fn bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

fn insert(db: &Db, table: &str, n: u8, cells: Vec<(&str, Value)>) {
    let cells: BTreeMap<_, _> = cells.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
    let options = InsertOptions {
        row_id: Some(row(n)),
        ..Default::default()
    };
    block_on(db.insert(table, cells, options)).unwrap();
}

fn insert_photo(db: &Db, n: u8, content: &[u8]) {
    let name = Value::String(format!("photo {n}"));
    let content = Value::Bytes(content.to_vec());
    insert(db, "photos", n, vec![("name", name), ("content", content)]);
}

type Queue = Rc<RefCell<VecDeque<SyncMessage>>>;
/// By hash: how often a node was sent, and its size.
type Nodes = HashMap<[u8; 32], (usize, usize)>;

/// One connection. What the server sends waits on the line until the test
/// hands it over ([`Line::deliver`]); what the client sends arrives at once.
#[derive(Clone, Default)]
struct Line {
    up: Queue,
    on_the_way: Queue,
    arrived: Queue,
    asks: Rc<RefCell<Vec<WirePull>>>,
    nodes: Rc<RefCell<Nodes>>,
}

struct End {
    line: Line,
    server: bool,
}

impl Transport for End {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        let line = &self.line;
        match &message {
            SyncMessage::ChunkRequests { pulls } => {
                line.asks.borrow_mut().extend(pulls.iter().cloned());
            }
            SyncMessage::Chunks { nodes, .. } => {
                for node in nodes {
                    let mut sent = line.nodes.borrow_mut();
                    let entry = sent.entry(node.hash).or_insert((0, node.bytes.len()));
                    entry.0 += 1;
                }
            }
            _ => {}
        }
        let queue = if self.server {
            &line.on_the_way
        } else {
            &line.up
        };
        queue.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        let line = &self.line;
        let queue = if self.server { &line.up } else { &line.arrived };
        queue.borrow_mut().pop_front()
    }
}

impl Line {
    fn connect(server: &Db, client: &Db, identity: AuthorSubject) -> Self {
        let line = Self::default();
        let end = |server| {
            Box::new(End {
                line: line.clone(),
                server,
            })
        };
        let _ = block_on(client.connect_upstream(end(false)));
        block_on(server.accept_subscriber(end(true), identity)).unwrap();
        line
    }

    /// Hand over the next message; whether there was one.
    fn deliver(&self) -> bool {
        let next = self.on_the_way.borrow_mut().pop_front();
        next.map(|message| self.arrived.borrow_mut().push_back(message))
            .is_some()
    }

    fn deliver_all(&self) {
        while self.deliver() {}
    }

    fn asks(&self) -> usize {
        self.asks.borrow().len()
    }

    /// Node bytes sent, over the size of the nodes.
    fn times_sent(&self) -> f64 {
        let nodes = self.nodes.borrow();
        let sent: usize = nodes.values().map(|(times, size)| times * size).sum();
        let once: usize = nodes.values().map(|(_, size)| size).sum();
        sent as f64 / once as f64
    }

    fn sent_twice(&self) -> usize {
        self.nodes.borrow().values().filter(|(n, _)| *n > 1).count()
    }

    /// Forget what was counted so far.
    fn count_from_here(&self) {
        self.asks.borrow_mut().clear();
        self.nodes.borrow_mut().clear();
    }

    /// The `Chunks` on the line: each one's node bytes.
    fn frames(&self) -> Vec<usize> {
        let line = self.on_the_way.borrow();
        line.iter().filter_map(chunk_bytes).collect()
    }
}

fn chunk_bytes(message: &SyncMessage) -> Option<usize> {
    match message {
        SyncMessage::Chunks { nodes, .. } => Some(nodes.iter().map(|n| n.bytes.len()).sum()),
        _ => None,
    }
}

fn tick(db: &Db) {
    block_on(db.tick()).unwrap();
}

/// Tick the server only if something arrived for it, as its host does: it
/// must have nothing left over that only a later tick would send.
fn serve(server: &Db, line: &Line) {
    if !line.up.borrow().is_empty() {
        tick(server);
    }
    assert_eq!(server.next_chunk_pull_tick_ms(), None, "it kept pulls back");
}

fn subscribe(db: &Db, query: Query) -> SubscriptionStream {
    block_on(db.subscribe(&db.prepare_query(&query).unwrap(), ReadOpts::default())).unwrap()
}

fn read(db: &Db, table: &str, n: u8, range: Range<usize>) -> Result<Vec<u8>, Error> {
    let range = range.start as u64..range.end as u64;
    block_on(db.read_value_range(table, row(n), "content", range))
}

/// The photo as the replica's own rows show it, once it holds all of it.
fn shown(db: &Db, n: u8) -> Option<Vec<u8>> {
    let photo = Query::from("photos").filter(eq(col("id"), lit(Value::Uuid(row(n).0))));
    let photo = db.prepare_query(&photo.select(["content"])).unwrap();
    let rows = block_on(db.all(&photo, ReadOpts::default())).ok()?;
    match rows.first()?.cell("content") {
        Some(Value::Bytes(content)) => Some(content.clone()),
        other => panic!("photo {n}: {other:?}"),
    }
}

/// Alice's replica knows the photos' rows, and holds none of their content.
fn replica_of(server: &Db) -> (Db, Line) {
    let (alice, line, names) = replica_and_its_view(server);
    std::mem::forget(names);
    (alice, line)
}

/// The same, with the view that keeps the rows; it holds the store open.
fn replica_and_its_view(server: &Db) -> (Db, Line, SubscriptionStream) {
    let alice = open(1, user(1));
    let line = Line::connect(server, &alice, user(1));
    let names = subscribe(&alice, Query::from("photos").select(["name"]));
    for _ in 0..4 {
        tick(&alice);
        tick(server);
        line.deliver_all();
    }
    tick(&alice);
    assert_eq!(block_on(alice.large_value_nodes_for_test()).unwrap().0, 0);
    line.count_from_here();
    (alice, line, names)
}

/// Read over and over while one message at a time arrives, until it
/// answers.
fn read_as_it_arrives(
    server: &Db,
    alice: &Db,
    line: &Line,
    table: &str,
    n: u8,
    range: Range<usize>,
) -> Result<Vec<u8>, Error> {
    for _ in 0..ROUNDS {
        match read(alice, table, n, range.clone()) {
            Err(error) if error.is_missing_chunks() => {}
            answered => return answered,
        }
        tick(alice);
        serve(server, line);
        line.deliver();
        tick(alice);
    }
    panic!("the read of {table} {n} {range:?} is stuck");
}

/// One message at a time arrives until an open view of photo `n` has all
/// of it. Only the view reads meanwhile.
fn view_as_it_arrives(server: &Db, alice: &Db, line: &Line, n: u8) -> Vec<u8> {
    for _ in 0..ROUNDS {
        tick(alice);
        serve(server, line);
        if !line.deliver() && !alice.awaiting_chunks() {
            return shown(alice, n).expect("all of it arrived");
        }
    }
    panic!("the view of photo {n} is stuck");
}

/// Alice opens one photo. It takes more than one answer, and no node crosses
/// the line twice.
///
/// ```
/// alice ──root, all of it──► server
///       ◄── frame ── frame ── frame ── frame ── end
///       ──what is missing──► server
///       ◄── end
/// ```
#[test]
fn a_photo_read_once_is_sent_once() {
    let server = open(0, AuthorSubject::SYSTEM);
    let photo = bytes(1, PHOTO);
    insert_photo(&server, 1, &photo);
    let (alice, line) = replica_of(&server);
    let _view = subscribe(&alice, Query::from("photos").select(["content"]));
    let got = view_as_it_arrives(&server, &alice, &line, 1);
    assert!(got == photo, "the bytes are the photo's");
    assert_eq!(line.sent_twice(), 0, "{:.2} times", line.times_sent());
    // The first answer, what starts beyond it, and what it had no room for.
    assert!(line.asks() <= 3, "{} asks", line.asks());
}

/// A file many answers long: each brings all it can, in one round trip,
/// and the server is never asked for more than it answers at once.
#[test]
fn a_large_file_takes_one_ask_per_answer() {
    let server = open(0, AuthorSubject::SYSTEM);
    let file = bytes(13, 5 * PHOTO);
    insert_photo(&server, 1, &file);
    let (alice, line) = replica_of(&server);
    let _view = subscribe(&alice, Query::from("photos").select(["content"]));
    let got = view_as_it_arrives(&server, &alice, &line, 1);
    assert!(got == file, "the bytes are the file's");
    assert_eq!(line.sent_twice(), 0, "{:.2} times", line.times_sent());
    let answers = file.len().div_ceil(4 << 20);
    assert!(line.asks() <= answers + 1, "{} asks", line.asks());
}

/// However large a file, no more than two answers of it are on their way:
/// what else Alice opens never waits for more of it.
#[test]
fn a_large_file_has_two_answers_under_way_at_most() {
    let server = open(0, AuthorSubject::SYSTEM);
    let file = bytes(19, 8 * PHOTO);
    insert_photo(&server, 1, &file);
    let (alice, line) = replica_of(&server);
    let mut most = 0;
    for _ in 0..ROUNDS {
        if let Ok(got) = read(&alice, "photos", 1, 0..file.len()) {
            assert!(got == file, "the bytes are the file's");
            // Two answers, so that the file does not stop between them.
            assert!(most > 5 << 20 && most <= 9 << 20, "{most} bytes");
            return;
        }
        tick(&alice);
        serve(&server, &line);
        most = most.max(line.frames().iter().sum());
        line.deliver();
        tick(&alice);
    }
    panic!("the file is stuck");
}

/// Many photos at once, more than the server answers at once: Alice asks
/// for some once others arrived, and no node is sent twice.
#[test]
fn photos_read_at_once_are_each_sent_once() {
    let server = open(0, AuthorSubject::SYSTEM);
    let photos: Vec<_> = (1..=6).map(|n| (n, bytes(n.into(), PHOTO))).collect();
    for (n, photo) in &photos {
        insert_photo(&server, *n, photo);
    }
    let (alice, line) = replica_of(&server);
    let mut waiting: Vec<_> = photos.iter().collect();
    for _ in 0..ROUNDS {
        waiting.retain(|(n, photo)| match read(&alice, "photos", *n, 0..PHOTO) {
            Ok(got) => {
                assert!(got == *photo, "photo {n}");
                false
            }
            Err(error) => {
                assert!(error.is_missing_chunks(), "{error:?}");
                true
            }
        });
        if waiting.is_empty() {
            break;
        }
        tick(&alice);
        serve(&server, &line);
        line.deliver();
        tick(&alice);
    }
    assert!(waiting.is_empty(), "{} photos are stuck", waiting.len());
    assert_eq!(line.sent_twice(), 0, "{:.2} times", line.times_sent());
}

/// Two views wait for one photo, and the one that asked first closes while
/// it arrives: the other still gets it, and it is sent once.
#[test]
fn a_reader_that_leaves_takes_nothing_from_the_next() {
    let server = open(0, AuthorSubject::SYSTEM);
    let photo = bytes(2, PHOTO);
    insert_photo(&server, 1, &photo);
    let (alice, line) = replica_of(&server);
    let first = subscribe(&alice, Query::from("photos"));
    tick(&alice);
    tick(&server);
    while line.frames().len() > 2 {
        line.deliver();
        tick(&alice);
    }
    let second = subscribe(&alice, Query::from("photos").select(["content"]));
    tick(&alice);
    drop(first);
    let got = view_as_it_arrives(&server, &alice, &line, 1);
    drop(second);
    assert!(got == photo, "the second view's photo");
    assert_eq!(line.sent_twice(), 0, "{:.2} times", line.times_sent());
}

/// Alice leaves a large file while it arrives, and nobody else wants it: what
/// was asked for still comes, and nothing more is asked for.
#[test]
fn a_large_file_stops_after_its_last_reader_left() {
    let server = open(0, AuthorSubject::SYSTEM);
    let file = bytes(14, 8 * PHOTO);
    insert_photo(&server, 1, &file);
    let (alice, line) = replica_of(&server);
    let view = subscribe(&alice, Query::from("photos").select(["content"]));
    for _ in 0..16 {
        tick(&alice);
        serve(&server, &line);
        line.deliver();
    }
    drop(view);
    let sent = || -> usize { line.nodes.borrow().values().map(|(_, size)| size).sum() };
    let before = sent();
    for _ in 0..ROUNDS {
        tick(&alice);
        serve(&server, &line);
        line.deliver();
    }
    assert!(!alice.awaiting_chunks());
    // At most two answers were still to be sent.
    let after = sent() - before;
    assert!(after <= 9 << 20, "{after} bytes after {before}");
}

/// A photo Alice opens while a large file arrives comes next, not after all
/// of the file.
#[test]
fn a_photo_does_not_wait_for_a_large_file() {
    let server = open(0, AuthorSubject::SYSTEM);
    let file = bytes(15, 8 * PHOTO);
    insert_photo(&server, 1, &file);
    let photo = bytes(16, PHOTO / 10);
    insert_photo(&server, 2, &photo);
    let (alice, line) = replica_of(&server);
    let step = || {
        assert!(read(&alice, "photos", 1, 0..file.len()).is_err());
        tick(&alice);
        serve(&server, &line);
        line.deliver();
        tick(&alice);
    };
    for _ in 0..6 {
        step();
    }
    // Two answers of the file are under way, in at most five messages each.
    let mut messages = 0;
    while read(&alice, "photos", 2, 0..photo.len()).is_err() {
        step();
        messages += 1;
        assert!(messages <= 12, "it waits for more than what was under way");
    }
    assert!(read(&alice, "photos", 1, 0..file.len()).is_err());
}

/// The server answers two asks at once, later than it was asked, and ends
/// that answer once: neither photo waits for an end of its own.
#[test]
fn one_end_for_two_asks_ends_both() {
    let server = open(0, AuthorSubject::SYSTEM);
    let photos = [bytes(17, PHOTO), bytes(18, PHOTO)];
    for (n, photo) in (1..).zip(&photos) {
        insert_photo(&server, n, photo);
    }
    let (alice, line) = replica_of(&server);
    let start = 1_900_000_000_000;
    server.set_clock_for_test(Some(start));
    server.fail_next_pulls_for_test(2);
    for n in [1, 2] {
        assert!(read(&alice, "photos", n, 0..PHOTO).is_err());
        tick(&alice);
    }
    tick(&server);
    // Its store answers again.
    server.set_clock_for_test(Some(start + 5_000));
    tick(&server);
    // Each failure was answered with an empty end.
    let ends = line
        .frames()
        .iter()
        .filter(|n| (1..FRAME).contains(n))
        .count();
    assert_eq!(ends, 1, "{:?}", line.frames());
    for (n, photo) in (1..).zip(&photos) {
        let got = read_as_it_arrives(&server, &alice, &line, "photos", n, 0..PHOTO);
        assert!(got.unwrap() == *photo, "photo {n}");
    }
    assert_eq!(line.sent_twice(), 0, "{:.2} times", line.times_sent());
}

/// A page far into a large file is asked for at once while all of the file
/// is on its way; one that is about to arrive is not asked for.
#[test]
fn a_far_page_does_not_wait_for_the_whole_file() {
    let server = open(0, AuthorSubject::SYSTEM);
    let file = bytes(3, 3 * PHOTO);
    insert_photo(&server, 1, &file);
    let (alice, line) = replica_of(&server);
    let whole = 0..file.len();
    assert!(read(&alice, "photos", 1, whole.clone()).is_err());
    tick(&alice);
    tick(&server);
    // The first frame names the other nodes.
    line.deliver();
    tick(&alice);
    assert_eq!(line.asks(), 1);
    let near = 2_000_000..2_000_100;
    assert!(read(&alice, "photos", 1, near.clone()).is_err());
    tick(&alice);
    assert_eq!(line.asks(), 1, "it is about to arrive");
    let far = 12_000_000..12_000_100;
    assert!(read(&alice, "photos", 1, far.clone()).is_err());
    tick(&alice);
    assert_eq!(line.asks(), 2, "it is beyond this answer");
    for range in [near, far, whole] {
        let got = read_as_it_arrives(&server, &alice, &line, "photos", 1, range.clone());
        assert!(got.unwrap() == file[range.clone()], "{range:?}");
    }
    assert!(line.times_sent() < 1.05, "{:.2} times", line.times_sent());
}

/// Through a relay, each link carries each node once.
///
/// ```
/// core ──line──► relay (a worker) ──line──► tab
/// ```
#[test]
fn a_photo_crosses_every_link_of_a_relay_once() {
    let core = open(0, AuthorSubject::SYSTEM);
    let photo = bytes(4, 3 * PHOTO);
    insert_photo(&core, 1, &photo);
    let (relay, above) = replica_of(&core);
    let tab = open(6, user(1));
    block_on(tab.set_non_durable_client());
    let below = Line::connect(&relay, &tab, user(1));
    let _names = subscribe(&tab, Query::from("photos").select(["name"]));
    let step = |all: bool| {
        for db in [&tab, &relay, &core, &relay] {
            tick(db);
        }
        assert_eq!(relay.next_chunk_pull_tick_ms(), None, "it kept pulls back");
        for line in [&above, &below] {
            if all {
                line.deliver_all();
            } else {
                line.deliver();
            }
        }
    };
    for _ in 0..6 {
        step(true);
    }
    above.count_from_here();
    below.count_from_here();
    let mut got = None;
    for _ in 0..ROUNDS {
        got = read(&tab, "photos", 1, 0..photo.len()).ok();
        if got.is_some() {
            break;
        }
        step(false);
    }
    assert!(got.as_deref() == Some(&photo[..]), "the tab's photo");
    assert_eq!(above.sent_twice(), 0, "above: {:.2}", above.times_sent());
    assert_eq!(below.sent_twice(), 0, "below: {:.2}", below.times_sent());
}

/// The connection drops partway through an answer: on the next one Alice
/// asks for the rest alone, and gets it.
#[test]
fn a_dropped_connection_costs_only_what_had_not_arrived() {
    let server = open(0, AuthorSubject::SYSTEM);
    let photo = bytes(5, PHOTO);
    insert_photo(&server, 1, &photo);
    let (alice, line) = replica_of(&server);
    assert!(read(&alice, "photos", 1, 0..PHOTO).is_err());
    tick(&alice);
    tick(&server);
    while line.frames().len() > 3 {
        line.deliver();
        tick(&alice);
        let _ = read(&alice, "photos", 1, 0..PHOTO);
        tick(&alice);
    }
    let held = block_on(alice.large_value_nodes_for_test()).unwrap().0;
    assert!(held > 0);
    let next = Line::connect(&server, &alice, user(1));
    let got = read_as_it_arrives(&server, &alice, &next, "photos", 1, 0..PHOTO).unwrap();
    assert!(got == photo, "the bytes are the photo's");
    assert_eq!(next.sent_twice(), 0);
    let total = block_on(alice.large_value_nodes_for_test()).unwrap().0;
    let again = next.nodes.borrow().len();
    assert_eq!(again as i64, total as i64 - held as i64, "only the rest");
}

/// The server stops partway through an answer and the connection stays
/// open: nothing is asked for again, since the rest may only be slow. A new
/// connection asks for everything missing, and the read finishes.
#[test]
fn a_new_connection_asks_for_what_an_answer_left_out() {
    for arrives in [0, 2] {
        let server = open(0, AuthorSubject::SYSTEM);
        let photo = bytes(9, PHOTO);
        insert_photo(&server, 1, &photo);
        let (alice, line) = replica_of(&server);
        assert!(read(&alice, "photos", 1, 0..PHOTO).is_err());
        tick(&alice);
        tick(&server);
        for _ in 0..arrives {
            line.deliver();
            tick(&alice);
        }
        line.on_the_way.borrow_mut().clear();
        let asks = line.asks();
        for _ in 0..10 {
            assert!(read(&alice, "photos", 1, 0..PHOTO).is_err());
            tick(&alice);
        }
        assert_eq!(line.asks(), asks, "it may still come");
        assert!(alice.awaiting_chunks());
        let next = Line::connect(&server, &alice, user(1));
        let got = read_as_it_arrives(&server, &alice, &next, "photos", 1, 0..PHOTO).unwrap();
        assert!(got == photo, "the bytes are the photo's");
        assert_eq!(next.sent_twice(), 0, "after {arrives} frames");
    }
}

/// Alice loses access while a file arrives and gets it back, whenever that
/// is: she can read the file on the same connection.
#[test]
fn a_file_is_readable_once_access_is_back() {
    let len = 3 * PHOTO;
    let file = bytes(6, len);
    for (lost, back) in (0..3).flat_map(|a| (1..5).map(move |b| (a, b))) {
        let server = open(0, AuthorSubject::SYSTEM);
        let content = Value::Bytes(file.clone());
        insert(&server, "private", 1, vec![("content", content)]);
        let grant = |n| {
            let reader = Value::String(user(1).principal_parts().1);
            let grant = vec![("photo", Value::Uuid(row(1).0)), ("reader", reader)];
            insert(&server, "grants", n, grant);
        };
        grant(2);
        let alice = open(1, user(1));
        let line = Line::connect(&server, &alice, user(1));
        let _view = subscribe(&alice, Query::from("private"));
        let step = || {
            tick(&alice);
            tick(&server);
            line.deliver();
            tick(&alice);
        };
        while !line.frames().iter().any(|bytes| *bytes >= FRAME) {
            line.deliver_all();
            tick(&alice);
            tick(&server);
        }
        (0..lost).for_each(|_| step());
        block_on(server.delete("grants", row(2), Default::default())).unwrap();
        (0..back).for_each(|_| step());
        grant(3);
        let mut got = read(&alice, "private", 1, 0..len);
        for _ in 0..200 {
            if got.is_ok() {
                break;
            }
            step();
            got = read(&alice, "private", 1, 0..len);
        }
        let got = got.unwrap_or_else(|e| panic!("lost after {lost}, back after {back}: {e:?}"));
        assert!(got == file, "the bytes are the file's");
    }
}

/// Alice loses access while a photo arrives: what she still asks for is
/// answered missing, and her read ends instead of waiting on.
#[test]
fn a_read_ends_when_access_is_lost_partway() {
    let server = open(0, AuthorSubject::SYSTEM);
    let photo = bytes(6, PHOTO);
    insert(
        &server,
        "private",
        1,
        vec![("content", Value::Bytes(photo))],
    );
    let reader = Value::String(user(1).principal_parts().1);
    let grant = vec![("photo", Value::Uuid(row(1).0)), ("reader", reader)];
    insert(&server, "grants", 2, grant);
    let alice = open(1, user(1));
    let line = Line::connect(&server, &alice, user(1));
    let _view = subscribe(&alice, Query::from("private"));
    for _ in 0..ROUNDS {
        tick(&alice);
        tick(&server);
        if line.frames().iter().any(|bytes| *bytes >= FRAME) {
            break;
        }
        line.deliver_all();
    }
    // The first answer is on its way when the grant goes.
    assert!(line.frames().len() > 3, "{:?}", line.frames());
    block_on(server.delete("grants", row(2), Default::default())).unwrap();
    tick(&server);
    for _ in 0..40 {
        line.deliver();
        tick(&alice);
        tick(&server);
    }
    assert!(!alice.awaiting_chunks(), "nothing is waited for any more");
    let error = read(&alice, "private", 1, 0..PHOTO).unwrap_err();
    assert!(
        !error.is_missing_chunks(),
        "a read does not wait: {error:?}"
    );
}

/// The server's store fails while it answers. The pull is answered later,
/// after an empty end: the photo still arrives, once.
#[test]
fn a_failing_store_delays_a_photo_and_repeats_nothing() {
    let server = open(0, AuthorSubject::SYSTEM);
    let photo = bytes(7, PHOTO);
    insert_photo(&server, 1, &photo);
    let (alice, line) = replica_of(&server);
    let now = Cell::new(1_900_000_000_000_i64);
    let step = || {
        now.set(now.get() + 1_000);
        server.set_clock_for_test(Some(now.get()));
        tick(&alice);
        tick(&server);
        line.deliver();
        tick(&alice);
    };
    let mut got = None;
    server.fail_next_pulls_for_test(1);
    for round in 0..ROUNDS {
        got = read(&alice, "photos", 1, 0..PHOTO).ok();
        if got.is_some() {
            break;
        }
        // The second ask fails too.
        if round == 4 {
            server.fail_next_pulls_for_test(1);
        }
        step();
    }
    assert!(got.as_deref() == Some(&photo[..]), "the photo arrives");
    assert_eq!(line.sent_twice(), 0, "{:.2} times", line.times_sent());
}

/// A piece does not exist at the server any more: the read ends with an
/// error that says so.
#[test]
fn a_piece_that_does_not_exist_ends_the_read() {
    let server = open(0, AuthorSubject::SYSTEM);
    let photo = bytes(8, PHOTO);
    insert_photo(&server, 1, &photo);
    let (alice, line) = replica_of(&server);
    let mut ended = None;
    for _ in 0..ROUNDS {
        let answer = read(&alice, "photos", 1, 0..PHOTO);
        if line.asks() > 0 && !alice.awaiting_chunks() {
            ended = Some(answer);
            break;
        }
        tick(&alice);
        // The rest of the photo, asked for after the first answer, is gone:
        // answered as `answer_pulls` answers nodes it lost.
        if line.asks() == 2 {
            line.up.borrow_mut().clear();
            let gone = line.asks.borrow()[1].nodes.clone();
            let missing = gone.into_iter();
            let missing = missing
                .map(|hash| jazz::db::WireChunkRef { hash })
                .collect();
            let nodes = Vec::new();
            let answer = SyncMessage::Chunks { nodes, missing };
            line.on_the_way.borrow_mut().push_back(answer);
        }
        tick(&server);
        line.deliver();
        tick(&alice);
    }
    let error = ended.expect("the read is stuck").unwrap_err();
    assert!(error.to_string().contains("cannot supply"), "{error}");
}

/// A small message that belongs to no answer under way looks like an end.
/// Wherever it comes, it costs at most one ask, and the read is right.
#[test]
fn a_stray_end_costs_one_ask_at_most() {
    let asks = {
        let server = open(0, AuthorSubject::SYSTEM);
        insert_photo(&server, 1, &bytes(10, PHOTO));
        let (alice, line) = replica_of(&server);
        read_as_it_arrives(&server, &alice, &line, "photos", 1, 0..PHOTO).unwrap();
        line.asks()
    };
    for after in 0..=3 {
        let server = open(0, AuthorSubject::SYSTEM);
        let photo = bytes(10, PHOTO);
        insert_photo(&server, 1, &photo);
        let (alice, line) = replica_of(&server);
        assert!(read(&alice, "photos", 1, 0..PHOTO).is_err());
        tick(&alice);
        tick(&server);
        assert_eq!(line.frames().len(), 4, "three full frames and an end");
        for _ in 0..after {
            line.deliver();
            tick(&alice);
            let _ = read(&alice, "photos", 1, 0..PHOTO);
            tick(&alice);
        }
        line.on_the_way
            .borrow_mut()
            .push_front(SyncMessage::Chunks {
                nodes: Vec::new(),
                missing: Vec::new(),
            });
        let got = read_as_it_arrives(&server, &alice, &line, "photos", 1, 0..PHOTO).unwrap();
        assert!(got == photo, "the bytes are the photo's");
        assert!(line.asks() <= asks + 1, "after {after}: {}", line.asks());
    }
}

/// Every answer ends with a message under 1 MiB, also one whose nodes fill
/// its messages exactly: an empty one follows. Clients of any version rely
/// on it.
#[test]
fn an_answer_that_fills_its_messages_still_ends() {
    let server = open(0, AuthorSubject::SYSTEM);
    let photo = bytes(11, PHOTO);
    insert_photo(&server, 1, &photo);
    // What the server answers a new reader who asks for all of photo `n`,
    // or, given one, by `named` instead.
    let answer = |n: u8, len: usize, named: Option<Vec<[u8; 32]>>| {
        let (alice, line) = replica_of(&server);
        assert!(read(&alice, "photos", n, 0..len).is_err());
        tick(&alice);
        if let Some(nodes) = named {
            let span = None;
            let whole = line.asks.borrow()[0].clone();
            let pulls = vec![WirePull {
                nodes,
                span,
                ..whole
            }];
            let ask = SyncMessage::ChunkRequests { pulls };
            line.up.replace(VecDeque::from([ask]));
        }
        tick(&server);
        let sent: Vec<_> = line.on_the_way.borrow_mut().drain(..).collect();
        sent
    };
    let ends = |frames: &[SyncMessage]| {
        let sizes: Vec<_> = frames.iter().filter_map(chunk_bytes).collect();
        let (end, full) = sizes.split_last().expect("an answer");
        assert!(*end < FRAME, "it ends: {sizes:?}");
        assert!(full.iter().all(|bytes| *bytes >= FRAME), "{sizes:?}");
        sizes
    };
    // Named one by one, without a range, the nodes come in the order named:
    // as many as fill one, two and three messages.
    let nodes: Vec<Vec<[u8; 32]>> = answer(1, PHOTO, None)
        .iter()
        .filter_map(|message| match message {
            SyncMessage::Chunks { nodes, .. } => Some(nodes.iter().map(|n| n.hash).collect()),
            _ => None,
        })
        .collect();
    for full in 1..=3 {
        let sizes = ends(&answer(1, PHOTO, Some(nodes[..full].concat())));
        assert_eq!(sizes.len(), full + 1, "{sizes:?}");
        assert_eq!(sizes.last(), Some(&0), "an empty end: {sizes:?}");
    }
    // To the byte: a second value fills up what the first leaves of 1 MiB
    // and of 2 MiB.
    for (n, target) in [(20, FRAME), (40, 2 * FRAME)] {
        let mut len = target - FRAME / 4;
        let exact = (0..8).any(|attempt| {
            let n = n + attempt;
            insert_photo(&server, n, &bytes(12, len));
            let sizes = ends(&answer(n, len, None));
            let sent: usize = sizes.iter().sum();
            len = len + target - sent;
            sent == target
        });
        assert!(exact, "no value of exactly {target} bytes of nodes");
    }
}

/// Random numbers that a seed repeats.
struct Dice(u64);

impl Dice {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 16) % n as u64) as usize
    }
}

/// Many files, with readers that come and go, links that drop with what is
/// on its way, and a store that fails now and then, with and without a
/// relay between. Every read that stays ends with the right bytes. What
/// arrives over each link stays under 1.3 times the size of its nodes.
///
/// `LARGE_VALUE_SEEDS=0..1000` tries more than the default.
#[test]
fn random_readers_and_drops_end_right_and_repeat_little() {
    let seeds = std::env::var("LARGE_VALUE_SEEDS").unwrap_or("0..12".into());
    let (first, end) = seeds.split_once("..").unwrap();
    let seeds: Range<u64> = first.parse().unwrap()..end.parse().unwrap();
    let core = open(0, AuthorSubject::SYSTEM);
    let sizes = [40, 90_000, 700_000, FRAME, PHOTO / 2, PHOTO, 2 * PHOTO];
    let files: Vec<_> = (30..).zip(sizes).map(|(n, size)| bytes(n, size)).collect();
    for (n, file) in (1..).zip(&files) {
        insert_photo(&core, n, file);
    }
    let mut now = 1_900_000_000_000;
    for seed in seeds {
        let mut dice = Dice((seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let fails = seed % 3 == 2;
        let (alice, line, _alices_names) = replica_and_its_view(&core);
        let (mut dbs, mut lines) = (vec![&core, &alice], vec![line]);
        let tab = open(6, user(1));
        let _names;
        if seed % 2 == 1 {
            block_on(tab.set_non_durable_client());
            lines.push(Line::connect(&alice, &tab, user(1)));
            _names = subscribe(&tab, Query::from("photos").select(["name"]));
            for _ in 0..6 {
                [&tab, &alice, &core, &alice].into_iter().for_each(tick);
                lines.iter().for_each(Line::deliver_all);
            }
            lines.iter().for_each(Line::count_from_here);
            dbs.push(&tab);
        }
        let reader = *dbs.last().unwrap();
        // By link: how often each node arrived, and its size.
        let mut arrived = vec![Nodes::new(); lines.len()];
        let mut reads: Vec<(u8, Range<usize>)> = Vec::new();
        let mut views = Vec::new();
        let mut round = 0;
        while round < 120 || !reads.is_empty() {
            assert!(round < 120 + ROUNDS, "seed {seed}: stuck: {reads:?}");
            if round < 120 {
                let n = dice.below(files.len());
                let len = files[n].len();
                match dice.below(40) {
                    0..=5 => {
                        let from = dice.below(len);
                        let part = from..from + 1 + dice.below(len - from);
                        let whole = dice.below(2) == 0;
                        reads.push((n as u8 + 1, if whole { 0..len } else { part }));
                    }
                    6..=7 if !reads.is_empty() => {
                        reads.swap_remove(dice.below(reads.len()));
                    }
                    8 => {
                        let one = eq(col("id"), lit(Value::Uuid(row(n as u8 + 1).0)));
                        let view = Query::from("photos").filter(one).select(["content"]);
                        views.push(subscribe(reader, view));
                    }
                    9 if !views.is_empty() => {
                        drop(views.swap_remove(dice.below(views.len())));
                    }
                    10 => {
                        let link = dice.below(lines.len());
                        lines[link] = Line::connect(dbs[link], dbs[link + 1], user(1));
                    }
                    11 if fails => core.fail_next_pulls_for_test(1 + dice.below(2)),
                    _ => {}
                }
            }
            reads.retain(
                |(n, range)| match read(reader, "photos", *n, range.clone()) {
                    Ok(got) => {
                        let right = &files[*n as usize - 1][range.clone()];
                        assert!(got == right, "seed {seed}: file {n} {range:?}");
                        false
                    }
                    Err(error) => {
                        assert!(error.is_missing_chunks(), "seed {seed}: {error:?}");
                        true
                    }
                },
            );
            dbs[1..].iter().rev().for_each(|db| tick(db));
            if fails {
                // Its store answers again a little later.
                now += 1_000;
                core.set_clock_for_test(Some(now));
                tick(&core);
            } else {
                serve(&core, &lines[0]);
            }
            for (line, arrived) in lines.iter().zip(&mut arrived) {
                for _ in 0..dice.below(4) {
                    if let Some(SyncMessage::Chunks { nodes, .. }) =
                        line.on_the_way.borrow().front()
                    {
                        for node in nodes {
                            let size = node.bytes.len();
                            arrived.entry(node.hash).or_insert((0, size)).0 += 1;
                        }
                    }
                    line.deliver();
                }
            }
            dbs[1..].iter().for_each(|db| tick(db));
            round += 1;
        }
        // Failures left over, and what it still owes readers that left, are
        // not the next seed's.
        core.fail_next_pulls_for_test(0);
        while core.next_chunk_pull_tick_ms().is_some() {
            now += 1_000;
            core.set_clock_for_test(Some(now));
            tick(&core);
        }
        for (link, arrived) in arrived.iter().enumerate() {
            let sent: usize = arrived.values().map(|(times, size)| times * size).sum();
            let once: usize = arrived.values().map(|(_, size)| size).sum();
            let times = sent as f64 / once.max(1) as f64;
            println!("seed {seed} link {link}: {once} bytes {times:.3} times, {round} rounds");
            assert!(times < 1.3, "seed {seed} link {link}: {times:.2} times");
        }
    }
}
