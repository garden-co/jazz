//! Repeated reads of a table with branches, where one row id has a version
//! on several of them: each reads as on a replica that starts then.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, ExactWriteTarget, InsertOptions, ReadOpts, ReadTier,
    SerializedReadResult, SyncMessage, Transport, TransportError, UpdateOptions, Upstream,
    WriteTarget, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase};
use jazz::query::{ArraySubquery, OrderDirection, Query, col, lit, lt, provider_claim_key};
use jazz::records::Value;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};

use crate::common::{
    allow_all_policies, compile_schema, exists, outer_eq, read_and_allow_all_writes,
};

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x55; 16])
}

fn id(byte: u8) -> RowUuid {
    RowUuid::from_bytes([byte; 16])
}

/// `pages(branch_id, title, rank)`, readable on the branches `access` lists.
fn open(node: u8, author: AuthorSubject) -> Db {
    let listed = exists("access", vec![outer_eq("branch", "branch_id")]);
    let schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("branches")
                .column("name", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("access")
                .fk_column("branch", "branches")
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("pages")
                .fk_column("branch_id", "branches")
                .column("title", ColumnType::Text)
                .column("rank", ColumnType::BigInt)
                .branch_by("branch_id")
                .policies(read_and_allow_all_writes(listed)),
        )
        .table(
            TableSchemaBuilder::new("tags")
                .fk_column("page", "pages")
                .policies(allow_all_policies()),
        )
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

fn branch(b: u8) -> BranchSelector {
    BranchSelector::new([("branch_id", Value::Uuid(id(b).0))])
}

type Sent = Rc<RefCell<Vec<String>>>;

struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    sent: Sent,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.sent.borrow_mut().push(format!("{message:?}"));
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        jazz::wire::current_wire_features()
    }
}

/// Alice's replica, linked to the authority.
struct Client {
    server: Rc<Db>,
    db: Db,
    link: Upstream,
    sent: Sent,
}

impl Client {
    fn new(server: &Rc<Db>) -> Self {
        let db = open(1, alice());
        let sent = Sent::default();
        let link = link(server, &db, &sent);
        Self {
            server: Rc::clone(server),
            db,
            link,
            sent,
        }
    }

    fn pump(&self) {
        for _ in 0..6 {
            block_on(self.db.tick()).unwrap();
            block_on(self.server.tick()).unwrap();
        }
        block_on(self.db.tick()).unwrap();
    }

    /// The titles a one-shot remote read returns, sorted.
    fn read(&self, query: &Query, view: &ReadOpts) -> Vec<String> {
        let query = postcard::to_allocvec(query).unwrap();
        let opts = ReadOpts {
            tier: ReadTier::Remote,
            ..view.clone()
        };
        let mut read = std::pin::pin!(self.db.all_serialized_query(&query, opts, None, None, None));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..64 {
            if let std::task::Poll::Ready(rows) = read.as_mut().poll(&mut context) {
                return titles(&match rows.unwrap() {
                    SerializedReadResult::Rows(rows) => rows,
                    SerializedReadResult::Relation(mut read) => {
                        read.rows.truncate(read.root_count);
                        read.rows
                    }
                });
            }
            self.pump();
        }
        panic!("the read did not complete");
    }

    /// What a live query shows that was open, then offline while `change`
    /// ran.
    fn live_across(&mut self, query: &Query, change: impl FnOnce()) -> Vec<String> {
        let prepared = self.db.prepare_query(query).unwrap();
        let opts = ReadOpts::for_read_tier;
        let _live = block_on(self.db.subscribe(&prepared, opts(ReadTier::Remote))).unwrap();
        self.pump();
        self.db.detach_connection(&self.link);
        change();
        self.link = link(&self.server, &self.db, &self.sent);
        self.pump();
        titles(&block_on(self.db.all(&prepared, opts(ReadTier::LocalOnly))).unwrap())
    }

    /// Whether the server sent `title`, as text or as its bytes.
    fn was_sent(&self, title: &str) -> bool {
        let bytes = format!("{:?}", title.as_bytes());
        let bytes = bytes.trim_matches(['[', ']']);
        let sent = self.sent.borrow();
        sent.iter().any(|m| m.contains(title) || m.contains(bytes))
    }

    /// The titles each of two reads in one transaction returns.
    fn read_in_transaction(&self, query: &Query) -> Vec<String> {
        let open = OpenTransactionId::new();
        block_on(self.db.begin_serializable(open)).unwrap();
        let prepared = self.db.prepare_query(query).unwrap();
        let mut both = Vec::new();
        for _ in 0..2 {
            let tx = self.db.tx_ref(open);
            let mut read = std::pin::pin!(tx.all_prepared(&prepared));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            let rows = loop {
                if let std::task::Poll::Ready(rows) = read.as_mut().poll(&mut context) {
                    break rows.unwrap();
                }
                self.pump();
            };
            both.extend(titles(&rows));
        }
        both
    }
}

fn link(server: &Db, db: &Db, sent: &Sent) -> Upstream {
    let (up, down) = (Rc::default(), Rc::default());
    let link = block_on(db.connect_upstream(Box::new(Pipe {
        out: Rc::clone(&up),
        inbound: Rc::clone(&down),
        sent: Rc::default(),
    })));
    let served = Box::new(Pipe {
        out: down,
        inbound: up,
        sent: Rc::clone(sent),
    });
    let claims = BTreeMap::from([(provider_claim_key("team"), Value::I64(1))]);
    block_on(server.accept_subscriber_with_claims(served, alice(), Some(claims))).unwrap();
    link
}

/// Every title in `rows`, nested ones too, sorted.
fn titles(rows: &[jazz::db::CurrentRow]) -> Vec<String> {
    let mut titles = Vec::new();
    for row in rows {
        if let Some(Value::String(title)) = row.cell("title") {
            titles.push(title);
        } else if let Some(nested) = row.cell("pages") {
            // Nested rows are records: their bytes hold the titles.
            let bytes: Vec<u8> = format!("{nested:?}")
                .split(|c: char| !c.is_ascii_digit())
                .filter_map(|n| n.parse().ok())
                .collect();
            let text = String::from_utf8_lossy(&bytes).into_owned();
            for part in text.split_inclusive(';') {
                if let Some(at) = part.rfind('p')
                    && part.ends_with(';')
                {
                    titles.push(part[at..].to_owned());
                }
            }
        }
    }
    titles.sort();
    titles
}

/// The authority, the title of each page by row and branch, and the
/// branches Alice reads.
struct World {
    server: Rc<Db>,
    pages: BTreeMap<(u8, u8), String>,
    access: BTreeSet<u8>,
    version: u32,
}

impl World {
    fn new(access: &[u8]) -> Self {
        let server = open(0, AuthorSubject::SYSTEM);
        block_on(server.set_authority()).unwrap();
        let mut world = Self {
            server: Rc::new(server),
            pages: BTreeMap::new(),
            access: BTreeSet::new(),
            version: 0,
        };
        for b in 1..=3 {
            let name = BTreeMap::from([("name".to_owned(), Value::String(b.to_string()))]);
            let opts = InsertOptions {
                row_id: Some(id(b)),
                ..Default::default()
            };
            block_on(world.server.insert("branches", name, opts)).unwrap();
        }
        for row in 1..=4 {
            let page = BTreeMap::from([("page".to_owned(), Value::Uuid(id(row).0))]);
            let opts = InsertOptions {
                row_id: Some(id(row)),
                ..Default::default()
            };
            block_on(world.server.insert("tags", page, opts)).unwrap();
        }
        for b in access {
            world.give(*b);
        }
        world
    }

    fn cells(&mut self, row: u8, b: u8, rank: i64) -> BTreeMap<String, Value> {
        self.version += 1;
        let title = format!("p{row}b{b}v{};", self.version);
        self.pages.insert((row, b), title.clone());
        BTreeMap::from([
            ("title".to_owned(), Value::String(title)),
            ("rank".to_owned(), Value::I64(rank)),
        ])
    }

    /// Writes page `row` on each of `branches` in one commit.
    fn write(&mut self, row: u8, branches: &[u8], rank: i64) {
        let open = OpenTransactionId::new();
        block_on(self.server.begin_mergeable(open)).unwrap();
        for &b in branches {
            let new = !self.pages.contains_key(&(row, b));
            let cells = self.cells(row, b, rank);
            let tx = self.server.tx_ref(open);
            if new {
                let opts = InsertOptions {
                    row_id: Some(id(row)),
                    target: ExactWriteTarget::Branch(branch(b)),
                    ..Default::default()
                };
                block_on(tx.insert("pages", cells, opts)).unwrap();
            } else {
                let target = WriteTarget::BranchView {
                    head: branch(b),
                    base: None,
                };
                let opts = UpdateOptions {
                    target,
                    ..Default::default()
                };
                block_on(tx.update("pages", id(row), cells, opts)).unwrap();
            }
        }
        block_on(self.server.commit_mergeable_handle(open)).unwrap();
    }

    /// The titles on the branches Alice reads, sorted.
    fn readable(&self) -> Vec<String> {
        let readable = self
            .pages
            .iter()
            .filter(|((_, b), _)| self.access.contains(b));
        let mut titles: Vec<String> = readable.map(|(_, title)| title.clone()).collect();
        titles.sort();
        titles
    }

    /// Lets Alice read branch `b`.
    fn give(&mut self, b: u8) {
        self.access.insert(b);
        let cells = BTreeMap::from([("branch".to_owned(), Value::Uuid(id(b).0))]);
        let opts = InsertOptions {
            row_id: Some(id(b)),
            ..Default::default()
        };
        block_on(self.server.insert("access", cells, opts)).unwrap();
    }
}

/// The pages without a branch named, whole and by a filter, a window, a
/// join and an include, on one branch, and as a draft over another.
fn views() -> Vec<(&'static str, Query, ReadOpts)> {
    let all = || Query::from("pages");
    let sorted = || all().order_by("rank", OrderDirection::Asc);
    let plain = ReadOpts::default;
    let main = Some(BranchViewBase::Current(branch(1)));
    let nested = ArraySubquery::new("pages", "pages", "id", "page");
    let low = lt(col("rank"), lit(Value::I64(2)));
    vec![
        ("all", all(), plain()),
        ("filter", all().filter(low), plain()),
        ("limit", sorted().limit(3), plain()),
        ("offset", sorted().limit(2).offset(1), plain()),
        ("joined", all().join_via("tags", "page", []), plain()),
        (
            "included",
            Query::from("tags").array_subquery(nested),
            plain(),
        ),
        ("named", all(), plain().branch_view(branch(2), None)),
        ("draft", all(), plain().branch_view(branch(2), main)),
    ]
}

/// A page is on two branches, written by one commit or two. Editing it on
/// one of them reaches a repeated read, and the other page, which did not
/// change, is not sent again.
#[test]
fn an_edit_on_one_branch_reaches_a_repeated_read() {
    let (_, query, view) = &views()[0];
    for together in [true, false] {
        for edited in [1, 2] {
            let mut world = World::new(&[1, 2]);
            if together {
                world.write(1, &[1, 2], 0);
            } else {
                world.write(1, &[1], 0);
                world.write(1, &[2], 0);
            }
            world.write(2, &[1], 0);
            let client = Client::new(&world.server);
            assert_eq!(client.read(query, view), world.readable());

            world.write(1, &[edited], 0);
            client.sent.borrow_mut().clear();
            assert_eq!(
                client.read(query, view),
                world.readable(),
                "edited on {edited}, written together: {together}"
            );
            let other = world.pages[&(2, 1)].clone();
            assert!(!client.was_sent(&other), "the unchanged page is sent again");
        }
    }
}

/// Alice reads a page on one branch, then may read it on a second one too,
/// where it did not change since: a repeated read returns it, and a live
/// query that was offline shows it.
#[test]
fn a_page_newly_readable_on_a_second_branch_reaches_a_resumed_read() {
    let (_, query, view) = &views()[0];
    for (live, together, first, second) in [
        (false, true, 1, 2),
        (false, true, 2, 1),
        (false, false, 1, 2),
        (false, false, 2, 1),
        (true, true, 1, 2),
        (true, true, 2, 1),
        (true, false, 1, 2),
        (true, false, 2, 1),
    ] {
        let mut world = World::new(&[first]);
        if together {
            world.write(1, &[1, 2], 0);
        } else {
            world.write(1, &[1], 0);
            world.write(1, &[2], 0);
        }
        let mut client = Client::new(&world.server);
        assert_eq!(client.read(query, view), world.readable());
        assert_eq!(world.readable().len(), 1);

        let resumed = if live {
            client.live_across(query, || world.give(second))
        } else {
            world.give(second);
            client.read(query, view)
        };
        assert_eq!(
            resumed,
            world.readable(),
            "then {second}, live: {live}, written together: {together}"
        );
        assert_eq!(world.readable().len(), 2);
    }
}

/// One commit wrote every page on two branches, and one copy is edited: a
/// live query that was offline, and a repeated read, are sent that page and
/// none of the others.
#[test]
fn an_edit_sends_none_of_the_pages_written_with_it_again() {
    let selected = Query::from("pages").select(["title"]);
    for hers in [&[1, 2][..], &[1]] {
        for query in [&Query::from("pages"), &selected] {
            for live in [true, false] {
                let mut world = World::new(hers);
                world.write(1, &[1, 2], 0);
                world.write(2, &[1, 2], 0);
                let mut client = Client::new(&world.server);
                let view = ReadOpts::default();
                if !live {
                    client.read(query, &view);
                }
                let sent = Rc::clone(&client.sent);
                let mut edit = || {
                    world.write(1, &[1], 0);
                    sent.borrow_mut().clear();
                };
                let shown = if live {
                    client.live_across(query, edit)
                } else {
                    edit();
                    client.read(query, &view)
                };
                let case = format!("{hers:?}, live: {live}");
                assert_eq!(shown, world.readable(), "{case}");
                assert!(client.was_sent(&world.pages[&(1, 1)]), "{case}");
                for b in [1, 2] {
                    let other = &world.pages[&(2, b)];
                    assert!(!client.was_sent(other), "{case}: {other} is sent again");
                }
            }
        }
    }
}

/// One commit wrote a page on two branches. Its copy on Alice's is edited
/// while she is given the other: both reach her, live or read again.
#[test]
fn a_page_edited_on_one_branch_and_newly_readable_on_another_reaches_a_resumed_read() {
    let (_, query, view) = &views()[0];
    for (first, second) in [(1, 2), (2, 1)] {
        for live in [true, false] {
            let mut world = World::new(&[first]);
            world.write(1, &[1, 2], 0);
            let mut client = Client::new(&world.server);
            assert_eq!(client.read(query, view), world.readable());
            let mut change = || {
                world.write(1, &[first], 0);
                world.give(second);
            };
            let resumed = if live {
                client.live_across(query, change)
            } else {
                change();
                client.read(query, view)
            };
            assert_eq!(resumed, world.readable(), "then {second}, live: {live}");
        }
    }
}

/// Random histories in which nothing leaves a result: pages are written on
/// one branch or two at once, and Alice is given branches. Each repeated
/// read, alone or in a transaction, returns what a fresh replica's does,
/// and sends nothing of a branch she may not read.
#[test]
fn repeated_reads_across_branches_read_as_fresh_ones() {
    for seed in 1..=48u64 {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut below = |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) % n
        };
        let mut world = World::new(&[1]);
        for row in 1..=3 {
            let first: &[u8] = if below(2) == 1 { &[1, 2] } else { &[1] };
            world.write(row, first, (row % 3).into());
        }
        let views = views();
        let (name, query, view) = &views[(seed % 8) as usize];
        // A transaction reads neither a branch view nor an include here.
        let transaction = seed % 16 < 5;
        let read = |client: &Client| {
            if transaction {
                client.read_in_transaction(query)
            } else {
                client.read(query, view)
            }
        };
        let client = Client::new(&world.server);
        client.pump();
        read(&client);
        for step in 0..6 {
            for _ in 0..=below(2) {
                let row = 1 + below(4) as u8;
                let b = 1 + below(3) as u8;
                match below(8) {
                    0..=3 => world.write(row, &[b], (row % 3).into()),
                    4 | 5 => world.write(row, &[b, b % 3 + 1], (row % 3).into()),
                    _ if world.access.contains(&b) => {}
                    _ => world.give(b),
                }
            }
            client.sent.borrow_mut().clear();
            client.pump();
            let repeated = read(&client);
            let fresh = Client::new(&world.server);
            fresh.pump();
            assert_eq!(
                repeated,
                read(&fresh),
                "seed {seed} step {step}: {name}, in a transaction: {transaction}"
            );
            for ((row, b), title) in &world.pages {
                assert!(
                    world.access.contains(b) || !client.was_sent(title),
                    "seed {seed} step {step}: {name} is sent page {row} on branch {b}"
                );
            }
        }
    }
}
