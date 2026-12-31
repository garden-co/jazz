//! Reconnect resume: a client that held a subscription settled through
//! seq W resubscribes "Q since W". The server ships only result rows
//! changed after W, and, when a table deciding membership was written
//! after W, rows that entered the result without changing (by comparing
//! it with the result as of W) and rows that left it. The opening lists
//! the result's row ids, so the client drops cached rows that left.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, ReadOpts, ReadTier, SyncMessage, Transport, TransportError, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{OrderDirection, Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use common::{
    allow_all_policies, compile_schema, exists, outer_eq, read_and_allow_all_writes, session_eq,
};

const ME: [&str; 2] = ["identity", "subject"];

thread_local! {
    /// The history rule `messages` declares in this thread's tests.
    static MESSAGES_HISTORY: RefCell<jazz::tools::HistoryPolicy> =
        const { RefCell::new(jazz::tools::HistoryPolicy::Omitted) };
}

fn schema() -> JazzSchema {
    let history = MESSAGES_HISTORY.with(|history| history.borrow().clone());
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("rooms")
                    .column("name", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("memberships")
                    .fk_column("room", "rooms")
                    .column("member", ColumnType::Text)
                    .policies(read_and_allow_all_writes(session_eq("member", &ME))),
            )
            .table(
                TableSchemaBuilder::new("messages")
                    .fk_column("room", "rooms")
                    .column("body", ColumnType::Text)
                    .policies(
                        read_and_allow_all_writes(exists(
                            "memberships",
                            vec![outer_eq("room", "room"), session_eq("member", &ME)],
                        ))
                        .with_history(history),
                    ),
            )
            .table(
                TableSchemaBuilder::new("notes")
                    .fk_column("room", "rooms")
                    .column("body", ColumnType::Text)
                    .array_fk_column("stickers", "stickers")
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("reactions")
                    .fk_column("note", "notes")
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("stickers")
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("likes")
                    .fk_column("sticker", "stickers")
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x55; 16])
}

fn open(node: u8, author: AuthorSubject) -> Db {
    let schema = schema();
    let config = DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    );
    if node == 0 {
        block_on(Db::open_history_complete(config))
    } else {
        block_on(Db::open(config))
    }
    .unwrap()
}

/// A duplex that counts the row images the server ships, and records
/// whether each read the client sends resumes (carries a `since`).
struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    shipped: Option<Rc<RefCell<usize>>>,
    resumes: Option<Rc<RefCell<Vec<bool>>>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if let (Some(count), SyncMessage::Rows { images, .. }) = (&self.shipped, &message) {
            *count.borrow_mut() += images.len();
        }
        if let (Some(resumes), SyncMessage::Read { since, .. }) = (&self.resumes, &message) {
            resumes.borrow_mut().push(since.is_some());
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

/// Client side, server side, and the count of messages shipped.
type PipeEnds = (Box<dyn Transport>, Box<dyn Transport>, Rc<RefCell<usize>>);

fn pipe() -> PipeEnds {
    let (client, server, shipped, _) = watched_pipe();
    (client, server, shipped)
}

/// Whether each read a client sent resumed, in order.
type Resumes = Rc<RefCell<Vec<bool>>>;

/// [`PipeEnds`], and the resumes its client sent.
type WatchedPipe = (
    Box<dyn Transport>,
    Box<dyn Transport>,
    Rc<RefCell<usize>>,
    Resumes,
);

/// A pipe that also records, for each read the client sends, whether it
/// resumes.
fn watched_pipe() -> WatchedPipe {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let shipped = Rc::new(RefCell::new(0));
    let resumes = Rc::new(RefCell::new(Vec::new()));
    (
        Box::new(Pipe {
            out: up.clone(),
            inbound: down.clone(),
            shipped: None,
            resumes: Some(resumes.clone()),
        }),
        Box::new(Pipe {
            out: down,
            inbound: up,
            shipped: Some(shipped.clone()),
            resumes: None,
        }),
        shipped,
        resumes,
    )
}

fn id(kind: u8, n: u32) -> RowUuid {
    let mut bytes = [0u8; 16];
    bytes[0] = kind;
    bytes[12..].copy_from_slice(&n.to_be_bytes());
    RowUuid::from_bytes(bytes)
}

fn cells(pairs: &[(&str, Value)]) -> BTreeMap<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect()
}

fn subject() -> String {
    alice().principal_parts().1
}

fn pump(server: &Db, client: &Db) {
    for _ in 0..5 {
        block_on(client.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    block_on(client.tick()).unwrap();
}

fn ids(db: &Db, identity: Option<AuthorSubject>) -> Vec<RowUuid> {
    let prepared = db.prepare_query(&Query::from("messages")).unwrap();
    let rows = match identity {
        Some(identity) => {
            block_on(db.all_for_identity(&prepared, ReadOpts::default(), identity)).unwrap()
        }
        None => block_on(db.all(
            &prepared,
            ReadOpts {
                tier: ReadTier::LocalOnly,
                ..ReadOpts::default()
            },
        ))
        .unwrap(),
    };
    let mut ids: Vec<RowUuid> = rows.iter().map(|row| row.row_uuid()).collect();
    ids.sort();
    ids
}

/// Alice keeps the same upstream while the server loses its watches. Two rooms
/// leave her filtered read during sleep. Only the room her other read holds stays.
#[test]
fn restored_reads_replace_holds_on_the_same_link() {
    let server = open(0, AuthorSubject::SYSTEM);
    let client = open(1, alice());
    for n in 0..2 {
        jazz::db::block_on(server.insert(
            "rooms",
            cells(&[("name", Value::String("open".into()))]),
            jazz::db::InsertOptions {
                row_id: Some(id(1, n)),
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let side = |out, inbound| {
        Box::new(Pipe {
            out,
            inbound,
            shipped: None,
            resumes: None,
        })
    };
    let _link = block_on(client.connect_upstream(side(up.clone(), down.clone())));
    let accept = || {
        server
            .accept_subscriber(side(down.clone(), up.clone()), alice())
            .unwrap()
    };
    let original = accept();
    let saved = Rc::new(RefCell::new(Vec::new()));
    let regs = saved.clone();
    server.observe_subscriber_registrations(
        original,
        Rc::new(move |message| regs.borrow_mut().push(message.clone())),
        false,
    );
    let rooms = client.prepare_query(&Query::from("rooms")).unwrap();
    let local = || {
        block_on(client.all(
            &rooms,
            ReadOpts {
                tier: ReadTier::LocalOnly,
                ..Default::default()
            },
        ))
        .unwrap()
        .iter()
        .map(|r| r.row_uuid())
        .collect::<Vec<_>>()
    };
    let subscribe = |column, value| {
        let q = client
            .prepare_query(&Query::from("rooms").filter(eq(col(column), lit(value))))
            .unwrap();
        block_on(client.subscribe(&q, Default::default())).unwrap()
    };
    let _by_name = subscribe("name", Value::String("open".into()));
    let _by_id = subscribe("id", Value::Uuid(id(1, 0).0));
    pump(&server, &client);
    assert_eq!(local().len(), 2);
    server.disconnect_subscriber(original);
    for n in 0..2 {
        block_on(server.update(
            "rooms",
            id(1, n),
            cells(&[("name", Value::String("closed".into()))]),
            Default::default(),
        ))
        .unwrap();
    }
    let restored = accept();
    server.observe_subscriber_registrations(restored, Rc::new(|_| {}), true);
    server.finish_subscriber_restore(restored);
    up.borrow_mut().extend(saved.take());
    pump(&server, &client);
    assert_eq!(local(), [id(1, 0)]);
}

/// Alice's saved read stays silent on an unrelated write. Removing her membership
/// opens it with an empty snapshot; restoring access then reaches her on the same link.
#[test]
fn dormant_read_opens_on_a_policy_change() {
    let server = seeded(2);
    let client = open(1, alice());
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let side = |out, inbound| {
        Box::new(Pipe {
            out,
            inbound,
            shipped: None,
            resumes: None,
        })
    };
    let _link = block_on(client.connect_upstream(side(up.clone(), down.clone())));
    let accept = || {
        server
            .accept_subscriber(side(down.clone(), up.clone()), alice())
            .unwrap()
    };
    let original = accept();
    let saved = Rc::new(RefCell::new(Vec::new()));
    let regs = saved.clone();
    server.observe_subscriber_registrations(
        original,
        Rc::new(move |m| regs.borrow_mut().push(m.clone())),
        false,
    );
    let query = client.prepare_query(&Query::from("messages")).unwrap();
    let _stream = block_on(client.subscribe(&query, Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, None).len(), 2);
    server.disconnect_subscriber(original);
    let restored = accept();
    server.observe_subscriber_registrations(restored, Rc::new(|_| {}), true);
    let regs = saved.take();
    let read_id = regs
        .iter()
        .find_map(|m| match m {
            SyncMessage::Read { id, .. } => Some(*id),
            _ => None,
        })
        .unwrap();
    up.borrow_mut().extend(regs);
    let tick = || {
        for _ in 0..5 {
            block_on(server.tick()).unwrap();
        }
    };
    let openings = || {
        down.borrow()
            .iter()
            .filter(|m| matches!(m, SyncMessage::ReplaceHolds { id, .. } if *id == read_id))
            .count()
    };
    block_on(server.tick()).unwrap();
    server.finish_subscriber_restore(restored);
    tick();
    assert_eq!(openings(), 0);
    assert!(!down.borrow().iter().any(|m| matches!(
        m,
        SyncMessage::Rows { .. } | SyncMessage::Settled { .. } | SyncMessage::Holds { .. }
    )));
    // A fresh subscriber to the exact same query must still open immediately.
    let other = open(2, alice());
    let (client_side, server_side, _) = pipe();
    let _other_link = block_on(other.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let q = other.prepare_query(&Query::from("messages")).unwrap();
    let _other_stream = block_on(other.subscribe(&q, Default::default())).unwrap();
    pump(&server, &other);
    assert_eq!(ids(&other, None).len(), 2);
    assert_eq!(openings(), 0);
    let before = server.fanout_stats().woken;
    block_on(server.insert(
        "stickers",
        cells(&[("body", Value::String("star".into()))]),
        Default::default(),
    ))
    .unwrap();
    tick();
    assert_eq!(server.fanout_stats().woken, before);
    assert_eq!(openings(), 0);
    let membership = |member: String| {
        block_on(server.update(
            "memberships",
            id(2, 0),
            cells(&[("member", Value::String(member))]),
            Default::default(),
        ))
        .unwrap()
    };
    membership("bob".into());
    tick();
    assert_eq!(openings(), 1);
    pump(&server, &client);
    assert!(ids(&client, None).is_empty());
    membership(subject());
    tick();
    assert_eq!(openings(), 0);
    pump(&server, &client);
    assert_eq!(ids(&client, None).len(), 2);
}

#[test]
fn a_resumed_subscription_ships_only_what_changed_and_converges() {
    let server = open(0, AuthorSubject::SYSTEM);
    let seed = |table: &str, row: RowUuid, values: BTreeMap<String, Value>| {
        jazz::db::block_on(server.insert(
            table,
            values,
            jazz::db::InsertOptions {
                row_id: Some(row),
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
    };
    for r in 0..2 {
        seed(
            "rooms",
            id(1, r),
            cells(&[("name", Value::String(format!("room {r}")))]),
        );
    }
    seed(
        "memberships",
        id(2, 0),
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("member", Value::String(subject())),
        ]),
    );
    for n in 0..2000 {
        let room = id(1, n % 2);
        seed(
            "messages",
            id(3, n),
            cells(&[
                ("room", Value::Uuid(room.0)),
                ("body", Value::String(format!("m{n}"))),
            ]),
        );
    }

    let client = open(1, alice());
    let (client_side, server_side, shipped) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let prepared = client.prepare_query(&Query::from("messages")).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    // The readable room's messages, and alice's membership their read
    // policy rests on.
    assert_eq!(
        *shipped.borrow(),
        1001,
        "the first opening ships the readable room and its membership"
    );
    assert_eq!(ids(&client, None), ids(&server, Some(alice())));

    // Offline: three edits, one delete, one insert, and alice joins room 1,
    // whose 1,000 messages become readable without changing.
    assert!(client.detach_connection(&upstream));
    for n in [0u32, 2, 4] {
        block_on(server.update(
            "messages",
            id(3, n),
            cells(&[("body", Value::String("edited".into()))]),
            Default::default(),
        ))
        .unwrap();
    }
    block_on(server.delete("messages", id(3, 6), Default::default())).unwrap();
    seed(
        "messages",
        id(3, 5000),
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String("new".into())),
        ]),
    );

    let (client_side, server_side, shipped) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);
    // The edits and the insert, the deleted version (its table was
    // written, so the result as of the resume point says it left), and
    // the membership the shipped rows' read policy rests on (a changed row
    // may rest on rows the client never held, so its support ships whole).
    assert_eq!(
        *shipped.borrow(),
        6,
        "the 3 edits, the insert, the deletion and the membership are shipped"
    );
    assert_eq!(
        ids(&client, None),
        ids(&server, Some(alice())),
        "the delete is dropped"
    );

    // Gaining access while away: the unchanged rows are fetched by id.
    assert!(client.detach_connection(&_upstream));
    seed(
        "memberships",
        id(2, 1),
        cells(&[
            ("room", Value::Uuid(id(1, 1).0)),
            ("member", Value::String(subject())),
        ]),
    );
    let (client_side, server_side, shipped) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, None).len(), 2000);
    assert_eq!(ids(&client, None), ids(&server, Some(alice())));
    assert_eq!(
        *shipped.borrow(),
        1001,
        "the newly readable room and the membership that opened it, once"
    );
}

/// Timing probe (run with `--release -- --nocapture`): a caught-up client
/// reconnecting to a 10,000-row subscription.
#[test]
fn caught_up_resume_cost() {
    let server = open(0, AuthorSubject::SYSTEM);
    let seed = |table: &str, row: RowUuid, values: BTreeMap<String, Value>| {
        jazz::db::block_on(server.insert(
            table,
            values,
            jazz::db::InsertOptions {
                row_id: Some(row),
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
    };
    seed(
        "rooms",
        id(1, 0),
        cells(&[("name", Value::String("room".into()))]),
    );
    seed(
        "memberships",
        id(2, 0),
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("member", Value::String(subject())),
        ]),
    );
    for n in 0..10_000 {
        seed(
            "messages",
            id(3, n),
            cells(&[
                ("room", Value::Uuid(id(1, 0).0)),
                ("body", Value::String(format!("m{n}"))),
            ]),
        );
    }
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let mut upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let prepared = client.prepare_query(&Query::from("messages")).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    let mut times = Vec::new();
    for _ in 0..20 {
        assert!(client.detach_connection(&upstream));
        let (client_side, server_side, shipped) = pipe();
        let started = std::time::Instant::now();
        upstream = block_on(client.connect_upstream(client_side));
        server.accept_subscriber(server_side, alice()).unwrap();
        pump(&server, &client);
        times.push(started.elapsed());
        assert_eq!(*shipped.borrow(), 0);
    }
    times.sort();
    eprintln!(
        "caught-up resume of a 10,000-row subscription: median {:?}",
        times[times.len() / 2]
    );
}

/// A row the replica cached from an ended read is cold: nothing keeps it
/// current. Its deletion on the server reaches the replica once a
/// subscription covers it again, across a reconnect.
#[test]
fn a_deletion_reaches_a_cold_cached_row_once_a_subscription_covers_it_again() {
    let server = open(0, AuthorSubject::SYSTEM);
    let room = id(1, 1);
    jazz::db::block_on(server.insert(
        "rooms",
        cells(&[("name", Value::String("lobby".into()))]),
        jazz::db::InsertOptions {
            row_id: Some(room),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
    let client = open(1, alice());
    let rooms = |db: &Db| {
        let prepared = db.prepare_query(&Query::from("rooms")).unwrap();
        let opts = ReadOpts {
            tier: ReadTier::LocalOnly,
            ..ReadOpts::default()
        };
        block_on(db.all(&prepared, opts))
            .unwrap()
            .iter()
            .map(|row| row.row_uuid())
            .collect::<Vec<_>>()
    };
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let prepared = client.prepare_query(&Query::from("rooms")).unwrap();
    let stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    drop(stream);
    pump(&server, &client);
    assert_eq!(rooms(&client), [room]);

    assert!(client.detach_connection(&upstream));
    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);

    block_on(server.delete("rooms", room, Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(rooms(&client), [room], "the cold row is not kept current");

    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(rooms(&client), [], "the deletion reaches the covered row");
}

/// Seeds rooms 0 and 1, alice's membership of room 0, and `per_room`
/// messages in each room.
fn seeded(per_room: u32) -> Db {
    let server = open(0, AuthorSubject::SYSTEM);
    let seed = |table: &str, row: RowUuid, values: BTreeMap<String, Value>| {
        jazz::db::block_on(server.insert(
            table,
            values,
            jazz::db::InsertOptions {
                row_id: Some(row),
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
    };
    for r in 0..2 {
        seed(
            "rooms",
            id(1, r),
            cells(&[("name", Value::String(format!("room {r}")))]),
        );
    }
    seed(
        "memberships",
        id(2, 0),
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("member", Value::String(subject())),
        ]),
    );
    for n in 0..per_room * 2 {
        seed(
            "messages",
            id(3, n),
            cells(&[
                ("room", Value::Uuid(id(1, n % 2).0)),
                ("body", Value::String(format!("m{n}"))),
            ]),
        );
    }
    server
}

/// Nico's review, point 1: a subscription's rows stop syncing once it
/// ends. The replica keeps them (cold), and the server ships nothing more
/// for them.
#[test]
fn an_ended_subscription_leaves_its_rows_cold() {
    let server = seeded(3);
    let client = open(1, alice());
    let (client_side, server_side, shipped) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let prepared = client.prepare_query(&Query::from("messages")).unwrap();
    let stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, None).len(), 3);
    drop(stream);
    pump(&server, &client);

    let before = *shipped.borrow();
    block_on(server.update(
        "messages",
        id(3, 0),
        cells(&[("body", Value::String("edited".into()))]),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &client);
    assert_eq!(*shipped.borrow(), before, "nothing ships for a cold row");
    assert_eq!(ids(&client, None).len(), 3, "the replica keeps its copies");
}

/// Losing access while away, without the rows changing: the resumed
/// opening compares the result with the one as of its resume point, and
/// the rows that left are evicted.
#[test]
fn a_resumed_subscription_evicts_rows_whose_access_was_lost_while_away() {
    let server = seeded(5);
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let prepared = client.prepare_query(&Query::from("messages")).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, None).len(), 5);

    assert!(client.detach_connection(&upstream));
    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    let (client_side, server_side, shipped) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, None), ids(&server, Some(alice())));
    assert!(
        ids(&client, None).is_empty(),
        "the room's messages are evicted"
    );
    // Besides the evictions, the deleted membership the messages rested on
    // ships as deleted: the replica no longer holds it as it was (#5097).
    assert_eq!(
        *shipped.borrow(),
        1,
        "only evictions and the membership's deletion ship"
    );
    let memberships = client.prepare_query(&Query::from("memberships")).unwrap();
    let held = block_on(client.all(
        &memberships,
        ReadOpts {
            tier: ReadTier::LocalOnly,
            ..ReadOpts::default()
        },
    ))
    .unwrap();
    assert!(
        held.iter().all(|row| row.row_uuid() != id(2, 0)),
        "the deleted membership is gone from the replica"
    );
}

/// A caught-up subscription resumes without shipping a row: no table its
/// result depends on was written since.
#[test]
fn a_caught_up_subscription_resumes_without_shipping_rows() {
    let server = seeded(50);
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let prepared = client.prepare_query(&Query::from("messages")).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert!(client.detach_connection(&upstream));
    // A write to a table the read does not depend on.
    block_on(server.update(
        "rooms",
        id(1, 1),
        cells(&[("name", Value::String("renamed".into()))]),
        Default::default(),
    ))
    .unwrap();
    let (client_side, server_side, shipped) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);
    assert_eq!(*shipped.borrow(), 0);
    assert_eq!(ids(&client, None), ids(&server, Some(alice())));
}

/// A cold row evicted through another subscription, then readable again
/// without changing, reaches the replica when the first subscription
/// resumes: the eviction made its older resume point untrue.
#[test]
fn a_row_evicted_and_readable_again_returns_when_an_older_subscription_resumes() {
    use jazz::query::{col, eq, lit};
    let server = seeded(1);
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let q1 = client
        .prepare_query(
            &Query::from("messages").filter(eq(col("body"), lit(Value::String("m0".into())))),
        )
        .unwrap();
    let s1 = block_on(client.subscribe(&q1, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, None), [id(3, 0)], "q1 brings m0");
    drop(s1);
    pump(&server, &client);

    let q2 = client.prepare_query(&Query::from("messages")).unwrap();
    let s2 = block_on(client.subscribe(&q2, ReadOpts::default())).unwrap();
    pump(&server, &client);
    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    pump(&server, &client);
    assert!(ids(&client, None).is_empty(), "q2 evicts m0 on access loss");
    drop(s2);
    pump(&server, &client);

    // Access regained, m0 itself unchanged.
    jazz::db::block_on(server.insert(
        "memberships",
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("member", Value::String(subject())),
        ]),
        jazz::db::InsertOptions {
            row_id: Some(id(2, 1)),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
    let _s1 = block_on(client.subscribe(&q1, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&server, Some(alice())),
        [id(3, 0)],
        "server: m0 readable"
    );
    assert_eq!(ids(&client, None), [id(3, 0)], "client converges on m0");
}

/// A cold row a fresh opening's `members` drops (no `AccessLost` crosses: the
/// new session never shipped it), then readable again without changing,
/// reaches the replica when an older subscription resumes.
#[test]
fn a_row_a_listing_dropped_returns_when_an_older_subscription_resumes() {
    use jazz::query::{col, eq, lit};
    let server = seeded(1);
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let q1 = client
        .prepare_query(
            &Query::from("messages").filter(eq(col("body"), lit(Value::String("m0".into())))),
        )
        .unwrap();
    let s1 = block_on(client.subscribe(&q1, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, None), [id(3, 0)], "q1 brings m0");
    drop(s1);
    pump(&server, &client);

    // Access lost while away; a new session never shipped m0.
    assert!(client.detach_connection(&upstream));
    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);

    let q2 = client.prepare_query(&Query::from("messages")).unwrap();
    let s2 = block_on(client.subscribe(&q2, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert!(ids(&client, None).is_empty(), "q2's members drop m0");
    drop(s2);
    pump(&server, &client);

    jazz::db::block_on(server.insert(
        "memberships",
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("member", Value::String(subject())),
        ]),
        jazz::db::InsertOptions {
            row_id: Some(id(2, 1)),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
    let _s1 = block_on(client.subscribe(&q1, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&server, Some(alice())),
        [id(3, 0)],
        "server: m0 readable"
    );
    assert_eq!(ids(&client, None), [id(3, 0)], "client converges on m0");
}

/// A resumed subscription takes the fast path (nothing it depends on was
/// written since), then, in the same server tick, another client's
/// offline commit makes an older, unchanged row readable. That row joins
/// the result after the resume point was judged, so it ships: the client
/// never held it.
#[test]
fn a_row_readable_through_a_commit_in_the_resumes_tick_ships() {
    let server = seeded(1);
    let bob = AuthorSubject::for_test_bytes([0x66; 16]);
    let alice_db = open(1, alice());
    let bob_db = open(2, bob);
    let connect = |db: &Db, who: AuthorSubject| {
        let (client_side, server_side, _) = pipe();
        let upstream = block_on(db.connect_upstream(client_side));
        server.accept_subscriber(server_side, who).unwrap();
        upstream
    };
    let tick_all = || {
        for _ in 0..5 {
            block_on(alice_db.tick()).unwrap();
            block_on(bob_db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        block_on(alice_db.tick()).unwrap();
        block_on(bob_db.tick()).unwrap();
    };
    let alice_up = connect(&alice_db, alice());
    let bob_up = connect(&bob_db, bob);
    let prepared = alice_db.prepare_query(&Query::from("messages")).unwrap();
    let _stream = block_on(alice_db.subscribe(&prepared, ReadOpts::default())).unwrap();
    tick_all();
    assert_eq!(ids(&alice_db, None), [id(3, 0)], "alice reads room 0 only");

    // Both away; bob adds alice to room 1 offline. Nothing reaches the
    // server, so alice's subscription is caught up when it resumes.
    assert!(alice_db.detach_connection(&alice_up));
    assert!(bob_db.detach_connection(&bob_up));
    block_on(bob_db.insert(
        "memberships",
        cells(&[
            ("room", Value::Uuid(id(1, 1).0)),
            ("member", Value::String(subject())),
        ]),
        Default::default(),
    ))
    .unwrap();

    // Alice's resume and bob's upload reach the server in one tick, the
    // resume first.
    let _alice_up = connect(&alice_db, alice());
    let _bob_up = connect(&bob_db, bob);
    tick_all();
    assert_eq!(
        ids(&server, Some(alice())),
        [id(3, 0), id(3, 1)],
        "server: m1 readable"
    );
    assert_eq!(
        ids(&alice_db, None),
        [id(3, 0), id(3, 1)],
        "alice receives m1, unchanged since her resume point"
    );
}

/// Alice repeats a remote one-shot read without keeping a subscription. A
/// settled checkpoint suppresses unchanged rows; reconnect catches changes.
/// alice --read--> server --rows/settled--> alice --read since--> server
#[test]
fn one_shot_reads_resume_and_catch_changes_after_reconnect() {
    let server = seeded(3);
    let client = open(1, alice());
    let (up, down, shipped) = pipe();
    let connection = block_on(client.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    assert_eq!(read_once(&server, &client).len(), 3);
    let before = *shipped.borrow();
    assert_eq!(read_once(&server, &client).len(), 3);
    assert_eq!(
        *shipped.borrow(),
        before,
        "unchanged one-shot result is not resent"
    );
    assert!(client.detach_connection(&connection));
    block_on(server.update(
        "messages",
        id(3, 0),
        cells(&[("body", Value::String("changed".into()))]),
        Default::default(),
    ))
    .unwrap();
    block_on(server.delete("messages", id(3, 2), Default::default())).unwrap();
    let (up, down, shipped) = pipe();
    let _connection = block_on(client.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    assert_eq!(read_once(&server, &client).len(), 2);
    assert!(*shipped.borrow() > 0, "changed result is delivered");
    let before = *shipped.borrow();
    assert_eq!(read_once(&server, &client).len(), 2);
    assert_eq!(*shipped.borrow(), before);
}

fn read_once(server: &Db, client: &Db) -> Vec<RowUuid> {
    read_once_via(&[server], client)
}

fn read_once_via(upstream: &[&Db], client: &Db) -> Vec<RowUuid> {
    let mut ids = read_query_once(upstream, client, &Query::from("messages"));
    ids.sort();
    ids
}

/// A one-shot Remote read of `query`, its rows in the order it lists them.
fn read_query_once(upstream: &[&Db], client: &Db, query: &Query) -> Vec<RowUuid> {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};
    let query = postcard::to_allocvec(query).unwrap();
    let mut read = pin!(client.all_serialized_query(
        &query,
        ReadOpts {
            tier: ReadTier::Remote,
            ..ReadOpts::default()
        },
        None,
        None,
        None
    ));
    for _ in 0..30 {
        if let Poll::Ready(rows) = read.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            let jazz::db::SerializedReadResult::Rows(rows) = rows.unwrap() else {
                panic!("flat read");
            };
            return rows.iter().map(|row| row.row_uuid()).collect();
        }
        for server in upstream {
            pump(server, client);
        }
    }
    panic!("one-shot read did not settle");
}

/// Alice's previously readable messages leave a repeated one-shot result
/// when Bob revokes membership, although the message rows did not change.
#[test]
fn one_shot_resume_rechecks_permissions() {
    let server = seeded(3);
    let client = open(1, alice());
    let (up, down, _) = pipe();
    let connection = block_on(client.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    assert_eq!(read_once(&server, &client).len(), 3);
    assert!(client.detach_connection(&connection));
    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    let (up, down, _) = pipe();
    let _connection = block_on(client.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    assert!(read_once(&server, &client).is_empty());
    assert!(
        ids(&client, None).is_empty(),
        "revoked cached rows are removed"
    );
}

/// Alice closes her durable replica after a one-shot read, then reopens it.
/// Its persisted rows and checkpoint let Bob's server skip unchanged images.
#[test]
fn one_shot_checkpoint_survives_reopen() {
    let server = seeded(3);
    let dir = std::env::temp_dir().join(format!("jazz-once-resume-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("store.sqlite");
    let open = || {
        block_on(Db::open_at(
            DbConfig::new(
                schema(),
                DbIdentity {
                    node: NodeUuid::from_bytes([1; 16]),
                    author: alice(),
                },
            ),
            &path,
            Default::default(),
        ))
        .unwrap()
    };
    {
        let client = open();
        let (up, down, _) = pipe();
        let connection = block_on(client.connect_upstream(up));
        server.accept_subscriber(down, alice()).unwrap();
        assert_eq!(read_once(&server, &client).len(), 3);
        assert!(client.detach_connection(&connection));
    }
    {
        let client = open();
        let (up, down, shipped) = pipe();
        let _connection = block_on(client.connect_upstream(up));
        server.accept_subscriber(down, alice()).unwrap();
        assert_eq!(read_once(&server, &client).len(), 3);
        assert_eq!(
            *shipped.borrow(),
            0,
            "durable checkpoint suppresses cached images"
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// Bob grants Alice access while she is offline. A repeated one-shot read
/// must ship newly readable messages even though their row seqs are old.
#[test]
fn one_shot_resume_includes_unchanged_new_members() {
    let server = seeded(1);
    let client = open(1, alice());
    let (up, down, _) = pipe();
    let connection = block_on(client.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    assert_eq!(read_once(&server, &client), [id(3, 0)]);
    assert!(client.detach_connection(&connection));
    jazz::db::block_on(server.insert(
        "memberships",
        cells(&[
            ("room", Value::Uuid(id(1, 1).0)),
            ("member", Value::String(subject())),
        ]),
        jazz::db::InsertOptions {
            row_id: Some(id(2, 1)),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
    let (up, down, shipped) = pipe();
    let _connection = block_on(client.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    assert_eq!(read_once(&server, &client), [id(3, 0), id(3, 1)]);
    assert!(*shipped.borrow() > 0);
}

/// Alice reads through a relay. The relay resumes from its own cached result,
/// while the foreground still receives the rows it needs from that relay.
#[test]
fn one_shot_relay_reuses_its_own_checkpoint() {
    let server = seeded(3);
    let relay = open(2, alice());
    let client = open(1, alice());
    let (up, down, shipped) = pipe();
    let _upstream = block_on(relay.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    let (up, down, _) = pipe();
    let _downstream = block_on(client.connect_upstream(up));
    relay.accept_subscriber(down, alice()).unwrap();
    assert_eq!(read_once_via(&[&relay, &server], &client).len(), 3);
    let before = *shipped.borrow();
    assert_eq!(read_once_via(&[&relay, &server], &client).len(), 3);
    assert_eq!(
        *shipped.borrow(),
        before,
        "authority does not resend relay's cached rows"
    );

    // A cold foreground must still get the relay's complete result.
    let cold = open(3, alice());
    let (up, down, _) = pipe();
    let _downstream = block_on(cold.connect_upstream(up));
    relay.accept_subscriber(down, alice()).unwrap();
    assert_eq!(read_once_via(&[&relay, &server], &cold).len(), 3);
    assert_eq!(*shipped.borrow(), before);
}

/// Alice reads messages once while Bob later revokes her membership.
/// The cache stays cold until Alice explicitly reads again, which rechecks access.
#[test]
fn one_shot_rows_and_support_go_cold_until_read_again() {
    let server = seeded(1);
    let client = open(1, alice());
    let (up, down, shipped) = pipe();
    let _connection = block_on(client.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    assert_eq!(read_once(&server, &client), [id(3, 0)]);
    let before = *shipped.borrow();
    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        *shipped.borrow(),
        before,
        "no background supporting-row delivery"
    );
    assert_eq!(
        ids(&client, None),
        [id(3, 0)],
        "local reads retain the cold result"
    );
    assert!(
        read_once(&server, &client).is_empty(),
        "remote read reconciles revocation"
    );
}

/// Alice's own write settles without subscribing. Bob's later deletion does
/// not stream to Alice; a live read refreshes it and stays current until dropped.
#[test]
fn settled_writes_go_cold_but_live_reads_stay_current() {
    let server = seeded(1);
    let client = open(1, alice());
    let (up, down, _) = pipe();
    let _connection = block_on(client.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    assert_eq!(read_once(&server, &client), [id(3, 0)]);
    block_on(client.update(
        "messages",
        id(3, 0),
        cells(&[("body", Value::String("alice".into()))]),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &client);
    assert_eq!(
        client.pending_upload_count(),
        0,
        "write settles without a watch"
    );
    block_on(server.delete("messages", id(3, 0), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&client, None),
        [id(3, 0)],
        "settled write does not retain a watch"
    );
    let query = client.prepare_query(&Query::from("messages")).unwrap();
    let live = block_on(client.subscribe(&query, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert!(ids(&client, None).is_empty());
    jazz::db::block_on(server.insert(
        "messages",
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String("bob".into())),
        ]),
        jazz::db::InsertOptions {
            row_id: Some(id(3, 2)),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, None), [id(3, 2)]);
    // A one-shot read overlapping the live one must not extend its lifetime.
    assert_eq!(read_once(&server, &client), [id(3, 2)]);
    drop(live);
    pump(&server, &client);
    block_on(server.delete("messages", id(3, 2), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, None), [id(3, 2)]);
    assert!(read_once(&server, &client).is_empty());
}

/// Alice cancels one-shot reads before send, after send, and after link loss.
/// Internal counts are needed because leaked request metadata does not change query results.
#[test]
fn cancelled_one_shot_reads_release_request_state() {
    use std::future::Future;
    use std::task::{Context, Waker};
    let server = seeded(1);
    let client = open(1, alice());
    let query = postcard::to_allocvec(&Query::from("messages")).unwrap();
    for stage in 0..3 {
        let (up, down, _) = pipe();
        let connection = block_on(client.connect_upstream(up));
        server.accept_subscriber(down, alice()).unwrap();
        let mut read = Box::pin(client.all_serialized_query(
            &query,
            ReadOpts::for_read_tier(ReadTier::Remote),
            None,
            None,
            None,
        ));
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(client.pending_once_state_for_test(), (1, 1, 1));
        if stage > 0 {
            block_on(client.tick()).unwrap(); // Send, but Bob's server does not answer yet.
            assert_eq!(client.pending_once_state_for_test(), (1, 1, 0));
        }
        if stage == 2 {
            assert!(client.detach_connection(&connection));
            assert_eq!(client.pending_once_state_for_test(), (0, 1, 0));
        }
        drop(read);
        assert_eq!(client.pending_once_state_for_test(), (0, 0, 0));
        pump(&server, &client); // A late answer cannot resurrect the request.
        assert_eq!(client.pending_once_state_for_test(), (0, 0, 0));
    }
}

/// Alice's coverage callback cancels another ordinary one-shot read before
/// Bob's server answers. The surviving read must finish without a borrow panic.
/// Internal request counts distinguish cleanup from merely ignoring an answer.
#[test]
fn a_coverage_callback_can_cancel_another_one_shot_read() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let server = seeded(1);
    let client = open(1, alice());
    let (up, down, _) = pipe();
    block_on(client.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    pump(&server, &client);
    let query = postcard::to_allocvec(&Query::from("messages")).unwrap();
    let mut context = Context::from_waker(Waker::noop());
    let mut first = Box::pin(client.all_serialized_query(
        &query,
        ReadOpts::for_read_tier(ReadTier::Remote),
        None,
        None,
        None,
    ));
    assert!(first.as_mut().poll(&mut context).is_pending());
    assert_eq!(client.pending_once_state_for_test(), (1, 1, 1));
    let cancelled = RefCell::new(Some(first));
    let budget = || {
        drop(cancelled.borrow_mut().take());
        false
    };
    let mut sibling = Box::pin(client.all_serialized_query(
        &query,
        ReadOpts::for_read_tier(ReadTier::Remote),
        None,
        None,
        Some(&budget),
    ));
    assert!(sibling.as_mut().poll(&mut context).is_pending());
    assert!(cancelled.borrow().is_none());
    assert_eq!(client.pending_once_state_for_test(), (1, 1, 1));
    for _ in 0..32 {
        pump(&server, &client);
        if let Poll::Ready(result) = sibling.as_mut().poll(&mut context) {
            let jazz::db::SerializedReadResult::Rows(rows) = result.unwrap() else {
                panic!("expected ordinary rows");
            };
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].row_uuid(), id(3, 0));
            assert_eq!(client.pending_once_state_for_test(), (0, 0, 0));
            return;
        }
    }
    panic!("surviving read did not settle");
}

/// Alice's tab reads LocalFirst through Bob's worker while its authority link
/// keeps dropping. Background refreshes have no waiting future to clean them.
/// Internal counts verify that query clones are released, which results cannot show.
#[test]
fn relay_background_checkpoints_end_with_their_connection() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let relay = open(2, alice());
    let tab = open(1, alice());
    jazz::db::block_on(tab.set_non_durable_client());
    let (up, _down, _) = pipe();
    let mut upstream = block_on(relay.connect_upstream(up));
    let (up, down, _) = pipe();
    let _tab_link = block_on(tab.connect_upstream(up));
    relay.accept_subscriber(down, alice()).unwrap();
    let query = postcard::to_allocvec(&Query::from("messages")).unwrap();
    for round in 0..4 {
        let mut read = Box::pin(tab.all_serialized_query(
            &query,
            ReadOpts::for_read_tier(ReadTier::LocalFirst),
            None,
            None,
            None,
        ));
        let mut answered = false;
        for _ in 0..20 {
            if let Poll::Ready(result) = read.as_mut().poll(&mut Context::from_waker(Waker::noop()))
            {
                result.unwrap();
                answered = true;
                break;
            }
            pump(&relay, &tab);
        }
        assert!(answered, "LocalFirst does not await the upstream refresh");
        drop(read);
        assert_eq!(relay.pending_once_state_for_test(), (1, 0, 0));
        if round % 2 == 0 {
            assert!(relay.detach_connection(&upstream));
            assert_eq!(relay.pending_once_state_for_test(), (0, 0, 0));
        }
        // Also cover replacement without an explicit detach.
        let (up, _down, _) = pipe();
        upstream = block_on(relay.connect_upstream(up));
        assert_eq!(relay.pending_once_state_for_test(), (0, 0, 0));
    }
}

/// Alice's waiting Remote read through Bob's relay is retried after link loss.
/// Internal counts check cleanup, and the returned rows prove the retry still works.
#[test]
fn pending_relay_read_rebuilds_its_checkpoint_after_reconnect() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let server = seeded(1);
    let relay = open(2, alice());
    let tab = open(1, alice());
    let (up, _down, _) = pipe();
    let upstream = block_on(relay.connect_upstream(up));
    let (up, down, _) = pipe();
    let _tab_link = block_on(tab.connect_upstream(up));
    relay.accept_subscriber(down, alice()).unwrap();
    let query = postcard::to_allocvec(&Query::from("messages")).unwrap();
    let mut read = Box::pin(tab.all_serialized_query(
        &query,
        ReadOpts::for_read_tier(ReadTier::Remote),
        None,
        None,
        None,
    ));
    assert!(
        read.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    pump(&relay, &tab);
    assert_eq!(relay.pending_once_state_for_test(), (1, 1, 0));
    assert!(relay.detach_connection(&upstream));
    assert_eq!(relay.pending_once_state_for_test(), (0, 1, 0));
    let (up, down, _) = pipe();
    let _upstream = block_on(relay.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    assert_eq!(relay.pending_once_state_for_test(), (1, 1, 1));
    for _ in 0..30 {
        pump(&server, &relay);
        pump(&relay, &tab);
        if let Poll::Ready(result) = read.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            let jazz::db::SerializedReadResult::Rows(rows) = result.unwrap() else {
                panic!("flat read")
            };
            assert_eq!(rows.len(), 1);
            assert_eq!(relay.pending_once_state_for_test(), (0, 0, 0));
            assert_eq!(tab.pending_once_state_for_test(), (0, 0, 0));
            return;
        }
    }
    panic!("retried read did not settle");
}

/// Alice's first device deletes a message and reads once, so its
/// checkpoint is after the deletion; her second device restores it. The
/// first device's copy of the row is a cold tombstone (no live read covers
/// it, and its settled delete keeps no watch), so a local read may still
/// miss the restore, but its one-shot Remote read resumes from the
/// checkpoint and must bring the restored row back.
#[test]
fn a_one_shot_remote_read_after_a_delete_sees_another_replicas_restore() {
    let server = seeded(1);
    let a = open(1, alice());
    let b = open(2, alice());
    let (up, down, _) = pipe();
    let _a_link = block_on(a.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    let (up, down, _) = pipe();
    let _b_link = block_on(b.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();

    // b watches the table, so it holds the deleted version to restore.
    let prepared = b.prepare_query(&Query::from("messages")).unwrap();
    let _watching = block_on(b.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &b);
    assert_eq!(ids(&b, None), [id(3, 0)]);
    assert_eq!(read_once(&server, &a), [id(3, 0)]);
    block_on(a.delete("messages", id(3, 0), Default::default())).unwrap();
    pump(&server, &a);
    assert_eq!(a.pending_upload_count(), 0, "the deletion settled");
    assert!(
        read_once(&server, &a).is_empty(),
        "checkpoint after the delete"
    );
    pump(&server, &b);
    assert!(ids(&b, None).is_empty(), "the deletion reached b");

    block_on(b.restore("messages", id(3, 0), None, Default::default())).unwrap();
    pump(&server, &b);
    assert_eq!(b.pending_upload_count(), 0, "the restore settled");
    pump(&server, &a);
    assert_eq!(
        ids(&a, None),
        Vec::<RowUuid>::new(),
        "a's tombstone is a cold copy until a read covers it"
    );
    assert_eq!(
        read_once(&server, &a),
        [id(3, 0)],
        "the resumed one-shot Remote read ships the restore"
    );
    assert_eq!(ids(&a, None), [id(3, 0)], "and installs it locally");
}

/// Two subscriptions over one row, where it leaves one of them while the
/// client is away without changing (its membership input did): the row
/// stays on the replica for the other, whichever reopens first.
fn a_row_one_subscription_lost_stays_for_the_other(lost_first: bool) {
    let server = seeded(1);
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    // Rooms alice is a member of, and every room.
    let member_of = client
        .prepare_query(&Query::from("rooms").join_via("memberships", "room", []))
        .unwrap();
    let every = client.prepare_query(&Query::from("rooms")).unwrap();
    let (first, second) = if lost_first {
        (&member_of, &every)
    } else {
        (&every, &member_of)
    };
    let _first = block_on(client.subscribe(first, ReadOpts::default())).unwrap();
    let _second = block_on(client.subscribe(second, ReadOpts::default())).unwrap();
    pump(&server, &client);
    let rooms = |db: &Db| {
        let prepared = db.prepare_query(&Query::from("rooms")).unwrap();
        let opts = ReadOpts {
            tier: ReadTier::LocalOnly,
            ..ReadOpts::default()
        };
        let mut rows: Vec<RowUuid> = block_on(db.all(&prepared, opts))
            .unwrap()
            .iter()
            .map(|row| row.row_uuid())
            .collect();
        rows.sort();
        rows
    };
    assert_eq!(rooms(&client), [id(1, 0), id(1, 1)]);

    // Away, alice leaves room 0: it leaves the first query unchanged.
    assert!(client.detach_connection(&upstream));
    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);
    assert_eq!(
        rooms(&client),
        [id(1, 0), id(1, 1)],
        "every room is still the second query's"
    );
}

#[test]
fn a_row_one_subscription_lost_stays_when_the_losing_one_reopens_first() {
    a_row_one_subscription_lost_stays_for_the_other(true);
}

#[test]
fn a_row_one_subscription_lost_stays_when_the_holding_one_reopens_first() {
    a_row_one_subscription_lost_stays_for_the_other(false);
}

/// The rooms `db` holds, read locally.
fn local_rooms(db: &Db) -> Vec<RowUuid> {
    let prepared = db.prepare_query(&Query::from("rooms")).unwrap();
    let opts = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..ReadOpts::default()
    };
    let mut rows: Vec<RowUuid> = block_on(db.all(&prepared, opts))
        .unwrap()
        .iter()
        .map(|row| row.row_uuid())
        .collect();
    rows.sort();
    rows
}

/// A row one subscription lost while the client was away, which another
/// holds only as an included row (a note's room), stays on the replica for
/// it: the server holds it for that one and would not ship it again.
fn an_included_row_one_subscription_lost_stays_for_the_other(lost_first: bool) {
    let server = seeded(1);
    jazz::db::block_on(server.insert(
        "notes",
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String("n0".into())),
            ("stickers", Value::Array(Vec::new())),
        ]),
        jazz::db::InsertOptions {
            row_id: Some(id(4, 0)),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    // Rooms alice is a member of, and every note with its room.
    let member_of = client
        .prepare_query(&Query::from("rooms").join_via("memberships", "room", []))
        .unwrap();
    let notes = client
        .prepare_query(&Query::from("notes").include("room"))
        .unwrap();
    let (first, second) = if lost_first {
        (&member_of, &notes)
    } else {
        (&notes, &member_of)
    };
    let _first = block_on(client.subscribe(first, ReadOpts::default())).unwrap();
    let _second = block_on(client.subscribe(second, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(local_rooms(&client), [id(1, 0)]);

    // Away, alice leaves room 0: the note still includes it, unchanged.
    assert!(client.detach_connection(&upstream));
    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);
    assert_eq!(
        local_rooms(&client),
        [id(1, 0)],
        "room 0 is still the note's included room"
    );
}

#[test]
fn an_included_row_one_subscription_lost_stays_when_the_losing_one_reopens_first() {
    an_included_row_one_subscription_lost_stays_for_the_other(true);
}

#[test]
fn an_included_row_one_subscription_lost_stays_when_the_including_one_reopens_first() {
    an_included_row_one_subscription_lost_stays_for_the_other(false);
}

/// A row that left the other subscription through a live delta is no
/// longer that one's to keep, though its last listing still names it: the
/// first subscription's listing evicts it.
#[test]
fn a_row_that_left_the_other_subscription_live_is_evicted_by_a_listing() {
    use jazz::query::{col, eq, lit};
    let server = seeded(1);
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    // Rooms alice is a member of (reopens first), and room 0 by name.
    let member_of = client
        .prepare_query(&Query::from("rooms").join_via("memberships", "room", []))
        .unwrap();
    let named = client
        .prepare_query(
            &Query::from("rooms").filter(eq(col("name"), lit(Value::String("room 0".into())))),
        )
        .unwrap();
    let _member_of = block_on(client.subscribe(&member_of, ReadOpts::default())).unwrap();
    let _named = block_on(client.subscribe(&named, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(local_rooms(&client), [id(1, 0)]);

    // Room 0 is renamed while connected: it leaves the named query live.
    block_on(server.update(
        "rooms",
        id(1, 0),
        cells(&[("name", Value::String("renamed".into()))]),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &client);
    // Away, alice leaves room 0.
    assert!(client.detach_connection(&upstream));
    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);
    assert!(
        local_rooms(&client).is_empty(),
        "no live read holds room 0 any more"
    );
}

/// A client-to-server duplex that never delivers the client's commits: its
/// writes stay pending for as long as the test needs.
struct HoldCommits(Box<dyn Transport>);

impl Transport for HoldCommits {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if matches!(message, SyncMessage::Commit { .. }) {
            return Ok(());
        }
        self.0.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.0.try_recv()
    }
}

/// Support is followed from the row the server settled, not from a
/// pending local write: a note moved to another room, its write not yet
/// settled, still keeps the room the server holds for it (were the write
/// rejected, the server would never send that room again).
fn a_pending_write_does_not_move_what_another_read_holds(member_of_first: bool) {
    let server = seeded(1);
    jazz::db::block_on(server.insert(
        "notes",
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String("n0".into())),
            ("stickers", Value::Array(Vec::new())),
        ]),
        jazz::db::InsertOptions {
            row_id: Some(id(4, 0)),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let member_of = client
        .prepare_query(&Query::from("rooms").join_via("memberships", "room", []))
        .unwrap();
    let notes = client
        .prepare_query(&Query::from("notes").include("room"))
        .unwrap();
    let (first, second) = if member_of_first {
        (&member_of, &notes)
    } else {
        (&notes, &member_of)
    };
    let _first = block_on(client.subscribe(first, ReadOpts::default())).unwrap();
    let _second = block_on(client.subscribe(second, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(local_rooms(&client), [id(1, 0)]);

    // Away, the note moves to room 1 locally and alice leaves room 0.
    assert!(client.detach_connection(&upstream));
    block_on(client.update(
        "notes",
        id(4, 0),
        cells(&[("room", Value::Uuid(id(1, 1).0))]),
        Default::default(),
    ))
    .unwrap();
    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(client.connect_upstream(Box::new(HoldCommits(client_side))));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);
    assert_eq!(
        client.pending_upload_count(),
        1,
        "the move is still pending"
    );
    assert_eq!(
        local_rooms(&client),
        [id(1, 0)],
        "room 0 is the settled note's room, which the server holds for it"
    );
}

#[test]
fn a_pending_write_does_not_move_what_another_read_holds_losing_one_first() {
    a_pending_write_does_not_move_what_another_read_holds(true);
}

#[test]
fn a_pending_write_does_not_move_what_another_read_holds_holding_one_first() {
    a_pending_write_does_not_move_what_another_read_holds(false);
}

/// The reactions `db` holds, read locally.
fn local_reactions(db: &Db) -> Vec<RowUuid> {
    let prepared = db.prepare_query(&Query::from("reactions")).unwrap();
    let opts = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..ReadOpts::default()
    };
    let mut rows: Vec<RowUuid> = block_on(db.all(&prepared, opts))
        .unwrap()
        .iter()
        .map(|row| row.row_uuid())
        .collect();
    rows.sort();
    rows
}

/// Every hop of another read's support is followed as the server settled
/// it: a pending write that moves a note out of a room's relation does not
/// stop the note's reactions from being that read's, two hops down.
fn a_pending_write_does_not_move_support_below_the_first_hop(joined_first: bool) {
    use jazz::query::{ArraySubquery, col, eq, lit};
    let server = seeded(1);
    let seed = |table: &str, row: RowUuid, values: BTreeMap<String, Value>| {
        jazz::db::block_on(server.insert(
            table,
            values,
            jazz::db::InsertOptions {
                row_id: Some(row),
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
    };
    seed(
        "notes",
        id(4, 0),
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String("n0".into())),
            ("stickers", Value::Array(Vec::new())),
        ]),
    );
    seed(
        "reactions",
        id(5, 1),
        cells(&[
            ("note", Value::Uuid(id(4, 0).0)),
            ("body", Value::String("b".into())),
        ]),
    );
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    // Reactions to the note whose body is n0, and room 0 with its notes'
    // reactions.
    let joined = client
        .prepare_query(&Query::from("reactions").join_via_column(
            "notes",
            "id",
            "note",
            [eq(col("body"), lit(Value::String("n0".into())))],
        ))
        .unwrap();
    let mut notes = ArraySubquery::new("notes", "notes", "room", "id");
    notes
        .nested_arrays
        .push(ArraySubquery::new("reactions", "reactions", "note", "id"));
    let room = client
        .prepare_query(
            &Query::from("rooms")
                .filter(eq(col("name"), lit(Value::String("room 0".into()))))
                .array_subquery(notes),
        )
        .unwrap();
    let (first, second) = if joined_first {
        (&joined, &room)
    } else {
        (&room, &joined)
    };
    let _first = block_on(client.subscribe(first, ReadOpts::default())).unwrap();
    let _second = block_on(client.subscribe(second, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(local_reactions(&client), [id(5, 1)]);

    // Away, the note moves to room 1 locally, and the server renames it:
    // reaction 1 leaves the joined read unchanged.
    assert!(client.detach_connection(&upstream));
    block_on(client.update(
        "notes",
        id(4, 0),
        cells(&[("room", Value::Uuid(id(1, 1).0))]),
        Default::default(),
    ))
    .unwrap();
    block_on(server.update(
        "notes",
        id(4, 0),
        cells(&[("body", Value::String("renamed".into()))]),
        Default::default(),
    ))
    .unwrap();
    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(client.connect_upstream(Box::new(HoldCommits(client_side))));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);
    assert_eq!(
        client.pending_upload_count(),
        1,
        "the move is still pending"
    );
    assert_eq!(
        local_reactions(&client),
        [id(5, 1)],
        "reaction 1 is still the settled note's, which the room's read holds"
    );
}

#[test]
fn a_pending_write_does_not_move_support_below_the_first_hop_joined_first() {
    a_pending_write_does_not_move_support_below_the_first_hop(true);
}

#[test]
fn a_pending_write_does_not_move_support_below_the_first_hop_room_first() {
    a_pending_write_does_not_move_support_below_the_first_hop(false);
}

/// The stickers `db` holds, read locally.
fn local_stickers(db: &Db) -> Vec<RowUuid> {
    let prepared = db.prepare_query(&Query::from("stickers")).unwrap();
    let opts = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..ReadOpts::default()
    };
    let mut rows: Vec<RowUuid> = block_on(db.all(&prepared, opts))
        .unwrap()
        .iter()
        .map(|row| row.row_uuid())
        .collect();
    rows.sort();
    rows
}

/// A support hop below the first follows the value the server settled: a
/// pending write that empties a note's stickers does not stop room 0's
/// read from holding the sticker the settled note names, when the read
/// that held it too loses it.
fn a_pending_write_does_not_drop_a_sticker_the_settled_note_names(liked_first: bool) {
    use jazz::query::{ArraySubquery, col, eq, lit};
    let server = seeded(1);
    let seed = |table: &str, row: RowUuid, values: BTreeMap<String, Value>| {
        jazz::db::block_on(server.insert(
            table,
            values,
            jazz::db::InsertOptions {
                row_id: Some(row),
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
    };
    seed(
        "stickers",
        id(6, 0),
        cells(&[("body", Value::String("s0".into()))]),
    );
    seed(
        "notes",
        id(4, 0),
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String("n0".into())),
            ("stickers", Value::Array(vec![Value::Uuid(id(6, 0).0)])),
        ]),
    );
    seed(
        "likes",
        id(7, 0),
        cells(&[("sticker", Value::Uuid(id(6, 0).0))]),
    );
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    // Liked stickers, and room 0 with its notes' stickers.
    let liked = client
        .prepare_query(&Query::from("stickers").join_via("likes", "sticker", []))
        .unwrap();
    let mut notes = ArraySubquery::new("notes", "notes", "room", "id");
    notes
        .nested_arrays
        .push(ArraySubquery::new("stickers", "stickers", "id", "stickers"));
    let room = client
        .prepare_query(
            &Query::from("rooms")
                .filter(eq(col("name"), lit(Value::String("room 0".into()))))
                .array_subquery(notes),
        )
        .unwrap();
    let (first, second) = if liked_first {
        (&liked, &room)
    } else {
        (&room, &liked)
    };
    let _first = block_on(client.subscribe(first, ReadOpts::default())).unwrap();
    let _second = block_on(client.subscribe(second, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(local_stickers(&client), [id(6, 0)]);

    // Away, the note's stickers are emptied locally, and the server
    // deletes the like: the liked read loses sticker 0.
    assert!(client.detach_connection(&upstream));
    block_on(client.update(
        "notes",
        id(4, 0),
        cells(&[("stickers", Value::Array(Vec::new()))]),
        Default::default(),
    ))
    .unwrap();
    block_on(server.delete("likes", id(7, 0), Default::default())).unwrap();
    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(client.connect_upstream(Box::new(HoldCommits(client_side))));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);
    assert_eq!(
        client.pending_upload_count(),
        1,
        "the edit is still pending"
    );
    assert_eq!(
        local_stickers(&client),
        [id(6, 0)],
        "sticker 0 is the settled note's, which the room's read holds"
    );
}

#[test]
fn a_pending_write_does_not_drop_a_sticker_the_settled_note_names_liked_first() {
    a_pending_write_does_not_drop_a_sticker_the_settled_note_names(true);
}

#[test]
fn a_pending_write_does_not_drop_a_sticker_the_settled_note_names_room_first() {
    a_pending_write_does_not_drop_a_sticker_the_settled_note_names(false);
}

/// `rooms.where({ name })` as the TS builder sends it: a filter under a
/// full-row projection.
fn rooms_named(name: &str) -> jazz::tools::public_schema::RelationExpr {
    use jazz::tools::public_schema::{
        RelationCmpOp, RelationColumnRef, RelationExpr, RelationPredicate, RelationProjectColumn,
        RelationProjectExpr, RelationRowIdRef, RelationValueRef,
    };
    let column = |column: &str| RelationColumnRef {
        scope: Some("rooms".to_owned()),
        column: column.to_owned(),
    };
    RelationExpr::Project {
        input: Box::new(RelationExpr::Filter {
            input: Box::new(RelationExpr::TableScan {
                table: "rooms".to_owned(),
                alias: None,
            }),
            predicate: RelationPredicate::Cmp {
                left: column("name"),
                op: RelationCmpOp::Eq,
                right: RelationValueRef::literal(jazz::tools::Value::Text(name.to_owned())),
            },
        }),
        columns: ["id", "name"]
            .iter()
            .map(|alias| RelationProjectColumn {
                alias: (*alias).to_owned(),
                expr: if *alias == "id" {
                    RelationProjectExpr::RowId(RelationRowIdRef::Current)
                } else {
                    RelationProjectExpr::Column(column(alias))
                },
            })
            .collect(),
    }
}

/// A row a union holds through one of its arms is the union's as much as
/// a plain read's: another read's listing that leaves it out does not
/// drop it, and the union's resumed opening, which ships only what
/// changed, finds it still there.
fn a_row_a_union_holds_stays_when_another_read_loses_it(lost_first: bool) {
    use jazz::query::RelationQuery;
    use jazz::tools::public_schema::{RelationExpr, RelationUnionArm};
    let server = seeded(1);
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    // Rooms alice is a member of, and room 0 or room 1 by name.
    let member_of = client
        .prepare_query(&Query::from("rooms").join_via("memberships", "room", []))
        .unwrap();
    let mut named = Query::from("rooms");
    named.relation = Some(RelationQuery {
        rel: RelationExpr::Union {
            inputs: vec![
                RelationUnionArm {
                    label: "first".to_owned(),
                    input: rooms_named("room 0"),
                },
                RelationUnionArm {
                    label: "second".to_owned(),
                    input: rooms_named("room 1"),
                },
            ],
        },
    });
    let named = client.prepare_query(&named).unwrap();
    let (first, second) = if lost_first {
        (&member_of, &named)
    } else {
        (&named, &member_of)
    };
    let _first = block_on(client.subscribe(first, ReadOpts::default())).unwrap();
    let _second = block_on(client.subscribe(second, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(local_rooms(&client), [id(1, 0), id(1, 1)]);

    // Away, alice leaves room 0: the union still names it, unchanged.
    assert!(client.detach_connection(&upstream));
    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);
    assert_eq!(
        local_rooms(&client),
        [id(1, 0), id(1, 1)],
        "room 0 is still the union's"
    );
}

#[test]
fn a_row_a_union_holds_stays_when_the_losing_read_reopens_first() {
    a_row_a_union_holds_stays_when_another_read_loses_it(true);
}

#[test]
fn a_row_a_union_holds_stays_when_the_union_reopens_first() {
    a_row_a_union_holds_stays_when_another_read_loses_it(false);
}

/// Subscribe to every room and to every message, settle both, and return
/// the client with its upstream connection and the streams.
fn rooms_and_messages(
    server: &Db,
) -> (
    Db,
    jazz::db::Upstream,
    jazz::db::SubscriptionStream,
    jazz::db::SubscriptionStream,
) {
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let rooms = client.prepare_query(&Query::from("rooms")).unwrap();
    let rooms = block_on(client.subscribe(&rooms, ReadOpts::default())).unwrap();
    let messages = client.prepare_query(&Query::from("messages")).unwrap();
    let messages = block_on(client.subscribe(&messages, ReadOpts::default())).unwrap();
    pump(server, &client);
    assert_eq!(ids(&client, None).len(), 3, "the room's messages arrive");
    (client, upstream, rooms, messages)
}

/// Reconnect `client` and count the rows the server ships it.
fn reconnect_shipped(server: &Db, client: &Db, upstream: &jazz::db::Upstream) -> usize {
    assert!(client.detach_connection(upstream));
    let (client_side, server_side, shipped) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(server, client);

    *shipped.borrow()
}

/// Losing access to rows one open subscription holds forgets that
/// subscription's resume point only: another open subscription that never
/// held them still resumes, shipping nothing, on the next reconnect.
#[test]
fn access_lost_through_one_subscription_keeps_the_others_resume_point() {
    let server = seeded(3);
    let (client, upstream, _rooms, _messages) = rooms_and_messages(&server);
    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    pump(&server, &client);
    assert!(
        ids(&client, None).is_empty(),
        "the room's messages are evicted"
    );

    assert_eq!(
        reconnect_shipped(&server, &client, &upstream),
        0,
        "rooms resumes; messages reopens with nothing readable"
    );
    assert_eq!(ids(&client, None), ids(&server, Some(alice())));
}

/// A cached row a listing evicts is held by no open subscription (a held
/// row is never evicted), so every open subscription keeps its resume
/// point, the one whose answer listed the row out included. A closed one's
/// stored point is forgotten: nothing says whether it held the row.
#[test]
fn a_listing_eviction_keeps_open_subscriptions_resume_points() {
    use jazz::query::{col, eq, lit};
    let server = seeded(3);
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    // A closed read leaves m0 cold in the replica.
    let m0 = client
        .prepare_query(
            &Query::from("messages").filter(eq(col("body"), lit(Value::String("m0".into())))),
        )
        .unwrap();
    let cold = block_on(client.subscribe(&m0, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, None), [id(3, 0)]);
    drop(cold);
    pump(&server, &client);

    // Access lost while away: no `AccessLost` reaches the cold row.
    assert!(client.detach_connection(&upstream));
    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);

    let rooms = client.prepare_query(&Query::from("rooms")).unwrap();
    let _rooms = block_on(client.subscribe(&rooms, ReadOpts::default())).unwrap();
    pump(&server, &client);
    // The messages answer lists m0 out: the replica evicts it.
    let messages = client.prepare_query(&Query::from("messages")).unwrap();
    let _messages = block_on(client.subscribe(&messages, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert!(ids(&client, None).is_empty(), "the listing evicts m0");

    assert_eq!(
        reconnect_shipped(&server, &client, &upstream),
        0,
        "both open subscriptions resume"
    );
    assert_eq!(ids(&client, None), ids(&server, Some(alice())));
}

/// A server end that logs what it sends, beside a client end whose inbound
/// queue a test can add to.
struct LoggedPipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    log: Option<Rc<RefCell<Vec<SyncMessage>>>>,
}

impl Transport for LoggedPipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if let Some(log) = &self.log {
            log.borrow_mut().push(message.clone());
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

/// A read whose holds drop a row with no settle of its own (a support row
/// released while its result stands) keeps counting that row in its resume
/// point. Losing the row then forgets the point: resuming from it, the
/// server would count the row as held and never ship it again.
///
/// The release is injected: the server sends the read `Holds { removed }`
/// for a row it still lists, then `AccessLost` for it, with no `Settled`.
#[test]
fn a_row_released_without_a_settle_still_forgets_the_reads_point() {
    let server = seeded(3);
    let client = open(1, alice());
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let log = Rc::new(RefCell::new(Vec::new()));
    let upstream = block_on(client.connect_upstream(Box::new(LoggedPipe {
        out: up.clone(),
        inbound: down.clone(),
        log: None,
    })));
    server
        .accept_subscriber(
            Box::new(LoggedPipe {
                out: down.clone(),
                inbound: up,
                log: Some(log.clone()),
            }),
            alice(),
        )
        .unwrap();
    let messages = client.prepare_query(&Query::from("messages")).unwrap();
    let _messages = block_on(client.subscribe(&messages, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, None).len(), 3);

    // The read's id and m0's stored table and key, as the server sent them.
    let (read, table) = log
        .borrow()
        .iter()
        .find_map(|message| match message {
            SyncMessage::Holds {
                id: read, added, ..
            } => added
                .iter()
                .find(|(_, row)| *row == *id(3, 0).0.as_bytes())
                .map(|(table, _)| (*read, table.clone())),
            _ => None,
        })
        .expect("the read holds m0");
    let key = log
        .borrow()
        .iter()
        .find_map(|message| match message {
            SyncMessage::Rows { images, .. } => images
                .iter()
                .find(|image| image.id == *id(3, 0).0.as_bytes())
                .map(|image| image.key.clone()),
            _ => None,
        })
        .expect("m0 shipped");
    down.borrow_mut().extend([
        SyncMessage::Holds {
            id: read,
            added: Vec::new(),
            removed: vec![(table.clone(), *id(3, 0).0.as_bytes())],
        },
        SyncMessage::AccessLost {
            table,
            id: *id(3, 0).0.as_bytes(),
            key,
            hidden: false,
        },
    ]);
    block_on(client.tick()).unwrap();
    assert_eq!(ids(&client, None).len(), 2, "m0 is evicted");

    // The read reopens fresh, so m0, which the server still lists, returns.
    reconnect_shipped(&server, &client, &upstream);
    assert_eq!(ids(&client, None), ids(&server, Some(alice())));
}

/// A window over the readable room's messages: `offset` rows skipped,
/// `limit` kept, by body.
fn window(offset: usize, limit: usize) -> Query {
    Query::from("messages")
        .order_by("body", OrderDirection::Asc)
        .offset(offset)
        .limit(limit)
}

/// A window's rows as `db` lists them, in order: its own store's
/// (`identity` None), or what the server lists for `identity`.
fn window_ids(db: &Db, query: &Query, identity: Option<AuthorSubject>) -> Vec<RowUuid> {
    let prepared = db.prepare_query(query).unwrap();
    let rows = match identity {
        Some(identity) => {
            block_on(db.all_for_identity(&prepared, ReadOpts::default(), identity)).unwrap()
        }
        None => block_on(db.all(
            &prepared,
            ReadOpts {
                tier: ReadTier::LocalOnly,
                ..ReadOpts::default()
            },
        ))
        .unwrap(),
    };
    rows.iter().map(|row| row.row_uuid()).collect()
}

fn reconnect(server: &Db, client: &Db) -> (jazz::db::Upstream, Rc<RefCell<usize>>) {
    let (upstream, shipped, _) = reconnect_watched(server, client);
    (upstream, shipped)
}

/// Reconnect, also saying whether every read the client sent resumed.
fn reconnect_watched(server: &Db, client: &Db) -> (jazz::db::Upstream, Rc<RefCell<usize>>, bool) {
    let (client_side, server_side, shipped, resumes) = watched_pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(server, client);
    let resumed = {
        let resumes = resumes.borrow();
        !resumes.is_empty() && resumes.iter().all(|&resumed| resumed)
    };
    (upstream, shipped, resumed)
}

/// A caught-up window resumes without shipping a row, as an unlimited
/// read does: nothing it depends on was written since. A window past an
/// offset too (its upstream read is the prefix through the window).
fn a_caught_up_window_resumes_without_shipping_rows(offset: usize, limit: usize) {
    let server = seeded(50);
    let client = open(1, alice());
    let (client_side, server_side, shipped) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let query = window(offset, limit);
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert!(*shipped.borrow() > 0, "the first opening ships the window");
    assert_eq!(window_ids(&client, &query, None).len(), limit);
    assert!(client.detach_connection(&upstream));
    // A write to a table the read does not depend on.
    block_on(server.update(
        "rooms",
        id(1, 1),
        cells(&[("name", Value::String("renamed".into()))]),
        Default::default(),
    ))
    .unwrap();
    let (_upstream, shipped) = reconnect(&server, &client);
    assert_eq!(*shipped.borrow(), 0, "a caught-up window ships nothing");
    assert_eq!(
        window_ids(&client, &query, None),
        window_ids(&server, &query, Some(alice()))
    );
}

#[test]
fn a_caught_up_limited_subscription_resumes_without_shipping_rows() {
    a_caught_up_window_resumes_without_shipping_rows(0, 20);
}

#[test]
fn a_caught_up_offset_window_resumes_without_shipping_rows() {
    a_caught_up_window_resumes_without_shipping_rows(10, 5);
}

/// While away, rows enter and leave a window without changing. A window
/// past an offset reads the prefix through its end, as its replica asks
/// for it: `offset 1 limit 4` is the first five rows by body.
///
/// ```text
/// seeded:  m0 m10 m12 m14 m16 | m18 m2 ...
/// away 1:  + a, + b, - m10     ─► a b m0 m12 m14 | m16 ...  (m16 pushed out)
/// away 2:  - a, - b            ─► m0 m12 m14 m16 m18        (m16, m18 let in)
/// ```
///
/// Each resumed opening ships only the rows that entered (changed or
/// not), the deletions, and the membership a shipped row rests on. The
/// rows still in the window stay where they are, and the one pushed out
/// is dropped from the replica's window.
#[test]
fn a_resumed_window_ships_only_rows_that_entered_it() {
    let server = seeded(10);
    let insert = |n: u32, body: &str| {
        jazz::db::block_on(server.insert(
            "messages",
            cells(&[
                ("room", Value::Uuid(id(1, 0).0)),
                ("body", Value::String(body.into())),
            ]),
            jazz::db::InsertOptions {
                row_id: Some(id(3, n)),
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
    };
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let query = window(1, 4);
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        window_ids(&client, &query, None),
        [id(3, 10), id(3, 12), id(3, 14), id(3, 16)]
    );

    assert!(client.detach_connection(&upstream));
    insert(5000, "a");
    insert(5001, "b");
    block_on(server.delete("messages", id(3, 10), Default::default())).unwrap();
    let (upstream, shipped) = reconnect(&server, &client);
    assert_eq!(
        window_ids(&client, &query, None),
        [id(3, 5001), id(3, 0), id(3, 12), id(3, 14)]
    );
    assert_eq!(
        window_ids(&client, &query, None),
        window_ids(&server, &query, Some(alice()))
    );
    assert_eq!(
        *shipped.borrow(),
        4,
        "a, b, m10's deletion and the membership ship; m0, m12, m14 stay"
    );

    assert!(client.detach_connection(&upstream));
    block_on(server.delete("messages", id(3, 5000), Default::default())).unwrap();
    block_on(server.delete("messages", id(3, 5001), Default::default())).unwrap();
    let (_upstream, shipped) = reconnect(&server, &client);
    assert_eq!(
        window_ids(&client, &query, None),
        [id(3, 12), id(3, 14), id(3, 16), id(3, 18)]
    );
    assert_eq!(
        window_ids(&client, &query, None),
        window_ids(&server, &query, Some(alice()))
    );
    assert_eq!(
        *shipped.borrow(),
        5,
        "the two deletions, m16 and m18 (entering unchanged) and the membership ship"
    );
}

/// Differential: a client holds three windows (ascending, past an offset,
/// and newest first over a filter) while, between reconnects, the server
/// inserts rows, relabels them across the windows' edges, moves them
/// between rooms, deletes them, and gives and takes alice's access to a
/// second room. After each resume the client's
/// windows equal the server's and a fresh client's; most reconnects
/// resume, a resume ships no more than a fresh opening (nothing at all
/// when nothing changed), and in all they ship less than half as much.
#[test]
fn resumed_windows_match_fresh_ones_through_random_churn() {
    random_churn();
}

/// The same, with `messages` declaring a history rule: a resumed read's
/// prior result is the one served then, which no history rule gated, so a
/// resume still matches a fresh opening (SPEC 7.6, "Reads of the past").
#[test]
fn resumed_windows_match_fresh_ones_under_a_history_rule() {
    MESSAGES_HISTORY.with(|history| {
        *history.borrow_mut() = jazz::tools::HistoryPolicy::Rule(
            jazz::tools::HistoryPolicy::current_and_historical_access(),
        )
    });
    random_churn();
}

fn random_churn() {
    let mut resumed_total = 0usize;
    let mut fresh_total = 0usize;
    let mut resumed_rounds = 0usize;
    let mut rounds = 0usize;
    for seed_value in 1..=16u64 {
        let mut state = seed_value.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        let server = seeded(16);
        // Ascending, past an offset, and newest first over one room only
        // (a filter whose rows a move between rooms takes in or out).
        let queries = [
            window(0, 5),
            window(3, 4),
            Query::from("messages")
                .filter(eq(col("room"), lit(Value::Uuid(id(1, 1).0))))
                .order_by("body", OrderDirection::Desc)
                .limit(4),
        ];
        let client = open(1, alice());
        let (client_side, server_side, _) = pipe();
        let mut upstream = block_on(client.connect_upstream(client_side));
        server.accept_subscriber(server_side, alice()).unwrap();
        let _streams: Vec<_> = queries
            .iter()
            .map(|query| {
                let prepared = client.prepare_query(query).unwrap();
                block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap()
            })
            .collect();
        pump(&server, &client);
        let mut rows: Vec<RowUuid> = (0..32).map(|n| id(3, n)).collect();
        let mut next_row = 1000u32;
        let mut membership: Option<RowUuid> = None;
        let mut next_membership = 10u32;
        for round in 0..12 {
            assert!(client.detach_connection(&upstream));
            let changes = next(6);
            // Memberships deleted while away: the reads that rested on
            // them no longer hold them, so each one's deletion ships once
            // on the resume (#5097), which a fresh replica never held.
            let mut lost_support = 0;
            for _ in 0..changes {
                match next(5) {
                    0 => {
                        let row = id(3, next_row);
                        next_row += 1;
                        jazz::db::block_on(server.insert(
                            "messages",
                            cells(&[
                                ("room", Value::Uuid(id(1, next(2) as u32).0)),
                                ("body", Value::String(format!("m{}", next(40)))),
                            ]),
                            jazz::db::InsertOptions {
                                row_id: Some(row),
                                identity: jazz::db::WriteIdentity::Attribution(
                                    AuthorSubject::SYSTEM,
                                ),
                                ..Default::default()
                            },
                        ))
                        .unwrap();
                        rows.push(row);
                    }
                    1 if rows.len() > 4 => {
                        let row = rows.remove(next(rows.len() as u64) as usize);
                        block_on(server.delete("messages", row, Default::default())).unwrap();
                    }
                    2 => match membership.take() {
                        Some(row) => {
                            block_on(server.delete("memberships", row, Default::default()))
                                .unwrap();
                            lost_support += 1;
                        }
                        None => {
                            let row = id(2, next_membership);
                            next_membership += 1;
                            jazz::db::block_on(server.insert(
                                "memberships",
                                cells(&[
                                    ("room", Value::Uuid(id(1, 1).0)),
                                    ("member", Value::String(subject())),
                                ]),
                                jazz::db::InsertOptions {
                                    row_id: Some(row),
                                    identity: jazz::db::WriteIdentity::Attribution(
                                        AuthorSubject::SYSTEM,
                                    ),
                                    ..Default::default()
                                },
                            ))
                            .unwrap();
                            membership = Some(row);
                        }
                    },
                    3 => {
                        // A move between rooms: in or out of the filter,
                        // and of alice's reach while she lacks room 1.
                        let row = rows[next(rows.len() as u64) as usize];
                        block_on(server.update(
                            "messages",
                            row,
                            cells(&[("room", Value::Uuid(id(1, next(2) as u32).0))]),
                            Default::default(),
                        ))
                        .unwrap();
                    }
                    _ => {
                        let row = rows[next(rows.len() as u64) as usize];
                        block_on(server.update(
                            "messages",
                            row,
                            cells(&[("body", Value::String(format!("m{}", next(40))))]),
                            Default::default(),
                        ))
                        .unwrap();
                    }
                }
            }
            let (now, shipped, all_resumed) = reconnect_watched(&server, &client);
            upstream = now;
            let resumed = *shipped.borrow();
            resumed_rounds += usize::from(all_resumed);
            rounds += 1;

            let fresh = open(10 + round as u8, alice());
            let (fresh_side, server_side, fresh_shipped) = pipe();
            let _fresh_upstream = block_on(fresh.connect_upstream(fresh_side));
            server.accept_subscriber(server_side, alice()).unwrap();
            let _fresh_streams: Vec<_> = queries
                .iter()
                .map(|query| {
                    let prepared = fresh.prepare_query(query).unwrap();
                    block_on(fresh.subscribe(&prepared, ReadOpts::default())).unwrap()
                })
                .collect();
            pump(&server, &fresh);
            let fresh_count = *fresh_shipped.borrow();

            for query in &queries {
                let expected = window_ids(&server, query, Some(alice()));
                assert_eq!(
                    window_ids(&client, query, None),
                    expected,
                    "seed {seed_value} round {round}: the resumed window is the server's"
                );
                assert_eq!(
                    window_ids(&fresh, query, None),
                    expected,
                    "seed {seed_value} round {round}: a fresh window is the server's"
                );
            }
            // A resume after losing access to a held row opens fresh: the
            // replica forgets its watermarks then (SPEC 8.11).
            if changes == 0 && all_resumed {
                assert_eq!(
                    resumed, 0,
                    "seed {seed_value} round {round}: nothing changed, nothing ships"
                );
            }
            assert!(
                resumed <= fresh_count + lost_support,
                "seed {seed_value} round {round}: a resume ships {resumed}, a fresh opening {fresh_count}"
            );
            resumed_total += resumed;
            fresh_total += fresh_count;
        }
    }
    assert!(
        resumed_rounds * 3 > rounds * 2,
        "only {resumed_rounds} of {rounds} reconnects resumed their windows"
    );
    assert!(
        resumed_total * 2 < fresh_total,
        "resumes ship {resumed_total} rows against {fresh_total} for fresh openings"
    );
}

/// A message in the readable room, seeded on the server as settled.
fn seed_message(server: &Db, n: u32, body: &str) {
    jazz::db::block_on(server.insert(
        "messages",
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String(body.into())),
        ]),
        jazz::db::InsertOptions {
            row_id: Some(id(3, n)),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
}

/// A "latest N" window (newest first) that new rows push its oldest out of
/// while connected still resumes caught up: following the window live
/// forgets no watermark, so the next reconnect ships nothing, and one more
/// row while away ships alone (with the membership it rests on).
#[test]
fn a_latest_window_resumes_after_live_churn() {
    let server = seeded(10);
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let query = Query::from("messages")
        .order_by("body", OrderDirection::Desc)
        .limit(4);
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    for (n, body) in [(5000, "z1"), (5001, "z2"), (5002, "z3")] {
        seed_message(&server, n, body);
        pump(&server, &client);
        assert_eq!(
            window_ids(&client, &query, None),
            window_ids(&server, &query, Some(alice()))
        );
    }

    assert!(client.detach_connection(&upstream));
    let (upstream, shipped, resumed) = reconnect_watched(&server, &client);
    assert!(resumed, "live churn left the window's watermark in place");
    assert_eq!(*shipped.borrow(), 0, "a caught-up window ships nothing");
    assert_eq!(
        window_ids(&client, &query, None),
        [id(3, 5002), id(3, 5001), id(3, 5000), id(3, 8)]
    );

    assert!(client.detach_connection(&upstream));
    seed_message(&server, 5003, "z4");
    let (_upstream, shipped, resumed) = reconnect_watched(&server, &client);
    assert!(resumed);
    assert_eq!(
        window_ids(&client, &query, None),
        [id(3, 5003), id(3, 5002), id(3, 5001), id(3, 5000)]
    );
    assert_eq!(*shipped.borrow(), 2, "the new row and its membership ship");
}

/// Ties at a window's edge break by row id, on the server and the replica
/// alike: when a tied row inside the window is deleted while away, the
/// next tied row by id enters unchanged and ships, and the replica's
/// window is the server's.
#[test]
fn a_resumed_window_breaks_ties_at_its_edge_by_row_id() {
    let server = seeded(2);
    // Five rows tied on "t", after m0 and m2 by body.
    for n in 100..105 {
        seed_message(&server, n, "t");
    }
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    // m0, m2, then the first two tied rows: the edge cuts the tie.
    let query = window(1, 3);
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        window_ids(&server, &query, Some(alice())),
        [id(3, 2), id(3, 100), id(3, 101)]
    );
    assert_eq!(
        window_ids(&client, &query, None),
        window_ids(&server, &query, Some(alice()))
    );

    assert!(client.detach_connection(&upstream));
    block_on(server.delete("messages", id(3, 100), Default::default())).unwrap();
    let (_upstream, shipped, resumed) = reconnect_watched(&server, &client);
    assert!(resumed);
    assert_eq!(
        window_ids(&client, &query, None),
        [id(3, 2), id(3, 101), id(3, 102)]
    );
    assert_eq!(
        window_ids(&client, &query, None),
        window_ids(&server, &query, Some(alice()))
    );
    assert_eq!(
        *shipped.borrow(),
        3,
        "the deletion, the tied row entering and the membership ship"
    );
}

/// A one-shot read of a window resumes too: repeated unchanged it ships
/// nothing, and after a reconnect it ships only the row that entered,
/// then answers as the server does.
#[test]
fn a_one_shot_window_read_resumes_after_reconnect() {
    let server = seeded(10);
    let client = open(1, alice());
    let (up, down, shipped) = pipe();
    let connection = block_on(client.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    let query = window(2, 3);
    let expected = window_ids(&server, &query, Some(alice()));
    assert_eq!(read_query_once(&[&server], &client, &query), expected);
    let before = *shipped.borrow();
    assert_eq!(read_query_once(&[&server], &client, &query), expected);
    assert_eq!(
        *shipped.borrow(),
        before,
        "an unchanged window is not resent"
    );

    assert!(client.detach_connection(&connection));
    seed_message(&server, 5000, "a");
    let (up, down, shipped) = pipe();
    let _connection = block_on(client.connect_upstream(up));
    server.accept_subscriber(down, alice()).unwrap();
    let expected = window_ids(&server, &query, Some(alice()));
    assert_eq!(read_query_once(&[&server], &client, &query), expected);
    assert_eq!(
        *shipped.borrow(),
        2,
        "the row that entered the prefix and its membership ship"
    );
}

/// A write the replica made while away, sorting into its window, is the
/// replica's at once and the server's once uploaded: the resumed window
/// lists it, and the replica's window ends on the server's.
#[test]
fn a_resumed_window_keeps_a_pending_write_made_while_away() {
    let server = seeded(10);
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let query = window(1, 4);
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);

    assert!(client.detach_connection(&upstream));
    block_on(client.insert(
        "messages",
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String("m1".into())),
        ]),
        Default::default(),
    ))
    .unwrap();
    let local = window_ids(&client, &query, None);
    assert_eq!(local.len(), 4);
    let written = local[0];
    assert!(
        !(0..20).any(|n| id(3, n) == written),
        "the pending row leads"
    );

    let (_upstream, _, resumed) = reconnect_watched(&server, &client);
    assert!(resumed);
    pump(&server, &client);
    let on_server = window_ids(&server, &query, Some(alice()));
    assert_eq!(on_server[0], written, "the upload reached the server");
    assert_eq!(window_ids(&client, &query, None), on_server);
}

/// Timing probe (run with `--release -- --nocapture`, `ROWS` per room;
/// the default 1,000 keeps it cheap in the suite): a 20-row window whose table took one row while
/// its client was away, resumed and opened fresh. `body` has no index, so
/// the resume's read of the window as of `since` scans the table, as any
/// SQL read of this window does; the fresh opening here reuses the window
/// the first client keeps live on the server. With the sort column indexed
/// the as-of read stays flat.
#[test]
fn window_resume_cost() {
    use std::time::Instant;
    let per_room = std::env::var("ROWS").map_or(1_000, |rows| rows.parse().unwrap());
    let server = seeded(per_room);
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let query = window(0, 20);
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert!(client.detach_connection(&upstream));
    seed_message(&server, 900_000, "a");

    let started = Instant::now();
    let (_upstream, shipped, resumed) = reconnect_watched(&server, &client);
    assert!(resumed);
    eprintln!(
        "resumed: {:?}, {} images",
        started.elapsed(),
        shipped.borrow()
    );

    let fresh = open(9, alice());
    let started = Instant::now();
    let (fresh_side, server_side, fresh_shipped) = pipe();
    let _fresh_upstream = block_on(fresh.connect_upstream(fresh_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let prepared = fresh.prepare_query(&query).unwrap();
    let _fresh_stream = block_on(fresh.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &fresh);
    eprintln!(
        "fresh: {:?}, {} images",
        started.elapsed(),
        fresh_shipped.borrow()
    );
}

/// Windows keep their resume points like other reads: losing access to
/// rows one window holds forgets that window's point only, and another
/// open window that never held them resumes, shipping nothing.
#[test]
fn access_lost_through_one_window_keeps_another_windows_resume_point() {
    let server = seeded(3);
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    let rooms = Query::from("rooms")
        .order_by("name", OrderDirection::Asc)
        .offset(1)
        .limit(1);
    let rooms = client.prepare_query(&rooms).unwrap();
    let _rooms = block_on(client.subscribe(&rooms, ReadOpts::default())).unwrap();
    let messages = client.prepare_query(&window(0, 2)).unwrap();
    let _messages = block_on(client.subscribe(&messages, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, None).len(), 2, "the message window arrives");

    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    pump(&server, &client);
    assert!(
        ids(&client, None).is_empty(),
        "the window's messages are evicted"
    );

    assert_eq!(
        reconnect_shipped(&server, &client, &upstream),
        0,
        "the rooms window resumes; the message window reopens with nothing readable"
    );
    assert_eq!(ids(&client, None), ids(&server, Some(alice())));
}

/// A read that closes keeps its stored resume point, and a row that point
/// counts, lost after it closed, still forgets it, even when every open
/// read keeps its own and an earlier forgetting already pruned the store.
///
/// The losses are injected `AccessLost`s: first for a cold sticker (no read
/// holds it), so the open reads keep their points; then, once the
/// messages read closed, for a message only its stored point counts.
#[test]
fn a_closed_reads_point_is_forgotten_when_a_row_it_counts_is_lost() {
    let server = seeded(3);
    jazz::db::block_on(server.insert(
        "stickers",
        cells(&[("body", Value::String("s0".into()))]),
        jazz::db::InsertOptions {
            row_id: Some(id(4, 0)),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
    let client = open(1, alice());
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let log = Rc::new(RefCell::new(Vec::new()));
    let _upstream = block_on(client.connect_upstream(Box::new(LoggedPipe {
        out: up.clone(),
        inbound: down.clone(),
        log: None,
    })));
    server
        .accept_subscriber(
            Box::new(LoggedPipe {
                out: down.clone(),
                inbound: up,
                log: Some(log.clone()),
            }),
            alice(),
        )
        .unwrap();
    let subscribe = |table: &str| {
        let prepared = client.prepare_query(&Query::from(table)).unwrap();
        block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap()
    };
    let lost = |row: RowUuid| {
        let (table, key) = log
            .borrow()
            .iter()
            .find_map(|message| match message {
                SyncMessage::Rows { images, .. } => images
                    .iter()
                    .find(|image| image.id == *row.0.as_bytes())
                    .map(|image| (image.table.clone(), image.key.clone())),
                _ => None,
            })
            .expect("the row shipped");
        down.borrow_mut().push_back(SyncMessage::AccessLost {
            table,
            id: *row.0.as_bytes(),
            key,
            hidden: false,
        });
        block_on(client.tick()).unwrap();
    };
    let stickers = subscribe("stickers");
    pump(&server, &client);
    drop(stickers);
    pump(&server, &client);
    let _rooms = subscribe("rooms");
    let messages = subscribe("messages");
    pump(&server, &client);
    assert_eq!(ids(&client, None).len(), 3);

    // No open read holds the cold sticker: both keep their points.
    lost(id(4, 0));
    drop(messages);
    pump(&server, &client);
    // m0 is counted only by the closed messages read's stored point.
    lost(id(3, 0));
    assert_eq!(ids(&client, None).len(), 2, "m0 is evicted");

    // Reopened, the messages read opens fresh, so m0 returns.
    let _messages = subscribe("messages");
    pump(&server, &client);
    assert_eq!(ids(&client, None), ids(&server, Some(alice())));
}

/// Offset pages: a window past an offset subscribes to the prefix through
/// its end (`remote_query`), so page n+1's read covers every row of page
/// n's. While page n's read is live the session keeps those rows current
/// on the replica, so page n+1's opening ships only its own rows (and no
/// supporting row the session already watches).
#[test]
fn a_next_offset_page_ships_only_its_own_rows_while_the_previous_one_is_live() {
    let server = seeded(20);
    let client = open(1, alice());
    let (client_side, server_side, shipped) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();

    let mut pages = Vec::new();
    for page in 0..4 {
        let before = *shipped.borrow();
        let query = window(page * 5, 5);
        let prepared = client.prepare_query(&query).unwrap();
        pages.push(block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap());
        pump(&server, &client);
        let page_ids = window_ids(&client, &query, None);
        assert_eq!(page_ids.len(), 5, "page {page}");
        assert_eq!(
            page_ids,
            window_ids(&server, &query, Some(alice())),
            "page {page}"
        );
        let sent = *shipped.borrow() - before;
        if page == 0 {
            assert!(sent >= 5, "the first page ships its rows and their support");
        } else {
            assert_eq!(
                sent, 5,
                "page {page} ships its own five rows, not the prefix"
            );
        }
    }
}

/// Without a live read covering the prefix, the replica's copies are cold
/// and the next page ships the prefix as before.
#[test]
fn a_next_offset_page_ships_the_prefix_once_the_previous_one_ended() {
    let server = seeded(20);
    let client = open(1, alice());
    let (client_side, server_side, shipped) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();

    let first = client.prepare_query(&window(0, 5)).unwrap();
    let stream = block_on(client.subscribe(&first, ReadOpts::default())).unwrap();
    pump(&server, &client);
    drop(stream);
    pump(&server, &client);

    let before = *shipped.borrow();
    let query = window(5, 5);
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        window_ids(&client, &query, None),
        window_ids(&server, &query, Some(alice()))
    );
    assert!(
        *shipped.borrow() - before >= 10,
        "the prefix and the window ship"
    );
}

/// Edits above a deduplicated page still reach it: a prefix row that
/// moves past the window, one deleted, and one inserted at the top, both
/// while the previous page is live and after it ended.
#[test]
fn edits_above_a_deduplicated_offset_page_reach_it() {
    let server = seeded(20);
    let client = open(1, alice());
    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();

    let first = client.prepare_query(&window(0, 5)).unwrap();
    let first_stream = block_on(client.subscribe(&first, ReadOpts::default())).unwrap();
    pump(&server, &client);
    let query = window(5, 5);
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    let check = |what: &str| {
        assert_eq!(
            window_ids(&client, &query, None),
            window_ids(&server, &query, Some(alice())),
            "{what}"
        );
    };
    check("opening");
    let page_before = window_ids(&client, &query, None);

    // m0 (first by body) moves to the end: every row of the page shifts.
    block_on(server.update(
        "messages",
        id(3, 0),
        cells(&[("body", Value::String("zz".into()))]),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &client);
    check("a prefix row moved past the window");
    assert_ne!(window_ids(&client, &query, None), page_before);

    drop(first_stream);
    pump(&server, &client);
    check("previous page ended");

    block_on(server.delete("messages", id(3, 10), Default::default())).unwrap();
    pump(&server, &client);
    check("a prefix row deleted");

    block_on(server.insert(
        "messages",
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String("a".into())),
        ]),
        Default::default(),
    ))
    .unwrap();
    block_on(server.update(
        "messages",
        id(3, 2),
        cells(&[("body", Value::String("m2 edited".into()))]),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &client);
    check("a row inserted at the top and a prefix row edited");
}

/// Runs `step` to completion, pumping `server` and `client` between polls.
fn drive_with<T>(server: &Db, client: &Db, step: impl std::future::Future<Output = T>) -> T {
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};
    let mut step = pin!(step);
    for _ in 0..60 {
        if let Poll::Ready(output) = step.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            return output;
        }
        pump(server, client);
    }
    panic!("the step did not finish");
}

/// The messages alice's snapshot read returns, and what it cost.
struct SnapshotRead {
    /// (id, body) of each message, by id.
    rows: Vec<(RowUuid, String)>,
    /// Row images the server shipped while the read ran.
    shipped: usize,
    /// Whether the read of `messages` resumed (carried a `since`).
    resumed: bool,
}

fn bodies(rows: &[jazz::db::CurrentRow]) -> Vec<(RowUuid, String)> {
    let mut rows: Vec<(RowUuid, String)> = rows
        .iter()
        .map(|row| {
            let Some(Value::String(body)) = row.cell("body") else {
                panic!("a message has a body");
            };
            (row.row_uuid(), body)
        })
        .collect();
    rows.sort();
    rows
}

/// Every message `identity` reads (`None`: as `db` holds them locally),
/// with its body.
fn messages(db: &Db, identity: Option<AuthorSubject>) -> Vec<(RowUuid, String)> {
    let prepared = db.prepare_query(&Query::from("messages")).unwrap();
    let rows = match identity {
        Some(identity) => {
            block_on(db.all_for_identity(&prepared, ReadOpts::default(), identity)).unwrap()
        }
        None => block_on(db.all(
            &prepared,
            ReadOpts {
                tier: ReadTier::LocalOnly,
                ..ReadOpts::default()
            },
        ))
        .unwrap(),
    };
    bodies(&rows)
}

/// In transaction `open`, reads `rooms` (the first read, which pins the
/// transaction's snapshot), runs `between`, then reads every message at
/// the snapshot.
fn snapshot_read_in(
    server: &Db,
    client: &Db,
    shipped: &Rc<RefCell<usize>>,
    resumes: &Resumes,
    open: jazz::tools::OpenTransactionId,
    between: impl FnOnce(),
) -> SnapshotRead {
    let rooms = client.prepare_query(&Query::from("rooms")).unwrap();
    drive_with(server, client, client.tx_ref(open).all_prepared(&rooms)).unwrap();
    between();
    let before = *shipped.borrow();
    let asked = resumes.borrow().len();
    let messages = client.prepare_query(&Query::from("messages")).unwrap();
    let rows = drive_with(server, client, client.tx_ref(open).all_prepared(&messages)).unwrap();
    let sent = resumes.borrow()[asked..].to_vec();
    assert_eq!(sent.len(), 1, "one read of messages goes out");
    SnapshotRead {
        rows: bodies(&rows),
        shipped: *shipped.borrow() - before,
        resumed: sent[0],
    }
}

/// [`snapshot_read_in`] in a transaction of its own, abandoned after.
fn snapshot_read(
    server: &Db,
    client: &Db,
    shipped: &Rc<RefCell<usize>>,
    resumes: &Resumes,
    between: impl FnOnce(),
) -> SnapshotRead {
    let open = jazz::tools::OpenTransactionId::new();
    block_on(client.begin_serializable(open)).unwrap();
    let read = snapshot_read_in(server, client, shipped, resumes, open, between);
    client.abandon_transaction_handle(open).unwrap();
    read
}

fn seed_as_system(server: &Db, table: &str, row: RowUuid, values: BTreeMap<String, Value>) {
    jazz::db::block_on(server.insert(
        table,
        values,
        jazz::db::InsertOptions {
            row_id: Some(row),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
}

fn membership(room: u32) -> BTreeMap<String, Value> {
    cells(&[
        ("room", Value::Uuid(id(1, room).0)),
        ("member", Value::String(subject())),
    ])
}

/// Alice, connected to `server` with a watched pipe: (her replica, its
/// link, the rows shipped to her, whether each of her reads resumed).
fn alice_on(server: &Db) -> (Db, jazz::db::Upstream, Rc<RefCell<usize>>, Resumes) {
    let client = open(1, alice());
    let (client_side, server_side, shipped, resumes) = watched_pipe();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(server, &client);
    (client, upstream, shipped, resumes)
}

/// A transaction's read at its snapshot resumes from where alice's last
/// one settled, and returns exactly what a fresh one would: a message
/// deleted and one moved to a room she cannot read are gone from the
/// result and from her replica, and nothing ships.
///
/// ```text
/// alice in room 0 ──snapshot read: m0, m2, m4──► m0 deleted, m2 moved to room 2
/// ──snapshot read (resumes): m4 only, 0 rows ship
/// ```
#[test]
fn a_resumed_snapshot_read_drops_rows_that_left_before_its_snapshot() {
    let server = seeded(3);
    seed_as_system(
        &server,
        "rooms",
        id(1, 2),
        cells(&[("name", Value::String("room 2".into()))]),
    );
    let (client, _upstream, shipped, resumes) = alice_on(&server);
    let first = snapshot_read(&server, &client, &shipped, &resumes, || {});
    assert_eq!(first.rows.len(), 3);
    assert!(!first.resumed);

    block_on(server.delete("messages", id(3, 0), Default::default())).unwrap();
    block_on(server.update(
        "messages",
        id(3, 2),
        cells(&[("room", Value::Uuid(id(1, 2).0))]),
        Default::default(),
    ))
    .unwrap();

    let second = snapshot_read(&server, &client, &shipped, &resumes, || {});
    assert!(second.resumed, "the snapshot read resumes");
    assert_eq!(second.shipped, 0, "nothing that left ships");
    assert_eq!(second.rows, messages(&server, Some(alice())));
    assert_eq!(second.rows, [(id(3, 4), "m4".to_owned())]);
    assert_eq!(
        messages(&client, None),
        second.rows,
        "the rows that left leave the replica"
    );
}

/// A resumed snapshot read ships what entered or changed before its
/// snapshot and nothing else; a message changed after the snapshot is
/// read as it was then, and its current version still reaches the
/// replica, as a fresh read's would. (Rows that enter without changing
/// need an access input to move, and then the read opens fresh: see
/// [`a_snapshot_read_after_access_lost_and_regained_returns_what_a_fresh_one_would`].)
///
/// ```text
/// alice in room 0 ──snapshot read: m0, m2, m4──► m0 edited, m6 added
/// ──snapshot read (resumes), m2 edited after its snapshot:
///   m0', m2, m4, m6; ships m0', m6 and m2' (current), with what makes them readable
/// ```
#[test]
fn a_resumed_snapshot_read_ships_rows_that_entered_or_changed_before_its_snapshot() {
    let server = seeded(3);
    let (client, _upstream, shipped, resumes) = alice_on(&server);
    let first = snapshot_read(&server, &client, &shipped, &resumes, || {});
    assert_eq!(first.rows.len(), 3);

    block_on(server.update(
        "messages",
        id(3, 0),
        cells(&[("body", Value::String("m0 edited".into()))]),
        Default::default(),
    ))
    .unwrap();
    seed_as_system(
        &server,
        "messages",
        id(3, 6),
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String("m6".into())),
        ]),
    );
    let at_snapshot = messages(&server, Some(alice()));

    let second = snapshot_read(&server, &client, &shipped, &resumes, || {
        block_on(server.update(
            "messages",
            id(3, 2),
            cells(&[("body", Value::String("m2 edited".into()))]),
            Default::default(),
        ))
        .unwrap();
    });
    assert!(second.resumed, "the snapshot read resumes");
    assert_eq!(second.rows, at_snapshot, "the result as of its snapshot");
    assert_eq!(
        messages(&client, None),
        messages(&server, Some(alice())),
        "the replica holds every message as it is now"
    );
    assert_eq!(
        second.shipped, 5,
        "m0', m6, and both m2 as of the snapshot and its current version, \
         with the membership that makes them readable: m2 has a version \
         after the earlier read, so it counts as changed; m4 is held"
    );
}

/// A row a snapshot read's listing dropped (access lost while away, no
/// `AccessLost` crosses), then readable again without changing, reaches
/// the replica when an older snapshot read of it asks again: the eviction
/// made that read's resume point untrue, and the change to access since
/// it settled opens it fresh too.
///
/// ```text
/// alice reads m0 at a snapshot ──► access lost while away; a snapshot read of
/// every message drops m0 ──► access regained, m0 unchanged ──► the read of m0: m0 ships
/// ```
#[test]
fn a_row_a_snapshot_listing_dropped_returns_when_an_older_snapshot_read_resumes() {
    use jazz::query::{col, eq, lit};
    let server = seeded(1);
    let (client, upstream, _, _) = alice_on(&server);
    let m0 = client
        .prepare_query(
            &Query::from("messages").filter(eq(col("body"), lit(Value::String("m0".into())))),
        )
        .unwrap();
    let read_m0 = |client: &Db| {
        let open = jazz::tools::OpenTransactionId::new();
        block_on(client.begin_serializable(open)).unwrap();
        let rooms = client.prepare_query(&Query::from("rooms")).unwrap();
        drive_with(&server, client, client.tx_ref(open).all_prepared(&rooms)).unwrap();
        let rows = drive_with(&server, client, client.tx_ref(open).all_prepared(&m0)).unwrap();
        client.abandon_transaction_handle(open).unwrap();
        bodies(&rows)
    };
    assert_eq!(read_m0(&client), [(id(3, 0), "m0".to_owned())]);

    // Access lost while away; a new session never shipped m0.
    assert!(client.detach_connection(&upstream));
    block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    let (client_side, server_side, shipped, resumes) = watched_pipe();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice()).unwrap();
    pump(&server, &client);
    let every = snapshot_read(&server, &client, &shipped, &resumes, || {});
    assert!(every.rows.is_empty());
    assert!(messages(&client, None).is_empty(), "its listing drops m0");

    seed_as_system(&server, "memberships", id(2, 1), membership(0));
    assert_eq!(
        read_m0(&client),
        [(id(3, 0), "m0".to_owned())],
        "m0 returns, unchanged"
    );
    assert_eq!(messages(&client, None), [(id(3, 0), "m0".to_owned())]);
}

/// A transaction whose snapshot read resumed, and so shipped none of the
/// rows it read, still names them in its read set: a change to one of
/// them before the commit conflicts, and with none the commit holds.
///
/// ```text
/// alice snapshot-reads m0, m2, m4 (resumed: 0 ship), adds a room:
///   nothing changed ──► commits; m4 edited before the commit ──► conflicts
/// ```
#[test]
fn a_resumed_snapshot_read_still_validates_the_rows_it_did_not_ship() {
    let server = seeded(3);
    let (client, _upstream, shipped, resumes) = alice_on(&server);
    snapshot_read(&server, &client, &shipped, &resumes, || {});
    let commit = |edit: bool| {
        let open = jazz::tools::OpenTransactionId::new();
        block_on(client.begin_serializable(open)).unwrap();
        let read = snapshot_read_in(&server, &client, &shipped, &resumes, open, || {});
        assert!(read.resumed, "the snapshot read resumes");
        assert_eq!(read.shipped, 0, "nothing ships");
        assert_eq!(read.rows.len(), 3);
        drive_with(
            &server,
            &client,
            client.tx_ref(open).insert(
                "rooms",
                cells(&[("name", Value::String("counted".into()))]),
                Default::default(),
            ),
        )
        .expect("the note is written");
        if edit {
            block_on(server.update(
                "messages",
                id(3, 4),
                cells(&[("body", Value::String("m4 edited".into()))]),
                Default::default(),
            ))
            .unwrap();
        }
        let receipt = drive_with(&server, &client, client.commit_serializable_handle(open))?;
        drive_with(
            &server,
            &client,
            client.wait_for_transaction(receipt.0, jazz::tx::DurabilityTier::Global),
        )
    };
    commit(false).expect("nothing it read changed");
    let error = commit(true).expect_err("m4 changed after the snapshot");
    common::assert_serialization_conflict(&error);
}

/// A transaction's snapshot read whose last result settled after its
/// snapshot opens fresh: the replica holds that later result, not the
/// one as of the snapshot, so a row deleted in between must ship again.
///
/// ```text
/// tx B: read rooms (snapshot S) ──► m0 deleted ──► tx A: read rooms (snapshot S' > S),
/// read messages at S': m2, m4 (m0 leaves the replica, resume point S')
/// ──► tx B reads messages at S: fresh, m0 m2 m4
/// ```
#[test]
fn a_snapshot_read_whose_last_result_settled_after_its_snapshot_opens_fresh() {
    let server = seeded(3);
    let (client, _upstream, shipped, resumes) = alice_on(&server);
    let rooms = client.prepare_query(&Query::from("rooms")).unwrap();
    let earlier = jazz::tools::OpenTransactionId::new();
    block_on(client.begin_serializable(earlier)).unwrap();
    drive_with(
        &server,
        &client,
        client.tx_ref(earlier).all_prepared(&rooms),
    )
    .unwrap();
    block_on(server.delete("messages", id(3, 0), Default::default())).unwrap();
    let later = snapshot_read(&server, &client, &shipped, &resumes, || {});
    assert_eq!(later.rows.len(), 2);
    assert_eq!(messages(&client, None).len(), 2, "m0 left the replica");

    let messages_query = client.prepare_query(&Query::from("messages")).unwrap();
    let asked = resumes.borrow().len();
    let rows = drive_with(
        &server,
        &client,
        client.tx_ref(earlier).all_prepared(&messages_query),
    )
    .unwrap();
    client.abandon_transaction_handle(earlier).unwrap();
    assert_eq!(
        resumes.borrow()[asked..],
        [true],
        "it names the later resume point"
    );
    assert_eq!(
        bodies(&rows),
        [
            (id(3, 0), "m0".to_owned()),
            (id(3, 2), "m2".to_owned()),
            (id(3, 4), "m4".to_owned())
        ],
        "the result as of the earlier snapshot"
    );
}

/// A read at a transaction's snapshot judges the versions it reads by
/// access as it is when it is answered: alice's membership ended between
/// her snapshot and her read, so the read returned nothing, and her
/// replica holds nothing from it. Once she rejoins, a later snapshot read
/// returns every message again, though none changed: a policy input moved
/// since that read settled, so it opens fresh rather than resuming from a
/// result its replica never held.
///
/// ```text
/// tx: read rooms (snapshot S) ──► alice's membership deleted ──► tx reads messages at S: none
/// alice rejoins room 0 (m0, m2, m4 unchanged) ──► a snapshot read: m0, m2, m4 ship
/// ```
#[test]
fn a_snapshot_read_after_access_lost_and_regained_returns_what_a_fresh_one_would() {
    let server = seeded(3);
    let (client, _upstream, shipped, resumes) = alice_on(&server);
    let first = snapshot_read(&server, &client, &shipped, &resumes, || {
        block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    });
    assert!(
        first.rows.is_empty(),
        "access is judged when the read is answered"
    );
    seed_as_system(&server, "memberships", id(2, 1), membership(0));
    let second = snapshot_read(&server, &client, &shipped, &resumes, || {});
    assert_eq!(second.rows, messages(&server, Some(alice())));
    assert_eq!(second.rows.len(), 3);
    assert_eq!(messages(&client, None), second.rows);
}

/// A present read never resumes from where a snapshot read of the same
/// query settled: the snapshot read's result was judged by access when it
/// was answered, so it is kept apart.
///
/// ```text
/// tx: read rooms (snapshot S) ──► alice's membership deleted ──► tx reads messages at S: none
/// alice rejoins room 0 ──► a one-shot read of messages: m0, m2, m4
/// ```
#[test]
fn a_present_read_never_resumes_from_where_a_snapshot_read_settled() {
    let server = seeded(3);
    let (client, _upstream, shipped, resumes) = alice_on(&server);
    let first = snapshot_read(&server, &client, &shipped, &resumes, || {
        block_on(server.delete("memberships", id(2, 0), Default::default())).unwrap();
    });
    assert!(first.rows.is_empty());
    seed_as_system(&server, "memberships", id(2, 1), membership(0));
    assert_eq!(read_once(&server, &client), [id(3, 0), id(3, 2), id(3, 4)]);
    assert!(
        !*resumes.borrow().last().unwrap(),
        "the present read opens fresh"
    );
}

/// A row moved out of a snapshot read's result and back after the earlier
/// read's resume point, its version at the snapshot unchanged, reaches the
/// replica: the earlier answer left it out, so it is not held.
///
/// ```text
/// tx A reads rooms (S) ── tx B reads rooms (C = S)
/// m0 moved to room 1 ──► tx A reads messages at S: m2, m4
/// m0 moved back to room 0 ──► tx B reads messages at C: m0, m2, m4
/// ```
#[test]
fn a_resumed_snapshot_read_ships_a_row_that_left_and_returned_after_its_resume_point() {
    let server = seeded(3);
    let (client, _upstream, _shipped, resumes) = alice_on(&server);
    let rooms = client.prepare_query(&Query::from("rooms")).unwrap();
    let first_tx = jazz::tools::OpenTransactionId::new();
    let second_tx = jazz::tools::OpenTransactionId::new();
    block_on(client.begin_serializable(first_tx)).unwrap();
    drive_with(
        &server,
        &client,
        client.tx_ref(first_tx).all_prepared(&rooms),
    )
    .unwrap();
    block_on(client.begin_serializable(second_tx)).unwrap();
    drive_with(
        &server,
        &client,
        client.tx_ref(second_tx).all_prepared(&rooms),
    )
    .unwrap();

    let move_m0 = |room: u32| {
        block_on(server.update(
            "messages",
            id(3, 0),
            cells(&[("room", Value::Uuid(id(1, room).0))]),
            Default::default(),
        ))
        .unwrap();
    };
    move_m0(1);
    let messages_query = client.prepare_query(&Query::from("messages")).unwrap();
    let first = drive_with(
        &server,
        &client,
        client.tx_ref(first_tx).all_prepared(&messages_query),
    )
    .unwrap();
    client.abandon_transaction_handle(first_tx).unwrap();
    assert_eq!(
        bodies(&first),
        [(id(3, 2), "m2".to_owned()), (id(3, 4), "m4".to_owned())],
        "m0's current version is in room 1"
    );

    move_m0(0);
    let asked = resumes.borrow().len();
    let second = drive_with(
        &server,
        &client,
        client.tx_ref(second_tx).all_prepared(&messages_query),
    )
    .unwrap();
    client.abandon_transaction_handle(second_tx).unwrap();
    assert_eq!(
        resumes.borrow()[asked..],
        [true],
        "the snapshot read resumes"
    );
    assert_eq!(
        bodies(&second),
        [
            (id(3, 0), "m0".to_owned()),
            (id(3, 2), "m2".to_owned()),
            (id(3, 4), "m4".to_owned())
        ],
        "the result a fresh snapshot read returns"
    );
}

/// An offset window at a snapshot, whose earlier answer slid because a
/// row's current version had left the result, returns what a fresh one
/// would once the row is back, its version at the snapshot unchanged.
///
/// ```text
/// tx A reads rooms (S) ── tx B reads rooms (C = S)
/// m0 moved to room 1 ──► tx A reads `offset 1 limit 1` at S: m4
/// m0 moved back to room 0 ──► tx B reads it at C: m2
/// ```
#[test]
fn a_resumed_snapshot_window_slid_by_a_row_that_left_and_returned_matches_a_fresh_one() {
    let server = seeded(3);
    let (client, _upstream, _shipped, resumes) = alice_on(&server);
    let rooms = client.prepare_query(&Query::from("rooms")).unwrap();
    let first_tx = jazz::tools::OpenTransactionId::new();
    let second_tx = jazz::tools::OpenTransactionId::new();
    block_on(client.begin_serializable(first_tx)).unwrap();
    drive_with(
        &server,
        &client,
        client.tx_ref(first_tx).all_prepared(&rooms),
    )
    .unwrap();
    block_on(client.begin_serializable(second_tx)).unwrap();
    drive_with(
        &server,
        &client,
        client.tx_ref(second_tx).all_prepared(&rooms),
    )
    .unwrap();
    let move_m0 = |room: u32| {
        block_on(server.update(
            "messages",
            id(3, 0),
            cells(&[("room", Value::Uuid(id(1, room).0))]),
            Default::default(),
        ))
        .unwrap();
    };

    move_m0(1);
    let query = client.prepare_query(&window(1, 1)).unwrap();
    let first = drive_with(
        &server,
        &client,
        client.tx_ref(first_tx).all_prepared(&query),
    )
    .unwrap();
    client.abandon_transaction_handle(first_tx).unwrap();
    assert_eq!(bodies(&first), [(id(3, 4), "m4".to_owned())]);

    move_m0(0);
    let asked = resumes.borrow().len();
    let second = drive_with(
        &server,
        &client,
        client.tx_ref(second_tx).all_prepared(&query),
    )
    .unwrap();
    client.abandon_transaction_handle(second_tx).unwrap();
    assert_eq!(resumes.borrow()[asked..], [true], "the window resumes");
    assert_eq!(
        bodies(&second),
        [(id(3, 2), "m2".to_owned())],
        "the window a fresh snapshot read returns"
    );
}

/// A resumed snapshot read of `rows` messages, every one edited after the
/// snapshot, on an authority whose statements bind at most 100 values:
/// the check for newer versions binds no more, covers every row, and the
/// replica ends with every message as it is now.
fn every_row_checked_at_a_limit_of_100(rows: u32) -> Vec<usize> {
    let server = seeded(rows);
    server.cap_parameters_for_test(Some(100));
    let (client, _upstream, shipped, resumes) = alice_on(&server);
    let first = snapshot_read(&server, &client, &shipped, &resumes, || {});
    assert_eq!(first.rows.len(), rows as usize);
    let at_snapshot = first.rows.clone();
    let second = snapshot_read(&server, &client, &shipped, &resumes, || {
        for n in 0..rows {
            block_on(server.update(
                "messages",
                id(3, 2 * n),
                cells(&[("body", Value::String(format!("m{} edited", 2 * n)))]),
                Default::default(),
            ))
            .unwrap();
        }
    });
    assert!(second.resumed, "the snapshot read resumes");
    assert_eq!(second.rows, at_snapshot, "the result as of its snapshot");
    assert_eq!(
        messages(&client, None),
        messages(&server, Some(alice())),
        "every edited message reaches the replica"
    );
    server.newer_version_checks_for_test()
}

#[test]
fn a_resumed_snapshot_read_checks_99_rows_in_one_statement_at_a_limit_of_100() {
    assert_eq!(every_row_checked_at_a_limit_of_100(99), [100]);
}

#[test]
fn a_resumed_snapshot_read_checks_100_rows_in_two_statements_at_a_limit_of_100() {
    assert_eq!(every_row_checked_at_a_limit_of_100(100), [100, 2]);
}

#[test]
fn a_resumed_snapshot_read_checks_101_rows_in_two_statements_at_a_limit_of_100() {
    assert_eq!(every_row_checked_at_a_limit_of_100(101), [100, 9]);
}

/// Access lost and regained after the snapshot two transactions share,
/// between their reads: the later read returns what a fresh one would,
/// though the access changes are past its snapshot. The earlier answer
/// was judged while access was lost.
///
/// ```text
/// tx A reads rooms (S) ── tx B reads rooms (C = S)
/// membership moved to room 1 ──► tx A reads messages at S: none
/// membership moved back to room 0 ──► tx B reads messages at C: m0, m2, m4
/// ```
#[test]
fn access_lost_and_regained_after_a_shared_snapshot_leaves_a_later_read_whole() {
    let server = seeded(3);
    let (client, _upstream, _shipped, resumes) = alice_on(&server);
    let rooms = client.prepare_query(&Query::from("rooms")).unwrap();
    let first_tx = jazz::tools::OpenTransactionId::new();
    let second_tx = jazz::tools::OpenTransactionId::new();
    for tx in [first_tx, second_tx] {
        block_on(client.begin_serializable(tx)).unwrap();
        drive_with(&server, &client, client.tx_ref(tx).all_prepared(&rooms)).unwrap();
    }
    let move_membership = |room: u32| {
        block_on(server.update(
            "memberships",
            id(2, 0),
            cells(&[("room", Value::Uuid(id(1, room).0))]),
            Default::default(),
        ))
        .unwrap();
    };
    let messages_query = client.prepare_query(&Query::from("messages")).unwrap();

    move_membership(1);
    let first = drive_with(
        &server,
        &client,
        client.tx_ref(first_tx).all_prepared(&messages_query),
    )
    .unwrap();
    client.abandon_transaction_handle(first_tx).unwrap();
    assert!(first.is_empty(), "alice cannot read room 0 now");

    move_membership(0);
    let asked = resumes.borrow().len();
    let second = drive_with(
        &server,
        &client,
        client.tx_ref(second_tx).all_prepared(&messages_query),
    )
    .unwrap();
    client.abandon_transaction_handle(second_tx).unwrap();
    assert_eq!(resumes.borrow()[asked..], [true], "it asks to resume");
    assert_eq!(
        bodies(&second),
        [
            (id(3, 0), "m0".to_owned()),
            (id(3, 2), "m2".to_owned()),
            (id(3, 4), "m4".to_owned())
        ],
        "the result a fresh snapshot read returns"
    );
}

/// Alice holds a window and is away for `changes` changes: the first
/// message of her window is deleted, she writes one herself, and the rest
/// are other people's messages and memberships. Her window ends on the
/// server's, with `shipped_rows` sent.
fn a_window_returns_after(changes: u32, shipped_rows: usize) {
    let server = seeded(20);
    let client = open(1, alice());
    let (upstream, _) = reconnect(&server, &client);
    let query = window(0, 10);
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    let held = window_ids(&client, &query, None);
    assert_eq!(held.len(), 10);
    assert!(client.detach_connection(&upstream));

    block_on(server.delete("messages", held[0], Default::default())).unwrap();
    let as_system = |row| jazz::db::InsertOptions {
        row_id: Some(row),
        identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
        ..Default::default()
    };
    for n in 2..changes {
        let room = ("room", Value::Uuid(id(1, 1).0));
        let (table, row, last) = if n % 2 == 0 {
            ("messages", id(3, 10_000 + n), ("body", "hello"))
        } else {
            ("memberships", id(2, 10_000 + n), ("member", "bob"))
        };
        let values = cells(&[room, (last.0, Value::String(last.1.into()))]);
        block_on(server.insert(table, values, as_system(row))).unwrap();
    }
    let own = block_on(client.insert(
        "messages",
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String("a".into())),
        ]),
        Default::default(),
    ))
    .unwrap()
    .row_uuid();
    assert_eq!(window_ids(&client, &query, None)[0], own);

    let (_upstream, shipped) = reconnect(&server, &client);
    pump(&server, &client);
    let now = window_ids(&client, &query, None);
    assert_eq!(now, window_ids(&server, &query, Some(alice())));
    assert_eq!(now[0], own, "her own message stays");
    assert!(!now.contains(&held[0]), "the deleted message left");
    assert_eq!(*shipped.borrow(), shipped_rows);
}

/// Up to 5,000 changes, a returning window is sent only what changed in it.
#[test]
fn a_window_returning_within_the_limit_is_sent_its_changes() {
    a_window_returns_after(5_000, 2);
}

/// Past 5,000 changes, a returning window is sent whole.
#[test]
fn a_window_returning_past_the_limit_is_sent_whole() {
    a_window_returns_after(5_001, 10);
}

/// Write `count` messages of other people to room 1, away from Alice's room.
fn write_elsewhere(server: &Db, count: u32) {
    for n in 0..count {
        let values = cells(&[
            ("room", Value::Uuid(id(1, 1).0)),
            ("body", Value::String("hello".into())),
        ]);
        let options = jazz::db::InsertOptions {
            row_id: Some(id(3, 20_000 + n)),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        };
        block_on(server.insert("messages", values, options)).unwrap();
    }
}

/// A tab of Alice's, connected to her `device`, which stays connected to it.
fn tab_over(device: &Db) -> Db {
    let tab = open(4, alice());
    block_on(tab.set_non_durable_client());
    let _ = reconnect(device, &tab);
    tab
}

/// Exchange everything between the server, the device and its tab, if any.
fn settle_through(server: &Db, device: &Db, tab: Option<&Db>) {
    for _ in 0..4 {
        pump(server, device);
        if let Some(tab) = tab {
            pump(device, tab);
        }
    }
}

/// Delete message `row`.
fn delete_message(server: &Db, row: RowUuid) {
    block_on(server.delete("messages", row, Default::default())).unwrap();
}

/// Alice holds a window. While she is away `leave` takes one of its messages
/// out, one stays, and newer messages fill the window. Sent whole, the window
/// and her device match the server. With `tab`, she reads in a tab that stays
/// connected to her device.
fn a_window_comes_back_whole(tab: bool, leave: fn(&Db, RowUuid)) {
    let server = seeded(20);
    let device = open(1, alice());
    let (upstream, _) = reconnect(&server, &device);
    let tab = tab.then(|| tab_over(&device));
    let client = tab.as_ref().unwrap_or(&device);
    let settle = || settle_through(&server, &device, tab.as_ref());
    let query = window(0, 5);
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    settle();
    let held = window_ids(client, &query, None);
    assert_eq!(held.len(), 5);
    assert!(device.detach_connection(&upstream));

    leave(&server, held[0]);
    for n in 0..5 {
        let values = cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String(format!("a{n}"))),
        ]);
        block_on(server.insert("messages", values, Default::default())).unwrap();
    }
    write_elsewhere(&server, 5_000);

    let _upstream = reconnect(&server, &device);
    settle();
    assert_eq!(
        window_ids(client, &query, None),
        window_ids(&server, &query, Some(alice()))
    );
    let (local, listed) = (ids(&device, None), ids(&server, Some(alice())));
    assert!(local.iter().all(|row| listed.contains(row)));
    assert!(local.contains(&held[1]), "a message below the window stays");
}

#[test]
fn a_window_sent_whole_leaves_the_messages_the_server_lists() {
    a_window_comes_back_whole(false, delete_message);
}

#[test]
fn a_window_sent_whole_leaves_a_tab_the_messages_the_server_lists() {
    a_window_comes_back_whole(true, delete_message);
}

/// Alice lists rooms, each with its messages; one arrives while the list is
/// open. While she is away `leave` takes it out. The list comes back whole,
/// to the same app or, with `reopened`, to one started again: her device then
/// has the messages the server lists. With `tab`, she reads in a tab that
/// stays connected to her device.
fn rooms_come_back_whole(tab: bool, reopened: bool, leave: fn(&Db, RowUuid)) {
    let dir = tempfile::tempdir().unwrap();
    let start = || {
        let node = NodeUuid::from_bytes([1; 16]);
        let author = alice();
        let config = DbConfig::new(schema(), DbIdentity { node, author });
        let path = dir.path().join("device.sqlite");
        block_on(Db::open_at(config, &path, Default::default())).unwrap()
    };
    let server = seeded(5);
    let mut device = start();
    let (upstream, _) = reconnect(&server, &device);
    let mut tabs = tab.then(|| tab_over(&device));
    let messages = jazz::query::ArraySubquery::new("messages", "messages", "room", "id");
    let rooms = Query::from("rooms").array_subquery(messages);
    let list = |db: &Db| {
        let prepared = db.prepare_query(&rooms).unwrap();
        block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap()
    };
    let mut stream = Some(list(tabs.as_ref().unwrap_or(&device)));
    settle_through(&server, &device, tabs.as_ref());
    let message = |body: &str| {
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String(body.into())),
        ])
    };
    let late = block_on(server.insert("messages", message("late"), Default::default()));
    let late = late.unwrap().row_uuid();
    settle_through(&server, &device, tabs.as_ref());
    assert!(ids(&device, None).contains(&late));
    assert!(device.detach_connection(&upstream));

    leave(&server, late);
    write_elsewhere(&server, 5_000);
    if reopened {
        drop((stream.take(), tabs.take()));
        block_on(device.close()).unwrap();
        drop(device);
        device = start();
        tabs = tab.then(|| tab_over(&device));
    }
    let _upstream = reconnect(&server, &device);
    let client = tabs.as_ref().unwrap_or(&device);
    let _stream = stream.or_else(|| Some(list(client)));
    settle_through(&server, &device, tabs.as_ref());
    let listed = ids(&server, Some(alice()));
    assert_eq!(listed.len(), 5);
    assert_eq!(ids(&device, None), listed);
    assert_eq!(ids(client, None), listed);
}

#[test]
fn rooms_sent_whole_have_the_messages_the_server_lists() {
    rooms_come_back_whole(false, false, delete_message);
    rooms_come_back_whole(true, false, delete_message);
}

#[test]
fn rooms_sent_whole_to_a_started_app_have_the_messages_the_server_lists() {
    rooms_come_back_whole(false, true, delete_message);
    rooms_come_back_whole(true, true, delete_message);
}

/// The main branch's copies of documents.
fn main_copies() -> jazz::db::WriteTarget {
    let branch = [("branch", Value::Uuid(id(9, 0).0))];
    jazz::db::WriteTarget::BranchView {
        head: jazz::protocol::BranchSelector::new(branch),
        base: None,
    }
}

/// Delete the main copy of document `row`.
fn delete_main_copy(server: &Db, row: RowUuid) {
    let options = jazz::db::DeleteOptions {
        target: main_copies(),
        ..Default::default()
    };
    block_on(server.delete("documents", row, options)).unwrap();
}

/// Alice lists the documents of the main branch, and those of a draft over it.
/// While she is away `leave` takes one main copy out; its draft copy stays.
/// Lists sent whole match the server's. With `tab`, she reads in a tab that
/// stays connected to her device.
fn branch_lists_come_back_whole(tab: bool, leave: fn(&Db, RowUuid)) {
    use jazz::db::{ExactWriteTarget, InsertOptions, UpdateOptions, WriteTarget};
    use jazz::protocol::{BranchSelector, BranchViewBase};

    let member = exists(
        "memberships",
        vec![outer_eq("room", "room"), session_eq("member", &ME)],
    );
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("memberships")
                    .column("room", ColumnType::Text)
                    .column("member", ColumnType::Text)
                    .policies(read_and_allow_all_writes(session_eq("member", &ME))),
            )
            .table(
                TableSchemaBuilder::new("documents")
                    .column("branch", ColumnType::Uuid)
                    .column("room", ColumnType::Text)
                    .column("title", ColumnType::Text)
                    .branch_by("branch")
                    .policies(read_and_allow_all_writes(member)),
            )
            .build(),
    );
    let open = |node, author| {
        let node = NodeUuid::from_bytes([node; 16]);
        let config = DbConfig::new(schema.clone(), DbIdentity { node, author });
        match author == AuthorSubject::SYSTEM {
            true => block_on(Db::open_history_complete(config)).unwrap(),
            false => block_on(Db::open(config)).unwrap(),
        }
    };
    let text = |value: &str| Value::String(value.into());
    let branch = |n| BranchSelector::new([("branch", Value::Uuid(id(9, n).0))]);
    let main = || ReadOpts::default().branch_view(branch(0), None);
    let base = || Some(BranchViewBase::Current(branch(0)));
    let draft = || ReadOpts::default().branch_view(branch(1), base());
    let on = |head, base| WriteTarget::BranchView { head, base };

    let server = open(0, AuthorSubject::SYSTEM);
    let insert = |table: &str, row, values, target| {
        let options = InsertOptions {
            row_id: Some(row),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            target,
            ..Default::default()
        };
        block_on(server.insert(table, values, options)).unwrap();
    };
    let title = |room: &str, title: &str| cells(&[("room", text(room)), ("title", text(title))]);
    let update = |row, values, target| {
        let options = UpdateOptions {
            target,
            ..Default::default()
        };
        block_on(server.update("documents", row, values, options)).unwrap();
    };
    insert(
        "memberships",
        id(2, 0),
        cells(&[("room", text("hers")), ("member", text(&subject()))]),
        ExactWriteTarget::Root,
    );
    for n in 0..3 {
        let main = ExactWriteTarget::Branch(branch(0));
        insert("documents", id(3, n), title("hers", "main"), main);
        let edit = cells(&[("title", text("draft"))]);
        update(id(3, n), edit, on(branch(1), base()));
    }

    let device = open(1, alice());
    let (upstream, _) = reconnect(&server, &device);
    let tab = tab.then(|| {
        let tab = open(4, alice());
        block_on(tab.set_non_durable_client());
        let _ = reconnect(&device, &tab);
        tab
    });
    let client = tab.as_ref().unwrap_or(&device);
    let settle = || settle_through(&server, &device, tab.as_ref());
    let documents = client.prepare_query(&Query::from("documents")).unwrap();
    let _main = block_on(client.subscribe(&documents, main())).unwrap();
    let _draft = block_on(client.subscribe(&documents, draft())).unwrap();
    settle();
    let hers = |view: ReadOpts| {
        let view = ReadOpts {
            tier: ReadTier::LocalOnly,
            ..view
        };
        let mut rows: Vec<RowUuid> = block_on(client.all(&documents, view))
            .unwrap()
            .iter()
            .map(|row| row.row_uuid())
            .collect();
        rows.sort();
        rows
    };
    let all = [id(3, 0), id(3, 1), id(3, 2)];
    assert_eq!((hers(main()), hers(draft())), (all.into(), all.into()));
    assert!(device.detach_connection(&upstream));

    leave(&server, id(3, 0));
    for n in 0..5_000 {
        let main = ExactWriteTarget::Branch(branch(0));
        insert("documents", id(3, 100 + n), title("theirs", "main"), main);
    }

    let _upstream = reconnect(&server, &device);
    settle();
    assert_eq!(hers(main()), [id(3, 1), id(3, 2)]);
    let prepared = server.prepare_query(&Query::from("documents")).unwrap();
    let mut listed: Vec<RowUuid> = block_on(server.all_for_identity(&prepared, draft(), alice()))
        .unwrap()
        .iter()
        .map(|row| row.row_uuid())
        .collect();
    listed.sort();
    assert_eq!(hers(draft()), listed);
}

#[test]
fn branch_lists_sent_whole_match_the_servers() {
    branch_lists_come_back_whole(false, delete_main_copy);
}

#[test]
fn a_tabs_branch_lists_sent_whole_match_the_servers() {
    branch_lists_come_back_whole(true, delete_main_copy);
}

/// When a table got its branch column.
#[derive(Clone, Copy, PartialEq)]
enum Branches {
    Never,
    FromTheStart,
    InALaterVersion,
}

/// Alice lists 20 documents: those of the main branch, and those of a draft
/// over it, if the table has branches. While she is away one is deleted, more
/// than 5,000 other rows of the table are written and, with `restart`, the
/// server is started again from its file. Her lists then match the server's.
/// With `tab`, she reads in a tab that stays connected to her device. Returns
/// how many rows the server sent.
fn documents_return_past_the_limit(branches: Branches, restart: bool, tab: bool) -> usize {
    use jazz::db::{DeleteOptions, ExactWriteTarget, InsertOptions, WriteTarget};
    use jazz::protocol::{BranchSelector, BranchViewBase, LensOp, MigrationLens, TableLens};

    let public = |branched| {
        let table = TableSchemaBuilder::new("documents").column("title", ColumnType::Text);
        let table = match branched {
            true => table
                .column_with_default(
                    "branch",
                    ColumnType::Text,
                    jazz::tools::Value::Text("main".into()),
                )
                .branch_by("branch"),
            false => table,
        };
        let table = table.policies(allow_all_policies());
        SchemaBuilder::new().table(table).build()
    };
    let schema = |branched| compile_schema(&public(branched));
    let branched = branches != Branches::Never;
    let config = |node, author, schema| {
        let node = NodeUuid::from_bytes([node; 16]);
        DbConfig::new(schema, DbIdentity { node, author })
    };
    // The later version's migration: the documents so far are main's.
    let added = || {
        let (first, later) = (schema(false), schema(true));
        let documents = TableLens {
            source_table: "documents".into(),
            target_table: "documents".into(),
            ops: vec![LensOp::AddColumn {
                column: "branch".into(),
                default: Value::String("main".into()),
            }],
        };
        MigrationLens::new(first.version_id(), later.version_id(), vec![documents]).unwrap()
    };
    let later = branches == Branches::InALaterVersion;
    let dir = tempfile::tempdir().unwrap();
    let start = || {
        let first = schema(branches == Branches::FromTheStart);
        let config = config(0, AuthorSubject::SYSTEM, first);
        let path = dir.path().join("server.sqlite");
        let server = block_on(Db::open_at(config, &path, Default::default())).unwrap();
        block_on(server.set_authority()).unwrap();
        server
    };
    let branch = |name: &str| BranchSelector::new([("branch", Value::String(name.into()))]);
    let base = || Some(BranchViewBase::Current(branch("main")));
    let views = || match branched {
        true => vec![
            ReadOpts::default().branch_view(branch("main"), None),
            ReadOpts::default().branch_view(branch("draft"), base()),
        ],
        false => vec![ReadOpts::default()],
    };

    let mut server = start();
    if later {
        block_on(server.admit_schema_with_lenses(schema(true), &[added()])).unwrap();
    }
    let app = block_on(server.register_schema_view(schema(branched))).unwrap();
    let write = |n, title: &str| {
        let options = InsertOptions {
            row_id: Some(id(3, n)),
            target: match branched {
                true => ExactWriteTarget::Branch(branch("main")),
                false => ExactWriteTarget::Root,
            },
            ..Default::default()
        };
        let values = cells(&[("title", Value::String(title.into()))]);
        block_on(app.insert("documents", values, options)).unwrap();
    };
    for n in 0..20 {
        write(n, "hers");
    }

    let open = |node| {
        let config = config(node, alice(), schema(branched));
        let config = match later {
            true => config.with_migrations(vec![schema(false)], vec![added()]),
            false => config,
        };
        block_on(Db::open(config)).unwrap()
    };
    let device = open(1);
    let connect = |server: &Db| {
        let bundle = block_on(server.publish_bundle(&public(branched))).unwrap();
        let (client_side, server_side, shipped) = pipe();
        let upstream = block_on(device.connect_upstream(client_side));
        let accepted = server.accept_pinned_subscriber(server_side, alice(), None, Some(bundle));
        block_on(accepted).unwrap();
        (upstream, shipped)
    };
    let (upstream, _) = connect(&server);
    let tab = tab.then(|| {
        let tab = open(4);
        block_on(tab.set_non_durable_client());
        let _ = reconnect(&device, &tab);
        tab
    });
    let client = tab.as_ref().unwrap_or(&device);
    let query = Query::from("documents").filter(eq(col("title"), lit("hers")));
    let documents = client.prepare_query(&query).unwrap();
    let subscribe = |view| block_on(client.subscribe(&documents, view)).unwrap();
    let _streams: Vec<_> = views().into_iter().map(subscribe).collect();
    settle_through(&server, &device, tab.as_ref());
    let listed = |view: ReadOpts| {
        let tier = ReadTier::LocalOnly;
        let rows = block_on(client.all(&documents, ReadOpts { tier, ..view })).unwrap();
        let mut rows: Vec<_> = rows.iter().map(|row| row.row_uuid()).collect();
        rows.sort();
        rows
    };
    let all: Vec<_> = (0..20).map(|n| id(3, n)).collect();
    for view in views() {
        assert_eq!(listed(view), all);
    }
    assert!(device.detach_connection(&upstream));

    let target = match branched {
        true => WriteTarget::BranchView {
            head: branch("main"),
            base: None,
        },
        false => WriteTarget::Root,
    };
    let options = DeleteOptions {
        target,
        ..Default::default()
    };
    block_on(app.delete("documents", id(3, 0), options)).unwrap();
    for n in 0..5_000 {
        write(100 + n, "other");
    }
    drop(app);
    if restart {
        block_on(server.close()).unwrap();
        drop(server);
        server = start();
    }

    let (_upstream, shipped) = connect(&server);
    settle_through(&server, &device, tab.as_ref());
    for view in views() {
        assert_eq!(listed(view), all[1..]);
    }
    let shipped = *shipped.borrow();
    shipped
}

/// Lists over branches are sent what changed in them, here one deletion.
#[test]
fn branch_lists_past_the_limit_are_sent_their_changes() {
    for restart in [false, true] {
        for tab in [false, true] {
            let sent = documents_return_past_the_limit(Branches::FromTheStart, restart, tab);
            assert_eq!(sent, 1, "restart {restart}, tab {tab}");
        }
    }
}

/// So are lists over a table a later version of the app gave branches.
#[test]
fn later_branch_lists_past_the_limit_are_sent_their_changes() {
    for restart in [false, true] {
        for tab in [false, true] {
            let sent = documents_return_past_the_limit(Branches::InALaterVersion, restart, tab);
            assert_eq!(sent, 1, "restart {restart}, tab {tab}");
        }
    }
}

/// A list over a table without branches is sent whole.
#[test]
fn a_plain_list_past_the_limit_is_sent_whole_by_a_restarted_server() {
    for restart in [false, true] {
        let sent = documents_return_past_the_limit(Branches::Never, restart, false);
        assert_eq!(sent, 19, "restart {restart}");
    }
}

/// Alice's tab lists her room's messages. It comes back to a relay that has
/// none of them and no server yet: the list stays as it was, and keeps the
/// messages the server has once the relay reaches it.
#[test]
fn a_tab_keeps_its_list_from_a_relay_without_a_server() {
    let server = seeded(3);
    let client = open(1, alice());
    block_on(client.set_non_durable_client());
    let (upstream, _) = reconnect(&server, &client);
    let messages = client.prepare_query(&Query::from("messages")).unwrap();
    let _stream = block_on(client.subscribe(&messages, ReadOpts::default())).unwrap();
    pump(&server, &client);
    let held = ids(&client, None);
    assert_eq!(held.len(), 3);
    assert!(client.detach_connection(&upstream));

    let relay = open(2, alice());
    block_on(relay.set_remote_link_hint(jazz::db::RemoteLinkHint::Failed));
    let _to_relay = reconnect(&relay, &client);
    pump(&relay, &client);
    assert_eq!(ids(&client, None), held);

    let _to_server = reconnect(&server, &relay);
    block_on(relay.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
    for _ in 0..3 {
        pump(&relay, &client);
        pump(&server, &relay);
    }
    pump(&relay, &client);
    assert_eq!(ids(&client, None), ids(&server, Some(alice())));
}

/// A connection that loses the commits its client sends.
struct LosesCommits(Box<dyn Transport>);

impl Transport for LosesCommits {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        match message {
            SyncMessage::Commit { .. } => Ok(()),
            message => self.0.send(message),
        }
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.0.try_recv()
    }
}

/// Every message `db` stores, with its body.
fn stored_bodies(db: &Db) -> BTreeMap<RowUuid, String> {
    let prepared = db.prepare_query(&Query::from("messages")).unwrap();
    let local = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..ReadOpts::default()
    };
    let rows = block_on(db.all(&prepared, local)).unwrap();
    bodies(&rows).into_iter().collect()
}

/// While away Alice edits a message out of her window and writes another, and
/// newer messages fill it. Her window comes back whole before the server has
/// her writes: both stay as she wrote them, then and once it has them.
#[test]
fn a_window_sent_whole_keeps_writes_the_server_lacks() {
    let server = seeded(20);
    let client = open(1, alice());
    let (upstream, _) = reconnect(&server, &client);
    let query = window(0, 5);
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    let held = window_ids(&client, &query, None);
    assert!(client.detach_connection(&upstream));

    let edit = cells(&[("body", Value::String("z edited".into()))]);
    block_on(client.update("messages", held[0], edit, Default::default())).unwrap();
    let message = |body: String| {
        cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String(body)),
        ])
    };
    let own = message("z written".into());
    let own = block_on(client.insert("messages", own, Default::default())).unwrap();
    let own = own.row_uuid();
    for n in 0..5 {
        let newer = message(format!("a{n}"));
        block_on(server.insert("messages", newer, Default::default())).unwrap();
    }
    write_elsewhere(&server, 5_000);

    let check = |when: &str| {
        let bodies = stored_bodies(&client);
        assert_eq!(bodies[&held[0]], "z edited", "{when}");
        assert_eq!(bodies[&own], "z written", "{when}");
        assert_eq!(bodies[&held[1]], "m10", "{when}: an unedited message");
    };
    let (client_side, server_side, _) = pipe();
    let lossy = block_on(client.connect_upstream(Box::new(LosesCommits(client_side))));
    server.accept_subscriber(server_side, alice()).unwrap();
    for _ in 0..3 {
        pump(&server, &client);
        check("before the server has her writes");
    }
    let newest = window_ids(&server, &query, Some(alice()));
    assert_eq!(window_ids(&client, &query, None), newest);
    assert!(client.detach_connection(&lossy));

    let _upstream = reconnect(&server, &client);
    pump(&server, &client);
    check("once the server has them");
    assert!(ids(&server, Some(alice())).contains(&own));
}

/// Alice's tab reads through a relay: its window slides on while the tab is
/// away. The tab comes back to a new relay, whose store never had the older
/// messages. It keeps them, whether that relay reaches the server or not.
#[test]
fn a_tab_keeps_messages_its_relay_never_had() {
    let server = seeded(20);
    let relay = open(2, alice());
    let to_server = reconnect(&server, &relay);
    let tab = open(1, alice());
    block_on(tab.set_non_durable_client());
    let (to_relay, _) = reconnect(&relay, &tab);
    let query = window(0, 5);
    let prepared = tab.prepare_query(&query).unwrap();
    let _stream = block_on(tab.subscribe(&prepared, ReadOpts::default())).unwrap();
    let settle = |relay: &Db| {
        for _ in 0..4 {
            pump(relay, &tab);
            pump(&server, relay);
        }
        pump(relay, &tab);
    };
    settle(&relay);
    let held = window_ids(&tab, &query, None);
    assert_eq!(held.len(), 5);
    assert!(tab.detach_connection(&to_relay));
    drop((to_server, relay));
    for n in 0..5 {
        let newer = cells(&[
            ("room", Value::Uuid(id(1, 0).0)),
            ("body", Value::String(format!("a{n}"))),
        ]);
        block_on(server.insert("messages", newer, Default::default())).unwrap();
    }

    let relay = open(3, alice());
    let (to_server, _) = reconnect(&server, &relay);
    let _to_relay = reconnect(&relay, &tab);
    settle(&relay);
    let newest = window_ids(&server, &query, Some(alice()));
    assert_eq!(window_ids(&tab, &query, None), newest);
    let kept = |when: &str| {
        let local = ids(&tab, None);
        assert!(held.iter().all(|row| local.contains(row)), "{when}");
    };
    kept("the relay reaches the server");
    assert!(relay.detach_connection(&to_server));
    pump(&relay, &tab);
    kept("the relay lost the server");
}

/// An app may name a table `past`: messages read through it still resume.
#[test]
fn a_read_through_a_table_named_past_resumes() {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("past")
                    .column("room", ColumnType::Text)
                    .column("member", ColumnType::Text)
                    .policies(read_and_allow_all_writes(session_eq("member", &ME))),
            )
            .table(
                TableSchemaBuilder::new("messages")
                    .column("room", ColumnType::Text)
                    .policies(read_and_allow_all_writes(exists(
                        "past",
                        vec![outer_eq("room", "room"), session_eq("member", &ME)],
                    ))),
            )
            .build(),
    );
    let open = |node: u8, author| {
        let node = NodeUuid::from_bytes([node; 16]);
        DbConfig::new(schema.clone(), DbIdentity { node, author })
    };
    let server = block_on(Db::open_history_complete(open(0, AuthorSubject::SYSTEM))).unwrap();
    let client = block_on(Db::open(open(1, alice()))).unwrap();
    let text = |value: &str| Value::String(value.into());
    let insert = |table: &str, values| {
        let identity = jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM);
        let options = jazz::db::InsertOptions {
            identity,
            ..Default::default()
        };
        block_on(server.insert(table, values, options)).unwrap();
    };
    insert(
        "past",
        cells(&[("room", text("a")), ("member", text(&subject()))]),
    );
    for _ in 0..5 {
        insert("messages", cells(&[("room", text("a"))]));
    }
    let (upstream, _) = reconnect(&server, &client);
    let messages = client.prepare_query(&Query::from("messages")).unwrap();
    let _stream = block_on(client.subscribe(&messages, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, None).len(), 5);
    assert!(client.detach_connection(&upstream));

    insert(
        "past",
        cells(&[("room", text("b")), ("member", text("bob"))]),
    );
    insert("messages", cells(&[("room", text("a"))]));
    let (_upstream, shipped) = reconnect(&server, &client);
    assert_eq!(ids(&client, None).len(), 6);
    assert!(*shipped.borrow() < 5, "the messages she holds stay unsent");
}
