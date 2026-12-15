//! Server session lifecycle: a disconnected or failing client releases its
//! session, never stalls the others, and its slot is reused, so churn does
//! not grow the server. Not ported from Jazz.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, ReadOpts, ReadTier, SyncMessage, Transport, TransportError, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use common::{allow_all_policies, compile_schema};

fn schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("messages")
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn user(n: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([n; 16])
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

/// A duplex whose sending side can be made to fail.
struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    broken: Rc<RefCell<bool>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if *self.broken.borrow() {
            return Err(TransportError::Failed("peer gone".into()));
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    /// A broken pipe stopped for good, as a socket whose pump ended.
    fn is_closed(&self) -> bool {
        *self.broken.borrow()
    }
}

/// (client side, server side, break the server's sends)
type PipeEnds = (Box<dyn Transport>, Box<dyn Transport>, Rc<RefCell<bool>>);

fn pipe() -> PipeEnds {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let broken = Rc::new(RefCell::new(false));
    (
        Box::new(Pipe {
            out: up.clone(),
            inbound: down.clone(),
            broken: Rc::new(RefCell::new(false)),
        }),
        Box::new(Pipe {
            out: down,
            inbound: up,
            broken: broken.clone(),
        }),
        broken,
    )
}

/// [`pipe`], with the client's sending side the one that can break.
fn pipe_breaking_upstream() -> PipeEnds {
    let (client_side, server_side, _) = pipe();
    let broken = Rc::new(RefCell::new(false));
    let client_side = Box::new(BreakingSend {
        inner: client_side,
        broken: broken.clone(),
    });
    (client_side, server_side, broken)
}

struct BreakingSend {
    inner: Box<dyn Transport>,
    broken: Rc<RefCell<bool>>,
}

impl Transport for BreakingSend {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if *self.broken.borrow() {
            return Err(TransportError::Failed("websocket pump is closed".into()));
        }
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        if *self.broken.borrow() {
            return None;
        }
        self.inner.try_recv()
    }

    fn is_closed(&self) -> bool {
        *self.broken.borrow()
    }
}

fn pump(server: &Db, clients: &[&Db]) {
    for _ in 0..5 {
        for client in clients {
            block_on(client.tick()).unwrap();
        }
        block_on(server.tick()).unwrap();
    }
    for client in clients {
        block_on(client.tick()).unwrap();
    }
}

fn local(db: &Db) -> usize {
    let prepared = db.prepare_query(&Query::from("messages")).unwrap();
    block_on(db.all(
        &prepared,
        ReadOpts {
            tier: ReadTier::LocalOnly,
            ..ReadOpts::default()
        },
    ))
    .unwrap()
    .len()
}

fn post(server: &Db, n: u32) {
    let mut bytes = [0u8; 16];
    bytes[12..].copy_from_slice(&n.to_be_bytes());
    let cells: BTreeMap<String, Value> =
        [("body".to_owned(), Value::String(format!("m{n}")))].into();
    jazz::db::block_on(server.insert(
        "messages",
        cells,
        jazz::db::InsertOptions {
            row_id: Some(RowUuid::from_bytes(bytes)),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
}

#[test]
fn a_failing_client_is_dropped_without_stalling_the_others() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let bob = open(2, user(2));
    let (a_client, a_server, a_broken) = pipe();
    let (b_client, b_server, _) = pipe();
    let _a = block_on(alice.connect_upstream(a_client));
    let _b = block_on(bob.connect_upstream(b_client));
    server.accept_subscriber(a_server, user(1)).unwrap();
    server.accept_subscriber(b_server, user(2)).unwrap();
    let all = Query::from("messages");
    let _sa = block_on(alice.subscribe(&alice.prepare_query(&all).unwrap(), ReadOpts::default()))
        .unwrap();
    let _sb =
        block_on(bob.subscribe(&bob.prepare_query(&all).unwrap(), ReadOpts::default())).unwrap();
    post(&server, 0);
    pump(&server, &[&alice, &bob]);
    assert_eq!((local(&alice), local(&bob)), (1, 1));

    *a_broken.borrow_mut() = true;
    post(&server, 1);
    pump(&server, &[&alice, &bob]);
    assert_eq!(
        local(&bob),
        2,
        "bob keeps receiving after alice's transport failed"
    );
    assert_eq!(server.open_subscribers(), 1, "alice's session was released");
    post(&server, 2);
    pump(&server, &[&alice, &bob]);
    assert_eq!(local(&bob), 3);
}

#[test]
fn disconnect_releases_the_session_and_reconnect_resumes() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let (client_side, server_side, _) = pipe();
    let upstream = block_on(alice.connect_upstream(client_side));
    let session = server.accept_subscriber(server_side, user(1)).unwrap();
    let prepared = alice.prepare_query(&Query::from("messages")).unwrap();
    let _stream = block_on(alice.subscribe(&prepared, ReadOpts::default())).unwrap();
    post(&server, 0);
    pump(&server, &[&alice]);
    assert_eq!(local(&alice), 1);

    assert!(alice.detach_connection(&upstream));
    server.disconnect_subscriber(session);
    assert_eq!(server.open_subscribers(), 0);
    for n in 1..4 {
        post(&server, n);
    }
    block_on(server.tick()).unwrap();

    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(alice.connect_upstream(client_side));
    let again = server.accept_subscriber(server_side, user(1)).unwrap();
    assert_eq!(again.slot(), session.slot(), "the released slot is reused");
    pump(&server, &[&alice]);
    assert_eq!(local(&alice), 4, "the resumed subscription catches up");
}

/// A client whose upstream closed under a send, before its host saw the
/// link end, loses that link like any other drop: its sync goes on, local
/// reads and writes keep working, and the write reaches the server over the
/// next link.
#[test]
fn a_link_closed_under_a_client_send_is_lost_and_the_client_goes_on() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let closed = Rc::new(RefCell::new(false));
    let client_side = Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        broken: closed.clone(),
    });
    let server_side = Box::new(Pipe {
        out: down,
        inbound: up,
        broken: Rc::new(RefCell::new(false)),
    });
    let upstream = block_on(alice.connect_upstream(client_side));
    let session = server.accept_subscriber(server_side, user(1)).unwrap();
    let prepared = alice.prepare_query(&Query::from("messages")).unwrap();
    let _stream = block_on(alice.subscribe(&prepared, ReadOpts::default())).unwrap();
    post(&server, 0);
    pump(&server, &[&alice]);
    assert_eq!(local(&alice), 1);

    *closed.borrow_mut() = true;
    let cells: BTreeMap<String, Value> = [("body".to_owned(), Value::String("a1".into()))].into();
    block_on(alice.insert("messages", cells, jazz::db::InsertOptions::default())).unwrap();
    block_on(alice.tick()).expect("a closed link is lost, not a failure of the store");
    block_on(alice.tick()).expect("the store goes on without a link");
    assert_eq!(local(&alice), 2);

    // The host sees the link end and connects again.
    alice.detach_connection(&upstream);
    server.disconnect_subscriber(session);
    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(alice.connect_upstream(client_side));
    server.accept_subscriber(server_side, user(1)).unwrap();
    pump(&server, &[&alice]);
    assert_eq!(local(&server), 2, "the write goes up over the next link");
}

/// Churn: 300 clients connect, subscribe, sync and leave while one long
/// lived client stays. The server ends with one session and one slot.
#[test]
fn churn_does_not_grow_the_server() {
    let server = open(0, AuthorSubject::SYSTEM);
    let stay = open(1, user(1));
    let (client_side, server_side, _) = pipe();
    let _keep = block_on(stay.connect_upstream(client_side));
    server.accept_subscriber(server_side, user(1)).unwrap();
    let _s = block_on(stay.subscribe(
        &stay.prepare_query(&Query::from("messages")).unwrap(),
        ReadOpts::default(),
    ))
    .unwrap();
    for n in 0..300u32 {
        let visitor = open(2, user(2 + (n % 50) as u8));
        let (client_side, server_side, _) = pipe();
        let upstream = block_on(visitor.connect_upstream(client_side));
        let session = server
            .accept_subscriber(server_side, user(2 + (n % 50) as u8))
            .unwrap();
        assert_eq!(session.slot(), 1, "every visitor reuses the same slot");
        let _v = block_on(visitor.subscribe(
            &visitor.prepare_query(&Query::from("messages")).unwrap(),
            ReadOpts::default(),
        ))
        .unwrap();
        post(&server, n);
        pump(&server, &[&stay, &visitor]);
        assert_eq!(local(&visitor), n as usize + 1);
        assert!(visitor.detach_connection(&upstream));
        server.disconnect_subscriber(session);
    }
    pump(&server, &[&stay]);
    assert_eq!(local(&stay), 300);
    assert_eq!(server.open_subscribers(), 1);
}

/// A client whose upstream socket closed before it detached the link (the
/// server ended it; the client has not seen that yet) loses the link, not
/// its store: the tick that fails to send succeeds, and what it meant to
/// send goes up over the next link.
#[test]
fn a_send_on_a_closed_upstream_loses_the_link_and_the_next_link_resumes() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let (client_side, server_side, closed) = pipe_breaking_upstream();
    let _upstream = block_on(alice.connect_upstream(client_side));
    let session = server.accept_subscriber(server_side, user(1)).unwrap();
    pump(&server, &[&alice]);

    *closed.borrow_mut() = true;
    let cells: BTreeMap<String, Value> = [(
        "body".to_owned(),
        Value::String("sent on a closed socket".to_owned()),
    )]
    .into();
    block_on(alice.insert("messages", cells, Default::default())).unwrap();
    block_on(alice.tick()).expect("a closed upstream is a lost link, not a failed tick");
    assert_eq!(local(&alice), 1, "local reads go on");
    assert_eq!(local(&server), 0);

    server.disconnect_subscriber(session);
    let (client_side, server_side, _) = pipe();
    let _upstream = block_on(alice.connect_upstream(client_side));
    server.accept_subscriber(server_side, user(1)).unwrap();
    pump(&server, &[&alice]);
    assert_eq!(local(&server), 1, "the write went up over the next link");
}
