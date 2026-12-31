//! A sorted read with a limit, repeated after rows it showed are gone from
//! the store, history and all: the rows below move up.

use crate::common;

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use common::{allow_all_policies, compile_schema};
use jazz::db::{
    Db, DbConfig, DbIdentity, InsertOptions, ReadOpts, ReadTier, SerializedReadResult, SyncMessage,
    Transport, TransportError, Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{OrderDirection, Query};
use jazz::records::Value;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

type Queue = Rc<RefCell<VecDeque<SyncMessage>>>;

struct Pipe {
    out: Queue,
    inbound: Queue,
    /// The rows sent through it.
    rows: Rc<Cell<usize>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if let SyncMessage::Rows { images, .. } = &message {
            self.rows.set(self.rows.get() + images.len());
        }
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

fn open(node: u8, author: AuthorSubject) -> Db {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("tasks")
                    .column("list", ColumnType::Text)
                    .column("rank", ColumnType::Integer)
                    .policies(allow_all_policies()),
            )
            .build(),
    );
    let node = NodeUuid::from_bytes([node; 16]);
    block_on(Db::open(DbConfig::new(schema, DbIdentity { node, author }))).unwrap()
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

struct Net {
    server: Db,
    client: Db,
    upstream: Upstream,
    /// The rows the server sent.
    sent: Rc<Cell<usize>>,
}

impl Net {
    /// A server with six tasks of one list, ranked 1 to 6, and Alice's
    /// client connected to it.
    fn new() -> Self {
        let server = open(1, AuthorSubject::SYSTEM);
        block_on(server.set_authority()).unwrap();
        for n in 1..=6 {
            let cells = [
                ("list".to_owned(), Value::String("today".into())),
                ("rank".to_owned(), Value::I32(n.into())),
            ];
            let options = InsertOptions {
                row_id: Some(row(n)),
                ..Default::default()
            };
            block_on(server.insert("tasks", cells.into(), options)).unwrap();
        }
        let client = open(2, AuthorSubject::for_test_bytes([0xa1; 16]));
        let sent = Rc::default();
        let upstream = connect(&server, &client, &sent);
        let net = Net {
            server,
            client,
            upstream,
            sent,
        };
        net.pump();
        net
    }

    fn pump(&self) {
        for _ in 0..6 {
            block_on(self.client.tick()).unwrap();
            block_on(self.server.tick()).unwrap();
        }
    }

    fn reconnect(&mut self) {
        self.client.detach_connection(&self.upstream);
        self.upstream = connect(&self.server, &self.client, &self.sent);
        self.pump();
    }

    /// The ranks Alice's one-time read answers with.
    fn read(&self, query: &Query) -> Vec<i32> {
        let query = postcard::to_allocvec(query).unwrap();
        let opts = ReadOpts {
            tier: ReadTier::Remote,
            ..ReadOpts::default()
        };
        let mut read = std::pin::pin!(
            self.client
                .all_serialized_query(&query, opts, None, None, None)
        );
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..100 {
            if let Poll::Ready(rows) = read.as_mut().poll(&mut cx) {
                let SerializedReadResult::Rows(rows) = rows.unwrap() else {
                    panic!("a plain read answers with rows");
                };
                return ranks(rows.iter());
            }
            self.pump();
        }
        panic!("the read is not answered");
    }

    /// The ranks a new live read of Alice's shows once it is answered.
    fn live(&self, query: &Query) -> Vec<i32> {
        let prepared = self.client.prepare_query(query).unwrap();
        let opts = ReadOpts {
            tier: ReadTier::Remote,
            ..ReadOpts::default()
        };
        let _live = block_on(self.client.subscribe(&prepared, opts.clone())).unwrap();
        self.pump();
        let opts = ReadOpts {
            tier: ReadTier::LocalOnly,
            ..opts
        };
        ranks(block_on(self.client.all(&prepared, opts)).unwrap().iter())
    }

    /// The ranks a live read Alice opened before shows after rows 1 and 2
    /// left while she was offline.
    fn live_offline(&mut self, query: &Query, how: &str) -> Vec<i32> {
        let prepared = self.client.prepare_query(query).unwrap();
        let opts = |tier| ReadOpts {
            tier,
            ..ReadOpts::default()
        };
        let _live = block_on(self.client.subscribe(&prepared, opts(ReadTier::Remote))).unwrap();
        self.pump();
        self.client.detach_connection(&self.upstream);
        self.remove(how);
        self.upstream = connect(&self.server, &self.client, &self.sent);
        self.pump();
        let shown = block_on(self.client.all(&prepared, opts(ReadTier::LocalOnly))).unwrap();
        ranks(shown.iter())
    }

    /// Rows 1 and 2 leave: erased, or moved to another list and their
    /// history truncated.
    fn remove(&self, how: &str) {
        let rows = [row(1), row(2)];
        if how == "moved" {
            for id in rows {
                let cells = [("list".to_owned(), Value::String("later".into()))];
                block_on(
                    self.server
                        .update("tasks", id, cells.into(), Default::default()),
                )
                .unwrap();
            }
            self.pump();
            block_on(self.server.truncate_history("tasks", &rows)).unwrap();
        } else {
            block_on(self.server.erase_rows("tasks", &rows)).unwrap();
        }
        self.pump();
    }
}

fn connect(server: &Db, client: &Db, sent: &Rc<Cell<usize>>) -> Upstream {
    let (up, down) = (Queue::default(), Queue::default());
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        rows: Rc::default(),
    })));
    let session = Pipe {
        out: down,
        inbound: up,
        rows: sent.clone(),
    };
    let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
    block_on(server.accept_subscriber(Box::new(session), alice)).unwrap();
    upstream
}

fn ranks<'r>(rows: impl Iterator<Item = &'r jazz::db::CurrentRow>) -> Vec<i32> {
    rows.map(|row| match row.cell("rank") {
        Some(Value::I32(rank)) => rank,
        other => panic!("no rank: {other:?}"),
    })
    .collect()
}

fn tasks() -> Query {
    use jazz::query::{col, eq, lit};
    Query::from("tasks")
        .filter(eq(col("list"), lit(Value::String("today".into()))))
        .order_by("rank", OrderDirection::Asc)
}

/// Alice reads the first two tasks. After they are gone, her next read, a
/// new live read, a read after a reconnect and a live read that was offline
/// meanwhile show the next two, at an offset as well, and a read without a
/// limit shows the four left.
#[test]
fn the_rows_below_move_up_in_a_repeated_read_with_a_limit() {
    let reads = [
        ("limit", tasks().limit(2), vec![1, 2], vec![3, 4]),
        ("offset", tasks().limit(2).offset(1), vec![2, 3], vec![4, 5]),
        (
            "no limit",
            tasks(),
            vec![1, 2, 3, 4, 5, 6],
            vec![3, 4, 5, 6],
        ),
    ];
    for (name, query, before, after) in &reads {
        for how in ["erased", "moved"] {
            for then in ["read", "live", "reconnect", "offline"] {
                let mut net = Net::new();
                assert_eq!(net.read(query), *before);
                if then != "offline" {
                    net.remove(how);
                }
                let shown = match then {
                    "live" => net.live(query),
                    "offline" => net.live_offline(query, how),
                    "reconnect" => {
                        net.reconnect();
                        net.read(query)
                    }
                    _ => net.read(query),
                };
                assert_eq!(shown, *after, "{name}, {how}, {then}");
                assert_eq!(net.read(query), *after, "{name}, {how}, {then}, again");
            }
        }
    }
}

/// A task's history is truncated once. Alice's next read is answered in full;
/// the ones after it ship only what changed, though the task is edited again.
#[test]
fn a_window_is_answered_in_full_once_after_a_truncation() {
    let net = Net::new();
    let query = tasks().limit(4);
    let edit = |n: u8, rank: i32| {
        let cells = [("rank".to_owned(), Value::I32(rank))];
        let options = Default::default();
        block_on(net.server.update("tasks", row(n), cells.into(), options)).unwrap();
        net.pump();
    };
    let shipped = |expected: Vec<i32>| {
        net.sent.set(0);
        assert_eq!(net.read(&query), expected);
        net.sent.get()
    };
    shipped(vec![1, 2, 3, 4]);
    edit(1, 0);
    block_on(net.server.truncate_history("tasks", &[row(1)])).unwrap();
    assert_eq!(shipped(vec![0, 2, 3, 4]), 4);
    assert_eq!(shipped(vec![0, 2, 3, 4]), 0);
    edit(1, -1);
    assert_eq!(shipped(vec![-1, 2, 3, 4]), 1);
}
