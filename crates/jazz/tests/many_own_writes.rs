//! Reads at a snapshot on a client that holds many writes of its own the
//! server has not confirmed. The snapshot names each of them.

use crate::common;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::db::{
    Db, DbConfig, DbIdentity, ErrorCode, InsertOptions, ReadOpts, SyncMessage, Transport,
    TransportError, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};

use common::{allow_all_policies, compile_schema};

type Queue = Rc<RefCell<VecDeque<SyncMessage>>>;

/// One end of the link, which takes in at most `allowance` messages.
struct End {
    out: Queue,
    inbox: Queue,
    allowance: Rc<Cell<usize>>,
}

impl Transport for End {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        if self.allowance.get() == 0 {
            return None;
        }
        let message = self.inbox.borrow_mut().pop_front()?;
        self.allowance.set(self.allowance.get() - 1);
        Some(message)
    }
}

fn open(node: u8, author: AuthorSubject) -> Db {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("docs")
                    .column("title", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    );
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author,
    };
    block_on(Db::open(DbConfig::new(schema, identity))).unwrap()
}

fn title(text: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("title".to_owned(), Value::String(text.to_owned()))])
}

fn insert(db: &Db, text: &str) -> RowUuid {
    block_on(db.insert("docs", title(text), InsertOptions::default()))
        .unwrap()
        .row_uuid()
}

/// Alice edits offline, then opens a serializable transaction. It reads all
/// of her unsent writes, however many there are, and commits once she is
/// back online. A row someone else changes after its first read still reads
/// as it was, and its commit is refused. An SQL condition nested one level
/// per write would exceed SQLite's expression depth limit of 1000, and a
/// parameter per write the 100 a Durable Object allows.
///
/// ```text
/// alice ──N inserts──✗ (offline)
///   └─ begin serializable ─ read: N + 1 rows ─ insert ─ commit ──online──► server: N + 2
/// ```
#[test]
fn a_transaction_reads_beside_any_number_of_unsent_writes() {
    for (writes, conflict) in [
        (1, false),
        (16, true),
        (17, true),
        (40, false),
        (1_100, true),
        (1_100, false),
    ] {
        let alice_id = AuthorSubject::for_test_bytes([1; 16]);
        let server = open(0, AuthorSubject::SYSTEM);
        let alice = open(1, alice_id);
        let (up, down): (Queue, Queue) = Default::default();
        let online = Rc::new(Cell::new(usize::MAX));
        let _upstream = block_on(alice.connect_upstream(Box::new(End {
            out: up.clone(),
            inbox: down.clone(),
            allowance: online.clone(),
        })));
        block_on(server.accept_subscriber(
            Box::new(End {
                out: down,
                inbox: up,
                allowance: online.clone(),
            }),
            alice_id,
        ))
        .unwrap();
        let turn = || {
            block_on(alice.tick()).unwrap();
            block_on(server.tick()).unwrap();
        };
        let shared = insert(&server, "shared");
        let docs = alice.prepare_query(&Query::from("docs")).unwrap();
        let _live = block_on(alice.subscribe(&docs, ReadOpts::default())).unwrap();
        for _ in 0..4 {
            turn();
        }

        online.set(0);
        for n in 0..writes {
            insert(&alice, &format!("offline {n}"));
        }
        let transaction = OpenTransactionId::new();
        block_on(alice.begin_serializable(transaction)).unwrap();
        online.set(usize::MAX);
        // The first read pins the snapshot.
        for changed in [false, conflict] {
            if changed {
                block_on(server.update("docs", shared, title("changed"), Default::default()))
                    .unwrap();
                for _ in 0..4 {
                    turn();
                }
            }
            let seen = drive(alice.tx_ref(transaction).all_prepared(&docs), &turn).unwrap();
            assert_eq!(seen.len(), writes + 1, "{writes} unsent writes");
            let as_it_was = seen.iter().find(|row| row.row_uuid() == shared).unwrap();
            assert_eq!(
                as_it_was.cells().find(|(name, _)| *name == "title"),
                Some(("title", Some(&Value::String("shared".to_owned()))))
            );
        }

        drive(
            alice
                .tx_ref(transaction)
                .insert("docs", title("last"), InsertOptions::default()),
            &turn,
        )
        .unwrap();
        let commit = drive(alice.commit_serializable_handle(transaction), &turn);
        if conflict {
            assert_eq!(commit.unwrap_err().code, ErrorCode::TransactionConflict);
        } else {
            commit.unwrap();
        }
        for _ in 0..8 {
            turn();
        }
        let stored = server.prepare_query(&Query::from("docs")).unwrap();
        assert_eq!(
            block_on(server.read(&stored)).unwrap().len(),
            writes + 2 - usize::from(conflict)
        );
    }
}

/// Run `work`, exchanging messages while it waits.
fn drive<T>(work: impl Future<Output = T>, turn: &dyn Fn()) -> T {
    let mut work = pin!(work);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..1_000 {
        if let Poll::Ready(done) = work.as_mut().poll(&mut context) {
            return done;
        }
        turn();
    }
    panic!("the work never finished");
}
