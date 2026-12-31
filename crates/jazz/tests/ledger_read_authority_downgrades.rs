//! Two ways a direct client's ledger read stops being the authority's
//! answer though the authority answered its first fetch: its answer left
//! out rows it then asked for whole, and it stopped waiting before they
//! arrived; or a continuation fetch (a staged gather's) fell back to the
//! replica.

use crate::common::duplex_transport::duplex;
use crate::common::{allow_all_policies, compile_schema};

use std::cell::Cell;
use std::collections::BTreeMap;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::db::{Db, DbConfig, DbIdentity, RemoteLinkHint, SyncMessage, Transport, block_on};
use jazz::e2ee::LedgerRead;
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{ArraySubquery, ArraySubqueryRequirement, Gather, Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};
use jazz::wire::TransportError;

fn open(node: u8) -> Db {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("projects")
                    .column("status", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("tasks")
                    .column("title", ColumnType::Text)
                    .fk_column("project", "projects")
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("teams")
                    .column("name", ColumnType::Text)
                    .nullable_fk_column("parent_id", "teams")
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("links")
                    .fk_column("from_team", "teams")
                    .fk_column("to_team", "teams")
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("audit")
                    .column("note", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    );
    block_on(Db::open(DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap()
}

/// Counts the one-shot reads alice sends.
struct Count {
    inner: Box<dyn Transport>,
    reads: Rc<Cell<usize>>,
}

impl Transport for Count {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if matches!(message, SyncMessage::Read { .. }) {
            self.reads.set(self.reads.get() + 1);
        }
        self.inner.send(message)
    }
    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inner.try_recv()
    }
}

/// Alice, a client of Bob's authority, over a live link.
fn pair() -> (Db, Db, Rc<Cell<usize>>) {
    let alice = open(1);
    let bob = open(2);
    block_on(bob.set_authority()).unwrap();
    let reads = Rc::new(Cell::new(0));
    let (a, b) = duplex();
    block_on(alice.connect_upstream(Box::new(Count {
        inner: a,
        reads: Rc::clone(&reads),
    })));
    block_on(bob.accept_subscriber(b, AuthorSubject::SYSTEM)).unwrap();
    block_on(alice.set_remote_link_hint(RemoteLinkHint::Live));
    exchange(&alice, &bob);
    (alice, bob, reads)
}

fn exchange(alice: &Db, bob: &Db) {
    for _ in 0..4 {
        block_on(alice.tick()).unwrap();
        block_on(bob.tick()).unwrap();
    }
}

fn drive<T>(alice: &Db, bob: &Db, future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    for _ in 0..100 {
        if let Poll::Ready(value) = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            return value;
        }
        block_on(alice.tick()).unwrap();
        block_on(bob.tick()).unwrap();
    }
    panic!("did not finish")
}

/// Alice holds a task of an open project she wrote. Bob closes the
/// project. Alice's ledger read of the task through its open project is
/// answered with nothing listed: her replica admits the task by its stale
/// project, so the read asks for the rows it left out whole and waits for
/// them. Her link fails before they arrive: the read stops waiting, and its
/// result is not the authority's.
#[test]
fn owed_rows_that_never_arrived_are_not_the_authoritys() {
    for fail in [false, true] {
        let (alice, bob, _) = pair();
        let project = block_on(alice.insert(
            "projects",
            BTreeMap::from([("status".into(), Value::from("open"))]),
            Default::default(),
        ))
        .unwrap()
        .row_uuid();
        let task = block_on(alice.insert(
            "tasks",
            BTreeMap::from([
                ("title".into(), Value::from("t")),
                ("project".into(), Value::Uuid(project.0)),
            ]),
            Default::default(),
        ))
        .unwrap()
        .row_uuid();
        exchange(&alice, &bob);
        block_on(bob.update(
            "projects",
            project,
            BTreeMap::from([("status".into(), Value::from("closed"))]),
            Default::default(),
        ))
        .unwrap();
        exchange(&alice, &bob);

        let query = Query::from("tasks")
            .filter(eq(col("id"), lit(Value::Uuid(task.0))))
            .array_subquery(
                ArraySubquery::new("project", "projects", "id", "project")
                    .filter(eq(col("status"), lit(Value::from("open"))))
                    .requirement(ArraySubqueryRequirement::AtLeastOne),
            );
        let prepared = alice.prepare_query(&query).unwrap();
        let id = OpenTransactionId::new();
        block_on(alice.begin_serializable(id)).unwrap();
        let tx = alice.tx_ref(id);
        let mut read = pin!(tx.ledger_read(&prepared));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(read.as_mut().poll(&mut cx).is_pending());
        // Asked, answered, and the answer received: the left-out rows are
        // asked for whole now.
        block_on(alice.tick()).unwrap();
        block_on(bob.tick()).unwrap();
        block_on(alice.tick()).unwrap();
        assert!(
            read.as_mut().poll(&mut cx).is_pending(),
            "the read waits for the rows it asked for whole"
        );
        let answer: LedgerRead = if fail {
            block_on(alice.set_remote_link_hint(RemoteLinkHint::Failed));
            let mut answer = None;
            for _ in 0..10 {
                if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
                    answer = Some(result.unwrap());
                    break;
                }
                block_on(alice.tick()).unwrap();
            }
            answer.expect("stops waiting once the link failed")
        } else {
            let mut answer = None;
            for _ in 0..20 {
                if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
                    answer = Some(result.unwrap());
                    break;
                }
                block_on(alice.tick()).unwrap();
                block_on(bob.tick()).unwrap();
            }
            answer.expect("answered once the rows arrived")
        };
        alice.abandon_transaction_handle(id).unwrap();
        assert!(answer.rows.is_empty(), "fail={fail}");
        assert_eq!(answer.authority, !fail, "fail={fail}");
    }
}

fn team_id(n: u8) -> RowUuid {
    RowUuid::from_bytes([0x7e, n, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1])
}

fn team(db: &Db, n: u8, name: &str, parent: Option<u8>) {
    block_on(db.insert(
        "teams",
        BTreeMap::from([
            ("name".to_owned(), Value::String(name.to_owned())),
            (
                "parent_id".to_owned(),
                parent.map_or(Value::Nullable(None), |p| Value::Uuid(team_id(p).0)),
            ),
        ]),
        jazz::db::InsertOptions {
            row_id: Some(team_id(n)),
            ..Default::default()
        },
    ))
    .unwrap();
}

/// Alice stages a link from the existing team `leaf` to the existing team
/// `y`, and ledger-reads `leaf` with the teams it links to: the snapshot's
/// answer never listed `y`, so the read fetches a continuation from the
/// staged link. Her link fails before that continuation is answered: its
/// rows are the replica's, and the read is not the authority's.
#[test]
fn a_continuation_that_fell_back_is_not_the_authoritys() {
    for fail in [false, true] {
        let (alice, bob, reads) = pair();
        team(&bob, 1, "leaf", None);
        team(&bob, 2, "y", None);
        exchange(&alice, &bob);
        let id = OpenTransactionId::new();
        block_on(alice.begin_serializable(id)).unwrap();
        let audit = alice.prepare_query(&Query::from("audit")).unwrap();
        drive(&alice, &bob, alice.tx_ref(id).all_prepared(&audit)).unwrap();
        drive(
            &alice,
            &bob,
            alice.tx_ref(id).insert(
                "links",
                BTreeMap::from([
                    ("from_team".to_owned(), Value::Uuid(team_id(1).0)),
                    ("to_team".to_owned(), Value::Uuid(team_id(2).0)),
                ]),
                Default::default(),
            ),
        )
        .unwrap();
        let query = Query::from("teams")
            .filter(eq(col("name"), lit("leaf")))
            .gather(
                Gather::from("links")
                    .where_current("from_team")
                    .hop_to("to_team")
                    .max_depth(10),
            );
        let prepared = alice.prepare_query(&query).unwrap();
        let tx = alice.tx_ref(id);
        let mut read = pin!(tx.ledger_read(&prepared));
        let mut cx = Context::from_waker(Waker::noop());
        let before = reads.get();
        let mut answer = None;
        for _ in 0..40 {
            if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
                answer = Some(result.unwrap());
                break;
            }
            block_on(alice.tick()).unwrap();
            // The continuation is asked: fail before Bob answers it.
            if fail && reads.get() >= before + 2 {
                block_on(alice.set_remote_link_hint(RemoteLinkHint::Failed));
            } else {
                block_on(bob.tick()).unwrap();
            }
        }
        let answer = answer.expect("answered");
        alice.abandon_transaction_handle(id).unwrap();
        assert!(
            reads.get() >= before + 2,
            "fail={fail}: the read fetched a continuation ({} reads)",
            reads.get() - before
        );
        assert_eq!(answer.authority, !fail, "fail={fail}");
    }
}
