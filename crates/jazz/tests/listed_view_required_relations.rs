//! A read's listing judges only the rows its own query decides: an include
//! or relation it requires filters the root, so the cached rows the listing
//! is checked against must meet it too (jazz#6456). Otherwise an empty answer
//! to "tasks whose project is closed" evicts a task whose project is open,
//! and a serializable transaction that read it can no longer write it.
use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;
#[path = "common/duplex_transport.rs"]
mod duplex_transport;
use duplex_transport::duplex;
use jazz::db::{Db, DbConfig, DbIdentity, ReadOpts, ReadTier, RemoteLinkHint, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{ArraySubquery, ArraySubqueryRequirement, Include, Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};
use jazz::tx::DurabilityTier;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

fn open(node: u8) -> Db {
    let schema = common::compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("projects")
                    .column("status", ColumnType::Text)
                    .policies(common::allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("tasks")
                    .column("title", ColumnType::Text)
                    .fk_column("project", "projects")
                    .policies(common::allow_all_policies()),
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

fn drive<T>(dbs: &[&Db], future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    for _ in 0..100 {
        if let Poll::Ready(value) = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            return value;
        }
        for db in dbs {
            block_on(db.tick()).unwrap();
        }
    }
    panic!("operation did not finish")
}

fn exchange(alice: &Db, bob: &Db) {
    for _ in 0..4 {
        block_on(alice.tick()).unwrap();
        block_on(bob.tick()).unwrap();
    }
}

/// Alice, a client of Bob's authority, holding a task of an open project
/// she wrote herself (no read keeps it current).
fn fixture() -> (Db, Db, RowUuid, RowUuid) {
    let alice = open(1);
    let bob = open(2);
    block_on(bob.set_authority()).unwrap();
    let (a, b) = duplex();
    block_on(alice.connect_upstream(a));
    bob.accept_subscriber(b, AuthorSubject::SYSTEM).unwrap();
    block_on(alice.set_remote_link_hint(RemoteLinkHint::Live));
    exchange(&alice, &bob);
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
            ("title".into(), Value::from("before")),
            ("project".into(), Value::Uuid(project.0)),
        ]),
        Default::default(),
    ))
    .unwrap()
    .row_uuid();
    exchange(&alice, &bob);
    (alice, bob, project, task)
}

/// `tasks where id = task`, keeping only those whose project has `status`.
fn with_project(task: RowUuid, status: &str) -> Query {
    Query::from("tasks")
        .filter(eq(col("id"), lit(Value::Uuid(task.0))))
        .array_subquery(
            ArraySubquery::new("project", "projects", "id", "project")
                .filter(eq(col("status"), lit(Value::from(status))))
                .requirement(ArraySubqueryRequirement::AtLeastOne),
        )
}

fn holds(alice: &Db, task: RowUuid) -> bool {
    let query = alice
        .prepare_query(&Query::from("tasks").filter(eq(col("id"), lit(Value::Uuid(task.0)))))
        .unwrap();
    !block_on(alice.all(&query, ReadOpts::default()))
        .unwrap()
        .is_empty()
}

/// The adopter's sequence: read the task through its open project, read it
/// through a closed one (no rows), then update it. The second read is pinned
/// to the snapshot; its empty answer must not evict the task.
#[test]
fn an_empty_pinned_read_through_a_required_relation_keeps_the_root_row() {
    let (alice, bob, _, task) = fixture();
    let id = OpenTransactionId::new();
    block_on(alice.begin_serializable(id)).unwrap();
    let tx = alice.tx_ref(id);
    let open = alice.prepare_query(&with_project(task, "open")).unwrap();
    let closed = alice.prepare_query(&with_project(task, "closed")).unwrap();
    let rows = drive(
        &[&alice, &bob],
        tx.all_prepared_at(&open, false, None, ReadTier::Remote),
    )
    .unwrap();
    assert_eq!(rows.len(), 1, "the task's project is open");
    let rows = drive(
        &[&alice, &bob],
        tx.all_prepared_at(&closed, false, None, ReadTier::Remote),
    )
    .unwrap();
    assert!(rows.is_empty(), "the task's project is not closed");
    assert!(holds(&alice, task), "an empty answer evicted the task");
    drive(
        &[&alice, &bob],
        tx.update(
            "tasks",
            task,
            BTreeMap::from([("title".into(), Value::from("after"))]),
            Default::default(),
        ),
    )
    .expect("the task this transaction read is still observed");
    let receipt = block_on(alice.commit_serializable_handle(id)).unwrap();
    drive(
        &[&alice, &bob],
        alice.wait_for_transaction(receipt.0, DurabilityTier::Global),
    )
    .expect("the transaction commits");
}

/// The same empty answer to a current (unpinned) read keeps the task too.
#[test]
fn an_empty_current_read_through_a_required_relation_keeps_the_root_row() {
    let (alice, bob, _, task) = fixture();
    let id = OpenTransactionId::new();
    block_on(alice.begin_serializable(id)).unwrap();
    let closed = alice.prepare_query(&with_project(task, "closed")).unwrap();
    let rows = drive(
        &[&alice, &bob],
        alice
            .tx_ref(id)
            .all_prepared_at(&closed, false, None, ReadTier::Remote),
    )
    .unwrap();
    assert!(rows.is_empty(), "the task's project is not closed");
    assert!(holds(&alice, task), "an empty answer evicted the task");
}

/// A required include filters the root as well. Alice holds Bob's task but
/// not its project (she read the task alone), and Bob deletes the project:
/// the answer to the task through its required project is empty, as is her
/// own view of it, and the task stays cached.
#[test]
fn an_empty_read_through_a_required_include_keeps_the_root_row() {
    let (alice, bob, _, _) = fixture();
    let project = block_on(bob.insert(
        "projects",
        BTreeMap::from([("status".into(), Value::from("open"))]),
        Default::default(),
    ))
    .unwrap()
    .row_uuid();
    let task = block_on(bob.insert(
        "tasks",
        BTreeMap::from([
            ("title".into(), Value::from("before")),
            ("project".into(), Value::Uuid(project.0)),
        ]),
        Default::default(),
    ))
    .unwrap()
    .row_uuid();
    let by_id = Query::from("tasks").filter(eq(col("id"), lit(Value::Uuid(task.0))));
    let first = OpenTransactionId::new();
    block_on(alice.begin_serializable(first)).unwrap();
    let plain = alice.prepare_query(&by_id).unwrap();
    let rows = drive(
        &[&alice, &bob],
        alice
            .tx_ref(first)
            .all_prepared_at(&plain, false, None, ReadTier::Remote),
    )
    .unwrap();
    assert_eq!(rows.len(), 1, "Alice reads the task alone");
    block_on(alice.commit_serializable_handle(first)).unwrap();
    assert!(holds(&alice, task), "Alice holds the task");

    block_on(bob.delete("projects", project, Default::default())).unwrap();
    exchange(&alice, &bob);
    let id = OpenTransactionId::new();
    block_on(alice.begin_serializable(id)).unwrap();
    let required = alice
        .prepare_query(&by_id.include_with(Include::new("project").require_includes()))
        .unwrap();
    let rows = drive(
        &[&alice, &bob],
        alice
            .tx_ref(id)
            .all_prepared_at(&required, false, None, ReadTier::Remote),
    )
    .unwrap();
    assert!(rows.is_empty(), "the task's project is gone");
    assert!(holds(&alice, task), "an empty answer evicted the task");
}

/// A `Remote` one-shot read reports only rows the answer lists
/// (INV-SYNC-48), through a required relation too: once Bob deletes the
/// task, Alice's read of it through its open project is empty, though her
/// replica still holds the task and its project as she wrote them.
#[test]
fn a_remote_read_through_a_required_relation_leaves_out_a_deleted_root() {
    let (alice, bob, _, task) = fixture();
    block_on(bob.delete("tasks", task, Default::default())).unwrap();
    exchange(&alice, &bob);
    let bytes = postcard::to_allocvec(&with_project(task, "open")).unwrap();
    let rows = match drive(
        &[&alice, &bob],
        alice.all_serialized_query(
            &bytes,
            ReadOpts::for_read_tier(ReadTier::Remote),
            None,
            None,
            None,
        ),
    )
    .unwrap()
    {
        jazz::db::SerializedReadResult::Rows(rows) => rows,
        jazz::db::SerializedReadResult::Relation(relation) => {
            relation.rows[..relation.root_count].to_vec()
        }
    };
    assert!(
        rows.is_empty(),
        "a Remote read reported a task the authority deleted"
    );
}

/// As above, for a tab reading through its worker (a relay): the worker
/// holds the task and its project, Bob deletes the task, and the tab's
/// `Remote` read of it through its open project is empty.
#[test]
fn a_tabs_remote_read_through_a_required_relation_leaves_out_a_deleted_root() {
    let (worker, bob, _, task) = fixture();
    let tab = open(3);
    block_on(tab.set_non_durable_client());
    block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
    let (a, b) = duplex();
    block_on(tab.connect_upstream(a));
    worker.accept_subscriber(b, AuthorSubject::SYSTEM).unwrap();
    let all = [&tab, &worker, &bob];
    let bytes = postcard::to_allocvec(&with_project(task, "open")).unwrap();
    let read = |tab: &Db| match drive(
        &all,
        tab.all_serialized_query(
            &bytes,
            ReadOpts::for_read_tier(ReadTier::Remote),
            None,
            None,
            None,
        ),
    )
    .unwrap()
    {
        jazz::db::SerializedReadResult::Rows(rows) => rows.len(),
        jazz::db::SerializedReadResult::Relation(relation) => relation.root_count,
    };
    assert_eq!(read(&tab), 1, "the tab reads the task through its worker");
    block_on(bob.delete("tasks", task, Default::default())).unwrap();
    for _ in 0..4 {
        for db in all {
            block_on(db.tick()).unwrap();
        }
    }
    assert_eq!(read(&tab), 0, "a tab's Remote read reported a deleted task");
}
