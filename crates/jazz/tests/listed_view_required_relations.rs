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

/// Bob closes the task's project. Alice's replica still holds the project
/// open, so it admits the task through its open project, but the answer
/// lists nothing: her `Remote` read reports nothing (INV-SYNC-48), and her
/// replica keeps the task, which is unchanged.
#[test]
fn a_remote_read_reports_only_listed_rows_over_a_stale_related_row() {
    let (alice, bob, project, task) = fixture();
    block_on(bob.update(
        "projects",
        project,
        BTreeMap::from([("status".into(), Value::from("closed"))]),
        Default::default(),
    ))
    .unwrap();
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
        jazz::db::SerializedReadResult::Rows(rows) => rows.len(),
        jazz::db::SerializedReadResult::Relation(relation) => relation.root_count,
    };
    assert_eq!(rows, 0, "a Remote read reported a row its answer left out");
    assert!(holds(&alice, task), "the unchanged task stays cached");
}

/// The same inside a serializable transaction, as its pinned second read.
#[test]
fn a_pinned_read_reports_only_listed_rows_over_a_stale_related_row() {
    let (alice, bob, project, task) = fixture();
    block_on(bob.update(
        "projects",
        project,
        BTreeMap::from([("status".into(), Value::from("closed"))]),
        Default::default(),
    ))
    .unwrap();
    exchange(&alice, &bob);
    let id = OpenTransactionId::new();
    block_on(alice.begin_serializable(id)).unwrap();
    let tx = alice.tx_ref(id);
    // The first read pins the snapshot without shipping the project.
    let other = Query::from("tasks").filter(eq(col("title"), lit(Value::from("none"))));
    let other = alice.prepare_query(&other).unwrap();
    drive(
        &[&alice, &bob],
        tx.all_prepared_at(&other, false, None, ReadTier::Remote),
    )
    .unwrap();
    let open = alice.prepare_query(&with_project(task, "open")).unwrap();
    let rows = drive(
        &[&alice, &bob],
        tx.all_prepared_at(&open, false, None, ReadTier::Remote),
    )
    .unwrap();
    assert!(
        rows.is_empty(),
        "a pinned read reported a row its answer left out"
    );
}

/// As above, for a tab reading through its worker, which still holds the
/// project open: the tab is served only the rows the authority listed.
#[test]
fn a_tabs_remote_read_reports_only_listed_rows_over_a_stale_related_row() {
    let (worker, bob, project, task) = fixture();
    let tab = open(3);
    block_on(tab.set_non_durable_client());
    block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
    let (a, b) = duplex();
    block_on(tab.connect_upstream(a));
    worker.accept_subscriber(b, AuthorSubject::SYSTEM).unwrap();
    let all = [&tab, &worker, &bob];
    block_on(bob.update(
        "projects",
        project,
        BTreeMap::from([("status".into(), Value::from("closed"))]),
        Default::default(),
    ))
    .unwrap();
    for _ in 0..4 {
        for db in all {
            block_on(db.tick()).unwrap();
        }
    }
    let bytes = postcard::to_allocvec(&with_project(task, "open")).unwrap();
    let rows = match drive(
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
    assert_eq!(
        rows, 0,
        "a tab's Remote read reported a row its answer left out"
    );
}

/// Pins Alice's transaction by a read that ships nothing of the task's.
fn pin(alice: &Db, bob: &Db, tx: &jazz::db::TxRef<'_>) {
    let none = Query::from("projects").filter(eq(
        col("id"),
        lit(Value::Uuid(RowUuid::from_bytes([9; 16]).0)),
    ));
    let none = alice.prepare_query(&none).unwrap();
    drive(
        &[alice, bob],
        tx.all_prepared_at(&none, false, None, ReadTier::Remote),
    )
    .unwrap();
}

fn project(db: &Db, status: &str) -> RowUuid {
    block_on(db.insert(
        "projects",
        BTreeMap::from([("status".into(), Value::from(status))]),
        Default::default(),
    ))
    .unwrap()
    .row_uuid()
}

fn titles(rows: &[jazz::db::CurrentRow]) -> Vec<String> {
    rows.iter()
        .map(|row| match row.cell("title") {
            Some(Value::String(title)) => title,
            other => panic!("unexpected title: {other:?}"),
        })
        .collect()
}

/// A task Bob deleted, read through its open project inside Alice's
/// transaction, as its first (current) read and as a pinned one: empty.
#[test]
fn a_transactions_read_through_a_required_relation_leaves_out_a_deleted_root() {
    for pinned in [false, true] {
        let (alice, bob, _, task) = fixture();
        block_on(bob.delete("tasks", task, Default::default())).unwrap();
        exchange(&alice, &bob);
        let id = OpenTransactionId::new();
        block_on(alice.begin_serializable(id)).unwrap();
        let tx = alice.tx_ref(id);
        if pinned {
            pin(&alice, &bob, &tx);
        }
        let open = alice.prepare_query(&with_project(task, "open")).unwrap();
        let rows = drive(
            &[&alice, &bob],
            tx.all_prepared_at(&open, false, None, ReadTier::Remote),
        )
        .unwrap();
        assert!(rows.is_empty(), "pinned: {pinned}: a deleted task returned");
    }
}

/// Before Alice pins her snapshot, Bob moves the task to a closed project
/// (Alice's copy still names the open one); after, he deletes or edits it.
/// At the snapshot the task exists but is not admitted: her pinned read
/// through an open project is empty, and her read of it by id sees it as
/// it was at the snapshot.
#[test]
fn a_pinned_read_is_judged_at_its_snapshot_after_later_changes() {
    for delete_after in [true, false] {
        let (alice, bob, _, task) = fixture();
        let closed = project(&bob, "closed");
        block_on(bob.update(
            "tasks",
            task,
            BTreeMap::from([
                ("title".into(), Value::from("moved")),
                ("project".into(), Value::Uuid(closed.0)),
            ]),
            Default::default(),
        ))
        .unwrap();
        exchange(&alice, &bob);
        let id = OpenTransactionId::new();
        block_on(alice.begin_serializable(id)).unwrap();
        let tx = alice.tx_ref(id);
        pin(&alice, &bob, &tx);
        if delete_after {
            block_on(bob.delete("tasks", task, Default::default())).unwrap();
        } else {
            block_on(bob.update(
                "tasks",
                task,
                BTreeMap::from([("title".into(), Value::from("later"))]),
                Default::default(),
            ))
            .unwrap();
        }
        exchange(&alice, &bob);
        let open = alice.prepare_query(&with_project(task, "open")).unwrap();
        let rows = drive(
            &[&alice, &bob],
            tx.all_prepared_at(&open, false, None, ReadTier::Remote),
        )
        .unwrap();
        assert!(
            rows.is_empty(),
            "delete after: {delete_after}: the task was not admitted at the snapshot"
        );
        let by_id = alice
            .prepare_query(&Query::from("tasks").filter(eq(col("id"), lit(Value::Uuid(task.0)))))
            .unwrap();
        let rows = drive(
            &[&alice, &bob],
            tx.all_prepared_at(&by_id, false, None, ReadTier::Remote),
        )
        .unwrap();
        assert_eq!(titles(&rows), ["moved"], "delete after: {delete_after}");
    }
}

/// A `Remote` read of every task with an open project, while Bob deleted
/// one and closed the other's project. Alice's link drops after `cut` ticks
/// of the read, for each cut, so one lands between the answer and the rows
/// it asks for whole: the read waits while offline unless all it waited for
/// had arrived, and either way reports no rows.
#[test]
fn a_remote_read_waiting_for_rows_asked_whole_survives_a_disconnect() {
    let mut waited_offline = 0;
    for cut in 1..8 {
        let alice = open(1);
        let bob = open(2);
        block_on(bob.set_authority()).unwrap();
        let (a, b) = duplex();
        let up = block_on(alice.connect_upstream(a));
        bob.accept_subscriber(b, AuthorSubject::SYSTEM).unwrap();
        block_on(alice.set_remote_link_hint(RemoteLinkHint::Live));
        exchange(&alice, &bob);
        let open_project = project(&alice, "open");
        let task = |title: &str| {
            block_on(alice.insert(
                "tasks",
                BTreeMap::from([
                    ("title".into(), Value::from(title)),
                    ("project".into(), Value::Uuid(open_project.0)),
                ]),
                Default::default(),
            ))
            .unwrap()
            .row_uuid()
        };
        let deleted = task("deleted");
        task("kept");
        exchange(&alice, &bob);
        block_on(bob.delete("tasks", deleted, Default::default())).unwrap();
        block_on(bob.update(
            "projects",
            open_project,
            BTreeMap::from([("status".into(), Value::from("closed"))]),
            Default::default(),
        ))
        .unwrap();
        exchange(&alice, &bob);
        let query = Query::from("tasks").array_subquery(
            ArraySubquery::new("project", "projects", "id", "project")
                .filter(eq(col("status"), lit(Value::from("open"))))
                .requirement(ArraySubqueryRequirement::AtLeastOne),
        );
        let bytes = postcard::to_allocvec(&query).unwrap();
        let mut read = pin!(alice.all_serialized_query(
            &bytes,
            ReadOpts::for_read_tier(ReadTier::Remote),
            None,
            None,
            None,
        ));
        let mut cx = Context::from_waker(Waker::noop());
        let count = |result: Result<jazz::db::SerializedReadResult, jazz::db::Error>| match result
            .unwrap()
        {
            jazz::db::SerializedReadResult::Rows(rows) => rows.len(),
            jazz::db::SerializedReadResult::Relation(relation) => relation.root_count,
        };
        let mut finished = None;
        for _ in 0..cut {
            if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
                finished = Some(count(result));
                break;
            }
            block_on(alice.tick()).unwrap();
            block_on(bob.tick()).unwrap();
        }
        if let Some(rows) = finished {
            assert_eq!(rows, 0, "cut {cut}: finished before the cut");
            continue;
        }
        assert!(alice.detach_connection(&up));
        block_on(alice.set_remote_link_hint(RemoteLinkHint::Failed));
        // It finishes offline only if all it waited for arrived first.
        let mut offline = None;
        for _ in 0..20 {
            if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
                offline = Some(count(result));
                break;
            }
            block_on(alice.tick()).unwrap();
        }
        if let Some(rows) = offline {
            assert_eq!(rows, 0, "cut {cut}: finished offline");
            continue;
        }
        waited_offline += 1;
        let (a, b) = duplex();
        let _up = block_on(alice.connect_upstream(a));
        bob.accept_subscriber(b, AuthorSubject::SYSTEM).unwrap();
        block_on(alice.set_remote_link_hint(RemoteLinkHint::Live));
        let mut rows = None;
        for _ in 0..60 {
            if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
                rows = Some(count(result));
                break;
            }
            block_on(alice.tick()).unwrap();
            block_on(bob.tick()).unwrap();
        }
        assert_eq!(rows, Some(0), "cut {cut}: after reconnecting");
    }
    assert!(waited_offline > 0, "no cut left the read waiting offline");
}

/// Alice holds tasks "a" and "b", of two open projects; Bob closes "a"'s.
/// Her replica still holds it open, so her first task of an open project
/// by title is "a" here, but the server's window is "b": her answered read
/// reports the window the answer lists (jazz#6460), as a client, inside a
/// transaction (pinned) and as a tab through its worker, for each offset.
#[test]
fn a_windowed_read_reports_the_window_its_answer_lists() {
    use jazz::query::OrderDirection;
    for (offset, expected) in [(0, vec!["b"]), (1, Vec::<&str>::new())] {
        let alice = open(1);
        let bob = open(2);
        block_on(bob.set_authority()).unwrap();
        let (a, b) = duplex();
        block_on(alice.connect_upstream(a));
        bob.accept_subscriber(b, AuthorSubject::SYSTEM).unwrap();
        block_on(alice.set_remote_link_hint(RemoteLinkHint::Live));
        let tab = open(3);
        block_on(tab.set_non_durable_client());
        block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
        let (a, b) = duplex();
        block_on(tab.connect_upstream(a));
        alice.accept_subscriber(b, AuthorSubject::SYSTEM).unwrap();
        let all = [&tab, &alice, &bob];
        let tick = || {
            for _ in 0..4 {
                for db in all {
                    block_on(db.tick()).unwrap();
                }
            }
        };
        tick();
        let closing = project(&alice, "open");
        let staying = project(&alice, "open");
        for (title, project) in [("a", closing), ("b", staying)] {
            block_on(alice.insert(
                "tasks",
                BTreeMap::from([
                    ("title".into(), Value::from(title)),
                    ("project".into(), Value::Uuid(project.0)),
                ]),
                Default::default(),
            ))
            .unwrap();
        }
        tick();
        block_on(bob.update(
            "projects",
            closing,
            BTreeMap::from([("status".into(), Value::from("closed"))]),
            Default::default(),
        ))
        .unwrap();
        tick();
        let query = Query::from("tasks")
            .array_subquery(
                ArraySubquery::new("project", "projects", "id", "project")
                    .filter(eq(col("status"), lit(Value::from("open"))))
                    .requirement(ArraySubqueryRequirement::AtLeastOne),
            )
            .order_by("title", OrderDirection::Asc)
            .limit(1)
            .offset(offset);
        let bytes = postcard::to_allocvec(&query).unwrap();
        for (who, db) in [("client", &alice), ("tab", &tab)] {
            let rows = match drive(
                &all,
                db.all_serialized_query(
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
            assert_eq!(titles(&rows), expected, "{who}, offset {offset}");
        }
        let id = OpenTransactionId::new();
        block_on(alice.begin_serializable(id)).unwrap();
        let tx = alice.tx_ref(id);
        pin(&alice, &bob, &tx);
        let prepared = alice.prepare_query(&query).unwrap();
        let rows = drive(
            &all,
            tx.all_prepared_at(&prepared, false, None, ReadTier::Remote),
        )
        .unwrap();
        assert_eq!(titles(&rows), expected, "pinned, offset {offset}");
    }
}

/// Records, for each read Alice sends, whether it resumes (carries a
/// `since`).
struct Resuming {
    inner: Box<dyn jazz::db::Transport>,
    resumes: std::rc::Rc<std::cell::RefCell<Vec<bool>>>,
}

impl jazz::db::Transport for Resuming {
    fn send(&mut self, message: jazz::db::SyncMessage) -> Result<(), jazz::db::TransportError> {
        if let jazz::db::SyncMessage::Read { since, .. } = &message {
            self.resumes.borrow_mut().push(since.is_some());
        }
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<jazz::db::SyncMessage> {
        self.inner.try_recv()
    }
}

/// Asking for a row whole because a read through a required relation left
/// it out says nothing about the row itself, so it costs no stored resume
/// point: Alice's plain read of the tasks resumes after it (jazz#6459).
/// When the row was in fact deleted, the resumed read leaves it out.
#[test]
fn asking_a_left_out_row_whole_keeps_stored_resume_points() {
    for deleted in [false, true] {
        asking_a_left_out_row_whole(deleted);
    }
}

fn asking_a_left_out_row_whole(deleted: bool) {
    let alice = open(1);
    let bob = open(2);
    block_on(bob.set_authority()).unwrap();
    let resumes = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let (a, b) = duplex();
    block_on(alice.connect_upstream(Box::new(Resuming {
        inner: a,
        resumes: resumes.clone(),
    })));
    bob.accept_subscriber(b, AuthorSubject::SYSTEM).unwrap();
    block_on(alice.set_remote_link_hint(RemoteLinkHint::Live));
    exchange(&alice, &bob);
    let closing = project(&alice, "open");
    let task = block_on(alice.insert(
        "tasks",
        BTreeMap::from([
            ("title".into(), Value::from("t")),
            ("project".into(), Value::Uuid(closing.0)),
        ]),
        Default::default(),
    ))
    .unwrap()
    .row_uuid();
    exchange(&alice, &bob);
    let read = |query: &Query| {
        let bytes = postcard::to_allocvec(query).unwrap();
        match drive(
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
            jazz::db::SerializedReadResult::Rows(rows) => rows.len(),
            jazz::db::SerializedReadResult::Relation(relation) => relation.root_count,
        }
    };
    let tasks = Query::from("tasks");
    assert_eq!(read(&tasks), 1);
    assert_eq!(read(&tasks), 1);
    assert_eq!(
        resumes.borrow().last(),
        Some(&true),
        "a repeated read resumes"
    );
    if deleted {
        block_on(bob.delete("tasks", task, Default::default())).unwrap();
    } else {
        block_on(bob.update(
            "projects",
            closing,
            BTreeMap::from([("status".into(), Value::from("closed"))]),
            Default::default(),
        ))
        .unwrap();
    }
    exchange(&alice, &bob);
    // Her replica holds the project open and the task: it is asked whole.
    assert_eq!(read(&with_project(task, "open")), 0, "deleted: {deleted}");
    if deleted {
        assert_eq!(read(&tasks), 0, "a resumed read reported a deleted task");
    } else {
        assert_eq!(read(&tasks), 1);
        assert_eq!(
            resumes.borrow().last(),
            Some(&true),
            "asking a row whole forgot the tasks' resume point"
        );
    }
}

/// The other way round: Bob reopened the project Alice holds closed. The
/// answer lists the task and ships its project as it is now, so Alice's
/// windowed read reports the task, as a client and inside a transaction.
#[test]
fn a_windowed_read_reports_a_listed_row_its_replica_held_out() {
    use jazz::query::OrderDirection;
    let (alice, bob, project, task) = fixture();
    let set = |status: &str| {
        block_on(bob.update(
            "projects",
            project,
            BTreeMap::from([("status".into(), Value::from(status))]),
            Default::default(),
        ))
        .unwrap();
        exchange(&alice, &bob);
    };
    // Alice learns the project is closed, then Bob reopens it.
    let projects = alice.prepare_query(&Query::from("projects")).unwrap();
    let learn_closed = || {
        set("closed");
        let id = OpenTransactionId::new();
        block_on(alice.begin_serializable(id)).unwrap();
        drive(
            &[&alice, &bob],
            alice
                .tx_ref(id)
                .all_prepared_at(&projects, false, None, ReadTier::Remote),
        )
        .unwrap();
        block_on(alice.commit_serializable_handle(id)).unwrap();
        exchange(&alice, &bob);
    };
    let open = Query::from("tasks")
        .array_subquery(
            ArraySubquery::new("project", "projects", "id", "project")
                .filter(eq(col("status"), lit(Value::from("open"))))
                .requirement(ArraySubqueryRequirement::AtLeastOne),
        )
        .order_by("title", OrderDirection::Asc)
        .limit(1);
    let local = alice.prepare_query(&open).unwrap();
    let held_closed = || {
        assert!(
            block_on(alice.all(&local, ReadOpts::default()))
                .unwrap()
                .is_empty(),
            "Alice holds the project closed"
        );
    };
    learn_closed();
    held_closed();
    set("open");
    let bytes = postcard::to_allocvec(&open).unwrap();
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
    assert_eq!(titles(&rows), ["before"], "the listed task was left out");
    let _ = task;
    learn_closed();
    held_closed();
    set("open");
    let id = OpenTransactionId::new();
    block_on(alice.begin_serializable(id)).unwrap();
    let tx = alice.tx_ref(id);
    pin(&alice, &bob, &tx);
    let rows = drive(
        &[&alice, &bob],
        tx.all_prepared_at(&local, false, None, ReadTier::Remote),
    )
    .unwrap();
    assert_eq!(
        titles(&rows),
        ["before"],
        "pinned: the listed task was left out"
    );
}
