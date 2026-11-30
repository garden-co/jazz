//! The held-rows gauge ([`jazz::db::Db::held_rows`]) follows the rows live
//! subscriptions hold: up as results open and grow, down as they shrink and
//! close, and once per shared result however many subscriptions share it.
//! The memory warning of a `vercel()` core reads it.
use jazz::db::{Db, DbConfig, DbIdentity, ReadOpts, SubscriptionStream, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder};
use std::collections::BTreeMap;

fn open() -> Db {
    let policies = TablePolicies::new()
        .with_select(PolicyExpr::True)
        .with_insert(PolicyExpr::True)
        .with_update(Some(PolicyExpr::True), PolicyExpr::True)
        .with_delete(PolicyExpr::True);
    let schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("notes")
                .column("body", ColumnType::Text)
                .column("tag", ColumnType::Text)
                .policies(policies),
        )
        .build();
    let db = block_on(Db::open(DbConfig::new(
        JazzSchema::new(&schema).unwrap(),
        DbIdentity {
            node: NodeUuid::from_bytes([9; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap();
    block_on(db.set_authority()).unwrap();
    db
}

fn insert(db: &Db, n: u8, tag: &str, body: &str) -> RowUuid {
    let id = RowUuid::from_bytes([n; 16]);
    block_on(db.insert(
        "notes",
        BTreeMap::from([
            ("body".into(), Value::String(body.into())),
            ("tag".into(), Value::String(tag.into())),
        ]),
        jazz::db::InsertOptions {
            row_id: Some(id),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
    id
}

fn subscribe(db: &Db, query: &Query) -> SubscriptionStream {
    let prepared = db.prepare_query(query).unwrap();
    block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap()
}

/// Settle writes and let the store forget results nothing subscribes to.
fn settle(db: &Db) {
    block_on(db.tick()).unwrap();
}

/// A backend opens and closes subscriptions over Alice's notes, and the
/// gauge follows what the store holds for them:
///
/// ```
/// subscribe all ──► 3 held ──insert──► 4 ──second "all"──► still 4 (shared)
///      │                                     │
///      └─ subscribe tag=a ──► +2 ──► close "a" ──► 4 ──► close both ──► 0
/// ```
#[test]
fn held_rows_follow_subscriptions_as_they_open_change_and_close() {
    let db = open();
    let gauge = db.held_rows();
    assert_eq!((gauge.rows(), gauge.bytes()), (0, 0), "nothing subscribed");
    for (n, tag) in [(1, "a"), (2, "a"), (3, "b")] {
        insert(&db, n, tag, "a note");
    }
    settle(&db);
    assert_eq!(gauge.rows(), 0, "rows in the store aren't held");

    let all = Query::from("notes");
    let first = subscribe(&db, &all);
    settle(&db);
    assert_eq!(gauge.rows(), 3, "an open result holds its rows");
    let bytes_of_three = gauge.bytes();
    assert!(bytes_of_three > 0, "and an estimate of their bytes");

    insert(&db, 4, "b", "another note");
    settle(&db);
    assert_eq!(gauge.rows(), 4, "a row the result gains is held");
    assert!(gauge.bytes() > bytes_of_three);

    let second = subscribe(&db, &all);
    settle(&db);
    assert_eq!(
        gauge.rows(),
        4,
        "an identical subscription shares the result"
    );

    let tagged = subscribe(&db, &Query::from("notes").filter(eq(col("tag"), lit("a"))));
    settle(&db);
    assert_eq!(gauge.rows(), 6, "another result holds its own rows");

    block_on(db.delete(
        "notes",
        RowUuid::from_bytes([1; 16]),
        jazz::db::DeleteOptions::default(),
    ))
    .unwrap();
    settle(&db);
    assert_eq!(gauge.rows(), 4, "a deleted row leaves both results");

    drop(tagged);
    settle(&db);
    assert_eq!(gauge.rows(), 3, "a closed result is no longer held");

    drop(first);
    settle(&db);
    assert_eq!(
        gauge.rows(),
        3,
        "the shared result stays while one subscription holds it"
    );

    drop(second);
    settle(&db);
    assert_eq!(
        (gauge.rows(), gauge.bytes()),
        (0, 0),
        "nothing held once all close"
    );
}

/// The estimate grows with what the rows carry, not only with their count:
/// it's what the memory warning adds to the store's memory.
#[test]
fn held_bytes_grow_with_the_rows_size() {
    let small = open();
    let large = open();
    for n in 1..=20 {
        insert(&small, n, "a", "x");
        insert(&large, n, "a", &"x".repeat(10_000));
    }
    let all = Query::from("notes");
    let _small_stream = subscribe(&small, &all);
    let _large_stream = subscribe(&large, &all);
    settle(&small);
    settle(&large);
    assert_eq!(small.held_rows().rows(), 20);
    assert_eq!(large.held_rows().rows(), 20);
    // Each large row carries 10,000 more bytes; the estimate rounds per row.
    assert!(
        large.held_rows().bytes() >= small.held_rows().bytes() + 20 * 9_900,
        "{} vs {}",
        large.held_rows().bytes(),
        small.held_rows().bytes()
    );
}
