//! Rows correlated on a value over the inline threshold (jazz#6591): a
//! chunked cell compares by identity (SPEC 19.5), so two rows holding the
//! same tail-free value are joined, and every write that makes or breaks
//! such a join must reach the results that depend on it, locally and
//! synced. Row images carry such a cell as its descriptor, never as the
//! stored cell, so each path that keys, correlates or follows on an image
//! cell must read the descriptor, not take it for NULL.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::collections::{BTreeMap, BTreeSet};

use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, InsertOptions, ReadOpts, ReadTier, SubscriptionEvent,
    SubscriptionStream, block_on, duplex,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{JoinCorrelation, Query};
use jazz::records::Value;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use common::{allow_all_policies, compile_schema, exists, outer_eq};

/// Past the 64 KiB inline limit: stored chunked.
const LARGE: usize = 100 * 1024;

fn open(node: u8, author: AuthorSubject) -> Db {
    let docs = TableSchemaBuilder::new("docs")
        .column("body", ColumnType::Text)
        .nullable_column("note", ColumnType::Text)
        .policies(allow_all_policies());
    let quotes = TableSchemaBuilder::new("quotes")
        .column("body", ColumnType::Text)
        .nullable_column("note", ColumnType::Text)
        .policies(allow_all_policies());
    // Readable while a doc holds the same body: the server follows the
    // matching docs as support.
    let echoes = TableSchemaBuilder::new("echoes")
        .column("body", ColumnType::Text)
        .policies(allow_all_policies().with_select(exists("docs", vec![outer_eq("body", "body")])));
    let schema = SchemaBuilder::new()
        .table(docs)
        .table(quotes)
        .table(echoes)
        .build();
    let config = DbConfig::new(
        compile_schema(&schema),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    );
    block_on(Db::open(config)).unwrap()
}

fn user(n: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([n; 16])
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn large(seed: u64) -> Value {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    Value::String(
        (0..LARGE)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (b'a' + (state % 26) as u8) as char
            })
            .collect(),
    )
}

fn insert(db: &Db, table: &str, n: u8, body: Value) {
    insert_cells(db, table, n, vec![("body", body)]);
}

fn insert_cells(db: &Db, table: &str, n: u8, cells: Vec<(&str, Value)>) {
    block_on(
        db.insert(
            table,
            cells
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect(),
            InsertOptions {
                row_id: Some(row(n)),
                ..Default::default()
            },
        ),
    )
    .unwrap();
}

fn update(db: &Db, table: &str, n: u8, body: Value) {
    block_on(db.update(
        table,
        row(n),
        BTreeMap::from([("body".to_owned(), body)]),
        Default::default(),
    ))
    .unwrap();
}

fn delete(db: &Db, table: &str, n: u8) {
    block_on(db.delete(table, row(n), DeleteOptions::default())).unwrap();
}

fn connect(server: &Db, client: &Db, identity: AuthorSubject) {
    let (client_side, server_side) = duplex();
    let _ = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, identity).unwrap();
}

fn pump(server: &Db, clients: &[&Db]) {
    for _ in 0..8 {
        for client in clients {
            block_on(client.tick()).unwrap();
        }
        block_on(server.tick()).unwrap();
    }
    for client in clients {
        block_on(client.tick()).unwrap();
    }
}

/// Docs that some quote repeats, body for body.
fn quoted_docs() -> Query {
    Query::from("docs").join_via_column("quotes", "body", "body", [])
}

struct Live {
    stream: SubscriptionStream,
    shown: BTreeSet<RowUuid>,
}

impl Live {
    fn new(db: &Db, query: &Query) -> Live {
        let stream =
            block_on(db.subscribe(&db.prepare_query(query).unwrap(), ReadOpts::default())).unwrap();
        let mut live = Live {
            stream,
            shown: BTreeSet::new(),
        };
        live.drain();
        live
    }

    fn drain(&mut self) -> &BTreeSet<RowUuid> {
        while let Some(event) = self.stream.try_next_event() {
            if let SubscriptionEvent::Delta { added, removed, .. } = event {
                for gone in removed {
                    self.shown.remove(&gone.row_uuid);
                }
                self.shown
                    .extend(added.iter().map(|row| row.row.row_uuid()));
            }
        }
        &self.shown
    }
}

fn ids(db: &Db, query: &Query) -> BTreeSet<RowUuid> {
    block_on(db.all(
        &db.prepare_query(query).unwrap(),
        ReadOpts {
            tier: ReadTier::LocalOnly,
            ..ReadOpts::default()
        },
    ))
    .unwrap()
    .iter()
    .map(|row| row.row_uuid())
    .collect()
}

/// A live join on a large column follows every write that makes or
/// breaks it, as a fresh read of the same query does.
#[test]
fn a_local_join_on_a_large_value_follows_its_joined_rows() {
    let db = open(1, AuthorSubject::SYSTEM);
    insert(&db, "docs", 1, large(1));
    insert(&db, "docs", 2, large(2));
    let mut live = Live::new(&db, &quoted_docs());
    assert!(live.drain().is_empty());

    insert(&db, "quotes", 10, large(1));
    assert_eq!(ids(&db, &quoted_docs()), BTreeSet::from([row(1)]));
    assert_eq!(live.drain(), &BTreeSet::from([row(1)]));

    // The quote moves to the other doc's body: the first doc leaves.
    update(&db, "quotes", 10, large(2));
    assert_eq!(ids(&db, &quoted_docs()), BTreeSet::from([row(2)]));
    assert_eq!(live.drain(), &BTreeSet::from([row(2)]));

    // The quote goes: so does the doc it joined.
    delete(&db, "quotes", 10);
    assert!(ids(&db, &quoted_docs()).is_empty());
    assert!(
        live.drain().is_empty(),
        "a deleted joined row left its doc shown"
    );
}

/// The same, synced: a client's subscription to the join sees each write
/// another client makes to the joined table.
#[test]
fn a_synced_join_on_a_large_value_follows_its_joined_rows() {
    let server = open(0, AuthorSubject::SYSTEM);
    let reader = open(1, user(1));
    let writer = open(2, user(2));
    connect(&server, &reader, user(1));
    connect(&server, &writer, user(2));
    insert(&writer, "docs", 1, large(1));
    insert(&writer, "docs", 2, large(2));
    pump(&server, &[&reader, &writer]);
    let mut live = Live::new(&reader, &quoted_docs());
    pump(&server, &[&reader, &writer]);
    assert!(live.drain().is_empty());

    insert(&writer, "quotes", 10, large(1));
    pump(&server, &[&reader, &writer]);
    assert_eq!(live.drain(), &BTreeSet::from([row(1)]), "a new joined row");

    update(&writer, "quotes", 10, large(2));
    pump(&server, &[&reader, &writer]);
    assert_eq!(
        live.drain(),
        &BTreeSet::from([row(2)]),
        "a joined row moved"
    );

    delete(&writer, "quotes", 10);
    pump(&server, &[&reader, &writer]);
    assert!(live.drain().is_empty(), "a joined row deleted");
}

/// A join on two large columns at once is one composite key over both:
/// the server follows and watches it on both values.
#[test]
fn a_synced_join_on_two_large_values_follows_its_joined_rows() {
    let server = open(0, AuthorSubject::SYSTEM);
    let reader = open(1, user(1));
    let writer = open(2, user(2));
    connect(&server, &reader, user(1));
    connect(&server, &writer, user(2));
    let both = |a: u64, b: u64| vec![("body", large(a)), ("note", large(b))];
    insert_cells(&writer, "docs", 1, both(1, 3));
    insert_cells(&writer, "docs", 2, both(2, 3));
    pump(&server, &[&reader, &writer]);
    let query = Query::from("docs").join_via_column_with_correlations(
        "quotes",
        "body",
        "body",
        [JoinCorrelation {
            join_column: "note".to_owned(),
            source_column: "note".to_owned(),
        }],
        [],
    );
    let mut live = Live::new(&reader, &query);
    pump(&server, &[&reader, &writer]);
    assert!(live.drain().is_empty());

    insert_cells(&writer, "quotes", 10, both(1, 3));
    pump(&server, &[&reader, &writer]);
    assert_eq!(live.drain(), &BTreeSet::from([row(1)]), "a new joined row");

    update(&writer, "quotes", 10, large(2));
    pump(&server, &[&reader, &writer]);
    assert_eq!(
        live.drain(),
        &BTreeSet::from([row(2)]),
        "a joined row moved"
    );

    delete(&writer, "quotes", 10);
    pump(&server, &[&reader, &writer]);
    assert!(live.drain().is_empty(), "a joined row deleted");
}

/// A row readable through a correlation on a large value: the server
/// follows the rows its policy reads on that value, so a write to them
/// reaches the client.
#[test]
fn a_policy_correlated_on_a_large_value_follows_its_evidence() {
    let server = open(0, AuthorSubject::SYSTEM);
    let reader = open(1, user(1));
    let writer = open(2, user(2));
    connect(&server, &reader, user(1));
    connect(&server, &writer, user(2));
    insert(&writer, "echoes", 20, large(1));
    insert(&writer, "docs", 1, large(1));
    pump(&server, &[&reader, &writer]);
    let echoes = Query::from("echoes");
    let mut live = Live::new(&reader, &echoes);
    pump(&server, &[&reader, &writer]);
    assert_eq!(live.drain(), &BTreeSet::from([row(20)]));

    // The doc that admits it moves away: the echo is no longer readable.
    update(&writer, "docs", 1, large(2));
    pump(&server, &[&reader, &writer]);
    assert!(live.drain().is_empty(), "the evidence moved away");

    // Another doc with its body admits it again.
    insert(&writer, "docs", 3, large(1));
    pump(&server, &[&reader, &writer]);
    assert_eq!(live.drain(), &BTreeSet::from([row(20)]), "new evidence");

    // And it goes: so does the echo.
    delete(&writer, "docs", 3);
    pump(&server, &[&reader, &writer]);
    assert!(live.drain().is_empty(), "the evidence deleted");
}

/// Edits to joined large values reach the subscriber: an edit is a new
/// cell over the same tree (SPEC 19.3), so an appended quote no longer
/// joins its doc, and the same append to the doc joins them again. The
/// edits cross the wire as deltas; the server keys and follows the cells
/// they made.
#[test]
fn a_synced_join_on_a_large_value_follows_edits() {
    let server = open(0, AuthorSubject::SYSTEM);
    let reader = open(1, user(1));
    let writer = open(2, user(2));
    connect(&server, &reader, user(1));
    connect(&server, &writer, user(2));
    insert(&writer, "docs", 1, large(1));
    insert(&writer, "quotes", 10, large(1));
    pump(&server, &[&reader, &writer]);
    let mut live = Live::new(&reader, &quoted_docs());
    pump(&server, &[&reader, &writer]);
    assert_eq!(live.drain(), &BTreeSet::from([row(1)]));

    let append = |table: &str, n: u8| {
        block_on(writer.append_value(table, row(n), "body", " and more".into())).unwrap();
        pump(&server, &[&reader, &writer]);
    };
    append("quotes", 10);
    assert_eq!(ids(&server, &quoted_docs().select(["id"])), BTreeSet::new());
    assert!(live.drain().is_empty(), "the quote was edited away");

    append("docs", 1);
    assert_eq!(
        ids(&server, &quoted_docs().select(["id"])),
        BTreeSet::from([row(1)])
    );
    assert_eq!(
        live.drain(),
        &BTreeSet::from([row(1)]),
        "the doc edited to match"
    );
}
