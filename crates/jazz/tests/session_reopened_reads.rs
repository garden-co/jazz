//! Two sessions of one account, each reading the notes of the list its
//! claim names: after its store closes and reopens, a session's live query
//! and every kind of remote read return all of its own notes.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, InsertOptions, ReadOpts, ReadTier, SerializedReadResult,
    SubscriptionEvent, SubscriptionStream, Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};

use crate::common::duplex_transport::duplex;
use crate::common::{compile_schema, read_and_allow_all_writes, session_eq};

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x55; 16])
}

/// Notes, read by a session whose `list` claim names their list.
fn config(node: u8, author: AuthorSubject) -> DbConfig {
    let schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("notes")
                .column("list", ColumnType::Text)
                .policies(read_and_allow_all_writes(session_eq(
                    "list",
                    &["claims", "list"],
                ))),
        )
        .build();
    DbConfig::new(
        compile_schema(&schema),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn authority() -> Db {
    let server = block_on(Db::open(config(0, AuthorSubject::SYSTEM))).unwrap();
    block_on(server.set_authority()).unwrap();
    server
}

/// Connects `db` as alice with the claim `list`, bound to her login as it
/// opens, as jazz-server does.
fn connect(server: &Db, db: &Db, list: &str) -> Upstream {
    let claims = BTreeMap::from([(
        jazz::query::provider_claim_key("list"),
        Value::String(list.to_owned()),
    )]);
    block_on(server.set_identity_claims(alice(), claims.clone()));
    let (client_side, server_side) = duplex();
    let upstream = block_on(db.connect_upstream(client_side));
    block_on(server.accept_subscriber_with_claims(server_side, alice(), Some(claims))).unwrap();
    upstream
}

fn pump(server: &Db, clients: [&Db; 2]) {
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

fn drive<T>(server: &Db, db: &Db, future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..64 {
        if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        pump(server, [db, db]);
    }
    panic!("the operation did not complete");
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn in_list(list: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("list".to_owned(), Value::String(list.to_owned()))])
}

fn insert(db: &Db, n: u8, list: &str) {
    let options = InsertOptions {
        row_id: Some(row(n)),
        ..Default::default()
    };
    block_on(db.insert("notes", in_list(list), options)).unwrap();
}

fn sorted(rows: impl Iterator<Item = RowUuid>) -> Vec<RowUuid> {
    let mut rows: Vec<_> = rows.collect();
    rows.sort();
    rows
}

/// Every note, by a one-shot remote read.
fn read_once(server: &Db, db: &Db) -> Vec<Vec<RowUuid>> {
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let opts = ReadOpts::for_read_tier(ReadTier::Remote);
    let read = db.all_serialized_query(&query, opts, None, None, None);
    let SerializedReadResult::Rows(rows) = drive(server, db, read).unwrap() else {
        panic!("a read of one table answers rows");
    };
    vec![sorted(rows.iter().map(|row| row.row_uuid()))]
}

/// Every note, twice in one transaction: the first read fixes its snapshot.
fn read_in_a_transaction(server: &Db, db: &Db) -> Vec<Vec<RowUuid>> {
    let every = db.prepare_query(&Query::from("notes")).unwrap();
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    let reads = (0..2)
        .map(|_| {
            let rows = drive(server, db, db.tx_ref(open).all_prepared(&every)).unwrap();
            sorted(rows.iter().map(|row| row.row_uuid()))
        })
        .collect();
    db.abandon_transaction_handle(open).unwrap();
    reads
}

/// Every note, at a snapshot a read of another query fixed.
fn read_at_a_snapshot(server: &Db, db: &Db) -> Vec<Vec<RowUuid>> {
    let none = Query::from("notes").filter(eq(col("list"), lit(Value::String("none".into()))));
    let none = db.prepare_query(&none).unwrap();
    let every = db.prepare_query(&Query::from("notes")).unwrap();
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    drive(server, db, db.tx_ref(open).all_prepared(&none)).unwrap();
    let rows = drive(server, db, db.tx_ref(open).all_prepared(&every)).unwrap();
    db.abandon_transaction_handle(open).unwrap();
    vec![sorted(rows.iter().map(|row| row.row_uuid()))]
}

type Read = fn(&Db, &Db) -> Vec<Vec<RowUuid>>;

const READS: [(&str, Read); 3] = [
    ("one-shot", read_once),
    ("transaction", read_in_a_transaction),
    ("snapshot", read_at_a_snapshot),
];

/// A live query of every note, and the rows it has shown.
struct Live {
    stream: SubscriptionStream,
    rows: BTreeSet<RowUuid>,
}

impl Live {
    fn open(db: &Db) -> Self {
        let every = db.prepare_query(&Query::from("notes")).unwrap();
        Self {
            stream: block_on(db.subscribe(&every, ReadOpts::default())).unwrap(),
            rows: BTreeSet::new(),
        }
    }

    fn shown(&mut self) -> Vec<RowUuid> {
        while let Some(event) = self.stream.try_next_event() {
            let SubscriptionEvent::Delta {
                reset,
                added,
                removed,
                ..
            } = event
            else {
                panic!("the live query ended: {event:?}");
            };
            if reset {
                self.rows.clear();
            }
            for row in removed {
                self.rows.remove(&row.row_uuid);
            }
            self.rows.extend(added.iter().map(|row| row.row_uuid()));
        }
        self.rows.iter().copied().collect()
    }
}

/// ```text
/// alice {list: work}, live query, on disk ─┐ write 4 notes each in turn
/// alice {list: home} ──────────────────────┘
/// work closes and reopens, twice ──► its 4 notes, in the live query before
///                                    any other read, in that read and after it
/// ```
#[test]
fn a_reopened_replica_shows_all_its_sessions_rows() {
    for (name, read) in READS {
        let server = authority();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("work.db");
        let reopen = |path: &Path| {
            block_on(Db::open_at(
                config(1, alice()),
                path,
                FileOptions::default(),
            ))
            .unwrap()
        };
        let home = block_on(Db::open(config(2, alice()))).unwrap();
        {
            let work = reopen(&path);
            let _work_link = connect(&server, &work, "work");
            let _home_link = connect(&server, &home, "home");
            let _live = Live::open(&work);
            pump(&server, [&work, &home]);
            for n in 1..=4 {
                insert(&home, 0x80 + n, "home");
                pump(&server, [&work, &home]);
                insert(&work, n, "work");
                pump(&server, [&work, &home]);
            }
        }
        let own: Vec<_> = (1..=4).map(row).collect();
        for opened in ["reopened", "reopened again"] {
            let work = reopen(&path);
            let _link = connect(&server, &work, "work");
            let mut live = Live::open(&work);
            pump(&server, [&work, &home]);
            assert_eq!(live.shown(), own, "live, {opened}, before a {name} read");
            for rows in read(&server, &work) {
                assert_eq!(rows, own, "{name}, {opened}");
            }
            pump(&server, [&work, &home]);
            assert_eq!(live.shown(), own, "live, {opened}, after a {name} read");
        }
    }
}
