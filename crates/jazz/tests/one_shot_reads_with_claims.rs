//! A one-shot remote read of a session with claims returns every row the
//! session may read, whatever position the replica's other reads of the
//! same query settled at.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, ReadOpts, ReadTier, SerializedReadResult,
    SubscriptionEvent, SubscriptionStream, Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::public_schema::Schema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use crate::common::duplex_transport::duplex;
use crate::common::{compile_schema, read_and_allow_all_writes, session_eq};

/// Notes, readable by a session whose `list` claim names their list.
fn schema() -> Schema {
    SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("notes")
                .column("list", ColumnType::Text)
                .column("text", ColumnType::Text)
                .policies(read_and_allow_all_writes(session_eq(
                    "list",
                    &["claims", "list"],
                ))),
        )
        .build()
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x55; 16])
}

fn config(node: u8, author: AuthorSubject) -> DbConfig {
    DbConfig::new(
        compile_schema(&schema()),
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

/// Connects `db` to `server` as alice, with the claim `list`.
fn connect(server: &Db, db: &Db, list: &str) -> Upstream {
    let (client_side, server_side) = duplex();
    let upstream = block_on(db.connect_upstream(client_side));
    let claims = BTreeMap::from([(
        jazz::query::provider_claim_key("list"),
        Value::String(list.to_owned()),
    )]);
    block_on(server.accept_subscriber_with_claims(server_side, alice(), Some(claims))).unwrap();
    upstream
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

fn drive<T>(server: &Db, clients: &[&Db], future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..64 {
        if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        pump(server, clients);
    }
    panic!("the operation did not complete");
}

fn write(db: &Db, list: &str, n: u8) -> RowUuid {
    let row = RowUuid::from_bytes([n; 16]);
    let cells = BTreeMap::from([
        ("list".to_owned(), Value::String(list.to_owned())),
        ("text".to_owned(), Value::String(format!("note {n}"))),
    ]);
    let options = jazz::db::InsertOptions {
        row_id: Some(row),
        ..Default::default()
    };
    block_on(db.insert("notes", cells, options)).unwrap();
    row
}

/// The home session and the work session write four notes each in turn,
/// numbered from `first`, each accepted before the next: the work
/// session's rows.
fn write_in_turn(server: &Db, work: &Db, home: &Db, first: u8) -> Vec<RowUuid> {
    (first..first + 4)
        .map(|n| {
            write(home, "home", 0x80 + n);
            pump(server, &[work, home]);
            let own = write(work, "work", n);
            pump(server, &[work, home]);
            own
        })
        .collect()
}

/// One remote read of every note.
fn read_once(server: &Db, db: &Db) -> Vec<RowUuid> {
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let read = db.all_serialized_query(
        &query,
        ReadOpts::for_read_tier(ReadTier::Remote),
        None,
        None,
        None,
    );
    let SerializedReadResult::Rows(rows) = drive(server, &[db], read).unwrap() else {
        panic!("a read of one table answers rows");
    };
    sorted(rows.iter().map(|row| row.row_uuid()))
}

/// Every note read in a transaction, at the snapshot an earlier read of it
/// pinned.
fn read_at_snapshot(server: &Db, db: &Db) -> Vec<RowUuid> {
    let open = jazz::tools::OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    let none = Query::from("notes").filter(eq(col("text"), lit(Value::String("none".into()))));
    let none = db.prepare_query(&none).unwrap();
    drive(server, &[db], db.tx_ref(open).all_prepared(&none)).unwrap();
    let every = db.prepare_query(&Query::from("notes")).unwrap();
    let rows = drive(server, &[db], db.tx_ref(open).all_prepared(&every)).unwrap();
    db.abandon_transaction_handle(open).unwrap();
    sorted(rows.iter().map(|row| row.row_uuid()))
}

/// Every note the replica lists by itself, without asking the server.
fn local(db: &Db) -> Vec<RowUuid> {
    let every = db.prepare_query(&Query::from("notes")).unwrap();
    let rows = block_on(db.all(&every, ReadOpts::for_read_tier(ReadTier::LocalOnly))).unwrap();
    sorted(rows.iter().map(|row| row.row_uuid()))
}

fn sorted(rows: impl Iterator<Item = RowUuid>) -> Vec<RowUuid> {
    let mut rows: Vec<_> = rows.collect();
    rows.sort();
    rows
}

fn open_file(path: &Path) -> Db {
    block_on(Db::open_at(
        config(1, alice()),
        path,
        FileOptions::default(),
    ))
    .unwrap()
}

/// Contract: while a live query is open, a one-shot remote read of the
/// same query returns every row the session wrote and may read, and the
/// replica holds them afterwards.
///
/// ```text
/// alice {list: work} ──live query of notes──► authority ◄── alice {list: home}
///      both write 4 notes in turn, each accepted
/// alice {list: work} ──reads notes once────► its 4 notes
/// ```
#[test]
fn a_one_shot_read_beside_a_live_query_returns_the_sessions_own_rows() {
    let server = authority();
    let work = block_on(Db::open(config(1, alice()))).unwrap();
    let home = block_on(Db::open(config(2, alice()))).unwrap();
    let _work_link = connect(&server, &work, "work");
    let _home_link = connect(&server, &home, "home");
    let every = work.prepare_query(&Query::from("notes")).unwrap();
    let _live = block_on(work.subscribe(&every, ReadOpts::default())).unwrap();
    pump(&server, &[&work, &home]);
    let own = write_in_turn(&server, &work, &home, 1);
    assert_eq!(read_once(&server, &work), own);
    assert_eq!(local(&work), own, "the read's rows stay on the replica");
}

/// Contract: the same in a transaction, whose read of the query at its
/// snapshot returns every one of those rows, the first time and again.
///
/// ```text
/// alice {list: work} ──live query of notes──► authority ◄── alice {list: home}
///      both write 4 notes in turn, each accepted
/// alice {list: work} ──reads notes in a transaction, twice──► its 4 notes
///      both write 4 more; reads again ──► its 8 notes
/// ```
#[test]
fn a_snapshot_read_beside_a_live_query_returns_the_sessions_own_rows() {
    let server = authority();
    let work = block_on(Db::open(config(1, alice()))).unwrap();
    let home = block_on(Db::open(config(2, alice()))).unwrap();
    let _work_link = connect(&server, &work, "work");
    let _home_link = connect(&server, &home, "home");
    let every = work.prepare_query(&Query::from("notes")).unwrap();
    let _live = block_on(work.subscribe(&every, ReadOpts::default())).unwrap();
    pump(&server, &[&work, &home]);

    let mut own = write_in_turn(&server, &work, &home, 1);
    assert_eq!(read_at_snapshot(&server, &work), own);
    assert_eq!(read_at_snapshot(&server, &work), own);
    own.extend(write_in_turn(&server, &work, &home, 5));
    assert_eq!(read_at_snapshot(&server, &work), own);
}

/// Contract: in one transaction, the first read of the query, which pins
/// the snapshot, and the second, at that snapshot, both return every row
/// the session wrote and may read.
///
/// ```text
/// alice {list: work} ──live query of notes──► authority ◄── alice {list: home}
///      both write 4 notes in turn, each accepted
/// alice {list: work} ──one transaction: reads notes, reads notes──► its 4 notes, twice
/// ```
#[test]
fn both_reads_of_a_transaction_beside_a_live_query_return_the_sessions_own_rows() {
    let server = authority();
    let work = block_on(Db::open(config(1, alice()))).unwrap();
    let home = block_on(Db::open(config(2, alice()))).unwrap();
    let _work_link = connect(&server, &work, "work");
    let _home_link = connect(&server, &home, "home");
    let every = work.prepare_query(&Query::from("notes")).unwrap();
    let _live = block_on(work.subscribe(&every, ReadOpts::default())).unwrap();
    pump(&server, &[&work, &home]);
    let own = write_in_turn(&server, &work, &home, 1);

    assert_eq!(
        read_twice_in_a_transaction(&server, &work),
        [own.clone(), own]
    );
}

/// A live query of every note, and the rows it has shown its reader.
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

    /// The rows it shows once it caught up with its events.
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

/// Every note read twice in one transaction: both results.
fn read_twice_in_a_transaction(server: &Db, db: &Db) -> Vec<Vec<RowUuid>> {
    let every = db.prepare_query(&Query::from("notes")).unwrap();
    let open = jazz::tools::OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    let reads = (0..2)
        .map(|_| {
            let rows = drive(server, &[db], db.tx_ref(open).all_prepared(&every)).unwrap();
            sorted(rows.iter().map(|row| row.row_uuid()))
        })
        .collect();
    db.abandon_transaction_handle(open).unwrap();
    reads
}

/// A replica whose store keeps the position a live query settled at while
/// two sessions of its account wrote is reopened: `read`, the first read
/// after that, returns every row of the session each time, the live query
/// shows them, and both hold after one more reopen.
fn a_reopened_replica_is_repaired_by(read: impl Fn(&Db, &Db) -> Vec<Vec<RowUuid>>) {
    let server = authority();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("work.db");
    let home = block_on(Db::open(config(2, alice()))).unwrap();
    let _home_link = connect(&server, &home, "home");
    let own = {
        let work = open_file(&path);
        let _link = connect(&server, &work, "work");
        let _live = Live::open(&work);
        pump(&server, &[&work, &home]);
        write_in_turn(&server, &work, &home, 1)
    };

    for opened in ["reopened", "reopened again"] {
        let work = open_file(&path);
        let _link = connect(&server, &work, "work");
        let mut live = Live::open(&work);
        pump(&server, &[&work, &home]);
        if opened == "reopened again" {
            assert_eq!(live.shown(), own, "the live query, {opened}, before a read");
        }
        for rows in read(&server, &work) {
            assert_eq!(rows, own, "the read, {opened}");
        }
        pump(&server, &[&work, &home]);
        assert_eq!(live.shown(), own, "the live query, {opened}");
        assert_eq!(local(&work), own, "the replica, {opened}");
    }
}

/// Contract: a one-shot read repairs a replica that stored the position a
/// live query settled at without some of its session's rows.
///
/// ```text
/// alice {list: work} ──live query──► both write 4 notes in turn ──► closes
/// reopens, live query ──reads notes once──► 4 notes; the live query shows them
/// reopens, live query shows them ──reads notes once──► 4 notes
/// ```
#[test]
fn a_one_shot_read_repairs_a_reopened_replica() {
    a_reopened_replica_is_repaired_by(|server, work| vec![read_once(server, work)]);
}

/// Contract: the same for a transaction's first and second read of the
/// query.
///
/// ```text
/// alice {list: work} ──live query──► both write 4 notes in turn ──► closes
/// reopens, live query ──one transaction reads notes twice──► 4 notes, twice
/// reopens, live query shows them ──reads twice again──► 4 notes, twice
/// ```
#[test]
fn a_transactions_reads_repair_a_reopened_replica() {
    a_reopened_replica_is_repaired_by(read_twice_in_a_transaction);
}
