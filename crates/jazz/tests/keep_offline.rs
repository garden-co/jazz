//! Keeping large values offline: a replica fetches the whole values of a
//! kept query's large columns ahead of reads, keeps its rows current
//! (rows that join it too), and keeps it across restarts
//! (`SPEC/19_large_values.md`).

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, ErrorCode, FileOptions, InsertOptions, SyncMessage, TransferProgress,
    TransferState, Transport, TransportError, UpdateOptions, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use common::{allow_all_policies, compile_schema};

/// Many leaves and more than one level of branches.
const BIG: usize = 300 * 1024 * 8;

fn config(node: u8, author: AuthorSubject) -> DbConfig {
    let docs = TableSchemaBuilder::new("docs")
        .column("title", ColumnType::Text)
        .column("blob", ColumnType::Bytea)
        .column("count", ColumnType::Boolean)
        .policies(allow_all_policies());
    DbConfig::new(
        compile_schema(&SchemaBuilder::new().table(docs).build()),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn open(node: u8, author: AuthorSubject) -> Db {
    block_on(Db::open(config(node, author))).unwrap()
}

fn user(n: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([n; 16])
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn blob(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    log: Rc<RefCell<Vec<&'static str>>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        let kind = match &message {
            SyncMessage::ChunkRequests { .. } => "requests",
            SyncMessage::Chunks { .. } => "chunks",
            _ => "other",
        };
        self.log.borrow_mut().push(kind);
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

type Log = Rc<RefCell<Vec<&'static str>>>;

fn connect(server: &Db, client: &Db, identity: AuthorSubject) -> Log {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let log = Rc::new(RefCell::new(Vec::new()));
    let _ = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        log: log.clone(),
    })));
    server
        .accept_subscriber(
            Box::new(Pipe {
                out: down,
                inbound: up,
                log: log.clone(),
            }),
            identity,
        )
        .unwrap();
    log
}

fn pump(server: &Db, client: &Db) {
    for _ in 0..16 {
        block_on(client.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    block_on(client.tick()).unwrap();
}

fn requests(log: &Log) -> usize {
    log.borrow()
        .iter()
        .filter(|kind| **kind == "requests")
        .count()
}

fn insert(db: &Db, n: u8, bytes: Vec<u8>) {
    block_on(db.insert(
        "docs",
        BTreeMap::from([
            ("title".to_owned(), Value::String(format!("doc {n}"))),
            ("blob".to_owned(), Value::Bytes(bytes)),
            ("count".to_owned(), Value::Bool(false)),
        ]),
        InsertOptions {
            row_id: Some(row(n)),
            ..Default::default()
        },
    ))
    .unwrap();
}

/// The download progress of row `n`'s blob; `None` while the row is not
/// held here.
fn status(db: &Db, n: u8) -> Option<TransferProgress> {
    match block_on(db.download_progress("docs", row(n), "blob")) {
        Ok(progress) => progress,
        Err(error) if error.code == ErrorCode::NotObserved => None,
        Err(error) => panic!("{error:?}"),
    }
}

fn complete(progress: TransferProgress) -> bool {
    progress.state == TransferState::Done && progress.done_bytes == progress.total_bytes
}

/// Read the whole value without ticking: it succeeds only if every node
/// is already here.
fn read_whole(db: &Db, n: u8, len: usize) -> Result<Vec<u8>, jazz::db::Error> {
    block_on(db.read_value_range("docs", row(n), "blob", 0..len as u64))
}

#[test]
fn a_kept_value_is_fetched_whole_without_a_read() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let log = connect(&server, &alice, user(1));
    let value = blob(1, BIG);
    insert(&server, 1, value.clone());

    let kept = block_on(alice.keep_offline("docs", row(1), &["blob"])).unwrap();
    pump(&server, &alice);

    let got = status(&alice, 1).expect("the row arrived with the kept read");
    assert!(complete(got), "{got:?}");
    assert_eq!(got.total_bytes, BIG as u64);
    let (held, _) = alice.large_value_nodes_for_test().unwrap();
    let (total, _) = server.large_value_nodes_for_test().unwrap();
    assert_eq!(held, total, "every node of the value is here");
    assert!(alice.kept_attached_for_test(kept));
    assert_eq!(
        block_on(alice.keep_offline("docs", row(1), &["blob", "blob"])).unwrap(),
        kept,
        "keeping the same thing again finds it"
    );

    // A full read now needs no pull: it answers at once, with no tick.
    assert_eq!(read_whole(&alice, 1, BIG).unwrap(), value);

    // A complete pin costs no pulls on later ticks.
    log.borrow_mut().clear();
    pump(&server, &alice);
    assert_eq!(requests(&log), 0, "{:?}", log.borrow());
}

#[test]
fn a_new_version_of_a_kept_value_is_fetched_too() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let _log = connect(&server, &alice, user(1));
    insert(&server, 1, blob(1, BIG));
    block_on(alice.keep_offline("docs", row(1), &["blob"])).unwrap();
    pump(&server, &alice);
    assert!(complete(status(&alice, 1).unwrap()));

    let next = blob(2, BIG + 4096);
    block_on(server.update(
        "docs",
        row(1),
        BTreeMap::from([("blob".to_owned(), Value::Bytes(next.clone()))]),
        UpdateOptions::default(),
    ))
    .unwrap();
    pump(&server, &alice);

    let got = status(&alice, 1).unwrap();
    assert_eq!(got.total_bytes, next.len() as u64);
    assert!(complete(got), "{got:?}");
    assert_eq!(read_whole(&alice, 1, next.len()).unwrap(), next);
}

#[test]
fn releasing_stops_fetching_and_keeps_what_was_fetched() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let _log = connect(&server, &alice, user(1));
    insert(&server, 1, blob(1, BIG));
    insert(&server, 2, blob(2, BIG));
    let one = block_on(alice.keep_offline("docs", row(1), &["blob"])).unwrap();
    let two = block_on(alice.keep_offline("docs", row(2), &["blob"])).unwrap();
    assert_ne!(one, two);
    block_on(alice.release_offline(two)).unwrap();
    pump(&server, &alice);

    let kept = block_on(alice.kept_offline()).unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].id, one);
    assert_eq!(kept[0].columns, vec!["blob".to_owned()]);
    assert!(!alice.kept_attached_for_test(two));
    assert!(complete(status(&alice, 1).unwrap()));
    // Row 2 was released before any tick: nothing of it was asked for.
    assert_eq!(status(&alice, 2), None);

    // Releasing releases the read; what was fetched stays.
    block_on(alice.release_offline(one)).unwrap();
    block_on(alice.release_offline(one)).unwrap();
    assert!(!alice.kept_attached_for_test(one));
    assert!(block_on(alice.kept_offline()).unwrap().is_empty());
    assert!(complete(status(&alice, 1).unwrap()));
}

#[test]
fn a_kept_query_fetches_its_rows_and_rows_that_join_it() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let log = connect(&server, &alice, user(1));
    insert(&server, 1, blob(1, BIG));
    insert(&server, 2, blob(2, BIG / 2));
    let query = Query::from("docs").filter(eq(col("count"), lit(Value::Bool(false))));
    let kept = block_on(alice.keep_offline_query(&alice.prepare_query(&query).unwrap(), &["blob"]))
        .unwrap();
    pump(&server, &alice);
    assert!(complete(status(&alice, 1).unwrap()));
    assert!(complete(status(&alice, 2).unwrap()));
    let sum = block_on(alice.kept_progress(kept)).unwrap().unwrap();
    assert_eq!(sum.total_bytes, (BIG + BIG / 2) as u64);
    assert!(complete(sum), "{sum:?}");

    // A row that joins the query later is fetched too.
    let three = blob(3, BIG);
    insert(&server, 3, three.clone());
    pump(&server, &alice);
    assert!(complete(status(&alice, 3).unwrap()));
    assert_eq!(read_whole(&alice, 3, BIG).unwrap(), three);

    // Once everything is here, ticks ask for nothing.
    log.borrow_mut().clear();
    pump(&server, &alice);
    assert_eq!(requests(&log), 0, "{:?}", log.borrow());
}

#[test]
fn keeping_needs_at_least_one_column() {
    let alice = open(1, user(1));
    let error = block_on(
        alice.keep_offline_query(&alice.prepare_query(&Query::from("docs")).unwrap(), &[]),
    )
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::Query, "{error:?}");
    assert!(block_on(alice.kept_offline()).unwrap().is_empty());
}

#[test]
fn download_progress_reports_partly_held_values() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let _log = connect(&server, &alice, user(1));
    insert(&server, 1, blob(1, BIG));
    // A read of a small range pulls only its path.
    let mut stream = block_on(
        alice.subscribe(
            &alice
                .prepare_query(&jazz::query::Query::from("docs").select(["title"]))
                .unwrap(),
            Default::default(),
        ),
    )
    .unwrap();
    pump(&server, &alice);
    while stream.try_next_event().is_some() {}
    let none = status(&alice, 1).unwrap();
    assert_eq!(none.done_bytes, 0, "{none:?}");
    let _ = block_on(alice.read_value_range("docs", row(1), "blob", 0..100));
    pump(&server, &alice);
    let some = status(&alice, 1).unwrap();
    assert!(
        some.done_bytes > 0 && !complete(some),
        "a range read holds part of the value: {some:?}"
    );
}

#[test]
fn only_large_capable_columns_can_be_kept() {
    let alice = open(1, user(1));
    let error = block_on(alice.keep_offline("docs", row(1), &["count"])).unwrap_err();
    assert_eq!(error.code, ErrorCode::Schema, "{error:?}");
    let error = block_on(alice.keep_offline("docs", row(1), &["nope"])).unwrap_err();
    assert!(
        matches!(error.code, ErrorCode::Schema | ErrorCode::Query),
        "{error:?}"
    );
    assert!(block_on(alice.kept_offline()).unwrap().is_empty());
}

#[test]
fn a_pin_survives_a_restart_and_resumes_fetching() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("alice.sqlite");
    let server = open(0, AuthorSubject::SYSTEM);
    insert(&server, 1, blob(1, BIG));
    {
        let alice = block_on(Db::open_at(
            config(1, user(1)),
            &path,
            FileOptions::default(),
        ))
        .unwrap();
        block_on(alice.keep_offline("docs", row(1), &["blob"])).unwrap();
        // Closed before it ever connected.
        block_on(alice.close()).unwrap();
    }
    let alice = block_on(Db::open_at(
        config(1, user(1)),
        &path,
        FileOptions::default(),
    ))
    .unwrap();
    let kept = block_on(alice.kept_offline()).unwrap();
    assert_eq!(kept.len(), 1);
    assert!(!alice.kept_attached_for_test(kept[0].id));
    let _log = connect(&server, &alice, user(1));
    pump(&server, &alice);
    assert!(alice.kept_attached_for_test(kept[0].id));
    assert!(complete(status(&alice, 1).unwrap()));
}
