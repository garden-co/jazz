//! The disk fails while a client reads what it is about to send. What it had
//! not sent yet stays queued in its order, and goes out on a later tick.

use std::collections::BTreeMap;
use std::path::Path;

use jazz::db::{
    Db, DbConfig, DbIdentity, Error, FileOptions, Journal, ReadOpts, ReadTier, Upstream, block_on,
    duplex,
};
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::query::{Query, col, eq, in_list, lit};
use jazz::records::Value;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use crate::common::{allow_all_policies, compile_schema, failing_disk};

fn config(node: u8, author: AuthorSubject) -> DbConfig {
    let schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("notes")
                .column("title", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .build();
    let node = NodeUuid::from_bytes([node; 16]);
    DbConfig::new(compile_schema(&schema), DbIdentity { node, author })
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

/// Alice's store, on the disk that fails.
fn open(path: &Path, journal: Journal, synchronous_full: bool) -> Db {
    failing_disk::register();
    let options = FileOptions {
        synchronous_full,
        journal,
        vfs: Some(failing_disk::NAME),
        ..FileOptions::default()
    };
    let db = block_on(Db::open_at(config(1, alice()), path, options)).unwrap();
    block_on(db.become_replica());
    db
}

fn server() -> Db {
    let config = config(0xee, AuthorSubject::SYSTEM);
    block_on(Db::open_history_complete(config)).unwrap()
}

fn connect(client: &Db, server: &Db) -> Upstream {
    let (up, down) = duplex();
    let upstream = block_on(client.connect_upstream(up));
    block_on(server.accept_subscriber(down, alice())).unwrap();
    upstream
}

fn pump(client: &Db, server: &Db) {
    for _ in 0..20 {
        for db in [client, server, client] {
            block_on(db.tick()).unwrap();
        }
    }
}

fn title(title: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("title".to_owned(), Value::String(title.to_owned()))])
}

fn insert(db: &Db, text: &str) -> Result<u64, Error> {
    let receipt = block_on(db.insert("notes", title(text), Default::default()))?;
    Ok(receipt.mergeable_tx_id())
}

/// The start of each note, by the position in which `server` took it: every
/// version counts.
fn taken(server: &Db) -> Vec<String> {
    let notes = server.prepare_query(&Query::from("notes")).unwrap();
    let ids = block_on(server.all(&notes, ReadOpts::default())).unwrap();
    let ids = ids.iter().map(|row| lit(Value::Uuid(row.row_uuid().0)));
    let query = Query::from("history.notes")
        .filter(in_list(col("id"), ids.collect::<Vec<_>>()))
        .select(["title", "$acceptedAt"]);
    let query = server.prepare_query(&query).unwrap();
    let rows = block_on(server.all(&query, ReadOpts::default())).unwrap();
    let mut taken: Vec<(u64, String)> = rows
        .iter()
        .map(|row| {
            let at = match row.cell("$acceptedAt") {
                Some(Value::Nullable(Some(at))) => *at,
                Some(at) => at,
                None => panic!("a version without its position"),
            };
            let Value::U64(at) = at else { panic!("{at:?}") };
            (at, start(row.cell("title")))
        })
        .collect();
    taken.sort();
    taken.into_iter().map(|(_, title)| title).collect()
}

fn start(title: Option<Value>) -> String {
    match title {
        Some(Value::String(text)) => text.chars().take(2).collect(),
        other => panic!("{other:?}"),
    }
}

/// Alice comes back online with short and long notes to upload and a live read
/// to ask, which brings her a long note of the server's. Each disk operation
/// of her first ticks fails in turn. Without another write, a new link or a
/// restart, the server takes each of her notes once, in the order she wrote
/// them. When the disk failed before anything came back over the link, she
/// sees them all beside the server's note, and nothing waits.
///
/// ```text
/// alice: a1 (short) ─ a2 (long) ─ a3 (short) ─ a4 (long) ─ online (disk ✗) ─ tick ──► server: s1 a1 a2 a3 a4
/// ```
#[test]
fn what_a_client_could_not_send_after_a_disk_error_goes_out_later() {
    const THREADS: u32 = 4;
    let failures: Vec<[u32; 2]> = std::thread::scope(|threads| {
        // The failing disk is each thread's own.
        let running: Vec<_> = [Journal::Wal, Journal::Rollback]
            .into_iter()
            .flat_map(|journal| (1..=THREADS).map(move |first| (journal, first)))
            .map(|(journal, first)| {
                let nths = (first..).step_by(THREADS as usize);
                threads.spawn(move || send_on_failing_disk(journal, nths))
            })
            .collect();
        running
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect()
    });
    for when in [0, 1] {
        assert!(failures.iter().any(|failures| failures[when] > 0));
    }
}

/// The same, for the `nths` disk operations, until there are none: how many
/// failed after something came back over the link, and before.
fn send_on_failing_disk(journal: Journal, nths: impl Iterator<Item = u32>) -> [u32; 2] {
    let long = |start: &str| format!("{start} {}", "long ".repeat(30_000));
    let mut failures = [0, 0];
    for nth in nths {
        let case = format!("{journal:?}, {nth}");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alice.sqlite");
        let alice = open(&path, journal, false);
        for text in ["a1", &long("a2"), "a3", &long("a4")] {
            insert(&alice, text).unwrap();
        }
        drop(alice);
        // Opened again, she reads the notes' text from the disk.
        let alice = open(&path, journal, false);
        let server = server();
        insert(&server, &long("s1")).unwrap();
        let up = connect(&alice, &server);
        let query = alice.prepare_query(&Query::from("notes")).unwrap();
        let opts = ReadOpts {
            tier: ReadTier::LocalFirst,
            ..ReadOpts::default()
        };
        let _live = block_on(alice.subscribe(&query, opts)).unwrap();
        failing_disk::fail(nth, false);
        // Nothing has come over the link yet: she only sends.
        let _ = block_on(alice.tick());
        let sending = failing_disk::failed();
        for _ in 0..3 {
            // The server's store is in memory: no disk to fail.
            block_on(server.tick()).unwrap();
            let _ = block_on(alice.tick());
        }
        if !failing_disk::stop() {
            break;
        }
        failures[usize::from(sending)] += 1;
        pump(&alice, &server);
        assert_eq!(taken(&server), ["s1", "a1", "a2", "a3", "a4"], "{case}");
        if !sending {
            // What went out may go again on a new link, as the same
            // writes.
            drop(up);
            let _up = connect(&alice, &server);
            pump(&alice, &server);
            assert_eq!(taken(&server).len(), 5, "{case}");
            assert_eq!(alice.pending_upload_count(), 0, "{case}");
            continue;
        }
        assert_eq!(alice.pending_upload_count(), 0, "{case}");
        let rows = block_on(alice.all(&query, ReadOpts::default())).expect(&case);
        let mut shown: Vec<String> = rows.iter().map(|row| start(row.cell("title"))).collect();
        shown.sort();
        assert_eq!(shown, ["a1", "a2", "a3", "a4", "s1"], "{case}");
    }
    failures
}

/// Overwrites the stored text of the store at `path` that `bytes` are, or puts
/// it back: what was there.
fn overwrite(path: &Path, hash: &[u8], bytes: &[u8]) -> Vec<u8> {
    let store = rusqlite::Connection::open(path).unwrap();
    let was = store
        .query_row(
            "SELECT bytes FROM _jazz_lv_node WHERE hash = ?1",
            [hash],
            |row| row.get(0),
        )
        .unwrap();
    store
        .execute(
            "UPDATE _jazz_lv_node SET bytes = ?2 WHERE hash = ?1",
            (hash, bytes),
        )
        .unwrap();
    was
}

/// The text of one of Alice's waiting notes is damaged on her disk. The note
/// she wrote before it is uploaded, and her list brings the server's note. The
/// failed read is reported once, not on every tick or link, and the damaged
/// note and the one after it stay pending. Once the text is readable again,
/// both are uploaded, in order.
///
/// ```text
/// alice: a1 ─ a2 (long, damaged) ─ a3 ─ online ─► server: s1 a1
///                 └── readable again ───────────► server: s1 a1 a2 a3
/// ```
#[test]
fn a_damaged_text_holds_back_neither_earlier_writes_nor_reads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("alice.sqlite");
    let alice = open(&path, Journal::Wal, false);
    insert(&alice, "a1").unwrap();
    insert(&alice, &format!("a2 {}", "long ".repeat(30_000))).unwrap();
    insert(&alice, "a3").unwrap();
    drop(alice);
    let root: Vec<u8> = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT hash FROM _jazz_lv_node ORDER BY length(bytes) LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let text = overwrite(&path, &root, b"damaged");

    let alice = open(&path, Journal::Wal, false);
    let server = server();
    insert(&server, "s1").unwrap();
    let query = alice
        .prepare_query(
            &Query::from("notes")
                .select(["title"])
                .filter(eq(col("title"), lit("s1"))),
        )
        .unwrap();
    let opts = ReadOpts {
        tier: ReadTier::LocalFirst,
        ..ReadOpts::default()
    };
    let _live = block_on(alice.subscribe(&query, opts)).unwrap();
    let mut errors = 0;
    for _ in 0..2 {
        let _up = connect(&alice, &server);
        for _ in 0..20 {
            errors += usize::from(block_on(alice.tick()).is_err());
            block_on(server.tick()).unwrap();
        }
        assert!(!alice.owes_requests_sent(), "nothing asks for another tick");
    }
    assert_eq!(errors, 1);
    assert_eq!(taken(&server), ["s1", "a1"]);
    assert_eq!(alice.pending_upload_count(), 2);
    let listed = block_on(alice.all(&query, ReadOpts::default())).unwrap();
    assert_eq!(listed.len(), 1);
    drop((_live, alice));

    overwrite(&path, &root, &text);
    let alice = open(&path, Journal::Wal, false);
    let _up = connect(&alice, &server);
    pump(&alice, &server);
    assert_eq!(taken(&server), ["s1", "a1", "a2", "a3"]);
    assert_eq!(alice.pending_upload_count(), 0);
}
