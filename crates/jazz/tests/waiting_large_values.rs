//! Writes of long texts that wait for the server's answer (SPEC 19.8): a
//! client keeps what it needs to send them again until they settle.
//!
//! What a client stores for a write has no effect a public read shows, so
//! the test counts its stored chunks.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, InsertOptions, ReadOpts, ReadTier, SubscriptionStream,
    SyncMessage, Transport, TransportError, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{ColumnMergeStrategy, ColumnType, SchemaBuilder, TableName, TableSchemaBuilder};
use jazz::tx::DurabilityTier;

use crate::common::{allow_all_policies, compile_schema, duplex_transport::duplex};

/// Above the size from which texts are stored in chunks.
const LONG: usize = 100 * 1024;

/// `notes(body, title)`; `merged`: `body` merges concurrent text edits.
fn config(node: u8, author: AuthorSubject, merged: bool) -> DbConfig {
    let mut schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("notes")
                .column("body", ColumnType::Text)
                .column("title", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .build();
    if merged {
        let notes = schema.get_mut(&TableName::new("notes")).unwrap();
        let body = &mut notes.columns.columns[0];
        *body = body.clone().merge_strategy(ColumnMergeStrategy::Text);
    }
    DbConfig::new(
        compile_schema(&schema),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn open(node: u8, author: AuthorSubject, merged: bool) -> Db {
    let db = block_on(Db::open(config(node, author, merged))).unwrap();
    db.track_upstream_rejections();
    db
}

fn core(merged: bool) -> Db {
    let db = open(0, AuthorSubject::SYSTEM, merged);
    block_on(db.set_authority()).unwrap();
    db
}

fn user(n: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([n; 16])
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn text(seed: u64) -> String {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..LONG)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (b'a' + (state % 26) as u8) as char
        })
        .collect()
}

/// Connect `client` to `server` as `who`; a client connected before
/// reconnects.
fn connect(server: &Db, client: &Db, who: AuthorSubject) {
    let (up, down) = duplex();
    let _ = block_on(client.connect_upstream(up));
    block_on(server.accept_subscriber(down, who)).unwrap();
}

/// A connection whose uploads are lost on the way once `lossy`.
struct Lossy {
    link: Box<dyn Transport>,
    lossy: Rc<Cell<bool>>,
}

impl Transport for Lossy {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if self.lossy.get() {
            return Ok(());
        }
        self.link.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.link.try_recv()
    }
}

/// [`connect`], returning what makes the connection lose uploads.
fn connect_lossy(server: &Db, client: &Db, who: AuthorSubject) -> Rc<Cell<bool>> {
    let (link, down) = duplex();
    let lossy = Rc::new(Cell::new(false));
    let up = Lossy {
        link,
        lossy: lossy.clone(),
    };
    let _ = block_on(client.connect_upstream(Box::new(up)));
    block_on(server.accept_subscriber(down, who)).unwrap();
    lossy
}

fn tick(dbs: &[&Db]) {
    for _ in 0..16 {
        for db in dbs {
            block_on(db.tick()).unwrap();
        }
    }
}

fn watch(db: &Db) -> SubscriptionStream {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.subscribe(&query, ReadOpts::default())).unwrap()
}

fn cells(body: &str, title: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("body".to_owned(), Value::String(body.to_owned())),
        ("title".to_owned(), Value::String(title.to_owned())),
    ])
}

fn insert(db: &Db, n: u8, body: &str) {
    let options = InsertOptions {
        row_id: Some(row(n)),
        ..Default::default()
    };
    block_on(db.insert("notes", cells(body, "first"), options)).unwrap();
}

/// Returns the transaction, to wait for.
fn update(db: &Db, n: u8, cells: BTreeMap<String, Value>) -> u64 {
    let write = block_on(db.update("notes", row(n), cells, Default::default())).unwrap();
    write.mergeable_tx_id()
}

fn titled(title: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("title".to_owned(), Value::String(title.to_owned()))])
}

/// Note `n`'s body and title as `db` holds them.
fn note(db: &Db, n: u8) -> (String, String) {
    let query = Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(row(n).0))));
    let opts = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..Default::default()
    };
    let rows = block_on(db.all(&db.prepare_query(&query).unwrap(), opts)).unwrap();
    let cell = |name: &str| match rows[0].cell(name) {
        Some(Value::String(text)) => text.clone(),
        other => panic!("{name}: {other:?}"),
    };
    (cell("body"), cell("title"))
}

/// What the worker both tabs share goes through before the first reconnects.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Worker {
    Stays,
    Reopens,
    /// It opens an empty store, so it lacks the note the tabs edited.
    LosesItsStore,
}

/// `text` with other letters in its middle.
fn edited(text: &str, letters: &str) -> String {
    let half = text.len() / 2;
    [&text[..half], letters, &text[half + letters.len()..]].concat()
}

/// Two of Alice's tabs share a worker the core has yet to answer. The first
/// changes a note's long text and title, the second then changes the text,
/// and the first reconnects to the worker: its write and its later ones
/// settle all the same, also when the worker stopped meanwhile and opened its
/// store again, or an empty one. It then stores no text its rows do not hold.
///
/// ```text
/// first ───┐
///          ├──► worker ──(slow)──► core
/// second ──┘
/// ```
#[test]
fn a_write_whose_text_was_replaced_while_it_waited_still_settles() {
    let all = [Worker::Stays, Worker::Reopens, Worker::LosesItsStore]
        .into_iter()
        .flat_map(|then| [false, true].map(|middle| (then, middle)))
        .flat_map(|(then, middle)| {
            [(true, false), (false, false), (true, true)]
                .map(|(worker_has_it, merged)| (then, middle, worker_has_it, merged))
        });
    for (then, middle, worker_has_it, merged) in all {
        let case = format!(
            "{then:?}, in the middle: {middle}, worker has it: {worker_has_it}, merged: {merged}"
        );
        let changed = |seed: u64| {
            if middle {
                edited(&text(1), &text(seed)[..20])
            } else {
                text(seed)
            }
        };
        let core = core(merged);
        let dir = tempfile::tempdir().unwrap();
        let open_worker = |name: &str| {
            let path = dir.path().join(name);
            let config = config(5, user(1), merged);
            block_on(Db::open_at(config, &path, FileOptions::default())).unwrap()
        };
        let mut worker = open_worker("worker");
        let [first, second] = [6, 7].map(|node| open(node, user(1), merged));
        connect(&core, &worker, user(1));
        for tab in [&first, &second] {
            block_on(tab.set_non_durable_client());
            connect(&worker, tab, user(1));
        }
        insert(&core, 1, &text(1));
        insert(&core, 2, "short");
        let _views = [watch(&first), watch(&second)];
        tick(&[&first, &second, &worker, &core]);
        assert_eq!(note(&first, 1).0, text(1), "{case}");
        let nodes_of_one = block_on(first.large_value_nodes_for_test()).unwrap().0;
        let lossy = connect_lossy(&worker, &first, user(1));
        tick(&[&first, &worker]);
        lossy.set(!worker_has_it);

        let replaced = update(&first, 1, cells(&changed(2), "first tab's"));
        if worker_has_it {
            tick(&[&first, &worker, &second]);
            assert_eq!(note(&second, 1).0, changed(2), "{case}");
        }
        let body = BTreeMap::from([("body".to_owned(), Value::String(changed(3)))]);
        update(&second, 1, body);
        tick(&[&second, &worker, &first]);

        if then != Worker::Stays {
            drop(worker);
            worker = open_worker(match then {
                Worker::LosesItsStore => "empty",
                _ => "worker",
            });
            connect(&worker, &second, user(1));
            connect(&core, &worker, user(1));
        }
        connect(&worker, &first, user(1));
        tick(&[&first, &worker]);
        let later = update(&first, 2, titled("later"));
        tick(&[&first, &second, &worker, &core]);
        assert_eq!(note(&core, 2).1, "later", "{case}");
        for tx in [replaced, later] {
            block_on(first.wait_for_transaction(tx, DurabilityTier::Global)).unwrap();
        }
        let shown = note(&core, 1);
        assert_eq!(shown.1, "first tab's", "{case}");
        if !merged {
            // Whichever text reached the core last, whole.
            assert!([changed(2), changed(3)].contains(&shown.0), "{case}");
        }
        for tab in [&first, &second] {
            assert_eq!(note(tab, 1), shown, "{case}");
        }
        assert!(first.take_upstream_rejections().is_empty(), "{case}");

        // Each tree it still stores is one its rows hold.
        let (stored, held) = block_on(first.large_value_nodes_for_test()).unwrap();
        assert_eq!(stored, held * nodes_of_one, "{case}");
    }
}

/// As above, with a note the first tab just wrote: the core has not
/// seen its text when the second tab replaces it. The core answers again once
/// the first tab has reconnected and written again, and everything arrives.
///
/// ```text
/// first ───┐
///          ├──► worker ──(silent at first)──► core
/// second ──┘
/// ```
#[test]
fn a_new_note_whose_text_was_replaced_before_it_was_sent_arrives() {
    for (then, long) in [
        (Worker::Stays, false),
        (Worker::Stays, true),
        (Worker::Reopens, false),
        (Worker::Reopens, true),
    ] {
        let case = format!("{then:?}, replaced by a long text: {long}");
        let core = core(false);
        let dir = tempfile::tempdir().unwrap();
        let open_worker = || {
            let config = config(5, user(1), false);
            let path = dir.path().join("worker");
            block_on(Db::open_at(config, &path, FileOptions::default())).unwrap()
        };
        let mut worker = open_worker();
        let [first, second] = [6, 7].map(|node| open(node, user(1), false));
        connect(&core, &worker, user(1));
        for tab in [&first, &second] {
            block_on(tab.set_non_durable_client());
            connect(&worker, tab, user(1));
        }
        let _views = [watch(&first), watch(&second)];
        tick(&[&first, &second, &worker, &core]);

        insert(&first, 1, &text(1));
        tick(&[&first, &worker, &second]);
        assert_eq!(note(&second, 1).0, text(1), "{case}");
        let nodes_of_one = block_on(first.large_value_nodes_for_test()).unwrap().0;
        let replacing = if long { text(2) } else { "short".to_owned() };
        let body = BTreeMap::from([("body".to_owned(), Value::String(replacing.clone()))]);
        update(&second, 1, body);
        tick(&[&second, &worker, &first]);
        assert_eq!(note(&first, 1).0, replacing, "{case}");

        if then == Worker::Reopens {
            drop(worker);
            worker = open_worker();
            connect(&worker, &second, user(1));
        }
        connect(&worker, &first, user(1));
        tick(&[&first, &second, &worker]);
        insert(&first, 2, "later");
        tick(&[&first, &second, &worker]);
        connect(&core, &worker, user(1));
        tick(&[&first, &second, &worker, &core]);

        for db in [&core, &first, &second] {
            assert_eq!(note(db, 1).0, replacing, "{case}");
            assert_eq!(note(db, 2).0, "later", "{case}");
        }
        assert_eq!(first.pending_upload_count(), 0, "{case}");
        assert!(first.take_upstream_rejections().is_empty(), "{case}");

        // Each tree it still stores is one its rows hold.
        let (stored, held) = block_on(first.large_value_nodes_for_test()).unwrap();
        assert_eq!(held, u64::from(long), "{case}");
        assert_eq!(stored, held * nodes_of_one, "{case}");
    }
}
