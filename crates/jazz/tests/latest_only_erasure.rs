//! Erasing rows of latest-only tables (SPEC 4 §4.9, §4.11): whatever state a
//! row is in, live, deleted, or deleted by an older core that kept a copy in
//! history, [`Db::erase_rows`] leaves nothing of its content in any table of
//! the authority's store, nor of a replica's or relay's once it syncs, and
//! no write brings the row back.
//!
//! No public API shows what a store still holds, so these tests search every
//! column of every table in the SQLite files for the erased content.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, InsertOptions, ReadOpts, Reason, SyncMessage, Transport,
    TransportError, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use crate::common::{allow_all_policies, compile_schema};

/// What the erased row says, in its keyed `doc` and its `cursor`.
const SECRET: &str = "whistleblower";

/// `presence(doc, cursor)`, latest-only, indexed on `doc`.
fn schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("presence")
                    .column("doc", ColumnType::Text)
                    .column("cursor", ColumnType::Text)
                    .policies(allow_all_policies())
                    .latest_only(),
            )
            .build(),
    )
}

fn open_at(node: u8, path: &Path) -> Db {
    block_on(Db::open_at(
        DbConfig::new(
            schema(),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author: AuthorSubject::SYSTEM,
            },
        ),
        path,
        FileOptions::default(),
    ))
    .unwrap()
}

fn authority_at(path: &Path) -> Db {
    let db = open_at(0, path);
    block_on(db.set_authority()).unwrap();
    db
}

struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        jazz::wire::current_wire_features()
    }
}

fn link(client: &Db, server: &Db) -> jazz::db::Upstream {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let link = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
    })));
    server
        .accept_subscriber(
            Box::new(Pipe {
                out: down,
                inbound: up,
            }),
            AuthorSubject::SYSTEM,
        )
        .unwrap();
    link
}

/// Tick `dbs` in turn until messages have crossed every link both ways.
fn pump(dbs: &[&Db]) {
    for _ in 0..8 {
        for db in dbs {
            block_on(db.tick()).unwrap();
        }
    }
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn cells(doc: &str, cursor: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("doc".to_owned(), Value::String(doc.to_owned())),
        ("cursor".to_owned(), Value::String(cursor.to_owned())),
    ])
}

fn insert(db: &Db, id: RowUuid, doc: &str, cursor: &str) {
    block_on(db.insert(
        "presence",
        cells(doc, cursor),
        InsertOptions {
            row_id: Some(id),
            ..Default::default()
        },
    ))
    .unwrap();
}

fn update(db: &Db, id: RowUuid, cursor: &str) {
    let patch = BTreeMap::from([("cursor".to_owned(), Value::String(cursor.to_owned()))]);
    block_on(db.update("presence", id, patch, Default::default())).unwrap();
}

fn delete(db: &Db, id: RowUuid) {
    block_on(db.delete("presence", id, Default::default())).unwrap();
}

fn with_deleted() -> ReadOpts {
    let mut opts = ReadOpts::default();
    opts.read_view.include_deleted = true;
    opts
}

/// The ids of `presence` rows `opts` reads, in id order.
fn ids(db: &Db, opts: ReadOpts) -> Vec<RowUuid> {
    let prepared = db.prepare_query(&Query::from("presence")).unwrap();
    let mut ids: Vec<_> = block_on(db.all(&prepared, opts))
        .unwrap()
        .iter()
        .map(|row| row.row_uuid())
        .collect();
    ids.sort();
    ids
}

/// Every `table.column` of the store at `path` with a value containing
/// `needle`, as text or bytes.
fn holds(path: &Path, needle: &str) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut found = Vec::new();
    let tables: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type = 'table'")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    for table in tables {
        let columns: Vec<String> = conn
            .prepare("SELECT name FROM pragma_table_info(?1)")
            .unwrap()
            .query_map([&table], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        for column in columns {
            let sql = format!(
                "SELECT count(*) FROM \"{table}\" WHERE instr(CAST(\"{column}\" AS BLOB), ?1) > 0"
            );
            let hits: i64 = conn
                .query_row(&sql, [needle.as_bytes()], |row| row.get(0))
                .unwrap();
            if hits > 0 {
                found.push(format!("{table}.{column}"));
            }
        }
    }
    found
}

fn stored_table(conn: &rusqlite::Connection) -> String {
    conn.query_row(
        "SELECT stored_tbl FROM _jazz_names WHERE tbl = 'presence' AND col = '' LIMIT 1",
        [],
        |row| row.get(0),
    )
    .unwrap()
}

/// Put a copy of row `id`'s current version into history, as cores before
/// jazz#6759 left one behind when they deleted a latest-only row.
fn keep_a_history_copy(path: &Path, id: RowUuid) {
    let conn = rusqlite::Connection::open(path).unwrap();
    let stored = stored_table(&conn);
    let columns = |table: &str| -> Vec<String> {
        conn.prepare("SELECT name FROM pragma_table_info(?1)")
            .unwrap()
            .query_map([table], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    let current = columns(&stored);
    let shared: Vec<String> = columns(&format!("{stored}__h"))
        .into_iter()
        .filter(|column| current.contains(column))
        .map(|column| format!("\"{column}\""))
        .collect();
    // An accepted superseded version: no writer of its own, not deleted.
    let values: Vec<String> = shared
        .iter()
        .map(|column| match column.as_str() {
            "\"_writer\"" => "X''".to_owned(),
            "\"_state\"" => "0".to_owned(),
            "\"_clock\"" => "\"_clock\" - 1".to_owned(),
            column => column.to_owned(),
        })
        .collect();
    let copied = conn
        .execute(
            &format!(
                "INSERT INTO \"{stored}__h\" ({}) SELECT {} FROM \"{stored}\" WHERE id = ?1",
                shared.join(", "),
                values.join(", ")
            ),
            [id.0.as_bytes().to_vec()],
        )
        .unwrap();
    assert_eq!(copied, 1);
}

/// A live row, a deleted one, and one an older core deleted, each holding
/// the secret. Erasing them leaves it in no table of the store, and none of
/// them reads back, deleted rows included. A fourth row is untouched.
#[test]
fn erasing_leaves_no_content_whatever_state_the_row_is_in() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("authority.sqlite");
    let db = authority_at(&path);
    for id in 1..=3 {
        insert(&db, row(id), SECRET, "0");
        update(&db, row(id), &format!("{SECRET} 1"));
    }
    insert(&db, row(4), "a", "0");
    delete(&db, row(2));
    delete(&db, row(3));
    block_on(db.tick()).unwrap();
    drop(db);
    keep_a_history_copy(&path, row(3));
    assert!(holds(&path, SECRET).iter().any(|at| at.contains("__h.")));

    let db = authority_at(&path);
    let erased = block_on(db.erase_rows("presence", &[row(1), row(2), row(3)])).unwrap();
    block_on(db.tick()).unwrap();

    assert_eq!(erased.rows, [row(1), row(2), row(3)]);
    assert_eq!(ids(&db, with_deleted()), [row(4)]);
    drop(db);
    assert_eq!(holds(&path, SECRET), Vec::<String>::new());
}

/// The authority, a relay and Bob behind it, all holding the secret row,
/// which Bob reads with deleted rows included.
struct Chain {
    server: Db,
    relay: Db,
    bob: Db,
    bobs_link: jazz::db::Upstream,
    paths: Vec<PathBuf>,
    _kept: (
        tempfile::TempDir,
        jazz::db::Upstream,
        jazz::db::SubscriptionStream,
    ),
}

fn chain() -> Chain {
    let dir = tempfile::tempdir().unwrap();
    let paths: Vec<_> = ["server", "relay", "bob"]
        .iter()
        .map(|name| dir.path().join(format!("{name}.sqlite")))
        .collect();
    let server = authority_at(&paths[0]);
    let relay = open_at(1, &paths[1]);
    let bob = open_at(2, &paths[2]);
    bob.track_upstream_rejections();
    let relays_link = link(&relay, &server);
    let bobs_link = link(&bob, &relay);
    let all = bob.prepare_query(&Query::from("presence")).unwrap();
    let sub = block_on(bob.subscribe(&all, with_deleted())).unwrap();
    insert(&server, row(1), SECRET, "0");
    insert(&server, row(2), "a", "0");
    pump(&[&bob, &relay, &server]);
    update(&server, row(1), &format!("{SECRET} 1"));
    pump(&[&bob, &relay, &server]);
    assert_eq!(ids(&bob, ReadOpts::default()), [row(1), row(2)]);
    for path in &paths {
        assert_ne!(holds(path, SECRET), Vec::<String>::new(), "{path:?}");
    }
    Chain {
        server,
        relay,
        bob,
        bobs_link,
        paths,
        _kept: (dir, relays_link, sub),
    }
}

/// The backend erases a row a relay and Bob's device hold, live or already
/// deleted. Bob's read, which shows deleted rows, loses it, and its content
/// leaves all three stores.
#[test]
fn an_erasure_reaches_the_relay_and_the_device_behind_it() {
    for deleted_first in [false, true] {
        let chain = chain();
        let (server, relay, bob) = (&chain.server, &chain.relay, &chain.bob);
        if deleted_first {
            delete(server, row(1));
            pump(&[bob, relay, server]);
            assert_eq!(ids(bob, with_deleted()), [row(1), row(2)]);
        }

        block_on(server.erase_rows("presence", &[row(1)])).unwrap();
        pump(&[bob, relay, server]);

        assert_eq!(ids(bob, with_deleted()), [row(2)], "{deleted_first}");
        for path in &chain.paths {
            assert_eq!(
                holds(path, SECRET),
                Vec::<String>::new(),
                "deleted first: {deleted_first}, {path:?}"
            );
        }
    }
}

/// Bob writes the row offline while the backend erases it: an edit, a
/// delete, or a restore of a deleted row. Each is
/// refused with `row_erased` when he reconnects, and the content returns to
/// neither the authority nor the relay. His edit of another row applies.
#[test]
fn an_offline_write_does_not_bring_an_erased_row_back() {
    type Write = fn(&Db);
    let writes: [(&str, bool, Write); 3] = [
        ("edit", false, |bob| {
            update(bob, row(1), &format!("{SECRET} bob"))
        }),
        ("delete", false, |bob| delete(bob, row(1))),
        ("restore", true, |bob| {
            let restored = cells(SECRET, "bob");
            block_on(bob.restore("presence", row(1), Some(restored), Default::default())).unwrap();
        }),
    ];
    for (name, deleted_first, write) in writes {
        let chain = chain();
        let (server, relay, bob) = (&chain.server, &chain.relay, &chain.bob);
        if deleted_first {
            delete(server, row(1));
            pump(&[bob, relay, server]);
        }
        assert!(bob.detach_connection(&chain.bobs_link));
        block_on(server.erase_rows("presence", &[row(1)])).unwrap();
        pump(&[relay, server]);
        write(bob);
        update(bob, row(2), "bob");
        let _again = link(bob, relay);
        pump(&[bob, relay, server]);

        let rejected = block_on(bob.rejected_transactions()).unwrap();
        assert_eq!(rejected.len(), 1, "{name}: {rejected:?}");
        assert_eq!(
            rejected[0].error.reason,
            Some(Reason::RowErased),
            "{name}: {rejected:?}"
        );
        for db in [server, bob] {
            assert_eq!(ids(db, with_deleted()), [row(2)], "{name}");
        }
        let edited =
            Query::from("presence").filter(eq(col("cursor"), lit(Value::String("bob".to_owned()))));
        let edited = server.prepare_query(&edited).unwrap();
        assert_eq!(
            block_on(server.all(&edited, ReadOpts::default()))
                .unwrap()
                .len(),
            1,
            "{name}"
        );
        for path in &chain.paths[..2] {
            assert_eq!(
                holds(path, SECRET),
                Vec::<String>::new(),
                "{name}: {path:?}"
            );
        }
    }
}
