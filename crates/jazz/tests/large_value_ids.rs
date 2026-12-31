//! The ids of stored large values only go up.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::common::{allow_all_policies, compile_schema};
use jazz::db::{Db, DbConfig, DbIdentity, FileOptions, InsertOptions, ReadOpts, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};

const ISSUED: &str = "SELECT v FROM _jazz_meta WHERE k = 'lv_epoch.v1'";
/// Cells of one stored value: a cell is `id * SPAN + n`.
const SPAN: i64 = 4096;

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("jazz-lv-ids-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn store(&self) -> PathBuf {
        self.0.join("store.sqlite")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(path: &Path) -> Db {
    let docs = TableSchemaBuilder::new("docs")
        .column("title", ColumnType::Text)
        .column("body", ColumnType::Text)
        .policies(allow_all_policies());
    let config = DbConfig::new(
        compile_schema(&SchemaBuilder::new().table(docs).build()),
        DbIdentity {
            node: NodeUuid::from_bytes([1; 16]),
            author: AuthorSubject::SYSTEM,
        },
    );
    let db = block_on(Db::open_at(config, path, FileOptions::default())).unwrap();
    block_on(db.set_authority()).unwrap();
    db
}

fn text(n: usize) -> String {
    (0..20_000).map(|i| format!("{n}-{i} ")).collect()
}

fn doc(n: usize) -> (RowUuid, BTreeMap<String, Value>) {
    let cells = BTreeMap::from([
        ("title".to_owned(), Value::String(format!("doc {n}"))),
        ("body".to_owned(), Value::String(text(n))),
    ]);
    (RowUuid::from_bytes([n as u8; 16]), cells)
}

fn insert(db: &Db, n: usize) {
    let (id, cells) = doc(n);
    let options = InsertOptions {
        row_id: Some(id),
        ..Default::default()
    };
    block_on(db.insert("docs", cells, options)).unwrap();
}

fn read(db: &Db, n: usize) -> Result<String, String> {
    let query = Query::from("docs").filter(eq(col("title"), lit(format!("doc {n}"))));
    let query = db.prepare_query(&query).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).map_err(|e| e.message.to_string())?;
    match rows[0].cell("body") {
        Some(Value::String(text)) => Ok(text),
        other => Err(format!("{other:?}")),
    }
}

fn sql(path: &Path, statements: &str) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(statements)
        .unwrap();
}

fn number(path: &Path, query: &str) -> i64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.query_row(query, [], |row| row.get(0)).unwrap()
}

fn newest(path: &Path) -> i64 {
    number(path, "SELECT max(id) FROM _jazz_lv_epoch")
}

/// How many records of the highest id the file holds.
fn count(path: &Path) -> i64 {
    number(
        path,
        "SELECT count(*) FROM _jazz_meta WHERE k = 'lv_epoch.v1'",
    )
}

/// The stored name of `table`'s `column`.
fn stored(path: &Path, table: &str, column: &str) -> String {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.query_row(
        "SELECT name FROM pragma_table_info(?1) WHERE name = ?2 OR name LIKE ?2 || '~%'",
        [table, column],
        |row| row.get(0),
    )
    .unwrap()
}

/// The id the current version of doc `n` names.
fn named(path: &Path, n: usize) -> i64 {
    let (title, body) = (stored(path, "docs", "title"), stored(path, "docs", "body"));
    number(
        path,
        &format!("SELECT \"{body}\" / {SPAN} FROM docs WHERE \"{title}\" = 'doc {n}'"),
    )
}

/// Remove the record of the highest id.
const FORGET: &str = "DROP TRIGGER IF EXISTS _jazz_lv_epoch_issued; \
    DELETE FROM _jazz_meta WHERE k = 'lv_epoch.v1';";

/// How an earlier build stored a value.
const EARLIER_INSERT: &str = "INSERT INTO _jazz_lv_epoch (root, base, edits, count) \
    SELECT root, base, edits, count FROM _jazz_lv_epoch LIMIT 1;";
const DELETE_NEWEST: &str = "UPDATE _jazz_lv_epoch SET refs = 0 \
    WHERE id = (SELECT max(id) FROM _jazz_lv_epoch);";

/// An earlier build may store and delete values in between.
#[test]
fn ids_go_up_across_builds() {
    let dir = Dir::new("between");
    let path = dir.store();
    insert(&open(&path), 1);
    let first = newest(&path);
    sql(&path, EARLIER_INSERT);
    assert_eq!(newest(&path), first + 1);
    sql(&path, DELETE_NEWEST);
    assert_eq!(newest(&path), first);
    insert(&open(&path), 2);
    assert_eq!(newest(&path), first + 2);
    assert_eq!(number(&path, ISSUED), first + 2);
}

/// A file without the record, or with one below its values.
#[test]
fn ids_go_up_without_a_usable_record() {
    for damage in [
        FORGET,
        "DELETE FROM _jazz_meta WHERE k = 'lv_epoch.v1';",
        "UPDATE _jazz_meta SET v = 1 WHERE k = 'lv_epoch.v1';",
    ] {
        let dir = Dir::new("record");
        let path = dir.store();
        insert(&open(&path), 1);
        let first = newest(&path);
        sql(&path, damage);
        insert(&open(&path), 2);
        let second = newest(&path);
        assert!(second > first + SPAN, "{damage}: {first} then {second}");
        assert_eq!(number(&path, ISSUED), second);
        insert(&open(&path), 3);
        assert_eq!(newest(&path), second + 1, "{damage}");
        let db = open(&path);
        for n in 1..=3 {
            assert_eq!(read(&db, n).unwrap(), text(n));
        }
    }
}

/// The first value of a store brings the record, so a transaction undone
/// takes it along; transactions may be open at once.
#[test]
fn ids_go_up_across_undone_and_overlapping_transactions() {
    let dir = Dir::new("transactions");
    let path = dir.store();
    {
        let db = open(&path);
        let write = |id: OpenTransactionId, n: usize| {
            let (row, cells) = doc(n);
            let options = InsertOptions {
                row_id: Some(row),
                ..Default::default()
            };
            block_on(db.tx_ref(id).insert("docs", cells, options)).unwrap();
        };
        // A write refused after the store's first value was stored.
        let (row, mut cells) = doc(5);
        cells.insert("title".to_owned(), Value::Bool(true));
        let options = InsertOptions {
            row_id: Some(row),
            ..Default::default()
        };
        assert!(block_on(db.insert("docs", cells, options)).is_err());
        assert_eq!(count(&path), 0, "undone with its write");
        let undone = OpenTransactionId::new();
        block_on(db.begin_mergeable(undone)).unwrap();
        write(undone, 9);
        db.abandon_transaction_handle(undone).unwrap();

        let (a, b) = (OpenTransactionId::new(), OpenTransactionId::new());
        block_on(db.begin_mergeable(a)).unwrap();
        block_on(db.begin_mergeable(b)).unwrap();
        write(a, 1);
        write(b, 2);
        write(a, 3);
        block_on(db.commit_mergeable_handle(b)).unwrap();
        insert(&db, 4);
        block_on(db.commit_mergeable_handle(a)).unwrap();
        insert(&db, 6);
        for n in [1, 2, 3, 4, 6] {
            assert_eq!(read(&db, n).unwrap(), text(n));
        }
    }
    let mut numbers: Vec<i64> = [1, 2, 3, 4, 6].map(|n| named(&path, n)).to_vec();
    numbers.sort_unstable();
    numbers.dedup();
    assert_eq!(numbers.len(), 5);
    assert_eq!(number(&path, ISSUED), newest(&path));
}
