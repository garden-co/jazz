//! Opening a store under an app with a long migration history
//! (`common::long_lineage`: 80 tables, ~550 columns, 60 migrations), as a
//! browser page's local-first runtime does on every load.

use jazz::db::{Db, DbConfig, DbIdentity, InsertOptions, ReadOpts, block_on};
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::query::Query;
use jazz::schema::JazzSchema;

use crate::common::long_lineage::{self, table_name};

fn config(schemas: &[JazzSchema], lenses: &[jazz::protocol::MigrationLens]) -> DbConfig {
    let (target, earlier) = schemas.split_last().unwrap();
    DbConfig::new(
        target.clone(),
        DbIdentity {
            node: NodeUuid::from_bytes([1; 16]),
            author: AuthorSubject::for_test_bytes([7; 16]),
        },
    )
    .with_migrations(earlier.to_vec(), lenses.to_vec())
    .with_clock(|| 1_767_225_600_000)
}

/// alice opens a fresh store under the newest of 61 schema versions: it is
/// reached along all 60 migrations, and takes writes to a column a late
/// migration added.
///
/// The open's schema hashing is counted, a white-box measure: each version
/// is hashed a bounded number of times, where walking the migrations used
/// to hash every version once per version it scanned past (~versions², a
/// third of the open's time in a browser).
#[test]
fn a_fresh_store_opens_along_a_long_lineage_hashing_each_version_a_few_times() {
    let (schemas, lenses) = long_lineage::lineage();
    let versions = schemas.len() as u64;
    let config = config(&schemas, &lenses);
    let before = jazz::schema::schema_hashes_for_testing();
    let alice = block_on(Db::open(config)).unwrap();
    let hashes = jazz::schema::schema_hashes_for_testing() - before;
    assert!(
        hashes <= 4 * versions,
        "opening hashed {hashes} schemas for {versions} versions"
    );

    // The last migration added `added_59` to this table.
    let table = table_name((59 * 37) % long_lineage::TABLES);
    block_on(alice.insert(
        &table,
        long_lineage::row(schemas.last().unwrap(), &table, "late"),
        InsertOptions::default(),
    ))
    .unwrap();
    let all = alice.prepare_query(&Query::from(table.as_str())).unwrap();
    let rows = block_on(alice.all(&all, ReadOpts::default())).unwrap();
    assert_eq!(rows.len(), 1);
}

/// What a store file holds of its schema: each table's columns (name,
/// declared type, not null, default, primary key position), each index's
/// and trigger's table and SQL, and every row of the `_jazz_*` tables.
/// Not the tables' own SQL, whose text records how each was built (one
/// `CREATE TABLE`, or one altered column by column).
pub(crate) fn stored_schema(path: &std::path::Path) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut out = Vec::new();
    let objects: Vec<(String, String, String, Option<String>)> = conn
        .prepare("SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    for (kind, name, table, sql) in objects {
        if kind != "table" {
            out.push(format!("{kind} {name} on {table}: {sql:?}"));
            continue;
        }
        let columns: Vec<String> = conn
            .prepare("SELECT name, type, \"notnull\", dflt_value, pk FROM pragma_table_info(?1)")
            .unwrap()
            .query_map([&name], |r| {
                Ok(format!(
                    "{}:{}:{}:{:?}:{}",
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, i64>(4)?
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        out.push(format!("table {name}: {}", columns.join(", ")));
        if name.starts_with("_jazz_") {
            let rows: Vec<String> = conn
                .prepare(&format!("SELECT * FROM \"{name}\""))
                .unwrap()
                .query_map([], |r| {
                    let n = r.as_ref().column_count();
                    Ok((0..n)
                        .map(|i| format!("{:?}", r.get_ref(i).unwrap()))
                        .collect::<Vec<_>>()
                        .join("|"))
                })
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            let mut rows = rows;
            rows.sort();
            out.extend(rows.into_iter().map(|row| format!("  {name}: {row}")));
        }
    }
    out
}

fn schema_version(path: &std::path::Path) -> i64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row("PRAGMA schema_version", [], |r| r.get(0))
        .unwrap()
}

/// A store file that has no tables yet, opened under the newest of 61
/// versions, creates every table once with all the columns the 60
/// migrations gave it, and ends up holding the same tables, columns,
/// defaults, indexes, triggers and names as one that runs each version's
/// DDL in turn (altering a table once per added column, which made SQLite
/// re-read the whole schema each time). Both then take the same write.
/// SQLite's schema-change count shows the deferred store made none of the
/// column additions as changes of their own.
///
/// ```
/// fresh file ──open (v0 … v60)──► CREATE each table once    ┐ same file
/// fresh file ──open, replaying──► CREATE v0, ALTER × 51 … ┘ contents
/// ```
#[test]
fn a_fresh_store_creates_its_tables_once_with_the_same_result_as_replaying_every_version() {
    let (schemas, lenses) = long_lineage::lineage();
    let dir = tempfile::tempdir().unwrap();
    let open = |name: &str, replay: bool| {
        let path = dir.path().join(name);
        jazz::db::replay_fresh_ddl_for_test(replay);
        let db = block_on(Db::open_at(
            config(&schemas, &lenses),
            &path,
            jazz::db::FileOptions::default(),
        ))
        .unwrap();
        jazz::db::replay_fresh_ddl_for_test(false);
        let table = table_name((59 * 37) % long_lineage::TABLES);
        block_on(db.insert(
            &table,
            long_lineage::row(schemas.last().unwrap(), &table, "late"),
            InsertOptions {
                row_id: Some(jazz::ids::RowUuid::from_bytes([9; 16])),
                ..Default::default()
            },
        ))
        .unwrap();
        drop(db);
        path
    };
    let (created, replayed) = (open("created.db", false), open("replayed.db", true));
    let (created_schema, replayed_schema) = (stored_schema(&created), stored_schema(&replayed));
    for (a, b) in created_schema.iter().zip(&replayed_schema) {
        assert_eq!(a, b);
    }
    assert_eq!(created_schema.len(), replayed_schema.len());

    // SQLite counts each schema change. The deferred store makes the same
    // ones but the column additions: replaying altered the table and its
    // history table once per column a migration added.
    let added = (0..long_lineage::MIGRATIONS)
        .filter(|m| m % long_lineage::RENAME_EVERY != long_lineage::RENAME_EVERY - 1)
        .count() as i64;
    assert_eq!(
        schema_version(&replayed) - schema_version(&created),
        2 * added,
        "schema changes: {} created, {} replayed",
        schema_version(&created),
        schema_version(&replayed)
    );
}
