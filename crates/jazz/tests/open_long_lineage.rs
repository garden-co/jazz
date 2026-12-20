//! Opening a store under an app with a long migration history
//! (`common::long_lineage`: 80 tables, ~550 columns, 60 migrations), as a
//! browser page's local-first runtime does on every load.

use std::collections::BTreeMap;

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
/// Not the tables' own SQL, whose text SQLite rewrites when a table is
/// altered: comparing it would tell how a table was built, not what it
/// holds. Used to require that reopening a file changes nothing.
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

/// A store file that has no tables yet, opened under the newest of 61
/// versions, creates every table once with all the columns the 60
/// migrations gave it: each table's base columns (a renamed one keeps the
/// stored name it was created with), its provenance columns, then each
/// column a migration added, in migration order, with its `DEFAULT NULL`;
/// every version's stored names, a renamed column keeping its stored name;
/// the same in its history table; its clock index; and the large-value
/// triggers for its text columns (one set for the base ones, one per added
/// column) beside the commit seq triggers. No table was altered after it
/// was created, and reopening the file changes nothing.
#[test]
fn a_fresh_store_creates_each_table_once_with_every_column_its_migrations_added() {
    use crate::common::store_file::{app_columns, assert_each_object_created_once, triggers};
    use long_lineage::{Change, history};

    let (schemas, lenses) = long_lineage::lineage();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let open = || {
        let db = block_on(Db::open_at(
            config(&schemas, &lenses),
            &path,
            jazz::db::FileOptions::default(),
        ))
        .unwrap();
        drop(db);
    };
    open();

    let conn = rusqlite::Connection::open(&path).unwrap();
    let versions: i64 = conn
        .query_row("SELECT count(*) FROM _jazz_versions", [], |r| r.get(0))
        .unwrap();
    assert_eq!(versions, schemas.len() as i64);
    // The newest version's stored names: table -> (stored table, column ->
    // stored column).
    let mut stored: BTreeMap<String, (String, BTreeMap<String, String>)> = BTreeMap::new();
    {
        let mut statement = conn
            .prepare(
                "SELECT tbl, col, stored_tbl, stored_col FROM _jazz_names \
                 WHERE n = (SELECT max(n) FROM _jazz_versions)",
            )
            .unwrap();
        let rows = statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })
            .unwrap();
        for row in rows {
            let (table, column, stored_table, stored_column) = row.unwrap();
            let entry = stored
                .entry(table)
                .or_insert((stored_table, BTreeMap::new()));
            if !column.is_empty() {
                entry.1.insert(column, stored_column);
            }
        }
    }

    // Each table's columns by their newest names, in the order the history
    // gave them: base columns (renamed in place), then added ones.
    let (_, changes) = history();
    let mut columns: Vec<Vec<(String, bool)>> = (0..long_lineage::TABLES)
        .map(|_| {
            (0..long_lineage::BASE_COLUMNS)
                .map(|c| (format!("c{c}"), false))
                .collect()
        })
        .collect();
    for (table, change) in &changes {
        let t: usize = table.strip_prefix("table_").unwrap().parse().unwrap();
        match change {
            Change::Add(column) => columns[t].push((column.clone(), true)),
            Change::Rename { from, to } => {
                let column = columns[t].iter_mut().find(|(c, _)| c == from).unwrap();
                column.0 = to.clone();
            }
        }
    }
    for (t, columns) in columns.iter().enumerate() {
        let (table, names) = &stored[&table_name(t)];
        let name = |column: &str| names[column].clone();
        let base = columns.iter().filter(|(_, added)| !added);
        let added: Vec<String> = columns
            .iter()
            .filter(|(_, added)| *added)
            .map(|(c, _)| name(c))
            .collect();
        let expected: Vec<String> = base
            .clone()
            .map(|(c, _)| name(c))
            .chain(["$createdAt", "$updatedAt", "$createdBy", "$updatedBy"].map(str::to_owned))
            .chain(added.iter().map(|c| format!("{c} = NULL")))
            .collect();
        assert_eq!(app_columns(&conn, table), expected, "{table}");
        assert_eq!(
            app_columns(&conn, &format!("{table}__h")),
            expected,
            "{table}__h"
        );
        let indexes: Vec<String> = conn
            .prepare(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = ?1 \
                 AND name NOT GLOB 'sqlite_autoindex_*'",
            )
            .unwrap()
            .query_map([table], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(indexes, [format!("{table}__by_clock")], "{table}");
        // Text columns are large-value capable: c0 and c3 among the base.
        let text: Vec<String> = base
            .enumerate()
            .filter(|(i, _)| *i == 0 || *i == 3)
            .map(|(_, (c, _))| name(c))
            .collect();
        let mut expected: Vec<(String, String)> = vec![
            ("__lv_del".into(), "__lv_del".into()),
            ("__lv_ins".into(), "__lv_ins".into()),
            (
                "__lv_upd".into(),
                format!("__lv_upd of {}", text.join(", ")),
            ),
            ("__seq_v1_ins".into(), "__seq_v1_ins".into()),
            ("__seq_v1_upd".into(), "__seq_v1_upd of _clock".into()),
        ];
        for column in &added {
            expected.push((format!("__lv_del_{column}"), format!("__lv_del_{column}")));
            expected.push((format!("__lv_ins_{column}"), format!("__lv_ins_{column}")));
            expected.push((
                format!("__lv_upd_{column}"),
                format!("__lv_upd_{column} of {column}"),
            ));
        }
        expected.sort();
        let expected: Vec<String> = expected.into_iter().map(|(_, t)| t).collect();
        assert_eq!(triggers(&conn, table), expected, "{table}");
        assert_eq!(
            triggers(&conn, &format!("{table}__h")),
            expected,
            "{table}__h"
        );
    }
    // Every version's stored names, admitted in order: each column keeps
    // the stored name it was created with, under whatever name it has in
    // that version.
    let stored_column = |t: usize, newest: &str| stored[&table_name(t)].1[newest].clone();
    let mut by_version: Vec<Vec<(String, String)>> = (0..long_lineage::TABLES)
        .map(|t| {
            columns[t]
                .iter()
                .filter(|(_, added)| !added)
                .enumerate()
                .map(|(c, (newest, _))| (format!("c{c}"), stored_column(t, newest)))
                .collect()
        })
        .collect();
    let mut expected_names = Vec::new();
    let snapshot = |by_version: &Vec<Vec<(String, String)>>| {
        let mut rows: Vec<String> = Vec::new();
        for (t, columns) in by_version.iter().enumerate() {
            let table = &stored[&table_name(t)].0;
            rows.push(format!("{} -> {table}", table_name(t)));
            for (name, stored) in columns {
                rows.push(format!("{}.{name} -> {stored}", table_name(t)));
            }
        }
        rows.sort();
        rows
    };
    expected_names.push(snapshot(&by_version));
    for (table, change) in &changes {
        let t: usize = table.strip_prefix("table_").unwrap().parse().unwrap();
        match change {
            Change::Add(column) => {
                by_version[t].push((column.clone(), stored_column(t, column)));
            }
            Change::Rename { from, to } => {
                by_version[t].iter_mut().find(|(c, _)| c == from).unwrap().0 = to.clone();
            }
        }
        expected_names.push(snapshot(&by_version));
    }
    for (n, expected) in expected_names.iter().enumerate() {
        let mut statement = conn
            .prepare("SELECT tbl, col, stored_tbl, stored_col FROM _jazz_names WHERE n = ?1")
            .unwrap();
        let mut rows: Vec<String> = statement
            .query_map([n as i64 + 1], |r| {
                let (table, column, stored_table, stored_column): (String, String, String, String) =
                    (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?);
                Ok(if column.is_empty() {
                    format!("{table} -> {stored_table}")
                } else {
                    format!("{table}.{column} -> {stored_column}")
                })
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        rows.sort();
        assert_eq!(&rows, expected, "names of version {}", n + 1);
    }

    drop(conn);
    assert_each_object_created_once(&path);

    let opened = stored_schema(&path);
    open();
    assert_eq!(stored_schema(&path), opened, "reopening changed the file");
}
