//! What a store file holds of its app's tables, read with SQLite directly.

use std::fmt::Write;
use std::path::Path;

fn names(conn: &rusqlite::Connection, sql: &str, param: &str) -> Vec<String> {
    let mut statement = conn.prepare(sql).unwrap();
    statement
        .query_map([param], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// A table's columns after the fixed row columns (those up to `_touched`),
/// in order, each with its `DEFAULT` if it has one: `name` or
/// `name = default`.
pub fn app_columns(conn: &rusqlite::Connection, table: &str) -> Vec<String> {
    let mut statement = conn
        .prepare("SELECT name, dflt_value FROM pragma_table_info(?1)")
        .unwrap();
    let columns: Vec<(String, Option<String>)> = statement
        .query_map([table], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let start = columns
        .iter()
        .position(|(name, _)| name == "_touched")
        .expect("a Jazz table")
        + 1;
    columns[start..]
        .iter()
        .map(|(name, default)| match default {
            Some(default) => format!("{name} = {default}"),
            None => name.clone(),
        })
        .collect()
}

/// A table's triggers, named without the table's prefix, each `AFTER
/// UPDATE OF` one with the columns it watches.
pub fn triggers(conn: &rusqlite::Connection, table: &str) -> Vec<String> {
    let mut statement = conn
        .prepare(
            "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ?1 \
             ORDER BY name",
        )
        .unwrap();
    let rows: Vec<(String, String)> = statement
        .query_map([table], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    rows.into_iter()
        .map(|(name, sql)| {
            let name = name.strip_prefix(table).unwrap_or(&name).to_owned();
            match sql
                .split_once("AFTER UPDATE OF ")
                .and_then(|(_, rest)| rest.split_once(" ON "))
            {
                Some((columns, _)) => format!("{name} of {}", columns.replace('"', "")),
                None => name,
            }
        })
        .collect()
}

/// Every app table of the store file at `path` as its DDL left it: its
/// columns in order with their defaults, whether its history table has the
/// same, its indexes and its triggers (and whether the history table has
/// the same), then every admitted version's stored names and each stored
/// column's recorded type. One line per fact, for comparing with
/// the expected end state.
pub fn describe(path: &Path) -> String {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut out = String::new();
    let tables = names(
        &conn,
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT GLOB '_jazz_*' \
         AND name NOT GLOB '*__h' AND name != ?1 ORDER BY name",
        "",
    );
    for table in tables {
        let history = format!("{table}__h");
        let columns = app_columns(&conn, &table);
        writeln!(out, "{table}: {}", columns.join(", ")).unwrap();
        let history_columns = app_columns(&conn, &history);
        if history_columns != columns {
            writeln!(out, "  history: {}", history_columns.join(", ")).unwrap();
        }
        let indexes = names(
            &conn,
            "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = ?1 \
             AND name NOT GLOB 'sqlite_autoindex_*' ORDER BY name",
            &table,
        );
        writeln!(out, "  indexes: {}", indexes.join(", ")).unwrap();
        let own = triggers(&conn, &table);
        writeln!(out, "  triggers: {}", own.join(", ")).unwrap();
        let history_triggers = triggers(&conn, &history);
        if history_triggers != own {
            writeln!(out, "  history triggers: {}", history_triggers.join(", ")).unwrap();
        }
    }
    let versions: Vec<i64> = conn
        .prepare("SELECT n FROM _jazz_versions ORDER BY n")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    for n in versions {
        writeln!(out, "names of version {n}:").unwrap();
        let mut statement = conn
            .prepare(
                "SELECT tbl, col, stored_tbl, stored_col FROM _jazz_names WHERE n = ?1 \
                 ORDER BY tbl, col",
            )
            .unwrap();
        let rows: Vec<(String, String, String, String)> = statement
            .query_map([n], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        for (table, column, stored_table, stored_column) in rows {
            if column.is_empty() {
                writeln!(out, "  {table} -> {stored_table}").unwrap();
            } else {
                writeln!(out, "  {table}.{column} -> {stored_column}").unwrap();
            }
        }
    }
    writeln!(out, "stored columns:").unwrap();
    let mut statement = conn
        .prepare("SELECT tbl, col, ty FROM _jazz_stored_columns WHERE col != '' ORDER BY tbl, col")
        .unwrap();
    let rows: Vec<(String, String, Option<String>)> = statement
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    for (table, column, ty) in rows {
        writeln!(out, "  {table}.{column}: {}", ty.unwrap_or_default()).unwrap();
    }
    out
}

/// Require that every schema object of the store file at `path` was made
/// by one schema change of its own, and none altered after: SQLite counts
/// each change (`PRAGMA schema_version`), and creating a table, index or
/// trigger is one (its automatic indexes come with it), where altering a
/// table (`ADD COLUMN`) is one more for an object already counted.
///
/// The first table declared `AUTOINCREMENT` adds `sqlite_sequence` without
/// a schema change of its own, which would hide one alteration; Jazz
/// declares none, and this counts it as an object like any other.
pub fn assert_each_object_created_once(path: &Path) {
    let conn = rusqlite::Connection::open(path).unwrap();
    let changes: i64 = conn
        .query_row("PRAGMA schema_version", [], |r| r.get(0))
        .unwrap();
    let objects: i64 = conn
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE name NOT GLOB 'sqlite_autoindex_*'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        changes, objects,
        "{changes} schema changes made {objects} schema objects: some were altered after"
    );
}
