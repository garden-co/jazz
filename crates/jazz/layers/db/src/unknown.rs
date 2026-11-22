//! Cells a replica holds no value of (SPEC 8.10): those it stripped from an
//! image of a version it could not read, and, on learning a version that
//! v2.0.0-beta.0 could not read, those a writer as old may have stripped.
//!
//! The record is `unknown-cells/1`: `_jazz_unknown_cells_1`, created with
//! its first cell, so a store that never held one is byte for byte as
//! before. Only a replica records; an authority holds every cell.

use rusqlite::OptionalExtension as _;

use crate::options::Error;
use crate::storage::Storage;
use crate::values::{Schema, quote, storage};

/// One row per unknown cell of one stored version of a row: stored table
/// and column, then the version's key as history keys it.
const DDL: &str = "CREATE TABLE IF NOT EXISTS _jazz_unknown_cells_1 \
    (tbl TEXT NOT NULL, col TEXT NOT NULL, id BLOB NOT NULL, _branch BLOB NOT NULL, \
     _clock INTEGER NOT NULL, _writer BLOB NOT NULL, \
     PRIMARY KEY (tbl, id, _branch, _clock, _writer, col)) WITHOUT ROWID";

const RECORD: &str = "_jazz_unknown_cells_1";

fn has_table(conn: &Storage, name: &str) -> Result<bool, Error> {
    Ok(conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
            [name],
            |row| row.get::<_, i64>(0),
        )
        .optional()
        .map_err(storage)?
        .is_some())
}

/// Whether this store ever followed an upstream.
pub(crate) fn is_replica(conn: &Storage) -> Result<bool, Error> {
    if !has_table(conn, "_jazz_meta")? {
        return Ok(false);
    }
    Ok(conn
        .query_row("SELECT 1 FROM _jazz_meta WHERE k = 'client'", [], |row| {
            row.get::<_, i64>(0)
        })
        .optional()
        .map_err(storage)?
        .is_some())
}

/// A stored column's `ADD COLUMN` default as SQL (`NULL` without one), or
/// `None` when the table has no such column yet.
fn filled_with(conn: &Storage, table: &str, column: &str) -> Result<Option<String>, Error> {
    Ok(conn
        .query_row(
            "SELECT coalesce(dflt_value, 'NULL') FROM pragma_table_info(?1) WHERE name = ?2",
            [table, column],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(storage)?)
}

/// `schema`'s version is about to be admitted here, its DDL not yet run.
/// If beta.0 could not read it, each column it introduces is unknown in
/// every version held that could have been stripped of it: every one, or,
/// where a later version already added the column, those holding what
/// adding it filled in. A column it keeps from an earlier version, and a
/// version beta.0 reads, mark nothing.
pub(crate) fn learn(
    conn: &Storage,
    names: &crate::names::Names,
    schema: &Schema,
) -> Result<(), Error> {
    if crate::whole::older_build()
        || names.get(&schema.version).is_some()
        || crate::beta0::reads(&schema.jazz)
        || !is_replica(conn)?
    {
        return Ok(());
    }
    let introducing = schema.jazz.compatibility_id();
    let mut created = false;
    for table in schema.tables.values() {
        // No older build wrote it: it holds every cell it was sent.
        if !has_table(conn, &table.stored)? || crate::whole::is_clean(conn, &table.stored)? {
            continue;
        }
        for column in &table.columns {
            if column.stored != crate::names::stored_column(&introducing, &column.name) {
                continue;
            }
            for held in [table.stored.clone(), format!("{}__h", table.stored)] {
                let stripped = match filled_with(conn, &held, &column.stored)? {
                    None => String::new(),
                    Some(default) => format!(" WHERE {} IS ({default})", quote(&column.stored)),
                };
                let any: bool = conn
                    .query_row(
                        &format!("SELECT EXISTS (SELECT 1 FROM {}{stripped})", quote(&held)),
                        [],
                        |row| row.get(0),
                    )
                    .map_err(storage)?;
                if !any {
                    continue;
                }
                if !std::mem::replace(&mut created, true) {
                    conn.execute_batch(DDL).map_err(storage)?;
                }
                conn.execute(
                    &format!(
                        "INSERT OR IGNORE INTO _jazz_unknown_cells_1 \
                         SELECT ?1, ?2, id, _branch, _clock, _writer FROM {}{stripped}",
                        quote(&held)
                    ),
                    rusqlite::params![table.stored, column.stored],
                )
                .map_err(storage)?;
            }
        }
    }
    Ok(())
}

/// `image` is about to be stored without `columns`: no version this replica
/// admitted names them.
pub(crate) fn record(
    conn: &Storage,
    image: &crate::db::sync::Image,
    columns: &[String],
) -> Result<(), Error> {
    if crate::whole::older_build() {
        return Ok(());
    }
    conn.execute_batch(DDL).map_err(storage)?;
    let writer = match image.written {
        Some((_, node, tx)) if !image.at.accepted() => crate::db::sync::writer_bytes(node, tx),
        _ => Vec::new(),
    };
    for column in columns {
        conn.execute(
            "INSERT OR IGNORE INTO _jazz_unknown_cells_1 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            rusqlite::params![
                image.table,
                column,
                image.id.to_vec(),
                image.key,
                image.at.t(),
                writer
            ],
        )
        .map_err(storage)?;
    }
    Ok(())
}

/// The stored tables with a current version holding an unknown cell of a
/// column this store now has: those whose reads open fresh.
pub(crate) fn incomplete_tables(conn: &Storage) -> Result<Vec<String>, Error> {
    if !has_table(conn, RECORD)? {
        return Ok(Vec::new());
    }
    let named: Vec<(String, String)> = {
        let mut statement = conn
            .prepare("SELECT DISTINCT tbl, col FROM _jazz_unknown_cells_1")
            .map_err(storage)?;
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(storage)?
            .collect::<Result<_, _>>()
            .map_err(storage)?
    };
    let mut tables = std::collections::BTreeSet::new();
    for (table, column) in named {
        if tables.contains(&table) || filled_with(conn, &table, &column)?.is_none() {
            continue;
        }
        let current: bool = conn
            .query_row(
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM _jazz_unknown_cells_1 AS u JOIN {} AS t \
                     ON t.id = u.id AND t._branch = u._branch AND t._clock = u._clock \
                     AND t._writer = u._writer WHERE u.tbl = ?1 AND u.col = ?2)",
                    quote(&table)
                ),
                [&table, &column],
                |row| row.get(0),
            )
            .map_err(storage)?;
        if current {
            tables.insert(table);
        }
    }
    Ok(tables.into_iter().collect())
}

/// The columns recorded unknown in the accepted version `image` is of.
pub(crate) fn of_version(
    conn: &Storage,
    image: &crate::db::sync::Image,
) -> Result<Vec<String>, Error> {
    if !has_table(conn, RECORD)? {
        return Ok(Vec::new());
    }
    let mut statement = conn
        .prepare(
            "SELECT col FROM _jazz_unknown_cells_1 \
             WHERE tbl = ?1 AND id = ?2 AND _branch = ?3 AND _clock = ?4 AND _writer = X''",
        )
        .map_err(storage)?;
    statement
        .query_map(
            rusqlite::params![image.table, image.id.to_vec(), image.key, image.at.t()],
            |row| row.get(0),
        )
        .map_err(storage)?
        .collect::<Result<_, _>>()
        .map_err(storage)
}

/// Give the accepted version `image` is of its `values`, each of a column
/// recorded unknown in it. No other version, and no other cell, is written.
pub(crate) fn fill(
    conn: &Storage,
    image: &crate::db::sync::Image,
    values: &[(String, crate::values::Sql)],
) -> Result<(), Error> {
    conn.scope("jazz_unknown_fill", |conn| {
        for (column, value) in values {
            for held in [image.table.clone(), format!("{}__h", image.table)] {
                conn.execute(
                    &format!(
                        "UPDATE {} SET {} = ?1 \
                         WHERE id = ?2 AND _branch = ?3 AND _clock = ?4 AND _writer = X''",
                        quote(&held),
                        quote(column)
                    ),
                    rusqlite::params![value, image.id.to_vec(), image.key, image.at.t()],
                )
                .map_err(storage)?;
            }
            conn.execute(
                "DELETE FROM _jazz_unknown_cells_1 WHERE tbl = ?1 AND col = ?2 AND id = ?3 \
                 AND _branch = ?4 AND _clock = ?5 AND _writer = X''",
                rusqlite::params![
                    image.table,
                    column,
                    image.id.to_vec(),
                    image.key,
                    image.at.t()
                ],
            )
            .map_err(storage)?;
        }
        Ok(())
    })
}

/// Whether this store has a record at all.
pub(crate) fn recorded(conn: &Storage) -> Result<bool, Error> {
    has_table(conn, RECORD)
}

/// Whether `image`, as this store would send it, carries a cell recorded
/// unknown in its version: the column's fill, not the version's value.
pub(crate) fn carries_unknown(
    conn: &Storage,
    image: &crate::db::sync::Image,
) -> Result<bool, Error> {
    let writer = match image.written {
        Some((_, node, tx)) if !image.at.accepted() => crate::db::sync::writer_bytes(node, tx),
        _ => Vec::new(),
    };
    let mut statement = conn
        .prepare(
            "SELECT col FROM _jazz_unknown_cells_1 \
             WHERE tbl = ?1 AND id = ?2 AND _branch = ?3 AND _clock = ?4 AND _writer = ?5",
        )
        .map_err(storage)?;
    let unknown: Vec<String> = statement
        .query_map(
            rusqlite::params![
                image.table,
                image.id.to_vec(),
                image.key,
                image.at.t(),
                writer
            ],
            |row| row.get(0),
        )
        .map_err(storage)?
        .collect::<Result<_, _>>()
        .map_err(storage)?;
    Ok(image.cells.iter().any(|(name, _)| unknown.contains(name)))
}
