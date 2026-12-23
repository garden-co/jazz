//! Cells a replica holds no value of (SPEC 8.10): those it stripped from an
//! image of a version it could not read, and, on learning a version that
//! v2.0.0-beta.0 could not read, those a writer as old may have stripped.
//!
//! The record is `unknown-cells/1`: `_jazz_unknown_cells_1`, created with
//! its first cell, so a store that never held one is byte for byte as
//! before. Only a replica records; an authority holds every cell.

use crate::storage::OptionalExtension as _;

use crate::options::Error;
use crate::schema_objects::has_table;
use crate::storage::{SqlConnection, Storage};
use crate::values::{Schema, quote, storage};

/// One row per unknown cell of one stored version of a row: stored table
/// and column, then the version's key as history keys it.
const DDL: &str = "CREATE TABLE IF NOT EXISTS _jazz_unknown_cells_1 \
    (tbl TEXT NOT NULL, col TEXT NOT NULL, id BLOB NOT NULL, _branch BLOB NOT NULL, \
     _clock INTEGER NOT NULL, _writer BLOB NOT NULL, \
     PRIMARY KEY (tbl, id, _branch, _clock, _writer, col)) WITHOUT ROWID";

const RECORD: &str = "_jazz_unknown_cells_1";

/// Whether this store ever followed an upstream.
pub(crate) async fn is_replica<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
) -> Result<bool, Error> {
    if !has_table(conn, "_jazz_meta").await? {
        return Ok(false);
    }
    Ok(conn
        .query_row("SELECT 1 FROM _jazz_meta WHERE k = 'client'", [], |row| {
            row.get::<_, i64>(0)
        })
        .await
        .optional()
        .map_err(storage)?
        .is_some())
}

/// A stored column's `ADD COLUMN` default as SQL (`NULL` without one), or
/// `None` when the table has no such column yet.
async fn filled_with<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    table: &str,
    column: &str,
) -> Result<Option<String>, Error> {
    conn.query_row(
        "SELECT coalesce(dflt_value, 'NULL') FROM pragma_table_info(?1) WHERE name = ?2",
        [table, column],
        |row| row.get::<_, String>(0),
    )
    .await
    .optional()
    .map_err(storage)
}

/// Whether every older build was sent `schema`'s version and could read it,
/// so that none stored its rows without a column it introduces. One that
/// reads a null as a default (SPEC 10.11) is no version beta.0 lacks the
/// types for, but an authority keeps it from a peer without null defaults,
/// whose rows it still sends.
pub(crate) fn older_reads(
    names: &crate::names::Names,
    schema: &jazz_model::schema::JazzSchema,
) -> bool {
    !names.null_defaults().read_by(&schema.version_id()) && crate::beta0::reads(schema)
}

/// `schema`'s version is about to be admitted here, its DDL not yet run.
/// If an older build may have lacked it ([`older_reads`]), each column it introduces is unknown in
/// every version held that could have been stripped of it: every one, or,
/// where a later version already added the column, those holding what
/// adding it filled in. A column it keeps from an earlier version, and a
/// version every older build reads, mark nothing.
pub(crate) async fn learn<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    names: &crate::names::Names,
    schema: &Schema,
) -> Result<(), Error> {
    if crate::whole::older_build()
        || names.get(&schema.version).is_some()
        || older_reads(names, &schema.jazz)
        || !is_replica(conn).await?
    {
        return Ok(());
    }
    let introducing = schema.jazz.compatibility_id();
    let triggers = crate::schema_objects::triggers(conn).await?;
    let mut created = false;
    for table in schema.tables.values() {
        // No older build wrote it: it holds every cell it was sent.
        if !has_table(conn, &table.stored).await?
            || crate::whole::is_clean(conn, &triggers, &table.stored).await?
        {
            continue;
        }
        for column in &table.columns {
            if column.stored != crate::names::stored_column(&introducing, &column.name) {
                continue;
            }
            for held in [table.stored.clone(), format!("{}__h", table.stored)] {
                let stripped = match filled_with(conn, &held, &column.stored).await? {
                    None => String::new(),
                    Some(default) => format!(" WHERE {} IS ({default})", quote(&column.stored)),
                };
                let any: bool = conn
                    .query_row(
                        &format!("SELECT EXISTS (SELECT 1 FROM {}{stripped})", quote(&held)),
                        [],
                        |row| row.get(0),
                    )
                    .await
                    .map_err(storage)?;
                if !any {
                    continue;
                }
                if !std::mem::replace(&mut created, true) {
                    conn.execute_batch(DDL).await.map_err(storage)?;
                }
                conn.execute(
                    &format!(
                        "INSERT OR IGNORE INTO _jazz_unknown_cells_1 \
                         SELECT ?1, ?2, id, _branch, _clock, _writer FROM {}{stripped}",
                        quote(&held)
                    ),
                    crate::storage::params![table.stored, column.stored],
                )
                .await
                .map_err(storage)?;
            }
        }
    }
    Ok(())
}

/// `image` is about to be stored without `columns`: no version this replica
/// admitted names them.
pub(crate) async fn record<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    image: &crate::db::sync::Image,
    columns: &[String],
) -> Result<(), Error> {
    if crate::whole::older_build() {
        return Ok(());
    }
    conn.execute_batch(DDL).await.map_err(storage)?;
    let writer = match image.written {
        Some((_, node, tx)) if !image.at.accepted() => crate::db::sync::writer_bytes(node, tx),
        _ => Vec::new(),
    };
    for column in columns {
        conn.execute(
            "INSERT OR IGNORE INTO _jazz_unknown_cells_1 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            crate::storage::params![
                image.table,
                column,
                image.id.to_vec(),
                image.key,
                image.at.t(),
                writer
            ],
        )
        .await
        .map_err(storage)?;
    }
    Ok(())
}

/// The stored tables with a current version holding an unknown cell of a
/// column this store now has: those whose reads open fresh.
pub(crate) async fn incomplete_tables<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
) -> Result<Vec<String>, Error> {
    if !has_table(conn, RECORD).await? {
        return Ok(Vec::new());
    }
    let named: Vec<(String, String)> = {
        let mut statement = conn
            .prepare("SELECT DISTINCT tbl, col FROM _jazz_unknown_cells_1", false)
            .map_err(storage)?;
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .await
            .map_err(storage)?
            .collect::<Vec<_>>()
            .await
            .map_err(storage)?
    };
    let mut tables = std::collections::BTreeSet::new();
    for (table, column) in named {
        if tables.contains(&table) || filled_with(conn, &table, &column).await?.is_none() {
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
            .await
            .map_err(storage)?;
        if current {
            tables.insert(table);
        }
    }
    Ok(tables.into_iter().collect())
}

/// The columns recorded unknown in the accepted version `image` is of.
pub(crate) async fn of_version<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    image: &crate::db::sync::Image,
) -> Result<Vec<String>, Error> {
    if !has_table(conn, RECORD).await? {
        return Ok(Vec::new());
    }
    let mut statement = conn
        .prepare(
            "SELECT col FROM _jazz_unknown_cells_1 \
             WHERE tbl = ?1 AND id = ?2 AND _branch = ?3 AND _clock = ?4 AND _writer = X''",
            true,
        )
        .map_err(storage)?;
    statement
        .query_map(
            crate::storage::params![image.table, image.id.to_vec(), image.key, image.at.t()],
            |row| row.get(0),
        )
        .await
        .map_err(storage)?
        .collect::<Vec<_>>()
        .await
        .map_err(storage)
}

/// Run `sql` from the statement cache: a refetch fills every row by the
/// same few statements.
async fn run<Driver: SqlConnection + Send, P: crate::storage::Params>(
    conn: &Storage<Driver>,
    sql: &str,
    params: P,
) -> Result<(), Error> {
    conn.prepare(sql, true)
        .map_err(storage)?
        .execute(params)
        .await
        .map_err(storage)?;
    Ok(())
}

/// Give the accepted version `image` is of its `values`, each of a column
/// recorded unknown in it. No other version, and no other cell, is written.
pub(crate) async fn fill<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    image: &crate::db::sync::Image,
    values: &[(String, crate::values::Sql)],
) -> Result<(), Error> {
    conn.scope("jazz_unknown_fill", async |conn| {
        for (column, value) in values {
            for held in [image.table.clone(), format!("{}__h", image.table)] {
                run(
                    conn,
                    &format!(
                        "UPDATE {} SET {} = ?1 \
                         WHERE id = ?2 AND _branch = ?3 AND _clock = ?4 AND _writer = X''",
                        quote(&held),
                        quote(column)
                    ),
                    crate::storage::params![value, image.id.to_vec(), image.key, image.at.t()],
                )
                .await?;
            }
            run(
                conn,
                "DELETE FROM _jazz_unknown_cells_1 WHERE tbl = ?1 AND col = ?2 AND id = ?3 \
                 AND _branch = ?4 AND _clock = ?5 AND _writer = X''",
                crate::storage::params![
                    image.table,
                    column,
                    image.id.to_vec(),
                    image.key,
                    image.at.t()
                ],
            )
            .await?;
        }
        Ok(())
    })
    .await
}

/// The refusal of a one-shot answer over rows of stored `table` that this
/// store holds no whole version of.
pub(crate) fn not_held(table: &str) -> Error {
    Error::new(
        crate::options::ErrorCode::Query,
        format!(
            "rows of \"{table}\" are missing values this store has not refetched yet: \
             read again once it has synced"
        ),
    )
}

/// Whether this store has a record at all.
pub(crate) async fn recorded<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
) -> Result<bool, Error> {
    has_table(conn, RECORD).await
}

/// Whether `image`, as this store would send it, carries a cell recorded
/// unknown in its version: the column's fill, not the version's value.
pub(crate) async fn carries_unknown<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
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
            true,
        )
        .map_err(storage)?;
    let unknown: Vec<String> = statement
        .query_map(
            crate::storage::params![
                image.table,
                image.id.to_vec(),
                image.key,
                image.at.t(),
                writer
            ],
            |row| row.get(0),
        )
        .await
        .map_err(storage)?
        .collect::<Vec<_>>()
        .await
        .map_err(storage)?;
    Ok(image.cells.iter().any(|(name, _)| unknown.contains(name)))
}
