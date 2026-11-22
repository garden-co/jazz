//! Which of a replica's tables no older build has written to (SPEC 8.10).
//!
//! A release before this one stores the rows of a schema version it cannot
//! read without that version's columns, and records nothing. A table it
//! never wrote holds every cell a version it knew sent, so learning a
//! version later leaves nothing unknown there beyond what this build
//! recorded itself ([`crate::unknown`]).
//!
//! The mark is `writer-mark/1`: per stored table, a row of
//! `_jazz_writer_1 (tbl, clean)` and an insert trigger on the table and on
//! its history, `<table>__jazz_writer_1` and `<table>__h__jazz_writer_1`.
//! Every build runs the triggers, which clear `clean` unless the inserting
//! connection set `PRAGMA legacy_alter_table` ([`GATE`]): this build sets
//! it on each connection it opens, and no released build sets it or reads
//! the mark. A table without its triggers or its row is not clean. Only a
//! replica keeps marks.

use rusqlite::OptionalExtension as _;

use crate::options::Error;
use crate::storage::Storage;
use crate::values::{quote, storage};

/// What a connection of this build runs when it opens, so its inserts keep
/// a clean table clean. It changes nothing else: neither this build nor any
/// released one renames a table or column with `ALTER TABLE`.
pub(crate) const GATE: &str = "PRAGMA legacy_alter_table = 1";

const MARKS: &str = "_jazz_writer_1";

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static OLDER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Until reset, stores this thread opens behave as a release before this
/// one does: no gate, no mark, no record of stripped cells, no
/// attestation. How a test writes a store as an older build left it.
#[cfg(any(test, feature = "testing"))]
pub fn set_older_build_for_test(older: bool) {
    OLDER.with(|cell| cell.set(older));
}

/// Whether this thread stands in for an older build (see
/// [`set_older_build_for_test`]).
pub(crate) fn older_build() -> bool {
    #[cfg(any(test, feature = "testing"))]
    if OLDER.with(std::cell::Cell::get) {
        return true;
    }
    false
}

fn exists(conn: &Storage, kind: &str, name: &str) -> Result<bool, Error> {
    Ok(conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = ?1 AND name = ?2",
            [kind, name],
            |row| row.get::<_, i64>(0),
        )
        .optional()
        .map_err(storage)?
        .is_some())
}

fn trigger(on: &str) -> String {
    format!("{on}__jazz_writer_1")
}

fn triggers(conn: &Storage, table: &str) -> Result<bool, Error> {
    Ok(exists(conn, "trigger", &trigger(table))?
        && exists(conn, "trigger", &trigger(&format!("{table}__h")))?)
}

fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Whether this store keeps marks.
pub(crate) fn installed(conn: &Storage) -> Result<bool, Error> {
    exists(conn, "table", MARKS)
}

/// Mark each of stored `tables` this store holds, once. A table that has
/// rows when it is first marked, or lost a trigger, is not clean: a build
/// that keeps no mark may have written it.
pub(crate) fn install<'a>(
    conn: &Storage,
    tables: impl IntoIterator<Item = &'a str>,
) -> Result<(), Error> {
    // A connection that does not trust the schema refuses the triggers'
    // pragma read, and with it every insert: such a store keeps no marks,
    // so no table of it is clean.
    let trusted: i64 = conn
        .query_row(
            "SELECT trusted_schema FROM pragma_trusted_schema",
            [],
            |row| row.get(0),
        )
        .map_err(storage)?;
    if older_build() || trusted != 1 {
        return Ok(());
    }
    for table in tables {
        let history = format!("{table}__h");
        if !exists(conn, "table", table)? || !exists(conn, "table", &history)? {
            continue;
        }
        let present = triggers(conn, table)?;
        let marked: Option<i64> = if exists(conn, "table", MARKS)? {
            conn.query_row(
                "SELECT clean FROM _jazz_writer_1 WHERE tbl = ?1",
                [table],
                |row| row.get(0),
            )
            .optional()
            .map_err(storage)?
        } else {
            None
        };
        if present && marked.is_some() {
            continue;
        }
        let empty: bool = conn
            .query_row(
                &format!(
                    "SELECT NOT EXISTS (SELECT 1 FROM {}) AND NOT EXISTS (SELECT 1 FROM {})",
                    quote(table),
                    quote(&history)
                ),
                [],
                |row| row.get(0),
            )
            .map_err(storage)?;
        let clean = empty && marked.is_none_or(|clean| clean == 1) && (present || marked.is_none());
        let mut ddl = format!(
            "CREATE TABLE IF NOT EXISTS {MARKS} (tbl TEXT PRIMARY KEY, clean INTEGER NOT NULL) \
             WITHOUT ROWID;\n"
        );
        for on in [table, history.as_str()] {
            ddl.push_str(&format!(
                "CREATE TRIGGER IF NOT EXISTS {} AFTER INSERT ON {} \
                 WHEN (SELECT legacy_alter_table FROM pragma_legacy_alter_table) = 0 \
                 BEGIN UPDATE {MARKS} SET clean = 0 WHERE tbl = {} AND clean = 1; END;\n",
                quote(&trigger(on)),
                quote(on),
                literal(table)
            ));
        }
        conn.execute_batch(&ddl).map_err(storage)?;
        conn.execute(
            "INSERT OR REPLACE INTO _jazz_writer_1 (tbl, clean) VALUES (?1, ?2)",
            rusqlite::params![table, i64::from(clean)],
        )
        .map_err(storage)?;
    }
    Ok(())
}

/// Whether no build without the mark has written stored `table` here.
pub(crate) fn is_clean(conn: &Storage, table: &str) -> Result<bool, Error> {
    if !exists(conn, "table", MARKS)? || !triggers(conn, table)? {
        return Ok(false);
    }
    Ok(conn
        .query_row(
            "SELECT clean FROM _jazz_writer_1 WHERE tbl = ?1",
            [table],
            |row| row.get::<_, i64>(0),
        )
        .optional()
        .map_err(storage)?
        == Some(1))
}

/// Stored `table` took rows no one attested were whole.
pub(crate) fn taint(conn: &Storage, table: &str) -> Result<(), Error> {
    if exists(conn, "table", MARKS)? {
        conn.execute(
            "UPDATE _jazz_writer_1 SET clean = 0 WHERE tbl = ?1 AND clean = 1",
            [table],
        )
        .map_err(storage)?;
    }
    Ok(())
}

/// Nothing can have been stripped from stored `table`'s rows (see
/// `Inner::seal_attested`): it is clean from now on.
pub(crate) fn seal(conn: &Storage, table: &str) -> Result<(), Error> {
    if exists(conn, "table", MARKS)? && triggers(conn, table)? {
        conn.execute(
            "UPDATE _jazz_writer_1 SET clean = 1 WHERE tbl = ?1",
            [table],
        )
        .map_err(storage)?;
    }
    Ok(())
}
