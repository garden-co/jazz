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

use crate::storage::OptionalExtension as _;

use crate::options::Error;
use crate::schema_objects::has_table;
use crate::storage::{SqlConnection, SqlError, Storage};
use crate::values::{quote, storage};

/// What a connection of this build runs when it opens, so its inserts keep
/// a clean table clean. It changes nothing else: neither this build nor any
/// released one renames a table or column with `ALTER TABLE`.
pub(crate) const GATE: &str = "PRAGMA legacy_alter_table = 1";

const MARKS: &str = "_jazz_writer_1";

/// SQLite's result code for what the host does not permit.
const SQLITE_AUTH: i32 = 23;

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
    let older = OLDER.with(std::cell::Cell::get);
    #[cfg(not(any(test, feature = "testing")))]
    let older = false;
    older
}

fn trigger(on: &str) -> String {
    format!("{on}__jazz_writer_1")
}

/// Whether stored `table` and its history have their triggers. No pragma
/// lists triggers, so this reads `sqlite_master`: once per question.
pub(crate) fn marked(triggers: &[crate::schema_objects::Trigger], table: &str) -> bool {
    [table.to_owned(), format!("{table}__h")].iter().all(|on| {
        let name = trigger(on);
        triggers
            .iter()
            .any(|trigger| trigger.name == name && trigger.table == *on)
    })
}

fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Whether this store keeps marks.
pub(crate) async fn installed<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
) -> Result<bool, Error> {
    has_table(conn, MARKS).await
}

/// Mark each of stored `tables` this store holds, once. A table that has
/// rows when it is first marked, or lost a trigger, is not clean: a build
/// that keeps no mark may have written it.
pub(crate) async fn install<'a, Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    tables: impl IntoIterator<Item = &'a str>,
) -> Result<(), Error> {
    // A connection that does not trust the schema refuses the triggers'
    // pragma read, and with it every insert: such a store keeps no marks,
    // so no table of it is clean. Nor does one whose host refuses to say (a
    // Durable Object's).
    let trusted = match conn
        .query_row(
            "SELECT trusted_schema FROM pragma_trusted_schema",
            [],
            |row| row.get::<_, i64>(0),
        )
        .await
    {
        Ok(trusted) => trusted == 1,
        Err(SqlError::Backend {
            code: Some(SQLITE_AUTH),
            ..
        }) => false,
        Err(error) => return Err(storage(error)),
    };
    if older_build() || !trusted {
        return Ok(());
    }
    let triggers = crate::schema_objects::triggers(conn).await?;
    for table in tables {
        let history = format!("{table}__h");
        if !has_table(conn, table).await? || !has_table(conn, &history).await? {
            continue;
        }
        let present = marked(&triggers, table);
        let mark: Option<i64> = if has_table(conn, MARKS).await? {
            conn.query_row(
                "SELECT clean FROM _jazz_writer_1 WHERE tbl = ?1",
                [table],
                |row| row.get(0),
            )
            .await
            .optional()
            .map_err(storage)?
        } else {
            None
        };
        if present && mark.is_some() {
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
            .await
            .map_err(storage)?;
        let clean = empty && mark.is_none_or(|clean| clean == 1) && (present || mark.is_none());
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
        conn.execute_batch(&ddl).await.map_err(storage)?;
        conn.execute(
            "INSERT OR REPLACE INTO _jazz_writer_1 (tbl, clean) VALUES (?1, ?2)",
            crate::storage::params![table, i64::from(clean)],
        )
        .await
        .map_err(storage)?;
    }
    Ok(())
}

/// The stored tables marked clean. A mark holds only with its triggers
/// ([`marked`]).
pub(crate) async fn clean_tables<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
) -> Result<std::collections::BTreeSet<String>, Error> {
    if !has_table(conn, MARKS).await? {
        return Ok(Default::default());
    }
    let mut statement = conn
        .prepare("SELECT tbl FROM _jazz_writer_1 WHERE clean = 1", true)
        .map_err(storage)?;
    statement
        .query_map([], |row| row.get(0))
        .await
        .map_err(storage)?
        .collect::<_>()
        .await
        .map_err(storage)
}

/// Whether no build without the mark has written stored `table` here.
pub(crate) async fn is_clean<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    triggers: &[crate::schema_objects::Trigger],
    table: &str,
) -> Result<bool, Error> {
    if !has_table(conn, MARKS).await? || !marked(triggers, table) {
        return Ok(false);
    }
    Ok(conn
        .query_row(
            "SELECT clean FROM _jazz_writer_1 WHERE tbl = ?1",
            [table],
            |row| row.get::<_, i64>(0),
        )
        .await
        .optional()
        .map_err(storage)?
        == Some(1))
}

/// Stored `table` took rows no one attested were whole.
pub(crate) async fn taint<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    table: &str,
) -> Result<(), Error> {
    if has_table(conn, MARKS).await? {
        conn.execute(
            "UPDATE _jazz_writer_1 SET clean = 0 WHERE tbl = ?1 AND clean = 1",
            [table],
        )
        .await
        .map_err(storage)?;
    }
    Ok(())
}

/// Nothing can have been stripped from stored `table`'s rows (see
/// `Inner::seal_attested`): it is clean from now on.
pub(crate) async fn seal<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    triggers: &[crate::schema_objects::Trigger],
    table: &str,
) -> Result<(), Error> {
    if has_table(conn, MARKS).await? && marked(triggers, table) {
        conn.execute(
            "UPDATE _jazz_writer_1 SET clean = 1 WHERE tbl = ?1",
            [table],
        )
        .await
        .map_err(storage)?;
    }
    Ok(())
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    use super::*;

    /// Whether `install` marks a table on a connection, whose host refuses
    /// to say if it trusts the schema when `refused`.
    fn marks(refused: bool) -> bool {
        crate::db::block_on(async {
            let conn = rusqlite::Connection::open_in_memory().unwrap();
            conn.execute_batch("CREATE TABLE notes (id); CREATE TABLE notes__h (id)")
                .unwrap();
            conn.authorizer(Some(move |context: AuthContext<'_>| match context.action {
                AuthAction::Pragma {
                    pragma_name: "trusted_schema",
                    ..
                } if refused => Authorization::Deny,
                _ => Authorization::Allow,
            }))
            .unwrap();
            let conn = Storage::from_connection(conn);
            install(&conn, ["notes"]).await.unwrap();
            conn.execute("INSERT INTO notes VALUES (1)", [])
                .await
                .unwrap();
            installed(&conn).await.unwrap()
        })
    }

    #[test]
    fn a_host_that_refuses_the_trust_question_keeps_no_marks() {
        assert!(marks(false));
        assert!(!marks(true));
    }
}
