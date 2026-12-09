//! Whether a store holds a table, view or index, asked through SQLite's
//! schema pragmas rather than `sqlite_master`.
//!
//! SQLite keeps no index on `sqlite_master`, so every statement reading it
//! visits every table, index and trigger the store holds, and a Durable
//! Object bills each of those rows. The pragmas `table_list`, `index_info`
//! and `index_list` look a name up in SQLite's in-memory schema instead,
//! and visit no stored row: a Durable Object bills only the rows they
//! answer, one for a name found and none for a miss.
//!
//! They are asked as table-valued functions (`SELECT … FROM
//! pragma_table_list(?1)`), never as `PRAGMA` statements: the name is a
//! bound parameter, and every host reads them as an ordinary `SELECT`. A
//! Durable Object wraps each read in a subquery, which a `PRAGMA` cannot
//! be, and Rivet reads only `SELECT`s and a few named pragmas. The `main`
//! schema is named in each statement (the hidden `schema` argument, or
//! `table_list`'s `schema` column): a function's `main.` prefix would not
//! keep out `temp`.
//!
//! Each answer is asked again, never kept: the pragmas see DDL from
//! earlier in the same transaction and forget it on rollback, and they see
//! what another connection to the file created. Names match as SQLite
//! matches identifiers (ASCII case folded); a missing name answers no rows.
//!
//! Triggers have no such pragma: [`triggers`] reads them from
//! `sqlite_master`, once per question.

use crate::options::Error;
use crate::storage::{SqlConnection, Storage};
use crate::values::storage;

/// The type of table or view `?1` in the main schema: no row if none.
const TABLE_KIND: &str = "SELECT type FROM pragma_table_list(?1) WHERE schema = 'main'";
/// The columns of index `?1` in the main schema: no row if none.
const INDEX_COLUMNS: &str = "SELECT seqno FROM pragma_index_info(?1, 'main')";
/// The indexes of table `?1` in the main schema, by name.
const INDEXES_OF: &str = "SELECT name FROM pragma_index_list(?1, 'main')";

/// Whether `name` can name a schema object at all. A pragma reads its
/// argument only up to a NUL, so `"t\0x"` would answer for `t`; and no
/// object has such a name (SQL text ends at a NUL).
fn nameable(name: &str) -> bool {
    !name.contains('\0')
}

/// The type `pragma_table_list` gives table or view `name` of the main
/// schema (`table`, `view`, `virtual` or `shadow`), if there is one.
pub(crate) async fn table_kind<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    name: &str,
) -> Result<Option<String>, Error> {
    if !nameable(name) {
        return Ok(None);
    }
    let kinds: Vec<String> = (async {
        let mut statement = conn.prepare(TABLE_KIND, false)?;
        {
            statement
                .query_map([name], |row| row.get(0))
                .await?
                .collect::<_>()
                .await
        }
    })
    .await
    .map_err(storage)?;
    Ok(kinds.into_iter().next())
}

/// Whether table `name` (not a view) is in the main schema.
pub(crate) async fn has_table<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    name: &str,
) -> Result<bool, Error> {
    Ok(table_kind(conn, name).await?.as_deref() == Some("table"))
}

/// Whether index `name` is in the main schema. Asks `pragma_index_info`,
/// which also answers for a `WITHOUT ROWID` table's primary key: a table
/// of that name is not an index.
pub(crate) async fn has_index<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    name: &str,
) -> Result<bool, Error> {
    if !nameable(name) || table_kind(conn, name).await?.is_some() {
        return Ok(false);
    }
    let columns: Vec<i64> = (async {
        let mut statement = conn.prepare(INDEX_COLUMNS, false)?;
        {
            statement
                .query_map([name], |row| {
                    let seqno: i64 = row.get(0)?;
                    Ok(seqno)
                })
                .await?
                .collect::<_>()
                .await
        }
    })
    .await
    .map_err(storage)?;
    Ok(!columns.is_empty())
}

/// The indexes of table `table`, by name.
pub(crate) async fn indexes_of<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    table: &str,
) -> Result<Vec<String>, Error> {
    if !nameable(table) {
        return Ok(Vec::new());
    }
    (async {
        let mut statement = conn.prepare(INDEXES_OF, false)?;
        {
            statement
                .query_map([table], |row| row.get(0))
                .await?
                .collect::<_>()
                .await
        }
    })
    .await
    .map_err(storage)
}

/// Whether table, view or index `name` is in the main schema (`WHERE name
/// = ?` over `sqlite_master`, triggers aside).
pub(crate) async fn has_object<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    name: &str,
) -> Result<bool, Error> {
    Ok(table_kind(conn, name).await?.is_some() || has_index(conn, name).await?)
}

/// How the main schema spells object `name`, as SQLite matches names
/// (ASCII case folded), to name it in an error. Reads `sqlite_master`:
/// only for a refusal, never on a path that succeeds.
pub(crate) async fn spelling<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    name: &str,
) -> Result<String, Error> {
    use crate::storage::OptionalExtension;
    Ok(conn
        .query_row(
            "SELECT name FROM sqlite_master WHERE name = ?1 COLLATE NOCASE",
            [name],
            |row| row.get(0),
        )
        .await
        .optional()
        .map_err(storage)?
        .unwrap_or_else(|| name.to_owned()))
}

/// One trigger, as `sqlite_master` stores it.
#[derive(Debug, Clone)]
pub(crate) struct Trigger {
    pub name: String,
    pub table: String,
    pub sql: Option<String>,
}

/// Every trigger the store holds: one read of `sqlite_master`, which visits
/// every schema object (no pragma lists triggers).
pub(crate) async fn triggers<Driver: SqlConnection>(
    conn: &Storage<Driver>,
) -> Result<Vec<Trigger>, Error> {
    (async {
        let mut statement = conn.prepare(
            "SELECT name, tbl_name, sql FROM sqlite_master WHERE type = 'trigger'",
            false,
        )?;
        {
            statement
                .query_map([], |row| {
                    Ok(Trigger {
                        name: row.get(0)?,
                        table: row.get(1)?,
                        sql: row.get(2)?,
                    })
                })
                .await?
                .collect::<_>()
                .await
        }
    })
    .await
    .map_err(storage)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options::block_on;

    fn store() -> Storage {
        Storage::open_in_memory().unwrap()
    }

    #[test]
    fn names_are_asked_as_sqlite_matches_them() {
        let conn = store();
        block_on(conn.execute_batch(
            "CREATE TABLE t (a); CREATE INDEX t_a ON t (a); CREATE VIEW v AS SELECT 1; \
             CREATE TABLE w (a PRIMARY KEY) WITHOUT ROWID; CREATE TABLE \"it's\" (a);",
        ))
        .unwrap();
        assert!(block_on(has_table(&conn, "t")).unwrap());
        assert!(block_on(has_table(&conn, "T")).unwrap(), "case folded");
        assert!(
            block_on(has_table(&conn, "it's")).unwrap(),
            "quotes escaped"
        );
        assert!(
            !block_on(has_table(&conn, "v")).unwrap(),
            "a view is no table"
        );
        assert_eq!(
            block_on(table_kind(&conn, "v")).unwrap().as_deref(),
            Some("view")
        );
        assert!(!block_on(has_table(&conn, "missing")).unwrap());
        assert!(block_on(has_index(&conn, "t_a")).unwrap());
        assert!(
            !block_on(has_index(&conn, "w")).unwrap(),
            "a WITHOUT ROWID table"
        );
        assert!(!block_on(has_index(&conn, "missing")).unwrap());
        assert_eq!(
            block_on(indexes_of(&conn, "t")).unwrap(),
            vec!["t_a".to_owned()]
        );
        assert!(block_on(has_object(&conn, "t_a")).unwrap());
        assert!(block_on(has_object(&conn, "v")).unwrap());
    }

    /// A second handle on one host database (a Durable Object's chunk
    /// reader beside its store) sees a table its writer creates after it
    /// first looked.
    #[test]
    fn a_shared_reader_sees_a_table_its_writer_creates() {
        let writer = Storage::managed_emulation_in_memory().unwrap();
        let reader = writer.shared_reader().expect("a host shares its SQL");
        let has = |conn: &Storage<_>| block_on(has_table(conn, "t")).unwrap();
        assert!(!has(&reader));
        block_on(writer.execute_batch("CREATE TABLE t (a)")).unwrap();
        assert!(has(&reader));
    }

    /// The writer creates a table in a scope, the shared reader sees it
    /// there, and the scope rolls back:
    ///
    /// ```text
    /// writer ──scope{ CREATE t ──► reader: t ✓ ──► rollback }──► reader: t ✗
    /// ```
    #[test]
    fn a_shared_reader_drops_a_table_its_writer_rolled_back() {
        let writer = Storage::managed_emulation_in_memory().unwrap();
        let reader = writer.shared_reader().expect("a host shares its SQL");
        let has = |conn: &Storage<_>| block_on(has_table(conn, "t")).unwrap();
        assert!(!has(&reader));
        let rolled_back = block_on(writer.scope("deploy", async |tx| {
            tx.execute_batch("CREATE TABLE t (a)")
                .await
                .map_err(storage)?;
            assert!(has(&reader), "the reader sees the open scope");
            Err::<(), _>(Error::new(crate::options::ErrorCode::Storage, "undo"))
        }));
        assert!(rolled_back.is_err());
        assert!(!has(&writer));
        assert!(!has(&reader));
    }

    /// A pragma sees a table another connection to the file creates after
    /// its first answer: nothing is kept.
    #[test]
    fn another_connections_table_is_seen() {
        let dir = std::env::temp_dir().join(format!("jazz-schema-objects-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.sqlite");
        let writer = Storage::open(&path).unwrap();
        let reader = Storage::open(&path).unwrap();
        assert!(!block_on(has_table(&reader, "t")).unwrap());
        block_on(writer.execute_batch("CREATE TABLE t (a)")).unwrap();
        assert!(block_on(has_table(&reader, "t")).unwrap());
        let _ = std::fs::remove_dir_all(&dir);
    }
    /// Objects of the `temp` schema are not the store's: a temp table or
    /// index answers as missing, and a main table shadowed by a temp one
    /// of the same name answers as the main one.
    #[test]
    fn temp_objects_are_not_the_stores() {
        let conn = store();
        block_on(conn.execute_batch(
            "CREATE TEMP TABLE scratch (a); CREATE INDEX scratch_a ON scratch (a); \
             CREATE VIEW both_v AS SELECT 1; CREATE TEMP TABLE both_v (a); \
             CREATE TABLE t (a); CREATE INDEX t_a ON t (a); CREATE TEMP TABLE t2 (a); \
             CREATE INDEX t2_a ON t2 (a);",
        ))
        .unwrap();
        assert_eq!(block_on(table_kind(&conn, "scratch")).unwrap(), None);
        assert!(!block_on(has_index(&conn, "scratch_a")).unwrap());
        assert!(!block_on(has_object(&conn, "scratch_a")).unwrap());
        assert!(block_on(indexes_of(&conn, "scratch")).unwrap().is_empty());
        assert_eq!(
            block_on(table_kind(&conn, "both_v")).unwrap().as_deref(),
            Some("view")
        );
        assert_eq!(
            block_on(indexes_of(&conn, "t")).unwrap(),
            vec!["t_a".to_owned()]
        );
        assert!(!block_on(has_index(&conn, "t2_a")).unwrap());
    }

    /// Names travel as bound parameters: quotes, brackets, comments,
    /// newlines, parameter tokens and non-ASCII letters each find only
    /// their own table and index, and no other statement runs.
    #[test]
    fn hostile_names_find_only_themselves() {
        let conn = store();
        block_on(conn.execute_batch("CREATE TABLE victim (a)")).unwrap();
        let quoted = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
        for name in [
            "it's",
            "'",
            "x') ; DROP TABLE victim; --",
            "x' OR '1'='1",
            "q\"uote",
            "br]ack[et",
            "new\nline",
            "dash -- comment",
            "/* c */",
            "?1",
            ":name",
            "main.victim",
            "Ünïcödé",
        ] {
            let index = format!("{name}_i");
            assert!(!block_on(has_object(&conn, name)).unwrap(), "{name:?}");
            block_on(conn.execute_batch(&format!(
                "CREATE TABLE {} (a); CREATE INDEX {} ON {} (a)",
                quoted(name),
                quoted(&index),
                quoted(name)
            )))
            .unwrap();
            assert!(block_on(has_table(&conn, name)).unwrap(), "{name:?}");
            assert!(block_on(has_index(&conn, &index)).unwrap(), "{index:?}");
            assert_eq!(block_on(indexes_of(&conn, name)).unwrap(), vec![index]);
            assert!(block_on(has_table(&conn, "victim")).unwrap(), "{name:?}");
        }
        // A pragma would read only up to the NUL, and find `victim`.
        assert!(!block_on(has_table(&conn, "victim\0")).unwrap());
        assert!(!block_on(has_object(&conn, "victim\0")).unwrap());
        assert!(block_on(indexes_of(&conn, "victim\0")).unwrap().is_empty());
    }

    /// Every schema question reads as a plain `SELECT` with a bound name:
    /// a Durable Object runs each read inside `SELECT * FROM (…)`, where a
    /// `PRAGMA` statement is a syntax error, and Rivet reads only
    /// `SELECT`s and a few named pragmas. A unit test: the wrapping is the
    /// hosts' (`jazz-wasm`'s `exactQuery`), which no native test runs.
    #[test]
    fn schema_questions_read_inside_a_subquery() {
        let conn = store();
        block_on(conn.execute_batch("CREATE TABLE t (a); CREATE INDEX t_a ON t (a)")).unwrap();
        for (sql, name) in [(TABLE_KIND, "t"), (INDEX_COLUMNS, "t_a"), (INDEXES_OF, "t")] {
            assert!(sql.starts_with("SELECT "), "{sql}");
            let wrapped = format!("WITH r AS ({sql}\n) SELECT count(*) FROM (SELECT * FROM r)");
            let rows: i64 = block_on(conn.query_row(&wrapped, [name], |row| row.get(0)))
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(rows, 1, "{sql}");
        }
    }
}
