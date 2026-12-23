//! Columns whose optionality a migration changed (SPEC 10.11).
//!
//! `LensOp::RequireColumn` and `LensOp::RelaxColumn` keep a column's stored
//! column and rewrite no row: a null stays stored, and each version that
//! requires the column reads it as that version's default. A version that
//! declares the column optional reads the null.
//!
//! A version's default never changes once set: rows it read as one value
//! must not read as another. So a later version keeps the default its source
//! reads by, a column made optional again needs no new one, and a lens that
//! asks for another is refused.

use std::cell::RefCell;
use std::rc::Rc;

use crate::ids::SchemaVersionId;
use crate::options::{Error, ErrorCode};
use crate::storage::{SqlConnection, Storage};
use crate::values::{ColumnTags, Sql, storage};

/// Created with the first default a store records, so a store without one
/// keeps its file as it was.
///
/// `_jazz_null_defaults`: what version `since` reads a null of stored column
/// `col` as (`dflt`; an enum's by its variant's name). `older` 1: the
/// version is one whose clients may run a Jazz from before these defaults
/// (see [`NullDefault::older`]).
const DDL: &str = "\
    CREATE TABLE IF NOT EXISTS _jazz_null_defaults (tbl TEXT NOT NULL, col TEXT NOT NULL, \
     since BLOB NOT NULL, dflt NOT NULL, older INTEGER NOT NULL, \
     PRIMARY KEY (tbl, col, since)) WITHOUT ROWID;";

const TABLE: &str = "_jazz_null_defaults";

/// What one version reads a stored column's null as.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct NullDefault {
    /// Stored table and column.
    pub(crate) table: String,
    pub(crate) column: String,
    /// The version that requires the column.
    pub(crate) since: SchemaVersionId,
    /// A cell, except that an enum's names its variant: tags are a store's
    /// own.
    pub(crate) default: Sql,
    /// The version was published before the lens that set this default (one
    /// making the column optional), so an app of that version may run a
    /// Jazz that reads the null itself, and misreads it.
    pub(crate) older: bool,
}

/// Every null default a store knows.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct NullDefaults {
    entries: Vec<NullDefault>,
}

impl NullDefaults {
    pub(crate) async fn load<Driver: SqlConnection + Send>(
        conn: &Storage<Driver>,
    ) -> Result<Self, Error> {
        if !crate::schema_objects::has_table(conn, TABLE).await? {
            return Ok(Self::default());
        }
        let mut statement = conn
            .prepare(
                "SELECT tbl, col, since, dflt, older FROM _jazz_null_defaults",
                false,
            )
            .map_err(storage)?;
        let rows: Vec<(String, String, Vec<u8>, Sql, i64)> = statement
            .query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })
            .await
            .map_err(storage)?
            .collect()
            .await
            .map_err(storage)?;
        let entries = rows
            .into_iter()
            .map(|(table, column, since, default, older)| {
                let since = since.try_into().map_err(|_| {
                    Error::new(
                        ErrorCode::Storage,
                        "bad schema version in _jazz_null_defaults",
                    )
                })?;
                Ok(NullDefault {
                    table,
                    column,
                    since: SchemaVersionId::from_bytes(since),
                    default,
                    older: older != 0,
                })
            })
            .collect::<Result<_, Error>>()?;
        Ok(Self { entries })
    }

    /// Write `defaults` to the file, once each. The first `older` one also
    /// marks the file as one an earlier Jazz must not open
    /// ([`crate::format::NULL_READS_FORMAT`]).
    pub(crate) async fn record<Driver: SqlConnection + Send>(
        conn: &Storage<Driver>,
        defaults: &[NullDefault],
    ) -> Result<(), Error> {
        if defaults.is_empty() {
            return Ok(());
        }
        conn.execute_batch(DDL).await.map_err(storage)?;
        for default in defaults {
            conn.execute(
                "INSERT OR IGNORE INTO _jazz_null_defaults (tbl, col, since, dflt, older) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                crate::storage::params![
                    default.table,
                    default.column,
                    default.since.as_bytes().to_vec(),
                    default.default,
                    i64::from(default.older)
                ],
            )
            .await
            .map_err(storage)?;
        }
        if defaults.iter().any(|default| default.older) {
            crate::format::require_null_reads(conn).await?;
        }
        Ok(())
    }

    /// Add `default`, refusing another one than its version has.
    pub(crate) fn add(&mut self, default: NullDefault) -> Result<(), Error> {
        match self.of(&default.since, &default.table, &default.column) {
            Some(known) if *known == default.default => {}
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::Schema,
                    format!(
                        "schema version {} already reads a null in stored column {}.{} as another default",
                        default.since.0, default.table, default.column
                    ),
                ));
            }
            None => self.entries.push(default),
        }
        Ok(())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &NullDefault> {
        self.entries.iter()
    }

    /// What `version` reads a null of the stored column as.
    pub(crate) fn of(&self, version: &SchemaVersionId, table: &str, column: &str) -> Option<&Sql> {
        self.entries
            .iter()
            .find(|d| d.since == *version && d.table == table && d.column == column)
            .map(|d| &d.default)
    }

    /// Every distinct default some version reads a null of the stored
    /// column as.
    pub(crate) fn of_column(&self, table: &str, column: &str) -> Vec<&Sql> {
        let mut found: Vec<&Sql> = Vec::new();
        for default in &self.entries {
            if default.table == table
                && default.column == column
                && !found.contains(&&default.default)
            {
                found.push(&default.default);
            }
        }
        found
    }

    /// Whether some version reads the stored column's null as a default, so
    /// that versions may disagree on whether the column is optional.
    pub(crate) fn has_column(&self, table: &str, column: &str) -> bool {
        self.entries
            .iter()
            .any(|d| d.table == table && d.column == column)
    }

    /// Whether `version` was published with a Jazz that has null defaults,
    /// and reads some column by one.
    pub(crate) fn introduced_by(&self, version: &SchemaVersionId) -> bool {
        self.entries.iter().any(|d| d.since == *version && !d.older)
    }

    /// Whether a client on a Jazz without null defaults could misread this
    /// store's rows.
    pub(crate) fn misread_by_older_clients(&self) -> bool {
        self.entries.iter().any(|d| d.older)
    }
}

/// The defaults of one store, shared by every schema built for it: a
/// default set while a schema is in use (a live query's, a session's) is
/// read by it at once.
pub(crate) type SharedNullDefaults = Rc<RefCell<NullDefaults>>;

/// How one table of a schema version finds its columns' defaults.
#[derive(Clone)]
pub(crate) struct NullReads {
    pub(crate) defaults: SharedNullDefaults,
    pub(crate) version: SchemaVersionId,
    pub(crate) table: Rc<str>,
}

impl std::fmt::Debug for NullReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NullReads({}, {})", self.version.0, self.table)
    }
}

impl NullReads {
    /// The cell a null of stored column `column` reads as.
    pub(crate) fn cell(&self, column: &str, tags: Option<&ColumnTags>) -> Option<Sql> {
        let defaults = self.defaults.borrow();
        if defaults.is_empty() {
            return None;
        }
        defaults
            .of(&self.version, &self.table, column)
            .map(|default| tagged(default, tags))
    }
}

/// `default` as this store's cell: an enum's variants (one, or a JSON array
/// of them) by their tags.
pub(crate) fn tagged(default: &Sql, tags: Option<&ColumnTags>) -> Sql {
    let (Some(tags), Sql::Text(text)) = (tags, default) else {
        return default.clone();
    };
    let Ok(text) = std::str::from_utf8(text) else {
        return default.clone();
    };
    let tags = tags.borrow();
    if let Some(tag) = tags.tag(text) {
        return Sql::Integer(tag);
    }
    let array = serde_json::from_str::<Vec<String>>(text)
        .ok()
        .and_then(|names| {
            names
                .iter()
                .map(|name| tags.tag(name))
                .collect::<Option<Vec<i64>>>()
        })
        .and_then(|tags| serde_json::to_string(&tags).ok());
    match array {
        Some(array) => Sql::Text(array.into()),
        None => default.clone(),
    }
}
