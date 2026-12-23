//! Optional columns a migration made required (SPEC 10.11).
//!
//! `LensOp::RequireColumn` keeps the column's stored column and rewrites no
//! row: a null stays stored, and each version that requires the column reads
//! it as that version's default. A version that declares the column optional
//! reads the null.
//!
//! A version's default never changes once set: rows it read as one value
//! must not read as another. A later version that goes on requiring the
//! column keeps the default its source reads by.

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
/// `col` as (`dflt`; an enum's by its variant's name).
const DDL: &str = "\
    CREATE TABLE IF NOT EXISTS _jazz_null_defaults (tbl TEXT NOT NULL, col TEXT NOT NULL, \
     since BLOB NOT NULL, dflt NOT NULL, \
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
                "SELECT tbl, col, since, dflt FROM _jazz_null_defaults",
                false,
            )
            .map_err(storage)?;
        let rows: Vec<(String, String, Vec<u8>, Sql)> = statement
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .await
            .map_err(storage)?
            .collect()
            .await
            .map_err(storage)?;
        let entries = rows
            .into_iter()
            .map(|(table, column, since, default)| {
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
                })
            })
            .collect::<Result<_, Error>>()?;
        Ok(Self { entries })
    }

    /// Write `defaults` to the file, once each.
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
                "INSERT OR IGNORE INTO _jazz_null_defaults (tbl, col, since, dflt) \
                 VALUES (?1, ?2, ?3, ?4)",
                crate::storage::params![
                    default.table,
                    default.column,
                    default.since.as_bytes().to_vec(),
                    default.default
                ],
            )
            .await
            .map_err(storage)?;
        }
        Ok(())
    }

    /// Add `default`, refusing another one than its version has.
    pub(crate) fn add(&mut self, default: NullDefault) -> Result<(), Error> {
        self.check(&default)?;
        if self
            .of(&default.since, &default.table, &default.column)
            .is_none()
        {
            self.entries.push(default);
        }
        Ok(())
    }

    /// Refuse `default` if its version has another one.
    pub(crate) fn check(&self, default: &NullDefault) -> Result<(), Error> {
        match self.of(&default.since, &default.table, &default.column) {
            Some(known) if *known != default.default => Err(Error::new(
                ErrorCode::Schema,
                format!(
                    "schema version {} already reads a null in stored column {}.{} as {}, and \
                     can't read it as another default, {}: an `m.require` default can't change \
                     once deployed. Put the deployed default back in the migration",
                    default.since.0,
                    default.table,
                    default.column,
                    cell_text(known),
                    cell_text(&default.default)
                ),
            )),
            _ => Ok(()),
        }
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

    /// Whether `version` reads some column by a default, which only a Jazz
    /// that has them can do.
    pub(crate) fn read_by(&self, version: &SchemaVersionId) -> bool {
        self.entries.iter().any(|d| d.since == *version)
    }
}

/// A default, for an error message.
fn cell_text(cell: &Sql) -> String {
    match cell {
        Sql::Null => "null".into(),
        Sql::Integer(n) => n.to_string(),
        Sql::Real(n) => n.to_string(),
        Sql::Text(text) => format!("{:?}", String::from_utf8_lossy(text)),
        Sql::Blob(bytes) => format!("{} bytes", bytes.len()),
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
