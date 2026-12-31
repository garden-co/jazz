//! Opening a fresh store under the app's current schema version alone.
//!
//! Where a version stores its columns follows from the versions before it
//! (SPEC 10.7), so a fresh store used to admit every version the app ever
//! shipped to reach the current one. [`CurrentVersion`] is what admitting
//! them leaves that the current version's reads, writes and sync use: where
//! it stores what it declares, the stored columns only earlier versions
//! name, the cells lenses fill, and each earlier version's id with a digest
//! of its names, by which the store tells its upstream it needs none of
//! them. The app's tooling computes it once, when it generates migrations.

use std::collections::BTreeMap;
#[cfg(feature = "sqlite")]
use std::collections::BTreeSet;
use std::rc::Rc;

use crate::db::sync::{CatalogueCell, Cell};
use crate::ids::SchemaVersionId;
use crate::names::LensCell;
#[cfg(feature = "sqlite")]
use crate::names::{Names, names_digest};
use crate::null_defaults::NullDefault;
use crate::options::Error;
use crate::records::{Value, ValueType};
use crate::schema::{JazzSchema, MergeStrategy};
use crate::values::{Column, Counting, Schema, StoredNames, Table};

/// What a [`CurrentVersion`]'s fields mean, and how a store derives names
/// from migrations: a build that changes either writes another number.
const FORMAT: u32 = 1;

/// A version id or names digest, which the JSON writes as lowercase hex.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Hex16([u8; 16]);

impl serde::Serialize for Hex16 {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&crate::compile::hex(&self.0))
    }
}

impl<'de> serde::Deserialize<'de> for Hex16 {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = <std::borrow::Cow<'de, str>>::deserialize(deserializer)?;
        let digits = text.len() == 32 && text.bytes().all(|b| b.is_ascii_hexdigit());
        digits
            .then(|| u128::from_str_radix(&text, 16).ok())
            .flatten()
            .map(|bits| Self(bits.to_be_bytes()))
            .ok_or_else(|| serde::de::Error::custom("not 32 hex digits"))
    }
}

/// See the module documentation.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct CurrentVersion {
    /// [`FORMAT`]: another build's is not read.
    format: u32,
    /// The current version.
    version: Hex16,
    /// Every version admitting the app's history admits, in admission
    /// order, with the digest of its names; the current one among them.
    lineage: Vec<(Hex16, Hex16)>,
    /// The current version's tables and columns stored under another name:
    /// (table, stored table, (column, stored column)).
    pub(crate) names: Vec<(String, String, Vec<(String, String)>)>,
    /// Stored tables and columns the current version does not declare, or
    /// declares otherwise than the store keeps them.
    pub(crate) stored: Vec<StoredTable>,
    /// The cells lenses fill, and what versions read nulls as.
    pub(crate) cells: Vec<CatalogueCell>,
    /// Stored tables some version keeps only the latest row version of.
    pub(crate) latest_only: Vec<String>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct StoredTable {
    stored: String,
    /// A table no longer declared: its branch columns.
    branch_by: Vec<String>,
    columns: Vec<StoredColumn>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct StoredColumn {
    stored: String,
    ty: ValueType,
    default: Option<Value>,
    json: bool,
    variants: Option<Vec<String>>,
    merge: MergeStrategy,
    merge_fn: u32,
    /// `None`: versions disagree ([`Counting::Disputed`]).
    counts: Option<bool>,
}

impl StoredColumn {
    #[cfg(feature = "sqlite")]
    fn of(column: &Column) -> Self {
        Self {
            stored: column.stored.clone(),
            ty: column.ty.clone(),
            default: column.default.clone(),
            json: column.json,
            variants: column.variants.as_deref().map(<[String]>::to_vec),
            merge: column.merge,
            merge_fn: column.merge_fn,
            counts: match column.counting {
                Some(Counting::Changes) => Some(true),
                Some(Counting::Plain) | None => Some(false),
                Some(Counting::Disputed) => None,
            },
        }
    }

    fn column(&self) -> Column {
        Column {
            name: self.stored.clone(),
            stored: self.stored.clone(),
            ty: self.ty.clone(),
            default: self.default.clone(),
            json: self.json,
            json_type: None,
            variants: self.variants.as_deref().map(Rc::from),
            tags: None,
            null_reads: None,
            merge: self.merge,
            merge_fn: self.merge_fn,
            counting: Some(match self.counts {
                Some(true) => Counting::Changes,
                Some(false) => Counting::Plain,
                None => Counting::Disputed,
            }),
        }
    }
}

impl CurrentVersion {
    /// What a store that admitted the app's whole history keeps for
    /// `current`, the version it opened under.
    #[cfg(feature = "sqlite")]
    pub(crate) fn of(
        current: &Schema,
        names: &Names,
        physical: &Schema,
        latest_only: &BTreeSet<String>,
    ) -> Self {
        let mut stored = Vec::new();
        for (name, table) in &physical.tables {
            let declared = current.by_stored(name).map(Table::physical);
            let columns: Vec<StoredColumn> = table
                .columns
                .iter()
                .filter(|column| {
                    !declared
                        .as_ref()
                        .and_then(|declared| declared.column(&column.stored))
                        .is_some_and(|declared| declared.stored_alike(column))
                })
                .map(StoredColumn::of)
                .collect();
            if declared.is_none() || !columns.is_empty() {
                stored.push(StoredTable {
                    stored: name.clone(),
                    branch_by: match declared {
                        None => table.branch_by.clone(),
                        Some(_) => Vec::new(),
                    },
                    columns,
                });
            }
        }
        Self {
            format: FORMAT,
            version: Hex16(*current.version.as_bytes()),
            lineage: names
                .in_order()
                .into_iter()
                .map(|(version, names)| (Hex16(*version.as_bytes()), Hex16(names_digest(names))))
                .collect(),
            names: current
                .tables
                .values()
                .filter_map(|table| {
                    let columns: Vec<_> = table
                        .columns
                        .iter()
                        .filter(|column| column.name != column.stored)
                        .map(|column| (column.name.clone(), column.stored.clone()))
                        .collect();
                    (table.name != table.stored || !columns.is_empty())
                        .then(|| (table.name.clone(), table.stored.clone(), columns))
                })
                .collect(),
            stored,
            cells: names
                .cells()
                .iter()
                .map(CatalogueCell::from)
                .chain(
                    names
                        .null_defaults()
                        .iter()
                        .map(CatalogueCell::null_default),
                )
                .collect(),
            latest_only: latest_only.iter().cloned().collect(),
        }
    }

    /// Where the current version stores what `schema` declares.
    pub(crate) fn stored_names(&self) -> StoredNames {
        StoredNames {
            tables: self
                .names
                .iter()
                .map(|(table, stored, columns)| {
                    (
                        table.clone(),
                        (stored.clone(), columns.iter().cloned().collect()),
                    )
                })
                .collect(),
        }
    }

    pub(crate) fn lens_cells(&self) -> Result<Vec<LensCell>, Error> {
        let mut cells = Vec::new();
        for cell in &self.cells {
            if cell.as_null_default()?.is_none() {
                cells.push(LensCell::try_from(cell.clone())?);
            }
        }
        Ok(cells)
    }

    /// What versions read nulls of columns they require as (SPEC 10.11).
    pub(crate) fn null_defaults(&self) -> Result<Vec<NullDefault>, Error> {
        let nulls = self.cells.iter().map(CatalogueCell::as_null_default);
        nulls.filter_map(Result::transpose).collect()
    }

    pub(crate) fn versions(&self) -> impl Iterator<Item = (SchemaVersionId, [u8; 16])> {
        self.lineage
            .iter()
            .map(|(version, digest)| (SchemaVersionId::from_bytes(version.0), digest.0))
    }

    /// The store's tables as `(created, added)`: unioned in that order they
    /// are the tables admitting the history leaves. A column kept otherwise
    /// than the current version declares it is left out of the first, and so
    /// is one with a default: a version before it leaves it out of the rows
    /// it inserts, which the stored default then fills.
    pub(crate) fn tables(&self, current: &Schema) -> (Schema, Schema) {
        let mut created = current.clone();
        let mut added = Schema {
            tables: BTreeMap::new(),
            jazz: current.jazz.clone(),
            version: current.version,
            policies_from: None,
            bundle: None,
            stored_names: false,
        };
        let mut stored: BTreeMap<&str, (&[String], Vec<Column>)> = self
            .stored
            .iter()
            .map(|kept| {
                let columns = kept.columns.iter().map(StoredColumn::column).collect();
                (kept.stored.as_str(), (&kept.branch_by[..], columns))
            })
            .collect();
        for table in current.tables.values() {
            for column in table.physical().columns {
                if column.default.is_none() {
                    continue;
                }
                let (_, columns) = stored.entry(&table.stored).or_default();
                if columns.iter().all(|kept| kept.stored != column.stored) {
                    columns.push(column);
                }
            }
        }
        for (stored, (branch_by, columns)) in stored {
            let name = created
                .tables
                .iter()
                .find(|(_, table)| table.stored == stored)
                .map(|(name, _)| name.clone());
            let mut table = Table::stored_only(stored.to_owned(), Vec::new());
            match name.and_then(|name| created.tables.get_mut(&name)) {
                Some(declared) => {
                    // Its indexes name these columns: made once they exist.
                    let physical = declared.physical();
                    declared
                        .columns
                        .retain(|c| columns.iter().all(|kept| kept.stored != c.stored));
                    let (now, later) = std::mem::take(&mut declared.indexes)
                        .into_iter()
                        .zip(physical.indexes)
                        .partition::<Vec<_>, _>(|(_, stored)| {
                            stored
                                .iter()
                                .all(|c| columns.iter().all(|kept| kept.stored != *c))
                        });
                    declared.indexes = now.into_iter().map(|(index, _)| index).collect();
                    table.indexes = later.into_iter().map(|(_, stored)| stored).collect();
                }
                None => table.branch_by = branch_by.to_vec(),
            }
            table.columns = columns;
            added.tables.insert(stored.to_owned(), table);
        }
        (created, added)
    }

    /// Whether this was computed for `schema`.
    pub(crate) fn fits(&self, schema: &JazzSchema) -> bool {
        self.format == FORMAT
            && *schema.version_id().as_bytes() == self.version.0
            && self.lineage.iter().any(|(id, _)| *id == self.version)
    }
}

impl From<&LensCell> for CatalogueCell {
    fn from(cell: &LensCell) -> Self {
        use crate::names::LensCellRule::{Copy, Dropped};
        let (source, default) = match &cell.rule {
            Copy(source) => (Some(source.clone()), Cell::Null),
            Dropped(default) => (None, Cell::from(default.clone())),
        };
        Self {
            table: cell.table.clone(),
            column: cell.column.clone(),
            since: *cell.since.as_bytes(),
            source,
            default,
        }
    }
}

impl TryFrom<CatalogueCell> for LensCell {
    type Error = Error;
    fn try_from(cell: CatalogueCell) -> Result<Self, Error> {
        use crate::names::LensCellRule::{Copy, Dropped};
        Ok(Self {
            rule: match cell.source {
                Some(source) => Copy(source),
                // A dropped column's default is a stored value, never
                // chunked: one that is is malformed, and refused.
                None => Dropped(crate::values::Sql::try_from(&cell.default)?),
            },
            table: cell.table,
            column: cell.column,
            since: SchemaVersionId::from_bytes(cell.since),
        })
    }
}
