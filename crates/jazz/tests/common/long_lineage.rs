//! A synthetic app with a long migration history: [`TABLES`] tables of
//! [`BASE_COLUMNS`] columns, then [`MIGRATIONS`] migrations, each adding a
//! nullable column to one table or (every [`RENAME_EVERY`]th) renaming
//! one. It has about the size of a mature app's schema (80 tables, ~550
//! columns, 60 migrations), which is what opening a store with the app's
//! lineage costs scale with.

use jazz::protocol::{LensOp, MigrationLens, TableLens};
use std::collections::BTreeMap;

use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use super::{allow_all_policies, compile_schema};

pub const TABLES: usize = 80;
pub const BASE_COLUMNS: usize = 6;
pub const MIGRATIONS: usize = 60;
pub const RENAME_EVERY: usize = 7;

/// The columns of one table at one point of the history: name, type,
/// nullable.
type Columns = Vec<(String, ColumnType, bool)>;

fn source(tables: &[Columns]) -> jazz::tools::Schema {
    let mut builder = SchemaBuilder::new();
    for (t, columns) in tables.iter().enumerate() {
        let mut table = TableSchemaBuilder::new(&table_name(t));
        for (name, ty, nullable) in columns {
            table = if *nullable {
                table.nullable_column(name, ty.clone())
            } else {
                table.column(name, ty.clone())
            };
        }
        builder = builder.table(table.policies(allow_all_policies()));
    }
    builder.build()
}

pub fn table_name(t: usize) -> String {
    format!("table_{t:02}")
}

/// One migration of the history: the table it changes and how.
pub enum Change {
    Add(String),
    Rename { from: String, to: String },
}

/// Every version's source schema, oldest first (`MIGRATIONS + 1` of them),
/// and the change (table, what) into each one after the first.
pub fn history() -> (Vec<jazz::tools::Schema>, Vec<(String, Change)>) {
    let types = [
        ColumnType::Text,
        ColumnType::Integer,
        ColumnType::Boolean,
        ColumnType::Text,
        ColumnType::Double,
        ColumnType::Timestamp,
    ];
    let mut tables: Vec<Columns> = (0..TABLES)
        .map(|_| {
            (0..BASE_COLUMNS)
                .map(|c| (format!("c{c}"), types[c % types.len()].clone(), false))
                .collect()
        })
        .collect();
    let mut schemas = vec![source(&tables)];
    let mut changes = Vec::new();
    for m in 0..MIGRATIONS {
        // Spread the changes over the tables, a prime stride apart.
        let t = (m * 37) % TABLES;
        let change = if m % RENAME_EVERY == RENAME_EVERY - 1 {
            let column = &mut tables[t][0].0;
            let from = column.clone();
            *column = format!("{from}_r{m}");
            Change::Rename {
                from,
                to: column.clone(),
            }
        } else {
            let column = format!("added_{m}");
            tables[t].push((column.clone(), ColumnType::Text, true));
            Change::Add(column)
        };
        changes.push((table_name(t), change));
        schemas.push(source(&tables));
    }
    (schemas, changes)
}

/// Every version, oldest first (`MIGRATIONS + 1` of them), and the lens
/// into each one after the first.
pub fn lineage() -> (Vec<JazzSchema>, Vec<MigrationLens>) {
    let (sources, changes) = history();
    let schemas: Vec<JazzSchema> = sources.iter().map(compile_schema).collect();
    let lenses = changes
        .into_iter()
        .enumerate()
        .map(|(m, (table, change))| {
            let op = match change {
                Change::Add(column) => LensOp::AddColumn {
                    column,
                    default: Value::Nullable(None),
                },
                Change::Rename { from, to } => LensOp::RenameColumn { from, to },
            };
            MigrationLens::new(
                schemas[m].version_id(),
                schemas[m + 1].version_id(),
                vec![TableLens {
                    source_table: table.clone(),
                    target_table: table,
                    ops: vec![op],
                }],
            )
            .expect("valid lens")
        })
        .collect();
    (schemas, lenses)
}

/// Cells for a new row of `table` under `schema`: every base column, and
/// `added` in each column a migration added.
pub fn row(schema: &JazzSchema, table: &str, added: &str) -> BTreeMap<String, Value> {
    let table = schema
        .tables()
        .iter()
        .find(|t| t.name.as_str() == table)
        .expect("table in schema");
    table
        .columns
        .iter()
        .map(|column| {
            let name = column.name.to_string();
            let value = match name.get(..2) {
                Some("c1") => Value::I32(1),
                Some("c2") => Value::Bool(true),
                Some("c4") => Value::F64(4.0),
                Some("c5") => Value::U64(5),
                Some("ad") => Value::Nullable(Some(Box::new(Value::String(added.into())))),
                _ => Value::String(name.clone()),
            };
            (name, value)
        })
        .collect()
}
