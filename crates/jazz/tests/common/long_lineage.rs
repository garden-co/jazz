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

fn build(tables: &[Columns]) -> JazzSchema {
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
    compile_schema(&builder.build())
}

pub fn table_name(t: usize) -> String {
    format!("table_{t:02}")
}

/// Every version, oldest first (`MIGRATIONS + 1` of them), and the lens
/// into each one after the first.
pub fn lineage() -> (Vec<JazzSchema>, Vec<MigrationLens>) {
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
    let mut schemas = vec![build(&tables)];
    let mut lenses = Vec::new();
    for m in 0..MIGRATIONS {
        // Spread the changes over the tables, a prime stride apart.
        let t = (m * 37) % TABLES;
        let op = if m % RENAME_EVERY == RENAME_EVERY - 1 {
            let column = &mut tables[t][0].0;
            let from = column.clone();
            *column = format!("{from}_r{m}");
            LensOp::RenameColumn {
                from,
                to: column.clone(),
            }
        } else {
            let column = format!("added_{m}");
            tables[t].push((column.clone(), ColumnType::Text, true));
            LensOp::AddColumn {
                column,
                default: Value::Nullable(None),
            }
        };
        let next = build(&tables);
        lenses.push(
            MigrationLens::new(
                schemas.last().unwrap().version_id(),
                next.version_id(),
                vec![TableLens {
                    source_table: table_name(t),
                    target_table: table_name(t),
                    ops: vec![op],
                }],
            )
            .expect("valid lens"),
        );
        schemas.push(next);
    }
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
