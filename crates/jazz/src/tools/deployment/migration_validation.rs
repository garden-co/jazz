//! Schema/lens checks shared by runtime ingestion and deployment preparation.
use std::collections::{BTreeMap, BTreeSet};

use crate::protocol::{LensOp, MigrationLens, SchemaVersion};
use crate::records::ValueType;
use crate::schema::{
    ColumnSchema, JazzSchema, TableSchema, physical_value_epoch_is_compatible,
    registered_column_transform,
};

/// Why a schema/lens pair was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The catalogue update is not a valid migration.
    InvalidCatalogueUpdate(&'static str),
    /// The lens does not turn a table's columns into its target columns.
    ColumnsNotReproduced {
        /// The target table.
        table: String,
        /// Each target or source column that comes out differently, with how.
        columns: Vec<String>,
    },
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidCatalogueUpdate(reason) => write!(f, "invalid catalogue update: {reason}"),
            Self::ColumnsNotReproduced { table, columns } => write!(
                f,
                "invalid catalogue update: the migration does not produce the columns of table \
                 {table:?} ({}); a migration can add, drop or rename a column, but a column it \
                 keeps or renames must keep its type and optionality",
                columns.join("; ")
            ),
        }
    }
}

fn optional(column: &ColumnSchema) -> bool {
    matches!(column.column_type, crate::records::ValueType::Nullable(_))
}

/// Why `produced`'s enum variants don't reach `target`'s, when the two
/// columns differ only there.
fn enum_variants_problem(produced: &ColumnSchema, target: &ColumnSchema) -> Option<String> {
    let (Some(produced_variants), Some(target_variants)) = (
        produced.enum_variants.as_ref(),
        target.enum_variants.as_ref(),
    ) else {
        return None;
    };
    let mut widened = produced.clone();
    widened.enum_variants = Some(target_variants.clone());
    if &widened != target {
        return None;
    }
    let missing = produced_variants
        .iter()
        .filter(|variant| !target_variants.contains(variant))
        .map(|variant| format!("{variant:?}"))
        .collect::<Vec<_>>();
    Some(if missing.is_empty() {
        "reorders its enum variants; add new variants at the end of the list".to_owned()
    } else {
        format!(
            "no longer declares enum variant{} {}; adding enum variants is supported, renaming \
             or removing them is not yet",
            if missing.len() == 1 { "" } else { "s" },
            missing.join(", ")
        )
    })
}

/// Make `column` (its target name) required, or optional: every version reads
/// a stored null either as null or as one default (SPEC 10.11), which only a
/// plain column can do.
fn change_optionality(
    columns: &mut BTreeMap<String, ColumnSchema>,
    source: &TableSchema,
    target: &TableSchema,
    column: &String,
    to_optional: bool,
) -> Result<(), Error> {
    let refuse = |reason| Err(Error::InvalidCatalogueUpdate(reason));
    let Some(changed) = columns.get_mut(column) else {
        return refuse("column whose optionality changes is unknown");
    };
    let Some(target_column) = target.columns.iter().find(|found| found.name == *column) else {
        return refuse("column whose optionality changes is absent from target");
    };
    if optional(changed) == to_optional || optional(target_column) != to_optional {
        return refuse("migration changes a column's optionality the wrong way");
    }
    if source.branch_by.contains(column) || target.branch_by.contains(column) {
        return refuse("a branch column's optionality is immutable");
    }
    if target.references.contains_key(column) {
        return refuse("changing whether a reference is optional is not supported");
    }
    if target
        .merge_strategies
        .get(column)
        .is_some_and(|merge| *merge != crate::schema::MergeStrategy::Lww)
    {
        return refuse("changing whether a merging column is optional is not supported");
    }
    changed.column_type = match &changed.column_type {
        ValueType::Nullable(inner) => (**inner).clone(),
        required => ValueType::Nullable(Box::new(required.clone())),
    };
    Ok(())
}

pub fn validate_migration_lens_between(
    lens: &MigrationLens,
    source: &SchemaVersion,
    target: &SchemaVersion,
) -> Result<(), Error> {
    for table_lens in &lens.table_lenses {
        let source_table = source
            .schema
            .tables
            .iter()
            .find(|table| table.name == table_lens.source_table)
            .ok_or(Error::InvalidCatalogueUpdate("table lens is unknown"))?;
        let target_table = target
            .schema
            .tables
            .iter()
            .find(|table| table.name == table_lens.target_table)
            .ok_or(Error::InvalidCatalogueUpdate("table lens is unknown"))?;
        let target_bindings = target_table
            .branch_by
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();
        let mut branch_columns = source_table
            .branch_by
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();
        let mut columns = source_table
            .columns
            .iter()
            .cloned()
            .map(|column| (column.name.clone(), column))
            .collect::<BTreeMap<_, _>>();
        let mut saw_table_rename = source_table.name == target_table.name;
        for op in &table_lens.ops {
            match op {
                LensOp::RenameTable { from, to } => {
                    if saw_table_rename || from != &source_table.name || to != &target_table.name {
                        return Err(Error::InvalidCatalogueUpdate(
                            "table rename does not match lens endpoints",
                        ));
                    }
                    saw_table_rename = true;
                }
                LensOp::RenameColumn { from, to } => {
                    if columns.contains_key(to) {
                        return Err(Error::InvalidCatalogueUpdate(
                            "column rename collides with existing column",
                        ));
                    }
                    let mut column = columns.remove(from).ok_or(Error::InvalidCatalogueUpdate(
                        "column rename source is unknown",
                    ))?;
                    column.name = to.clone();
                    columns.insert(to.clone(), column);
                    if branch_columns.remove(from) {
                        branch_columns.insert(to.clone());
                    }
                }
                LensOp::CopyColumn { from, to } => {
                    if columns.contains_key(to) {
                        return Err(Error::InvalidCatalogueUpdate(
                            "column copy collides with existing column",
                        ));
                    }
                    let mut column =
                        columns
                            .get(from)
                            .cloned()
                            .ok_or(Error::InvalidCatalogueUpdate(
                                "column copy source is unknown",
                            ))?;
                    column.name = to.clone();
                    columns.insert(to.clone(), column);
                }
                LensOp::AddColumn { column, .. } => {
                    if columns.contains_key(column) {
                        return Err(Error::InvalidCatalogueUpdate("added column already exists"));
                    }
                    let target_column = target_table
                        .columns
                        .iter()
                        .find(|candidate| candidate.name == *column)
                        .cloned()
                        .ok_or(Error::InvalidCatalogueUpdate(
                            "added column is absent from target",
                        ))?;
                    columns.insert(column.clone(), target_column);
                    if target_bindings.contains(column) && columns[column].default.is_none() {
                        return Err(Error::InvalidCatalogueUpdate(
                            "added branch column requires a migration default",
                        ));
                    }
                }
                LensOp::DropColumn { column, .. } => {
                    if branch_columns.contains(column) {
                        return Err(Error::InvalidCatalogueUpdate(
                            "table branch columns cannot be removed",
                        ));
                    }
                    if columns.remove(column).is_none() {
                        return Err(Error::InvalidCatalogueUpdate(
                            "dropped column is absent from source",
                        ));
                    }
                }
                LensOp::TransformColumn { column, transform } => {
                    if branch_columns.contains(column) {
                        return Err(Error::InvalidCatalogueUpdate(
                            "branch column type and migration default are immutable",
                        ));
                    }
                    validate_transform_column(columns.get(column), transform)?;
                    let source_column = columns.get(column).ok_or(
                        Error::InvalidCatalogueUpdate("transformed column is absent from source"),
                    )?;
                    let target_column = target_table
                        .columns
                        .iter()
                        .find(|candidate| candidate.name == *column)
                        .ok_or(Error::InvalidCatalogueUpdate(
                            "transformed column is absent from target",
                        ))?;
                    if !physical_value_epoch_is_compatible(
                        &source_column.column_type,
                        &target_column.column_type,
                    ) || source_column.large_value_kind != target_column.large_value_kind
                    {
                        return Err(Error::InvalidCatalogueUpdate(
                            "column transform changes physical value or large-value semantic kind",
                        ));
                    }
                    columns.insert(column.clone(), target_column.clone());
                }
                LensOp::RequireColumn { column, .. } => {
                    change_optionality(&mut columns, source_table, target_table, column, false)?;
                }
                LensOp::RelaxColumn { column, .. } => {
                    change_optionality(&mut columns, source_table, target_table, column, true)?;
                }
                LensOp::RejectSourceDelta { .. } => {}
            }
        }
        if !saw_table_rename {
            return Err(Error::InvalidCatalogueUpdate(
                "renamed table requires an explicit RenameTable operation",
            ));
        }
        if !branch_columns.is_subset(&target_bindings) {
            return Err(Error::InvalidCatalogueUpdate(
                "table branch columns cannot be removed",
            ));
        }
        let target_columns = target_table
            .columns
            .iter()
            .cloned()
            .map(|column| (column.name.clone(), column))
            .collect::<BTreeMap<_, _>>();
        for branch_column in &branch_columns {
            let Some(source_column) = columns.get(branch_column) else {
                continue;
            };
            let Some(target_column) = target_columns.get(branch_column) else {
                continue;
            };
            if source_column.column_type != target_column.column_type
                || source_column.default != target_column.default
            {
                return Err(Error::InvalidCatalogueUpdate(
                    "branch column type and migration default are immutable",
                ));
            }
        }
        // Ordinary defaults affect future inserts, not existing-row projection.
        // Branch defaults were checked above because they determine row identity.
        // A kept column may gain enum variants at the end of its list: rows
        // written under the source hold only its variants, which the target
        // still declares in the same order, so they pass unchanged and sort
        // as before (no store renumbers its tags). A variant the target no
        // longer declares (renaming or removing one needs a value mapping),
        // or one it moves, is refused below.
        for column in columns.values_mut() {
            column.default = None;
            if let (Some(produced), Some(target)) = (
                column.enum_variants.as_ref(),
                target_table
                    .columns
                    .iter()
                    .find(|candidate| candidate.name == column.name)
                    .and_then(|target| target.enum_variants.as_ref()),
            ) && target.starts_with(produced)
            {
                column.enum_variants = Some(target.clone());
            }
        }
        let target_columns = target_columns
            .into_iter()
            .map(|(name, mut column)| {
                column.default = None;
                (name, column)
            })
            .collect::<BTreeMap<_, _>>();
        if columns != target_columns {
            let names = columns
                .keys()
                .chain(target_columns.keys())
                .collect::<BTreeSet<_>>();
            let columns = names
                .into_iter()
                .filter_map(|name| match (columns.get(name), target_columns.get(name)) {
                    (Some(_), None) => Some(format!("{name:?} is left over")),
                    (None, Some(_)) => Some(format!("{name:?} is missing")),
                    (Some(produced), Some(target)) if produced != target => Some(
                        if let Some(problem) = enum_variants_problem(produced, target) {
                            format!("{name:?} {problem}")
                        } else if optional(produced) != optional(target) {
                            format!(
                                "{name:?} comes out {} but is {}",
                                if optional(produced) {
                                    "optional"
                                } else {
                                    "required"
                                },
                                if optional(target) {
                                    "optional"
                                } else {
                                    "required"
                                }
                            )
                        } else {
                            format!("{name:?} comes out with another type")
                        },
                    ),
                    _ => None,
                })
                .collect();
            return Err(Error::ColumnsNotReproduced {
                table: target_table.name.to_string(),
                columns,
            });
        }
    }
    Ok(())
}

pub fn validate_lineage_table_partition(
    source: &JazzSchema,
    target: &JazzSchema,
    lens: &MigrationLens,
    new_tables: &[String],
    dropped_tables: &[String],
) -> Result<(), Error> {
    let source_tables = source
        .tables
        .iter()
        .map(|table| table.name.clone())
        .collect::<BTreeSet<_>>();
    let target_tables = target
        .tables
        .iter()
        .map(|table| table.name.clone())
        .collect::<BTreeSet<_>>();
    let related_source = lens
        .table_lenses
        .iter()
        .map(|table| table.source_table.clone())
        .collect::<BTreeSet<_>>();
    let related_target = lens
        .table_lenses
        .iter()
        .map(|table| table.target_table.clone())
        .collect::<BTreeSet<_>>();
    let new = new_tables.iter().cloned().collect::<BTreeSet<_>>();
    let dropped = dropped_tables.iter().cloned().collect::<BTreeSet<_>>();
    if related_source.len() != lens.table_lenses.len()
        || related_target.len() != lens.table_lenses.len()
        || new.len() != new_tables.len()
        || dropped.len() != dropped_tables.len()
        || !related_source.is_disjoint(&dropped)
        || !related_target.is_disjoint(&new)
        || related_source
            .union(&dropped)
            .cloned()
            .collect::<BTreeSet<_>>()
            != source_tables
        || related_target.union(&new).cloned().collect::<BTreeSet<_>>() != target_tables
    {
        return Err(Error::InvalidCatalogueUpdate(
            "lineage table declarations do not partition schemas",
        ));
    }
    Ok(())
}

fn validate_transform_column(column: Option<&ColumnSchema>, transform: &str) -> Result<(), Error> {
    validate_registered_transform(transform)?;
    let Some(_) = column else {
        return Err(Error::InvalidCatalogueUpdate("transform column is unknown"));
    };
    Ok(())
}

fn validate_registered_transform(transform: &str) -> Result<(), Error> {
    let Some(semantics) = registered_column_transform(transform) else {
        return Err(Error::InvalidCatalogueUpdate(
            "transform column is not registered",
        ));
    };
    if !semantics.bijective || !semantics.canonical_equality_preserving {
        return Err(Error::InvalidCatalogueUpdate(
            "transform column is not bijective and canonical-preserving",
        ));
    }
    Ok(())
}
