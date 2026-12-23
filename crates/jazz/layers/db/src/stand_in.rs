//! Stand-ins: a version an older Jazz would misread, in a form it can keep
//! (SPEC 10.11).
//!
//! A client whose Jazz lacks null defaults can't be told of a version that
//! reads by them. Its rows reach that client all the same, and it skips the
//! cells of stored columns it knows no version of. After the client's app
//! moves to the version, those columns would read as if they were never set.
//!
//! So a server tells such a client of a stand-in: the version's tables,
//! columns and stored names, with the columns read by a null default optional
//! and no sharding rules (a route may need a required column). The stand-in
//! is an ordinary version to that Jazz, whose id follows from its content. An
//! empty marker table gives it an id no version of the app has.
//!
//! The store keeps the stand-in when the client's Jazz is updated. The version
//! it stands for then stores its columns where the stand-in already does, so a
//! stand-in never counts as another lineage of a name ([`is_stand_in`]).

use crate::ids::SchemaVersionId;
use crate::null_defaults::NullDefaults;
use crate::options::Error;
use crate::schema::JazzSchema;
use crate::values::StoredNames;
use jazz_model::model::public_schema::{ColumnType, TableSchemaBuilder};

/// A stand-in's marker table: this and the 32 hex digits of the version's id.
const MARKER: &str = "__jazz_stand_in_";

/// Whether `names` are a stand-in's, not those of a version of the app.
pub(crate) fn is_stand_in(names: &StoredNames) -> bool {
    names.tables.keys().any(|table| {
        table
            .strip_prefix(MARKER)
            .is_some_and(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))
    })
}

/// A version as an older client is told of it.
pub(crate) struct StandIn {
    pub(crate) id: SchemaVersionId,
    pub(crate) schema: JazzSchema,
    pub(crate) names: StoredNames,
}

/// The stand-in for `version`, which reads by `nulls`.
pub(crate) fn stand_in(
    version: &SchemaVersionId,
    schema: &JazzSchema,
    names: &StoredNames,
    nulls: &NullDefaults,
) -> Result<StandIn, Error> {
    let mut public = schema.without_permissions().public_schema().clone();
    for (name, table) in public.iter_mut() {
        table.sharding = None;
        let Some((stored, columns)) = names.tables.get(name.as_str()) else {
            continue;
        };
        for column in &mut table.columns.columns {
            if columns
                .get(column.name.as_str())
                .is_some_and(|column| nulls.of(version, stored, column).is_some())
            {
                column.nullable = true;
                column.default = None;
            }
        }
    }
    let id = uuid::Uuid::from_bytes(*version.as_bytes());
    let marker = format!("{MARKER}{}", id.simple());
    let (name, table) = TableSchemaBuilder::new(&marker)
        .nullable_column("unused", ColumnType::Boolean)
        .build_named();
    public.insert(name, table);
    let schema = JazzSchema::new(&public).map_err(crate::values::query_error)?;
    let mut names = names.clone();
    let columns = [("unused".to_owned(), "unused".to_owned())];
    names
        .tables
        .insert(marker.clone(), (marker, columns.into_iter().collect()));
    Ok(StandIn {
        id: schema.version_id(),
        schema,
        names,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::null_defaults::NullDefault;
    use crate::values::Sql;
    use jazz_model::model::public_schema::{Schema, SchemaBuilder, TablePolicies};

    /// `catalogue-stand-in-v1`: what an older client is sent, byte for byte,
    /// and the id it computes for it. The store of a client keeps both, so
    /// neither may change.
    #[test]
    fn a_stand_in_is_pinned() {
        let schema: Schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("t")
                    .column("n", ColumnType::Integer)
                    .fk_column("home", "homes")
                    .nullable_column("z", ColumnType::Text)
                    .routed_by("home")
                    .policies(TablePolicies::new()),
            )
            .table(
                TableSchemaBuilder::new("homes")
                    .column("name", ColumnType::Text)
                    .root(),
            )
            .build();
        let schema = JazzSchema::new(&schema).unwrap();
        let version = schema.version_id();
        let columns = |columns: &[(&str, &str)]| {
            let own = |(a, b): &(&str, &str)| ((*a).to_owned(), (*b).to_owned());
            columns.iter().map(own).collect()
        };
        let mut names = StoredNames::default();
        let t = columns(&[("n", "n"), ("home", "home"), ("z", "z~a1b2c3")]);
        names.tables.insert("t".into(), ("t".into(), t));
        let homes = columns(&[("name", "name")]);
        names.tables.insert("homes".into(), ("homes".into(), homes));
        let mut nulls = NullDefaults::default();
        for (column, default) in [("n", Sql::Integer(3)), ("home", Sql::Blob(vec![7; 16]))] {
            nulls
                .add(NullDefault {
                    table: "t".into(),
                    column: column.into(),
                    since: version,
                    default,
                })
                .unwrap();
        }
        let made = stand_in(&version, &schema, &names, &nulls).unwrap();
        assert!(is_stand_in(&made.names) && !is_stand_in(&names));
        assert_eq!(made.names.tables["t"], names.tables["t"]);
        let sent = serde_json::to_string(made.schema.public_schema()).unwrap();
        assert_eq!(
            sent,
            r#"{"tables":{"__jazz_stand_in_e6b727408c2c53ff9eb99280eb0fa70c":{"columns":[{"name":"unused","column_type":{"type":"Boolean"},"nullable":true}]},"homes":{"columns":[{"name":"name","column_type":{"type":"Text"},"nullable":false}]},"t":{"columns":[{"name":"n","column_type":{"type":"Integer"},"nullable":true},{"name":"home","column_type":{"type":"Uuid"},"nullable":true,"references":"homes"},{"name":"z","column_type":{"type":"Text"},"nullable":true}]}}}"#
        );
        assert_eq!(
            uuid::Uuid::from_bytes(*made.id.as_bytes()).to_string(),
            "8a4daea5-c3c9-58c8-88da-4bc91b440419"
        );
    }
}
