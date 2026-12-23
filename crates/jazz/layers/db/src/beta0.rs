//! What v2.0.0-beta.0 reads of a catalogue schema version (SPEC 8.10).
//!
//! A store written before replicas recorded what they strip says nothing of
//! the versions its writer skipped: it is byte for byte what a store that
//! skipped none would hold, clocks aside. So only a column introduced by a
//! version that writer could not read may have been stripped from its rows.
//! Every released build that skips versions (v2.0.0-alpha.68, .69, .70 and
//! v2.0.0-beta.0) has the same schema vocabulary, frozen here. It never
//! follows the current types: a type or key added later is one beta.0 lacks.
//!
//! The rules are beta.0's `CatalogueSchema` decoder's. An unknown variant,
//! and an unknown field of the schema or of a column type, is not read. An
//! unknown key anywhere else is ignored, and the version is read only if it
//! keeps its id without that key.

use jazz_model::schema::JazzSchema;
use serde_json::{Map, Value};

/// Each column type beta.0 has, with the fields it takes beside `type`.
const COLUMN_TYPES: &[(&str, &[&str])] = &[
    ("Integer", &[]),
    ("BigInt", &[]),
    ("Boolean", &[]),
    ("Text", &[]),
    ("Enum", &["variants"]),
    ("ScalarEnum", &["name", "variants"]),
    ("EnumPayload", &["cases"]),
    ("Timestamp", &[]),
    ("Double", &[]),
    ("Uuid", &[]),
    ("TransactionId", &[]),
    ("Bytea", &[]),
    ("Json", &["schema"]),
    ("Array", &["element"]),
    ("Row", &["columns"]),
];
const VALUE_TYPES: &[&str] = &[
    "Integer",
    "BigInt",
    "Double",
    "Boolean",
    "Text",
    "Timestamp",
    "Uuid",
    "TransactionId",
    "Bytea",
    "Array",
    "Row",
    "Null",
];
const MERGE_STRATEGIES: &[&str] = &["Counter", "GSet", "Text", "Markdown", "Html"];
const HISTORY: &[&str] = &["full", "latest"];
const TABLE_KEYS: &[&str] = &[
    "columns",
    "indexed_columns",
    "composite_indexes",
    "policies",
    "branchBy",
    "history",
];
const COLUMN_KEYS: &[&str] = &[
    "name",
    "column_type",
    "nullable",
    "references",
    "default",
    "merge_strategy",
];

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static LACKS: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}

/// Until reset with `None`, judge as if beta.0 lacked column type `name`:
/// how a test has an unreadable version while no type is newer than beta.0.
#[cfg(any(test, feature = "testing"))]
pub fn set_beta0_lacks_for_test(name: Option<&'static str>) {
    LACKS.with(|lacks| lacks.set(name));
}

fn lacks(_name: &str) -> bool {
    #[cfg(any(test, feature = "testing"))]
    let lacked = LACKS.with(std::cell::Cell::get) == Some(_name);
    #[cfg(not(any(test, feature = "testing")))]
    let lacked = false;
    lacked
}

/// A walk of one version's JSON as beta.0 decodes it.
#[derive(Default)]
struct Walk {
    /// A variant or field it refuses: the version is not read.
    refused: bool,
    /// A key it ignores was taken out: the id decides.
    ignored: bool,
}

impl Walk {
    fn keep(&mut self, object: &mut Map<String, Value>, known: &[&str]) {
        let before = object.len();
        object.retain(|key, _| known.contains(&key.as_str()));
        self.ignored |= object.len() != before;
    }

    fn named(&mut self, value: Option<&Value>, known: &[&str]) {
        if let Some(value) = value.filter(|value| !value.is_null())
            && !value.as_str().is_some_and(|name| known.contains(&name))
        {
            self.refused = true;
        }
    }

    fn schema(&mut self, schema: &mut Value) {
        let Some(object) = schema.as_object_mut() else {
            self.refused = true;
            return;
        };
        self.refused |= object.keys().any(|key| key != "tables");
        let Some(tables) = object.get_mut("tables").and_then(Value::as_object_mut) else {
            self.refused = true;
            return;
        };
        for table in tables.values_mut() {
            let Some(table) = table.as_object_mut() else {
                self.refused = true;
                return;
            };
            self.keep(table, TABLE_KEYS);
            self.named(table.get("history"), HISTORY);
            if let Some(columns) = table.get_mut("columns") {
                self.columns(columns);
            }
        }
    }

    fn columns(&mut self, columns: &mut Value) {
        for column in columns.as_array_mut().into_iter().flatten() {
            let Some(column) = column.as_object_mut() else {
                self.refused = true;
                return;
            };
            self.keep(column, COLUMN_KEYS);
            self.named(column.get("merge_strategy"), MERGE_STRATEGIES);
            if let Some(ty) = column.get_mut("column_type") {
                self.column_type(ty);
            }
            if let Some(default) = column.get_mut("default") {
                self.value(default);
            }
        }
    }

    fn column_type(&mut self, ty: &mut Value) {
        let Some(object) = ty.as_object_mut() else {
            self.refused = true;
            return;
        };
        let name = object.get("type").and_then(Value::as_str).unwrap_or("");
        let Some((_, fields)) = COLUMN_TYPES
            .iter()
            .find(|(known, _)| *known == name && !lacks(known))
        else {
            self.refused = true;
            return;
        };
        self.refused |= object
            .keys()
            .any(|key| key != "type" && !fields.contains(&key.as_str()));
        // (`Json`'s `schema` is the app's own JSON, not Jazz's.)
        if let Some(element) = object.get_mut("element") {
            self.column_type(element);
        }
        if let Some(columns) = object.get_mut("columns") {
            self.columns(columns);
        }
        for case in object
            .get_mut("cases")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            if let Some(case) = case.as_object_mut() {
                self.keep(case, &["name", "fields"]);
                if let Some(fields) = case.get_mut("fields") {
                    self.columns(fields);
                }
            }
        }
    }

    fn value(&mut self, value: &mut Value) {
        let Some(object) = value.as_object_mut() else {
            return;
        };
        self.named(object.get("type"), VALUE_TYPES);
        self.keep(object, &["type", "value"]);
        let row = object.get("type").and_then(Value::as_str) == Some("Row");
        let array = object.get("type").and_then(Value::as_str) == Some("Array");
        let Some(mut content) = object.get_mut("value") else {
            return;
        };
        if row {
            if let Some(fields) = content.as_object_mut() {
                self.keep(fields, &["id", "values"]);
            }
            match content.get_mut("values") {
                Some(values) => content = values,
                None => return,
            }
        }
        if row || array {
            for item in content.as_array_mut().into_iter().flatten() {
                self.value(item);
            }
        }
    }
}

/// Whether beta.0 took the version whose structural JSON is `json` and
/// whose id is `id`, rather than skipping it.
fn reads_json(mut json: Value, id: crate::ids::SchemaVersionId) -> bool {
    let mut walk = Walk::default();
    walk.schema(&mut json);
    if walk.refused {
        return false;
    }
    if !walk.ignored {
        return true;
    }
    serde_json::from_value::<jazz_model::model::public_schema::Schema>(json)
        .ok()
        .and_then(|source| {
            jazz_model::model::public_schema_convert::convert_public_schema(&source).ok()
        })
        .is_some_and(|schema| schema.version_id() == id)
}

/// Whether beta.0 reads `schema` as a catalogue sends it (without
/// permissions). A column first named by a version it does not read may be
/// missing from the rows of a store with no record of what it stripped.
pub(crate) fn reads(schema: &JazzSchema) -> bool {
    serde_json::to_value(schema.without_permissions().public_schema())
        .is_ok_and(|json| reads_json(json, schema.version_id()))
}

#[cfg(test)]
mod tests {
    //! White-box: which versions an old store may have skipped cannot be
    //! seen through a public API until a type newer than beta.0 exists.

    use super::*;

    /// A version of one `notes` table with `column` beside its title.
    fn version(column: Value) -> (Value, crate::ids::SchemaVersionId) {
        let json = serde_json::json!({"tables": {"notes": {"columns": [
            {"name": "title", "column_type": {"type": "Text"}, "nullable": false},
            column,
        ]}}});
        let id = serde_json::from_value::<jazz_model::model::public_schema::Schema>(json.clone())
            .ok()
            .and_then(|source| {
                jazz_model::model::public_schema_convert::convert_public_schema(&source).ok()
            })
            .map_or(
                crate::ids::SchemaVersionId::from_bytes([0x77; 16]),
                |schema| schema.version_id(),
            );
        (json, id)
    }

    /// The list is beta.0's, in the order its decoder names the variants.
    #[test]
    fn the_frozen_list_is_beta0s() {
        let names: Vec<&str> = COLUMN_TYPES.iter().map(|(name, _)| *name).collect();
        assert_eq!(
            names.join(","),
            "Integer,BigInt,Boolean,Text,Enum,ScalarEnum,EnumPayload,Timestamp,Double,Uuid,\
             TransactionId,Bytea,Json,Array,Row"
        );
    }

    /// A type beta.0 lacks is not read, nested or not, nor a field a type
    /// refuses; what it has is read.
    #[test]
    fn an_unknown_variant_or_field_is_not_read() {
        let column =
            |ty: Value| serde_json::json!({"name": "c", "column_type": ty, "nullable": true});
        let (json, id) = version(column(serde_json::json!({"type": "Bytea"})));
        assert!(reads_json(json, id));
        for ty in [
            serde_json::json!({"type": "Hologram"}),
            serde_json::json!({"type": "Array", "element": {"type": "Hologram"}}),
            serde_json::json!({"type": "Bytea", "sides": 3}),
        ] {
            let (json, id) = version(column(ty.clone()));
            assert!(!reads_json(json, id), "{ty}");
        }
    }

    /// A key beta.0 ignores leaves a version readable only under the id it
    /// computes without that key.
    #[test]
    fn an_ignored_key_is_read_only_under_the_same_id() {
        let (json, id) = version(serde_json::json!({
            "name": "c", "column_type": {"type": "Text"}, "nullable": true, "maxBytes": 4
        }));
        assert!(reads_json(json.clone(), id));
        assert!(!reads_json(
            json,
            crate::ids::SchemaVersionId::from_bytes([0x77; 16])
        ));
    }
}
