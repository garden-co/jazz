//! `jazz.app.json` (SPEC §10.10): tables, columns, relations, history and
//! migrations in the readable form, to and from the engine's forms.

use std::collections::BTreeMap;

use base64::Engine as _;

use crate::tools::ObjectId;
use crate::tools::public_schema::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, EncryptedColumn, EncryptionEntry,
    EncryptionSettings, HistoryRetention, LegacyEnumCase, PlainType, RowDescriptor, Schema,
    SchemaHash, SpecialisedIndex, SpecialisedIndexKind, TableName, TablePolicies, TableSchema,
    TextField, Value, VectorAnn, VectorMetric,
};

use super::super::published::{PublishLensOp, PublishMigrationRequest, PublishTableLens};
use super::encryption::Entries;
use super::json::Json;
use super::system_tables::FragmentVersion;
use super::{
    Codegen, CodegenRelation, CodegenTable, ComputedField, FieldType, TransformDecl, TsOnlyColumn,
};

/// A refusal at a JSON path of the app file.
pub type Refusal = (String, String);

/// Why an `enum` given as an object of cases with fields is refused: Jazz
/// had such columns declared but no store could hold them, and they were
/// removed in 2.0.0-alpha.66.
const PAYLOAD_ENUM_REFUSAL: &str = "enum cases with fields are not supported; use a string enum plus a nullable column per field, or a json column (see https://github.com/garden-co/jazz/issues/5758)";

fn refuse(path: impl Into<String>, message: impl Into<String>) -> Refusal {
    (path.into(), message.into())
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// `jazz.app.json`, read.
#[derive(Debug, Clone)]
pub struct AppFile {
    pub current_fragment: FragmentVersion,
    pub history_fragments: Vec<FragmentVersion>,
    pub current: Schema,
    /// The current tables' `encryption` entries.
    pub current_encryption: Entries,
    /// Earlier versions by name, oldest first.
    pub history: Vec<(String, Schema)>,
    /// Each earlier version's `encryption` entries, in `history`'s order.
    pub history_encryption: Vec<Entries>,
    /// The top-level `encryption` settings.
    pub settings: Option<EncryptionSettings>,
    /// Migrations, with `from`/`to` still as version names (`None` = current).
    /// One from the current version leads to a later one the app went back
    /// from.
    pub migrations: Vec<(Option<String>, Option<String>, Vec<PublishTableLens>)>,
    pub codegen: Codegen,
    /// What loads but is ignored (a .63 file's `slices` and `tsOnly`).
    pub warnings: Vec<String>,
}

// The keys each object of the file takes (besides `$comment`), which the
// JSON Schema in docs/public/schemas/ must list too.
pub const TOP_KEYS: &[&str] = &[
    // Legacy (before alpha.66): `$schema` carries the version now.
    "format",
    "$schema",
    "$generated",
    "tables",
    "history",
    "systemTablesVersion",
    "migrations",
    "transforms",
    "slices",
    "encryption",
    "defaultMergeFn",
];
pub const TABLE_KEYS: &[&str] = &[
    "columns",
    "relations",
    "indexes",
    "branchBy",
    "sharding",
    "history",
    "computed",
    "tsOnly",
    "encryption",
];
pub const COLUMN_KEYS: &[&str] = &[
    "type",
    "enum",
    "json",
    "array",
    "vector",
    "optional",
    "default",
    "merge",
    "mergeFn",
    "references",
    "transform",
];
pub const MIGRATION_KEYS: &[&str] = &[
    "name",
    "from",
    "to",
    "createTables",
    "dropTables",
    "renameTables",
    "migrate",
];
pub const TRANSFORM_KEYS: &[&str] = &["stored", "view"];
pub const COMPUTED_KEYS: &[&str] = &["type", "from"];
/// A specialised index names its kind by key (SPEC 20.1): exactly one of
/// these, besides `name`.
pub const INDEX_KIND_KEYS: &[&str] = &["text", "vector", "geo"];
pub const TEXT_INDEX_KEYS: &[&str] = &["name", "text", "analyzer", "prefix", "serverOnly"];
pub const VECTOR_INDEX_KEYS: &[&str] = &["name", "vector", "metric", "ann", "serverOnly"];
/// A text index field's object form: `{ "weight": 4, "length": 256 }`.
pub const TEXT_FIELD_KEYS: &[&str] = &["weight", "length"];
pub const GEO_INDEX_KEYS: &[&str] = &["name", "geo", "serverOnly"];
pub const VERSION_KEYS: &[&str] = &["tables", "systemTablesVersion"];
pub const SETTINGS_KEYS: &[&str] = &["allowAccountReset", "mechanisms", "systemPolicies"];
pub const ENCRYPTION_KEYS: &[&str] = &["space", "scope", "columns", "equality"];
pub const ENCRYPTED_COLUMN_KEYS: &[&str] = &["type", "sealedType", "default"];

/// Keys of `object` that aren't `allowed` (nor `$comment`) are refused.
fn only_keys(object: &[(String, Json)], allowed: &[&str], path: &str) -> Result<(), Refusal> {
    for (key, value) in object {
        if key == "$comment" {
            if value.as_str().is_none() {
                return Err(refuse(format!("{path}.$comment"), "must be a string"));
            }
            continue;
        }
        if !allowed.contains(&key.as_str()) {
            return Err(refuse(
                path,
                format!(
                    "unknown key `{key}`{}; this object takes {}",
                    super::expr::did_you_mean(key, allowed.iter().copied()),
                    allowed
                        .iter()
                        .map(|k| format!("`{k}`"))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            ));
        }
    }
    Ok(())
}

fn object<'a>(value: &'a Json, path: &str) -> Result<&'a [(String, Json)], Refusal> {
    value
        .as_object()
        .ok_or_else(|| refuse(path, format!("must be an object, not {}", value.kind())))
}

fn string<'a>(value: &'a Json, path: &str) -> Result<&'a str, Refusal> {
    value
        .as_str()
        .ok_or_else(|| refuse(path, format!("must be a string, not {}", value.kind())))
}

fn names(value: &Json, path: &str) -> Result<Vec<String>, Refusal> {
    match value {
        Json::Array(items) => items
            .iter()
            .enumerate()
            .map(|(i, item)| string(item, &format!("{path}[{i}]")).map(str::to_string))
            .collect(),
        other => Err(refuse(
            path,
            format!("must be an array of names, not {}", other.kind()),
        )),
    }
}

/// Why an application table may not be named `name`, which starts with
/// [`crate::schema::SYSTEM_TABLE_PREFIX`]: Jazz defines its own system
/// tables with that prefix, and schema validation treats them differently.
pub(super) fn reserved_table_name(name: &str) -> String {
    format!(
        "`{name}`: table names starting with `{}` are reserved for Jazz's own end-to-end \
         encryption tables; give the table another name",
        crate::schema::SYSTEM_TABLE_PREFIX
    )
}

fn identifier(name: &str, path: &str) -> Result<(), Refusal> {
    let mut chars = name.chars();
    let valid = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(refuse(
            path,
            format!(
                "`{name}` is not a name: names are letters, digits and `_`, starting with a letter or `_`"
            ),
        ))
    }
}

fn read_fragment(version: &Json, prefix: &str) -> Result<FragmentVersion, Refusal> {
    let Some(value) = version.get("systemTablesVersion") else {
        return Ok(FragmentVersion::V1);
    };
    let path = format!("{prefix}systemTablesVersion");
    let Json::Number(number) = value else {
        return Err(refuse(path, "expected a positive integer"));
    };
    let number = number
        .parse::<usize>()
        .map_err(|_| refuse(&path, "expected a positive integer"))?;
    FragmentVersion::known(number).map_err(|e| refuse(path, e))
}

pub fn read(root: &Json) -> Result<AppFile, Refusal> {
    let top = object(root, "(top)")?;
    only_keys(top, TOP_KEYS, "(top)")?;
    let mut warnings = Vec::new();
    let tables_json = root
        .get("tables")
        .ok_or_else(|| refuse("(top)", "no `tables`"))?;
    let mut codegen = Codegen::default();
    let (mut current, current_encryption) =
        read_tables(tables_json, "tables", Some((&mut codegen, &mut warnings)))?;
    codegen.default_merge_fn = root
        .get("defaultMergeFn")
        .map(|value| read_default_merge_fn(value, "defaultMergeFn"))
        .transpose()?
        .flatten();
    let settings = root
        .get("encryption")
        .map(|value| read_settings(value, "encryption"))
        .transpose()?;
    refuse_current_enum_cases(&current)?;
    codegen.sharding = current
        .iter()
        .filter_map(|(name, table)| Some((name.as_str().to_owned(), table.sharding.clone()?)))
        .collect();
    if let Some(transforms) = root.get("transforms") {
        for (name, spec) in object(transforms, "transforms")? {
            let path = format!("transforms.{name}");
            identifier(name, &path)?;
            let fields = object(spec, &path)?;
            only_keys(fields, TRANSFORM_KEYS, &path)?;
            let side = |key: &str| -> Result<ColumnType, Refusal> {
                let value = spec.get(key).ok_or_else(|| {
                    refuse(
                        &path,
                        format!(
                            "a transform needs `{key}`, e.g. {{ \"stored\": \"timestamp\", \"view\": \"string\" }}"
                        ),
                    )
                })?;
                let sub = format!("{path}.{key}");
                let column = read_column(key, value, &sub)?;
                if column.nullable {
                    return Err(refuse(
                        sub,
                        "a transform's types carry no `?`: the column it is named on says whether it is optional",
                    ));
                }
                plain_type(&column, value, &sub)?;
                Ok(column.column_type)
            };
            let decl = TransformDecl {
                stored: side("stored")?,
                view: side("view")?,
            };
            codegen.transforms.insert(name.clone(), decl);
        }
    }

    let mut history_fragments = Vec::new();
    let mut history = Vec::new();
    let mut history_encryption = Vec::new();
    if let Some(versions) = root.get("history") {
        for (name, version) in object(versions, "history")? {
            let path = format!("history.{name}");
            // JavaScript moves integer keys below 2^32 - 1 first in every
            // object, so a tool round-tripping the file would reorder such
            // versions. (A 12-hex short hash never is one: twelve digits
            // are either at least 10^11 or start with a zero.)
            if is_array_index(name) {
                return Err(refuse(
                    &path,
                    format!(
                        "`{name}` can't name a version: JavaScript reorders integer keys, so \
                         `history`'s order wouldn't survive a JS tool; use e.g. `v{name}`"
                    ),
                ));
            }
            let fields = object(version, &path)?;
            only_keys(fields, VERSION_KEYS, &path)?;
            let tables = version
                .get("tables")
                .ok_or_else(|| refuse(&path, "no `tables`"))?;
            let (schema, entries) = read_tables(tables, &format!("{path}.tables"), None)?;
            history_fragments.push(read_fragment(version, &format!("{path}."))?);
            history.push((name.clone(), schema));
            history_encryption.push(entries);
        }
    }

    let mut migrations = Vec::new();
    if let Some(list) = root.get("migrations") {
        let Json::Array(items) = list else {
            return Err(refuse("migrations", "must be an array"));
        };
        for (index, item) in items.iter().enumerate() {
            let path = format!("migrations[{index}]");
            migrations.push(read_migration(item, &path, &history, &current)?);
        }
    }

    let into_current: Vec<&PublishTableLens> = migrations
        .iter()
        .filter(|(_, to, _)| to.is_none())
        .flat_map(|(_, _, lenses)| lenses)
        .collect();
    pin_introduced_text_columns(
        &mut current,
        history.iter().map(|(_, schema)| schema),
        &into_current,
        codegen.default_merge_fn,
    );

    if root.get("slices").is_some() {
        warnings.push(
            "slices: schema slicing is gone in alpha.66, so `slices` is ignored; \
             remove it"
                .to_string(),
        );
    }
    Ok(AppFile {
        current_fragment: read_fragment(root, "")?,
        history_fragments,
        current,
        current_encryption,
        history,
        history_encryption,
        settings,
        migrations,
        codegen,
        warnings,
    })
}

/// The file's `defaultMergeFn`: a merge-function version this build
/// implements. 1 is the default already, so it reads as `None`.
fn read_default_merge_fn(value: &Json, path: &str) -> Result<Option<u32>, Refusal> {
    let version = match value {
        Json::Number(number) => number.parse::<u32>().ok(),
        _ => None,
    }
    .filter(|version| *version >= 1)
    .ok_or_else(|| refuse(path, "must be a merge-function version: an integer from 1"))?;
    if !jazz_text::supports_merge_fn(version) {
        return Err(refuse(
            path,
            format!(
                "text merge function version {version} is not implemented by this build \
                 (it implements {:?})",
                jazz_text::SUPPORTED_MERGE_FNS
            ),
        ));
    }
    Ok((version != 1).then_some(version))
}

/// Pin the text columns `current` introduces to the app's default
/// merge-function version (SPEC 4 §4.3: a column's `MERGE_FN` is "set from
/// the app's default when the deploy introduces the column").
///
/// A column is not introduced when any earlier version in `history` has it
/// as a text column, under its name or, through a migration into `current`
/// (`into_current`), under the table and column names it was renamed from:
/// it keeps the newest such version's pin (none: version 1), so raising the
/// default never re-pins it, and a rename never changes its version (which
/// on an encrypted column would change its sealed type). A rename's source
/// wins over an older column that had the new name. "Newest" is `history`'s
/// order, oldest first. A column re-added after a version that dropped it
/// counts as existing too, and keeps its old pin; one that gains a text
/// strategy only now is introduced. A column naming its own version keeps
/// it. With the default at 1 nothing changes: 1 is
/// never stored, so schemas and hashes stay as before.
///
/// TODO(MERGE_FN 2): with no `history` (an app whose first version was
/// deployed without `migrations create` recording it), every column reads
/// as introduced. Before a version other than 1 is accepted, judge
/// "introduced" against the deployed catalogue too.
pub(crate) fn pin_introduced_text_columns<'a>(
    current: &mut Schema,
    history: impl IntoIterator<Item = &'a Schema>,
    into_current: &[&PublishTableLens],
    default: Option<u32>,
) {
    let Some(default) = default.filter(|version| *version != 1) else {
        return;
    };
    let text = |column: &ColumnDescriptor| {
        column
            .merge_strategy
            .is_some_and(ColumnMergeStrategy::is_text)
    };
    // (table, column) → the newest earlier version's pin of that text column.
    let mut earlier: BTreeMap<(String, String), Option<u32>> = BTreeMap::new();
    for schema in history {
        for (table, definition) in schema.iter() {
            for column in definition.columns.columns.iter().filter(|c| text(c)) {
                earlier.insert(
                    (table.as_str().to_owned(), column.name_str().to_owned()),
                    column.merge_fn,
                );
            }
        }
    }
    // The (table, column) a current column was renamed from.
    let renamed_from = |table: &str, column: &str| -> Option<(String, String)> {
        into_current
            .iter()
            .filter(|lens| lens.table == table)
            .find_map(|lens| {
                let old_table = lens
                    .renamed_from
                    .clone()
                    .unwrap_or_else(|| table.to_owned());
                let old_column = lens.operations.iter().find_map(|op| match op {
                    PublishLensOp::Rename { column: was, value } if value == column => {
                        Some(was.clone())
                    }
                    _ => None,
                });
                match (old_column, lens.renamed_from.is_some()) {
                    (Some(old_column), _) => Some((old_table, old_column)),
                    (None, true) => Some((old_table, column.to_owned())),
                    (None, false) => None,
                }
            })
    };
    for (table, definition) in current.iter_mut() {
        for column in definition.columns.columns.iter_mut() {
            if column.merge_fn.is_some() || !text(column) {
                continue;
            }
            let key = (table.as_str().to_owned(), column.name_str().to_owned());
            // A rename's source first: the column holds its data, even when
            // an older version had another column of the new name.
            let existing = renamed_from(&key.0, &key.1)
                .and_then(|old| earlier.get(&old).copied())
                .or_else(|| earlier.get(&key).copied());
            column.merge_fn = match existing {
                Some(pin) => pin,
                None => Some(default),
            };
        }
    }
}

/// Whether JavaScript treats `key` as an array index (a canonical integer
/// below 2^32 - 1), which objects order before every other key.
fn is_array_index(key: &str) -> bool {
    key.parse::<u32>()
        .is_ok_and(|n| n < u32::MAX && n.to_string() == key)
}

/// The current tables may not declare an enum whose cases carry fields;
/// an earlier version in `history`, and a migration from it, may (Jazz
/// read them before 2.0.0-alpha.66), so such an app can migrate away.
fn refuse_current_enum_cases(current: &Schema) -> Result<(), Refusal> {
    fn declares(ty: &ColumnType) -> bool {
        match ty {
            ColumnType::LegacyEnumPayload { .. } => true,
            ColumnType::Array { element } => declares(element),
            _ => false,
        }
    }
    for (table, schema) in current.iter() {
        for column in &schema.columns.columns {
            if declares(&column.column_type) {
                return Err(refuse(
                    format!("tables.{}.columns.{}", table.as_str(), column.name_str()),
                    PAYLOAD_ENUM_REFUSAL,
                ));
            }
        }
    }
    Ok(())
}

fn read_tables(
    value: &Json,
    path: &str,
    mut codegen: Option<(&mut Codegen, &mut Vec<String>)>,
) -> Result<(Schema, Entries), Refusal> {
    let mut schema = Schema::new();
    let mut entries = Entries::new();
    let mut forwards: Vec<(String, String, String)> = Vec::new();
    for (name, table) in object(value, path)? {
        let path = format!("{path}.{name}");
        identifier(name, &path)?;
        let current = codegen.is_some();
        // Every version: no app was deployed with such a table.
        if crate::schema::is_system_table(name) {
            return Err(refuse(&path, reserved_table_name(name)));
        }
        if let Some(entry) = table.get("encryption") {
            entries.insert(
                name.clone(),
                read_entry(entry, &format!("{path}.encryption"))?,
            );
        }
        let fields = object(table, &path)?;
        only_keys(fields, TABLE_KEYS, &path)?;
        for key in ["computed", "tsOnly"] {
            if !current && table.get(key).is_some() {
                return Err(refuse(
                    format!("{path}.{key}"),
                    "only the current `tables` declare computed fields and transforms",
                ));
            }
        }
        let columns_json = table
            .get("columns")
            .ok_or_else(|| refuse(&path, "no `columns`"))?;
        let mut columns = Vec::new();
        let mut transforms = BTreeMap::new();
        for (column, spec) in object(columns_json, &format!("{path}.columns"))? {
            let column_path = format!("{path}.columns.{column}");
            identifier(column, &column_path)?;
            if let Some(transform) = spec.get("transform") {
                let transform_path = format!("{column_path}.transform");
                if !current {
                    return Err(refuse(
                        transform_path,
                        "only the current `tables` declare computed fields and transforms",
                    ));
                }
                let name = string(transform, &transform_path)?;
                transforms.insert(column.clone(), name.to_string());
            }
            let descriptor = read_column(column, spec, &column_path)?;
            if let Some(target) = &descriptor.references {
                refuse_system_target(target.as_str(), &format!("{column_path}.references"))?;
            }
            columns.push(descriptor);
        }
        let mut computed = Vec::new();
        if let Some(fields) = table.get("computed") {
            for (field, spec) in object(fields, &format!("{path}.computed"))? {
                let field_path = format!("{path}.computed.{field}");
                identifier(field, &field_path)?;
                let entries = object(spec, &field_path)?;
                only_keys(entries, COMPUTED_KEYS, &field_path)?;
                let example = "e.g. { \"type\": \"int\", \"from\": [\"score\"] }";
                let ty = spec.get("type").ok_or_else(|| {
                    refuse(
                        &field_path,
                        format!("a computed field needs `type`, {example}"),
                    )
                })?;
                let type_path = format!("{field_path}.type");
                let column = read_column(field, ty, &type_path)?;
                plain_type(&column, ty, &type_path)?;
                let from = names(
                    spec.get("from").ok_or_else(|| {
                        refuse(
                            &field_path,
                            format!("a computed field needs `from`, {example}"),
                        )
                    })?,
                    &format!("{field_path}.from"),
                )?;
                computed.push(ComputedField {
                    name: field.clone(),
                    field_type: FieldType {
                        column_type: column.column_type,
                        nullable: column.nullable,
                    },
                    from,
                });
            }
        }
        let mut relations = BTreeMap::new();
        if let Some(rels) = table.get("relations") {
            for (relation, spec) in object(rels, &format!("{path}.relations"))? {
                let rel_path = format!("{path}.relations.{relation}");
                identifier(relation, &rel_path)?;
                let fields = object(spec, &rel_path)?;
                let rel = if let Some(target) = spec.get("rel") {
                    only_keys(fields, &["rel", "column"], &rel_path)?;
                    let column = string(
                        spec.get("column").ok_or_else(|| refuse(&rel_path, "a forward relation needs `column`, e.g. { \"rel\": \"chats\", \"column\": \"chatId\" }"))?,
                        &format!("{rel_path}.column"),
                    )?;
                    let target = string(target, &format!("{rel_path}.rel"))?;
                    refuse_system_target(target, &format!("{rel_path}.rel"))?;
                    forwards.push((name.clone(), column.to_string(), target.to_string()));
                    CodegenRelation::Forward {
                        table: target.to_string(),
                        column: column.to_string(),
                    }
                } else if let Some(source) = spec.get("reverse") {
                    only_keys(fields, &["reverse", "relation"], &rel_path)?;
                    let forward = string(
                        spec.get("relation").ok_or_else(|| refuse(&rel_path, "a reverse relation needs `relation`, e.g. { \"reverse\": \"messages\", \"relation\": \"chat\" }"))?,
                        &format!("{rel_path}.relation"),
                    )?;
                    let source = string(source, &format!("{rel_path}.reverse"))?;
                    refuse_system_target(source, &format!("{rel_path}.reverse"))?;
                    CodegenRelation::Reverse {
                        table: source.to_string(),
                        relation: forward.to_string(),
                    }
                } else {
                    return Err(refuse(
                        &rel_path,
                        "a relation is { \"rel\": <table>, \"column\": <column> } or { \"reverse\": <table>, \"relation\": <relation> }",
                    ));
                };
                relations.insert(relation.clone(), rel);
            }
        }
        let mut indexed_columns: Option<Vec<String>> = None;
        let mut composite_indexes = Vec::new();
        let mut specialised_indexes = Vec::new();
        if let Some(indexes) = table.get("indexes") {
            let Json::Array(items) = indexes else {
                return Err(refuse(format!("{path}.indexes"), "must be an array"));
            };
            for (i, item) in items.iter().enumerate() {
                let item_path = format!("{path}.indexes[{i}]");
                match item {
                    Json::String(column) => indexed_columns
                        .get_or_insert_with(Vec::new)
                        .push(column.clone()),
                    Json::Array(_) => composite_indexes.push(names(item, &item_path)?),
                    Json::Object(_) => specialised_indexes
                        .push((item_path.clone(), read_specialised_index(item, &item_path)?)),
                    other => {
                        return Err(refuse(
                            item_path,
                            format!(
                                "an index is a column name, an array of names or a text, vector \
                                 or geo index object, not {}",
                                other.kind()
                            ),
                        ));
                    }
                }
            }
        }
        // An index names stored columns (a composite one also `$createdAt`
        // or `$updatedAt`).
        let column_names: Vec<&str> = columns.iter().map(|c| c.name_str()).collect();
        let check_index =
            |column: &str, item_path: String, composite: bool| -> Result<(), Refusal> {
                if column_names.contains(&column)
                    || (composite && matches!(column, "$createdAt" | "$updatedAt"))
                {
                    return Ok(());
                }
                if computed.iter().any(|f| f.name == column) {
                    return Err(refuse(
                        item_path,
                        format!(
                            "`{column}` is a computed field, which isn't stored, so it can't be \
                         indexed; index the columns it's computed from"
                        ),
                    ));
                }
                Err(refuse(
                    item_path,
                    format!(
                        "table {name} has no column `{column}`{}",
                        super::expr::did_you_mean(column, column_names.iter().copied())
                    ),
                ))
            };
        for (i, column) in indexed_columns.iter().flatten().enumerate() {
            check_index(column, format!("{path}.indexes[{i}]"), false)?;
        }
        for (i, index) in composite_indexes.iter().enumerate() {
            for column in index {
                check_index(column, format!("{path}.indexes"), true)
                    .map_err(|(p, m)| (format!("{p}.composite[{i}]"), m))?;
            }
        }
        let mut seen_index_names = std::collections::BTreeSet::new();
        for (item_path, index) in &specialised_indexes {
            if !seen_index_names.insert(index.name.as_str()) {
                return Err(refuse(
                    format!("{item_path}.name"),
                    format!("two specialised indexes are named `{}`", index.name),
                ));
            }
            for column in index.kind.columns() {
                let option = match &index.kind {
                    SpecialisedIndexKind::Text { .. } => format!("text.{column}"),
                    SpecialisedIndexKind::Vector { .. } => "vector".to_string(),
                    SpecialisedIndexKind::Geo { .. } => "geo".to_string(),
                };
                check_index(column, format!("{item_path}.{option}"), false)?;
            }
        }
        let branch_by = match table.get("branchBy") {
            Some(value) => names(value, &format!("{path}.branchBy"))?,
            None => Vec::new(),
        };
        let history = match table.get("history") {
            None => HistoryRetention::Full,
            Some(Json::String(h)) if h == "latest" => HistoryRetention::Latest,
            Some(_) => {
                return Err(refuse(
                    format!("{path}.history"),
                    "the only history option is \"latest\"",
                ));
            }
        };
        let mut ts_only = Vec::new();
        if let Some(fields) = table.get("tsOnly") {
            if let Some((_, warnings)) = codegen.as_mut() {
                warnings.push(format!(
                    "{path}.tsOnly: `tsOnly` (written before alpha.66) is ignored; \
                     declare those fields in schema.ts with `s.computed(…)` or `.transform(…)`"
                ));
            }
            for (field, kind) in object(fields, &format!("{path}.tsOnly"))? {
                ts_only.push(match kind.as_str() {
                    Some("computed") => TsOnlyColumn::Computed {
                        column: field.clone(),
                    },
                    Some("transform") => TsOnlyColumn::Transform {
                        column: field.clone(),
                    },
                    _ => {
                        return Err(refuse(
                            format!("{path}.tsOnly.{field}"),
                            "must be \"computed\" or \"transform\"",
                        ));
                    }
                });
            }
        }
        if let Some((codegen, _)) = codegen.as_mut()
            && (!relations.is_empty()
                || !ts_only.is_empty()
                || !computed.is_empty()
                || !transforms.is_empty())
        {
            codegen.tables.insert(
                name.clone(),
                CodegenTable {
                    relations,
                    computed,
                    transforms,
                    ts_only,
                },
            );
        }
        schema.insert(
            TableName::from(name.as_str()),
            TableSchema {
                columns: RowDescriptor { columns },
                indexed_columns: indexed_columns
                    .map(|c| c.iter().map(|c| c.as_str().into()).collect()),
                composite_indexes: composite_indexes
                    .iter()
                    .map(|index| index.iter().map(|c| c.as_str().into()).collect())
                    .collect(),
                policies: TablePolicies::default(),
                sharding: table
                    .get("sharding")
                    .map(|value| {
                        serde_json::from_str(&super::json::print(value))
                            .map_err(|error| refuse(format!("{path}.sharding"), error.to_string()))
                    })
                    .transpose()?,
                branch_by: branch_by.iter().map(|c| c.as_str().into()).collect(),
                history,
                specialised_indexes: specialised_indexes
                    .into_iter()
                    .map(|(_, index)| index)
                    .collect(),
            },
        );
    }
    // A forward relation's column references the related table, as `s.rel`
    // makes it.
    for (table, column, target) in forwards {
        let path = format!("{path}.{table}.relations");
        let schema_table = schema
            .get_mut(&TableName::from(table.as_str()))
            .expect("read above");
        let Some(descriptor) = schema_table
            .columns
            .columns
            .iter_mut()
            .find(|c| c.name_str() == column)
        else {
            return Err(refuse(
                path,
                format!("a relation names column `{column}`, which {table} doesn't have"),
            ));
        };
        if descriptor.references.is_none() {
            descriptor.references = Some(TableName::from(target.as_str()));
        }
    }
    crate::tools::public_schema_convert::validate_sharding(&schema, path)
        .map_err(|error| refuse(path, error.to_string()))?;
    super::encryption::copy_text_merges(&schema, &mut entries);
    for (table, entry) in &entries {
        super::encryption::check_version_entry(table, entry, &schema, codegen.is_some())
            .map_err(|(at, message)| refuse(format!("{path}.{table}.encryption{at}"), message))?;
    }
    super::encryption::check_sealed_text_columns(&schema, Some(&entries))
        .map_err(|(table, (at, message))| refuse(format!("{path}.{table}{at}"), message))?;
    Ok((schema, entries))
}

/// An app relation or reference may not lead to a system table.
fn refuse_system_target(table: &str, path: &str) -> Result<(), Refusal> {
    if super::system_tables::is_system_table(table) {
        return Err(refuse(
            path,
            format!(
                "`{table}` is one of Jazz's system tables; an app table may not reference one \
                 (test the members table in a policy with `exists` instead)"
            ),
        ));
    }
    Ok(())
}

/// The top-level `encryption` settings (protocol §1.5).
fn read_settings(value: &Json, path: &str) -> Result<EncryptionSettings, Refusal> {
    let fields = object(value, path)?;
    only_keys(fields, SETTINGS_KEYS, path)?;
    let allow_account_reset = match value.get("allowAccountReset") {
        None => false,
        Some(Json::Bool(b)) => *b,
        Some(_) => {
            return Err(refuse(
                format!("{path}.allowAccountReset"),
                "must be true or false",
            ));
        }
    };
    let system_policies = match value.get("systemPolicies") {
        None => EncryptionSettings::default().system_policies,
        Some(value) => {
            let path = format!("{path}.systemPolicies");
            let version = match value {
                Json::Number(number) => number.parse::<u32>().ok().filter(|n| *n > 0),
                _ => None,
            }
            .ok_or_else(|| refuse(&path, "expected a positive integer"))?;
            // A version newer than this loader's is refused as unsupported
            // once the file is read (`read_app`), not as a malformed file.
            version
        }
    };
    Ok(EncryptionSettings {
        allow_account_reset,
        mechanisms: value
            .get("mechanisms")
            .map(|value| to_serde(value, &format!("{path}.mechanisms")))
            .transpose()?,
        system_policies,
    })
}

/// A table's `encryption` entry (protocol §1.5, E2EE_SCHEMA_CHANGES.md §3.1), read
/// for its form only; [`super::encryption::check_version_entry`] checks it against
/// its schema version.
fn read_entry(value: &Json, path: &str) -> Result<EncryptionEntry, Refusal> {
    const EXAMPLE: &str = "e.g. { \"space\": \"projectId\", \"scope\": \"projects\", \"columns\": { \"title\": \"string\" } }";
    let fields = object(value, path)?;
    only_keys(fields, ENCRYPTION_KEYS, path)?;
    let required = |key: &str| -> Result<&str, Refusal> {
        let value = value.get(key).ok_or_else(|| {
            refuse(
                path,
                format!("an encryption entry needs `{key}`, {EXAMPLE}"),
            )
        })?;
        string(value, &format!("{path}.{key}"))
    };
    let space = required("space")?.to_string();
    let scope = required("scope")?.to_string();
    let columns_json = value.get("columns").ok_or_else(|| {
        refuse(
            path,
            format!("an encryption entry needs `columns`, {EXAMPLE}"),
        )
    })?;
    let mut columns = BTreeMap::new();
    for (column, spec) in object(columns_json, &format!("{path}.columns"))? {
        let column_path = format!("{path}.columns.{column}");
        identifier(column, &column_path)?;
        columns.insert(column.clone(), read_encrypted_column(spec, &column_path)?);
    }
    let list = |key: &str| -> Result<Vec<String>, Refusal> {
        value
            .get(key)
            .map(|v| names(v, &format!("{path}.{key}")))
            .transpose()
            .map(Option::unwrap_or_default)
    };
    Ok(EncryptionEntry {
        space,
        scope,
        columns,
        equality: list("equality")?,
    })
}

/// Check only type objects. A JSON schema inside a type is application data.
fn encrypted_type_keys(spec: &Json, path: &str, allowed: &[&str]) -> Result<(), Refusal> {
    let Some(fields) = spec.as_object() else {
        return Ok(());
    };
    only_keys(fields, allowed, path)?;
    for (key, value) in fields {
        match key.as_str() {
            "type" | "array" => encrypted_type_keys(
                value,
                &format!("{path}.{key}"),
                &["type", "enum", "json", "array"],
            )?,
            "enum" => {
                if let Some(cases) = value.as_object() {
                    for (case, fields) in cases {
                        if let Some(fields) = fields.as_object() {
                            for (name, field) in fields {
                                encrypted_type_keys(
                                    field,
                                    &format!("{path}.enum.{case}.{name}"),
                                    COLUMN_KEYS,
                                )?;
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// A plaintext type: a type string (`"string?"`) or type object, without
/// the options only a stored column has, and, where `with_default`, its
/// declared default (protocol §4.1): a sealed type takes none.
fn read_plain(spec: &Json, path: &str, with_default: bool) -> Result<PlainType, Refusal> {
    encrypted_type_keys(
        spec,
        path,
        &["type", "enum", "json", "array", "optional", "default"],
    )?;
    let mut column = read_column("", spec, path)?;
    let default = if with_default {
        column.default.take()
    } else {
        None
    };
    plain_type(&column, spec, path)?;
    Ok(PlainType {
        column_type: column.column_type,
        nullable: column.nullable,
        default,
    })
}

/// One `columns` value of an encryption entry: a plaintext type, or a
/// declaration with a default or the type that its cells were first sealed under.
fn read_encrypted_column(spec: &Json, path: &str) -> Result<EncryptedColumn, Refusal> {
    let sealed = spec.get("sealedType");
    if sealed.is_none() && spec.get("type").and_then(Json::as_object).is_none() {
        return Ok(EncryptedColumn {
            plain: read_plain(spec, path, true)?,
            sealed_type: None,
            merge: None,
        });
    }
    only_keys(object(spec, path)?, ENCRYPTED_COLUMN_KEYS, path)?;
    let ty = spec
        .get("type")
        .ok_or_else(|| refuse(path, "a column with sealedType needs its declared type"))?;
    let mut plain = read_plain(ty, &format!("{path}.type"), false)?;
    if let Some(default) = spec.get("default") {
        let at = format!("{path}.default");
        plain.default = Some(read_value(default, &plain.column_type, &at)?);
    }
    Ok(EncryptedColumn {
        plain,
        sealed_type: sealed
            .map(|ty| read_plain(ty, &format!("{path}.sealedType"), false))
            .transpose()?,
        merge: None,
    })
}

/// A specialised index object of a table's `indexes` (SPEC 20.1): `name`
/// and exactly one kind key, with that kind's options.
fn read_specialised_index(item: &Json, path: &str) -> Result<SpecialisedIndex, Refusal> {
    let fields = object(item, path)?;
    let kinds: Vec<&str> = INDEX_KIND_KEYS
        .iter()
        .copied()
        .filter(|kind| item.get(kind).is_some())
        .collect();
    let kind = match kinds.as_slice() {
        [kind] => *kind,
        [] => {
            return Err(refuse(
                path,
                "an index object names its kind by key: exactly one of `text`, `vector` or \
                 `geo`, e.g. { \"name\": \"search\", \"text\": { \"title\": 1 }, \
                 \"analyzer\": \"jazz-text/1:en\" }",
            ));
        }
        _ => {
            return Err(refuse(
                path,
                format!(
                    "an index object has exactly one kind key, not {}",
                    kinds
                        .iter()
                        .map(|k| format!("`{k}`"))
                        .collect::<Vec<_>>()
                        .join(" and ")
                ),
            ));
        }
    };
    only_keys(
        fields,
        match kind {
            "text" => TEXT_INDEX_KEYS,
            "vector" => VECTOR_INDEX_KEYS,
            _ => GEO_INDEX_KEYS,
        },
        path,
    )?;
    let name = string(
        item.get("name")
            .ok_or_else(|| refuse(path, "an index object needs `name`"))?,
        &format!("{path}.name"),
    )?;
    if !crate::tools::public_schema::is_specialised_index_name(name) {
        return Err(refuse(
            format!("{path}.name"),
            format!(
                "`{name}` is not an index name: [a-z][a-z0-9_]*, at most {} bytes",
                crate::tools::public_schema::SPECIALISED_INDEX_NAME_MAX
            ),
        ));
    }
    let flag = |key: &str| -> Result<bool, Refusal> {
        match item.get(key) {
            None => Ok(false),
            Some(Json::Bool(value)) => Ok(*value),
            Some(other) => Err(refuse(
                format!("{path}.{key}"),
                format!("must be true or false, not {}", other.kind()),
            )),
        }
    };
    let server_only = flag("serverOnly")?;
    let value = item.get(kind).expect("kind key present");
    let kind_path = format!("{path}.{kind}");
    let kind = match kind {
        "text" => {
            let mut fields = BTreeMap::new();
            for (column, field) in object(value, &kind_path)? {
                let field_path = format!("{kind_path}.{column}");
                let max = crate::tools::public_schema::TEXT_WEIGHT_MAX;
                let max_length = crate::tools::public_schema::TEXT_FIELD_LENGTH_MAX;
                let weight_of = |value: &Json, path: &str| {
                    match value {
                        Json::Number(n) => n.parse::<u8>().ok().filter(|w| (1..=max).contains(w)),
                        _ => None,
                    }
                    .ok_or_else(|| {
                        refuse(
                            path,
                            format!("a field weight is an integer from 1 to {max}"),
                        )
                    })
                };
                let length_error = || {
                    refuse(
                        format!("{field_path}.length"),
                        format!("a field's reference length is an integer from 1 to {max_length}"),
                    )
                };
                let declared = match field {
                    Json::Object(entries) => {
                        only_keys(entries, TEXT_FIELD_KEYS, &field_path)?;
                        let weight = weight_of(
                            field.get("weight").ok_or_else(|| {
                                refuse(
                                    &field_path,
                                    "a field object needs `weight`, e.g. { \"weight\": 4, \"length\": 256 }",
                                )
                            })?,
                            &format!("{field_path}.weight"),
                        )?;
                        let length = match field.get("length") {
                            None => crate::tools::public_schema::TEXT_FIELD_LENGTH_DEFAULT,
                            Some(Json::Number(n)) => n
                                .parse::<u16>()
                                .ok()
                                .filter(|l| (1..=max_length).contains(l))
                                .ok_or_else(length_error)?,
                            Some(_) => return Err(length_error()),
                        };
                        TextField { weight, length }
                    }
                    other => TextField::weight(weight_of(other, &field_path)?),
                };
                fields.insert(column.clone(), declared);
            }
            if fields.is_empty() {
                return Err(refuse(
                    kind_path,
                    "a text index needs at least one field, e.g. { \"title\": 4, \"body\": 1 }",
                ));
            }
            let analyzer_path = format!("{path}.analyzer");
            let analyzer = string(
                item.get("analyzer").ok_or_else(|| {
                    refuse(
                        path,
                        format!("a text index needs `analyzer`, one of {}", analyzers_list()),
                    )
                })?,
                &analyzer_path,
            )?;
            if !crate::tools::public_schema::TEXT_ANALYZERS.contains(&analyzer) {
                return Err(refuse(
                    analyzer_path,
                    format!(
                        "unknown analyzer `{analyzer}`{}; analyzers are {}",
                        super::expr::did_you_mean(
                            analyzer,
                            crate::tools::public_schema::TEXT_ANALYZERS.iter().copied()
                        ),
                        analyzers_list()
                    ),
                ));
            }
            SpecialisedIndexKind::Text {
                fields,
                analyzer: analyzer.to_string(),
                prefix: flag("prefix")?,
            }
        }
        "vector" => {
            let column = string(value, &kind_path)?;
            let metric_path = format!("{path}.metric");
            let metric = string(
                item.get("metric").ok_or_else(|| {
                    refuse(
                        path,
                        "a vector index needs `metric`: \"cosine\", \"l2\" or \"dot\"",
                    )
                })?,
                &metric_path,
            )?;
            let metric = VectorMetric::parse(metric).ok_or_else(|| {
                refuse(
                    &metric_path,
                    format!("unknown metric `{metric}`; metrics are cosine, l2 and dot"),
                )
            })?;
            let ann = match item.get("ann") {
                None => VectorAnn::Exact,
                Some(Json::String(ann)) if ann == "exact" => VectorAnn::Exact,
                Some(Json::String(ann)) if ann == "ivf" => {
                    return Err(refuse(
                        format!("{path}.ann"),
                        "`ann: \"ivf\"` is not supported yet; the only value is \"exact\"",
                    ));
                }
                Some(_) => {
                    return Err(refuse(
                        format!("{path}.ann"),
                        "the only `ann` value is \"exact\"",
                    ));
                }
            };
            SpecialisedIndexKind::Vector {
                column: column.to_string(),
                metric,
                ann,
            }
        }
        _ => SpecialisedIndexKind::Geo {
            column: string(value, &kind_path)
                .map_err(|(path, message)| {
                    (
                        path,
                        format!("{message}; a geo index names a point column, e.g. \"geo\": \"location\""),
                    )
                })?
                .to_string(),
        },
    };
    Ok(SpecialisedIndex {
        name: name.to_string(),
        kind,
        server_only,
    })
}

fn analyzers_list() -> String {
    crate::tools::public_schema::TEXT_ANALYZERS
        .iter()
        .map(|a| format!("\"{a}\""))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A specialised index as `jazz.app.json` writes it: `name`, the kind key,
/// then its options; defaults are omitted.
fn write_specialised_index(index: &SpecialisedIndex) -> Json {
    let mut fields = vec![("name", Json::string(&index.name))];
    match &index.kind {
        SpecialisedIndexKind::Text {
            fields: columns,
            analyzer,
            prefix,
        } => {
            fields.push((
                "text",
                Json::Object(
                    columns
                        .iter()
                        .map(|(column, field)| {
                            // A field at the default length is written as its
                            // bare weight.
                            let value = if field.length
                                == crate::tools::public_schema::TEXT_FIELD_LENGTH_DEFAULT
                            {
                                Json::Number(field.weight.to_string())
                            } else {
                                Json::object(vec![
                                    ("weight", Json::Number(field.weight.to_string())),
                                    ("length", Json::Number(field.length.to_string())),
                                ])
                            };
                            (column.clone(), value)
                        })
                        .collect(),
                ),
            ));
            fields.push(("analyzer", Json::string(analyzer)));
            if *prefix {
                fields.push(("prefix", Json::Bool(true)));
            }
        }
        SpecialisedIndexKind::Vector {
            column,
            metric,
            ann,
        } => {
            fields.push(("vector", Json::string(column)));
            fields.push(("metric", Json::string(metric.as_str())));
            match ann {
                VectorAnn::Exact => {}
            }
        }
        SpecialisedIndexKind::Geo { column } => {
            fields.push(("geo", Json::string(column)));
        }
    }
    if index.server_only {
        fields.push(("serverOnly", Json::Bool(true)));
    }
    Json::object(fields)
}

/// A computed field's or transform's type: a type and `?`, without the
/// options only a stored column has.
fn plain_type(column: &ColumnDescriptor, spec: &Json, path: &str) -> Result<(), Refusal> {
    let option = if spec.get("transform").is_some() {
        Some("transform")
    } else if column.default.is_some() {
        Some("default")
    } else if column.merge_strategy.is_some() {
        Some("merge")
    } else if column.merge_fn.is_some() {
        Some("mergeFn")
    } else if column.references.is_some() {
        Some("references")
    } else {
        None
    };
    match option {
        Some(option) => Err(refuse(
            format!("{path}.{option}"),
            format!("`{option}` is for stored columns; this is a type only"),
        )),
        None => Ok(()),
    }
}

fn scalar(name: &str) -> Option<ColumnType> {
    Some(match name {
        "string" => ColumnType::Text,
        "int" => ColumnType::Integer,
        "bigint" => ColumnType::BigInt,
        "float" => ColumnType::Double,
        "boolean" => ColumnType::Boolean,
        "timestamp" => ColumnType::Timestamp,
        "uuid" => ColumnType::Uuid,
        "bytes" => ColumnType::Bytea,
        "point" => ColumnType::Point,
        _ => return None,
    })
}

const SCALARS: &[&str] = &[
    "string",
    "int",
    "bigint",
    "float",
    "boolean",
    "timestamp",
    "uuid",
    "bytes",
    "point",
];

/// A column type, nullability and options from its spec.
fn read_column(name: &str, spec: &Json, path: &str) -> Result<ColumnDescriptor, Refusal> {
    let (column_type, mut nullable) = read_type(spec, path)?;
    let mut descriptor = ColumnDescriptor::new(name, column_type);
    if let Json::Object(fields) = spec {
        only_keys(fields, COLUMN_KEYS, path)?;
        if let Some(optional) = spec.get("optional") {
            match optional {
                Json::Bool(b) => nullable |= b,
                _ => return Err(refuse(format!("{path}.optional"), "must be true or false")),
            }
        }
        if let Some(default) = spec.get("default") {
            descriptor.default = Some(read_value(
                default,
                &descriptor.column_type,
                &format!("{path}.default"),
            )?);
        }
        if let Some(merge) = spec.get("merge") {
            descriptor.merge_strategy = Some(match merge.as_str() {
                Some("counter") => ColumnMergeStrategy::Counter,
                Some("g-set") => ColumnMergeStrategy::GSet,
                Some("text") => ColumnMergeStrategy::Text,
                Some("markdown") => ColumnMergeStrategy::Markdown,
                Some("html") => ColumnMergeStrategy::Html,
                _ => {
                    return Err(refuse(
                        format!("{path}.merge"),
                        "must be \"counter\", \"g-set\", \"text\", \"markdown\" or \"html\"",
                    ));
                }
            });
        }
        if let Some(version) = spec.get("mergeFn") {
            let at = format!("{path}.mergeFn");
            let version = match version {
                Json::Number(number) => number.parse::<u32>().ok(),
                _ => None,
            }
            .filter(|version| *version >= 1)
            .ok_or_else(|| refuse(&at, "must be a merge-function version: an integer from 1"))?;
            if !descriptor
                .merge_strategy
                .is_some_and(ColumnMergeStrategy::is_text)
            {
                return Err(refuse(
                    at,
                    "a merge-function version is only for a column with a text merge strategy \
                     (\"text\", \"markdown\" or \"html\")",
                ));
            }
            // Version 1 is the default: naming it changes nothing.
            descriptor.merge_fn = crate::tools::public_schema::normalized_merge_fn(Some(version));
            crate::tools::public_schema::check_supported_merge_fn(&descriptor)
                .map_err(|message| refuse(&at, message))?;
        }
        if let Some(target) = spec.get("references") {
            descriptor.references = Some(TableName::from(string(
                target,
                &format!("{path}.references"),
            )?));
        }
    }
    descriptor.nullable = nullable;
    Ok(descriptor)
}

/// A column type from a type string (`"string?"`) or a type object.
fn read_type(spec: &Json, path: &str) -> Result<(ColumnType, bool), Refusal> {
    match spec {
        Json::String(text) => {
            let (base, nullable) = match text.strip_suffix('?') {
                Some(base) => (base, true),
                None => (text.as_str(), false),
            };
            let ty = scalar(base).ok_or_else(|| {
                refuse(
                    path,
                    format!(
                        "unknown type `{base}`{}; a type is one of {} (add `?` for optional), or an object for enum, json, array and vector",
                        super::expr::did_you_mean(base, SCALARS.iter().copied()),
                        SCALARS.join(", ")
                    ),
                )
            })?;
            Ok((ty, nullable))
        }
        Json::Object(_) => {
            let keys: Vec<&str> = ["type", "enum", "json", "array", "vector"]
                .into_iter()
                .filter(|k| spec.get(k).is_some())
                .collect();
            let [key] = keys.as_slice() else {
                return Err(refuse(
                    path,
                    "a column object takes exactly one of `type`, `enum`, `json`, `array`, `vector`",
                ));
            };
            let value = spec.get(key).expect("filtered");
            let sub = format!("{path}.{key}");
            Ok((
                match *key {
                    "type" => return read_type(value, &sub),
                    "enum" => match value {
                        Json::Array(_) => ColumnType::Enum {
                            variants: names(value, &sub)?,
                        },
                        // Only history may hold one (see `refuse_current_enum_cases`).
                        Json::Object(cases) => ColumnType::LegacyEnumPayload {
                            cases: cases
                                .iter()
                                .map(|(case, fields)| {
                                    let case_path = format!("{sub}.{case}");
                                    let fields = object(fields, &case_path)?
                                        .iter()
                                        .map(|(field, spec)| {
                                            read_column(
                                                field,
                                                spec,
                                                &format!("{case_path}.{field}"),
                                            )
                                        })
                                        .collect::<Result<_, _>>()?;
                                    Ok(LegacyEnumCase {
                                        name: case.clone(),
                                        fields,
                                    })
                                })
                                .collect::<Result<_, Refusal>>()?,
                        },
                        _ => {
                            return Err(refuse(
                                sub,
                                "an enum is an array of variants, or an object of cases and their fields",
                            ));
                        }
                    },
                    "json" => ColumnType::Json {
                        schema: match value {
                            Json::Bool(true) => None,
                            other => Some(to_serde(other, &sub)?),
                        },
                    },
                    "vector" => ColumnType::Vector {
                        dimensions: match value {
                            Json::Number(n) => n.parse::<u32>().ok(),
                            _ => None,
                        }
                        .filter(|n| (1..=jazz_types::records::VECTOR_MAX_DIMENSIONS).contains(n))
                        .ok_or_else(|| {
                            refuse(&sub, "a vector's dimensions are an integer from 1 to 4096")
                        })?,
                    },
                    _ => {
                        let element = read_type(value, &sub)?.0;
                        if matches!(element, ColumnType::Vector { .. }) {
                            return Err(refuse(sub, "an array of vectors is not supported"));
                        }
                        if matches!(element, ColumnType::Point) {
                            return Err(refuse(sub, "an array of points is not supported"));
                        }
                        ColumnType::Array {
                            element: Box::new(element),
                        }
                    }
                },
                false,
            ))
        }
        other => Err(refuse(
            path,
            format!(
                "a column is a type string or an object, not {}",
                other.kind()
            ),
        )),
    }
}

/// A value of `ty` from its JSON.
fn read_value(value: &Json, ty: &ColumnType, path: &str) -> Result<Value, Refusal> {
    let wrong = || {
        refuse(
            path,
            format!("{} doesn't fit this column's type", value.kind()),
        )
    };
    Ok(match (ty, value) {
        (_, Json::Null) => Value::Null,
        (ColumnType::Integer, Json::Number(n)) => Value::Integer(n.parse().map_err(|_| wrong())?),
        (ColumnType::BigInt, Json::String(n)) => Value::BigInt(n.parse().map_err(|_| wrong())?),
        (ColumnType::Double, Json::Number(n)) => Value::Double(n.parse().map_err(|_| wrong())?),
        (ColumnType::Boolean, Json::Bool(b)) => Value::Boolean(*b),
        (ColumnType::Text | ColumnType::Enum { .. }, Json::String(s)) => Value::Text(s.clone()),
        (ColumnType::Timestamp, Json::Number(n)) => {
            Value::Timestamp(n.parse().map_err(|_| wrong())?)
        }
        (ColumnType::Uuid, Json::String(s)) => Value::Uuid(ObjectId::from_uuid(
            uuid::Uuid::parse_str(s).map_err(|_| refuse(path, format!("`{s}` is not a UUID")))?,
        )),
        (ColumnType::Vector { dimensions }, Json::Array(items)) => {
            if items.len() != *dimensions as usize {
                return Err(refuse(
                    path,
                    format!(
                        "a vector default has {dimensions} numbers, not {}",
                        items.len()
                    ),
                ));
            }
            let mut bytes = Vec::with_capacity(items.len() * 4);
            for (i, item) in items.iter().enumerate() {
                let x = match item {
                    Json::Number(n) => n.parse::<f64>().ok().map(|x| x as f32),
                    _ => None,
                }
                .filter(|x| x.is_finite())
                .ok_or_else(|| {
                    refuse(
                        format!("{path}[{i}]"),
                        "a vector holds finite numbers within float32 range",
                    )
                })?;
                bytes.extend_from_slice(&x.to_le_bytes());
            }
            Value::Bytea(bytes)
        }
        // `[lng, lat]`, GeoJSON order.
        (ColumnType::Point, Json::Array(items)) => {
            let coordinate = |i: usize| match items.get(i) {
                Some(Json::Number(n)) => n.parse::<f64>().ok(),
                _ => None,
            };
            let point = match (items.len(), coordinate(0), coordinate(1)) {
                (2, Some(lng), Some(lat)) => jazz_types::records::encode_point_f64le(lng, lat).ok(),
                _ => None,
            };
            Value::Bytea(
                point
                    .ok_or_else(|| {
                        refuse(
                            path,
                            "a point is [lng, lat]: longitude in [-180, 180], then latitude in [-90, 90]",
                        )
                    })?
                    .to_vec(),
            )
        }
        (ColumnType::Bytea, Json::String(s)) => Value::Bytea(
            base64::engine::general_purpose::STANDARD
                .decode(s)
                .map_err(|_| refuse(path, "bytes are written as base64"))?,
        ),
        (ColumnType::Json { .. }, other) => Value::Text(to_serde(other, path)?.to_string()),
        (ColumnType::Array { element }, Json::Array(items)) => Value::Array(
            items
                .iter()
                .enumerate()
                .map(|(i, item)| read_value(item, element, &format!("{path}[{i}]")))
                .collect::<Result<_, _>>()?,
        ),
        _ => return Err(wrong()),
    })
}

fn read_migration(
    item: &Json,
    path: &str,
    history: &[(String, Schema)],
    current: &Schema,
) -> Result<(Option<String>, Option<String>, Vec<PublishTableLens>), Refusal> {
    let fields = object(item, path)?;
    only_keys(fields, MIGRATION_KEYS, path)?;
    let version = |key: &str| -> Result<Option<String>, Refusal> {
        let Some(value) = item.get(key) else {
            return Ok(None);
        };
        let name = string(value, &format!("{path}.{key}"))?;
        if !history.iter().any(|(n, _)| n == name) {
            return Err(refuse(
                format!("{path}.{key}"),
                format!(
                    "no version `{name}` in `history`{}",
                    super::expr::did_you_mean(name, history.iter().map(|(n, _)| n.as_str()))
                ),
            ));
        }
        Ok(Some(name.to_string()))
    };
    if let Some(name) = item.get("name") {
        string(name, &format!("{path}.name"))?;
    }
    let from = version("from")?;
    let to = version("to")?;
    if from.is_none() && to.is_none() {
        return Err(refuse(
            path,
            "a migration needs `from`, a version of `history` (or `to`, if it leads from the \
             current version to one the app went back from)",
        ));
    }
    let schema_of = |name: &Option<String>| match name {
        Some(name) => &history.iter().find(|(n, _)| n == name).expect("checked").1,
        None => current,
    };
    let source = schema_of(&from);
    let target = schema_of(&to);
    let mut lenses: BTreeMap<String, PublishTableLens> = BTreeMap::new();
    let lens = |lenses: &mut BTreeMap<String, PublishTableLens>, table: &str| -> PublishTableLens {
        lenses.remove(table).unwrap_or(PublishTableLens {
            table: table.to_string(),
            added: false,
            removed: false,
            renamed_from: None,
            operations: Vec::new(),
        })
    };
    if let Some(tables) = item.get("createTables") {
        for table in names(tables, &format!("{path}.createTables"))? {
            let mut l = lens(&mut lenses, &table);
            l.added = true;
            lenses.insert(table, l);
        }
    }
    if let Some(tables) = item.get("dropTables") {
        for table in names(tables, &format!("{path}.dropTables"))? {
            let mut l = lens(&mut lenses, &table);
            l.removed = true;
            lenses.insert(table, l);
        }
    }
    if let Some(renames) = item.get("renameTables") {
        for (table, old) in object(renames, &format!("{path}.renameTables"))? {
            let mut l = lens(&mut lenses, table);
            l.renamed_from =
                Some(string(old, &format!("{path}.renameTables.{table}"))?.to_string());
            lenses.insert(table.clone(), l);
        }
    }
    if let Some(migrate) = item.get("migrate") {
        for (table, columns) in object(migrate, &format!("{path}.migrate"))? {
            if table == "$comment" {
                string(columns, &format!("{path}.migrate.$comment"))?;
                continue;
            }
            let mut l = lens(&mut lenses, table);
            for (column, op) in object(columns, &format!("{path}.migrate.{table}"))? {
                if column == "$comment" {
                    string(op, &format!("{path}.migrate.{table}.$comment"))?;
                    continue;
                }
                let op_path = format!("{path}.migrate.{table}.{column}");
                let fields = object(op, &op_path)?;
                let ty_in = |schema: &Schema, key: &str| -> Result<ColumnType, Refusal> {
                    let spec = op.get(key).expect("present");
                    let (ty, _) = read_type(spec, &format!("{op_path}.{key}"))?;
                    let _ = schema;
                    Ok(ty)
                };
                l.operations.push(if op.get("add").is_some() {
                    only_keys(fields, &["add", "default"], &op_path)?;
                    let ty = ty_in(target, "add")?;
                    let value = match op.get("default") {
                        Some(v) => read_value(v, &ty, &format!("{op_path}.default"))?,
                        None => Value::Null,
                    };
                    PublishLensOp::Introduce { column: column.clone(), column_type: ty, value }
                } else if op.get("drop").is_some() {
                    only_keys(fields, &["drop", "backwardsDefault"], &op_path)?;
                    let ty = ty_in(source, "drop")?;
                    let value = match op.get("backwardsDefault") {
                        Some(v) => read_value(v, &ty, &format!("{op_path}.backwardsDefault"))?,
                        None => Value::Null,
                    };
                    PublishLensOp::Drop { column: column.clone(), column_type: ty, value }
                } else if let Some(old) = op.get("renameFrom") {
                    only_keys(fields, &["renameFrom"], &op_path)?;
                    PublishLensOp::Rename {
                        column: string(old, &format!("{op_path}.renameFrom"))?.to_string(),
                        value: column.clone(),
                    }
                } else {
                    return Err(refuse(
                        op_path,
                        "a column change is { \"add\": <type>, \"default\": <value> }, { \"drop\": <type>, \"backwardsDefault\": <value> } or { \"renameFrom\": <old name> }",
                    ));
                });
            }
            lenses.insert(table.clone(), l);
        }
    }
    for lens in lenses.values() {
        if let Some(name) = std::iter::once(lens.table.as_str())
            .chain(lens.renamed_from.as_deref())
            .find(|name| super::system_tables::is_system_table(name))
        {
            return Err(refuse(
                path,
                format!("a migration may not change {name}, one of Jazz's system tables"),
            ));
        }
    }
    Ok((from, to, lenses.into_values().collect()))
}

/// Convert an app-file value, reporting the path of any number that overflows.
fn to_serde(value: &Json, path: &str) -> Result<serde_json::Value, Refusal> {
    Ok(match value {
        Json::Null => serde_json::Value::Null,
        Json::Bool(b) => serde_json::Value::Bool(*b),
        Json::Number(n) => {
            serde_json::from_str(n).map_err(|error| refuse(path, error.to_string()))?
        }
        Json::String(s) => serde_json::Value::String(s.clone()),
        Json::Array(items) => serde_json::Value::Array(
            items
                .iter()
                .enumerate()
                .map(|(i, value)| to_serde(value, &format!("{path}[{i}]")))
                .collect::<Result<_, _>>()?,
        ),
        Json::Object(entries) => serde_json::Value::Object(
            entries
                .iter()
                .map(|(key, value)| Ok((key.clone(), to_serde(value, &format!("{path}.{key}"))?)))
                .collect::<Result<_, Refusal>>()?,
        ),
    })
}

pub fn from_serde(value: &serde_json::Value) -> Json {
    match value {
        serde_json::Value::Null => Json::Null,
        serde_json::Value::Bool(b) => Json::Bool(*b),
        serde_json::Value::Number(n) => Json::Number(n.to_string()),
        serde_json::Value::String(s) => Json::String(s.clone()),
        serde_json::Value::Array(items) => Json::Array(items.iter().map(from_serde).collect()),
        serde_json::Value::Object(map) => Json::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), from_serde(v)))
                .collect(),
        ),
    }
}

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

/// A version's name: its short schema hash, as snapshot names end.
pub fn version_name(hash: &SchemaHash) -> String {
    hash.to_string()[..12].to_string()
}

pub fn write(
    current: (&Schema, &Entries),
    history: &[(String, &Schema, &Entries)],
    migrations: &[(Option<String>, Option<String>, &PublishMigrationRequest)],
    codegen: &Codegen,
    settings: Option<&EncryptionSettings>,
) -> Result<Json, String> {
    let mut top =
        version_fields(current.0, Some(codegen), current.1).map_err(|e| format!("tables.{e}"))?;
    if !history.is_empty() {
        top.push((
            "history".into(),
            Json::Object(
                history
                    .iter()
                    .map(|(name, schema, entries)| {
                        Ok((
                            name.clone(),
                            Json::Object(
                                version_fields(schema, None, entries)
                                    .map_err(|e| format!("history.{name}.tables.{e}"))?,
                            ),
                        ))
                    })
                    .collect::<Result<_, String>>()?,
            ),
        ));
    }
    if !migrations.is_empty() {
        top.push((
            "migrations".into(),
            Json::Array(
                migrations
                    .iter()
                    .enumerate()
                    .map(|(i, (from, to, m))| {
                        write_migration(from.as_deref(), to.as_deref(), m)
                            .map_err(|e| format!("migrations[{i}]: {e}"))
                    })
                    .collect::<Result<_, _>>()?,
            ),
        ));
    }
    if !codegen.transforms.is_empty() {
        top.push((
            "transforms".into(),
            Json::Object(
                codegen
                    .transforms
                    .iter()
                    .map(|(name, decl)| {
                        Ok((
                            name.clone(),
                            Json::Object(vec![
                                ("stored".into(), write_type(&decl.stored)?),
                                ("view".into(), write_type(&decl.view)?),
                            ]),
                        ))
                    })
                    .collect::<Result<_, String>>()
                    .map_err(|e| format!("transforms: {e}"))?,
            ),
        ));
    }
    if let Some(settings) = settings.filter(|s| **s != EncryptionSettings::default()) {
        let mut fields = Vec::new();
        if settings.allow_account_reset {
            fields.push(("allowAccountReset".to_string(), Json::Bool(true)));
        }
        if let Some(mechanisms) = &settings.mechanisms {
            fields.push(("mechanisms".to_string(), from_serde(mechanisms)));
        }
        if settings.system_policies != EncryptionSettings::default().system_policies {
            fields.push((
                "systemPolicies".to_string(),
                Json::Number(settings.system_policies.to_string()),
            ));
        }
        top.push(("encryption".into(), Json::Object(fields)));
    }
    if let Some(version) = codegen.default_merge_fn.filter(|version| *version != 1) {
        top.push(("defaultMergeFn".into(), Json::Number(version.to_string())));
    }
    Ok(Json::Object(top))
}

pub(super) fn version_fields(
    schema: &Schema,
    codegen: Option<&Codegen>,
    entries: &Entries,
) -> Result<Vec<(String, Json)>, String> {
    let (tables, version) = write_tables(schema, codegen, entries)?;
    let mut fields = vec![("tables".into(), tables)];
    if let Some(version) = version
        && version != FragmentVersion::V1
    {
        fields.push((
            "systemTablesVersion".into(),
            Json::Number(version.number().to_string()),
        ));
    }
    Ok(fields)
}

/// A schema's tables, with their encryption entries. Jazz's system tables
/// are left out when they are exactly Jazz's fragment: the loaders add them.
/// Any other table with the reserved prefix, or a partial or altered
/// fragment, is refused before anything is written, as the reader would
/// refuse it.
pub(super) fn write_tables(
    schema: &Schema,
    codegen: Option<&Codegen>,
    entries: &Entries,
) -> Result<(Json, Option<FragmentVersion>), String> {
    let system: Schema = schema
        .iter()
        .filter(|(name, _)| super::system_tables::is_system_table(name.as_str()))
        .map(|(name, table)| (*name, table.clone()))
        .collect();
    let version = super::system_tables::fragment_version(&system).map_err(|_| {
        let fragment = super::system_tables::e2ee_system_tables_v1();
        let offender = system
            .keys()
            .find(|name| !fragment.contains_key(*name))
            .or_else(|| system.keys().next())
            .expect("a fragment that fails the check holds a table");
        format!("{offender}: {}", reserved_table_name(offender.as_str()))
    })?;
    let mut tables = Vec::new();
    for (name, table) in schema.iter() {
        let name = name.as_str();
        if super::system_tables::is_system_table(name) {
            continue;
        }
        let info = codegen.and_then(|c| c.tables.get(name));
        let relations = info.map(|i| &i.relations);
        let covered = |column: &str, target: &TableName| {
            relations.is_some_and(|r| {
                r.values().any(|rel| matches!(rel, CodegenRelation::Forward { table, column: c } if c == column && table == target.as_str()))
            })
        };
        let mut fields = vec![(
            "columns".to_string(),
            Json::Object(
                table
                    .columns
                    .columns
                    .iter()
                    .map(|c| {
                        let explicit = c.references.as_ref().filter(|t| !covered(c.name_str(), t));
                        let mut spec = write_column(c, explicit)
                            .map_err(|e| format!("{name}.columns.{}: {e}", c.name_str()))?;
                        if let Some(transform) = info.and_then(|i| i.transforms.get(c.name_str())) {
                            spec = with_transform(spec, transform);
                        }
                        Ok((c.name_str().to_string(), spec))
                    })
                    .collect::<Result<_, String>>()?,
            ),
        )];
        if let Some(relations) = relations.filter(|r| !r.is_empty()) {
            fields.push((
                "relations".into(),
                Json::Object(
                    relations
                        .iter()
                        .map(|(rel, target)| {
                            (
                                rel.clone(),
                                match target {
                                    CodegenRelation::Forward { table, column } => {
                                        Json::object(vec![
                                            ("rel", Json::string(table)),
                                            ("column", Json::string(column)),
                                        ])
                                    }
                                    CodegenRelation::Reverse { table, relation } => {
                                        Json::object(vec![
                                            ("reverse", Json::string(table)),
                                            ("relation", Json::string(relation)),
                                        ])
                                    }
                                },
                            )
                        })
                        .collect(),
                ),
            ));
        }
        let mut indexes = Vec::new();
        if let Some(only) = &table.indexed_columns {
            if only.is_empty() {
                return Err(format!(
                    "{name}: {}",
                    super::expr::unsupported("an empty `indexOnly`")
                ));
            }
            indexes.extend(only.iter().map(|c| Json::string(c.as_str())));
        }
        for index in &table.composite_indexes {
            indexes.push(Json::Array(
                index.iter().map(|c| Json::string(c.as_str())).collect(),
            ));
        }
        let mut specialised: Vec<&SpecialisedIndex> = table.specialised_indexes.iter().collect();
        specialised.sort_by(|left, right| left.name.cmp(&right.name));
        indexes.extend(specialised.into_iter().map(write_specialised_index));
        if !indexes.is_empty() {
            fields.push(("indexes".into(), Json::Array(indexes)));
        }
        if let Some(rule) = &table.sharding {
            let bytes = serde_json::to_vec(rule).map_err(|error| error.to_string())?;
            fields.push((
                "sharding".into(),
                super::json::parse(&bytes).map_err(|error| error.to_string())?,
            ));
        }
        if !table.branch_by.is_empty() {
            fields.push((
                "branchBy".into(),
                Json::Array(
                    table
                        .branch_by
                        .iter()
                        .map(|c| Json::string(c.as_str()))
                        .collect(),
                ),
            ));
        }
        if table.history == HistoryRetention::Latest {
            fields.push(("history".into(), Json::string("latest")));
        }
        if let Some(info) = info.filter(|i| !i.computed.is_empty()) {
            fields.push((
                "computed".into(),
                Json::Object(
                    info.computed
                        .iter()
                        .map(|field| {
                            let mut ty = ColumnDescriptor::new(
                                field.name.as_str(),
                                field.field_type.column_type.clone(),
                            );
                            ty.nullable = field.field_type.nullable;
                            Ok((
                                field.name.clone(),
                                Json::Object(vec![
                                    ("type".into(), write_column(&ty, None)?),
                                    (
                                        "from".into(),
                                        Json::Array(field.from.iter().map(Json::string).collect()),
                                    ),
                                ]),
                            ))
                        })
                        .collect::<Result<_, String>>()
                        .map_err(|e| format!("{name}.computed: {e}"))?,
                ),
            ));
        }
        if let Some(info) = info.filter(|i| !i.ts_only.is_empty()) {
            fields.push((
                "tsOnly".into(),
                Json::Object(
                    info.ts_only
                        .iter()
                        .map(|c| match c {
                            TsOnlyColumn::Computed { column } => {
                                (column.clone(), Json::string("computed"))
                            }
                            TsOnlyColumn::Transform { column } => {
                                (column.clone(), Json::string("transform"))
                            }
                        })
                        .collect(),
                ),
            ));
        }
        if let Some(entry) = entries.get(name) {
            fields.push((
                "encryption".into(),
                write_entry(entry).map_err(|e| format!("{name}.encryption: {e}"))?,
            ));
        }
        tables.push((name.to_string(), Json::Object(fields)));
    }
    Ok((Json::Object(tables), version))
}

fn write_plain(plain: &PlainType) -> Result<Json, String> {
    let mut column = ColumnDescriptor::new("", plain.column_type.clone());
    column.nullable = plain.nullable;
    column.default = plain.default.clone();
    write_column(&column, None)
}

/// A table's `encryption` entry, as [`read_entry`] reads it.
fn write_entry(entry: &EncryptionEntry) -> Result<Json, String> {
    let names = |list: &[String]| Json::Array(list.iter().map(Json::string).collect());
    let mut fields = vec![
        ("space".to_string(), Json::string(&entry.space)),
        ("scope".to_string(), Json::string(&entry.scope)),
        (
            "columns".to_string(),
            Json::Object(
                entry
                    .columns
                    .iter()
                    .map(|(name, column)| {
                        let spec = if let Some(sealed) = &column.sealed_type {
                            let plain = PlainType::new(
                                column.plain.column_type.clone(),
                                column.plain.nullable,
                            );
                            let mut fields = vec![
                                ("type", write_plain(&plain)?),
                                ("sealedType", write_plain(sealed)?),
                            ];
                            if let Some(value) = &column.plain.default {
                                fields.push(("default", write_value(value, &plain.column_type)?));
                            }
                            Json::object(fields)
                        } else {
                            write_plain(&column.plain)?
                        };
                        Ok((name.clone(), spec))
                    })
                    .collect::<Result<_, String>>()?,
            ),
        ),
    ];
    if !entry.equality.is_empty() {
        fields.push(("equality".to_string(), names(&entry.equality)));
    }
    Ok(Json::Object(fields))
}

/// A column type's spec, without options.
/// A column type's spec, without options, as the file writes it.
pub fn type_spec(ty: &ColumnType) -> Result<Json, String> {
    write_type(ty)
}

fn write_type(ty: &ColumnType) -> Result<Json, String> {
    Ok(match ty {
        ColumnType::Text => Json::string("string"),
        ColumnType::Integer => Json::string("int"),
        ColumnType::BigInt => Json::string("bigint"),
        ColumnType::Double => Json::string("float"),
        ColumnType::Boolean => Json::string("boolean"),
        ColumnType::Timestamp => Json::string("timestamp"),
        ColumnType::Uuid => Json::string("uuid"),
        ColumnType::Bytea => Json::string("bytes"),
        ColumnType::Enum { variants } => Json::object(vec![(
            "enum",
            Json::Array(variants.iter().map(Json::string).collect()),
        )]),
        ColumnType::Json { schema } => Json::object(vec![(
            "json",
            schema.as_ref().map_or(Json::Bool(true), from_serde),
        )]),
        ColumnType::Array { element } => Json::object(vec![("array", write_type(element)?)]),
        // Written back as read, for the history that holds it.
        ColumnType::LegacyEnumPayload { cases } => Json::object(vec![(
            "enum",
            Json::Object(
                cases
                    .iter()
                    .map(|case| {
                        Ok((
                            case.name.clone(),
                            Json::Object(
                                case.fields
                                    .iter()
                                    .map(|f| {
                                        Ok((
                                            f.name_str().to_string(),
                                            write_column(f, f.references.as_ref())?,
                                        ))
                                    })
                                    .collect::<Result<_, String>>()?,
                            ),
                        ))
                    })
                    .collect::<Result<_, String>>()?,
            ),
        )]),
        ColumnType::ScalarEnum { .. } => {
            return Err(super::expr::unsupported("a catalogue-native enum"));
        }
        ColumnType::TransactionId => {
            return Err(super::expr::unsupported("a transaction-id column"));
        }
        ColumnType::Row { .. } => return Err(super::expr::unsupported("a row column")),
        ColumnType::Vector { dimensions } => {
            Json::object(vec![("vector", Json::Number(dimensions.to_string()))])
        }
        ColumnType::Point => Json::string("point"),
    })
}

/// `spec` naming `transform`: in object form, `transform` last.
fn with_transform(spec: Json, transform: &str) -> Json {
    let mut fields = match spec {
        Json::String(text) => match text.strip_suffix('?') {
            Some(base) => vec![
                ("type".to_string(), Json::string(base)),
                ("optional".to_string(), Json::Bool(true)),
            ],
            None => vec![("type".to_string(), Json::String(text))],
        },
        Json::Object(fields) => fields,
        other => return other,
    };
    fields.push(("transform".into(), Json::string(transform)));
    Json::Object(fields)
}

fn write_column(column: &ColumnDescriptor, references: Option<&TableName>) -> Result<Json, String> {
    let ty = write_type(&column.column_type)?;
    let plain = column.default.is_none()
        && column.merge_strategy.is_none()
        && column.merge_fn.is_none()
        && references.is_none();
    if plain && let Json::String(name) = &ty {
        return Ok(Json::String(if column.nullable {
            format!("{name}?")
        } else {
            name.clone()
        }));
    }
    let mut fields = match ty {
        Json::String(name) => vec![("type".to_string(), Json::String(name))],
        Json::Object(entries) => entries,
        _ => unreachable!("types are strings or objects"),
    };
    if column.nullable {
        fields.push(("optional".into(), Json::Bool(true)));
    }
    if let Some(default) = &column.default {
        fields.push(("default".into(), write_value(default, &column.column_type)?));
    }
    if let Some(merge) = column.merge_strategy {
        fields.push((
            "merge".into(),
            Json::string(match merge {
                ColumnMergeStrategy::Counter => "counter",
                ColumnMergeStrategy::GSet => "g-set",
                ColumnMergeStrategy::Text => "text",
                ColumnMergeStrategy::Markdown => "markdown",
                ColumnMergeStrategy::Html => "html",
            }),
        ));
    }
    if let Some(version) = column.merge_fn {
        fields.push(("mergeFn".into(), Json::Number(version.to_string())));
    }
    if let Some(target) = references {
        fields.push(("references".into(), Json::string(target.as_str())));
    }
    Ok(Json::Object(fields))
}

/// A value of `ty` as the file writes it.
pub fn value_spec(value: &Value, ty: &ColumnType) -> Result<Json, String> {
    write_value(value, ty)
}

fn write_value(value: &Value, ty: &ColumnType) -> Result<Json, String> {
    Ok(match (value, ty) {
        (Value::Null, _) => Json::Null,
        (Value::Integer(n), _) => Json::Number(n.to_string()),
        (Value::BigInt(n), _) => Json::String(n.to_string()),
        (Value::Double(d), _) if d.is_finite() => Json::Number(
            serde_json::Number::from_f64(*d)
                .expect("finite")
                .to_string(),
        ),
        (Value::Boolean(b), _) => Json::Bool(*b),
        (Value::Text(s), ColumnType::Json { .. }) => from_serde(
            &serde_json::from_str(s)
                .map_err(|_| super::expr::unsupported("a json default that isn't JSON"))?,
        ),
        (Value::Text(s), _) => Json::String(s.clone()),
        (Value::Timestamp(n), _) => Json::Number(n.to_string()),
        (Value::Uuid(id), _) => Json::String(id.to_string()),
        // `f32le/1` bytes as numbers; Rust prints each `f32` in its shortest
        // form that reads back to the same bits.
        (Value::Bytea(bytes), ColumnType::Vector { .. }) if bytes.len() % 4 == 0 => Json::Array(
            bytes
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| Json::Number(f32::from_le_bytes([c[0], c[1], c[2], c[3]]).to_string()))
                .collect(),
        ),
        (Value::Bytea(bytes), ColumnType::Point) => {
            let [lng, lat] = jazz_types::records::decode_point_f64le(bytes)
                .map_err(|_| super::expr::unsupported("a point default that isn't a point"))?;
            let number =
                |x: f64| Json::Number(serde_json::Number::from_f64(x).expect("finite").to_string());
            Json::Array(vec![number(lng), number(lat)])
        }
        (Value::Bytea(bytes), _) => {
            Json::String(base64::engine::general_purpose::STANDARD.encode(bytes))
        }
        (Value::Array(items), ColumnType::Array { element }) => Json::Array(
            items
                .iter()
                .map(|v| write_value(v, element))
                .collect::<Result<_, _>>()?,
        ),
        (other, _) => return Err(super::expr::unsupported(&format!("the default {other:?}"))),
    })
}

fn write_migration(
    from: Option<&str>,
    to: Option<&str>,
    migration: &PublishMigrationRequest,
) -> Result<Json, String> {
    let mut fields = Vec::new();
    if let Some(from) = from {
        fields.push(("from".to_string(), Json::string(from)));
    }
    if let Some(to) = to {
        fields.push(("to".into(), Json::string(to)));
    }
    let mut create = Vec::new();
    let mut drop = Vec::new();
    let mut renames = Vec::new();
    let mut migrate = Vec::new();
    // The loaders add Jazz's system tables along a migration that starts or
    // stops declaring encryption; the file never names them.
    for lens in migration
        .forward
        .iter()
        .filter(|lens| !super::system_tables::is_system_table(&lens.table))
    {
        if lens.added && lens.removed {
            return Err(format!(
                "table {} cannot be both added and removed",
                lens.table
            ));
        }
        if lens.added {
            create.push(Json::string(&lens.table));
        }
        if lens.removed {
            drop.push(Json::string(&lens.table));
        }
        if let Some(old) = &lens.renamed_from {
            renames.push((lens.table.clone(), Json::string(old)));
        }
        if lens.operations.is_empty() {
            // A table lens with no column changes (an enum gaining variants,
            // say) is still a lens: keep it as an empty entry.
            if !lens.added && !lens.removed && lens.renamed_from.is_none() {
                migrate.push((lens.table.clone(), Json::Object(Vec::new())));
            }
            continue;
        }
        let ops = lens
            .operations
            .iter()
            .map(|op| {
                Ok(match op {
                    PublishLensOp::Introduce {
                        column,
                        column_type,
                        value,
                    } => (
                        column.clone(),
                        Json::Object(vec![
                            ("add".into(), write_type(column_type)?),
                            ("default".into(), write_value(value, column_type)?),
                        ]),
                    ),
                    PublishLensOp::Drop {
                        column,
                        column_type,
                        value,
                    } => (
                        column.clone(),
                        Json::Object(vec![
                            ("drop".into(), write_type(column_type)?),
                            ("backwardsDefault".into(), write_value(value, column_type)?),
                        ]),
                    ),
                    PublishLensOp::Rename { column, value } => (
                        value.clone(),
                        Json::object(vec![("renameFrom", Json::string(column))]),
                    ),
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        migrate.push((lens.table.clone(), Json::Object(ops)));
    }
    if !create.is_empty() {
        fields.push(("createTables".into(), Json::Array(create)));
    }
    if !drop.is_empty() {
        fields.push(("dropTables".into(), Json::Array(drop)));
    }
    if !renames.is_empty() {
        fields.push(("renameTables".into(), Json::Object(renames)));
    }
    if !migrate.is_empty() {
        fields.push(("migrate".into(), Json::Object(migrate)));
    }
    Ok(Json::Object(fields))
}
