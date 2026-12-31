//! Migrations as createJazz publishes them (`POST .../admin/bundles`) and as an
//! app ships them to its clients: per-table lens edits between two schema
//! hashes, lowered against the resolved source and target schemas.

use serde::{Deserialize, Serialize};

use crate::protocol::MigrationLens;
use crate::schema::JazzSchema;
use crate::tools::public_schema::{ColumnType, Schema, SchemaHash, TableName, Value};
use crate::tools::schema_lens::{Lens, LensOp, LensTransform, runtime::compile_lens_between};

/// A schema hash as 64 hex characters.
pub fn parse_schema_hash(hash_text: &str) -> Result<SchemaHash, String> {
    let decoded_hash_bytes = hex::decode(hash_text)
        .map_err(|_| "invalid schema hash: expected hex string".to_string())?;
    if decoded_hash_bytes.len() != 32 {
        return Err("invalid schema hash: expected 64 hex chars".to_string());
    }
    let mut hash_bytes = [0u8; 32];
    hash_bytes.copy_from_slice(&decoded_hash_bytes);
    Ok(SchemaHash::from_bytes(hash_bytes))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublishMigrationRequest {
    pub from_hash: String,
    pub to_hash: String,
    pub forward: Vec<PublishTableLens>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublishTableLens {
    pub table: String,
    #[serde(default)]
    pub added: bool,
    #[serde(default)]
    pub removed: bool,
    pub renamed_from: Option<String>,
    pub operations: Vec<PublishLensOp>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum PublishLensOp {
    Introduce {
        column: String,
        column_type: ColumnType,
        value: Value,
    },
    Drop {
        column: String,
        column_type: ColumnType,
        value: Value,
    },
    Rename {
        column: String,
        value: String,
    },
    /// Make an optional column (named as in the target) required; a null
    /// reads as `value`.
    Require {
        column: String,
        column_type: ColumnType,
        value: Value,
    },
}

/// Lower a deployment migration against its resolved source and target schemas.
pub fn lower_migration(
    request: PublishMigrationRequest,
    source_schema: &Schema,
    target_schema: &Schema,
) -> Result<Lens, String> {
    let source_hash = parse_schema_hash(&request.from_hash)?;
    let target_hash = parse_schema_hash(&request.to_hash)?;
    let tables = request.forward;
    let mut forward = LensTransform::new();
    for table_lens in tables {
        let table_name = table_lens.table;
        if table_lens.added && table_lens.removed {
            return Err(format!(
                "table {} cannot be both added and removed",
                table_name
            ));
        }
        if (table_lens.added || table_lens.removed) && table_lens.renamed_from.is_some() {
            return Err(format!(
                "table {} cannot combine added/removed markers with renamedFrom",
                table_name
            ));
        }
        if (table_lens.added || table_lens.removed) && !table_lens.operations.is_empty() {
            return Err(format!(
                "table {} cannot combine added/removed markers with column operations",
                table_name
            ));
        }
        if table_lens.added {
            let target_table_name = TableName::from(table_name.clone());
            let schema = match target_schema.get(&target_table_name) {
                Some(schema) => schema.clone(),
                None => {
                    return Err(format!(
                        "createTables references unknown target table {}",
                        table_name
                    ));
                }
            };
            forward.push(
                LensOp::AddTable {
                    table: table_name.clone(),
                    schema,
                },
                false,
            );
        }
        if table_lens.removed {
            let source_table_name = TableName::from(table_name.clone());
            let schema = match source_schema.get(&source_table_name) {
                Some(schema) => schema.clone(),
                None => {
                    return Err(format!(
                        "dropTables references unknown source table {}",
                        table_name
                    ));
                }
            };
            forward.push(
                LensOp::RemoveTable {
                    table: table_name.clone(),
                    schema,
                },
                false,
            );
        }
        if let Some(renamed_from) = table_lens.renamed_from {
            forward.push(
                LensOp::RenameTable {
                    old_name: renamed_from,
                    new_name: table_name.clone(),
                },
                false,
            );
        }
        for operation in table_lens.operations {
            let op = match operation {
                PublishLensOp::Introduce {
                    column,
                    column_type,
                    value,
                } => LensOp::AddColumn {
                    table: table_name.clone(),
                    column,
                    column_type,
                    default: value,
                },
                PublishLensOp::Drop {
                    column,
                    column_type,
                    value,
                } => LensOp::RemoveColumn {
                    table: table_name.clone(),
                    column,
                    column_type,
                    default: value,
                },
                PublishLensOp::Rename { column, value } => LensOp::RenameColumn {
                    table: table_name.clone(),
                    old_name: column,
                    new_name: value,
                },
                PublishLensOp::Require {
                    column,
                    column_type,
                    value,
                } => LensOp::RequireColumn {
                    table: table_name.clone(),
                    column,
                    column_type,
                    default: value,
                },
            };
            forward.push(op, false);
        }
    }

    Ok(Lens::new(source_hash, target_hash, forward))
}

/// A schema in a [`ClientMigrations`] bundle, with its hash.
#[derive(Debug, Serialize, Deserialize)]
pub struct PublishedSchema {
    pub hash: String,
    pub schema: Schema,
}

/// The app's schema versions and the migrations between them, as it ships
/// them to its clients (the `schemas` and `migrations` of a deployment).
#[derive(Debug, Serialize, Deserialize)]
pub struct ClientMigrations {
    pub schemas: Vec<PublishedSchema>,
    pub migrations: Vec<PublishMigrationRequest>,
}

/// The runtime schemas and lenses a [`ClientMigrations`] bundle (JSON)
/// holds, lowered as the authority lowers a deployment, so a client opens
/// along the lenses its authority admitted (SPEC 10.7).
pub fn client_migrations(json: &[u8]) -> Result<(Vec<JazzSchema>, Vec<MigrationLens>), String> {
    let bundle: ClientMigrations =
        serde_json::from_slice(json).map_err(|error| format!("decode migrations: {error}"))?;
    lower_client_migrations(bundle)
}

/// [`client_migrations`] for a decoded bundle.
pub(super) fn lower_client_migrations(
    bundle: ClientMigrations,
) -> Result<(Vec<JazzSchema>, Vec<MigrationLens>), String> {
    // Each version is compiled once: its lenses take it from here.
    let mut schemas = Vec::with_capacity(bundle.schemas.len());
    let mut by_hash = std::collections::HashMap::new();
    for (index, entry) in bundle.schemas.iter().enumerate() {
        let claimed = parse_schema_hash(&entry.hash)?;
        let actual = SchemaHash::compute(&entry.schema);
        if claimed != actual {
            return Err(format!(
                "migrations: schema {} does not match its content hash {actual}",
                entry.hash
            ));
        }
        schemas
            .push(JazzSchema::new(&entry.schema).map_err(|error| format!("migrations: {error}"))?);
        by_hash.insert(actual, (&entry.schema, index));
    }
    let mut lenses = Vec::new();
    for migration in bundle.migrations {
        let (from, to) = (
            parse_schema_hash(&migration.from_hash)?,
            parse_schema_hash(&migration.to_hash)?,
        );
        let (Some(&(source, from)), Some(&(target, to))) = (by_hash.get(&from), by_hash.get(&to))
        else {
            return Err(format!(
                "migrations: {} -> {} names a schema the bundle lacks",
                migration.from_hash, migration.to_hash
            ));
        };
        let lens = lower_migration(migration, source, target)?;
        lenses.push(compile_lens_between(
            &lens,
            source,
            target,
            &schemas[from],
            &schemas[to],
        )?);
    }
    Ok((schemas, lenses))
}

/// Check each migration of a [`ClientMigrations`] bundle (JSON) leading to
/// `target` (a schema hash) as a deployment checks it: lowered, its lens
/// reviewed and reproducing its target from its source. So `jazz-tools
/// validate` refuses a migration a deploy would refuse, naming it. Where a
/// migration sits in the history is left to the deploy, whose store may
/// hold the versions that connect it; permissions are left out too, as
/// validate compiles them on its own.
pub fn check_client_migrations(json: &[u8], target: &str) -> Result<(), String> {
    let bundle: ClientMigrations =
        serde_json::from_slice(json).map_err(|error| format!("decode migrations: {error}"))?;
    check_decoded_client_migrations(bundle, parse_schema_hash(target)?)
}

/// [`check_client_migrations`] for a decoded bundle.
pub(super) fn check_decoded_client_migrations(
    bundle: ClientMigrations,
    target: SchemaHash,
) -> Result<(), String> {
    let mut schemas = Vec::new();
    let mut by_hash = std::collections::HashMap::new();
    for entry in &bundle.schemas {
        let hash = parse_schema_hash(&entry.hash)?;
        // As a deployment does: a schema must be the one its hash names.
        let actual = SchemaHash::compute(&entry.schema);
        if actual != hash {
            return Err(super::DeploymentError::SchemaHashMismatch {
                claimed: hash,
                actual,
            }
            .to_string());
        }
        schemas.push((hash, entry.schema.clone()));
        by_hash.insert(hash, &entry.schema);
    }
    let mut migrations = Vec::new();
    for migration in bundle.migrations {
        let (from, to) = (
            parse_schema_hash(&migration.from_hash)?,
            parse_schema_hash(&migration.to_hash)?,
        );
        let (Some(source), Some(target)) = (by_hash.get(&from), by_hash.get(&to)) else {
            return Err(format!(
                "migrations: {} -> {} names a schema the bundle lacks",
                migration.from_hash, migration.to_hash
            ));
        };
        migrations.push(lower_migration(migration, source, target)?);
    }
    // Where each migration sits is the deployment's to judge: the store's
    // catalogue may hold the versions that connect these. Each migration's
    // own checks need only its two schemas.
    let schemas = schemas
        .into_iter()
        .map(|(hash, schema)| (hash.0, super::structural(schema)))
        .collect::<std::collections::BTreeMap<_, _>>();
    if !schemas.contains_key(&target.0) {
        return Err(format!("migrations: no schema {target} to check against"));
    }
    let compiled = schemas
        .iter()
        .map(|(hash, schema)| {
            crate::schema::JazzSchema::new(schema)
                .map(|schema| (*hash, super::SchemaVersion::new(schema)))
                .map_err(|error| format!("invalid schema {}: {error}", SchemaHash(*hash)))
        })
        .collect::<Result<std::collections::BTreeMap<_, _>, _>>()?;
    let mut edges = std::collections::BTreeMap::new();
    for lens in migrations {
        let edge = (lens.source_hash.0, lens.target_hash.0);
        // Two migrations between the same versions must be one.
        if let Some(previous) = edges.get(&edge)
            && *previous != lens
        {
            return Err(super::DeploymentError::ConflictingMigration {
                from: lens.source_hash,
                to: lens.target_hash,
            }
            .to_string());
        }
        edges.insert(edge, lens);
    }
    let check = || -> Result<(), super::DeploymentError> {
        super::check_lenses(&schemas, &compiled, &edges)?;
        // Paths between two versions must agree whatever else the store
        // holds; whether the history is one is the deploy's to judge.
        let order = super::topological_order(&schemas, &edges)?;
        super::validate_parallel_paths(&order, &schemas, &edges)
    };
    check().map_err(|error| error.to_string())
}

/// The bundle in `migrations` (JSON, see [`client_migrations`]) lowered for
/// a store; none ships nothing.
pub fn lowered_client_migrations(
    migrations: Option<&[u8]>,
) -> Result<crate::db::Migrations, String> {
    match migrations {
        None => Ok(crate::db::Migrations::default()),
        Some(json) => {
            let (schemas, lenses) = client_migrations(json)?;
            Ok(crate::db::Migrations { schemas, lenses })
        }
    }
}

/// What the app's tooling computed for its current version
/// ([`crate::db::CurrentVersion`]), beside the migrations it came from.
#[derive(Serialize, Deserialize)]
struct ShippedCurrentVersion {
    /// [`migrations_digest`] of those migrations.
    of: String,
    #[serde(flatten)]
    version: crate::db::CurrentVersion,
}

/// Names the versions and migrations of a bundle, by each schema's content
/// hash and each migration's steps, in order.
fn migrations_digest<'a>(
    schemas: impl Iterator<Item = &'a str>,
    migrations: &[PublishMigrationRequest],
) -> String {
    let mut hasher = jazz_types::sha256::Hasher::new();
    for hash in schemas {
        hasher.update(hash.as_bytes());
        hasher.update(b"\n");
    }
    let steps = serde_json::to_vec(migrations).expect("migrations serialize");
    hasher.update(&steps);
    hasher.finalize().to_hex().to_string()
}

/// The `currentVersion` a bundle ships, if it was computed from this very
/// bundle by a build that means the same by it. Otherwise the client opens
/// along the migrations.
fn shipped_current_version(json: &[u8]) -> Result<Option<crate::db::CurrentVersion>, String> {
    #[derive(Deserialize)]
    struct Hash<'a> {
        #[serde(borrow)]
        hash: std::borrow::Cow<'a, str>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Shipped<'a> {
        #[serde(borrow)]
        schemas: Vec<Hash<'a>>,
        migrations: Vec<PublishMigrationRequest>,
        #[serde(default)]
        current_version: Option<serde_json::Value>,
    }
    let shipped: Shipped =
        serde_json::from_slice(json).map_err(|error| format!("decode migrations: {error}"))?;
    let digest = || {
        migrations_digest(
            shipped.schemas.iter().map(|s| &*s.hash),
            &shipped.migrations,
        )
    };
    Ok(shipped
        .current_version
        .and_then(|value| serde_json::from_value::<ShippedCurrentVersion>(value).ok())
        .filter(|current| current.of == digest())
        .map(|current| current.version))
}

/// The `currentVersion` to ship beside `bundle`, whose current version is
/// `current` (a schema hash).
pub fn current_version(
    bundle: &ClientMigrations,
    current: &str,
) -> Result<serde_json::Value, String> {
    let at = bundle
        .schemas
        .iter()
        .position(|schema| schema.hash == current)
        .ok_or("the current schema is not among the app's versions")?;
    let of = migrations_digest(
        bundle.schemas.iter().map(|s| s.hash.as_str()),
        &bundle.migrations,
    );
    let json = serde_json::to_vec(bundle).map_err(|error| error.to_string())?;
    let migrations = lowered_client_migrations(Some(&json))?;
    let schema = migrations.schemas[at].clone();
    let version = crate::db::block_on(crate::db::current_version(&schema, &migrations))
        .map_err(|error| error.to_string())?;
    serde_json::to_value(ShippedCurrentVersion { of, version }).map_err(|error| error.to_string())
}

/// `config` shipping the bundle in `migrations` (JSON, see
/// [`client_migrations`]), as a binding's open configuration carries it.
pub fn with_client_migrations(
    config: crate::db::DbConfig,
    migrations: Option<&[u8]>,
) -> Result<crate::db::DbConfig, String> {
    match migrations {
        None => Ok(config),
        Some(json) => {
            let Some(current) = shipped_current_version(json)? else {
                let (schemas, lenses) = client_migrations(json)?;
                return Ok(config.with_migrations(schemas, lenses));
            };
            let json = json.to_vec();
            Ok(config
                .with_current_version(current)
                .with_later_migrations(move || lowered_client_migrations(Some(&json))))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::LensOp as CoreLensOp;
    use crate::tools::public_schema::{SchemaBuilder, TableSchema};

    fn todos(title: &str) -> Schema {
        SchemaBuilder::new()
            .table(TableSchema::builder("todos").column(title, ColumnType::Text))
            .build()
    }

    fn bundle(v1: &Schema, v2: &Schema, v1_hash: String) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "schemas": [
                {"hash": v1_hash, "schema": v1},
                {"hash": SchemaHash::compute(v2).to_string(), "schema": v2},
            ],
            "migrations": [{
                "fromHash": SchemaHash::compute(v1).to_string(),
                "toHash": SchemaHash::compute(v2).to_string(),
                "forward": [{
                    "table": "todos",
                    "operations": [{"type": "rename", "column": "title", "value": "name"}],
                }],
            }],
        }))
        .unwrap()
    }

    #[test]
    fn a_bundle_lowers_to_the_runtime_lenses_the_authority_admits() {
        let (v1, v2) = (todos("title"), todos("name"));
        let (schemas, lenses) =
            client_migrations(&bundle(&v1, &v2, SchemaHash::compute(&v1).to_string())).unwrap();
        assert_eq!(
            schemas.iter().map(|s| s.version_id()).collect::<Vec<_>>(),
            [
                JazzSchema::new(&v1).unwrap().version_id(),
                JazzSchema::new(&v2).unwrap().version_id()
            ]
        );
        let [lens] = lenses.as_slice() else {
            panic!("{lenses:?}")
        };
        assert_eq!(lens.source, schemas[0].version_id());
        assert_eq!(lens.target, schemas[1].version_id());
        assert!(
            lens.table_lenses[0].ops.iter().any(|op| matches!(
                op,
                CoreLensOp::RenameColumn { from, to } if from == "title" && to == "name"
            )),
            "{lens:?}"
        );
    }

    #[test]
    fn a_schema_whose_hash_is_wrong_is_refused() {
        let (v1, v2) = (todos("title"), todos("name"));
        let error =
            client_migrations(&bundle(&v1, &v2, SchemaHash::compute(&v2).to_string())).unwrap_err();
        assert!(error.contains("content hash"), "{error}");
    }

    /// Alice's app renamed `todos.title` to `name`. Her client opens the
    /// current version alone by data computed from these very migrations.
    /// Data that is missing, was computed from other migrations (she forgot
    /// to regenerate, or merged two branches' files), for another version, or
    /// by a build meaning something else by it is not used: she opens along
    /// the migrations, and either way reads `name` where the server keeps it.
    ///
    /// A unit test: whether a store opened alone is seen by no public call.
    #[test]
    fn a_current_version_computed_from_other_migrations_is_not_used() {
        let rename = |to: &str| {
            let (v1, v2) = (todos("title"), todos(to));
            let (from, to_hash) = (SchemaHash::compute(&v1), SchemaHash::compute(&v2));
            let json = serde_json::json!({
                "schemas": [
                    {"hash": from.to_string(), "schema": v1},
                    {"hash": to_hash.to_string(), "schema": v2},
                ],
                "migrations": [{
                    "fromHash": from.to_string(), "toHash": to_hash.to_string(),
                    "forward": [{"table": "todos", "operations": [
                        {"type": "rename", "column": "title", "value": to}]}],
                }],
            });
            let bundle: ClientMigrations = serde_json::from_value(json.clone()).unwrap();
            let current = current_version(&bundle, &to_hash.to_string()).unwrap();
            (json, current, v2)
        };
        let (bundle, fitting, schema) = rename("name");
        let (_, others, _) = rename("label");
        let with = |key: &str, value: serde_json::Value| {
            let mut changed = fitting.clone();
            changed[key] = value;
            changed
        };
        let first = SchemaHash::compute(&todos("title")).to_string();
        let parsed: ClientMigrations = serde_json::from_value(bundle.clone()).unwrap();
        let of_first = current_version(&parsed, &first).unwrap();
        let mut dropped = bundle.clone();
        dropped["migrations"] = serde_json::json!([]);
        let cases = [
            ("fits", &bundle, Some(fitting.clone()), true),
            ("missing", &bundle, None, false),
            ("another branch's", &bundle, Some(others), false),
            ("another version's", &bundle, Some(of_first), false),
            (
                "another format",
                &bundle,
                Some(with("format", 2.into())),
                false,
            ),
            (
                "unreadable",
                &bundle,
                Some(with("lineage", "?".into())),
                false,
            ),
            ("the wrong shape", &bundle, Some("?".into()), false),
            (
                "a migration gone since",
                &dropped,
                Some(fitting.clone()),
                false,
            ),
        ];
        for (label, bundle, current, alone) in cases {
            let mut json = bundle.clone();
            if let Some(current) = current {
                json["currentVersion"] = current;
            }
            let schema = JazzSchema::new(&schema).unwrap();
            let identity = crate::db::DbIdentity {
                node: crate::ids::NodeUuid::from_bytes([1; 16]),
                author: crate::ids::AuthorSubject::SYSTEM,
            };
            let config = with_client_migrations(
                crate::db::DbConfig::new(schema, identity),
                Some(&serde_json::to_vec(&json).unwrap()),
            )
            .unwrap();
            let db = crate::db::block_on(crate::db::Db::open(config));
            let db = db.unwrap_or_else(|error| panic!("{label}: {error}"));
            assert_eq!(
                db.skipped_versions_for_test(),
                usize::from(alone),
                "{label}"
            );
        }
    }
}
