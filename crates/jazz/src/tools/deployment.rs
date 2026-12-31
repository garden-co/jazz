//! Read-only preparation for a complete deployment. Callers must prepare against
//! current stored state under the same serialization boundary as the eventual
//! commit. A prepared value is not a concurrency token or a publication receipt.

pub mod artifact;
mod compatible;
pub use compatible::{compatible_form, schemas_are_compatible};
mod migration_validation;
pub mod published;
mod runtime;
pub use runtime::prepare_catalogue_change;

use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::protocol::SchemaVersion;
use crate::schema::JazzSchema;
use crate::tools::public_schema::{
    HistoryRetention, Schema, SchemaHash, TableName, TablePolicies, Value,
};
use crate::tools::schema_lens::{Lens, LensOp, runtime::compile_lens};
use artifact::system_tables::{FragmentVersion, fragment_version};
use migration_validation::{validate_lineage_table_partition, validate_migration_lens_between};

type Hash = [u8; 32];
type Edge = (Hash, Hash);

/// A consistent view of the authority catalogue, or an empty offline catalogue.
#[derive(Debug, Default)]
pub struct DeploymentCatalogue {
    pub schemas: Vec<Schema>,
    pub migrations: Vec<Lens>,
    /// The schemas the store admitted, oldest first. The newest that has
    /// a table decides how much of its history the store keeps
    /// (SPEC 4 §4.9).
    pub admitted_schema_hashes: Vec<SchemaHash>,
}

/// Missing artifacts plus the requested target and its complete permission set.
/// Empty permissions explicitly deny all access; embedded schema policies are ignored.
#[derive(Debug)]
pub struct DeploymentRequest {
    pub target_schema_hash: SchemaHash,
    pub schemas: Vec<(SchemaHash, Schema)>,
    pub migrations: Vec<Lens>,
    pub permissions: HashMap<TableName, TablePolicies>,
    /// Confirms switching tables of the active schema to latest-only history
    /// (SPEC 4 §4.9), which drops their past versions for good.
    pub allow_dropping_history: bool,
}

/// Validated combined history, ordered so parents precede children. This does not
/// allocate physical identities, persist artifacts, or activate a schema.
#[derive(Debug)]
pub struct PreparedDeployment {
    schemas: Vec<Schema>,
    migrations: Vec<Lens>,
    active_schema: JazzSchema,
}

impl PreparedDeployment {
    pub fn schemas(&self) -> &[Schema] {
        &self.schemas
    }
    pub fn migrations(&self) -> &[Lens] {
        &self.migrations
    }
    pub fn active_schema(&self) -> &JazzSchema {
        &self.active_schema
    }
}

/// Stable error categories and schema paths for the future HTTP/binding adapters.
/// These are in-memory types, not a storage or wire encoding.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DeploymentError {
    #[error("schema {claimed} does not match its content hash {actual}")]
    SchemaHashMismatch {
        claimed: SchemaHash,
        actual: SchemaHash,
    },
    #[error("missing schema {schema}")]
    MissingSchema { schema: SchemaHash },
    #[error("invalid schema {schema}: {reason}")]
    InvalidSchema { schema: SchemaHash, reason: String },
    #[error("invalid permissions for {schema}: {reason}")]
    InvalidPermissions { schema: SchemaHash, reason: String },
    #[error("conflicting migrations from {from} to {to}")]
    ConflictingMigration { from: SchemaHash, to: SchemaHash },
    #[error(
        "the migration from {} to {} is deployed with `m.require({{ default: {deployed} }})` for `{column}`, \
         and can't change it to {submitted}: clients already read its nulls as {deployed}. Put the default \
         {deployed} back in that migration, generate and deploy again",
        short_hash(Some(.from)),
        short_hash(Some(.to))
    )]
    ChangedRequireDefault {
        from: SchemaHash,
        to: SchemaHash,
        /// `table.column`, by the names after the migration.
        column: Box<str>,
        /// Both as an app author writes them.
        deployed: Box<str>,
        submitted: Box<str>,
    },
    #[error("invalid migration from {from} to {to}: {reason}")]
    InvalidMigration {
        from: SchemaHash,
        to: SchemaHash,
        reason: String,
    },
    #[error("migration graph contains a cycle; blocked schemas: {}", display_hashes(.schemas, ", "))]
    Cycle { schemas: Vec<SchemaHash> },
    #[error(
        "migration history has disconnected roots: {}. No migration connects these schema versions. \
         Run `npx jazz-tools migrations create --name <name>` to write the missing migration and add it \
         to migrations/index.ts, then deploy again. If one of them is \
         a version your store already runs that migrations/snapshots has no snapshot of, check out \
         that schema.ts and run `npx jazz-tools migrations create` to snapshot it first",
        display_hashes(.roots, ", ")
    )]
    DisconnectedGraph { roots: Vec<SchemaHash> },
    #[error(
        "the migrations from {} to {} disagree along two paths ({} and {}): {difference}. Make the migrations on both paths give the same result",
        short_hash(.first.first()),
        short_hash(.first.last()),
        short_hashes(.first),
        short_hashes(.second)
    )]
    ConflictingPaths {
        first: Vec<SchemaHash>,
        second: Vec<SchemaHash>,
        /// What differs, by table and column.
        difference: String,
    },
    #[error(
        "deploying schema {target} switches {} to latest-only history, which drops each row's past versions at its next write and cannot be undone. Deploy again with `allowDroppingHistory: true` to confirm.",
        display_tables(.tables)
    )]
    DropsHistory {
        target: SchemaHash,
        tables: Vec<TableName>,
    },
    /// The app asks for system policies newer than this server derives:
    /// unsupported, not invalid. Refused whatever the app declares.
    #[error(
        "system policies version {version} is newer than this server supports (up to {newest}): \
         upgrade the server"
    )]
    UnsupportedSystemPolicies { version: u32, newest: u32 },
    /// The app moves to an older system policies version than a bundle
    /// the store already published: an app never moves back.
    #[error(
        "system policies version {version} is older than version {deployed}, which this app has \
         already deployed: an app never moves back to an older version. Deploy with \
         `encryption.systemPolicies` {deployed} (in an app with schema.ts, keep \
         `migrations/system-policies.ts`, which `jazz-tools migrations create` writes)"
    )]
    OlderSystemPolicies { version: u32, deployed: u32 },
}

fn display_tables(tables: &[TableName]) -> String {
    let names = tables
        .iter()
        .map(|table| format!("`{}`", table.as_str()))
        .collect::<Vec<_>>()
        .join(", ");
    match tables.len() {
        1 => format!("table {names}"),
        _ => format!("tables {names}"),
    }
}

/// A schema hash as `migrations/snapshots` names it.
fn short_hash(hash: Option<&SchemaHash>) -> String {
    hash.map(|hash| hash.to_hex()[..12].to_owned())
        .unwrap_or_default()
}

fn short_hashes(hashes: &[SchemaHash]) -> String {
    hashes
        .iter()
        .map(|hash| short_hash(Some(hash)))
        .collect::<Vec<_>>()
        .join(" -> ")
}

/// A default as an app author writes it.
fn value_text(value: &Value) -> String {
    match value {
        Value::Text(text) => serde_json::to_string(text).unwrap_or_default(),
        Value::Integer(n) => n.to_string(),
        Value::BigInt(n) => n.to_string(),
        Value::Double(n) => n.to_string(),
        Value::Boolean(b) => b.to_string(),
        Value::Null => "null".into(),
        other => serde_json::to_string(other).unwrap_or_else(|_| "a value".into()),
    }
}

/// The first column two migrations between the same versions both require,
/// with different defaults.
fn changed_require_default(deployed: &Lens, submitted: &Lens) -> Option<DeploymentError> {
    let default_of = |lens: &Lens, table: &str, column: &str| {
        lens.forward.ops.iter().find_map(|op| match op {
            LensOp::RequireColumn {
                table: t,
                column: c,
                default,
                ..
            } if t == table && c == column => Some(default.clone()),
            _ => None,
        })
    };
    submitted.forward.ops.iter().find_map(|op| {
        let LensOp::RequireColumn {
            table,
            column,
            default,
            ..
        } = op
        else {
            return None;
        };
        let before = default_of(deployed, table, column)?;
        (before != *default).then(|| DeploymentError::ChangedRequireDefault {
            from: submitted.source_hash,
            to: submitted.target_hash,
            column: format!("{table}.{column}").into(),
            deployed: value_text(&before).into(),
            submitted: value_text(default).into(),
        })
    })
}

/// Where two projections of one schema first differ, by table and column.
fn projection_difference(first: &Projection, second: &Projection) -> String {
    let describe = |origin: Option<&ColumnOrigin>| match origin {
        Some(ColumnOrigin::Source(column)) => format!("keeps column `{column}`"),
        Some(ColumnOrigin::Default(value)) => format!("adds it with default {}", value_text(value)),
        Some(ColumnOrigin::NewTable) => "adds it with a new table".into(),
        None => "has no such column".into(),
    };
    let tables: BTreeSet<&String> = first.keys().chain(second.keys()).collect();
    for table in tables {
        let (Some(a), Some(b)) = (first.get(table), second.get(table)) else {
            return format!("table `{table}` exists along only one of them");
        };
        if a.source != b.source {
            let source = |source: &Option<String>| match source {
                Some(name) => format!("keeps table `{name}`"),
                None => "adds it".into(),
            };
            return format!(
                "for table `{table}`, one path {} and the other {}",
                source(&a.source),
                source(&b.source)
            );
        }
        let columns: BTreeSet<&String> = a.columns.keys().chain(b.columns.keys()).collect();
        for column in columns {
            let (x, y) = (a.columns.get(column), b.columns.get(column));
            if x != y {
                return format!(
                    "for `{table}.{column}`, one path {} and the other {}",
                    describe(x),
                    describe(y)
                );
            }
        }
    }
    "they give different results".into()
}

fn display_hashes(hashes: &[SchemaHash], separator: &str) -> String {
    hashes
        .iter()
        .map(SchemaHash::to_hex)
        .collect::<Vec<_>>()
        .join(separator)
}

fn structural(mut schema: Schema) -> Schema {
    for table in schema.values_mut() {
        table.policies = TablePolicies::default();
    }
    schema
}

/// Only Jazz's fragment upgrade may write a system-table lens. Group by
/// table because operations on unrelated tables may arrive in either order.
fn check_system_table_lenses(
    migrations: &[Lens],
    schemas: &BTreeMap<Hash, Schema>,
    versions: &BTreeMap<Hash, Option<FragmentVersion>>,
) -> Result<(), DeploymentError> {
    fn touched(op: &LensOp) -> Option<&str> {
        use artifact::system_tables::is_system_table;
        let table = match op {
            LensOp::RenameTable { old_name, .. } if is_system_table(old_name) => old_name,
            LensOp::RenameTable { new_name, .. } => new_name,
            LensOp::AddTable { table, .. }
            | LensOp::RemoveTable { table, .. }
            | LensOp::AddColumn { table, .. }
            | LensOp::RemoveColumn { table, .. }
            | LensOp::RenameColumn { table, .. }
            | LensOp::RequireColumn { table, .. }
            | LensOp::RelaxColumn { table, .. } => table,
        };
        is_system_table(table).then_some(table)
    }
    for lens in migrations {
        let from = lens.source_hash;
        let to = lens.target_hash;
        let source = *versions
            .get(&from.0)
            .ok_or(DeploymentError::MissingSchema { schema: from })?;
        let target = *versions
            .get(&to.0)
            .ok_or(DeploymentError::MissingSchema { schema: to })?;
        let invalid = |reason| DeploymentError::InvalidMigration { from, to, reason };
        // The carry check below diagnoses dropping the entire fragment.
        if source.is_some()
            && target.is_none()
            && lens
                .forward
                .ops
                .iter()
                .filter(|op| touched(op).is_some())
                .all(|op| matches!(op, LensOp::RemoveTable { .. }))
        {
            continue;
        }
        // A target that drops `__e2ee_merge_resolutions` is a downgrade too.
        if target.is_some() && !artifact::system_tables::keeps(source, target) {
            return Err(invalid(
                "a migration cannot downgrade Jazz's system tables".into(),
            ));
        }
        let mut actual: Vec<_> = lens
            .forward
            .ops
            .iter()
            .filter_map(|op| touched(op).map(|name| (name, op)))
            .collect();
        let steps = artifact::system_tables::upgrade_lenses(source, target);
        if actual.is_empty() && steps.is_empty() {
            continue;
        }
        actual.sort_by_key(|(name, _)| *name);
        let expected = published::lower_migration(
            published::PublishMigrationRequest {
                from_hash: from.to_string(),
                to_hash: to.to_string(),
                forward: steps,
            },
            &schemas[&from.0],
            &schemas[&to.0],
        )
        .map_err(invalid)?;
        if actual.iter().map(|(_, op)| *op).ne(&expected.forward.ops) {
            return Err(invalid("a migration may not change Jazz's system tables except by their defined upgrade steps".into()));
        }
    }
    Ok(())
}

/// Once any version of an app carries Jazz's system tables, every later
/// version carries them too: a version without them that follows one with
/// them would strand the system rows written under the earlier version (a
/// version that brings them back stores them as new tables), so a migration
/// from a version that has them to one that lacks them is refused. Returns
/// the versions that follow one with them, which keep them even when they
/// declare no encryption, each with the versions it follows directly.
fn check_system_tables_carried<'a>(
    schemas: &BTreeMap<Hash, Schema>,
    migrations: impl Iterator<Item = &'a Lens>,
) -> Result<BTreeMap<Hash, Vec<Hash>>, DeploymentError> {
    let has = |hash: &SchemaHash| schemas.get(&hash.0).map(artifact::has_system_tables);
    let mut follows: BTreeMap<Hash, Vec<Hash>> = BTreeMap::new();
    for lens in migrations {
        if has(&lens.source_hash) != Some(true) {
            continue;
        }
        if has(&lens.target_hash) == Some(false) {
            return Err(DeploymentError::InvalidMigration {
                from: lens.source_hash,
                to: lens.target_hash,
                reason:
                    "the source version has Jazz's system tables and the target lacks them: once a \
                         version carries them, every later version does, so that the system rows \
                         written under earlier versions stay readable"
                        .to_owned(),
            });
        }
        follows
            .entry(lens.target_hash.0)
            .or_default()
            .push(lens.source_hash.0);
    }
    Ok(follows)
}

/// A version new to the catalogue that lacks the system tables is refused
/// when a stored version has them, whatever lens it hangs on and whatever
/// the deploy says about dropping history: it comes after the stored one in
/// time, so it would strand the system rows written under it.
///
/// A version without them may still come before one that has them, but
/// only the stored catalogue can say so: a lens the deploy brings proves
/// nothing (it could lead a later version back to a stored one that has
/// them), and the stored lenses join stored versions only, never one new to
/// the catalogue. So every new version must have them. The target also
/// needs them: rolling back to a version without them would put application
/// code from before encryption in front of encrypted data.
fn check_deployment_keeps_system_tables(
    stored: &DeploymentCatalogue,
    submitted: &[SchemaHash],
    versions: &BTreeMap<Hash, Option<FragmentVersion>>,
    target: SchemaHash,
) -> Result<(), DeploymentError> {
    let stored_hashes: BTreeSet<Hash> = stored
        .schemas
        .iter()
        .map(|s| SchemaHash::compute(s).0)
        .collect();
    let stored_versions: Vec<FragmentVersion> = stored_hashes
        .iter()
        .filter_map(|hash| versions[hash])
        .collect();
    let any_stored = !stored_versions.is_empty();
    let stored_merges = stored_versions.iter().any(|version| version.merges());
    // A new version keeps `__e2ee_merge_resolutions` once a stored one has
    // it, as it keeps the fragment.
    for hash in submitted
        .iter()
        .filter(|hash| !stored_hashes.contains(&hash.0))
    {
        if stored_merges && versions[&hash.0].is_some_and(|version| !version.merges()) {
            return Err(DeploymentError::InvalidSchema {
                schema: *hash,
                reason: format!(
                    "a stored version has {} and this one lacks it: once a version carries \
                     Jazz's system tables, every later version does",
                    artifact::system_tables::MERGE_RESOLUTIONS
                ),
            });
        }
    }
    // The target may already exist in the catalogue, including on rollback.
    // A version is older when the target does not reach it: an older
    // fragment, or one without a merge table another version has.
    if versions[&target.0].is_some()
        && versions
            .values()
            .any(|v| v.is_some() && !artifact::system_tables::keeps(*v, versions[&target.0]))
    {
        return Err(DeploymentError::InvalidSchema {
            schema: target,
            reason: "cannot roll back to an older version of Jazz's system tables".into(),
        });
    }
    for hash in submitted {
        if stored_hashes.contains(&hash.0) {
            continue;
        }
        if !any_stored || versions[&hash.0].is_some() {
            continue;
        }
        return Err(DeploymentError::InvalidSchema {
            schema: *hash,
            reason: "a stored version has Jazz's system tables and this one lacks them: once a \
                     version carries them, every later version does, so that the system rows \
                     written under earlier versions stay readable"
                .to_owned(),
        });
    }
    if any_stored && versions[&target.0].is_none() {
        return Err(DeploymentError::InvalidSchema {
            schema: target,
            reason: "cannot roll back to a version without Jazz's E2EE system tables: \
                     a stored version has them, and application code from before encryption \
                     cannot serve encrypted data"
                .to_owned(),
        });
    }
    Ok(())
}

fn check_system_table_permissions(request: &DeploymentRequest) -> Result<(), DeploymentError> {
    if let Some(table) = request
        .permissions
        .keys()
        .find(|table| artifact::system_tables::is_system_table(table.as_str()))
    {
        return Err(DeploymentError::InvalidPermissions {
            schema: request.target_schema_hash,
            reason: format!(
                "{table} is one of Jazz's system tables, whose policies Jazz derives; the app's \
                 permissions may not name it"
            ),
        });
    }
    Ok(())
}

/// Validate stored + submitted history without performing any I/O or mutation.
pub fn prepare_deployment(
    stored: &DeploymentCatalogue,
    request: DeploymentRequest,
) -> Result<PreparedDeployment, DeploymentError> {
    prepare(stored, request, None).map(|(prepared, _)| prepared)
}

/// [`prepare_deployment`] of an app with encryption declarations (every
/// schema version's entries and the settings, E2EE protocol §1.5): each
/// version that declares encryption has exactly Jazz's system tables and
/// entries that fit it, and the target's space tables take their read
/// rule from the members table. The target's permissions gain the
/// policies Jazz derives for its system tables. Also gives the deploy's
/// warnings about what it can see. The server deploys through it whether
/// or not the app declares encryption.
pub fn prepare_encrypted_deployment(
    stored: &DeploymentCatalogue,
    request: DeploymentRequest,
    encryption: &artifact::DeclaredEncryption,
) -> Result<(PreparedDeployment, Vec<String>), DeploymentError> {
    check_system_table_permissions(&request)?;
    prepare(stored, request, Some(encryption))
}

/// [`prepare_deployment`], with the encryption checks when `encryption`
/// is given.
fn prepare(
    stored: &DeploymentCatalogue,
    mut request: DeploymentRequest,
    encryption: Option<&artifact::DeclaredEncryption>,
) -> Result<(PreparedDeployment, Vec<String>), DeploymentError> {
    if let Some(encryption) = encryption {
        check_system_policies_setting(encryption, request.target_schema_hash)?;
    }
    let mut schemas = BTreeMap::new();
    for schema in &stored.schemas {
        schemas.insert(SchemaHash::compute(schema).0, structural(schema.clone()));
    }
    let submitted: Vec<SchemaHash> = request.schemas.iter().map(|(hash, _)| *hash).collect();
    for (claimed, schema) in std::mem::take(&mut request.schemas) {
        let actual = SchemaHash::compute(&schema);
        if actual != claimed {
            return Err(DeploymentError::SchemaHashMismatch { claimed, actual });
        }
        schemas.insert(actual.0, structural(schema));
    }
    // A column pinned to a merge-function version this build doesn't merge
    // with is refused, wherever the schema came from.
    for (hash, schema) in &schemas {
        for (table_name, table) in schema.iter() {
            for column in &table.columns.columns {
                crate::tools::public_schema::check_supported_merge_fn(column).map_err(
                    |reason| DeploymentError::InvalidSchema {
                        schema: SchemaHash(*hash),
                        reason: format!("{table_name}.{reason}"),
                    },
                )?;
            }
        }
    }
    if !schemas.contains_key(&request.target_schema_hash.0) {
        return Err(DeploymentError::MissingSchema {
            schema: request.target_schema_hash,
        });
    }
    let versions: BTreeMap<_, _> = schemas
        .iter()
        .map(|(hash, schema)| {
            fragment_version(schema)
                .map(|v| (*hash, v))
                .map_err(|reason| DeploymentError::InvalidSchema {
                    schema: SchemaHash(*hash),
                    reason,
                })
        })
        .collect::<Result<_, _>>()?;
    check_system_table_lenses(&request.migrations, &schemas, &versions)?;
    let follows = check_system_tables_carried(
        &schemas,
        stored.migrations.iter().chain(&request.migrations),
    )?;
    check_deployment_keeps_system_tables(
        stored,
        &submitted,
        &versions,
        request.target_schema_hash,
    )?;
    let warnings = match encryption {
        Some(encryption) => check_encryption(
            &schemas,
            &submitted,
            &mut request,
            encryption,
            &follows,
            &versions,
        )?,
        None => Vec::new(),
    };
    if !request.allow_dropping_history {
        let deployed: Vec<&Schema> = stored
            .admitted_schema_hashes
            .iter()
            .filter_map(|hash| schemas.get(&hash.0))
            .collect();
        let tables = drops_history(&deployed, &schemas[&request.target_schema_hash.0]);
        if !tables.is_empty() {
            return Err(DeploymentError::DropsHistory {
                target: request.target_schema_hash,
                tables,
            });
        }
    }
    let compiled = schemas
        .iter()
        .map(|(hash, schema)| {
            JazzSchema::new(schema)
                .map(|schema| (*hash, SchemaVersion::new(schema)))
                .map_err(|error| DeploymentError::InvalidSchema {
                    schema: SchemaHash(*hash),
                    reason: error.to_string(),
                })
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    let mut migrations: BTreeMap<Edge, Lens> = BTreeMap::new();
    for lens in stored.migrations.iter().chain(&request.migrations) {
        for hash in [lens.source_hash, lens.target_hash] {
            if !schemas.contains_key(&hash.0) {
                return Err(DeploymentError::MissingSchema { schema: hash });
            }
        }
        let edge = (lens.source_hash.0, lens.target_hash.0);
        if let Some(previous) = migrations.get(&edge) {
            if previous.forward.ops != lens.forward.ops
                || previous.backward.ops != lens.backward.ops
                || previous.forward.draft_ops != lens.forward.draft_ops
                || previous.backward.draft_ops != lens.backward.draft_ops
            {
                return Err(changed_require_default(previous, lens).unwrap_or(
                    DeploymentError::ConflictingMigration {
                        from: lens.source_hash,
                        to: lens.target_hash,
                    },
                ));
            }
        } else {
            migrations.insert(edge, lens.clone());
        }
    }
    let representatives = compatible::connect_compatible_schemas(
        stored,
        &schemas,
        &compiled,
        &mut migrations,
        request.target_schema_hash.0,
    )?;
    let order = topological_order(&schemas, &migrations)?;
    compatible::validate_compatible_graph(&schemas, &migrations, &representatives)?;
    check_lenses(&schemas, &compiled, &migrations)?;
    validate_parallel_paths(&order, &schemas, &migrations)?;
    let mut target = schemas[&request.target_schema_hash.0].clone();
    for (name, policies) in request.permissions {
        let table = target
            .get_mut(&name)
            .ok_or_else(|| DeploymentError::InvalidPermissions {
                schema: request.target_schema_hash,
                reason: format!("unknown table {name}"),
            })?;
        table.policies = policies;
    }
    // What a deployment may not introduce, though a store already holding
    // it still opens (see `check_deployable_policies`).
    jazz_model::model::public_schema_convert::check_deployable_policies(&target).map_err(
        |error| DeploymentError::InvalidPermissions {
            schema: request.target_schema_hash,
            reason: error.to_string(),
        },
    )?;
    // Declared JSON Schemas the browser runtime would refuse (see
    // `json_schema_support`); a store already holding one still opens.
    jazz_model::model::public_schema_convert::check_deployable_json_schemas(&target).map_err(
        |error| DeploymentError::InvalidSchema {
            schema: request.target_schema_hash,
            reason: error.to_string(),
        },
    )?;
    let active_schema =
        JazzSchema::new(&target).map_err(|error| DeploymentError::InvalidPermissions {
            schema: request.target_schema_hash,
            reason: error.to_string(),
        })?;
    let rank = order
        .iter()
        .enumerate()
        .map(|(i, hash)| (*hash, i))
        .collect::<BTreeMap<_, _>>();
    let mut migrations = migrations.into_values().collect::<Vec<_>>();
    migrations.sort_by_key(|lens| (rank[&lens.target_hash.0], rank[&lens.source_hash.0]));
    Ok((
        PreparedDeployment {
            schemas: order
                .into_iter()
                .map(|hash| schemas.remove(&hash).unwrap())
                .collect(),
            migrations,
            active_schema,
        },
        warnings,
    ))
}

/// Refuses `prepared` when it publishes a new bundle on an older system
/// policies version than one of the bundles the store has `published`
/// (each with its id): an app never moves back, so a member's deletes
/// allowed under the later version are never refused again by its
/// clients' older rules. Republishing a bundle the store has is allowed: a
/// backend still on the earlier version restarts beside one on the later.
pub fn check_system_policies_not_lowered<'a>(
    published: impl IntoIterator<
        Item = (
            crate::catalogue::BundleId,
            &'a crate::catalogue::Permissions,
        ),
    >,
    prepared: &PreparedDeployment,
) -> Result<(), DeploymentError> {
    use artifact::system_tables::bundled_system_policies;
    let source = prepared.active_schema().public_schema();
    let permissions: crate::catalogue::Permissions = source
        .iter()
        .filter(|(_, table)| table.policies != TablePolicies::default())
        .map(|(name, table)| (*name, table.policies.clone()))
        .collect();
    let Some(version) = bundled_system_policies(&permissions) else {
        return Ok(());
    };
    let hash = SchemaHash::compute(source);
    let id = crate::catalogue::bundle_id(&hash, &permissions).map_err(|error| {
        DeploymentError::InvalidPermissions {
            schema: hash,
            reason: error.to_string(),
        }
    })?;
    let mut deployed = None;
    for (known, policies) in published {
        if known == id {
            return Ok(());
        }
        deployed = deployed.max(bundled_system_policies(policies));
    }
    match deployed {
        Some(deployed) if deployed > version => {
            Err(DeploymentError::OlderSystemPolicies { version, deployed })
        }
        _ => Ok(()),
    }
}

/// The app's `encryption.systemPolicies`, before anything else: a version
/// newer than this server derives is unsupported whatever the app declares,
/// and one other than the first is refused for an app with no encrypted
/// table, which has no system tables for it to apply to.
fn check_system_policies_setting(
    encryption: &artifact::DeclaredEncryption,
    target: SchemaHash,
) -> Result<(), DeploymentError> {
    let version = encryption.settings.system_policies;
    let invalid = |reason: String| DeploymentError::InvalidSchema {
        schema: target,
        reason: format!("encryption: {reason}"),
    };
    if version == 0 {
        return Err(invalid(
            "systemPolicies must be a positive integer".to_owned(),
        ));
    }
    artifact::system_tables::supports_system_policies(version).map_err(|unsupported| {
        DeploymentError::UnsupportedSystemPolicies {
            version,
            newest: unsupported.newest,
        }
    })?;
    if version != crate::tools::public_schema::EncryptionSettings::default().system_policies
        && !encryption.declares_encrypted_tables()
    {
        return Err(invalid(format!(
            "systemPolicies {version} applies to Jazz's system tables, which an app without \
             encrypted tables doesn't have: leave it out"
        )));
    }
    Ok(())
}

/// The encryption checks of [`prepare_encrypted_deployment`], on the
/// stored and submitted schemas, merging the system tables' derived
/// policies into the request's permissions. The warnings it can give.
fn check_encryption(
    schemas: &BTreeMap<Hash, Schema>,
    submitted: &[SchemaHash],
    request: &mut DeploymentRequest,
    encryption: &artifact::DeclaredEncryption,
    follows: &BTreeMap<Hash, Vec<Hash>>,
    fragments: &BTreeMap<Hash, Option<FragmentVersion>>,
) -> Result<Vec<String>, DeploymentError> {
    use artifact::encryption as declared;
    let target = request.target_schema_hash;
    let invalid = |schema: SchemaHash, reason: String| DeploymentError::InvalidSchema {
        schema,
        reason: format!("encryption: {reason}"),
    };
    let mut versions = Vec::new();
    for hex in encryption.versions.keys() {
        match SchemaHash::from_hex(hex).filter(|hash| schemas.contains_key(&hash.0)) {
            Some(hash) => versions.push(hash),
            None => {
                return Err(invalid(
                    target,
                    format!("the declarations name schema {hex}, which the deployment lacks"),
                ));
            }
        }
    }
    // Every version the deployment touches: what it submits or declares,
    // its target, and both ends of each migration, so a stored version
    // left out of the body is judged too.
    let ends: Vec<SchemaHash> = request
        .migrations
        .iter()
        .flat_map(|lens| [lens.source_hash, lens.target_hash])
        .collect();
    for hash in submitted
        .iter()
        .chain(&versions)
        .chain([&target])
        .chain(&ends)
    {
        let schema = schemas
            .get(&hash.0)
            .ok_or(DeploymentError::MissingSchema { schema: *hash })?;
        let has_fragment = fragments[&hash.0].is_some();
        let follows_merges = follows.get(&hash.0).is_some_and(|sources| {
            sources
                .iter()
                .any(|source| fragments[source].is_some_and(FragmentVersion::merges))
        });
        artifact::check_declared_version(
            schema,
            *hash,
            target,
            encryption,
            has_fragment,
            follows.contains_key(&hash.0),
            follows_merges,
            || {
                if has_fragment {
                    "the schema has Jazz's system tables but declares no encryption".to_owned()
                } else {
                    "the schema declares encryption but lacks Jazz's system tables".to_owned()
                }
            },
        )
        .map_err(|reason| invalid(*hash, reason))?;
    }
    let permissions: crate::catalogue::Permissions = request
        .permissions
        .iter()
        .map(|(table, policies)| (*table, policies.clone()))
        .collect();
    let refused = |reason: String| DeploymentError::InvalidPermissions {
        schema: target,
        reason,
    };
    for (table, policies) in &permissions {
        for (_, clause) in artifact::policy_clauses(policies) {
            if let Some(system) = [&clause.using, &clause.with_check]
                .into_iter()
                .flatten()
                .find_map(declared::reaches_system_table)
            {
                return Err(refused(format!(
                    "a policy of {table} reaches {system}, one of Jazz's system tables; an app \
                     policy may only test the members table with `exists`"
                )));
            }
        }
    }
    // A target that keeps the system tables without declaring encryption
    // still gets their derived policies, from the declarations of the
    // nearest version before it that has them: its spaces are still there.
    let entries = artifact::nearest_entries(encryption, follows, target)
        .map_err(|reason| invalid(target, reason))?;
    let Some(entries) = entries else {
        if follows.contains_key(&target.0) {
            return Err(invalid(
                target,
                "the schema keeps Jazz's system tables, but no ancestor has declarations in \
                 this deployment; send the ancestor's encryption declarations so Jazz can \
                 derive the system-table policies"
                    .to_owned(),
            ));
        }
        return Ok(Vec::new());
    };
    artifact::add_system_policies(
        &schemas[&target.0],
        &permissions,
        &mut request.permissions,
        entries,
        encryption,
        target,
    )
    .map_err(|error| match error {
        artifact::SystemPolicyError::Space(reason)
        | artifact::SystemPolicyError::Fragment(reason) => invalid(target, reason),
        artifact::SystemPolicyError::Permissions(reason) => refused(reason),
    })
}

/// Each migration's own checks, apart from where it sits in the history:
/// its lens is reviewed, auto-invertible, reproduces its target schema
/// from its source, and uses only public operations.
fn check_lenses(
    schemas: &BTreeMap<Hash, Schema>,
    compiled: &BTreeMap<Hash, SchemaVersion>,
    migrations: &BTreeMap<Edge, Lens>,
) -> Result<(), DeploymentError> {
    for ((from, to), lens) in migrations {
        let check = || -> Result<(), String> {
            if lens.is_draft() {
                return Err("migration contains unreviewed draft operations".into());
            }
            // Public deployment supports auto-invertible lenses only. Historical
            // custom inverses must not silently lose their semantics during preparation.
            if lens.backward.ops != lens.forward.invert().ops {
                return Err("custom backward transforms are not supported by deployment".into());
            }
            let runtime_lens = compile_lens(lens, &schemas[from], &schemas[to])?;
            let (new_tables, dropped_tables) = lens.table_changes();
            validate_migration_lens_between(&runtime_lens, &compiled[from], &compiled[to])
                .map_err(|error| error.to_string())?;
            validate_lineage_table_partition(
                &compiled[from].schema,
                &compiled[to].schema,
                &runtime_lens,
                &new_tables,
                &dropped_tables,
            )
            .map_err(|error| error.to_string())?;
            validate_public_operations(lens, &schemas[from], &schemas[to])?;
            Ok(())
        };
        check().map_err(|reason| DeploymentError::InvalidMigration {
            from: SchemaHash(*from),
            to: SchemaHash(*to),
            reason,
        })?;
    }
    Ok(())
}

/// The tables `target` makes latest-only for the first time, by name: some
/// of `deployed` keeps them in full and none latest-only yet, so writes
/// under `target` start dropping past versions the store kept (SPEC 4
/// §4.9). Once any deployed version made a table latest-only, publishing
/// another such version, or rolling back to a full-history one, needs no
/// confirmation. A table renamed in the same deploy is not caught.
fn drops_history(deployed: &[&Schema], target: &Schema) -> Vec<TableName> {
    target
        .iter()
        .filter(|(name, table)| {
            let kept = |history| {
                deployed
                    .iter()
                    .filter_map(|schema| schema.get(*name))
                    .any(|before| before.history == history)
            };
            table.history == HistoryRetention::Latest
                && kept(HistoryRetention::Full)
                && !kept(HistoryRetention::Latest)
        })
        .map(|(name, _)| name.clone())
        .collect()
}

fn topological_order(
    schemas: &BTreeMap<Hash, Schema>,
    migrations: &BTreeMap<Edge, Lens>,
) -> Result<Vec<Hash>, DeploymentError> {
    let mut incoming = schemas
        .keys()
        .map(|hash| (*hash, 0usize))
        .collect::<BTreeMap<_, _>>();
    let mut children: BTreeMap<Hash, Vec<Hash>> = BTreeMap::new();
    for (from, to) in migrations.keys() {
        *incoming.get_mut(to).unwrap() += 1;
        children.entry(*from).or_default().push(*to);
    }
    let mut ready = incoming
        .iter()
        .filter_map(|(hash, count)| (*count == 0).then_some(*hash))
        .collect::<BTreeSet<_>>();
    let mut order = Vec::new();
    while let Some(hash) = ready.pop_first() {
        order.push(hash);
        for child in children.get(&hash).into_iter().flatten() {
            let count = incoming.get_mut(child).unwrap();
            *count -= 1;
            if *count == 0 {
                ready.insert(*child);
            }
        }
    }
    if order.len() != schemas.len() {
        return Err(DeploymentError::Cycle {
            schemas: incoming
                .into_iter()
                .filter_map(|(hash, count)| (count > 0).then_some(SchemaHash(hash)))
                .collect(),
        });
    }
    Ok(order)
}

// Runtime validation works on lowered operations. Check the public-only type
// declarations and defaults too, so lowering cannot discard invalid metadata.
fn validate_public_operations(lens: &Lens, source: &Schema, target: &Schema) -> Result<(), String> {
    for op in &lens.forward.ops {
        match op {
            LensOp::AddColumn {
                table,
                column,
                column_type,
                default,
            }
            | LensOp::RemoveColumn {
                table,
                column,
                column_type,
                default,
            } => {
                let schema = if matches!(op, LensOp::AddColumn { .. }) {
                    target
                } else {
                    source
                };
                let mut with_default = schema.clone();
                // Renamed table operations use the destination name in the public API.
                let name = if schema.contains_key(&TableName::from(table.as_str())) {
                    table
                } else {
                    lens.forward
                        .ops
                        .iter()
                        .find_map(|op| match op {
                            LensOp::RenameTable { old_name, new_name } if new_name == table => {
                                Some(old_name)
                            }
                            _ => None,
                        })
                        .unwrap_or(table)
                };
                let descriptor = with_default
                    .get_mut(&TableName::from(name.as_str()))
                    .and_then(|table| {
                        table
                            .columns
                            .columns
                            .iter_mut()
                            .find(|candidate| candidate.name.as_str() == column)
                    })
                    .ok_or_else(|| format!("unknown column {table}.{column}"))?;
                if &descriptor.column_type != column_type {
                    return Err(format!("column type does not match {table}.{column}"));
                }
                descriptor.default = Some(default.clone());
                JazzSchema::new(&with_default).map_err(|error| error.to_string())?;
            }
            LensOp::AddTable { table, schema } | LensOp::RemoveTable { table, schema } => {
                let endpoint = if matches!(op, LensOp::AddTable { .. }) {
                    target
                } else {
                    source
                };
                let mut declared = schema.clone();
                declared.policies = TablePolicies::default();
                if endpoint.get(&TableName::from(table.as_str())) != Some(&declared) {
                    return Err(format!("table declaration does not match {table}"));
                }
            }
            LensOp::RequireColumn {
                table,
                column,
                column_type,
                default,
            } => {
                let mut with_default = target.clone();
                let descriptor = with_default
                    .get_mut(&TableName::from(table.as_str()))
                    .and_then(|table| {
                        table
                            .columns
                            .columns
                            .iter_mut()
                            .find(|candidate| candidate.name.as_str() == column)
                    })
                    .ok_or_else(|| format!("unknown column {table}.{column}"))?;
                if &descriptor.column_type != column_type {
                    return Err(format!("column type does not match {table}.{column}"));
                }
                if *default == Value::Null {
                    return Err(format!(
                        "{table}.{column}: the default a null reads as must not itself be null"
                    ));
                }
                // The store keeps the default in its statements and indexes.
                let too_long = |len| len > crate::large_values::INLINE_VALUE_MAX_BYTES;
                let bad = match default {
                    Value::Text(text) if text.contains('\0') => {
                        Some("must not contain a NUL character")
                    }
                    Value::Text(text) if too_long(text.len()) => Some("is too long"),
                    Value::Bytea(bytes) if too_long(bytes.len()) => Some("is too long"),
                    _ => None,
                };
                if let Some(bad) = bad {
                    return Err(format!(
                        "{table}.{column}: the default a null reads as {bad}"
                    ));
                }
                descriptor.default = Some(default.clone());
                JazzSchema::new(&with_default).map_err(|error| error.to_string())?;
            }
            LensOp::RelaxColumn { table, column, .. } => {
                return Err(format!(
                    "making the required column {table}.{column} optional is not supported"
                ));
            }
            LensOp::RenameTable { .. } | LensOp::RenameColumn { .. } => {}
        }
    }
    // Also rejects operations that lowering could otherwise silently ignore.
    project(identity(source), lens)?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ColumnOrigin {
    Source(String),
    Default(Value),
    NewTable,
}
#[derive(Debug, Clone, PartialEq, Eq)]
struct TableProjection {
    source: Option<String>,
    columns: BTreeMap<String, ColumnOrigin>,
}
type Projection = BTreeMap<String, TableProjection>;

fn identity(schema: &Schema) -> Projection {
    schema
        .iter()
        .map(|(name, table)| {
            (
                name.as_str().to_owned(),
                TableProjection {
                    source: Some(name.as_str().to_owned()),
                    columns: table
                        .columns
                        .columns
                        .iter()
                        .map(|column| {
                            (
                                column.name.as_str().to_owned(),
                                ColumnOrigin::Source(column.name.as_str().to_owned()),
                            )
                        })
                        .collect(),
                },
            )
        })
        .collect()
}

fn project(mut state: Projection, lens: &Lens) -> Result<Projection, String> {
    for op in &lens.forward.ops {
        match op {
            LensOp::RenameTable { old_name, new_name } => {
                if state.contains_key(new_name) {
                    return Err(format!("table rename collides with {new_name}"));
                }
                let table = state
                    .remove(old_name)
                    .ok_or_else(|| format!("unknown table {old_name}"))?;
                state.insert(new_name.clone(), table);
            }
            LensOp::AddTable { table, schema } => {
                if state.contains_key(table) {
                    return Err(format!("added table already exists: {table}"));
                }
                state.insert(
                    table.clone(),
                    TableProjection {
                        source: None,
                        columns: schema
                            .columns
                            .columns
                            .iter()
                            .map(|column| (column.name.as_str().to_owned(), ColumnOrigin::NewTable))
                            .collect(),
                    },
                );
            }
            LensOp::RemoveTable { table, .. } => {
                state
                    .remove(table)
                    .ok_or_else(|| format!("unknown table {table}"))?;
            }
            LensOp::AddColumn {
                table,
                column,
                default,
                ..
            } => {
                let projected = state
                    .get_mut(table)
                    .ok_or_else(|| format!("unknown table {table}"))?;
                let origin = if projected.source.is_some() {
                    ColumnOrigin::Default(default.clone())
                } else {
                    ColumnOrigin::NewTable
                };
                if projected.columns.insert(column.clone(), origin).is_some() {
                    return Err(format!("added column already exists: {table}.{column}"));
                }
            }
            LensOp::RemoveColumn { table, column, .. } => {
                state
                    .get_mut(table)
                    .and_then(|table| table.columns.remove(column))
                    .ok_or_else(|| format!("unknown column {table}.{column}"))?;
            }
            LensOp::RenameColumn {
                table,
                old_name,
                new_name,
            } => {
                let columns = &mut state
                    .get_mut(table)
                    .ok_or_else(|| format!("unknown table {table}"))?
                    .columns;
                if columns.contains_key(new_name) {
                    return Err(format!("column rename collides with {table}.{new_name}"));
                }
                let origin = columns
                    .remove(old_name)
                    .ok_or_else(|| format!("unknown column {table}.{old_name}"))?;
                columns.insert(new_name.clone(), origin);
            }
            LensOp::RequireColumn { table, column, .. }
            | LensOp::RelaxColumn { table, column, .. } => {
                if !state
                    .get(table)
                    .is_some_and(|table| table.columns.contains_key(column))
                {
                    return Err(format!("unknown column {table}.{column}"));
                }
            }
        }
    }
    Ok(state)
}

fn validate_parallel_paths(
    order: &[Hash],
    schemas: &BTreeMap<Hash, Schema>,
    migrations: &BTreeMap<Edge, Lens>,
) -> Result<(), DeploymentError> {
    // One symbolic projection per reachable node and origin, not an enumeration
    // of paths. Source tokens distinguish rename/preservation from drop+add even
    // when the final column names, types and defaults are identical.
    for origin in order {
        let mut projections = BTreeMap::from([(
            *origin,
            (identity(&schemas[origin]), vec![SchemaHash(*origin)]),
        )]);
        for from in order {
            let Some((state, path)) = projections.get(from).cloned() else {
                continue;
            };
            for ((source, to), lens) in migrations {
                if source != from {
                    continue;
                }
                let next = project(state.clone(), lens).map_err(|reason| {
                    DeploymentError::InvalidMigration {
                        from: SchemaHash(*from),
                        to: SchemaHash(*to),
                        reason,
                    }
                })?;
                let mut next_path = path.clone();
                next_path.push(SchemaHash(*to));
                if let Some((previous, previous_path)) = projections.get(to) {
                    if previous != &next {
                        return Err(DeploymentError::ConflictingPaths {
                            first: previous_path.clone(),
                            second: next_path,
                            difference: projection_difference(previous, &next),
                        });
                    }
                } else {
                    projections.insert(*to, (next, next_path));
                }
            }
        }
    }
    Ok(())
}
