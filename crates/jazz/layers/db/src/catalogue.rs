//! The deploy catalogue: every schema, lens and permissions revision a
//! store knows, as rows beside the stored names they produced.
//!
//! Definitions are immutable and kept whole, as canonical JSON text (object
//! keys sorted, no whitespace), so SQL reads them with `json_each` and a
//! definition is never stored twice. What the store decided about them is
//! kept in real columns: which admitted version a schema is (`n`, see
//! [`crate::names`]), when it was published, and which permissions revision
//! was activated at which seq.
//!
//! - `_jazz_schemas`: one row per structural schema (policies cleared), by
//!   its public content hash. `n` is the admitted version it compiles to;
//!   `NULL` until it is admitted (a schema published without a lens).
//!   Several hashes can compile to one version (defaults and indexes do not
//!   change it); `n` is set on the first one admitted as that version, and
//!   another one admitted later keeps its row with `n` `NULL` (a bundle may
//!   select it: see [`crate::db::Db::publish_bundle`]). `published_at` is
//!   set on the store that published it (an authority), `NULL` elsewhere.
//! - `_jazz_lenses`: the published migrations, by (source, target) hash,
//!   with their forward transform. A replica keeps none: its upstream sends
//!   the lens cells they made instead.
//! - `_jazz_permissions`: each permissions revision, with the write schema
//!   it selects and its per-table policies. The current one is the highest
//!   revision; its parent is the revision before it. `activated_seq` is the
//!   seq at which the read policies last changed when it was activated, and
//!   `read_digest` a digest of them. Nothing activates a revision any more
//!   (a store installs its schema when it opens); stores written before
//!   keep theirs, and they are still read.
//!
//! - `_jazz_bundles`: each permissions bundle a backend published, by its
//!   content id (see [`bundle_id`]): the write schema it selects and its
//!   per-table policies. Bundles are never activated: a session is pinned
//!   to the bundle of the backend that admitted it and is governed by its
//!   policies, so two deployments of one app can serve at once and a
//!   rollback is publishing the older bundle again (a no-op).
//!
//! An authority's server writes these in the same transaction as the
//! admission they describe, so a deploy is never half written.

use std::collections::{BTreeMap, HashSet};

use crate::storage::{OptionalExtension, params};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::ids::SchemaVersionId;
use crate::options::{Error, ErrorCode};
use crate::schema::JazzSchema;
use crate::storage::{SqlConnection, Storage};
use crate::values::storage;
use jazz_model::model::public_schema::{
    Schema as PublicSchema, SchemaHash, TableName, TablePolicies,
};
use jazz_model::model::schema_lens::LensTransform;

pub(crate) const DDL: &str = "\
    CREATE TABLE IF NOT EXISTS _jazz_schemas (hash BLOB PRIMARY KEY, n INTEGER, \
     published_at INTEGER, def TEXT NOT NULL) WITHOUT ROWID;\
    CREATE TABLE IF NOT EXISTS _jazz_lenses (source BLOB NOT NULL, target BLOB NOT NULL, \
     published_at INTEGER NOT NULL, def TEXT NOT NULL, PRIMARY KEY (source, target)) WITHOUT ROWID;\
    CREATE TABLE IF NOT EXISTS _jazz_permissions (revision INTEGER PRIMARY KEY, hash BLOB NOT NULL, \
     published_at INTEGER, activated_seq INTEGER, read_digest INTEGER, def TEXT NOT NULL);";

/// Created by the first published bundle, not on open: opening a store that
/// predates bundles (or never serves one) leaves its file byte for byte as it was.
const BUNDLES_DDL: &str = "\
    CREATE TABLE IF NOT EXISTS _jazz_bundles (id BLOB PRIMARY KEY, hash BLOB NOT NULL, \
     published_at INTEGER NOT NULL, def TEXT NOT NULL) WITHOUT ROWID;";

/// A table's policies, by table name.
pub type Permissions = BTreeMap<TableName, TablePolicies>;

/// A structural schema the store knows.
#[derive(Clone, Debug, PartialEq)]
pub struct CatalogueSchema {
    pub hash: SchemaHash,
    /// Its place in admission order: the first admitted (the store's
    /// genesis) is lowest. `None` while it is not admitted.
    pub admitted: Option<u64>,
    /// The admitted version it compiles to, once admitted.
    pub version: Option<SchemaVersionId>,
    /// Unix milliseconds, on the store that published it.
    pub published_at: Option<u64>,
    pub schema: PublicSchema,
}

/// A published migration.
#[derive(Clone, Debug, PartialEq)]
pub struct CatalogueLens {
    pub source: SchemaHash,
    pub target: SchemaHash,
    /// Unix milliseconds.
    pub published_at: u64,
    pub forward: LensTransform,
}

/// One permissions revision.
#[derive(Clone, Debug, PartialEq)]
pub struct PermissionsRevision {
    pub revision: u64,
    /// The write schema it selects (structural hash).
    pub schema: SchemaHash,
    /// Unix milliseconds, on the store that published it.
    published_at: Option<u64>,
    /// The seq its read policies took effect at, once activated.
    pub activated_seq: Option<u64>,
    pub permissions: Permissions,
}

/// A permissions bundle's content id: what it selects and allows, hashed.
/// Equal bundles have equal ids on every store.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BundleId(pub [u8; 32]);

impl BundleId {
    pub fn to_hex(&self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    pub fn from_hex(text: &str) -> Option<Self> {
        if text.len() != 64 || !text.is_ascii() {
            return None;
        }
        let mut bytes = [0u8; 32];
        for (i, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).ok()?;
        }
        Some(Self(bytes))
    }
}

impl std::fmt::Display for BundleId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_hex())
    }
}

/// The content id of the bundle that selects write schema `schema` with
/// `permissions` (tables left at the default policies do not count).
pub fn bundle_id(schema: &SchemaHash, permissions: &Permissions) -> Result<BundleId, Error> {
    let def = canonical_json(&without_defaults(permissions))?;
    Ok(BundleId(*bundle_hash(schema, &def).as_bytes()))
}

fn bundle_hash(schema: &SchemaHash, def: &str) -> jazz_types::sha256::Hash {
    let mut hasher = jazz_types::sha256::Hasher::new();
    hasher.update(b"jazz-bundle-v1\0");
    hasher.update(schema.as_bytes());
    hasher.update(def.as_bytes());
    hasher.finalize()
}

fn without_defaults(permissions: &Permissions) -> Permissions {
    permissions
        .iter()
        .filter(|(_, policies)| **policies != TablePolicies::default())
        .map(|(name, policies)| (*name, policies.clone()))
        .collect()
}

/// One published permissions bundle.
#[derive(Clone, Debug, PartialEq)]
pub struct CatalogueBundle {
    pub id: BundleId,
    /// The write schema it selects (structural hash).
    pub schema: SchemaHash,
    /// Unix milliseconds, when this store first had it.
    pub published_at: u64,
    pub permissions: Permissions,
}

/// Everything in the catalogue, each list in key order (permissions by
/// revision, bundles by id).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CatalogueRows {
    pub schemas: Vec<CatalogueSchema>,
    pub lenses: Vec<CatalogueLens>,
    pub permissions: Vec<PermissionsRevision>,
    pub bundles: Vec<CatalogueBundle>,
}

impl CatalogueRows {
    /// The current permissions revision.
    pub fn head(&self) -> Option<&PermissionsRevision> {
        self.permissions.last()
    }

    /// The first version the store admitted.
    pub fn genesis(&self) -> Option<&CatalogueSchema> {
        self.schemas
            .iter()
            .filter(|schema| schema.admitted.is_some())
            .min_by_key(|schema| schema.admitted)
    }

    pub fn schema(&self, hash: &SchemaHash) -> Option<&CatalogueSchema> {
        self.schemas.iter().find(|schema| schema.hash == *hash)
    }
}

/// What a host publishes in one write: all or none.
#[derive(Clone, Debug, Default)]
pub struct CataloguePut {
    /// Structural schemas (policies are ignored), with their publication
    /// time. A schema published again keeps the later time.
    pub schemas: Vec<(PublicSchema, u64)>,
    pub lenses: Vec<CatalogueLens>,
    /// Revisions to record; one already recorded is replaced, keeping its
    /// activation.
    pub permissions: Vec<(u64, SchemaHash, Permissions, u64)>,
    /// Bundles to publish: (write schema, permissions, publication time).
    /// One already published keeps its first publication time.
    pub bundles: Vec<(SchemaHash, Permissions, u64)>,
}

impl CataloguePut {
    pub fn is_empty(&self) -> bool {
        self.schemas.is_empty()
            && self.lenses.is_empty()
            && self.permissions.is_empty()
            && self.bundles.is_empty()
    }
}

/// A catalogue change a host applies in one transaction (see
/// [`crate::db::Db::apply_catalogue`]).
#[derive(Clone, Debug, Default)]
pub struct CatalogueChange {
    pub put: CataloguePut,
    /// Versions to admit, in order, each with the lenses into it. A
    /// change never makes a schema current: a store installs its schema
    /// when it opens.
    pub admit: Vec<(JazzSchema, Vec<crate::protocol::MigrationLens>)>,
}

/// `value` as canonical JSON: object keys sorted at every level, no
/// whitespace. Equal values are equal text, so a definition can be compared
/// and content-addressed as stored.
///
/// A value JSON cannot carry exactly is refused rather than stored lossily:
/// JSON has no NaN or infinity (serde writes them as `null`), so a default
/// or literal of a non-finite double would read back as something else, or
/// not at all, on every later open.
pub fn canonical_json<T: Serialize + DeserializeOwned + PartialEq>(
    value: &T,
) -> Result<String, Error> {
    fn sorted(value: serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(map) => {
                let entries: BTreeMap<String, serde_json::Value> =
                    map.into_iter().map(|(k, v)| (k, sorted(v))).collect();
                serde_json::Value::Object(entries.into_iter().collect())
            }
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.into_iter().map(sorted).collect())
            }
            other => other,
        }
    }
    let encoded = serde_json::to_value(value).map(sorted).and_then(|value| {
        let text = serde_json::to_string(&value)?;
        Ok((value, text))
    });
    let (encoded, text) = encoded.map_err(|error| {
        Error::new(
            ErrorCode::Storage,
            format!("encoding a catalogue definition: {error}"),
        )
    })?;
    if serde_json::from_value::<T>(encoded).ok().as_ref() != Some(value) {
        return Err(Error::new(
            ErrorCode::Schema,
            "a catalogue definition does not survive JSON exactly; non-finite doubles \
             (NaN, infinity) in defaults are not supported yet",
        ));
    }
    Ok(text)
}

fn decode<T: DeserializeOwned>(def: &str, what: impl std::fmt::Display) -> Result<T, Error> {
    serde_json::from_str(def)
        .map_err(|error| Error::new(ErrorCode::Storage, format!("bad {what}: {error}")))
}

fn hash_of(bytes: Vec<u8>, what: &str) -> Result<SchemaHash, Error> {
    let bytes: [u8; 32] = bytes
        .try_into()
        .map_err(|_| Error::new(ErrorCode::Storage, format!("bad hash in {what}")))?;
    Ok(SchemaHash::from_bytes(bytes))
}

/// `schema` without its policies, which permissions revisions carry.
fn structural(schema: &PublicSchema) -> PublicSchema {
    let mut schema = schema.clone();
    for table in schema.values_mut() {
        table.policies = TablePolicies::default();
    }
    schema
}

/// The structural hash of `schema` (its policies cleared).
pub(crate) fn structural_hash(schema: &PublicSchema) -> SchemaHash {
    SchemaHash::compute(&structural(schema))
}

/// The structural hash of `schema` and its definition.
fn structural_def(schema: &PublicSchema) -> Result<(SchemaHash, String), Error> {
    let schema = structural(schema);
    Ok((SchemaHash::compute(&schema), canonical_json(&schema)?))
}

/// A schema's per-table policies. A table left at the default policies
/// (deny everything) has no entry, so equal permissions are equal text.
pub fn permissions_of(schema: &PublicSchema) -> Permissions {
    schema
        .iter()
        .map(|(name, table)| (*name, table.policies.clone()))
        .filter(|(_, policies)| *policies != TablePolicies::default())
        .collect()
}

pub(crate) fn now_millis() -> u64 {
    web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default()
}

/// Write `put` (the caller holds a savepoint or transaction).
pub(crate) async fn put(
    conn: &Storage<impl SqlConnection>,
    put: &CataloguePut,
) -> Result<(), Error> {
    conn.execute_batch(DDL).await.map_err(storage)?;
    for (schema, published_at) in &put.schemas {
        let (hash, def) = structural_def(schema)?;
        (async {
            let mut statement = conn.prepare(
                "INSERT INTO _jazz_schemas (hash, n, published_at, def) VALUES (?1, NULL, ?2, ?3) \
             ON CONFLICT (hash) DO UPDATE SET \
             published_at = max(coalesce(published_at, 0), excluded.published_at)",
                true,
            )?;
            {
                statement
                    .execute(params![hash.as_bytes().to_vec(), *published_at as i64, def])
                    .await
            }
        })
        .await
        .map_err(storage)?;
    }
    for lens in &put.lenses {
        let def = canonical_json(&lens.forward)?;
        (async {
            let mut statement = conn.prepare(
                "INSERT OR REPLACE INTO _jazz_lenses (source, target, published_at, def) \
             VALUES (?1, ?2, ?3, ?4)",
                true,
            )?;
            {
                statement
                    .execute(params![
                        lens.source.as_bytes().to_vec(),
                        lens.target.as_bytes().to_vec(),
                        lens.published_at as i64,
                        def
                    ])
                    .await
            }
        })
        .await
        .map_err(storage)?;
    }
    for (revision, schema, permissions, published_at) in &put.permissions {
        let permissions: Permissions = permissions
            .iter()
            .filter(|(_, policies)| **policies != TablePolicies::default())
            .map(|(name, policies)| (*name, policies.clone()))
            .collect();
        let def = canonical_json(&permissions)?;
        (async {
            let mut statement = conn.prepare(
                "INSERT INTO _jazz_permissions (revision, hash, published_at, def) \
             VALUES (?1, ?2, ?3, ?4) ON CONFLICT (revision) DO UPDATE SET \
             hash = excluded.hash, published_at = excluded.published_at, def = excluded.def",
                true,
            )?;
            {
                statement
                    .execute(params![
                        *revision as i64,
                        schema.as_bytes().to_vec(),
                        *published_at as i64,
                        def
                    ])
                    .await
            }
        })
        .await
        .map_err(storage)?;
    }
    if !put.bundles.is_empty() {
        conn.execute_batch(BUNDLES_DDL).await.map_err(storage)?;
    }
    // Bundles are ordered by `published_at`: a new bundle is stamped after
    // every earlier one, even within the same millisecond or behind a clock
    // that stepped back, so the newest bundle is the last one published.
    let mut last: Option<i64> = if put.bundles.is_empty() {
        None
    } else {
        conn.query_row("SELECT max(published_at) FROM _jazz_bundles", [], |r| {
            r.get(0)
        })
        .await
        .map_err(storage)?
    };
    for (schema, permissions, published_at) in &put.bundles {
        let def = canonical_json(&without_defaults(permissions))?;
        let id = bundle_hash(schema, &def);
        let at = last.map_or(*published_at as i64, |last| {
            (*published_at as i64).max(last + 1)
        });
        let inserted =
            (async {
                let mut statement = conn.prepare(
                "INSERT INTO _jazz_bundles (id, hash, published_at, def) VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT (id) DO NOTHING", true)?;
                {
                    statement
                        .execute(params![
                            id.as_bytes().to_vec(),
                            schema.as_bytes().to_vec(),
                            at,
                            def
                        ])
                        .await
                }
            })
            .await
            .map_err(storage)?;
        if inserted > 0 {
            last = Some(at);
        }
    }
    Ok(())
}

async fn has_bundles(conn: &Storage<impl SqlConnection>) -> Result<bool, Error> {
    crate::values::has_jazz_table(conn, "_jazz_bundles").await
}

/// Whether this store has published any permissions bundle: its app is
/// served through createJazz, which pins every session it opens.
pub(crate) async fn serves_bundles<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
) -> Result<bool, Error> {
    if !has_bundles(conn).await? {
        return Ok(false);
    }
    conn.cached_row("SELECT EXISTS (SELECT 1 FROM _jazz_bundles)", [], |r| {
        r.get(0)
    })
    .await
    .map_err(storage)
}

/// Every published bundle's id.
pub(crate) async fn bundle_ids(
    conn: &Storage<impl SqlConnection + Send>,
) -> Result<Vec<BundleId>, Error> {
    if !has_bundles(conn).await? {
        return Ok(Vec::new());
    }
    let mut statement = conn
        .prepare("SELECT id FROM _jazz_bundles", true)
        .map_err(storage)?;
    let ids: Vec<Vec<u8>> = statement
        .query_map([], |row| row.get(0))
        .await
        .map_err(storage)?
        .collect()
        .await
        .map_err(storage)?;
    ids.into_iter()
        .map(|id| {
            <[u8; 32]>::try_from(id.as_slice())
                .map(BundleId)
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Storage,
                        "a bundle id in _jazz_bundles is not 32 bytes",
                    )
                })
        })
        .collect()
}

/// The published bundle `id`: its write schema and permissions.
pub(crate) async fn bundle<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    id: &BundleId,
) -> Result<Option<(SchemaHash, Permissions)>, Error> {
    if !has_bundles(conn).await? {
        return Ok(None);
    }
    let found: Option<(Vec<u8>, String)> = conn
        .cached_row(
            "SELECT hash, def FROM _jazz_bundles WHERE id = ?1",
            [id.0.to_vec()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .await
        .optional()
        .map_err(storage)?;
    found
        .map(|(hash, def)| {
            Ok((
                hash_of(hash, "_jazz_bundles")?,
                decode(&def, format_args!("bundle {id} in _jazz_bundles"))?,
            ))
        })
        .transpose()
}

async fn exists(conn: &Storage<impl SqlConnection>) -> Result<bool, Error> {
    for table in ["_jazz_schemas", "_jazz_lenses", "_jazz_permissions"] {
        if !crate::values::has_jazz_table(conn, table).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The policies of every permissions revision and published bundle the
/// store holds, each decoded on its own: one this build cannot decode (a
/// newer build's, say: not text, not UTF-8, or not permissions it knows) is
/// left out, and the rest are still returned. For
/// derived structures that are only an optimisation, such as the creator
/// indexes.
pub(crate) async fn granted_permissions(
    conn: &Storage<impl SqlConnection + Send>,
) -> Result<Vec<Permissions>, Error> {
    let mut granted = Vec::new();
    if !exists(conn).await? {
        return Ok(granted);
    }
    let mut sources = vec!["SELECT def FROM _jazz_permissions ORDER BY revision"];
    if has_bundles(conn).await? {
        sources.push("SELECT def FROM _jazz_bundles ORDER BY id");
    }
    for sql in sources {
        let mut statement = conn.prepare(sql, false).map_err(storage)?;
        // As a raw cell: a definition that is not text is skipped like
        // one that does not parse, not taken for a failed read.
        let mut found = statement
            .query_map([], |r| r.get::<_, crate::values::Sql>(0))
            .await
            .map_err(storage)?;
        while let Some(def) = found.next().await {
            let crate::values::Sql::Text(def) = def.map_err(storage)? else {
                continue;
            };
            if let Ok(permissions) = serde_json::from_slice(&def) {
                granted.push(permissions);
            }
        }
    }
    Ok(granted)
}

/// The whole catalogue. A file with none (a store no version was admitted
/// to yet) reads empty.
pub(crate) async fn read(conn: &Storage<impl SqlConnection>) -> Result<CatalogueRows, Error> {
    let mut rows = CatalogueRows::default();
    if !exists(conn).await? {
        return Ok(rows);
    }
    let has_versions = crate::values::has_jazz_table(conn, "_jazz_versions").await?;
    let sql = if has_versions {
        "SELECT s.hash, v.version, s.published_at, s.def, v.n FROM _jazz_schemas s \
         LEFT JOIN _jazz_versions v ON v.n = s.n ORDER BY s.hash"
    } else {
        "SELECT hash, NULL, published_at, def, NULL FROM _jazz_schemas ORDER BY hash"
    };
    let mut statement = conn.prepare(sql, false).map_err(storage)?;
    let mut found = statement
        .query_map([], |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                r.get::<_, Option<Vec<u8>>>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<i64>>(4)?,
            ))
        })
        .await
        .map_err(storage)?;
    while let Some(row) = found.next().await {
        let (hash, version, published_at, def, admitted) = row.map_err(storage)?;
        let hash = hash_of(hash, "_jazz_schemas")?;
        let version = version
            .map(|version| {
                version
                    .try_into()
                    .map(SchemaVersionId::from_bytes)
                    .map_err(|_| {
                        Error::new(ErrorCode::Storage, "bad schema version in _jazz_versions")
                    })
            })
            .transpose()?;
        let schema: PublicSchema = decode(&def, format_args!("schema {hash} in _jazz_schemas"))?;
        if SchemaHash::compute(&schema) != hash {
            return Err(Error::new(
                ErrorCode::Storage,
                format!("schema {hash} in _jazz_schemas does not hash to its key"),
            ));
        }
        rows.schemas.push(CatalogueSchema {
            hash,
            admitted: admitted.map(|n| n as u64),
            version,
            published_at: published_at.map(|at| at as u64),
            schema,
        });
    }
    drop(found);
    drop(statement);
    let mut statement = conn
        .prepare(
            "SELECT source, target, published_at, def FROM _jazz_lenses ORDER BY source, target",
            false,
        )
        .map_err(storage)?;
    let mut found = statement
        .query_map([], |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, String>(3)?,
            ))
        })
        .await
        .map_err(storage)?;
    while let Some(row) = found.next().await {
        let (source, target, published_at, def) = row.map_err(storage)?;
        let (source, target) = (
            hash_of(source, "_jazz_lenses")?,
            hash_of(target, "_jazz_lenses")?,
        );
        rows.lenses.push(CatalogueLens {
            source,
            target,
            published_at: published_at as u64,
            forward: decode(
                &def,
                format_args!("lens {source} -> {target} in _jazz_lenses"),
            )?,
        });
    }
    drop(found);
    drop(statement);
    let mut statement = conn
        .prepare(
            "SELECT revision, hash, published_at, activated_seq, def FROM _jazz_permissions \
             ORDER BY revision",
            false,
        )
        .map_err(storage)?;
    let mut found = statement
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, String>(4)?,
            ))
        })
        .await
        .map_err(storage)?;
    while let Some(row) = found.next().await {
        let (revision, hash, published_at, activated_seq, def) = row.map_err(storage)?;
        rows.permissions.push(PermissionsRevision {
            revision: revision as u64,
            schema: hash_of(hash, "_jazz_permissions")?,
            published_at: published_at.map(|at| at as u64),
            activated_seq: activated_seq.map(|seq| seq as u64),
            permissions: decode(
                &def,
                format_args!("permissions revision {revision} in _jazz_permissions"),
            )?,
        });
    }
    drop(found);
    drop(statement);
    if has_bundles(conn).await? {
        let mut statement = conn
            .prepare(
                "SELECT id, hash, published_at, def FROM _jazz_bundles ORDER BY id",
                false,
            )
            .map_err(storage)?;
        let mut found = statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, Vec<u8>>(0)?,
                    r.get::<_, Vec<u8>>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })
            .await
            .map_err(storage)?;
        while let Some(row) = found.next().await {
            let (id, hash, published_at, def) = row.map_err(storage)?;
            let id = BundleId(*hash_of(id, "_jazz_bundles")?.as_bytes());
            rows.bundles.push(CatalogueBundle {
                id,
                schema: hash_of(hash, "_jazz_bundles")?,
                published_at: published_at as u64,
                permissions: decode(&def, format_args!("bundle {id} in _jazz_bundles"))?,
            });
        }
    }
    Ok(rows)
}

/// Record that admitted version `n` is `schema` (structural). A schema
/// with no public source (an engine test's, built from compiled tables)
/// has no definition to keep, so it is not recorded.
pub(crate) async fn record_admitted<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    n: i64,
    schema: &JazzSchema,
) -> Result<(), Error> {
    if schema.public_schema().is_empty() && !schema.tables().is_empty() {
        return Ok(());
    }
    let (hash, def) = structural_def(schema.public_schema())?;
    (async {
        let mut statement = conn.prepare(
            "INSERT INTO _jazz_schemas (hash, n, published_at, def) VALUES (?1, ?2, NULL, ?3) \
         ON CONFLICT (hash) DO UPDATE SET n = excluded.n WHERE n IS NULL",
            true,
        )?;
        statement
            .execute(params![hash.as_bytes().to_vec(), n, def])
            .await
    })
    .await
    .map_err(storage)?;
    Ok(())
}

/// Record `schema` (structural), another hash of version `schema` compiles
/// to that the store admitted already (defaults and indexes do not change
/// the version): its definition is kept, so a bundle selecting it resolves
/// on any later open, but `n` stays with the hash first admitted as that
/// version. A definition already kept is left as it is.
pub(crate) async fn record_equivalent<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    schema: &JazzSchema,
) -> Result<(), Error> {
    if schema.public_schema().is_empty() && !schema.tables().is_empty() {
        return Ok(());
    }
    let (hash, def) = structural_def(schema.public_schema())?;
    // A read worker opens after its writer, which recorded it already;
    // one that finds it missing is behind and must not serve.
    if conn.is_read_only() {
        let kept = conn
            .query_row(
                "SELECT 1 FROM _jazz_schemas WHERE hash = ?1",
                params![hash.as_bytes().to_vec()],
                |_| Ok(()),
            )
            .await
            .optional()
            .map_err(storage)?;
        return match kept {
            Some(()) => Ok(()),
            None => Err(Error::new(
                ErrorCode::Storage,
                "a read worker opened under a schema its writer has not recorded",
            )),
        };
    }
    (async {
        let mut statement = conn.prepare(
            "INSERT INTO _jazz_schemas (hash, n, published_at, def) VALUES (?1, NULL, NULL, ?2) \
         ON CONFLICT (hash) DO NOTHING",
            true,
        )?;
        statement
            .execute(params![hash.as_bytes().to_vec(), def])
            .await
    })
    .await
    .map_err(storage)?;
    Ok(())
}

/// The structural schema the catalogue keeps as `hash`, if any, checked to
/// hash to its key.
pub(crate) async fn schema<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    hash: &SchemaHash,
) -> Result<Option<PublicSchema>, Error> {
    if !exists(conn).await? {
        return Ok(None);
    }
    let def: Option<String> = conn
        .cached_row(
            "SELECT def FROM _jazz_schemas WHERE hash = ?1",
            [hash.as_bytes().to_vec()],
            |r| r.get(0),
        )
        .await
        .optional()
        .map_err(storage)?;
    let Some(def) = def else {
        return Ok(None);
    };
    let schema: PublicSchema = decode(&def, format_args!("schema {hash} in _jazz_schemas"))?;
    if SchemaHash::compute(&schema) != *hash {
        return Err(Error::new(
            ErrorCode::Storage,
            format!("schema {hash} in _jazz_schemas does not hash to its key"),
        ));
    }
    Ok(Some(schema))
}

/// The targets of the forward migrations starting at this schema.
pub(crate) async fn successors<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    source: &SchemaHash,
) -> Result<HashSet<SchemaHash>, Error> {
    forward_targets(
        conn,
        source,
        "SELECT target FROM _jazz_lenses WHERE source = ?1",
    )
    .await
}

/// Every schema reachable from `source` by a forward migration.
pub(crate) async fn descendants<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    source: &SchemaHash,
) -> Result<HashSet<SchemaHash>, Error> {
    forward_targets(
        conn,
        source,
        "WITH RECURSIVE descendants(hash) AS (
             SELECT target FROM _jazz_lenses WHERE source = ?1
             UNION SELECT l.target FROM _jazz_lenses l JOIN descendants d ON l.source = d.hash
         ) SELECT hash FROM descendants",
    )
    .await
}

async fn forward_targets<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    source: &SchemaHash,
    sql: &str,
) -> Result<HashSet<SchemaHash>, Error> {
    let mut statement = conn.prepare(sql, true).map_err(storage)?;
    let hashes: Vec<Vec<u8>> = statement
        .query_map([source.as_bytes().as_slice()], |row| {
            row.get::<_, Vec<u8>>(0)
        })
        .await
        .map_err(storage)?
        .collect()
        .await
        .map_err(storage)?;
    hashes
        .into_iter()
        .map(|hash| hash_of(hash, "_jazz_lenses"))
        .collect()
}

/// The admitted versions' schemas, in admission order, each checked to
/// compile to the version it was admitted as.
pub(crate) async fn admitted<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
) -> Result<Vec<(SchemaVersionId, JazzSchema)>, Error> {
    let mut statement = conn
        .prepare(
            "SELECT v.version, s.def FROM _jazz_schemas s JOIN _jazz_versions v ON v.n = s.n \
             ORDER BY s.n",
            false,
        )
        .map_err(storage)?;
    let mut found = statement
        .query_map([], |r| {
            Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, String>(1)?))
        })
        .await
        .map_err(storage)?;
    let mut admitted = Vec::new();
    while let Some(row) = found.next().await {
        let (version, def) = row.map_err(storage)?;
        let version =
            SchemaVersionId::from_bytes(version.try_into().map_err(|_| {
                Error::new(ErrorCode::Storage, "bad schema version in _jazz_versions")
            })?);
        let public: PublicSchema = decode(&def, format_args!("schema of version {version:?}"))?;
        let schema = JazzSchema::new(&public).map_err(|error| {
            Error::new(
                ErrorCode::Storage,
                format!("schema of version {version:?} no longer compiles: {error}"),
            )
        })?;
        if schema.version_id_with_sharding_rules() == Some(version) {
            return Err(Error::new(
                ErrorCode::Storage,
                "this store was created by a preview build of Jazz with sharding rules, and this \
                 release cannot open it. Nothing in it was changed. On a server, recreate the \
                 store; on a device, clear its local data (`deleteClientStorage()`), which also \
                 deletes changes the device has not synced",
            ));
        }
        if schema.version_id() != version {
            return Err(Error::new(
                ErrorCode::Storage,
                format!("schema of version {version:?} compiles to another version"),
            ));
        }
        admitted.push((version, schema));
    }
    Ok(admitted)
}

/// The seq the current read policies took effect at.
pub(crate) async fn activated_seq<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
) -> Result<Option<u64>, Error> {
    conn.cached_row(
        "SELECT activated_seq FROM _jazz_permissions WHERE activated_seq IS NOT NULL \
         ORDER BY revision DESC LIMIT 1",
        [],
        |r| r.get::<_, i64>(0),
    )
    .await
    .optional()
    .map(|seq| seq.map(|seq| seq as u64))
    .map_err(storage)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options::block_on;

    /// Alice's first bundle deploy creates `_jazz_bundles` and reads it
    /// back, then fails and rolls back, taking the table with it. Her
    /// store must not answer later bundle reads from the table it saw in
    /// that deploy: it is gone, so they find no bundle rather than fail
    /// with "no such table".
    ///
    /// A unit test: whether a catalogue table exists is kept per
    /// connection, below any public call, and no public call fails a
    /// deploy after the store has read its new bundles table, so this
    /// drives a scope on the connection and returns an error from it.
    ///
    /// ```text
    /// scope: CREATE _jazz_bundles, read bundles (table seen), roll back
    /// read bundles -> none, no error
    /// ```
    #[test]
    fn a_bundles_table_seen_in_a_rolled_back_deploy_is_not_kept() {
        let conn = Storage::open_in_memory().unwrap();
        let undone = block_on(conn.db_scope("deploy", async || {
            conn.execute_batch(BUNDLES_DDL).await.map_err(storage)?;
            assert!(!serves_bundles(&conn).await?, "no bundle yet");
            Err::<(), _>(Error::new(ErrorCode::Storage, "the deploy fails"))
        }));
        assert!(undone.is_err());

        assert!(!block_on(serves_bundles(&conn)).expect("no bundles table"));
        assert!(block_on(bundle_ids(&conn)).unwrap().is_empty());
    }
}
