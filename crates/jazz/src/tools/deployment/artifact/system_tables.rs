//! Jazz's E2EE system tables (E2EE protocol §1.2–§1.4): catalogue tables
//! whose definitions and policies come from Jazz, not from the app.
//!
//! Their names carry the reserved prefix [`SYSTEM_TABLE_PREFIX`]. An app
//! that declares encryption gets them in every schema version that
//! carries it. The loaders add the tables of the recorded version before hashing,
//! so a client, a backend and the server compute one schema and one hash.
//! Their policies are never written by the app:
//! [`derive_e2ee_policies`] works them out from the app's encryption
//! declarations, the same way in the loaders that compute a bundle id and
//! on the server, so both reach the same permissions bundle.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use super::super::published::{PublishLensOp, PublishTableLens};
use super::expr::OUTER_ROW;
use crate::catalogue::Permissions;
use crate::tools::public_schema::{
    CmpOp, ColumnDescriptor, ColumnType, EncryptionEntry, EncryptionSettings, HistoryRetention,
    Operation, OperationPolicy, PolicyExpr, PolicyValue, RowDescriptor, Schema, TableName,
    TablePolicies, TableSchema, Value,
};

pub use crate::schema::{SYSTEM_TABLE_PREFIX, is_system_table};

/// `accountId` is a member of the space `(scopeId, identifier)`.
pub const MEMBERS: &str = crate::schema::MEMBERS_TABLE;
/// A space root candidate: a space's first key version.
pub const SPACES: &str = "__e2ee_spaces";
/// A space rotation: the next key version.
pub const SPACE_SUCCESSORS: &str = crate::schema::SPACE_SUCCESSORS_TABLE;
/// A key version sealed to a member's account.
pub const SPACE_DELIVERIES: &str = crate::schema::SPACE_DELIVERIES_TABLE;

pub const DEVICE_REQUESTS: &str = "__e2ee_device_requests";
pub const DEVICE_KEYS: &str = "__e2ee_device_keys";
pub const ACCOUNT_IDENTITIES: &str = crate::schema::ACCOUNT_IDENTITIES_TABLE;
pub const ACCOUNT_ROOTS: &str = crate::schema::ACCOUNT_ROOTS_TABLE;
pub const DEVICE_CHALLENGES: &str = "__e2ee_device_challenges";
pub const DEVICE_PROOFS: &str = "__e2ee_device_proofs";
pub const DEVICE_APPROVALS: &str = "__e2ee_device_approvals";
pub const DEVICE_DELIVERIES: &str = "__e2ee_device_deliveries";
pub const PUBLIC_DEVICE_APPROVALS: &str = "__e2ee_public_device_approvals";
pub const ACCOUNT_SUCCESSORS: &str = "__e2ee_account_successors";
pub const PUBLIC_ACCOUNT_SUCCESSORS: &str = "__e2ee_public_account_successors";
pub const RECOVERY_ROOTS: &str = "__e2ee_recovery_roots";
pub const RECOVERY_DELIVERIES: &str = "__e2ee_recovery_deliveries";
pub const DEVICE_REMOVAL_REQUESTS: &str = "__e2ee_device_removal_requests";
pub const ACCOUNT_KEYS: &str = "__e2ee_account_keys";
pub const COMMITMENTS: &str = "__e2ee_commitments";
/// Text merges on encrypted columns (protocol §1.3, §5.7): Core's pending
/// marks and the clients' resolutions. Only an app that declares an
/// encrypted text column has it.
pub const MERGE_RESOLUTIONS: &str = crate::schema::MERGE_RESOLUTIONS_TABLE;

/// The only system table an app touches directly: its generated code reads
/// it and inserts and deletes its rows, and an app policy may test it with
/// `exists` (protocol §1.3, R13).
pub fn is_members_table(name: &str) -> bool {
    name == MEMBERS
}

#[derive(Clone, Copy)]
enum Kind {
    Id,
    Text,
    Bytes,
    /// An unsigned 32- or 64-bit integer of the protocol: stored as a
    /// signed 64-bit integer, which holds every value the protocol
    /// writes.
    Number,
}

/// One column: name, kind, optional.
type Col = (&'static str, Kind, bool);

const fn req(name: &'static str, kind: Kind) -> Col {
    (name, kind, false)
}

const fn opt(name: &'static str, kind: Kind) -> Col {
    (name, kind, true)
}

use Kind::{Bytes, Id, Number, Text};

/// The six key columns of a device request, which its public projection
/// repeats.
const DEVICE_KEY_COLUMNS: [Col; 6] = [
    req("publicKey", Bytes),
    req("mechanism", Text),
    req("version", Number),
    req("signingPublicKey", Bytes),
    req("signingMechanism", Text),
    req("signingVersion", Number),
];

/// Columns shared by both account successor tables.
const SUCCESSOR_COLUMNS: [Col; 9] = [
    req("accountId", Id),
    req("predecessor", Id),
    req("epochId", Id),
    req("signerId", Id),
    req("action", Text),
    opt("removedDeviceId", Id),
    req("retiredRecoveryRootIds", Bytes),
    req("membership", Bytes),
    req("revision", Bytes),
];

fn table(columns: &[Col], single: &[&str], composite: &[&[&str]]) -> TableSchema {
    TableSchema {
        columns: RowDescriptor::new(
            columns
                .iter()
                .map(|(name, kind, optional)| {
                    let ty = match kind {
                        Id => ColumnType::Uuid,
                        Text => ColumnType::Text,
                        Bytes => ColumnType::Bytea,
                        Number => ColumnType::BigInt,
                    };
                    let column = ColumnDescriptor::new(*name, ty);
                    if *optional { column.nullable() } else { column }
                })
                .collect(),
        ),
        indexed_columns: (!single.is_empty()).then(|| single.iter().map(|c| (*c).into()).collect()),
        composite_indexes: composite
            .iter()
            .map(|index| index.iter().map(|c| (*c).into()).collect())
            .collect(),
        policies: TablePolicies::default(),
        branch_by: Vec::new(),
        history: HistoryRetention::Full,
    }
}

/// The fixed, versioned schema fragment of Jazz's E2EE system tables: the
/// columns of protocol §1.2 and §1.3 (every ID, account and address column
/// a `uuid`) with the indexes of protocol §1.3, and no policies. No column
/// is a reference: `identifier` names a row of any of several tables.
pub fn e2ee_system_tables_v1() -> Schema {
    let space = |rest: &[Col]| -> Vec<Col> {
        [req("scopeId", Id), req("identifier", Id)]
            .into_iter()
            .chain(rest.iter().copied())
            .collect()
    };
    let by_space: &[&[&str]] = &[&["scopeId", "identifier"]];
    let device_keys: Vec<Col> = std::iter::once(req("deviceId", Id))
        .chain(DEVICE_KEY_COLUMNS)
        .collect();
    let device_requests: Vec<Col> = DEVICE_KEY_COLUMNS
        .into_iter()
        .chain([req("nonceCommitment", Bytes)])
        .collect();
    let private_successors: Vec<Col> = SUCCESSOR_COLUMNS
        .into_iter()
        .chain([
            req("verification", Bytes),
            req("history", Bytes),
            req("deliveries", Bytes),
            req("signature", Bytes),
        ])
        .collect();
    let public_successors: Vec<Col> = SUCCESSOR_COLUMNS
        .into_iter()
        .chain([req("signature", Bytes)])
        .collect();
    let recovery_roots: Vec<Col> = [
        req("accountId", Id),
        req("signerId", Id),
        req("epochId", Id),
    ]
    .into_iter()
    .chain(DEVICE_KEY_COLUMNS)
    .chain([req("signature", Bytes)])
    .collect();
    let tables: Vec<(&str, TableSchema)> = vec![
        (
            MEMBERS,
            table(
                &space(&[req("accountId", Id)]),
                &["accountId"],
                &[&["scopeId", "identifier", "accountId"]],
            ),
        ),
        (
            SPACES,
            table(
                &space(&[
                    req("creatorAccountId", Id),
                    req("deviceId", Id),
                    req("accountEpochId", Id),
                    req("epochId", Id),
                    req("mechanism", Text),
                    req("version", Number),
                    req("verification", Bytes),
                    req("accountEnvelope", Bytes),
                    req("signature", Bytes),
                ]),
                &[],
                by_space,
            ),
        ),
        (
            SPACE_SUCCESSORS,
            table(
                &space(&[
                    req("predecessor", Id),
                    req("historyEpochId", Id),
                    req("epochId", Id),
                    req("authorAccountId", Id),
                    req("authorDeviceId", Id),
                    req("authorEpochId", Id),
                    req("verification", Bytes),
                    req("history", Bytes),
                    req("accountEnvelope", Bytes),
                    req("signature", Bytes),
                ]),
                &[],
                &[&["scopeId", "identifier", "predecessor"]],
            ),
        ),
        (
            SPACE_DELIVERIES,
            table(
                &space(&[
                    req("keyEpochId", Id),
                    req("senderAccountId", Id),
                    req("recipientAccountId", Id),
                    req("recipientAccountEpochId", Id),
                    req("envelope", Bytes),
                ]),
                &["recipientAccountId"],
                &[
                    &["scopeId", "identifier", "keyEpochId"],
                    &["scopeId", "identifier", "recipientAccountId", "keyEpochId"],
                ],
            ),
        ),
        (DEVICE_REQUESTS, table(&device_requests, &[], &[])),
        (DEVICE_KEYS, table(&device_keys, &["deviceId"], &[])),
        (
            ACCOUNT_IDENTITIES,
            table(
                &[
                    req("ledgerVersion", Number),
                    req("generation", Number),
                    req("deviceId", Id),
                    req("epochId", Id),
                    req("envelope", Bytes),
                    req("verification", Bytes),
                ],
                &["deviceId"],
                &[],
            ),
        ),
        (
            ACCOUNT_ROOTS,
            table(
                &[
                    req("ledgerVersion", Number),
                    req("generation", Number),
                    req("accountId", Id),
                    req("deviceId", Id),
                    req("epochId", Id),
                    req("kind", Text),
                    opt("deviceAccountPublicKey", Bytes),
                    opt("deviceAccountSignature", Bytes),
                ],
                &["accountId", "deviceId"],
                &[],
            ),
        ),
        (
            DEVICE_CHALLENGES,
            table(
                &[
                    req("deviceId", Id),
                    req("epochId", Id),
                    req("envelope", Bytes),
                    req("nonce", Bytes),
                    req("signerId", Id),
                    req("signature", Bytes),
                ],
                &["deviceId"],
                &[],
            ),
        ),
        (
            DEVICE_PROOFS,
            table(
                &[
                    req("challengeId", Id),
                    req("proof", Bytes),
                    req("nonce", Bytes),
                    req("signature", Bytes),
                ],
                &[],
                &[],
            ),
        ),
        (
            DEVICE_APPROVALS,
            table(
                &[
                    req("challengeId", Id),
                    req("signerId", Id),
                    req("verification", Bytes),
                    req("signature", Bytes),
                ],
                &[],
                &[],
            ),
        ),
        (
            DEVICE_DELIVERIES,
            table(
                &[
                    req("challengeId", Id),
                    req("envelope", Bytes),
                    req("verification", Bytes),
                ],
                &[],
                &[],
            ),
        ),
        (
            PUBLIC_DEVICE_APPROVALS,
            table(
                &[
                    req("accountId", Id),
                    req("epochId", Id),
                    req("deviceId", Id),
                    req("signerId", Id),
                    req("signature", Bytes),
                    opt("recoveryRootId", Id),
                    opt("recoverySignature", Bytes),
                ],
                &["accountId", "deviceId"],
                &[],
            ),
        ),
        (
            ACCOUNT_SUCCESSORS,
            table(&private_successors, &["accountId"], &[]),
        ),
        (
            PUBLIC_ACCOUNT_SUCCESSORS,
            table(&public_successors, &["accountId"], &[]),
        ),
        (RECOVERY_ROOTS, table(&recovery_roots, &["accountId"], &[])),
        (
            RECOVERY_DELIVERIES,
            table(
                &[
                    req("rootId", Id),
                    req("epochId", Id),
                    req("envelope", Bytes),
                ],
                &[],
                &[],
            ),
        ),
        (
            DEVICE_REMOVAL_REQUESTS,
            table(
                &[
                    req("accountId", Id),
                    req("epochId", Id),
                    req("deviceId", Id),
                    req("signature", Bytes),
                ],
                &["accountId", "deviceId"],
                &[],
            ),
        ),
        (
            ACCOUNT_KEYS,
            table(
                &[
                    req("accountId", Id),
                    req("epochId", Id),
                    req("signerId", Id),
                    req("mechanism", Text),
                    req("version", Number),
                    req("publicKey", Bytes),
                    req("signature", Bytes),
                ],
                &["accountId"],
                &[],
            ),
        ),
        (
            COMMITMENTS,
            table(
                &[
                    req("accountId", Id),
                    req("subjectKind", Text),
                    req("subjectId", Id),
                    req("mechanism", Text),
                    req("version", Number),
                    req("commitment", Bytes),
                    req("signature", Bytes),
                ],
                &["accountId"],
                &[],
            ),
        ),
    ];
    tables
        .into_iter()
        .map(|(name, schema)| (TableName::from(name), schema))
        .collect()
}

/// The test fixture version's added table.
#[cfg(feature = "testing")]
pub const TEST_EVENTS: &str = "__e2ee_test_events";

// The released versions, oldest first. Entries are append-only: each
// successor adds tables or optional columns to its predecessor, and a
// released entry never changes. Position + 1 is the version in
// jazz.app.json.
fn released_fragments() -> Vec<Schema> {
    vec![e2ee_system_tables_v1()]
}

// The released versions, then (with the `testing` feature) the test
// fixture, built on the newest release. The fixture is always last, so the
// released list is a prefix of this one and a new release never takes the
// fixture's number from a stored file.
static FRAGMENTS: LazyLock<Vec<Schema>> = LazyLock::new(|| {
    #[cfg_attr(not(feature = "testing"), allow(unused_mut))]
    let mut fragments = released_fragments();
    #[cfg(feature = "testing")]
    {
        let mut schema = fragments.last().expect("one release").clone();
        for (_, table, column) in crate::schema::system_table_column_additions()
            .filter(|(added, _, _)| *added == crate::schema::SystemTablesAddition::TestFixture)
        {
            schema
                .get_mut(&TableName::from(table))
                .unwrap()
                .columns
                .columns
                .push(column);
        }
        schema.insert(
            TableName::from(TEST_EVENTS),
            table(&[req("event", Text)], &[], &[]),
        );
        fragments.push(schema);
    }
    fragments
});

/// The system tables version `schema` carries, as `jazz.app.json` numbers
/// it: `None` when it has no system tables. Refuses tables that match no
/// version this build knows.
pub fn system_tables_version(schema: &Schema) -> Result<Option<usize>, String> {
    fragment_version(schema).map(|version| version.map(FragmentVersion::number))
}

/// The newest system tables version this build knows: the test fixture's
/// with the `testing` feature.
pub fn latest_system_tables_version() -> usize {
    FragmentVersion::latest().number()
}

/// The newest system tables version Jazz released.
pub fn latest_released_system_tables_version() -> usize {
    FRAGMENTS.len() - usize::from(cfg!(feature = "testing"))
}

/// The test-only system tables version: one past the newest release. It
/// adds the optional `label` column to the members table and the
/// `__e2ee_test_events(event)` table.
#[cfg(feature = "testing")]
pub fn test_fixture_system_tables_version() -> usize {
    FRAGMENTS.len()
}

/// `schema` with the system tables of `version`, or an error naming a
/// version this build does not know.
pub fn with_system_tables_version(schema: &Schema, version: usize) -> Result<Schema, String> {
    FragmentVersion::known(version).map(|version| version.add_to(schema))
}

/// `__e2ee_merge_resolutions` (protocol §1.3). `at` is a seq, which the
/// protocol keeps unsigned and Jazz stores as a signed 64-bit integer like
/// the fragment's other numbers.
///
/// - **Index.** Protocol §1.3 indexes `(tableId, branch, rowId, columnId,
///   at)` to find a cell's newest mark. A `bytes` column cannot order a
///   composite index, so `branch` is left out: the index narrows to one
///   cell's rows on every branch, and the lookup filters `branch` among
///   them (a row has few branches).
/// - **Unique key.** Schemas declare no unique constraints. The key
///   `(tableId, branch, rowId, columnId, at, role)` holds because only Core inserts a
///   mark, once per merged write, and the resolution insert rule (R20)
///   refuses a second resolution (`already-resolved`).
pub fn merge_resolutions_table() -> TableSchema {
    table(
        &[
            req("tableId", Id),
            req("branch", Bytes),
            req("rowId", Id),
            req("columnId", Id),
            req("at", Number),
            req("role", Text),
            opt("base", Bytes),
            opt("held", Bytes),
            opt("sent", Bytes),
            opt("chain", Bytes),
            req("inputs", Bytes),
            opt("kind", Text),
            opt("value", Bytes),
        ],
        &[],
        &[&["tableId", "rowId", "columnId", "at"]],
    )
}

// The versions of `__e2ee_merge_resolutions`, append-only like
// [`FRAGMENTS`]: each successor may add optional columns or indexes to its
// predecessor (an ordered branch digest, say), and position + 1 is its
// version. A version that carries the table keeps it at its version or a
// later one. The loaders add version 1; a later version will need its
// number recorded in the app file, as `systemTablesVersion` records the
// fragment's.
static MERGE_TABLES: LazyLock<Vec<TableSchema>> = LazyLock::new(|| vec![merge_resolutions_table()]);

/// Whether this build knows encrypted text columns and their system table:
/// the `e2ee-text-merge` gate, until they ship.
const TEXT_MERGES: bool = super::encryption::TEXT_MERGES_ON_ENCRYPTED_COLUMNS;

/// Whether an app schema declares an encrypted text column: a stored
/// `bytes` column with a text strategy (the loaders and deploy check that
/// it is one of an entry's encrypted columns). Such a version carries
/// `__e2ee_merge_resolutions`, and so does every version after it.
pub fn declares_text_merges(schema: &Schema) -> bool {
    TEXT_MERGES
        && schema.iter().any(|(name, table)| {
            !is_system_table(name.as_str())
                && table
                    .columns
                    .columns
                    .iter()
                    .any(ColumnDescriptor::is_sealed_text)
        })
}

/// Whether `schema` holds `__e2ee_merge_resolutions`.
pub fn has_merge_resolutions(schema: &Schema) -> bool {
    schema.contains_key(&TableName::from(MERGE_RESOLUTIONS))
}

/// The system tables a version carries: a fragment of [`FRAGMENTS`] and,
/// once the app has declared an encrypted text column, a version of
/// `__e2ee_merge_resolutions` ([`MERGE_TABLES`]; 0 for none). Ordered as a
/// product: a version is at least another when it has at least its
/// fragment and at least its merge table, so a step that drops the merge
/// table, or goes to an older one, is a downgrade like one that goes to an
/// older fragment, and the rule that the system tables stay once added
/// covers it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::tools::deployment) struct FragmentVersion {
    number: usize,
    merges: usize,
}

impl PartialOrd for FragmentVersion {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        use std::cmp::Ordering::*;
        match (
            self.number.cmp(&other.number),
            self.merges.cmp(&other.merges),
        ) {
            (Equal, Equal) => Some(Equal),
            (Less | Equal, Less | Equal) => Some(Less),
            (Greater | Equal, Greater | Equal) => Some(Greater),
            _ => None,
        }
    }
}

/// Whether `to` keeps everything `from` has: no older fragment, no dropped
/// merge table. Incomparable versions (an older fragment that gains the
/// merge table) do not.
pub(in crate::tools::deployment) fn keeps(
    from: Option<FragmentVersion>,
    to: Option<FragmentVersion>,
) -> bool {
    matches!(
        from.partial_cmp(&to),
        Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
    )
}

impl FragmentVersion {
    pub(super) const V1: Self = Self {
        number: 1,
        merges: 0,
    };

    pub(super) fn latest() -> Self {
        Self {
            number: FRAGMENTS.len(),
            merges: 0,
        }
    }

    /// This fragment, with version 1 of `__e2ee_merge_resolutions` when
    /// `merges` and the fragment has none yet; a version it has stays.
    pub(super) fn with_merges(self, merges: bool) -> Self {
        Self {
            merges: match (TEXT_MERGES && merges, self.merges) {
                (false, _) => 0,
                (true, 0) => 1,
                (true, version) => version,
            },
            ..self
        }
    }

    /// Whether this version carries `__e2ee_merge_resolutions`.
    pub(in crate::tools::deployment) fn merges(self) -> bool {
        self.merges > 0
    }

    pub(super) fn known(number: usize) -> Result<Self, String> {
        if (1..=FRAGMENTS.len()).contains(&number) {
            Ok(Self { number, merges: 0 })
        } else {
            Err(format!(
                "unknown system tables version {number}; upgrade the loader"
            ))
        }
    }

    pub(super) fn number(self) -> usize {
        self.number
    }

    /// The system tables of this version.
    fn tables(self) -> Schema {
        let mut tables = FRAGMENTS[self.number - 1].clone();
        if self.merges > 0 {
            tables.insert(
                TableName::from(MERGE_RESOLUTIONS),
                MERGE_TABLES[self.merges - 1].clone(),
            );
        }
        tables
    }

    pub(super) fn add_to(self, schema: &Schema) -> Schema {
        let mut schema = schema.clone();
        schema.extend(self.tables());
        schema
    }
}

/// Add the original system tables to a schema.
pub fn with_e2ee_fragment(schema: &Schema) -> Schema {
    FragmentVersion::V1.add_to(schema)
}

/// Check the system tables and app references to them.
pub fn check_e2ee_fragment(schema: &Schema) -> Result<bool, String> {
    fragment_version(schema).map(|version| version.is_some())
}

/// Recognize a published version by its exact tables, ignoring derived policies.
pub(in crate::tools::deployment) fn fragment_version(
    schema: &Schema,
) -> Result<Option<FragmentVersion>, String> {
    for (name, table) in schema.iter() {
        if is_system_table(name.as_str()) {
            continue;
        }
        if let Some(column) = table
            .columns
            .columns
            .iter()
            .find(|c| c.references.is_some_and(|t| is_system_table(t.as_str())))
        {
            return Err(format!(
                "column {name}.{} references {}, a Jazz system table; an app table may not \
                 reference one",
                column.name_str(),
                column.references.expect("found above")
            ));
        }
    }
    if !super::has_system_tables(schema) {
        return Ok(None);
    }
    let system: Schema = schema
        .iter()
        .filter(|(name, _)| is_system_table(name.as_str()))
        .map(|(name, given)| {
            let mut table = given.clone();
            table.policies = TablePolicies::default();
            (*name, table)
        })
        .collect();
    // `__e2ee_merge_resolutions` rides on any fragment, in a build that
    // knows it; a build without the gate refuses it as an unknown table.
    let mut system = system;
    let mut merges = 0;
    if TEXT_MERGES && let Some(table) = system.remove(&TableName::from(MERGE_RESOLUTIONS)) {
        merges = 1 + MERGE_TABLES
            .iter()
            .position(|known| *known == table)
            .ok_or_else(|| {
                format!(
                    "table {MERGE_RESOLUTIONS} is not a definition of Jazz's system table; \
                     unknown system table fragment: upgrade the server"
                )
            })?;
    }
    if let Some(index) = FRAGMENTS.iter().position(|tables| *tables == system) {
        return Ok(Some(FragmentVersion {
            number: index + 1,
            merges,
        }));
    }
    let closest = FRAGMENTS
        .iter()
        .find(|tables| tables.keys().eq(system.keys()))
        .unwrap_or(&FRAGMENTS[0]);
    let detail = if let Some(name) = system.keys().find(|name| !closest.contains_key(name)) {
        format!("table {name} has the reserved prefix `{SYSTEM_TABLE_PREFIX}`")
    } else if let Some(name) = closest.keys().find(|name| !system.contains_key(name)) {
        format!("the schema has Jazz's system tables but lacks {name}")
    } else {
        let (name, _) = system
            .iter()
            .find(|(name, given)| closest[*name] != **given)
            .unwrap();
        format!("table {name} is not the definition of Jazz's system table")
    };
    Err(format!(
        "{detail}; unknown system table fragment: upgrade the server"
    ))
}

/// Derive only Jazz's additive steps from two known fragments. Deployment
/// and the source loader both use this list, including for a first install.
pub(in crate::tools::deployment) fn upgrade_lenses(
    from: Option<FragmentVersion>,
    to: Option<FragmentVersion>,
) -> Vec<PublishTableLens> {
    if from == to {
        return Vec::new();
    }
    let Some(to) = to else {
        return Vec::new();
    };
    let before = from.map(FragmentVersion::tables);
    let before = before.as_ref();
    to.tables()
        .iter()
        .filter_map(|(name, table)| {
            let old = before.and_then(|s| s.get(name));
            let mut operations = Vec::new();
            if let Some(old) = old {
                for column in &table.columns.columns {
                    if old.columns.column(column.name_str()).is_none() {
                        assert!(
                            column.nullable,
                            "system table upgrades add only optional columns"
                        );
                        operations.push(PublishLensOp::Introduce {
                            column: column.name_str().to_owned(),
                            column_type: column.column_type.clone(),
                            value: Value::Null,
                        });
                    }
                }
                if operations.is_empty() {
                    return None;
                }
            }
            Some(PublishTableLens {
                table: name.as_str().to_owned(),
                added: old.is_none(),
                removed: false,
                renamed_from: None,
                operations,
            })
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Derived policies
// ---------------------------------------------------------------------------

fn me() -> PolicyValue {
    PolicyValue::SessionRef(vec!["user".to_owned()])
}

fn this(column: &str) -> PolicyValue {
    PolicyValue::SessionRef(vec![OUTER_ROW.to_owned(), column.to_owned()])
}

fn eq(column: &str, value: PolicyValue) -> PolicyExpr {
    PolicyExpr::Cmp {
        column: column.to_owned(),
        op: CmpOp::Eq,
        value,
    }
}

/// `column = this.column`.
fn same(column: &str) -> PolicyExpr {
    eq(column, this(column))
}

fn literal(column: &str, value: Value) -> PolicyExpr {
    eq(column, PolicyValue::Literal(value))
}

fn exists(table: &str, conditions: Vec<PolicyExpr>) -> PolicyExpr {
    PolicyExpr::Exists {
        table: table.to_owned(),
        condition: Box::new(PolicyExpr::And(conditions)),
    }
}

/// The row was written by the session's account.
fn created_by_me() -> PolicyExpr {
    eq("$createdBy.account", me())
}

/// A public table's rows: readable by every `device-account` or `external`
/// session (protocol R10).
fn public() -> PolicyExpr {
    PolicyExpr::SessionInList {
        path: vec!["authMode".to_owned()],
        values: vec![
            Value::Text("device-account".to_owned()),
            Value::Text("external".to_owned()),
        ],
    }
}

/// A device request of the session's account whose row id (the device
/// id) is this row's `column`.
fn own_request(column: &str) -> PolicyExpr {
    exists(
        DEVICE_REQUESTS,
        vec![eq("id", this(column)), created_by_me()],
    )
}

/// `member(account)` of protocol §1.4: a member row of the checked row's
/// space for `account`.
fn member(account: PolicyValue) -> PolicyExpr {
    exists(
        MEMBERS,
        vec![
            same("scopeId"),
            same("identifier"),
            eq("accountId", account),
        ],
    )
}

fn inherits_from(operation: Operation, tables: &[String]) -> PolicyExpr {
    PolicyExpr::InheritsFrom {
        operation,
        table_column: "scopeId".to_owned(),
        id_column: "identifier".to_owned(),
        tables: tables.to_vec(),
        branch_column: None,
    }
}

/// R19's read rule (protocol §1.3, §1.4): a row of
/// `__e2ee_merge_resolutions` is readable iff the session may read its
/// target row, the row `rowId` of the encrypted table whose catalogue
/// identity is `tableId`, on the branch `branch` names.
fn reads_target(tables: &[String]) -> PolicyExpr {
    PolicyExpr::InheritsFrom {
        operation: Operation::Select,
        table_column: "tableId".to_owned(),
        id_column: "rowId".to_owned(),
        tables: tables.to_vec(),
        branch_column: Some("branch".to_owned()),
    }
}

/// `read(row) and update(row)` of protocol §1.4: the session may read the
/// space row and save it unchanged.
fn manages(tables: &[String]) -> [PolicyExpr; 2] {
    [
        inherits_from(Operation::Select, tables),
        inherits_from(Operation::Update, tables),
    ]
}

/// `creator(row)` of protocol §1.4: this very transaction inserts the
/// space row, created by the session. It reads the space row as raw
/// evidence, not through the space table's read policy.
fn creator(tables: &[String]) -> PolicyExpr {
    PolicyExpr::Or(
        tables
            .iter()
            .map(|table| {
                PolicyExpr::And(vec![
                    eq(
                        "scopeId",
                        PolicyValue::TableIdentity {
                            table: table.clone(),
                        },
                    ),
                    exists(
                        table,
                        vec![
                            eq("id", this("identifier")),
                            created_by_me(),
                            PolicyExpr::InsertedByThisTransaction,
                        ],
                    ),
                ])
            })
            .collect(),
    )
}

/// Policies of a table whose rows are inserted and read only: no update
/// and no delete (protocol R1).
fn immutable(select: PolicyExpr, insert: PolicyExpr) -> TablePolicies {
    TablePolicies {
        select: OperationPolicy::using(select),
        insert: OperationPolicy::with_check(insert),
        update: OperationPolicy::using_and_check(PolicyExpr::False, PolicyExpr::False),
        delete: OperationPolicy::using(PolicyExpr::False),
        ..TablePolicies::default()
    }
}

/// The space tables named as a `scope` by `entries`, sorted and distinct:
/// the candidates every space-table policy reaches through. Refuses none,
/// an unknown table and a system table.
pub fn space_tables(
    schema: &Schema,
    entries: &BTreeMap<String, EncryptionEntry>,
) -> Result<Vec<String>, String> {
    let tables: BTreeSet<&str> = entries.values().map(|e| e.scope.as_str()).collect();
    if tables.is_empty() {
        return Err("encryption is declared but no table names a space table (`scope`)".to_owned());
    }
    for table in &tables {
        if is_system_table(table) {
            return Err(format!(
                "`{table}` is a Jazz system table and can't be a space table (`scope`)"
            ));
        }
        if !schema.contains_key(&TableName::from(*table)) {
            return Err(format!("space table (`scope`) `{table}` is not a table"));
        }
    }
    Ok(tables.into_iter().map(str::to_owned).collect())
}

// ---------------------------------------------------------------------------
// System policies versions
// ---------------------------------------------------------------------------

/// The newest system policies version Jazz released (the app file's
/// `encryption.systemPolicies`). A released version's derived policies never
/// change: a change to what they allow is the next version, which an app
/// opts into, and it may differ only from that version on.
pub const LATEST_RELEASED_SYSTEM_POLICIES: u32 = 2;

/// The first system policies version that lets a member delete a space key
/// delivery its recipient has superseded (delivery compaction). Version 1,
/// the first release's, keeps every delivery.
pub const COMPACTION_SYSTEM_POLICIES: u32 = 2;

/// The first system policies version that lets an account write a
/// `rotate-keys` successor (protocol §2.13): a new account epoch with no
/// target, which moves the account key to post-quantum keys. Version 1, the
/// first release's, allows only `remove-device` and `retire-recovery-root`.
pub const ROTATE_KEYS_SYSTEM_POLICIES: u32 = 2;

/// The system policies version whose rules `permissions` carry for Jazz's
/// system tables, read from the rules themselves: a bundle stores no
/// version beside them. `None` when it has no system tables.
pub fn bundled_system_policies(permissions: &Permissions) -> Option<u32> {
    // Versions 1 and 2 differ in a key delivery's DELETE rule, which
    // version 1 derives as `false`, and in the account successors' INSERT
    // rule, which allows `rotate-keys` from version 2; the DELETE rule is
    // enough to tell them apart. A later version must be told apart here.
    const _: () = assert!(LATEST_RELEASED_SYSTEM_POLICIES == 2);
    let deliveries = permissions.get(&TableName::from(SPACE_DELIVERIES))?;
    Some(
        if deliveries.delete == OperationPolicy::using(PolicyExpr::False) {
            1
        } else {
            COMPACTION_SYSTEM_POLICIES
        },
    )
}

/// The newest system policies version this build derives.
pub fn latest_system_policies() -> u32 {
    LATEST_RELEASED_SYSTEM_POLICIES
}

/// The code of an [`UnsupportedSystemPolicies`] refusal: the deploy's
/// HTTP `code`. The loaders' JavaScript `error.code` is
/// [`UNSUPPORTED_SYSTEM_POLICIES_JS_CODE`].
pub const UNSUPPORTED_SYSTEM_POLICIES_CODE: &str = "unsupported_system_policies";

/// The JavaScript `error.code` of an [`UnsupportedSystemPolicies`] refusal
/// by the loaders.
pub const UNSUPPORTED_SYSTEM_POLICIES_JS_CODE: &str = "JAZZ_UNSUPPORTED_SYSTEM_POLICIES";

/// A system policies version newer than this build derives. The app is not
/// wrong: this Jazz is older than it, and refuses it rather than derive
/// another version's rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnsupportedSystemPolicies {
    /// The version asked for.
    pub version: u32,
    /// The newest version this build derives.
    pub newest: u32,
}

impl UnsupportedSystemPolicies {
    /// The refusal, saying to upgrade `component` (the loader, the server).
    pub fn message(&self, component: &str) -> String {
        format!(
            "system policies version {} is newer than this {component} supports (up to {}): \
             upgrade the {component}",
            self.version, self.newest
        )
    }
}

/// Whether this build derives system policies `version`: `Err` when it is
/// newer than the newest one. Zero is no version at all; callers refuse it
/// as invalid before asking.
pub fn supports_system_policies(version: u32) -> Result<(), UnsupportedSystemPolicies> {
    let newest = latest_system_policies();
    if version > newest {
        return Err(UnsupportedSystemPolicies { version, newest });
    }
    Ok(())
}

/// Refuses a system policies version this build does not derive. Every
/// side derives through it, so it names no component: the loaders and the
/// deploy refuse such a version first, each saying what to upgrade.
pub fn check_system_policies(version: u32) -> Result<(), String> {
    if version == 0 {
        return Err("system policies version 0 is not a version".to_owned());
    }
    supports_system_policies(version).map_err(|unsupported| {
        format!(
            "system policies version {} is newer than this Jazz derives (up to {}): upgrade Jazz",
            unsupported.version, unsupported.newest
        )
    })
}

/// The policies of every system table, derived from the app's encryption
/// declarations for `schema` (one schema version): protocol R1–R17, with
/// `InheritsFrom` reaching the space tables `entries` name as `scope`.
/// The same on every side, so the loaders and the server compute the same
/// permissions bundle. The app writes none of them.
///
/// `settings` decide whether an account identity may be inserted at a
/// generation above 0 (`allowAccountReset`, protocol §2.11). What R5 and
/// R6 read of Jazz's account registry (an account's founder, a root's
/// kind) and an identity's predecessor generation is checked by core
/// beside these policies. `systemPolicies` picks the version of these
/// rules; an unknown one is refused, never derived as another.
pub fn derive_e2ee_policies(
    schema: &Schema,
    entries: &BTreeMap<String, EncryptionEntry>,
    settings: &EncryptionSettings,
) -> Result<Permissions, String> {
    check_system_policies(settings.system_policies)?;
    if !check_e2ee_fragment(schema)? {
        return Err("encryption is declared but the schema lacks Jazz's system tables".to_owned());
    }
    let tables = space_tables(schema, entries)?;
    let manages_conditions = manages(&tables);
    let manages = PolicyExpr::And(manages_conditions.to_vec());
    let me_member = member(me());
    let mut policies = Permissions::new();
    let mut put = |name: &str, table: TablePolicies| {
        policies.insert(TableName::from(name), table);
    };

    // Space tables (R12–R17).
    put(
        MEMBERS,
        TablePolicies {
            select: OperationPolicy::using(PolicyExpr::Or(vec![
                eq("accountId", me()),
                me_member.clone(),
            ])),
            insert: OperationPolicy::with_check(PolicyExpr::Or(vec![
                manages.clone(),
                PolicyExpr::And(vec![eq("accountId", me()), creator(&tables)]),
            ])),
            update: OperationPolicy::using_and_check(PolicyExpr::False, PolicyExpr::False),
            delete: OperationPolicy::using(PolicyExpr::Or(vec![
                eq("accountId", me()),
                manages.clone(),
            ])),
            ..TablePolicies::default()
        },
    );
    let create_or_rotate = |author: &str| {
        let mut conditions = vec![me_member.clone()];
        conditions.extend(manages_conditions.clone());
        conditions.push(eq(author, me()));
        conditions.push(created_by_me());
        PolicyExpr::And(conditions)
    };
    put(
        SPACES,
        immutable(me_member.clone(), create_or_rotate("creatorAccountId")),
    );
    put(
        SPACE_SUCCESSORS,
        immutable(me_member.clone(), create_or_rotate("authorAccountId")),
    );
    let mut deliveries = immutable(
        me_member.clone(),
        PolicyExpr::And(vec![
            me_member.clone(),
            member(this("recipientAccountId")),
            eq("senderAccountId", me()),
            created_by_me(),
        ]),
    );
    // From version 2, a delivery is deleted once superseded: by a member,
    // when an ordinary rotation (one whose `history` wraps this very
    // version) follows its version. Core checks the recipient beside this
    // policy: it holds a later version that a run of such rotations
    // reaches, or is no longer a member (protocol R1). Version 1 keeps
    // every delivery.
    if settings.system_policies >= COMPACTION_SYSTEM_POLICIES {
        deliveries.delete = OperationPolicy::using(PolicyExpr::And(vec![
            me_member.clone(),
            exists(
                SPACE_SUCCESSORS,
                vec![
                    same("scopeId"),
                    same("identifier"),
                    eq("predecessor", this("keyEpochId")),
                    eq("historyEpochId", this("keyEpochId")),
                ],
            ),
        ]));
    }
    put(SPACE_DELIVERIES, deliveries);

    // Account and device tables (R2–R11). They check access only; clients
    // authenticate every record on replay.
    put(DEVICE_REQUESTS, immutable(created_by_me(), created_by_me()));
    put(
        DEVICE_KEYS,
        immutable(
            public(),
            PolicyExpr::And(vec![
                created_by_me(),
                exists(
                    DEVICE_REQUESTS,
                    std::iter::once(eq("id", this("deviceId")))
                        .chain(std::iter::once(created_by_me()))
                        .chain(DEVICE_KEY_COLUMNS.iter().map(|(column, _, _)| same(column)))
                        .collect(),
                ),
            ]),
        ),
    );
    put(
        ACCOUNT_IDENTITIES,
        immutable(
            created_by_me(),
            PolicyExpr::And(vec![
                created_by_me(),
                literal("ledgerVersion", Value::BigInt(1)),
                own_request("deviceId"),
                {
                    // The first identity is the account's own row id; a
                    // reset is a later generation, by a session that isn't
                    // a device-account session, when the app allows resets.
                    let first = PolicyExpr::And(vec![
                        literal("generation", Value::BigInt(0)),
                        eq("id", me()),
                    ]);
                    if settings.allow_account_reset {
                        PolicyExpr::Or(vec![
                            first,
                            PolicyExpr::And(vec![
                                PolicyExpr::Cmp {
                                    column: "generation".to_owned(),
                                    op: CmpOp::Gt,
                                    value: PolicyValue::Literal(Value::BigInt(0)),
                                },
                                PolicyExpr::SessionCmp {
                                    path: vec!["authMode".to_owned()],
                                    op: CmpOp::Ne,
                                    value: Value::Text("device-account".to_owned()),
                                },
                            ]),
                        ])
                    } else {
                        first
                    }
                },
            ]),
        ),
    );
    put(
        ACCOUNT_ROOTS,
        immutable(
            public(),
            PolicyExpr::And(vec![
                eq("accountId", me()),
                created_by_me(),
                exists(
                    ACCOUNT_IDENTITIES,
                    vec![
                        same("deviceId"),
                        same("epochId"),
                        same("generation"),
                        same("ledgerVersion"),
                        created_by_me(),
                        PolicyExpr::InsertedByThisTransaction,
                    ],
                ),
            ]),
        ),
    );
    put(
        DEVICE_CHALLENGES,
        immutable(
            created_by_me(),
            PolicyExpr::And(vec![created_by_me(), own_request("deviceId")]),
        ),
    );
    let own_challenge = || {
        exists(
            DEVICE_CHALLENGES,
            vec![eq("id", this("challengeId")), created_by_me()],
        )
    };
    for table in [DEVICE_PROOFS, DEVICE_APPROVALS, DEVICE_DELIVERIES] {
        put(
            table,
            immutable(
                created_by_me(),
                PolicyExpr::And(vec![created_by_me(), own_challenge()]),
            ),
        );
    }
    put(
        PUBLIC_DEVICE_APPROVALS,
        immutable(
            public(),
            PolicyExpr::And(vec![
                eq("accountId", me()),
                created_by_me(),
                // The private approval with the same row id, inserted with
                // it (protocol R8).
                exists(
                    DEVICE_APPROVALS,
                    vec![
                        eq("id", this("id")),
                        created_by_me(),
                        PolicyExpr::InsertedByThisTransaction,
                    ],
                ),
                own_request("signerId"),
                own_request("deviceId"),
                PolicyExpr::Or(vec![
                    PolicyExpr::IsNull {
                        column: "recoveryRootId".to_owned(),
                    },
                    exists(
                        RECOVERY_ROOTS,
                        vec![eq("id", this("recoveryRootId")), eq("accountId", me())],
                    ),
                ]),
            ]),
        ),
    );
    // The target columns match `action`; a removed device's request is
    // the account's own. That a retired recovery root is the account's own
    // is in an ID list, which no policy reads; clients check it on replay.
    let successor = || {
        vec![
            eq("accountId", me()),
            created_by_me(),
            own_request("signerId"),
            PolicyExpr::Or(
                vec![
                    PolicyExpr::And(vec![
                        literal("action", Value::Text("remove-device".to_owned())),
                        own_request("removedDeviceId"),
                    ]),
                    PolicyExpr::And(vec![
                        literal("action", Value::Text("retire-recovery-root".to_owned())),
                        PolicyExpr::IsNull {
                            column: "removedDeviceId".to_owned(),
                        },
                    ]),
                ]
                .into_iter()
                // From version 2, a new epoch with no target, delivered to
                // post-quantum keys (protocol §2.13). Version 1 is the first
                // release's and allows only the two actions above.
                .chain(
                    (settings.system_policies >= ROTATE_KEYS_SYSTEM_POLICIES).then(|| {
                        PolicyExpr::And(vec![
                            literal("action", Value::Text("rotate-keys".to_owned())),
                            PolicyExpr::IsNull {
                                column: "removedDeviceId".to_owned(),
                            },
                        ])
                    }),
                )
                .collect(),
            ),
        ]
    };
    put(
        ACCOUNT_SUCCESSORS,
        immutable(created_by_me(), PolicyExpr::And(successor())),
    );
    put(
        PUBLIC_ACCOUNT_SUCCESSORS,
        immutable(
            public(),
            PolicyExpr::And(
                successor()
                    .into_iter()
                    // The private successor with the same row id, inserted
                    // with it (protocol R8).
                    .chain([exists(
                        ACCOUNT_SUCCESSORS,
                        vec![
                            eq("id", this("id")),
                            created_by_me(),
                            PolicyExpr::InsertedByThisTransaction,
                        ],
                    )])
                    .collect(),
            ),
        ),
    );
    put(
        RECOVERY_DELIVERIES,
        immutable(
            created_by_me(),
            PolicyExpr::And(vec![
                created_by_me(),
                exists(
                    RECOVERY_ROOTS,
                    vec![eq("id", this("rootId")), eq("accountId", me())],
                ),
            ]),
        ),
    );
    for (table, requester) in [
        (RECOVERY_ROOTS, "signerId"),
        (DEVICE_REMOVAL_REQUESTS, "deviceId"),
        (ACCOUNT_KEYS, "signerId"),
    ] {
        put(
            table,
            immutable(
                public(),
                PolicyExpr::And(vec![
                    eq("accountId", me()),
                    created_by_me(),
                    own_request(requester),
                ]),
            ),
        );
    }
    put(
        COMMITMENTS,
        immutable(
            public(),
            PolicyExpr::And(vec![
                eq("accountId", me()),
                created_by_me(),
                PolicyExpr::Or(vec![
                    own_request("subjectId"),
                    exists(
                        RECOVERY_ROOTS,
                        vec![eq("id", this("subjectId")), eq("accountId", me())],
                    ),
                ]),
            ]),
        ),
    );
    #[cfg(feature = "testing")]
    if schema.contains_key(&TableName::from(TEST_EVENTS)) {
        put(TEST_EVENTS, immutable(PolicyExpr::False, PolicyExpr::False));
    }
    // Text merges (protocol §1.3, §5.7). A session reads a row iff it may
    // read the target row (R19), through every encrypted table. No policy
    // admits an insert: Core writes marks and copies as system writes, and
    // a session's resolution is admitted by Core's insert rule (R20,
    // `jazz_db::db::text_resolutions`), never by this policy. No writer
    // updates or deletes a row (the guard, H7).
    if has_merge_resolutions(schema) {
        let encrypted: Vec<String> = entries
            .keys()
            .filter(|table| {
                !is_system_table(table) && schema.contains_key(&TableName::new(table.as_str()))
            })
            .cloned()
            .collect();
        put(
            MERGE_RESOLUTIONS,
            immutable(reads_target(&encrypted), PolicyExpr::False),
        );
    }
    debug_assert_eq!(
        policies.keys().collect::<BTreeSet<_>>(),
        schema
            .keys()
            .filter(|table| is_system_table(table.as_str()))
            .collect::<BTreeSet<_>>()
    );
    Ok(policies)
}
