//! Shared schema, migration, read-view, permission and encryption-stage types.

use crate::ids::{MigrationLensId, RowUuid, SchemaVersionId};
use crate::schema::JazzSchema;
use jazz_types::records::Value;
use std::collections::{BTreeMap, BTreeSet};

/// What the app's core accepts of classical (non-post-quantum) device keys
/// in encrypted apps, with the positions from which each stricter stage
/// holds (`8_sync_protocol.md`, Encryption stage). A client never told one
/// reads its core as [`EncryptionStage::Accept`].
///
/// Each position is the authority's accepted position (the seq ledger reads
/// give rows) when the stage took effect: the newest position accepted
/// before the switch. A row accepted at or before it is history the stage
/// does not judge; a row accepted after it is. [`u64::MAX`] judges no
/// history (a core that cannot tell when the stage began).
///
/// Encoding `encryption-stage-v1`: postcard enum tags in declaration order
/// (`Accept` 0, `UnpublishedOnly` 1, `Refuse` 2), each position a postcard
/// varint, carried in the sync message's payload ([`EncryptionStages`]).
/// Append-only: never reorder or change a variant.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, serde::Deserialize, serde::Serialize,
)]
pub enum EncryptionStage {
    /// Classical device keys are accepted (the default).
    #[default]
    Accept,
    /// Classical keys only for devices that never published post-quantum
    /// keys, for rows accepted after `from`.
    UnpublishedOnly {
        /// Where the unpublished-only rule began.
        from: u64,
    },
    /// No classical keys for rows accepted after `from`; between
    /// `unpublished_from` and `from` the unpublished-only rule held.
    Refuse {
        /// Where the unpublished-only rule began (at most `from`).
        unpublished_from: u64,
        /// Where refusal began.
        from: u64,
    },
}

/// The encryption stage in force and the stricter stages it was lowered
/// from: the payload of the sync message `EncryptionStage` (tag 24,
/// encoding `encryption-stage-v1`).
///
/// A row accepted at position `p` is judged under the first entry of
/// `earlier` whose `through` is at least `p`, and otherwise under
/// `current` ([`Self::at`]). Rows accepted while a stricter stage was in
/// force keep its rules after the stage is lowered (E2EE §2.13: records
/// accepted at or before a cut keep the rules they were written under).
///
/// Encoding: `current` as [`EncryptionStage`], then `earlier` as a postcard
/// sequence (a varint length, then each entry's stage and `through`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, serde::Deserialize, serde::Serialize)]
pub struct EncryptionStages {
    /// The stage in force, for rows accepted after the last entry of
    /// `earlier`.
    pub current: EncryptionStage,
    /// The stages lowered from, oldest first, `through` strictly
    /// increasing; empty when the stage was never lowered.
    pub earlier: Vec<EarlierEncryptionStage>,
}

/// A stricter stage the app's backend lowered: it held for rows accepted
/// after the previous entry's `through` and at or before its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Deserialize, serde::Serialize)]
pub struct EarlierEncryptionStage {
    /// The stage and its cuts as they were when it was lowered.
    pub stage: EncryptionStage,
    /// The newest position the authority had accepted when it lowered the
    /// stage.
    pub through: u64,
}

impl From<EncryptionStage> for EncryptionStages {
    fn from(current: EncryptionStage) -> Self {
        Self {
            current,
            earlier: Vec::new(),
        }
    }
}

impl EncryptionStages {
    /// The stage a row accepted at `position` is judged under.
    pub fn at(&self, position: u64) -> EncryptionStage {
        self.earlier
            .iter()
            .find(|earlier| position <= earlier.through)
            .map_or(self.current, |earlier| earlier.stage)
    }
}

/// Hypothetical operation sent to a trusted serving authority.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum PermissionAdviceAction {
    /// Insert a candidate row.
    Insert {
        /// Table name.
        table: String,
        /// Candidate cells after client-side value encoding.
        cells: BTreeMap<String, Value>,
    },
    /// Read one current row.
    Read {
        /// Table name.
        table: String,
        /// Row id.
        row: RowUuid,
    },
    /// Update one current row.
    Update {
        /// Table name.
        table: String,
        /// Row id.
        row: RowUuid,
        /// Candidate patch. It is carried for forward-compatible exact
        /// update-check evaluation and is never echoed in the response.
        patch: BTreeMap<String, Value>,
    },
    /// Delete one current row.
    Delete {
        /// Table name.
        table: String,
        /// Row id.
        row: RowUuid,
    },
}

/// Advisory result of a permission preflight.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum PermissionAdvice {
    /// A trusted serving authority determined that the operation is allowed.
    Allowed,
    /// A trusted serving authority determined that the operation is denied.
    Denied,
    /// No trusted serving authority produced a final decision.
    Unknown,
}

/// Semantic read-view request carried over the wire before local resolution.
#[derive(
    Clone,
    Debug,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Deserialize,
    serde::Serialize,
)]
pub struct ReadViewSpec {
    /// Which branch/snapshot family this read observes.
    pub source: ReadViewSourceSpec,
    /// Include deleted root rows in reads and subscription coverage.
    #[serde(default)]
    pub include_deleted: bool,
}

pub use crate::model::branch::{
    BranchCodecError, BranchColumnValue, BranchKey, BranchSelector, BranchViewBase, SnapshotRef,
};

/// Wire source selected by a read view.
#[derive(
    Clone,
    Debug,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Deserialize,
    serde::Serialize,
)]
pub enum ReadViewSourceSpec {
    /// Current default branch/source.
    #[default]
    Current,
    /// A live branch head, optionally composed over one live or frozen base.
    BranchView {
        /// Named values for the requested head coordinate.
        head: BranchSelector,
        /// Optional single fallback source.
        base: Option<BranchViewBase>,
    },
    /// Snapshot ref resolved by the receiving node.
    Snapshot {
        /// Historic frontier to read.
        snapshot: SnapshotRef,
    },
}

/// Namespace used for migration-lens UUIDv5 ids.
const MIGRATION_LENS_NAMESPACE: uuid::Uuid = uuid::uuid!("5d13f9cb-8a10-5e0f-9a58-e56630a1dc22");

/// Compiled in-memory schema version whose durable/wire form is the public schema.
#[derive(Clone, Debug, PartialEq)]
pub struct SchemaVersion {
    /// Content-addressed id, equal to `schema.version_id()`.
    pub id: SchemaVersionId,
    /// Compiled runtime schema. Serialization emits its retained public schema.
    pub schema: JazzSchema,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct SchemaVersionWire {
    id: SchemaVersionId,
    /// Canonical public schema and PolicyExpr values encoded as JSON so public
    /// Value remains portable across both JSON storage and postcard transport
    /// serializers.
    public_schema_json: Vec<u8>,
}

fn durable_public_schema_json(schema: &JazzSchema) -> Result<Vec<u8>, String> {
    serde_json::to_vec(schema.public_schema()).map_err(|error| error.to_string())
}

fn compile_public_schema_json(bytes: &[u8]) -> Result<JazzSchema, String> {
    crate::model::public_schema_convert::decode_public_schema_json(bytes)
}

impl serde::Serialize for SchemaVersion {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let public_schema_json =
            durable_public_schema_json(&self.schema).map_err(serde::ser::Error::custom)?;
        let wire = SchemaVersionWire {
            id: self.id,
            public_schema_json,
        };
        wire.serialize(serializer)
    }
}

impl<'de> serde::Deserialize<'de> for SchemaVersion {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let SchemaVersionWire {
            id,
            public_schema_json,
        } = SchemaVersionWire::deserialize(deserializer)?;
        let schema =
            compile_public_schema_json(&public_schema_json).map_err(serde::de::Error::custom)?;
        // Keep identity validation at catalogue admission/open, where callers
        // receive the established domain error rather than a codec error.
        Ok(Self { id, schema })
    }
}

impl SchemaVersion {
    /// Construct a schema-version payload from a compiled schema.
    ///
    /// Durable or wire serialization requires the schema to retain the public
    /// source attached by the public-schema compiler.
    pub fn new(schema: JazzSchema) -> Self {
        Self {
            id: schema.version_id(),
            schema,
        }
    }
}

/// Published bidirectional migration lens.
#[derive(Clone, Debug, PartialEq)]
pub struct MigrationLens {
    /// Content-addressed lens id.
    pub id: MigrationLensId,
    /// Source schema version.
    pub source: SchemaVersionId,
    /// Target schema version.
    pub target: SchemaVersionId,
    /// Per-table lens definitions.
    pub table_lenses: Vec<TableLens>,
}

impl serde::Serialize for MigrationLens {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_bytes(&canonical_lens_bytes(self))
    }
}

impl<'de> serde::Deserialize<'de> for MigrationLens {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct LensBytes;
        impl<'de> serde::de::Visitor<'de> for LensBytes {
            type Value = MigrationLens;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a bounded canonical migration-lens byte blob")
            }
            fn visit_borrowed_bytes<E>(self, bytes: &'de [u8]) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                if bytes.len() > ProtocolCodecCursor::MAX_TOTAL_BYTES {
                    return Err(E::custom(
                        "migration lens blob exceeds aggregate byte budget",
                    ));
                }
                decode_canonical_lens_bytes(bytes).map_err(E::custom)
            }
            fn visit_bytes<E>(self, bytes: &[u8]) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                if bytes.len() > ProtocolCodecCursor::MAX_TOTAL_BYTES {
                    return Err(E::custom(
                        "migration lens blob exceeds aggregate byte budget",
                    ));
                }
                decode_canonical_lens_bytes(bytes).map_err(E::custom)
            }
        }
        deserializer.deserialize_bytes(LensBytes)
    }
}

impl MigrationLens {
    /// Immutable content-addressed identity.
    pub fn id(&self) -> MigrationLensId {
        self.id
    }
    /// Published source schema identity.
    pub fn source(&self) -> SchemaVersionId {
        self.source
    }
    /// Canonically ordered, bijective table-lens declarations.
    pub fn table_lenses(&self) -> &[TableLens] {
        &self.table_lenses
    }
    /// Construct a migration lens and derive its content-addressed id.
    pub fn new(
        source: SchemaVersionId,
        target: SchemaVersionId,
        mut table_lenses: Vec<TableLens>,
    ) -> Result<Self, &'static str> {
        table_lenses.sort_by(|left, right| {
            (&left.source_table, &left.target_table)
                .cmp(&(&right.source_table, &right.target_table))
        });
        validate_protocol_lens_defaults(&table_lenses)?;
        let mut sources = BTreeSet::new();
        let mut targets = BTreeSet::new();
        for table in &table_lenses {
            if !sources.insert(&table.source_table) || !targets.insert(&table.target_table) {
                return Err("migration lens table coordinates must be bijective");
            }
        }
        let mut lens = Self {
            id: MigrationLensId(uuid::Uuid::nil()),
            source,
            target,
            table_lenses,
        };
        lens.id = lens.content_id();
        Ok(lens)
    }

    /// Return the content-addressed id implied by this payload.
    fn content_id(&self) -> MigrationLensId {
        MigrationLensId(uuid::Uuid::new_v5(
            &MIGRATION_LENS_NAMESPACE,
            &canonical_lens_bytes(self),
        ))
    }
}

fn validate_protocol_lens_defaults(table_lenses: &[TableLens]) -> Result<(), &'static str> {
    fn valid(value: &Value) -> bool {
        match value {
            Value::Large(_) | Value::Record(_) | Value::Enum(_) => false,
            Value::Tuple(values) | Value::Array(values) => values.iter().all(valid),
            Value::Nullable(Some(value)) => valid(value),
            _ => true,
        }
    }
    for table in table_lenses {
        for op in &table.ops {
            match op {
                LensOp::AddColumn { default, .. } if !valid(default) => {
                    return Err(
                        "migration lens defaults cannot contain storage-only or descriptor-less values",
                    );
                }
                LensOp::DropColumn {
                    backwards_default, ..
                } if !valid(backwards_default) => {
                    return Err(
                        "migration lens defaults cannot contain storage-only or descriptor-less values",
                    );
                }
                _ => {}
            }
        }
    }
    Ok(())
}

#[doc(hidden)]
fn canonical_lens_bytes(lens: &MigrationLens) -> Vec<u8> {
    let mut bytes = Vec::new();
    put_str(&mut bytes, "jazz-migration-lens-v1");
    bytes.extend_from_slice(lens.source.as_bytes());
    bytes.extend_from_slice(lens.target.as_bytes());
    let mut table_lenses = lens.table_lenses.iter().collect::<Vec<_>>();
    table_lenses.sort_by(|left, right| {
        (&left.source_table, &left.target_table).cmp(&(&right.source_table, &right.target_table))
    });
    put_len(&mut bytes, table_lenses.len());
    for table_lens in table_lenses {
        put_str(&mut bytes, &table_lens.source_table);
        put_str(&mut bytes, &table_lens.target_table);
        put_len(&mut bytes, table_lens.ops.len());
        for op in &table_lens.ops {
            put_lens_op(&mut bytes, op);
        }
    }
    bytes
}

/// Decode the sole canonical protocol-lens grammar used for durable Jazz
/// catalogue publications. This is intentionally distinct from the server's
/// schema-editor `LensTransform`: the two carry different operations and must
/// never be lossily converted into one another.
fn decode_canonical_lens_bytes(bytes: &[u8]) -> Result<MigrationLens, &'static str> {
    let mut c = ProtocolCodecCursor {
        bytes,
        offset: 0,
        budget: ProtocolCodecCursor::MAX_TOTAL_BYTES,
        items: 0,
    };
    if c.string()? != "jazz-migration-lens-v1" {
        return Err("invalid migration lens marker");
    }
    let source = SchemaVersionId(c.uuid()?);
    let target = SchemaVersionId(c.uuid()?);
    let mut table_lenses = Vec::new();
    for _ in 0..c.count()? {
        let source_table = c.string()?;
        let target_table = c.string()?;
        let mut ops = Vec::new();
        for _ in 0..c.count()? {
            ops.push(c.lens_op()?);
        }
        table_lenses.push(TableLens {
            source_table,
            target_table,
            ops,
        });
    }
    c.finish()?;
    let lens =
        MigrationLens::new(source, target, table_lenses).map_err(|_| "invalid migration lens")?;
    if canonical_lens_bytes(&lens) != bytes {
        return Err("noncanonical migration lens");
    }
    Ok(lens)
}

struct ProtocolCodecCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
    budget: usize,
    items: u32,
}
impl<'a> ProtocolCodecCursor<'a> {
    const MAX_COUNT: u32 = 16_384;
    const MAX_BYTES: usize = 16 * 1024 * 1024;
    const MAX_TOTAL_BYTES: usize = 32 * 1024 * 1024;
    const MAX_TOTAL_ITEMS: u32 = 65_536;
    const MAX_DEPTH: usize = 64;
    fn take(&mut self, n: usize) -> Result<&'a [u8], &'static str> {
        if n > self.budget {
            return Err("protocol aggregate byte budget exceeds limit");
        }
        let e = self
            .offset
            .checked_add(n)
            .ok_or("truncated protocol codec")?;
        let out = self
            .bytes
            .get(self.offset..e)
            .ok_or("truncated protocol codec")?;
        self.offset = e;
        self.budget -= n;
        Ok(out)
    }
    fn u8(&mut self) -> Result<u8, &'static str> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, &'static str> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64, &'static str> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn i32(&mut self) -> Result<i32, &'static str> {
        Ok(i32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn i64(&mut self) -> Result<i64, &'static str> {
        Ok(i64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn uuid(&mut self) -> Result<uuid::Uuid, &'static str> {
        Ok(uuid::Uuid::from_bytes(self.take(16)?.try_into().unwrap()))
    }
    fn count(&mut self) -> Result<u32, &'static str> {
        let count = self.u32()?;
        self.items = self
            .items
            .checked_add(count)
            .ok_or("protocol aggregate item budget exceeds limit")?;
        if count > Self::MAX_COUNT || self.items > Self::MAX_TOTAL_ITEMS {
            Err("protocol collection count exceeds limit")
        } else {
            Ok(count)
        }
    }
    fn bytes(&mut self) -> Result<Vec<u8>, &'static str> {
        let n = self.u32()? as usize;
        if n > Self::MAX_BYTES {
            return Err("protocol byte length exceeds limit");
        }
        Ok(self.take(n)?.to_vec())
    }
    fn string(&mut self) -> Result<String, &'static str> {
        String::from_utf8(self.bytes()?).map_err(|_| "invalid protocol utf8")
    }
    fn value(&mut self) -> Result<Value, &'static str> {
        self.value_at(0)
    }
    fn value_at(&mut self, depth: usize) -> Result<Value, &'static str> {
        if depth >= Self::MAX_DEPTH {
            return Err("protocol value nesting exceeds limit");
        }
        Ok(match self.u8()? {
            0 => Value::U8(self.u8()?),
            1 => Value::U16(u16::from_le_bytes(self.take(2)?.try_into().unwrap())),
            2 => Value::U32(self.u32()?),
            3 => Value::U64(self.u64()?),
            4 => Value::F64(f64::from_bits(self.u64()?)),
            5 => Value::Bool(match self.u8()? {
                0 => false,
                1 => true,
                _ => return Err("invalid protocol bool"),
            }),
            6 => Value::String(self.string()?),
            7 => Value::Bytes(self.bytes()?),
            8 => Value::Uuid(self.uuid()?),
            9 => Value::EnumTag(self.u8()?),
            10 => Value::Tuple(self.values_at(depth + 1)?),
            11 => Value::Array(self.values_at(depth + 1)?),
            12 => match self.u8()? {
                0 => Value::Nullable(None),
                1 => Value::Nullable(Some(Box::new(self.value_at(depth + 1)?))),
                _ => return Err("invalid protocol nullable"),
            },
            13 => Value::I64(self.i64()?),
            14 => Value::I32(self.i32()?),
            15 => return Err("large default values are not supported in migration lenses"),
            _ => return Err("invalid protocol value tag"),
        })
    }
    fn values_at(&mut self, depth: usize) -> Result<Vec<Value>, &'static str> {
        let mut v = Vec::new();
        for _ in 0..self.count()? {
            v.push(self.value_at(depth)?)
        }
        Ok(v)
    }
    fn lens_op(&mut self) -> Result<LensOp, &'static str> {
        Ok(match self.u8()? {
            0 => LensOp::RenameTable {
                from: self.string()?,
                to: self.string()?,
            },
            1 => LensOp::RenameColumn {
                from: self.string()?,
                to: self.string()?,
            },
            2 => LensOp::CopyColumn {
                from: self.string()?,
                to: self.string()?,
            },
            3 => LensOp::AddColumn {
                column: self.string()?,
                default: self.value()?,
            },
            4 => LensOp::DropColumn {
                column: self.string()?,
                backwards_default: self.value()?,
            },
            5 => LensOp::TransformColumn {
                column: self.string()?,
                transform: self.string()?,
            },
            6 => LensOp::RejectSourceDelta {
                reason: self.string()?,
            },
            7 => LensOp::RequireColumn {
                column: self.string()?,
                default: self.value()?,
            },
            8 => LensOp::RelaxColumn {
                column: self.string()?,
                backwards_default: self.value()?,
            },
            _ => return Err("invalid migration lens op"),
        })
    }
    fn finish(self) -> Result<(), &'static str> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err("trailing protocol codec bytes")
        }
    }
}

fn put_lens_op(bytes: &mut Vec<u8>, op: &LensOp) {
    match op {
        LensOp::RenameTable { from, to } => {
            bytes.push(0);
            put_str(bytes, from);
            put_str(bytes, to);
        }
        LensOp::RenameColumn { from, to } => {
            bytes.push(1);
            put_str(bytes, from);
            put_str(bytes, to);
        }
        LensOp::CopyColumn { from, to } => {
            bytes.push(2);
            put_str(bytes, from);
            put_str(bytes, to);
        }
        LensOp::AddColumn { column, default } => {
            bytes.push(3);
            put_str(bytes, column);
            put_value(bytes, default);
        }
        LensOp::DropColumn {
            column,
            backwards_default,
        } => {
            bytes.push(4);
            put_str(bytes, column);
            put_value(bytes, backwards_default);
        }
        LensOp::TransformColumn { column, transform } => {
            bytes.push(5);
            put_str(bytes, column);
            put_str(bytes, transform);
        }
        LensOp::RejectSourceDelta { reason } => {
            bytes.push(6);
            put_str(bytes, reason);
        }
        LensOp::RequireColumn { column, default } => {
            bytes.push(7);
            put_str(bytes, column);
            put_value(bytes, default);
        }
        LensOp::RelaxColumn {
            column,
            backwards_default,
        } => {
            bytes.push(8);
            put_str(bytes, column);
            put_value(bytes, backwards_default);
        }
    }
}

fn put_value(bytes: &mut Vec<u8>, value: &Value) {
    match value {
        Value::U8(value) => {
            bytes.push(0);
            bytes.push(*value);
        }
        Value::U16(value) => {
            bytes.push(1);
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        Value::U32(value) => {
            bytes.push(2);
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        Value::U64(value) => {
            bytes.push(3);
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        Value::I32(value) => {
            bytes.push(14);
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        Value::I64(value) => {
            bytes.push(13);
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        Value::F64(value) => {
            bytes.push(4);
            bytes.extend_from_slice(&value.to_bits().to_le_bytes());
        }
        Value::Bool(value) => {
            bytes.push(5);
            bytes.push(u8::from(*value));
        }
        Value::String(value) => {
            bytes.push(6);
            put_str(bytes, value);
        }
        Value::Bytes(value) => {
            bytes.push(7);
            put_bytes(bytes, value);
        }
        Value::Uuid(value) => {
            bytes.push(8);
            bytes.extend_from_slice(value.as_bytes());
        }
        Value::EnumTag(value) => {
            bytes.push(9);
            bytes.push(*value);
        }
        Value::Tuple(values) => {
            bytes.push(10);
            put_values(bytes, values);
        }
        Value::Array(values) => {
            bytes.push(11);
            put_values(bytes, values);
        }
        Value::Nullable(value) => {
            bytes.push(12);
            match value {
                Some(value) => {
                    bytes.push(1);
                    put_value(bytes, value);
                }
                None => bytes.push(0),
            }
        }
        Value::Record(record) => {
            // Policy comparison keys retain the complete portable record,
            // including typed field identities. Migration defaults still
            // reject records before this shared helper can encode them.
            bytes.push(16);
            put_bytes(
                bytes,
                &jazz_types::records::encode_record_descriptor(record.descriptor())
                    .expect("admitted policy record descriptor has canonical encoding"),
            );
            put_bytes(bytes, record.raw());
        }
        Value::Enum(_) => {
            panic!(
                "union-valued values are an internal storage representation, not a Jazz protocol value"
            )
        }
        Value::U48(_) => {
            panic!("U48 is an engine-owned stamp width, not a Jazz protocol value")
        }
        Value::Large(value) => {
            bytes.push(15);
            let encoded = jazz_types::large_values::encode_stored_scalar(
                value.kind,
                &jazz_types::large_values::StoredScalar::Chunked(value.as_ref().clone()),
            )
            .expect("admitted large descriptor has canonical encoding");
            put_bytes(bytes, &encoded);
        }
    }
}

fn put_values(bytes: &mut Vec<u8>, values: &[Value]) {
    put_len(bytes, values.len());
    for value in values {
        put_value(bytes, value);
    }
}

fn put_str(bytes: &mut Vec<u8>, value: &str) {
    put_bytes(bytes, value.as_bytes());
}

fn put_bytes(bytes: &mut Vec<u8>, value: &[u8]) {
    put_len(bytes, value.len());
    bytes.extend_from_slice(value);
}

fn put_len(bytes: &mut Vec<u8>, len: usize) {
    let len = u32::try_from(len).expect("canonical lens component exceeds u32");
    bytes.extend_from_slice(&len.to_le_bytes());
}

/// Lens operations for one logical table.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct TableLens {
    /// Source logical table.
    pub source_table: String,
    /// Target logical table.
    pub target_table: String,
    /// Ordered lens operations.
    pub ops: Vec<LensOp>,
}

/// v0 migration lens operation set.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum LensOp {
    /// Rename a table.
    RenameTable {
        /// Source table name.
        from: String,
        /// Target table name.
        to: String,
    },
    /// Rename a column.
    RenameColumn {
        /// Source column name.
        from: String,
        /// Target column name.
        to: String,
    },
    /// Copy a column.
    CopyColumn {
        /// Source column name.
        from: String,
        /// Target column name.
        to: String,
    },
    /// Add a target column with a forward default.
    AddColumn {
        /// Target column name.
        column: String,
        /// Forward default value.
        default: Value,
    },
    /// Drop a source column with a reverse default.
    DropColumn {
        /// Source column name.
        column: String,
        /// Backwards default used when translating from target to source.
        backwards_default: Value,
    },
    /// Built-in transform placeholder. Evaluation lands in a later slice.
    TransformColumn {
        /// Column being transformed.
        column: String,
        /// Append-only built-in transform registry key.
        transform: String,
    },
    /// Declare source deltas rejected by this lens.
    RejectSourceDelta {
        /// Human-readable rejection reason.
        reason: String,
    },
    /// An optional source column the target requires. Its nulls stay stored,
    /// and the target reads them as `default`.
    RequireColumn {
        /// The column, by its target name.
        column: String,
        /// What the target reads a null as.
        default: Value,
    },
    /// A required source column the target makes optional. The source reads
    /// a null the target writes as `backwards_default`.
    RelaxColumn {
        /// The column, by its target name.
        column: String,
        /// What the source reads a null as.
        backwards_default: Value,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::public_schema::{
        ColumnType as PublicColumnType, PolicyExpr, SchemaBuilder, TablePolicies,
        TableSchemaBuilder,
    };
    use jazz_types::records::ValueType;
    fn schema_id(byte: u8) -> SchemaVersionId {
        SchemaVersionId::from_bytes([byte; 16])
    }

    #[test]
    fn nested_policy_claim_operands_and_values() {
        let path = vec!["org".to_owned(), "slug".to_owned()];
        let key = crate::query::provider_claim_path_operand_key(&path);
        assert_eq!(key.as_bytes(), b"\0claim-path-v1:3:org4:slug");
        assert_eq!(
            crate::query::operand_claim_path(&key),
            vec!["claims", "org", "slug"]
        );
        assert_eq!(
            crate::query::provider_claim_path_operand_key(&["org.slug".into()]).as_bytes(),
            b"\0claims:org.slug"
        );
        let unusual = vec!["".to_owned(), "é:x".to_owned()];
        let key = crate::query::provider_claim_path_operand_key(&unusual);
        assert_eq!(key.as_bytes(), "\0claim-path-v1:0:4:é:x".as_bytes());
        assert_eq!(crate::query::operand_claim_path(&key)[1..], unusual);

        let object = crate::model::policy_claims::json_value_to_policy_claim(
            serde_json::json!({"slug": "north", "revoked": null}),
            crate::model::policy_claims::NumericClaimOrigin::ExactJson,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            object,
            Value::Tuple(vec![
                Value::Tuple(vec![Value::String("revoked".into()), Value::Nullable(None)]),
                Value::Tuple(vec![
                    Value::String("slug".into()),
                    Value::String("north".into())
                ]),
            ])
        );
    }

    /// Forces postcard's `serialize_bytes` representation rather than the
    /// collection representation used by `Vec<u8>`.
    struct PostcardByteBlob<'a>(&'a [u8]);

    impl serde::Serialize for PostcardByteBlob<'_> {
        fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            serializer.serialize_bytes(self.0)
        }
    }

    #[test]
    fn protocol_lens_storage_codec_covers_every_declared_operation_and_value_arm() {
        let values = vec![
            Value::U8(1),
            Value::U16(2),
            Value::U32(3),
            Value::U64(4),
            Value::I32(-5),
            Value::I64(-6),
            Value::F64(7.5),
            Value::Bool(true),
            Value::String("s".into()),
            Value::Bytes(vec![8]),
            Value::Uuid(uuid::Uuid::from_bytes([9; 16])),
            Value::EnumTag(10),
            Value::Tuple(vec![Value::U8(11)]),
            Value::Array(vec![Value::U8(12)]),
            Value::Nullable(None),
            Value::Nullable(Some(Box::new(Value::U8(13)))),
        ];
        let ops = vec![
            LensOp::RenameTable {
                from: "a".into(),
                to: "b".into(),
            },
            LensOp::RenameColumn {
                from: "c".into(),
                to: "d".into(),
            },
            LensOp::CopyColumn {
                from: "e".into(),
                to: "f".into(),
            },
            LensOp::TransformColumn {
                column: "g".into(),
                transform: "h".into(),
            },
            LensOp::RejectSourceDelta { reason: "i".into() },
        ];
        let mut all = ops;
        for (index, value) in values.into_iter().enumerate() {
            all.push(LensOp::AddColumn {
                column: format!("add{index}"),
                default: value.clone(),
            });
            all.push(LensOp::DropColumn {
                column: format!("drop{index}"),
                backwards_default: value,
            });
        }
        let lens = MigrationLens::new(
            schema_id(1),
            schema_id(2),
            vec![TableLens {
                source_table: "source".into(),
                target_table: "target".into(),
                ops: all,
            }],
        )
        .expect("valid migration lens");
        let exact = canonical_lens_bytes(&lens);
        assert_eq!(decode_canonical_lens_bytes(&exact).unwrap(), lens);
        for malformed in [
            vec![],
            exact[..exact.len() - 1].to_vec(),
            [exact.clone(), vec![0]].concat(),
            {
                let mut changed = exact.clone();
                changed[0] ^= 1;
                changed
            },
        ] {
            assert!(decode_canonical_lens_bytes(&malformed).is_err());
        }
        // Planted sensitivity: accepting an alternate bool tag would make a
        // malformed durable default indistinguishable from a valid one.
        let bool_offset = exact.iter().position(|byte| *byte == 5).unwrap();
        let mut planted = exact.clone();
        planted[bool_offset + 1] = 2;
        assert!(decode_canonical_lens_bytes(&planted).is_err());
    }

    /// The bytes of the two operations that change a column's optionality:
    /// tag, column, default. Released once written; never changed.
    #[test]
    fn optionality_lens_ops_are_pinned() {
        let ops = vec![
            LensOp::RequireColumn {
                column: "a".into(),
                default: Value::I32(3),
            },
            LensOp::RelaxColumn {
                column: "b".into(),
                backwards_default: Value::String("n/a".into()),
            },
        ];
        let lens = MigrationLens::new(
            schema_id(1),
            schema_id(2),
            vec![TableLens {
                source_table: "t".into(),
                target_table: "t".into(),
                ops,
            }],
        )
        .unwrap();
        let bytes = canonical_lens_bytes(&lens);
        assert_eq!(decode_canonical_lens_bytes(&bytes).unwrap(), lens);
        // After the marker, both versions, the table count and the names.
        let ops = 4 + "jazz-migration-lens-v1".len() + 16 + 16 + 4 + (4 + 1) * 2;
        assert_eq!(
            hex::encode(&bytes[ops..]),
            "020000000701000000610e0300000008010000006206030000006e2f61"
        );
    }

    #[test]
    fn migration_lens_constructor_and_decoder_enforce_bijective_bounded_shape() {
        let table = |source: &str, target: &str| TableLens {
            source_table: source.into(),
            target_table: target.into(),
            ops: Vec::new(),
        };
        assert!(
            MigrationLens::new(
                schema_id(1),
                schema_id(2),
                vec![table("a", "b"), table("a", "c")]
            )
            .is_err()
        );
        assert!(
            MigrationLens::new(
                schema_id(1),
                schema_id(2),
                vec![table("a", "b"), table("c", "b")]
            )
            .is_err()
        );

        let lens = MigrationLens::new(
            schema_id(1),
            schema_id(2),
            vec![table("a", "b"), table("c", "d")],
        )
        .unwrap();
        let exact = canonical_lens_bytes(&lens);
        // The final target byte is `d`; changing it to `b` plants a repeated
        // target in otherwise fully well-formed bytes. Decode must return an
        // error through the fallible constructor, never panic or normalize it.
        let mut duplicate_target = exact.clone();
        *duplicate_target.last_mut().unwrap() = b'b';
        assert!(decode_canonical_lens_bytes(&duplicate_target).is_err());

        // Header count is after marker (4+24), source UUID, and target UUID.
        let count_offset = 4 + "jazz-migration-lens-v1".len() + 16 + 16;
        let mut item_bomb = exact.clone();
        item_bomb[count_offset..count_offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_canonical_lens_bytes(&item_bomb).is_err());
        let mut byte_bomb = exact.clone();
        byte_bomb[0..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_canonical_lens_bytes(&byte_bomb).is_err());
    }

    #[test]
    fn postcard_migration_lens_wire_cannot_bypass_validated_constructor() {
        let valid = MigrationLens::new(
            schema_id(1),
            schema_id(2),
            vec![TableLens {
                source_table: "a".into(),
                target_table: "b".into(),
                ops: Vec::new(),
            }],
        )
        .unwrap();
        let mut malformed = canonical_lens_bytes(&valid);
        malformed.push(0);
        assert!(
            postcard::from_bytes::<MigrationLens>(&postcard::to_allocvec(&malformed).unwrap())
                .is_err()
        );
        // Planted sensitivity: if Deserialize stopped routing through the
        // canonical parser, this trailing wire would decode and later reach
        // content_id.
    }

    /// `MigrationLens` deliberately owns a custom byte-blob serde boundary:
    /// consumers cannot construct a protocol lens without the canonical parser
    /// re-checking the same bijection enforced by `MigrationLens::new`.
    #[test]
    fn postcard_migration_lens_rejects_bijectively_invalid_canonical_shape_without_panicking() {
        // Build the canonical grammar directly instead of calling the checked
        // constructor: `a -> b` and `a -> c` have a repeated source but
        // different targets. The table sequence is already canonical, so this
        // only fails if wire deserialization actually re-applies bijection.
        let mut malformed = Vec::new();
        put_str(&mut malformed, "jazz-migration-lens-v1");
        malformed.extend_from_slice(schema_id(1).as_bytes());
        malformed.extend_from_slice(schema_id(2).as_bytes());
        put_len(&mut malformed, 2);
        for target in ["b", "c"] {
            put_str(&mut malformed, "a");
            put_str(&mut malformed, target);
            put_len(&mut malformed, 0);
        }
        let wire = postcard::to_allocvec(&PostcardByteBlob(&malformed)).expect("wrap lens blob");

        let decoded = std::panic::catch_unwind(|| postcard::from_bytes::<MigrationLens>(&wire));
        assert!(
            decoded.is_ok(),
            "malformed lens wire must return an error, not panic"
        );
        assert!(
            decoded.unwrap().is_err(),
            "duplicate source must not enter the catalogue"
        );

        // Planted sensitivity: changing one source makes the same canonical
        // shape valid. This proves the rejection above is about bijection, not
        // postcard framing or an accidentally malformed grammar.
        let valid = MigrationLens::new(
            schema_id(1),
            schema_id(2),
            vec![
                TableLens {
                    source_table: "a".into(),
                    target_table: "b".into(),
                    ops: Vec::new(),
                },
                TableLens {
                    source_table: "d".into(),
                    target_table: "c".into(),
                    ops: Vec::new(),
                },
            ],
        )
        .expect("unique coordinates are valid");
        assert!(
            postcard::from_bytes::<MigrationLens>(
                &postcard::to_allocvec(&valid).expect("wrap valid lens blob")
            )
            .is_ok()
        );
    }

    /// The serde visitor must reject an oversized byte blob while it is still
    /// borrowed from the input. This direct deserializer preserves the custom
    /// error message that postcard's public error type intentionally erases.
    #[test]
    fn migration_lens_borrowed_visitor_rejects_oversized_blob_before_parsing() {
        let oversized = vec![0xff; ProtocolCodecCursor::MAX_TOTAL_BYTES + 1];
        let error = <MigrationLens as serde::Deserialize>::deserialize(
            serde::de::value::BorrowedBytesDeserializer::<serde::de::value::Error>::new(&oversized),
        )
        .expect_err("oversized borrowed blob must be rejected");
        assert_eq!(
            error.to_string(),
            "migration lens blob exceeds aggregate byte budget",
            "the borrowed visitor must reject the declared blob before parsing"
        );
    }

    /// The wire boundary must turn an oversized postcard byte blob into a
    /// normal decode error rather than a panic.
    #[test]
    fn postcard_migration_lens_rejects_oversized_blob_without_panicking() {
        let oversized = vec![0xff; ProtocolCodecCursor::MAX_TOTAL_BYTES + 1];
        // `serialize_bytes` emits postcard's byte-blob length varint followed
        // by this data. The payload is intentionally not a lens marker.
        let wire =
            postcard::to_allocvec(&PostcardByteBlob(&oversized)).expect("wrap oversized blob");
        let decoded = std::panic::catch_unwind(|| postcard::from_bytes::<MigrationLens>(&wire));
        assert!(
            decoded.is_ok(),
            "oversized lens wire must return an error, not panic"
        );
        assert!(decoded.unwrap().is_err(), "oversized blob must be rejected");
    }

    // This is intentionally an internal byte-level test: the durable physical
    // identity is not observable through the public row API, and a behavioral
    // round trip alone would not freeze the assigned version, tags, or widths.
    #[test]
    fn branch_coordinate_codec_has_frozen_declared_type_bytes() {
        let integer =
            BranchColumnValue::encode_typed(&Value::U32(0x0102_0304), &ValueType::U32).unwrap();
        let string =
            BranchColumnValue::encode_typed(&Value::String("hi".to_owned()), &ValueType::String)
                .unwrap();
        assert_eq!(integer.0, [1, 2, 4, 3, 2, 1]);
        assert_eq!(string.0, [1, 6, 0, b'h', b'i']);

        let stable_enum = ValueType::EnumTag(
            jazz_types::records::ScalarEnumSchema::new("phase", ["draft", "ready"]).unwrap(),
        );
        let enum_value =
            BranchColumnValue::encode_typed(&Value::String("ready".to_owned()), &stable_enum)
                .unwrap();
        assert_eq!(enum_value.0, [1, 8, 1]);
        assert_eq!(
            enum_value.decode_as(&stable_enum).unwrap(),
            Value::EnumTag(1)
        );

        let key = BranchKey {
            values: vec![("a".to_owned(), integer), ("z".to_owned(), string)],
        };
        let expected = [
            1, // key codec version
            2, 0, 0, 0, // entry count
            1, 0, 0, 0, b'a', // first name
            6, 0, 0, 0, 1, 2, 4, 3, 2, 1, // first value
            1, 0, 0, 0, b'z', // second name
            5, 0, 0, 0, 1, 6, 0, b'h', b'i', // second value
        ];
        assert_eq!(key.canonical_bytes(), expected);
        assert_eq!(BranchKey::from_canonical_bytes(&expected).unwrap(), key);

        let mut trailing = expected.to_vec();
        trailing.push(0);
        assert!(BranchKey::from_canonical_bytes(&trailing).is_err());
        assert!(BranchKey::from_canonical_bytes(&[0]).is_err());

        let append_entry = |bytes: &mut Vec<u8>, name: &str, value: &[u8]| {
            bytes.extend((name.len() as u32).to_le_bytes());
            bytes.extend(name.as_bytes());
            bytes.extend((value.len() as u32).to_le_bytes());
            bytes.extend(value);
        };
        let mut duplicate = vec![1];
        duplicate.extend(2_u32.to_le_bytes());
        append_entry(&mut duplicate, "a", &[1, 0, 7]);
        append_entry(&mut duplicate, "a", &[1, 0, 8]);
        assert!(BranchKey::from_canonical_bytes(&duplicate).is_err());

        let mut descending = vec![1];
        descending.extend(2_u32.to_le_bytes());
        append_entry(&mut descending, "z", &[1, 0, 7]);
        append_entry(&mut descending, "a", &[1, 0, 8]);
        assert!(BranchKey::from_canonical_bytes(&descending).is_err());

        let mut unknown_tag = vec![1];
        unknown_tag.extend(1_u32.to_le_bytes());
        append_entry(&mut unknown_tag, "a", &[1, u8::MAX]);
        assert!(BranchKey::from_canonical_bytes(&unknown_tag).is_err());
    }

    #[test]
    fn schema_version_persists_policy_source_and_recompiles_on_decode() {
        let source = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("todos")
                    .column("title", PublicColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::True)),
            )
            .build();
        let compiled = crate::schema::JazzSchema::new(&source).expect("source schema compiles");
        let version = SchemaVersion::new(compiled);

        let stored = serde_json::to_string(&version).expect("source schema serializes");
        let SchemaVersionWire {
            public_schema_json, ..
        } = serde_json::from_str(&stored).expect("decode stored schema envelope");
        let stored_source_json =
            String::from_utf8(public_schema_json).expect("public schema JSON is UTF-8");
        let stored_source: serde_json::Value =
            serde_json::from_str(&stored_source_json).expect("public schema JSON decodes");
        assert!(
            stored_source["tables"].is_object(),
            "schema-version payloads preserve the public Schema JSON envelope"
        );
        assert!(stored_source_json.contains("\"policies\""));
        assert!(stored_source_json.contains("\"type\":\"True\""));
        assert!(!stored_source_json.contains("read_policy"));
        assert!(!stored_source_json.contains("write_policies"));

        let bytes = postcard::to_allocvec(&version).expect("source schema crosses the wire");
        let decoded: SchemaVersion =
            postcard::from_bytes(&bytes).expect("source schema recompiles on decode");
        assert_eq!(decoded, version);
        assert_eq!(
            decoded.schema.public_schema(),
            version.schema.public_schema()
        );
    }

    #[test]
    fn schema_version_serialization_trusts_the_retained_source_without_recompiling() {
        let source = SchemaBuilder::new()
            .table(TableSchemaBuilder::new("todos").column("title", PublicColumnType::Text))
            .build();
        let compiled = crate::schema::JazzSchema::new(&source).expect("source schema compiles");
        let mut version = SchemaVersion::new(compiled);

        // A test-only mutation makes recompilation observably disagree with the
        // runtime value. Wire serialization must remain a source encoding step;
        // recompiling here puts schema-size work on every propagated write.
        version.schema.runtime_mut_for_testing().tables.clear();

        let encoded = postcard::to_allocvec(&version)
            .expect("serialization trusts the source established at construction");
        let decoded: SchemaVersion = postcard::from_bytes(&encoded).expect("source recompiles");
        assert_eq!(decoded.schema.public_schema(), &source);
        assert_eq!(decoded.schema.tables().len(), 1);
    }

    fn sample_lens() -> MigrationLens {
        MigrationLens::new(
            schema_id(1),
            schema_id(2),
            vec![TableLens {
                source_table: "todos".to_owned(),
                target_table: "tasks".to_owned(),
                ops: vec![
                    LensOp::RenameTable {
                        from: "todos".to_owned(),
                        to: "tasks".to_owned(),
                    },
                    LensOp::RenameColumn {
                        from: "title".to_owned(),
                        to: "name".to_owned(),
                    },
                    LensOp::AddColumn {
                        column: "status".to_owned(),
                        default: Value::String("open".to_owned()),
                    },
                ],
            }],
        )
        .expect("valid migration lens")
    }

    #[test]
    fn migration_lens_content_id_uses_canonical_payload_not_id_field() {
        let lens = sample_lens();
        let mut same_payload = lens.clone();
        same_payload.id = MigrationLensId::from_bytes([0x99; 16]);

        assert_eq!(lens.content_id(), same_payload.content_id());
    }

    #[test]
    fn migration_lens_content_id_changes_when_structural_field_changes() {
        let lens = sample_lens();
        let mut changed = lens.clone();
        changed.table_lenses[0].ops[2] = LensOp::AddColumn {
            column: "status".to_owned(),
            default: Value::String("closed".to_owned()),
        };

        assert_ne!(lens.content_id(), changed.content_id());
    }
}
