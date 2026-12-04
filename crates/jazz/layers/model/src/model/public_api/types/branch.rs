use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::*;

// ============================================================================
// Schema Hashing - Content-addressed schema identification
// ============================================================================

/// Content-addressed hash of a schema's structural elements.
/// Uses SHA-256 over deterministic table ordering while preserving each table's
/// declared column order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SchemaHash(pub [u8; 32]);

impl SchemaHash {
    /// Create a SchemaHash from raw bytes.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Create a SchemaHash from a hex string.
    pub fn from_hex(hex_str: &str) -> Option<Self> {
        let bytes = hex::decode(hex_str).ok()?;
        if bytes.len() != 32 {
            return None;
        }
        let mut arr = [0u8; 32];
        arr.copy_from_slice(&bytes);
        Some(Self(arr))
    }

    /// Get the raw bytes.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Get a 12-character hex prefix for display/filenames.
    /// Uses 6 bytes (48 bits) for good collision resistance.
    pub fn short(&self) -> String {
        hex::encode(&self.0[..6])
    }

    pub fn to_hex(&self) -> String {
        ::hex::encode(self.0)
    }

    /// Convert to an ObjectId for storage in the catalogue.
    ///
    /// Uses UUIDv5 with DNS namespace over the hash bytes.
    /// Deterministic: same hash always produces same ObjectId.
    pub fn to_object_id(&self) -> crate::object::ObjectId {
        crate::object::ObjectId::from_uuid(uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_DNS, &self.0))
    }

    /// Compute hash for a complete schema (HashMap<TableName, TableSchema>).
    pub fn compute(schema: &Schema) -> Self {
        let mut hasher = jazz_types::sha256::Hasher::new();

        // Sort tables by name for deterministic ordering
        let mut table_names: Vec<_> = schema.keys().collect();
        table_names.sort_by_key(|t| t.as_str());

        for table_name in table_names {
            let table_schema = &schema[table_name];

            // Hash table name
            hash_cstr(&mut hasher, table_name.as_str());

            // Hash row descriptor in declared column order
            hash_row_descriptor(&mut hasher, &table_schema.columns);

            if let Some(indexed_columns) = &table_schema.indexed_columns {
                // `None` must hash exactly like pre-index-override schemas so
                // existing data keeps the same schema-qualified branch names.
                hasher.update(&[1]);
                let mut columns: Vec<_> = indexed_columns.iter().map(|c| c.as_str()).collect();
                columns.sort_unstable();
                for column in columns {
                    hash_cstr(&mut hasher, column);
                }
            }

            if !table_schema.composite_indexes.is_empty() {
                hasher.update(b"composite_indexes\0");
                let indexes =
                    super::schema::canonical_composite_index_order(&table_schema.composite_indexes);
                hasher.update(
                    &serde_json::to_vec(&indexes).expect("composite index names serialize"),
                );
            }

            if !table_schema.branch_by.is_empty() {
                hasher.update(b"branch_by\0");
                hasher.update(
                    &serde_json::to_vec(&table_schema.branch_by)
                        .expect("branch bindings always serialize"),
                );
                hasher.update(&[0]);
            }

            // Full history is not hashed, so existing schemas keep their
            // hashes; TypeScript's `structuralSchemaHash` mirrors this.
            if table_schema.history == super::schema::HistoryRetention::Latest {
                hasher.update(b"history\0latest\0");
            }

            // Specialised indexes (SPEC 20.1): absent unless declared, so
            // schemas without them keep their hashes.
            if !table_schema.specialised_indexes.is_empty() {
                hasher.update(b"specialised_indexes\0");
                let mut indexes: Vec<_> = table_schema.specialised_indexes.iter().collect();
                indexes.sort_by(|left, right| left.name.cmp(&right.name));
                hasher.update(&(indexes.len() as u64).to_be_bytes());
                for index in indexes {
                    let bytes = index.canonical_bytes();
                    hasher.update(&(bytes.len() as u64).to_be_bytes());
                    hasher.update(&bytes);
                }
            }
        }

        Self(*hasher.finalize().as_bytes())
    }
}

impl std::fmt::Display for SchemaHash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl Serialize for SchemaHash {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for SchemaHash {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        let bytes = hex::decode(&s).map_err(serde::de::Error::custom)?;
        if bytes.len() != 32 {
            return Err(serde::de::Error::custom("SchemaHash must be 32 bytes"));
        }
        let mut arr = [0u8; 32];
        arr.copy_from_slice(&bytes);
        Ok(SchemaHash(arr))
    }
}

/// Hash a RowDescriptor into a hasher, preserving declared column order.
pub fn hash_row_descriptor(hasher: &mut jazz_types::sha256::Hasher, descriptor: &RowDescriptor) {
    for col in &descriptor.columns {
        hash_column_descriptor(hasher, col);
    }
}

/// Hash a single ColumnDescriptor.
fn hash_column_descriptor(hasher: &mut jazz_types::sha256::Hasher, col: &ColumnDescriptor) {
    // Name
    hash_cstr(hasher, col.name.as_str());

    // Type
    hash_column_type(hasher, &col.column_type);

    // Nullable flag
    hasher.update(&[col.nullable as u8]);

    // References (FK)
    if let Some(ref table) = col.references {
        hasher.update(&[1]);
        hasher.update(table.as_str().as_bytes());
    } else {
        hasher.update(&[0]);
    }

    // Absence of a default must hash like pre-default schemas so historical
    // schema-qualified branch names remain stable.
    if let Some(default) = &col.default {
        hasher.update(&[1]);
        hash_value(hasher, default);
    }

    if let Some(strategy) = col.merge_strategy {
        hasher.update(&[1]);
        match strategy {
            ColumnMergeStrategy::Counter => {
                hasher.update(&[1]);
            }
            ColumnMergeStrategy::GSet => {
                hasher.update(&[2]);
            }
            ColumnMergeStrategy::Text => {
                hasher.update(&[3]);
            }
            ColumnMergeStrategy::Markdown => {
                hasher.update(&[4]);
            }
            ColumnMergeStrategy::Html => {
                hasher.update(&[5]);
            }
        }
    } else {
        hasher.update(&[0]);
    }

    // Like a default, an absent merge-function version hashes as schemas
    // from before it did, so existing hashes stay put.
    if let Some(version) = super::normalized_merge_fn(col.merge_fn) {
        hasher.update(&[1]);
        hasher.update(&version.to_le_bytes());
    }

    hasher.update(&[0]); // delimiter
}

fn hash_value(hasher: &mut jazz_types::sha256::Hasher, value: &Value) {
    match value {
        Value::Integer(v) => {
            hasher.update(&[1]);
            hasher.update(&v.to_le_bytes());
        }
        Value::BigInt(v) => {
            hasher.update(&[2]);
            hasher.update(&v.to_le_bytes());
        }
        Value::Double(v) => {
            hasher.update(&[10]);
            hasher.update(&v.to_le_bytes());
        }
        Value::Boolean(v) => {
            hasher.update(&[3, *v as u8]);
        }
        Value::Text(v) => {
            hasher.update(&[4]);
            hash_cstr(hasher, v);
        }
        Value::Timestamp(v) => {
            hasher.update(&[5]);
            hasher.update(&v.to_le_bytes());
        }
        Value::Uuid(v) => {
            hasher.update(&[6]);
            hasher.update(v.uuid().as_bytes());
        }
        Value::TransactionId(v) => {
            hasher.update(&[12]);
            hasher.update(v);
        }
        Value::Bytea(v) => {
            hasher.update(&[11]);
            hasher.update(&(v.len() as u64).to_le_bytes());
            hasher.update(v);
        }
        Value::Array(values) => {
            hasher.update(&[7]);
            hasher.update(&(values.len() as u64).to_le_bytes());
            for inner in values {
                hash_value(hasher, inner);
            }
        }
        Value::Row { values, .. } => {
            hasher.update(&[8]);
            hasher.update(&(values.len() as u64).to_le_bytes());
            for inner in values {
                hash_value(hasher, inner);
            }
        }
        Value::Null => {
            hasher.update(&[9]);
        }
    }
}

/// Hash a string followed by a NUL delimiter.
fn hash_cstr(hasher: &mut jazz_types::sha256::Hasher, value: &str) {
    hasher.update(value.as_bytes());
    hasher.update(&[0]);
}

/// A legacy payload enum's cases, encoded as 2.0.0-alpha.64 encoded them,
/// so a stored schema that declared one still hashes to its key.
fn hash_legacy_enum_cases(hasher: &mut jazz_types::sha256::Hasher, cases: &[LegacyEnumCase]) {
    hasher.update(&(cases.len() as u64).to_le_bytes());
    for case in cases {
        hash_cstr(hasher, &case.name);
        hasher.update(&(case.fields.len() as u64).to_le_bytes());
        for field in &case.fields {
            hash_cstr(hasher, field.name.as_str());
            hash_column_type(hasher, &field.column_type);
            hasher.update(&[u8::from(field.nullable)]);
        }
    }
}

/// Hash a ColumnType recursively (for Array and Row types).
fn hash_column_type(hasher: &mut jazz_types::sha256::Hasher, col_type: &ColumnType) {
    match col_type {
        ColumnType::Integer => {
            hasher.update(&[1]);
        }
        ColumnType::BigInt => {
            hasher.update(&[2]);
        }
        ColumnType::Double => {
            hasher.update(&[10]);
        }
        ColumnType::Boolean => {
            hasher.update(&[3]);
        }
        ColumnType::Text => {
            hasher.update(&[4]);
        }
        ColumnType::Enum { variants } => {
            hasher.update(&[9]);
            // Scalar enum order assigns durable discriminant tags, so it is
            // structural schema identity rather than presentation metadata.
            hasher.update(&(variants.len() as u64).to_le_bytes());
            for variant in variants {
                hash_cstr(hasher, variant);
            }
        }
        ColumnType::ScalarEnum { name, variants } => {
            hasher.update(&[14]);
            hash_cstr(hasher, name);
            hasher.update(&(variants.len() as u64).to_le_bytes());
            for variant in variants {
                hash_cstr(hasher, variant);
            }
        }
        // Tag 13, as `EnumPayload` was (15 was the catalogue-native form).
        ColumnType::LegacyEnumPayload { cases } => {
            hasher.update(&[13]);
            hash_legacy_enum_cases(hasher, cases);
        }
        ColumnType::Timestamp => {
            hasher.update(&[5]);
        }
        ColumnType::Uuid => {
            hasher.update(&[6]);
        }
        ColumnType::TransactionId => {
            hasher.update(&[12]);
        }
        ColumnType::Bytea => {
            hasher.update(&[16]);
        }
        ColumnType::Json { schema } => {
            hasher.update(&[11]);
            match schema {
                Some(schema) => {
                    hasher.update(&[1]);
                    if let Ok(encoded) = serde_json::to_vec(schema) {
                        hasher.update(&(encoded.len() as u64).to_le_bytes());
                        hasher.update(&encoded);
                    } else {
                        hasher.update(&0u64.to_le_bytes());
                    }
                }
                None => {
                    hasher.update(&[0]);
                }
            }
        }
        ColumnType::Array { element: elem } => {
            hasher.update(&[7]);
            hash_column_type(hasher, elem);
        }
        ColumnType::Row { columns: desc } => {
            hasher.update(&[8]);
            hash_row_descriptor(hasher, desc);
        }
        ColumnType::Vector { dimensions } => {
            hasher.update(&[17]);
            hasher.update(&dimensions.to_le_bytes());
        }
        ColumnType::Point => {
            hasher.update(&[18]);
        }
    }
}

/// Simple hex encoding/decoding (avoiding external crate).
pub mod hex {
    pub fn encode(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{:02x}", b)).collect()
    }

    pub fn decode(s: &str) -> Result<Vec<u8>, &'static str> {
        if !s.len().is_multiple_of(2) {
            return Err("hex string must have even length");
        }
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).map_err(|_| "invalid hex character"))
            .collect()
    }
}
