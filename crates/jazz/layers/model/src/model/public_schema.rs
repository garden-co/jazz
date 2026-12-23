//! Stable public schema and session vocabulary.

pub use crate::model::public_api::policy::{CmpOp, Operation, PolicyExpr, PolicyValue};
pub use crate::model::public_api::session::{AuthMode, Session, WriteContext};
pub use crate::model::public_api::types::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnName, ColumnType, E2eeDeclarations,
    EncryptedColumn, EncryptionEntry, EncryptionSettings, HistoryPolicy, HistoryRetention,
    LegacyEnumCase, OperationPolicy, OrderedRowDelta, QueryResult, QueryResultField, Row, RowDelta,
    RowDescriptor, Schema, SchemaBuilder, SchemaHash, ShardingRule, TableName, TablePolicies,
    TableSchema, TableSchemaBuilder, Value, permissions, policy_expr,
};
pub use crate::model::public_api::types::{
    DEFAULT_MERGE_FN, PlainType, TextMerge, check_supported_merge_fn, normalized_merge_fn,
};
pub use crate::model::public_api::types::{
    SPECIALISED_INDEX_DECL_ENCODING, SPECIALISED_INDEX_NAME_MAX, SpecialisedIndex,
    SpecialisedIndexKind, SpecialisedIndexKindName, TEXT_ANALYZERS, TEXT_FIELD_LENGTH_DEFAULT,
    TEXT_FIELD_LENGTH_MAX, TEXT_WEIGHT_MAX, TextField, VectorAnn, VectorMetric,
    canonical_specialised_index_order, is_specialised_index_name,
};
pub use crate::model::transaction::{OpenTransactionId, TransactionId};
/// Relation-backed policies (`PolicyExpr::ExistsRel`) use the query relation IR.
pub use crate::query::{
    RecursionBound, RelationCmpOp, RelationColumnRef, RelationExpr, RelationJoinCondition,
    RelationJoinKind, RelationKeyRef, RelationPredicate, RelationProjectColumn,
    RelationProjectExpr, RelationRowIdRef, RelationUnionArm, RelationValueRef,
};

use crate::model::json_schema::{self, JsonSchemaError};
use crate::model::json_schema_support;

/// Validate JSON-bearing public values without changing their source text.
///
/// This is shared by schema-default admission and every facade write path so a
/// JSON default cannot bypass the same syntax/schema contract as an explicit
/// value. Arrays recurse because `ColumnType::Array` permits JSON elements.
pub fn validate_json_value(
    value: &Value,
    column_type: &ColumnType,
    path: &str,
) -> Result<(), String> {
    match (value, column_type) {
        (Value::Null, _) => Ok(()),
        (Value::Text(source), ColumnType::Json { schema }) => {
            let instance: serde_json::Value = serde_json::from_str(source)
                .map_err(|error| format!("invalid JSON for column `{path}`: {error}"))?;
            let Some(schema) = schema else {
                return Ok(());
            };
            json_schema::validate(schema, &instance)
                .map_err(|error| json_schema_failure(error, path))
        }
        (Value::Array(values), ColumnType::Array { element }) => {
            values.iter().enumerate().try_for_each(|(index, value)| {
                validate_json_value(value, element, &format!("{path}[{index}]"))
            })
        }
        _ => Ok(()),
    }
}

/// Why a JSON value of column `path` failed its declared schema, worded as
/// [`validate_json_value`] words it.
pub fn json_schema_failure(error: JsonSchemaError, path: &str) -> String {
    match error {
        JsonSchemaError::Mismatch(error) => {
            format!("JSON schema validation failed for column `{path}`: {error}")
        }
        JsonSchemaError::InvalidSchema(error) => format!(
            "JSON schema validation failed for column `{path}`: invalid declared schema: {error}"
        ),
        JsonSchemaError::Unavailable(error) => {
            format!("JSON schema validation unavailable for column `{path}`: {error}")
        }
    }
}

/// Refuse declared JSON Schemas using a feature not every Jazz runtime
/// evaluates (see [`json_schema_support`]). Deployments run it; admitting a
/// schema does not, so a store whose schema already uses one still opens.
pub(crate) fn check_supported_json_schemas(
    column_type: &ColumnType,
    path: &str,
) -> Result<(), String> {
    match column_type {
        ColumnType::Json {
            schema: Some(schema),
        } => json_schema_support::check_supported(schema)
            .map_err(|error| format!("unsupported JSON schema for column `{path}`: {error}")),
        ColumnType::Array { element } => {
            check_supported_json_schemas(element, &format!("{path}[]"))
        }
        ColumnType::Row { columns } => columns.columns.iter().try_for_each(|field| {
            check_supported_json_schemas(
                &field.column_type,
                &format!("{path}.{}", field.name_str()),
            )
        }),
        _ => Ok(()),
    }
}

/// Compile every declared JSON Schema while the public schema is admitted.
///
/// Instance validation stays at writes, but a bad declaration is a schema
/// error even when a nullable column has no value or default yet.
pub(crate) fn validate_json_schemas(column_type: &ColumnType, path: &str) -> Result<(), String> {
    match column_type {
        ColumnType::Json {
            schema: Some(schema),
        } => json_schema::check_schema(schema).map_err(|error| match error {
            JsonSchemaError::InvalidSchema(error) | JsonSchemaError::Mismatch(error) => {
                format!("invalid JSON schema for column `{path}`: {error}")
            }
            JsonSchemaError::Unavailable(error) => {
                format!("JSON schema validation unavailable for column `{path}`: {error}")
            }
        }),
        ColumnType::Array { element } => validate_json_schemas(element, &format!("{path}[]")),
        ColumnType::Row { columns } => columns.columns.iter().try_for_each(|field| {
            validate_json_schemas(&field.column_type, &format!("{path}.{}", field.name_str()))
        }),
        _ => Ok(()),
    }
}
