use super::*;
use uuid::Uuid;

fn descriptor_hash(descriptor: &RowDescriptor) -> [u8; 32] {
    let mut hasher = jazz_types::sha256::Hasher::new();
    hash_row_descriptor(&mut hasher, descriptor);
    *hasher.finalize().as_bytes()
}

#[test]
fn public_enum_schema_rejects_internal_registry_identity() {
    let error = serde_json::from_str::<ColumnType>(
        r#"{"type":"Enum","variants":["open","done"],"registry_id":9223372036854775808}"#,
    )
    .expect_err("public enum schema must not admit an internal registry identity");

    assert!(error.to_string().contains("registry_id"));
}

#[test]
fn column_descriptor_builder() {
    let col = ColumnDescriptor::new("email", ColumnType::Text)
        .nullable()
        .references("users")
        .default(Value::Text("unknown@example.com".into()));

    assert_eq!(col.name, "email");
    assert_eq!(col.column_type, ColumnType::Text);
    assert!(col.nullable);
    assert_eq!(col.references, Some(TableName::new("users")));
    assert_eq!(col.default, Some(Value::Text("unknown@example.com".into())));
}

#[test]
fn column_descriptor_deserializes_payload_without_default() {
    let col: ColumnDescriptor = serde_json::from_str(
        r#"{
            "name":"email",
            "column_type":{"type":"Text"},
            "nullable":true,
            "references":"users"
        }"#,
    )
    .expect("deserialize column descriptor without default");

    assert_eq!(col.name, "email");
    assert_eq!(col.column_type, ColumnType::Text);
    assert!(col.nullable);
    assert_eq!(col.references, Some(TableName::new("users")));
    assert_eq!(col.default, None);
}

#[test]
fn column_descriptor_deserializes_payload_with_default() {
    let col: ColumnDescriptor = serde_json::from_str(
        r#"{
            "name":"email",
            "column_type":{"type":"Text"},
            "nullable":true,
            "references":"users",
            "default":{"type":"Text","value":"unknown@example.com"}
        }"#,
    )
    .expect("deserialize column descriptor without default");

    assert_eq!(col.name, "email");
    assert_eq!(col.column_type, ColumnType::Text);
    assert!(col.nullable);
    assert_eq!(col.references, Some(TableName::new("users")));
    assert_eq!(col.default, Some(Value::Text("unknown@example.com".into())));
}

#[test]
fn column_descriptor_deserializes_payload_with_merge_strategy() {
    let col: ColumnDescriptor = serde_json::from_str(
        r#"{
            "name":"count",
            "column_type":{"type":"Integer"},
            "nullable":false,
            "merge_strategy":"Counter"
        }"#,
    )
    .expect("deserialize column descriptor with merge strategy");

    assert_eq!(col.name, "count");
    assert_eq!(col.column_type, ColumnType::Integer);
    assert!(!col.nullable);
    assert_eq!(col.merge_strategy, Some(ColumnMergeStrategy::Counter));
}

#[test]
fn row_descriptor_column_lookup() {
    let descriptor = RowDescriptor::new(vec![
        ColumnDescriptor::new("id", ColumnType::Uuid),
        ColumnDescriptor::new("name", ColumnType::Text),
        ColumnDescriptor::new("age", ColumnType::Integer),
    ]);

    assert_eq!(descriptor.column_index("id"), Some(0));
    assert_eq!(descriptor.column_index("name"), Some(1));
    assert_eq!(descriptor.column_index("age"), Some(2));
    assert_eq!(descriptor.column_index("unknown"), None);
}

#[test]
fn column_type_row_serializes_columns_as_array() {
    let column_type = ColumnType::Row {
        columns: Box::new(RowDescriptor::new(vec![
            ColumnDescriptor::new("id", ColumnType::Uuid),
            ColumnDescriptor::new("name", ColumnType::Text),
        ])),
    };

    let json = serde_json::to_value(&column_type).expect("serialize row column type");
    assert_eq!(json["type"], "Row");
    assert!(json["columns"].is_array());
    assert_eq!(json["columns"][0]["name"], "id");
    assert_eq!(json["columns"][1]["name"], "name");
}

#[test]
fn value_column_type() {
    assert_eq!(Value::Integer(42).column_type(), Some(ColumnType::Integer));
    assert_eq!(Value::BigInt(42).column_type(), Some(ColumnType::BigInt));
    assert_eq!(
        Value::Boolean(true).column_type(),
        Some(ColumnType::Boolean)
    );
    assert_eq!(
        Value::Text("hello".into()).column_type(),
        Some(ColumnType::Text)
    );
    assert_eq!(
        Value::Timestamp(123).column_type(),
        Some(ColumnType::Timestamp)
    );
    assert_eq!(
        Value::Uuid(crate::object::ObjectId::from_uuid(Uuid::nil())).column_type(),
        Some(ColumnType::Uuid)
    );
    assert_eq!(
        Value::TransactionId([7; 16]).column_type(),
        Some(ColumnType::TransactionId)
    );
    assert_eq!(
        Value::Bytea(vec![0, 1, 2, 3]).column_type(),
        Some(ColumnType::Bytea)
    );
    assert_eq!(Value::Null.column_type(), None);
}

#[test]
fn value_bigint_json_round_trips_losslessly_as_decimal_string() {
    let json =
        serde_json::to_value(Value::BigInt(9_007_199_254_740_993)).expect("serialize bigint value");

    assert_eq!(json["type"], "BigInt");
    assert_eq!(json["value"], "9007199254740993");

    let value: Value = serde_json::from_value(json).expect("deserialize bigint value");
    assert_eq!(value, Value::BigInt(9_007_199_254_740_993));
}

#[test]
fn value_bigint_deserializes_legacy_numeric_json() {
    let value: Value = serde_json::from_str(r#"{"type":"BigInt","value":42}"#)
        .expect("deserialize numeric bigint value");

    assert_eq!(value, Value::BigInt(42));
}

#[test]
fn value_deserializes_timestamp_from_integral_float() {
    let value: Value = serde_json::from_str(r#"{"type":"Timestamp","value":1773285322816.0}"#)
        .expect("deserialize timestamp");

    assert_eq!(value, Value::Timestamp(1773285322816));
}

#[test]
fn value_rejects_fractional_float_timestamp() {
    let error = serde_json::from_str::<Value>(r#"{"type":"Timestamp","value":1.5}"#)
        .expect_err("fractional timestamp should be rejected");

    assert!(error.to_string().contains("timestamp must be an integer"));
}

#[test]
fn row_descriptor_hash_changes_when_merge_strategy_changes() {
    let lww = RowDescriptor::new(vec![ColumnDescriptor::new("count", ColumnType::Integer)]);
    let counter = RowDescriptor::new(vec![
        ColumnDescriptor::new("count", ColumnType::Integer)
            .merge_strategy(ColumnMergeStrategy::Counter),
    ]);

    assert_ne!(
        descriptor_hash(&lww),
        descriptor_hash(&counter),
        "changing only the merge strategy should change the schema hash"
    );
}

#[test]
fn merge_strategies_round_trip_and_unknown_ones_are_refused_by_name() {
    for strategy in [
        ColumnMergeStrategy::Counter,
        ColumnMergeStrategy::GSet,
        ColumnMergeStrategy::Text,
        ColumnMergeStrategy::Markdown,
        ColumnMergeStrategy::Html,
    ] {
        let json = serde_json::to_string(&strategy).unwrap();
        assert_eq!(
            serde_json::from_str::<ColumnMergeStrategy>(&json).unwrap(),
            strategy
        );
    }
    let error = serde_json::from_str::<ColumnMergeStrategy>(r#""RichText""#)
        .expect_err("a strategy this build does not know is refused");
    assert!(
        error
            .to_string()
            .contains("merge strategy `RichText` is not supported by this version of Jazz"),
        "{error}"
    );
}

#[test]
fn text_merge_strategies_hash_apart() {
    let hashes: Vec<[u8; 32]> = [
        ColumnMergeStrategy::Text,
        ColumnMergeStrategy::Markdown,
        ColumnMergeStrategy::Html,
    ]
    .into_iter()
    .map(|strategy| {
        descriptor_hash(&RowDescriptor::new(vec![
            ColumnDescriptor::new("body", ColumnType::Text).merge_strategy(strategy),
        ]))
    })
    .collect();
    assert_ne!(hashes[0], hashes[1]);
    assert_ne!(hashes[1], hashes[2]);
    assert_ne!(hashes[0], hashes[2]);
}

// ========================================================================
// Schema Hash Tests
// ========================================================================

#[test]
fn schema_hash_deterministic() {
    let schema = SchemaBuilder::new()
        .table(
            TableSchema::builder("users")
                .column("id", ColumnType::Uuid)
                .column("name", ColumnType::Text),
        )
        .build();

    let hash1 = SchemaHash::compute(&schema);
    let hash2 = SchemaHash::compute(&schema);
    assert_eq!(hash1, hash2);
}

#[test]
fn schema_hash_column_order_sensitive() {
    // Schema with columns in different order should have a different hash so
    // physical row layouts can be bootstrapped precisely from catalogue schemas.
    let schema1 = SchemaBuilder::new()
        .table(
            TableSchema::builder("users")
                .column("id", ColumnType::Uuid)
                .column("name", ColumnType::Text)
                .column("age", ColumnType::Integer),
        )
        .build();

    // Build same schema with different column order
    let schema2: Schema = [(
        TableName::new("users"),
        TableSchema::new(RowDescriptor::new(vec![
            ColumnDescriptor::new("age", ColumnType::Integer),
            ColumnDescriptor::new("id", ColumnType::Uuid),
            ColumnDescriptor::new("name", ColumnType::Text),
        ])),
    )]
    .into_iter()
    .collect();

    let hash1 = SchemaHash::compute(&schema1);
    let hash2 = SchemaHash::compute(&schema2);
    assert_ne!(hash1, hash2, "Column order should affect schema hash");
}

#[test]
fn schema_hash_table_order_independent() {
    // Build with tables in different orders
    let schema1 = SchemaBuilder::new()
        .table(TableSchema::builder("users").column("id", ColumnType::Uuid))
        .table(TableSchema::builder("posts").column("id", ColumnType::Uuid))
        .build();

    let schema2 = SchemaBuilder::new()
        .table(TableSchema::builder("posts").column("id", ColumnType::Uuid))
        .table(TableSchema::builder("users").column("id", ColumnType::Uuid))
        .build();

    let hash1 = SchemaHash::compute(&schema1);
    let hash2 = SchemaHash::compute(&schema2);
    assert_eq!(hash1, hash2, "Table order should not affect hash");
}

#[test]
fn schema_hash_enum_variant_order_sensitive() {
    let schema1 = SchemaBuilder::new()
        .table(TableSchema::builder("todos").column(
            "status",
            ColumnType::Enum {
                variants: vec![
                    "done".to_string(),
                    "in_progress".to_string(),
                    "todo".to_string(),
                ],
            },
        ))
        .build();

    let schema2 = SchemaBuilder::new()
        .table(TableSchema::builder("todos").column(
            "status",
            ColumnType::Enum {
                variants: vec![
                    "todo".to_string(),
                    "done".to_string(),
                    "in_progress".to_string(),
                ],
            },
        ))
        .build();

    let hash1 = SchemaHash::compute(&schema1);
    let hash2 = SchemaHash::compute(&schema2);
    assert_ne!(
        hash1, hash2,
        "Enum variant order assigns durable tag meanings"
    );
}

#[test]
fn schema_hash_matches_portable_column_types_cross_runtime_fixture() {
    #[derive(serde::Deserialize)]
    struct ColumnTypeHashFixture {
        #[serde(rename = "schemaLayoutVersion")]
        schema_layout_version: u16,
        #[serde(rename = "columnTypeCases")]
        column_type_cases: Vec<ColumnTypeHashCase>,
    }
    #[derive(serde::Deserialize)]
    struct ColumnTypeHashCase {
        name: String,
        #[serde(rename = "columnType")]
        column_type: ColumnType,
        nullable: bool,
        hash: String,
    }

    let fixture: ColumnTypeHashFixture = serde_json::from_str(include_str!(
        "../../../../../../../../packages/jazz-tools/src/testing/fixtures/structural-schema-hashes.json"
    ))
    .expect("portable column-type hash fixture is valid JSON");

    assert_eq!(fixture.schema_layout_version, 11);
    assert_eq!(
        fixture
            .column_type_cases
            .iter()
            .map(|case| case.name.as_str())
            .collect::<Vec<_>>(),
        vec![
            "integer",
            "bigint",
            "double",
            "boolean",
            "text",
            "json",
            "enum",
            "enum-reordered",
            "timestamp",
            "uuid",
            "bytea",
            "array",
            "row",
            "nullable-text",
            "nested-composite",
        ],
        "the shared corpus covers every portable scalar tag plus nullable and nested shapes"
    );

    let hashes: Vec<_> = fixture
        .column_type_cases
        .iter()
        .map(|case| {
            let table = if case.nullable {
                TableSchema::builder("values").nullable_column("value", case.column_type.clone())
            } else {
                TableSchema::builder("values").column("value", case.column_type.clone())
            };
            let schema = SchemaBuilder::new().table(table).build();
            let hash = SchemaHash::compute(&schema).to_hex();
            assert_eq!(hash, case.hash, "fixture hash for {}", case.name);
            hash
        })
        .collect();

    assert_eq!(
        hashes.len(),
        hashes
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        "each shared corpus case has a unique structural hash"
    );
}

// This public schema-hash corpus stays beside the structural unit tests because
// its observable contract is the exact cross-runtime hash, not database behavior.
#[test]
fn schema_hash_matches_default_values_cross_runtime_fixture() {
    let cases = vec![
        (
            "integer-min",
            ColumnType::Integer,
            Some(Value::Integer(i32::MIN)),
        ),
        (
            "integer-max",
            ColumnType::Integer,
            Some(Value::Integer(i32::MAX)),
        ),
        (
            "bigint-min",
            ColumnType::BigInt,
            Some(Value::BigInt(i64::MIN)),
        ),
        (
            "bigint-max",
            ColumnType::BigInt,
            Some(Value::BigInt(i64::MAX)),
        ),
        ("double", ColumnType::Double, Some(Value::Double(-12.5))),
        (
            "boolean-false",
            ColumnType::Boolean,
            Some(Value::Boolean(false)),
        ),
        (
            "text-unicode",
            ColumnType::Text,
            Some(Value::Text("café 🌿".into())),
        ),
        (
            "json",
            ColumnType::Json { schema: None },
            Some(Value::Text(r#"{"count":2}"#.into())),
        ),
        (
            "json-schema",
            ColumnType::Json {
                schema: Some(
                    serde_json::json!({"type": "object", "properties": {"z": {"minimum": 1.25, "type": "number"}, "a": {"type": "string"}, "\u{e000}": {"type": "string"}, "\u{10000}": {"type": "string"}}, "additionalProperties": false}),
                ),
            },
            Some(Value::Text(r#"{"z":2,"a":"ok"}"#.into())),
        ),
        (
            "timestamp",
            ColumnType::Timestamp,
            Some(Value::Timestamp(1_700_000_000_123)),
        ),
        (
            "uuid",
            ColumnType::Uuid,
            Some(Value::Uuid(crate::object::ObjectId::from_uuid(
                Uuid::from_u128(0x00112233445566778899aabbccddeeff),
            ))),
        ),
        (
            "bytea",
            ColumnType::Bytea,
            Some(Value::Bytea(vec![0, 1, 127, 128, 255])),
        ),
        (
            "array",
            ColumnType::Array {
                element: Box::new(ColumnType::Integer),
            },
            Some(Value::Array(vec![Value::Integer(-1), Value::Integer(2)])),
        ),
        (
            "empty-array",
            ColumnType::Array {
                element: Box::new(ColumnType::Integer),
            },
            Some(Value::Array(vec![])),
        ),
        (
            "row",
            ColumnType::Row {
                columns: Box::new(RowDescriptor::new(vec![
                    ColumnDescriptor::new("count", ColumnType::Integer),
                    ColumnDescriptor::new("note", ColumnType::Text).nullable(),
                ])),
            },
            Some(Value::Row {
                id: None,
                values: vec![Value::Integer(3), Value::Null],
            }),
        ),
        (
            "enum",
            ColumnType::Enum {
                variants: vec!["draft".into(), "active".into()],
            },
            Some(Value::Text("active".into())),
        ),
        ("null", ColumnType::Text, Some(Value::Null)),
        ("absent", ColumnType::Text, None),
        (
            "branch-by",
            ColumnType::Text,
            Some(Value::Text("main".into())),
        ),
        ("merge-only", ColumnType::Integer, None),
        (
            "default-and-merge",
            ColumnType::Integer,
            Some(Value::Integer(5)),
        ),
    ];
    let actual: Vec<_> = cases.into_iter().map(|(name, column_type, default)| {
        let nullable = matches!(name, "null" | "absent");
        let mut table = match &default {
            Some(value) => TableSchema::builder("values").column_with_default("value", column_type.clone(), value.clone()),
            None => TableSchema::builder("values").column("value", column_type.clone()),
        };
        if name == "branch-by" { table = table.branch_by("value"); }
        let mut table = table.build();
        table.columns.columns[0].nullable = nullable;
        if matches!(name, "merge-only" | "default-and-merge") {
            table.columns.columns[0].merge_strategy = Some(ColumnMergeStrategy::Counter);
        }
        let schema: Schema = [(TableName::new("values"), table)].into_iter().collect();
        let mut case = serde_json::json!({ "name": name, "columnType": column_type, "nullable": nullable, "hash": SchemaHash::compute(&schema).to_hex() });
        if let Some(default) = default { case["default"] = serde_json::to_value(default).unwrap(); }
        if name == "branch-by" { case["branchBy"] = serde_json::json!(["value"]); }
        if matches!(name, "merge-only" | "default-and-merge") { case["mergeStrategy"] = serde_json::json!("Counter"); }
        case
    }).collect();
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../../../../packages/jazz-tools/src/testing/fixtures/structural-schema-hashes.json"
    ))
    .unwrap();
    assert_eq!(serde_json::Value::Array(actual), fixture["defaultCases"]);
}

#[test]
fn schema_hash_different_schemas() {
    let schema1 = SchemaBuilder::new()
        .table(TableSchema::builder("users").column("id", ColumnType::Uuid))
        .build();

    let schema2 = SchemaBuilder::new()
        .table(
            TableSchema::builder("users")
                .column("id", ColumnType::Uuid)
                .column("name", ColumnType::Text),
        )
        .build();

    let hash1 = SchemaHash::compute(&schema1);
    let hash2 = SchemaHash::compute(&schema2);
    assert_ne!(
        hash1, hash2,
        "Different schemas should have different hashes"
    );
}

#[test]
fn schema_hash_ignores_policies() {
    let schema_without_policies = SchemaBuilder::new()
        .table(
            TableSchema::builder("users")
                .column("id", ColumnType::Uuid)
                .column("owner_id", ColumnType::Uuid),
        )
        .build();

    let schema_with_policies = SchemaBuilder::new()
        .table(
            TableSchema::builder("users")
                .column("id", ColumnType::Uuid)
                .column("owner_id", ColumnType::Uuid)
                .policies(TablePolicies::new().with_select(PolicyExpr::eq_session(
                    "owner_id",
                    vec!["claims".to_string(), "user_id".to_string()],
                ))),
        )
        .build();

    assert_eq!(
        SchemaHash::compute(&schema_without_policies),
        SchemaHash::compute(&schema_with_policies),
        "Policy-only changes should not affect schema identity",
    );
}

#[test]
fn schema_hash_matches_v9_default_index_fixture() {
    let schema = SchemaBuilder::new()
        .table(
            TableSchema::builder("todos")
                .column("title", ColumnType::Text)
                .column("done", ColumnType::Boolean),
        )
        .build();

    assert_eq!(
        SchemaHash::compute(&schema).to_string(),
        "0a458c0de89c376d9c4ba504f853340705ffe05de9233494417f11c61ad26c3f",
    );
}

#[test]
fn schema_hash_changes_when_indexed_columns_override_changes() {
    let default_indexes = SchemaBuilder::new()
        .table(
            TableSchema::builder("todos")
                .column("title", ColumnType::Text)
                .column("done", ColumnType::Boolean),
        )
        .build();

    let explicit_subset = SchemaBuilder::new()
        .table(
            TableSchema::builder("todos")
                .column("title", ColumnType::Text)
                .column("done", ColumnType::Boolean)
                .index_only(["done"]),
        )
        .build();

    assert_ne!(
        SchemaHash::compute(&default_indexes),
        SchemaHash::compute(&explicit_subset),
    );
}

#[test]
fn schema_hash_distinguishes_explicit_empty_index_override() {
    let schema_without_override = SchemaBuilder::new()
        .table(
            TableSchema::builder("todos")
                .column("title", ColumnType::Text)
                .column("done", ColumnType::Boolean),
        )
        .build();

    let schema_with_empty_override = SchemaBuilder::new()
        .table(
            TableSchema::builder("todos")
                .column("title", ColumnType::Text)
                .column("done", ColumnType::Boolean)
                .index_only(std::iter::empty::<&str>()),
        )
        .build();

    assert_ne!(
        SchemaHash::compute(&schema_without_override),
        SchemaHash::compute(&schema_with_empty_override),
        "an explicit empty index override changes indexing semantics",
    );
}

#[test]
fn schema_hash_changes_when_column_default_changes() {
    let schema1 = SchemaBuilder::new()
        .table(TableSchema::builder("users").column("role", ColumnType::Text))
        .build();

    let schema2 = SchemaBuilder::new()
        .table(TableSchema::builder("users").column_with_default(
            "role",
            ColumnType::Text,
            Value::Text("member".into()),
        ))
        .build();

    let hash1 = SchemaHash::compute(&schema1);
    let hash2 = SchemaHash::compute(&schema2);

    assert_ne!(
        hash1, hash2,
        "Changing only a column default should change the schema hash"
    );
}

#[test]
fn schema_hash_short() {
    let schema = SchemaBuilder::new()
        .table(TableSchema::builder("users").column("id", ColumnType::Uuid))
        .build();

    let hash = SchemaHash::compute(&schema);
    let short = hash.short();

    assert_eq!(short.len(), 12, "Short hash should be 12 hex chars");
    assert!(short.chars().all(|c| c.is_ascii_hexdigit()));
}

#[test]
fn schema_hash_to_object_id_deterministic() {
    let schema = SchemaBuilder::new()
        .table(TableSchema::builder("users").column("id", ColumnType::Uuid))
        .build();

    let hash = SchemaHash::compute(&schema);
    let oid1 = hash.to_object_id();
    let oid2 = hash.to_object_id();

    assert_eq!(oid1, oid2, "Same hash should produce same ObjectId");
}

#[test]
fn schema_hash_to_object_id_different_hashes() {
    let schema1 = SchemaBuilder::new()
        .table(TableSchema::builder("users").column("id", ColumnType::Uuid))
        .build();
    let schema2 = SchemaBuilder::new()
        .table(TableSchema::builder("posts").column("id", ColumnType::Uuid))
        .build();

    let hash1 = SchemaHash::compute(&schema1);
    let hash2 = SchemaHash::compute(&schema2);

    assert_ne!(
        hash1.to_object_id(),
        hash2.to_object_id(),
        "Different hashes should produce different ObjectIds"
    );
}

#[test]
fn table_schema_builder() {
    let (name, schema) = TableSchema::builder("users")
        .column("id", ColumnType::Uuid)
        .column_with_default("role", ColumnType::Text, Value::Text("member".into()))
        .nullable_column("email", ColumnType::Text)
        .fk_column("org_id", "orgs")
        .nullable_fk_column("manager_id", "users")
        .build_named();

    assert_eq!(name.as_str(), "users");
    assert_eq!(schema.columns.columns.len(), 5);

    let id_col = schema.columns.column("id").unwrap();
    assert_eq!(id_col.column_type, ColumnType::Uuid);
    assert!(!id_col.nullable);

    let role_col = schema.columns.column("role").unwrap();
    assert_eq!(role_col.column_type, ColumnType::Text);
    assert_eq!(role_col.default, Some(Value::Text("member".into())));
    assert!(!role_col.nullable);

    let email_col = schema.columns.column("email").unwrap();
    assert_eq!(email_col.column_type, ColumnType::Text);
    assert!(email_col.nullable);

    let org_col = schema.columns.column("org_id").unwrap();
    assert_eq!(org_col.column_type, ColumnType::Uuid);
    assert!(!org_col.nullable);
    assert_eq!(org_col.references, Some(TableName::new("orgs")));

    let manager_col = schema.columns.column("manager_id").unwrap();
    assert!(manager_col.nullable);
    assert_eq!(manager_col.references, Some(TableName::new("users")));
}

#[test]
fn row_descriptor_content_hash() {
    let desc1 = RowDescriptor::new(vec![
        ColumnDescriptor::new("id", ColumnType::Uuid),
        ColumnDescriptor::new("name", ColumnType::Text),
    ]);

    let desc2 = RowDescriptor::new(vec![
        ColumnDescriptor::new("name", ColumnType::Text),
        ColumnDescriptor::new("id", ColumnType::Uuid),
    ]);

    // Same columns, different order -> different hash because physical layout changes.
    assert_ne!(descriptor_hash(&desc1), descriptor_hash(&desc2));

    // Different columns -> different hash
    let desc3 = RowDescriptor::new(vec![ColumnDescriptor::new("id", ColumnType::Uuid)]);
    assert_ne!(descriptor_hash(&desc1), descriptor_hash(&desc3));

    let desc4 = RowDescriptor::new(vec![
        ColumnDescriptor::new("id", ColumnType::Uuid),
        ColumnDescriptor::new("name", ColumnType::Text).default(Value::Text("anonymous".into())),
    ]);
    assert_ne!(
        descriptor_hash(&desc1),
        descriptor_hash(&desc4),
        "Column defaults should affect row descriptor content hash"
    );
}

/// Alice's schema cannot replace the generated row UUID with any explicit id type.
#[test]
fn explicit_table_id_columns_are_rejected() {
    for column_type in [ColumnType::Uuid, ColumnType::Text, ColumnType::Integer] {
        let source = SchemaBuilder::new()
            .table(TableSchema::builder("items").column("id", column_type))
            .build();
        let error =
            crate::schema::JazzSchema::new(&source).expect_err("explicit id must be rejected");
        assert_eq!(
            error.to_string(),
            "$.items.columns.id: column name \"id\" is reserved for the automatically generated UUID row ID"
        );
    }
    let source = SchemaBuilder::new()
        .table(TableSchema::builder("items").nullable_column("id", ColumnType::Uuid))
        .build();
    assert!(
        crate::schema::JazzSchema::new(&source)
            .unwrap_err()
            .to_string()
            .contains("reserved")
    );
}

#[test]
fn user_columns_starting_with_dollar_are_rejected() {
    for column_name in ["$createdAt", "$foo"] {
        let source = SchemaBuilder::new()
            .table(TableSchema::builder("items").column(column_name, ColumnType::Text))
            .build();
        let error = crate::schema::JazzSchema::new(&source)
            .expect_err("user columns starting with '$' must be rejected");
        assert!(
            error
                .to_string()
                .starts_with(&format!("$.items.columns.{column_name}: ")),
            "expected the reserved column path, got {error}"
        );
        assert!(
            error.to_string().contains("reserved for magic columns"),
            "expected the reserved magic-column error, got {error}"
        );
    }
}

#[test]
fn ordinary_created_at_column_is_accepted() {
    let source = SchemaBuilder::new()
        .table(TableSchema::builder("items").column("createdAt", ColumnType::Timestamp))
        .build();

    let schema =
        crate::schema::JazzSchema::new(&source).expect("ordinary createdAt column is allowed");
    let table = schema
        .tables()
        .iter()
        .find(|table| table.name == "items")
        .expect("items table is present");
    assert!(
        table
            .columns
            .iter()
            .any(|column| column.name == "createdAt")
    );
}

// Composite indexes are part of schema identity. Like the corpora above, the
// observable contract is the exact cross-runtime hash (TypeScript consumes the
// same fixture), not database behavior, so this stays beside the unit tests.
#[test]
fn schema_hash_matches_composite_index_cross_runtime_fixture() {
    #[derive(serde::Deserialize)]
    struct CompositeIndexHashFixture {
        #[serde(rename = "compositeIndexCases")]
        cases: Vec<CompositeIndexHashCase>,
    }
    #[derive(serde::Deserialize)]
    struct CompositeIndexHashCase {
        name: String,
        columns: Vec<String>,
        #[serde(rename = "compositeIndexes")]
        composite_indexes: Vec<Vec<String>>,
        hash: String,
    }

    let fixture: CompositeIndexHashFixture = serde_json::from_str(include_str!(
        "../../../../../../../../packages/jazz-tools/src/testing/fixtures/structural-schema-hashes.json"
    ))
    .expect("composite-index hash fixture is valid JSON");

    let mut hashes = std::collections::BTreeMap::new();
    for case in &fixture.cases {
        let mut table = TableSchema::builder("values");
        for column in &case.columns {
            table = table.column(column.as_str(), ColumnType::Text);
        }
        for columns in &case.composite_indexes {
            table = table.composite_index(columns.iter().map(String::as_str));
        }
        let schema = SchemaBuilder::new().table(table).build();
        let hash = SchemaHash::compute(&schema).to_hex();
        assert_eq!(hash, case.hash, "fixture hash for {}", case.name);
        hashes.insert(case.name.as_str(), hash);
    }

    let plain = SchemaHash::compute(
        &SchemaBuilder::new()
            .table(
                TableSchema::builder("values")
                    .column("owner", ColumnType::Text)
                    .column("updated", ColumnType::Text),
            )
            .build(),
    )
    .to_hex();
    assert_ne!(
        hashes["composite-one"], plain,
        "declaring a composite index changes schema identity"
    );
    assert_ne!(
        hashes["composite-one"], hashes["composite-column-order-is-identity"],
        "column order inside one composite index is significant"
    );
    assert_eq!(
        hashes["composite-two-declared-sorted"], hashes["composite-two-declared-reversed"],
        "declaration order of distinct composite indexes is not identity"
    );
}

// Full history must hash as schemas did before retention existed, so no
// deployed schema changes identity; latest-only is a distinct schema.
#[test]
fn schema_hash_matches_history_retention_cross_runtime_fixture() {
    #[derive(serde::Deserialize)]
    struct HistoryHashFixture {
        #[serde(rename = "historyCases")]
        cases: Vec<HistoryHashCase>,
    }
    #[derive(serde::Deserialize)]
    struct HistoryHashCase {
        name: String,
        history: Option<String>,
        hash: String,
    }

    let fixture: HistoryHashFixture = serde_json::from_str(include_str!(
        "../../../../../../../../packages/jazz-tools/src/testing/fixtures/structural-schema-hashes.json"
    ))
    .expect("history hash fixture is valid JSON");

    let mut hashes = std::collections::BTreeMap::new();
    for case in &fixture.cases {
        let mut table = TableSchema::builder("values").column("value", ColumnType::Text);
        match case.history.as_deref() {
            None => {}
            Some("latest") => table = table.latest_only(),
            Some(other) => panic!("unknown retention {other:?} in {}", case.name),
        }
        let schema = SchemaBuilder::new().table(table).build();
        let hash = SchemaHash::compute(&schema).to_hex();
        assert_eq!(hash, case.hash, "fixture hash for {}", case.name);
        hashes.insert(case.name.as_str(), hash);
    }

    let column_type_case = SchemaHash::compute(
        &SchemaBuilder::new()
            .table(TableSchema::builder("values").column("value", ColumnType::Text))
            .build(),
    )
    .to_hex();
    assert_eq!(
        hashes["full"], column_type_case,
        "full history hashes like a schema written before retention existed"
    );
    assert_ne!(
        hashes["latest"], hashes["full"],
        "latest-only is a distinct schema identity"
    );
}

#[test]
fn history_retention_json_omits_full_and_names_latest() {
    let full = TableSchema::builder("values")
        .column("value", ColumnType::Text)
        .build();
    let latest = TableSchema::builder("values")
        .column("value", ColumnType::Text)
        .latest_only()
        .build();

    let full_json = serde_json::to_value(&full).unwrap();
    let latest_json = serde_json::to_value(&latest).unwrap();
    assert!(full_json.get("history").is_none());
    assert_eq!(latest_json["history"], "latest");

    let decoded: TableSchema = serde_json::from_value(latest_json).unwrap();
    assert_eq!(decoded.history, HistoryRetention::Latest);
    let decoded: TableSchema = serde_json::from_value(full_json).unwrap();
    assert_eq!(decoded.history, HistoryRetention::Full);

    let mut unknown = serde_json::to_value(&full).unwrap();
    unknown["history"] = "30d".into();
    assert!(
        serde_json::from_value::<TableSchema>(unknown).is_err(),
        "a retention this version does not know is refused, not read as full"
    );
}

#[test]
fn value_json_shape_is_pinned() {
    let id = crate::object::ObjectId::from_uuid(Uuid::from_bytes([7; 16]));
    let value = Value::Array(vec![
        Value::Integer(-1),
        Value::BigInt(i64::MIN),
        Value::Double(0.5),
        Value::Boolean(false),
        Value::Text("t".into()),
        Value::Timestamp(9),
        Value::Uuid(id),
        Value::TransactionId([1; 16]),
        Value::Bytea(vec![0, 255]),
        Value::Row {
            id: Some(id),
            values: vec![Value::Null],
        },
        Value::Row {
            id: None,
            values: vec![],
        },
        Value::Null,
    ]);
    let json = r#"{"type":"Array","value":[{"type":"Integer","value":-1},{"type":"BigInt","value":"-9223372036854775808"},{"type":"Double","value":0.5},{"type":"Boolean","value":false},{"type":"Text","value":"t"},{"type":"Timestamp","value":9},{"type":"Uuid","value":"07070707-0707-0707-0707-070707070707"},{"type":"TransactionId","value":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]},{"type":"Bytea","value":[0,255]},{"type":"Row","value":{"id":"07070707-0707-0707-0707-070707070707","values":[{"type":"Null"}]}},{"type":"Row","value":{"values":[]}},{"type":"Null"}]}"#;
    assert_eq!(serde_json::to_string(&value).unwrap(), json);
    assert_eq!(serde_json::from_str::<Value>(json).unwrap(), value);
    let row = |values| Value::Row { id: None, values };
    for (input, decoded) in [
        (
            r#"{"value":[{"value":{"values":[{"type":"Null"}]},"type":"Row"}],"type":"Array"}"#,
            Value::Array(vec![row(vec![Value::Null])]),
        ),
        (
            r#"{"type":"Row","value":{"values":[],"extra":1}}"#,
            row(vec![]),
        ),
        (r#"{"type":"Null","value":null}"#, Value::Null),
        (r#"["Integer",3]"#, Value::Integer(3)),
    ] {
        assert_eq!(
            serde_json::from_str::<Value>(input).unwrap(),
            decoded,
            "{input}"
        );
    }
    for (input, error) in [
        (
            r#"{"value":[{"value":{"values":[],"id":"x"},"type":"Row"}],"type":"Array"}"#,
            "UUID parsing failed: invalid character: found `x` at 1 at line 1 column 72",
        ),
        (
            r#"{"type":"Row","value":{"id":null}}"#,
            "missing field `values` at line 1 column 33",
        ),
        (
            r#"{"type":"Nope"}"#,
            "unknown variant `Nope`, expected one of `Integer`, `BigInt`, `Double`, `Boolean`, \
             `Text`, `Timestamp`, `Uuid`, `TransactionId`, `Bytea`, `Array`, `Row`, \
             `Null` at line 1 column 14",
        ),
        (
            r#"{"type":"Integer"}"#,
            "missing field `value` at line 1 column 18",
        ),
        (
            r#"{"type":"Array","value":[{"type":"BigInt","value":"x"}]}"#,
            "bigint string must be a signed 64-bit integer at line 1 column 53",
        ),
    ] {
        let actual = serde_json::from_str::<Value>(input)
            .unwrap_err()
            .to_string();
        assert_eq!(actual, error, "{input}");
    }
    for input in [r#"{"type":"Row","value":3}"#, r#""x""#] {
        assert!(serde_json::from_str::<Value>(input).is_err(), "{input}");
    }
    assert_eq!(
        postcard::to_allocvec(&value).unwrap_err(),
        postcard::Error::SerdeSerCustom
    );
    assert_eq!(
        postcard::from_bytes::<Value>(&[0, 1]).unwrap_err(),
        postcard::Error::SerdeDeCustom
    );
}

/// A column type 2.0.0-alpha.64 accepted, an enum whose cases carry fields,
/// still decodes from a stored schema and hashes as .64 hashed it (these
/// are .64's cross-runtime fixture hashes), so a store whose catalogue
/// holds such a version opens.
#[test]
fn legacy_payload_enum_columns_hash_as_alpha_64_did() {
    let cases = [
        (
            r#"{"type":"EnumPayload","cases":[{"name":"created","fields":[{"name":"title","column_type":{"type":"Text"},"nullable":false}]},{"name":"deleted","fields":[]}]}"#,
            "2556ae3abd5c72c359507a583419b0eec11d12f0d4fc9dd6bd06f7276097281f",
        ),
        (
            r#"{"type":"EnumPayload","cases":[{"name":"deleted","fields":[]},{"name":"created","fields":[{"name":"title","column_type":{"type":"Text"},"nullable":false}]}]}"#,
            "89165a453f1d1805ffa2af2eaaf4d7014399a8d44ef0be690c538a610f1ea135",
        ),
        (
            r#"{"type":"EnumPayload","cases":[{"name":"created","fields":[{"name":"title","column_type":{"type":"Text"},"nullable":true}]},{"name":"deleted","fields":[]}]}"#,
            "a820544a5c3f8e7632d9f578344fccfcf4e6ced02aae9b977359b53fc977bb3f",
        ),
        (
            r#"{"type":"Array","element":{"type":"Row","columns":[{"name":"path","column_type":{"type":"Text"},"nullable":false},{"name":"entries","column_type":{"type":"Array","element":{"type":"Row","columns":[{"name":"score","column_type":{"type":"Double"},"nullable":false},{"name":"kind","column_type":{"type":"Enum","variants":["a","b"]},"nullable":true}]}},"nullable":false},{"name":"event","column_type":{"type":"EnumPayload","cases":[{"name":"changed","fields":[{"name":"by","column_type":{"type":"Uuid"},"nullable":false},{"name":"diff","column_type":{"type":"Bytea"},"nullable":true}]}]},"nullable":true}]}}"#,
            "e19e301349458093efd4c414b765d50e7f4bdff4bf5150874e9551aa9266f398",
        ),
    ];
    for (json, hash) in cases {
        let column_type: ColumnType = serde_json::from_str(json).expect(json);
        // It writes back as it was read.
        assert_eq!(
            serde_json::to_value(&column_type).unwrap(),
            serde_json::from_str::<serde_json::Value>(json).unwrap()
        );
        let schema = SchemaBuilder::new()
            .table(TableSchema::builder("values").column("value", column_type))
            .build();
        assert_eq!(SchemaHash::compute(&schema).to_hex(), hash, "{json}");
    }
}

/// A text-merging column's merge-function version (SPEC 4 §4.3) is part of
/// both schema identities only when a column pins one other than 1: a
/// schema that pins none keeps the hashes it had before versions existed
/// (pinned below from `main`), naming version 1 is the same schema as
/// naming none, and another version makes a schema of its own. The
/// compatibility id ignores it, as it does merge strategies. A model-level test because schema identity is a byte
/// encoding: every node must compute the same one.
#[test]
fn merge_fn_versions_change_hashes_only_when_pinned() {
    let docs = |merge_fn: Option<u32>| {
        let mut schema = SchemaBuilder::new()
            .table(TableSchema::builder("docs").column("title", ColumnType::Text))
            .build();
        let column = &mut schema
            .get_mut(&TableName::new("docs"))
            .unwrap()
            .columns
            .columns[0];
        column.merge_strategy = Some(ColumnMergeStrategy::Markdown);
        column.merge_fn = merge_fn;
        if let Some(version) = merge_fn {
            *column = column.clone().merge_fn(version);
        }
        schema
    };
    let runtime = |schema: &Schema| {
        crate::model::public_schema_convert::convert_public_schema(schema).unwrap()
    };
    assert_eq!(
        SchemaHash::compute(&docs(None)).to_hex(),
        "6ffd341c4e278ad86b25151557fb9edbc2be430450f4a96cc189cb60d45aa690"
    );
    assert_eq!(
        runtime(&docs(None)).version_id().0.to_string(),
        "07a5cd45-23b6-5d62-922d-645044c989c6"
    );
    let public: Vec<_> = [None, Some(1), Some(2)]
        .map(|version| SchemaHash::compute(&docs(version)))
        .into();
    assert_eq!(public[0], public[1], "version 1 is the default");
    assert_ne!(public[1], public[2]);
    // Even set on the field directly, version 1 hashes as none.
    let mut direct = docs(None);
    direct
        .get_mut(&TableName::new("docs"))
        .unwrap()
        .columns
        .columns[0]
        .merge_fn = Some(1);
    assert_eq!(SchemaHash::compute(&direct), public[0]);
    assert_eq!(
        runtime(&direct).version_id(),
        runtime(&docs(None)).version_id()
    );
    let json = serde_json::to_value(&docs(Some(1))).unwrap();
    assert_eq!(json, serde_json::to_value(&docs(None)).unwrap());
    let read: ColumnDescriptor = serde_json::from_value(serde_json::json!({
        "name": "title", "column_type": { "type": "Text" }, "nullable": false,
        "merge_strategy": "Markdown", "merge_fn": 1
    }))
    .unwrap();
    assert_eq!(read.merge_fn, None, "a stated version 1 reads as none");
    let versions: Vec<_> = [None, Some(1), Some(2)]
        .map(|version| runtime(&docs(version)))
        .into();
    assert_eq!(versions[0].version_id(), versions[1].version_id());
    assert_ne!(versions[1].version_id(), versions[2].version_id());
    // A pinned version's identities, pinned too: the public hash's
    // `[1, version LE]` after the strategy, and the runtime id's
    // `jazz-schema-merge-fn-versions` section before the rest.
    assert_eq!(
        SchemaHash::compute(&docs(Some(2))).to_hex(),
        "f3761508ad8f38f66abdb728ff743b785090727e23d10a31bd73633432897f0e"
    );
    assert_eq!(
        versions[2].version_id().0.to_string(),
        "f64b0ca4-f159-549b-83b6-ce1899043881"
    );
    assert_eq!(
        versions[0].compatibility_id(),
        versions[2].compatibility_id()
    );
    // Each column reads its version in one place: its own, else 1.
    let table = |schema: &crate::schema::JazzSchema| {
        schema
            .tables()
            .iter()
            .find(|table| table.name == "docs")
            .unwrap()
            .effective_merge_fn("title")
    };
    assert_eq!(table(&versions[0]), Some(1));
    assert_eq!(table(&versions[2]), Some(2));
    assert_eq!(
        ColumnDescriptor::new("title", ColumnType::Text).effective_merge_fn(),
        None
    );
}

/// A merge-function version needs a text strategy and starts at 1.
#[test]
fn merge_fn_versions_need_a_text_strategy() {
    let column = |strategy: Option<ColumnMergeStrategy>, version: u32| {
        let mut column = ColumnDescriptor::new("v", ColumnType::Text).merge_fn(version);
        column.merge_strategy = strategy;
        column.validate_merge_strategy()
    };
    assert!(column(Some(ColumnMergeStrategy::Text), 1).is_ok());
    assert!(column(Some(ColumnMergeStrategy::Html), 7).is_ok());
    assert!(
        column(None, 2)
            .unwrap_err()
            .contains("only taken by a text")
    );
    // Version 1 is the default, kept as none: naming it is always fine.
    assert!(column(None, 1).is_ok());
    assert!(
        column(Some(ColumnMergeStrategy::Text), 0)
            .unwrap_err()
            .contains("start at 1")
    );
    let mut counter = ColumnDescriptor::new("n", ColumnType::Integer)
        .merge_strategy(ColumnMergeStrategy::Counter);
    counter.merge_fn = Some(1);
    assert!(counter.validate_merge_strategy().is_err());
}

/// A text strategy on a required `bytes` column is the stored column of an
/// encrypted text column (SPEC 4 `INV-HIST-24`'s exception): the schema
/// takes it only with the `e2ee-text-merge` gate on, and never on an
/// optional one or for `counter` or `g-set`.
#[test]
fn a_text_strategy_on_bytes_follows_the_gate() {
    let bytes = |strategy| {
        ColumnDescriptor::new("body", ColumnType::Bytea)
            .merge_strategy(strategy)
            .validate_merge_strategy()
    };
    for strategy in [
        ColumnMergeStrategy::Text,
        ColumnMergeStrategy::Markdown,
        ColumnMergeStrategy::Html,
    ] {
        assert_eq!(bytes(strategy).is_ok(), cfg!(feature = "e2ee-text-merge"));
        assert!(
            ColumnDescriptor::new("body", ColumnType::Bytea)
                .nullable()
                .merge_strategy(strategy)
                .validate_merge_strategy()
                .is_err()
        );
    }
    assert!(bytes(ColumnMergeStrategy::Counter).is_err());
    assert!(bytes(ColumnMergeStrategy::GSet).is_err());
}
