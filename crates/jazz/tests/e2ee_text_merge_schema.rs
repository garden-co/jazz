//! Encrypted text columns in the schema (E2EE protocol §1.3, §1.5, §5.7;
//! SPEC 4 `INV-HIST-24`; E2EE_SCHEMA_CHANGES.md §3.1), behind the
//! `e2ee-text-merge` gate: what the loaders and the deploy accept and
//! refuse, the `__e2ee_merge_resolutions` system table that comes with the
//! first such column and stays, and the write guard and closed policies
//! that keep it untouched until Core writes marks.
//!
//! ```text
//! notes.body: "bytes" + merge "text" (+ mergeFn)  ◄── stored column: Core decides by it
//! encryption.columns.body: "string"               ◄── what the app reads and writes
//!         │
//!         └─► the version carries __e2ee_merge_resolutions, and so does every later one
//! ```
//!
//! With the gate off, a text strategy on an encrypted column is refused as
//! on `main`, and the merge table is an unknown system table.

use jazz::tools::deployment::artifact::system_tables::{MEMBERS, MERGE_RESOLUTIONS};
use jazz::tools::deployment::artifact::{ArtifactError, load, load_app, rewrite};
use jazz::tools::public_schema::TableName;

/// A notes app whose rows are their own spaces, with `body` as the stored
/// column spec and `entry` as the encryption entry's columns and equality.
fn notes_app(body: &str, entry: &str) -> String {
    format!(
        r#"{{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
        "tables": {{ "notes": {{
            "columns": {{ "body": {body}, "title": "bytes", "__e2ee_eq_title": "bytes" }},
            "encryption": {{ "space": "id", "scope": "notes", {entry} }} }} }} }}"#
    )
}

fn text_app(strategy: &str) -> String {
    notes_app(
        &format!(r#"{{ "type": "bytes", "merge": "{strategy}" }}"#),
        r#""columns": { "body": "string", "title": "string" }, "equality": ["title"]"#,
    )
}

const PERMISSIONS: &str = r#"{ "$schema": "https://jazz.tools/schemas/jazz.permissions.v1.json",
    "tables": { "notes": {
        "read": "exists __e2ee_members(scopeId = table_id('notes'), identifier = this.id, accountId = session.user)",
        "insert": "$createdBy.account = session.user",
        "update": "$createdBy.account = session.user" } } }"#;

fn refusal(result: Result<impl std::fmt::Debug, ArtifactError>) -> String {
    result.expect_err("refused").to_string()
}

fn has_merge_table(schema: &jazz::tools::Schema) -> bool {
    schema.contains_key(&TableName::from(MERGE_RESOLUTIONS))
}

/// With the gate off, Jazz behaves as before encrypted text columns: a text
/// strategy on an encrypted column is refused, and a schema holding the
/// merge table holds an unknown system table.
#[cfg(not(feature = "e2ee-text-merge"))]
mod gate_off {
    use super::*;

    #[test]
    fn a_text_strategy_on_an_encrypted_column_is_refused() {
        for strategy in ["text", "markdown", "html", "counter", "g-set"] {
            let error = refusal(load_app(text_app(strategy).as_bytes()));
            assert!(error.contains("merge strategy"), "{strategy}: {error}");
        }
    }

    #[test]
    fn the_merge_table_is_an_unknown_system_table() {
        use jazz::tools::deployment::artifact::system_tables::{
            check_e2ee_fragment, merge_resolutions_table, with_e2ee_fragment,
        };
        let mut schema = with_e2ee_fragment(&Default::default());
        assert!(check_e2ee_fragment(&schema).unwrap());
        schema.insert(
            TableName::from(MERGE_RESOLUTIONS),
            merge_resolutions_table(),
        );
        let error = check_e2ee_fragment(&schema).unwrap_err();
        assert!(error.contains("unknown system table fragment"), "{error}");
    }
}

#[cfg(feature = "e2ee-text-merge")]
mod gate_on {
    use std::collections::BTreeMap;

    use jazz::db::{
        Db, DbConfig, DbIdentity, DeleteOptions, InsertOptions, ReadOpts, UpdateOptions,
        WriteIdentity, block_on,
    };
    use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
    use jazz::query::Query;
    use jazz::records::Value;
    use jazz::tools::deployment::artifact::load_backend;
    use jazz::tools::deployment::artifact::system_tables::{
        derive_e2ee_policies, merge_resolutions_table,
    };
    use jazz::tools::deployment::{
        DeploymentCatalogue, DeploymentError, DeploymentRequest, prepare_encrypted_deployment,
    };
    use jazz::tools::public_schema::{
        ColumnMergeStrategy, OperationPolicy, PolicyExpr, TablePolicies, TextMerge,
    };
    use jazz::tools::{Lens, LensOp, LensTransform, Schema, SchemaHash};

    use super::*;

    /// An encrypted `string` column takes each text strategy, optional or
    /// not. The version gains the merge table, and the entry the client
    /// reads carries the strategy and merge-function version of its sealed
    /// type (version 1 unless the stored column pins another).
    #[test]
    fn an_encrypted_string_column_takes_a_text_strategy() {
        for (strategy, expected, plain) in [
            ("text", ColumnMergeStrategy::Text, "string"),
            ("markdown", ColumnMergeStrategy::Markdown, "string"),
            ("html", ColumnMergeStrategy::Html, "string?"),
        ] {
            let app = notes_app(
                &format!(r#"{{ "type": "bytes", "merge": "{strategy}" }}"#),
                &format!(r#""columns": {{ "body": "{plain}", "title": "string" }}"#),
            );
            let loaded = load(app.as_bytes(), PERMISSIONS.as_bytes())
                .unwrap_or_else(|e| panic!("{strategy}: {e}"));
            assert!(has_merge_table(loaded.current_schema()), "{strategy}");
            let entries = loaded
                .encryption()
                .entries(&loaded.current_hash().to_string())
                .unwrap();
            assert_eq!(
                entries["notes"].columns["body"].merge,
                Some(TextMerge {
                    strategy: expected,
                    function: 1
                })
            );
            assert_eq!(entries["notes"].columns["title"].merge, None);
        }
        let pinned = notes_app(
            r#"{ "type": "bytes", "merge": "markdown", "mergeFn": 2 }"#,
            r#""columns": { "body": "string", "title": "string" }"#,
        );
        // Core merges with version 1 only until it merges each column with
        // its own version: a pin it would ignore is refused.
        let error = refusal(load(pinned.as_bytes(), PERMISSIONS.as_bytes()));
        assert!(
            error.contains("merge-function version 2 is not supported"),
            "{error}"
        );
    }

    /// An app without an encrypted text column gets no merge table, so its
    /// schema and hash stay what they were.
    #[test]
    fn an_app_without_an_encrypted_text_column_has_no_merge_table() {
        let app = notes_app(
            r#""bytes""#,
            r#""columns": { "body": "string", "title": "string" }"#,
        );
        let loaded = load(app.as_bytes(), PERMISSIONS.as_bytes()).unwrap();
        assert!(
            loaded
                .current_schema()
                .contains_key(&TableName::from(MEMBERS))
        );
        assert!(!has_merge_table(loaded.current_schema()));
    }

    /// What stays refused: `counter` and `g-set` (the server can't merge
    /// ciphertext), a text strategy on an encrypted column that is not a
    /// string, an equality index on an encrypted text column, a text
    /// strategy on a `bytes` column that is not encrypted, and a
    /// merge-function version without a text strategy or below 1.
    #[test]
    fn the_loaders_refuse_what_the_spec_rules_out() {
        for strategy in ["counter", "g-set"] {
            let error = refusal(load_app(text_app(strategy).as_bytes()));
            assert!(error.contains("merge strategy"), "{strategy}: {error}");
        }
        let not_a_string = notes_app(
            r#"{ "type": "bytes", "merge": "text" }"#,
            r#""columns": { "body": "int", "title": "string" }"#,
        );
        let error = refusal(load_app(not_a_string.as_bytes()));
        assert!(
            error.contains("needs an encrypted string column"),
            "{error}"
        );

        let indexed = format!(
            r#"{{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
            "tables": {{ "notes": {{
                "columns": {{ "body": {{ "type": "bytes", "merge": "text" }}, "__e2ee_eq_body": "bytes" }},
                "encryption": {{ "space": "id", "scope": "notes",
                    "columns": {{ "body": "string" }}, "equality": ["body"] }} }} }} }}"#
        );
        let error = refusal(load_app(indexed.as_bytes()));
        assert!(
            error.contains("an encrypted text column takes no equality index"),
            "{error}"
        );

        let plain_bytes = r#"{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
            "tables": { "notes": { "columns": { "body": { "type": "bytes", "merge": "text" } } } } }"#;
        let error = refusal(load_app(plain_bytes.as_bytes()));
        assert!(
            error.contains("only for an encrypted text column"),
            "{error}"
        );

        for (column, expected) in [
            (
                r#"{ "type": "string", "mergeFn": 1 }"#,
                "only for a column with a text merge strategy",
            ),
            (
                r#"{ "type": "string", "merge": "text", "mergeFn": 0 }"#,
                "an integer from 1",
            ),
            (
                r#"{ "type": "string", "merge": "text", "mergeFn": "1" }"#,
                "an integer from 1",
            ),
        ] {
            let app = format!(
                r#"{{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
                "tables": {{ "notes": {{ "columns": {{ "body": {column} }} }} }} }}"#
            );
            let error = refusal(load_app(app.as_bytes()));
            assert!(error.contains(expected), "{column}: {error}");
        }
    }

    /// The writer keeps the strategy and merge-function version on the
    /// stored column and leaves the merge table out, like the rest of the
    /// fragment: the loaders add it back, to the same schema and hash.
    #[test]
    fn the_files_rewrite_to_the_same_app() {
        let app = notes_app(
            r#"{ "type": "bytes", "merge": "html" }"#,
            r#""columns": { "body": "string", "title": "string" }"#,
        );
        let loaded = load(app.as_bytes(), PERMISSIONS.as_bytes()).unwrap();
        let written = rewrite(app.as_bytes(), PERMISSIONS.as_bytes(), None).unwrap();
        assert!(
            written.app.contains(r#""merge": "html""#),
            "{}",
            written.app
        );
        assert!(!written.app.contains(MERGE_RESOLUTIONS));
        let again = load(written.app.as_bytes(), written.permissions.as_bytes()).unwrap();
        assert_eq!(again.current_hash(), loaded.current_hash());
        assert_eq!(again.bundle(), loaded.bundle());
        assert_eq!(again.encryption(), loaded.encryption());
        let twice = rewrite(written.app.as_bytes(), written.permissions.as_bytes(), None).unwrap();
        assert_eq!(twice, written, "rewriting is idempotent");

        // Version 1 is the default: naming it is the same app, and the
        // writer leaves it out.
        let named = notes_app(
            r#"{ "type": "bytes", "merge": "text", "mergeFn": 1 }"#,
            r#""columns": { "body": "string", "title": "string" }"#,
        );
        let unnamed = notes_app(
            r#"{ "type": "bytes", "merge": "text" }"#,
            r#""columns": { "body": "string", "title": "string" }"#,
        );
        let named_loaded = load(named.as_bytes(), PERMISSIONS.as_bytes()).unwrap();
        assert_eq!(
            named_loaded.current_hash(),
            load(unnamed.as_bytes(), PERMISSIONS.as_bytes())
                .unwrap()
                .current_hash()
        );
        let written = rewrite(named.as_bytes(), PERMISSIONS.as_bytes(), None).unwrap();
        assert!(!written.app.contains("mergeFn"), "{}", written.app);
    }

    /// The table comes with the first version that declares an encrypted
    /// text column and stays in every version a migration leads to from
    /// it, even one that drops the column.
    ///
    /// ```text
    /// v1 (no text column) ──► v2 (body merges) ──► current (body dropped)
    ///      no table               table                 table, kept
    /// ```
    #[test]
    fn the_merge_table_is_appended_and_kept_across_versions() {
        let app = r#"{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
            "tables": { "notes": { "columns": { "title": "bytes" },
                "encryption": { "space": "id", "scope": "notes", "columns": { "title": "string" } } } },
            "history": {
                "v1": { "tables": { "notes": { "columns": { "title": "bytes" },
                    "encryption": { "space": "id", "scope": "notes", "columns": { "title": "string" } } } } },
                "v2": { "tables": { "notes": {
                    "columns": { "title": "bytes", "body": { "type": "bytes", "merge": "text" } },
                    "encryption": { "space": "id", "scope": "notes",
                        "columns": { "title": "string", "body": "string?" } } } } } },
            "migrations": [
                { "from": "v1", "to": "v2", "migrate": { "notes": {
                    "body": { "add": { "type": "bytes", "merge": "text" }, "default": "" } } } },
                { "from": "v2", "migrate": { "notes": {
                    "body": { "drop": { "type": "bytes", "merge": "text" }, "backwardsDefault": "" } } } }
            ] }"#;
        let loaded = load(app.as_bytes(), PERMISSIONS.as_bytes()).unwrap_or_else(|e| panic!("{e}"));
        let carries: Vec<bool> = loaded
            .schemas()
            .iter()
            .map(|(_, schema)| has_merge_table(schema))
            .collect();
        assert_eq!(carries, [false, true, true], "v1, v2, current");
        // The migration into v2 adds the table, as Jazz's own upgrade step;
        // the one out of it keeps it.
        let added: Vec<_> = loaded
            .migrations()
            .iter()
            .map(|migration| {
                migration
                    .forward
                    .iter()
                    .any(|lens| lens.table == MERGE_RESOLUTIONS && lens.added)
            })
            .collect();
        assert_eq!(added, [true, false]);

        // The backend loader computes the same, and refuses a version that
        // has the table with nothing that explains it.
        let body = loaded.deployment_body(false);
        let bound = |schemas: serde_json::Value, migrations: serde_json::Value| {
            serde_json::json!({
                "schema": {
                    "current": loaded.current_hash().to_string(),
                    "schemas": schemas,
                    "migrations": migrations,
                    "encryption": body["encryption"],
                },
                "relations": {},
            })
            .to_string()
        };
        let backend = load_backend(
            bound(body["schemas"].clone(), body["migrations"].clone()).as_bytes(),
            PERMISSIONS.as_bytes(),
        )
        .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(backend.bundle(), loaded.bundle());
        let error = refusal(load_backend(
            bound(body["schemas"].clone(), serde_json::json!([])).as_bytes(),
            PERMISSIONS.as_bytes(),
        ));
        assert!(error.contains(MERGE_RESOLUTIONS), "{error}");
    }

    /// A migration in the file may not lead from a version with the table
    /// to one without it: the loaders add it, so it can only be dropped by
    /// a deploy, which refuses (below).
    #[test]
    fn sibling_versions_without_a_migration_keep_what_they_declare() {
        // v1 declares a text column; the current version is not reached
        // from it, so it keeps what it declares: no merge table.
        let app = r#"{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
            "tables": { "notes": { "columns": { "title": "bytes" },
                "encryption": { "space": "id", "scope": "notes", "columns": { "title": "string" } } } },
            "history": {
                "v1": { "tables": { "notes": {
                    "columns": { "title": "bytes", "body": { "type": "bytes", "merge": "text" } },
                    "encryption": { "space": "id", "scope": "notes",
                        "columns": { "title": "string", "body": "string" } } } } } } }"#;
        let loaded = load(app.as_bytes(), PERMISSIONS.as_bytes()).unwrap_or_else(|e| panic!("{e}"));
        let carries: Vec<bool> = loaded
            .schemas()
            .iter()
            .map(|(_, schema)| has_merge_table(schema))
            .collect();
        assert_eq!(carries, [true, false]);
    }

    /// An encrypted text column's strategy and merge-function version are
    /// part of its sealed type, so a later version may change neither: it
    /// declares a new column instead (E2EE_SCHEMA_CHANGES.md §3.2).
    #[test]
    fn a_later_version_may_not_change_the_strategy_or_merge_function() {
        for current in [r#"{ "type": "bytes", "merge": "markdown" }"#, r#""bytes""#] {
            let app = format!(
                r#"{{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
                "tables": {{ "notes": {{ "columns": {{ "body": {current} }},
                    "encryption": {{ "space": "id", "scope": "notes", "columns": {{ "body": "string" }} }} }} }},
                "history": {{ "v1": {{ "tables": {{ "notes": {{
                    "columns": {{ "body": {{ "type": "bytes", "merge": "text" }} }},
                    "encryption": {{ "space": "id", "scope": "notes", "columns": {{ "body": "string" }} }} }} }} }} }},
                "migrations": [{{ "from": "v1" }}] }}"#
            );
            let error = refusal(load(app.as_bytes(), PERMISSIONS.as_bytes()));
            assert!(
                error.contains("merge strategy or merge-function version changes"),
                "{current}: {error}"
            );
        }
    }

    /// Jazz derives the table's policies: a session reads a row iff it may
    /// read the target row on the row's branch (R19), through every
    /// encrypted table, and inserts, updates or deletes none through a
    /// policy (marks are Core's, resolutions R20's).
    #[test]
    fn the_merge_table_reads_as_its_target_row_and_is_closed_to_writes() {
        let app = text_app("text");
        let loaded = load(app.as_bytes(), PERMISSIONS.as_bytes()).unwrap();
        let entries = loaded
            .encryption()
            .entries(&loaded.current_hash().to_string())
            .unwrap();
        let policies = derive_e2ee_policies(
            loaded.current_schema(),
            entries,
            &loaded.encryption().settings,
        )
        .unwrap();
        let derived = &policies[&TableName::from(MERGE_RESOLUTIONS)];
        assert_eq!(
            *derived,
            TablePolicies {
                select: OperationPolicy::using(PolicyExpr::InheritsFrom {
                    operation: jazz::tools::Operation::Select,
                    table_column: "tableId".to_owned(),
                    id_column: "rowId".to_owned(),
                    tables: entries.keys().cloned().collect(),
                    branch_column: Some("branch".to_owned()),
                }),
                insert: OperationPolicy::with_check(PolicyExpr::False),
                update: OperationPolicy::using_and_check(PolicyExpr::False, PolicyExpr::False),
                delete: OperationPolicy::using(PolicyExpr::False),
            }
        );
    }

    /// The deployed versions of `app`: structural schemas by hash, in file
    /// order, with the declarations.
    fn versions(
        app: &str,
    ) -> (
        Vec<(SchemaHash, Schema)>,
        jazz::tools::deployment::artifact::DeclaredEncryption,
    ) {
        let loaded = load(app.as_bytes(), PERMISSIONS.as_bytes()).unwrap_or_else(|e| panic!("{e}"));
        let schemas = loaded
            .schemas()
            .iter()
            .map(|(hash, schema)| {
                let mut schema = schema.clone();
                for table in schema.values_mut() {
                    table.policies = TablePolicies::default();
                }
                (*hash, schema)
            })
            .collect();
        (schemas, loaded.encryption().clone())
    }

    fn request(
        target: SchemaHash,
        schemas: Vec<(SchemaHash, Schema)>,
        migrations: Vec<Lens>,
    ) -> DeploymentRequest {
        DeploymentRequest {
            target_schema_hash: target,
            schemas,
            migrations,
            // The app's own permissions: Jazz derives its tables'.
            permissions: load(text_app("text").as_bytes(), PERMISSIONS.as_bytes())
                .unwrap()
                .permissions()
                .iter()
                .map(|(table, policies)| (*table, policies.clone()))
                .collect(),
            allow_dropping_history: false,
        }
    }

    /// The deploy keeps the table once a stored version has it: a new
    /// version without it is refused whether or not a lens drops it, and
    /// so is a rollback to a stored version without it.
    #[test]
    fn the_deploy_refuses_to_drop_the_merge_table() {
        let (with, declared) = versions(&text_app("text"));
        let (with_hash, with_schema) = with[0].clone();
        let (without, declared_without) = versions(&notes_app(
            r#""bytes""#,
            r#""columns": { "body": "string", "title": "string" }"#,
        ));
        let (without_hash, without_schema) = without[0].clone();
        let mut both = declared.clone();
        both.versions.extend(declared_without.versions.clone());

        // First deploy: the version with the table, alone.
        prepare_encrypted_deployment(
            &DeploymentCatalogue::default(),
            request(
                with_hash,
                vec![(with_hash, with_schema.clone())],
                Vec::new(),
            ),
            &declared,
        )
        .unwrap_or_else(|e| panic!("{e:?}"));

        let stored = DeploymentCatalogue {
            schemas: vec![with_schema.clone()],
            ..Default::default()
        };
        // A new version without it, on no lens.
        let error = prepare_encrypted_deployment(
            &stored,
            request(
                without_hash,
                vec![(without_hash, without_schema.clone())],
                Vec::new(),
            ),
            &both,
        )
        .expect_err("a new version must keep the table");
        assert!(
            format!("{error:?}").contains(MERGE_RESOLUTIONS),
            "{error:?}"
        );

        // A lens that drops it is a downgrade of the system tables.
        let drop = Lens::new(
            with_hash,
            without_hash,
            LensTransform {
                ops: vec![LensOp::RemoveTable {
                    table: MERGE_RESOLUTIONS.to_owned(),
                    schema: merge_resolutions_table(),
                }],
                draft_ops: Vec::new(),
            },
        );
        let error = prepare_encrypted_deployment(
            &stored,
            request(
                without_hash,
                vec![(without_hash, without_schema.clone())],
                vec![drop],
            ),
            &both,
        )
        .expect_err("no lens drops it");
        assert!(
            matches!(&error, DeploymentError::InvalidMigration { reason, .. } if reason.contains("downgrade")),
            "{error:?}"
        );

        // Nor does a deploy roll back to a stored version without it.
        let stored_both = DeploymentCatalogue {
            schemas: vec![without_schema.clone(), with_schema.clone()],
            ..Default::default()
        };
        let error = prepare_encrypted_deployment(
            &stored_both,
            request(without_hash, Vec::new(), Vec::new()),
            &both,
        )
        .expect_err("no rollback past the table");
        assert!(format!("{error:?}").contains("roll back"), "{error:?}");
    }

    /// Versions of the system tables are ordered as a product: a step to a
    /// newer fragment that drops the merge table reaches neither further
    /// nor back, and is refused as a downgrade all the same, before its
    /// lens is even compared with Jazz's upgrade steps.
    ///
    /// ```text
    /// (fragment 1, merge table) ──lens──► (fragment 2, no merge table)   ✗ downgrade
    /// ```
    #[test]
    fn a_newer_fragment_without_the_merge_table_is_a_downgrade() {
        let (with, declared) = versions(&text_app("text"));
        let (with_hash, with_schema) = with[0].clone();
        let newer: serde_json::Value = {
            let mut app: serde_json::Value = serde_json::from_str(&notes_app(
                r#""bytes""#,
                r#""columns": { "body": "string", "title": "string" }"#,
            ))
            .unwrap();
            app["systemTablesVersion"] = serde_json::json!(2);
            app
        };
        let (without, declared_without) = versions(&newer.to_string());
        let (without_hash, without_schema) = without[0].clone();
        let mut both = declared.clone();
        both.versions.extend(declared_without.versions);
        let lens = Lens::new(
            with_hash,
            without_hash,
            LensTransform {
                ops: Vec::new(),
                draft_ops: Vec::new(),
            },
        );
        let error = prepare_encrypted_deployment(
            &DeploymentCatalogue::default(),
            request(
                without_hash,
                vec![(with_hash, with_schema), (without_hash, without_schema)],
                vec![lens],
            ),
            &both,
        )
        .expect_err("dropping the merge table is a downgrade");
        assert!(
            matches!(&error, DeploymentError::InvalidMigration { reason, .. } if reason.contains("downgrade")),
            "{error:?}"
        );
    }

    /// The deploy refuses a merge table nothing explains, and one that is
    /// not Jazz's definition.
    #[test]
    fn the_deploy_accepts_only_jazzs_merge_table_where_it_belongs() {
        let (without, declared) = versions(&notes_app(
            r#""bytes""#,
            r#""columns": { "body": "string", "title": "string" }"#,
        ));
        let (_, schema) = without[0].clone();
        let mut extra = schema.clone();
        extra.insert(
            TableName::from(MERGE_RESOLUTIONS),
            merge_resolutions_table(),
        );
        let hash = SchemaHash::compute(&extra);
        let mut declared_extra = declared.clone();
        let entries = declared_extra.versions.values().next().unwrap().clone();
        declared_extra.versions = BTreeMap::from([(hash.to_string(), entries)]);
        let error = prepare_encrypted_deployment(
            &DeploymentCatalogue::default(),
            request(hash, vec![(hash, extra.clone())], Vec::new()),
            &declared_extra,
        )
        .expect_err("no encrypted text column explains the table");
        assert!(
            format!("{error:?}").contains(MERGE_RESOLUTIONS),
            "{error:?}"
        );

        let mut altered = extra.clone();
        altered
            .get_mut(&TableName::from(MERGE_RESOLUTIONS))
            .unwrap()
            .columns
            .columns
            .pop();
        let hash = SchemaHash::compute(&altered);
        let error = prepare_encrypted_deployment(
            &DeploymentCatalogue::default(),
            request(hash, vec![(hash, altered)], Vec::new()),
            &declared_extra,
        )
        .expect_err("not Jazz's definition");
        assert!(
            format!("{error:?}").contains("not a definition"),
            "{error:?}"
        );
    }

    /// The write guard (H7) covers the merge table: no writer updates or
    /// deletes a row, not even the system, which policies don't bind; and
    /// no session inserts or reads one under the closed policies.
    #[test]
    fn merge_rows_are_insert_only_for_every_writer() {
        let (with, declared) = versions(&text_app("text"));
        let (hash, structural) = with[0].clone();
        let entries = declared.entries(&hash.to_string()).unwrap();
        let mut schema = structural.clone();
        for (table, policies) in derive_e2ee_policies(&schema, entries, &declared.settings).unwrap()
        {
            schema.get_mut(&table).unwrap().policies = policies;
        }
        let compiled = jazz::schema::JazzSchema::new(&schema).expect("the schema compiles");
        let server = block_on(Db::open_history_complete(DbConfig::new(
            compiled,
            DbIdentity {
                node: NodeUuid::from_bytes([0xee; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        let uuid = |byte: u8| Value::Uuid(uuid::Uuid::from_bytes([byte; 16]));
        let mark = BTreeMap::from([
            ("tableId".to_owned(), uuid(1)),
            ("branch".to_owned(), Value::Bytes(b"main".to_vec())),
            ("rowId".to_owned(), uuid(2)),
            ("columnId".to_owned(), uuid(3)),
            ("at".to_owned(), Value::I64(7)),
            ("role".to_owned(), Value::String("mark".to_owned())),
            (
                "base".to_owned(),
                Value::Nullable(Some(Box::new(Value::Bytes(vec![1])))),
            ),
            (
                "held".to_owned(),
                Value::Nullable(Some(Box::new(Value::Bytes(vec![2])))),
            ),
            (
                "sent".to_owned(),
                Value::Nullable(Some(Box::new(Value::Bytes(vec![3])))),
            ),
            ("inputs".to_owned(), Value::Bytes(vec![0; 16])),
            ("kind".to_owned(), Value::Nullable(None)),
            ("value".to_owned(), Value::Nullable(None)),
        ]);
        let row = RowUuid(uuid::Uuid::from_bytes([9; 16]));
        // Core's own (system) insert stands: marks are system writes.
        block_on(server.insert(
            MERGE_RESOLUTIONS,
            mark.clone(),
            InsertOptions {
                row_id: Some(row),
                ..Default::default()
            },
        ))
        .unwrap_or_else(|e| panic!("{e:?}"));

        let session = || WriteIdentity::Session(AuthorSubject::for_test_bytes([0xa1; 16]));
        let changed = BTreeMap::from([("at".to_owned(), Value::I64(8))]);
        for identity in [WriteIdentity::default(), session()] {
            let update = block_on(server.update(
                MERGE_RESOLUTIONS,
                row,
                changed.clone(),
                UpdateOptions {
                    identity: identity.clone(),
                    ..Default::default()
                },
            ))
            .expect_err("no writer updates a merge row");
            assert!(update.message.contains("never updated"), "{update:?}");
            let delete = block_on(server.delete(
                MERGE_RESOLUTIONS,
                row,
                DeleteOptions {
                    identity,
                    ..Default::default()
                },
            ))
            .expect_err("no writer deletes a merge row");
            assert!(delete.message.contains("never deleted"), "{delete:?}");
        }
        block_on(server.insert(
            MERGE_RESOLUTIONS,
            mark,
            InsertOptions {
                identity: session(),
                ..Default::default()
            },
        ))
        .expect_err("no session inserts a merge row while the table is closed");

        // The system reads its row; the closed read policy leaves sessions none.
        let prepared = server
            .prepare_query(&Query::from(MERGE_RESOLUTIONS))
            .unwrap();
        let rows = block_on(server.all(&prepared, ReadOpts::default())).unwrap();
        assert_eq!(rows.len(), 1);
        let rows = block_on(server.all_for_identity(
            &prepared,
            ReadOpts::default(),
            AuthorSubject::for_test_bytes([0xa1; 16]),
        ))
        .unwrap();
        assert!(rows.is_empty(), "no session reads a merge row yet");
    }
}
