//! A text-merging column's merge-function version (`MERGE_FN`, SPEC 4
//! `INV-HIST-24`, §4.3): version 1 is the default and never written, so a
//! column introduced under the default hashes exactly as the same column
//! declared before versions existed; an app's `defaultMergeFn` must be a
//! version this build implements; and a deploy may not pin a column to a
//! version its Core cannot run. (Core merging by the pinned version is in
//! `text_merge.rs`; introducing columns under another default, which no
//! build implements yet, is unit-tested beside the app-file reader.)

use std::collections::HashMap;

use jazz::tools::deployment::artifact::{ArtifactError, load_app, rewrite};
use jazz::tools::deployment::{
    DeploymentCatalogue, DeploymentError, DeploymentRequest, prepare_deployment,
};
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, RowDescriptor, Schema, SchemaHash,
    TableName, TableSchema,
};

const PERMISSIONS: &str = r#"{ "$schema": "https://jazz.tools/schemas/jazz.permissions.v1.json",
    "tables": {} }"#;

/// `notes` with a `title` and a text-merging `body` column `body` (JSON),
/// and the given extra top-level fields.
fn app(body: &str, top: &str) -> String {
    format!(
        r#"{{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",{top}
        "tables": {{ "notes": {{ "columns": {{ "title": "string", "body": {body} }} }} }} }}"#
    )
}

fn refusal(result: Result<impl std::fmt::Debug, ArtifactError>) -> String {
    result.expect_err("refused").to_string()
}

/// A text column introduced under `defaultMergeFn: 1`, or pinned to
/// `mergeFn: 1`, is the same schema with the same hash as the column
/// declared before merge-function versions existed, and the writer drops
/// both keys: only a version other than 1 ever appears.
#[test]
fn version_1_by_default_or_by_pin_hashes_as_before() {
    let before =
        load_app(app(r#"{ "type": "string", "merge": "text" }"#, "").as_bytes()).expect("loads");
    for (body, top) in [
        (
            r#"{ "type": "string", "merge": "text" }"#,
            r#" "defaultMergeFn": 1,"#,
        ),
        (r#"{ "type": "string", "merge": "text", "mergeFn": 1 }"#, ""),
        (
            r#"{ "type": "string", "merge": "text", "mergeFn": 1 }"#,
            r#" "defaultMergeFn": 1,"#,
        ),
    ] {
        let text = app(body, top);
        let loaded = load_app(text.as_bytes()).expect("loads");
        assert_eq!(loaded.current_hash(), before.current_hash(), "{body} {top}");
        assert_eq!(
            loaded.current_schema(),
            before.current_schema(),
            "{body} {top}"
        );
        let written = rewrite(text.as_bytes(), PERMISSIONS.as_bytes(), None).expect("rewrites");
        assert!(
            !written.app.contains("mergeFn") && !written.app.contains("defaultMergeFn"),
            "{}",
            written.app
        );
    }
}

/// An app's default must be a merge-function version this build
/// implements: an unknown one is refused when the file is read, before
/// any column could take it.
#[test]
fn an_unimplemented_or_malformed_default_is_refused() {
    for (top, expected) in [
        (
            r#" "defaultMergeFn": 2,"#,
            "is not implemented by this build",
        ),
        (r#" "defaultMergeFn": 0,"#, "an integer from 1"),
        (r#" "defaultMergeFn": "1","#, "an integer from 1"),
    ] {
        let text = app(r#"{ "type": "string", "merge": "text" }"#, top);
        let error = refusal(load_app(text.as_bytes()));
        assert!(error.contains(expected), "{top}: {error}");
    }
}

/// A deploy refuses a schema that pins a text column to a merge-function
/// version this server doesn't implement, naming the column; the same
/// schema unpinned (version 1) deploys.
#[test]
fn a_deploy_refuses_a_column_pinned_to_an_unimplemented_version() {
    let schema = |pin: Option<u32>| {
        let body = ColumnDescriptor::new("body", ColumnType::Text)
            .merge_strategy(ColumnMergeStrategy::Markdown);
        let body = match pin {
            Some(version) => body.merge_fn(version),
            None => body,
        };
        Schema::from([(
            TableName::new("notes"),
            TableSchema {
                columns: RowDescriptor::new(vec![body]),
                indexed_columns: None,
                composite_indexes: Vec::new(),
                policies: Default::default(),
                specialised_indexes: Vec::new(),
                sharding: None,
                branch_by: Vec::new(),
                history: Default::default(),
            },
        )])
    };
    let request = |schema: &Schema| DeploymentRequest {
        target_schema_hash: SchemaHash::compute(schema),
        schemas: vec![(SchemaHash::compute(schema), schema.clone())],
        migrations: Vec::new(),
        permissions: HashMap::new(),
        allow_dropping_history: false,
    };
    let catalogue = DeploymentCatalogue::default();
    for pin in [None, Some(1)] {
        prepare_deployment(&catalogue, request(&schema(pin))).expect("version 1 deploys");
    }
    let pinned = schema(Some(2));
    match prepare_deployment(&catalogue, request(&pinned)) {
        Err(DeploymentError::InvalidSchema { reason, .. }) => assert!(
            reason.contains("notes.body:") && reason.contains("version 2 is not supported"),
            "{reason}"
        ),
        other => panic!("expected the pin refused, got {other:?}"),
    }
}
