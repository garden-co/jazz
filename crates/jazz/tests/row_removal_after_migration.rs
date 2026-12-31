//! Truncating and erasing rows of tables a migration created or renamed
//! (SPEC 4 §4.10, §4.11). A server keeps its store open under the schema it
//! first opened with and admits each later version beside it, so it runs
//! both operations through `Db::handle_naming`: the names of the version
//! the app's backend is at. What a table refuses is decided over every
//! admitted version that shares its stored rows.
//!
//! These use `Db` rather than a server because a server never exposes a
//! store that has not admitted a version, nor picks the version for a call.

use std::collections::BTreeMap;
use std::path::Path;

use jazz::db::{
    Db, DbConfig, DbIdentity, Error, ErrorCode, FileOptions, InsertOptions, ReadOpts, ReadTier,
    UpdateOptions, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{LensOp, MigrationLens, TableLens};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::public_schema::SchemaHash;
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, RowDescriptor, Schema, SchemaBuilder,
    TableName, TableSchema, TableSchemaBuilder,
};

use crate::common::{allow_all_policies, compile_schema};

fn labelled(tables: &[&str]) -> JazzSchema {
    let mut builder = SchemaBuilder::new();
    for table in tables {
        builder = builder.table(
            TableSchemaBuilder::new(table)
                .column("label", ColumnType::Text)
                .policies(allow_all_policies()),
        );
    }
    compile_schema(&builder.build())
}

/// The version the store opens with: `plants(label)`.
fn opened() -> JazzSchema {
    labelled(&["plants"])
}

/// `plants` renamed to `flowers`, and `pots(label)` created.
fn migrated() -> JazzSchema {
    labelled(&["flowers", "pots"])
}

fn lens(source: &JazzSchema, target: &JazzSchema, tables: Vec<TableLens>) -> MigrationLens {
    MigrationLens::new(source.version_id(), target.version_id(), tables).unwrap()
}

fn table_lens(from: &str, to: &str, ops: Vec<LensOp>) -> TableLens {
    TableLens {
        source_table: from.into(),
        target_table: to.into(),
        ops,
    }
}

/// The hash an app's backend at `schema` sends.
fn hash(schema: &JazzSchema) -> SchemaHash {
    SchemaHash::compute(schema.without_permissions().public_schema())
}

fn authority_at(schema: JazzSchema, path: &Path) -> Db {
    let config = DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([1; 16]),
            author: AuthorSubject::SYSTEM,
        },
    );
    let db = block_on(Db::open_at(config, path, FileOptions::default())).unwrap();
    block_on(db.set_authority()).unwrap();
    db
}

fn admit(db: &Db, schema: &JazzSchema, lens: MigrationLens) {
    block_on(db.admit_schema_with_lenses(schema.without_permissions(), &[lens])).unwrap();
}

/// A store opened at [`opened`] that then admitted [`migrated`].
fn migrated_store(path: &Path) -> Db {
    let db = authority_at(opened(), path);
    let rename = lens(
        &opened(),
        &migrated(),
        vec![table_lens("plants", "flowers", vec![])],
    );
    admit(&db, &migrated(), rename);
    db
}

fn naming(db: &Db, schema: &JazzSchema, table: &str) -> Db {
    block_on(db.handle_naming(&hash(schema), table)).unwrap()
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn cells(values: &[(&str, Value)]) -> BTreeMap<String, Value> {
    values
        .iter()
        .map(|(name, value)| ((*name).to_owned(), value.clone()))
        .collect()
}

fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn insert(db: &Db, table: &str, id: RowUuid, values: &[(&str, Value)]) {
    let options = InsertOptions {
        row_id: Some(id),
        ..Default::default()
    };
    block_on(db.insert(table, cells(values), options)).unwrap();
}

/// Insert row `id` and update it, so its history holds one older version,
/// and tick, so no session still waits for the change.
fn write_twice(db: &Db, table: &str, id: RowUuid) {
    insert(db, table, id, &[("label", text("first"))]);
    block_on(db.update(
        table,
        id,
        cells(&[("label", text("second"))]),
        UpdateOptions::default(),
    ))
    .unwrap();
    block_on(db.tick()).unwrap();
}

fn count(db: &Db, table: &str) -> usize {
    let query = db.prepare_query(&Query::from(table)).unwrap();
    block_on(db.all(&query, ReadOpts::for_read_tier(ReadTier::LocalOnly)))
        .unwrap()
        .len()
}

/// The message of a refusal the server answers 400: a schema error, or a
/// table the operation does not support.
fn refusal<T: std::fmt::Debug>(result: Result<T, Error>) -> String {
    let error = result.unwrap_err();
    assert!(
        matches!(error.code, ErrorCode::Schema | ErrorCode::Query),
        "{error:?}"
    );
    error.message
}

/// Alice's backend truncates and erases rows of a table her migration
/// created and of one it renamed, by the names her version gives them,
/// before and after the store reopens.
#[test]
fn a_versions_handle_removes_rows_of_created_and_renamed_tables() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    let mut db = migrated_store(&path);
    for reopened in [false, true] {
        if reopened {
            drop(db);
            db = authority_at(opened(), &path);
        }
        for table in ["pots", "flowers"] {
            let alice = naming(&db, &migrated(), table);
            let id = row(if reopened { 2 } else { 1 });
            write_twice(&alice, table, id);

            let truncated = block_on(alice.truncate_history(table, &[id])).unwrap();
            assert_eq!(truncated.rows, [id], "{table}, reopened: {reopened}");
            assert_eq!(truncated.versions_deleted, 1);
            assert_eq!(count(&alice, table), 1);
            block_on(alice.tick()).unwrap();

            let erased = block_on(alice.erase_rows(table, &[id])).unwrap();
            assert_eq!(erased.rows, [id], "{table}, reopened: {reopened}");
            assert_eq!(count(&alice, table), 0);
        }
    }
}

/// Bob's backend still runs the version from before the rename: his old
/// name keeps reaching the same rows. So does Alice's, at the new version,
/// when she names a table her version no longer has.
#[test]
fn a_renamed_tables_old_name_still_reaches_its_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = migrated_store(&dir.path().join("store.sqlite"));
    let flowers = naming(&db, &migrated(), "flowers");
    for (n, version) in [(1, opened()), (2, migrated())] {
        write_twice(&flowers, "flowers", row(n));
        let old_name = naming(&db, &version, "plants");
        let erased = block_on(old_name.erase_rows("plants", &[row(n)])).unwrap();
        assert_eq!(erased.rows, [row(n)]);
    }
    assert_eq!(count(&flowers, "flowers"), 0);
}

/// After the rename, a later version creates a new `plants`. At that
/// version the name means the new table, never the renamed one the store
/// first knew by it: with the same id in both, only the new row goes.
///
/// ```text
/// plants ──rename──► flowers ────────────────► flowers
///                              create plants ► plants
/// ```
#[test]
fn a_name_the_version_has_wins_over_the_name_the_store_opened_with() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    let db = migrated_store(&path);
    let reused = labelled(&["flowers", "pots", "plants"]);
    admit(&db, &reused, lens(&migrated(), &reused, vec![]));
    let alice = naming(&db, &reused, "plants");
    let id = row(1);
    write_twice(&alice, "flowers", id);
    write_twice(&alice, "plants", id);

    let truncated = block_on(alice.truncate_history("plants", &[id])).unwrap();
    assert_eq!(truncated.versions_deleted, 1);
    block_on(alice.tick()).unwrap();
    let erased = block_on(alice.erase_rows("plants", &[id])).unwrap();
    assert_eq!(erased.rows, [id]);

    assert_eq!(count(&alice, "plants"), 0);
    assert_eq!(count(&alice, "flowers"), 1);
    // Nor was the other table's history truncated.
    let flowers = block_on(alice.truncate_history("flowers", &[id])).unwrap();
    assert_eq!(flowers.versions_deleted, 1);
}

/// A version the store never admitted is refused rather than guessed at,
/// and a name no schema has stays an unknown table.
#[test]
fn unknown_versions_and_tables_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = migrated_store(&dir.path().join("store.sqlite"));

    let unknown = labelled(&["vases"]);
    let message = refusal(block_on(db.handle_naming(&hash(&unknown), "vases")).map(|_| ()));
    assert!(
        message.contains("has not admitted schema version"),
        "{message}"
    );

    let handle = naming(&db, &migrated(), "vases");
    let message = refusal(block_on(handle.erase_rows("vases", &[row(1)])));
    assert_eq!(message, "unknown table `vases`");
}

/// `docs(title)`, with an encrypted text column `body` if `sealed`.
fn docs(sealed: bool) -> JazzSchema {
    let mut columns = vec![ColumnDescriptor::new("title", ColumnType::Text)];
    if sealed {
        columns.push(
            ColumnDescriptor::new("body", ColumnType::Bytea)
                .merge_strategy(ColumnMergeStrategy::Text),
        );
    }
    compile_schema(&Schema::from([(
        TableName::new("docs"),
        TableSchema {
            columns: RowDescriptor::new(columns),
            indexed_columns: None,
            composite_indexes: Vec::new(),
            policies: allow_all_policies(),
            sharding: None,
            branch_by: Vec::new(),
            history: Default::default(),
        },
    )]))
}

/// Alice's version adds an encrypted text column to `docs`. Its merges read
/// history, so truncating `docs` is refused through every version, also
/// Bob's, which has no such column, and still after the store reopens.
/// Erasing takes the merge records along and stays allowed.
#[test]
fn an_encrypted_text_column_of_any_version_refuses_truncation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    let (before, after) = (docs(false), docs(true));
    let add = LensOp::AddColumn {
        column: "body".into(),
        default: Value::Bytes(Vec::new()),
    };
    let db = authority_at(before.clone(), &path);
    insert(&db, "docs", row(1), &[("title", text("a"))]);
    block_on(db.tick()).unwrap();
    block_on(db.truncate_history("docs", &[row(1)])).unwrap();
    admit(
        &db,
        &after,
        lens(&before, &after, vec![table_lens("docs", "docs", vec![add])]),
    );
    block_on(db.tick()).unwrap();
    drop(db);

    let db = authority_at(before.clone(), &path);
    for handle in [
        naming(&db, &before, "docs"),
        naming(&db, &after, "docs"),
        // A request that states no version.
        db,
    ] {
        let message = refusal(block_on(handle.truncate_history("docs", &[row(1)])));
        assert!(
            message.contains("encrypted text column `body`"),
            "{message}"
        );
        block_on(handle.erase_rows("docs", &[row(1)])).unwrap();
    }
}

/// Alice's version branches `docs` by a column it adds. Branch views read
/// frozen bases from history, so truncating and erasing are refused
/// through every version, also Bob's, which has no `branchBy`.
#[test]
fn branch_by_of_any_version_refuses_both_operations() {
    let dir = tempfile::tempdir().unwrap();
    let docs = |branched: bool| {
        let mut table = TableSchemaBuilder::new("docs")
            .column("title", ColumnType::Text)
            .policies(allow_all_policies());
        if branched {
            table = table
                .column_with_default(
                    "region",
                    ColumnType::Text,
                    jazz::tools::Value::Text("eu".to_owned()),
                )
                .branch_by("region");
        }
        compile_schema(&SchemaBuilder::new().table(table).build())
    };
    let (before, after) = (docs(false), docs(true));
    let add = LensOp::AddColumn {
        column: "region".into(),
        default: text("eu"),
    };
    let db = authority_at(before.clone(), &dir.path().join("store.sqlite"));
    insert(&db, "docs", row(1), &[("title", text("a"))]);
    admit(
        &db,
        &after,
        lens(&before, &after, vec![table_lens("docs", "docs", vec![add])]),
    );
    block_on(db.tick()).unwrap();

    for handle in [
        naming(&db, &before, "docs"),
        naming(&db, &after, "docs"),
        db,
    ] {
        for message in [
            refusal(block_on(handle.truncate_history("docs", &[row(1)]))),
            refusal(block_on(handle.erase_rows("docs", &[row(1)]))),
        ] {
            assert!(
                message.contains("`branchBy` views read frozen bases"),
                "{message}"
            );
        }
    }
}

/// Alice's version renames `docs` to `papers` and branches it. The old name
/// still finds the table, and is refused as the new one is.
#[test]
fn a_renamed_tables_old_name_is_refused_as_its_new_one() {
    let dir = tempfile::tempdir().unwrap();
    let before = docs(false);
    let after = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("papers")
                    .column("title", ColumnType::Text)
                    .column_with_default(
                        "region",
                        ColumnType::Text,
                        jazz::tools::Value::Text("eu".to_owned()),
                    )
                    .branch_by("region")
                    .policies(allow_all_policies()),
            )
            .build(),
    );
    let add = LensOp::AddColumn {
        column: "region".into(),
        default: text("eu"),
    };
    let db = authority_at(before.clone(), &dir.path().join("store.sqlite"));
    admit(
        &db,
        &after,
        lens(
            &before,
            &after,
            vec![table_lens("docs", "papers", vec![add])],
        ),
    );

    for table in ["docs", "papers"] {
        let handle = naming(&db, &after, table);
        for message in [
            refusal(block_on(handle.truncate_history(table, &[row(1)]))),
            refusal(block_on(handle.erase_rows(table, &[row(1)]))),
        ] {
            assert!(message.contains(&format!("table `{table}`")), "{message}");
            assert!(
                message.contains("`branchBy` views read frozen bases"),
                "{message}"
            );
        }
    }
}

/// The versions of an app whose name `plants` meant two tables, then none:
///
/// ```text
/// v1 plants ──► v2 flowers ──► v3 flowers, plants (new) ──► v4 flowers, pots
/// ```
fn reused_name() -> [JazzSchema; 4] {
    [
        labelled(&["plants"]),
        labelled(&["flowers"]),
        labelled(&["flowers", "plants"]),
        labelled(&["flowers", "pots"]),
    ]
}

/// A store at `path` with every version of [`reused_name`] admitted.
fn reused_name_store(path: &Path) -> Db {
    let [v1, v2, v3, v4] = reused_name();
    let db = authority_at(v1.clone(), path);
    let rename = |from: &str, to: &str| vec![table_lens(from, to, vec![])];
    admit(&db, &v2, lens(&v1, &v2, rename("plants", "flowers")));
    admit(&db, &v3, lens(&v2, &v3, vec![]));
    admit(&db, &v4, lens(&v3, &v4, rename("plants", "pots")));
    db
}

/// Every table a reused name has meant can be erased from by its name in a
/// version that has it: the current names, or `plants` through the backend
/// of a version where it means that table, whichever version the store was
/// opened under.
#[test]
fn a_version_that_has_the_name_reaches_each_table_a_reused_name_meant() {
    let dir = tempfile::tempdir().unwrap();
    let [v1, _, v3, v4] = reused_name();
    for (n, opened) in [&v1, &v3, &v4].into_iter().enumerate() {
        let path = dir.path().join(format!("{n}.sqlite"));
        drop(reused_name_store(&path));
        let db = authority_at(opened.clone(), &path);
        let current = naming(&db, &v4, "flowers");
        for (version, name, reached, other) in [
            (&v1, "plants", "flowers", "pots"),
            (&v3, "plants", "pots", "flowers"),
            (&v4, "flowers", "flowers", "pots"),
            (&v4, "pots", "pots", "flowers"),
        ] {
            let id = RowUuid::from_bytes(*uuid::Uuid::new_v4().as_bytes());
            write_twice(&current, reached, id);
            write_twice(&current, other, id);
            let (before, untouched) = (count(&current, reached), count(&current, other));
            let handle = naming(&db, version, name);
            assert_eq!(block_on(handle.erase_rows(name, &[id])).unwrap().rows, [id]);
            assert_eq!(count(&current, reached), before - 1, "{name}, opened {n}");
            assert_eq!(count(&current, other), untouched, "{name}, opened {n}");
            block_on(db.tick()).unwrap();
        }
    }
}

/// At v4 of [`reused_name`], `plants` could mean `flowers` or `pots`:
/// refused, naming both, whichever version the store was opened under. A
/// version without one of the tables says which version has it.
#[test]
fn an_old_name_that_meant_two_tables_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let [v1, v2, v3, v4] = reused_name();
    for (n, opened) in [&v1, &v2, &v3, &v4].into_iter().enumerate() {
        let path = dir.path().join(format!("{n}.sqlite"));
        drop(reused_name_store(&path));
        let db = authority_at(opened.clone(), &path);

        let at = |schema| refusal(block_on(db.handle_naming(&hash(schema), "plants")).map(|_| ()));
        assert_eq!(
            at(&v4),
            "`plants` is not a table of this app's schema version, and other versions gave the \
             name to 2 different tables: `flowers`; `pots`. Pass the table's current name",
            "opened {n}"
        );
        let v3_hash = hash(&v3).to_string();
        assert_eq!(
            at(&v2),
            format!(
                "`plants` is not a table of this app's schema version, and other versions gave \
                 the name to 2 different tables: `flowers`; the `plants` of schema version {}, \
                 which this version doesn't have. Pass a table's current name, or make the call \
                 from a backend on a schema version that has the table",
                &v3_hash[..12]
            ),
            "opened {n}"
        );
    }
}

/// An old name that only ever meant one table reaches it, whichever version
/// the store was opened under, also one that never had the name.
#[test]
fn an_old_name_that_meant_one_table_does_not_depend_on_the_opened_version() {
    let dir = tempfile::tempdir().unwrap();
    for (n, opened) in [opened(), migrated()].into_iter().enumerate() {
        let path = dir.path().join(format!("{n}.sqlite"));
        drop(migrated_store(&path));
        let db = authority_at(opened, &path);
        let flowers = naming(&db, &migrated(), "flowers");
        write_twice(&flowers, "flowers", row(1));
        let old_name = naming(&db, &migrated(), "plants");
        let truncated = block_on(old_name.truncate_history("plants", &[row(1)])).unwrap();
        assert_eq!(truncated.versions_deleted, 1, "opened {n}");
        block_on(db.tick()).unwrap();
        let erased = block_on(old_name.erase_rows("plants", &[row(1)])).unwrap();
        assert_eq!(erased.rows, [row(1)], "opened {n}");
    }
}
