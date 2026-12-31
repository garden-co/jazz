//! A table's sharding rule is not part of the schema version id (SPEC 2
//! §2.4), so a release that ignores rules computes the same id, reads the
//! version, and keeps the columns it adds.

use std::collections::BTreeSet;

use jazz::db::{Db, DbConfig, DbIdentity, FileOptions, block_on};
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, Schema, SchemaBuilder, SchemaHash, TableSchemaBuilder, Value};

fn projects() -> TableSchemaBuilder {
    TableSchemaBuilder::new("projects").column("name", ColumnType::Text)
}

fn notes() -> TableSchemaBuilder {
    TableSchemaBuilder::new("notes")
        .column("title", ColumnType::Text)
        .fk_column("project", "projects")
}

fn schema(tables: [TableSchemaBuilder; 2]) -> Schema {
    tables
        .into_iter()
        .fold(SchemaBuilder::new(), SchemaBuilder::table)
        .build()
}

/// One schema per part of the version id's encoding, none with a rule.
fn unsharded() -> [(&'static str, Schema); 7] {
    [
        ("plain", schema([projects(), notes()])),
        (
            "column added",
            schema([
                projects(),
                notes().nullable_column("shape", ColumnType::Bytea),
            ]),
        ),
        (
            "default",
            schema([
                projects(),
                notes().column_with_default("done", ColumnType::Boolean, Value::Boolean(false)),
            ]),
        ),
        (
            "single-column index",
            schema([projects(), notes().index_only(["project"])]),
        ),
        (
            "composite index",
            schema([projects(), notes().composite_index(["project", "title"])]),
        ),
        (
            "branch column",
            schema([
                projects(),
                notes().column("draft", ColumnType::Text).branch_by("draft"),
            ]),
        ),
        ("latest only", schema([projects(), notes().latest_only()])),
    ]
}

/// `projects` is a partition root and `notes` rows are kept with their
/// project; `shape`: `notes` has the column a later version adds.
fn sharded(shape: bool) -> Schema {
    let notes = notes().routed_by("project");
    schema([
        projects().root(),
        if shape {
            notes.nullable_column("shape", ColumnType::Bytea)
        } else {
            notes
        },
    ])
}

fn version(schema: &Schema) -> String {
    JazzSchema::new(schema).unwrap().version_id().0.to_string()
}

/// `plain` in v2.0.0-beta.11.
const PLAIN: &str = "0d6c597b-8d90-52b8-9ef3-effba1f7f1f4";
/// `column added` in v2.0.0-beta.11.
const COLUMN_ADDED: &str = "64e23444-24cd-5586-b098-22bbfd6f78bd";

/// Schemas without rules keep the ids v2.0.0-beta.11 gives them. The ids
/// were printed by the released crate for these same builder calls; they
/// address every stored catalogue record, so they never change.
#[test]
fn schemas_without_rules_keep_their_beta_11_ids() {
    let ids = unsharded().map(|(name, schema)| (name, version(&schema)));
    let pinned = [
        ("plain", PLAIN),
        ("column added", COLUMN_ADDED),
        ("default", "f7dcdcfa-fdf1-5bed-bf8e-be6d1f581aa6"),
        // A single-column index is outside the id.
        ("single-column index", PLAIN),
        ("composite index", "8b550dc9-3805-55e1-abf9-c0d03906771f"),
        ("branch column", "7f04bc2e-ad96-56e2-8176-0b431842c0b5"),
        ("latest only", "d73b4669-0430-5df3-942e-baf903d8414a"),
    ];
    assert_eq!(ids, pinned.map(|(name, id)| (name, id.to_owned())));
}

/// Bob's device still runs v2.0.0-beta.11. It reads each version's
/// definition as JSON, ignores the rules, and takes the version only if the
/// id it computes is the one it was told. The pinned ids are those the
/// released crate printed for the JSON of these schemas with their rules.
///
/// ```text
/// rule and column together   v1 ──► sharded + shape
/// rule first, column later   v1 ──► sharded ──► sharded + shape
/// rule only                  v1 ──► sharded
/// ```
#[test]
fn a_sharded_schema_has_the_id_beta_11_computes_ignoring_its_rules() {
    assert_eq!(version(&sharded(false)), PLAIN);
    assert_eq!(version(&sharded(true)), COLUMN_ADDED);

    // What beta.11 is told is this JSON: it still names the rules, under a
    // key of the table, which beta.11 skips.
    let told = serde_json::to_value(sharded(true)).unwrap();
    assert_eq!(
        told["tables"]["notes"]["sharding"]["kind"], "routed",
        "{told}"
    );

    // Stored names derive from this id: alike with and without rules, so
    // both builds keep a column under one name.
    let compatibility = |schema: &Schema| JazzSchema::new(schema).unwrap().compatibility_id();
    let [(_, plain), (_, column_added), ..] = unsharded();
    assert_eq!(compatibility(&sharded(false)), compatibility(&plain));
    assert_eq!(compatibility(&sharded(true)), compatibility(&column_added));
}

/// Schemas that differ only in a rule are one version but not one
/// definition: whatever keys on the schema hash (a deployment, a gateway
/// that places rows) sees a rule added, changed or removed.
///
/// ```text
/// no rule, root only, by project, by billedTo     4 hashes, 1 version
/// ```
#[test]
fn schemas_differing_only_in_a_rule_have_different_hashes() {
    let notes = || notes().fk_column("billedTo", "projects");
    let schemas = [
        schema([projects(), notes()]),
        schema([projects().root(), notes()]),
        schema([projects().root(), notes().routed_by("project")]),
        schema([projects().root(), notes().routed_by("billedTo")]),
    ];
    let hashes: BTreeSet<_> = schemas
        .iter()
        .map(|schema| SchemaHash::compute(schema).to_hex())
        .collect();
    let versions: BTreeSet<_> = schemas.iter().map(version).collect();
    assert_eq!((hashes.len(), versions.len()), (4, 1));
}

/// Alice ran a preview build, which counted the rules into the version
/// id, and opens her store with this one: it is refused with an error that
/// names the cause and what to do, and keeps every byte.
///
/// White-box: this build cannot write such a store, so the id is put in the
/// file. It is the one the preview build computed for this schema.
#[test]
fn a_store_whose_ids_cover_its_rules_is_refused_with_the_way_out() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("alice.sqlite");
    let open = || {
        block_on(Db::open_at(
            DbConfig::new(
                JazzSchema::new(&sharded(true)).unwrap(),
                DbIdentity {
                    node: NodeUuid::from_bytes([1; 16]),
                    author: AuthorSubject::SYSTEM,
                },
            ),
            &path,
            FileOptions::default(),
        ))
    };
    drop(open().unwrap());
    let preview: uuid::Uuid = "d8a2bebb-3659-5c8f-9675-2ac7a1c7d70f".parse().unwrap();
    let file = jazz::storage::Storage::open(&path).unwrap();
    let changed = block_on(file.execute(
        "UPDATE _jazz_versions SET version = ?1",
        [preview.as_bytes().to_vec()],
    ))
    .unwrap();
    assert_eq!(changed, 1);
    drop(file);
    let before = std::fs::read(&path).unwrap();

    let Err(error) = open() else {
        panic!("the store opened under another version id");
    };
    for part in [
        "preview build",
        "sharding rules",
        "recreate the store",
        "deleteClientStorage()",
    ] {
        assert!(error.message.contains(part), "{}", error.message);
    }
    assert_eq!(std::fs::read(&path).unwrap(), before, "left as it was");
}
