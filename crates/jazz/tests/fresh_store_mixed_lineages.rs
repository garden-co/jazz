//! A store that has no tables yet, opened along the app's migrations,
//! creates each table once with every column later versions added
//! (`DeferredDdl`). These lineages pin that it ends up with the same file
//! as replaying each version's DDL in turn, and reopens alike: several
//! columns added in one migration (their order), lens defaults, indexes and
//! tables added later, renames, copies, drops and re-adds, type changes,
//! tables removed and re-added, enums and branch columns.

use jazz::db::{Db, DbConfig, DbIdentity, FileOptions, block_on};
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::protocol::{LensOp, MigrationLens, TableLens};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use crate::common::{allow_all_policies, compile_schema};
use crate::open_long_lineage::stored_schema;

type T = TableSchemaBuilder;

fn schema(tables: Vec<T>) -> JazzSchema {
    let mut b = SchemaBuilder::new();
    for t in tables {
        b = b.table(t.policies(allow_all_policies()));
    }
    compile_schema(&b.build())
}

fn tl(from: &str, to: &str, ops: Vec<LensOp>) -> TableLens {
    TableLens {
        source_table: from.into(),
        target_table: to.into(),
        ops,
    }
}

fn add(c: &str, d: Value) -> LensOp {
    LensOp::AddColumn {
        column: c.into(),
        default: d,
    }
}
fn drop_(c: &str, d: Value) -> LensOp {
    LensOp::DropColumn {
        column: c.into(),
        backwards_default: d,
    }
}
fn null() -> Value {
    Value::Nullable(None)
}

fn cfg(schemas: &[JazzSchema], lenses: &[MigrationLens]) -> DbConfig {
    let (target, earlier) = schemas.split_last().unwrap();
    DbConfig::new(
        target.clone(),
        DbIdentity {
            node: NodeUuid::from_bytes([1; 16]),
            author: AuthorSubject::for_test_bytes([7; 16]),
        },
    )
    .with_migrations(earlier.to_vec(), lenses.to_vec())
    .with_clock(|| 1_767_225_600_000)
}

/// Open `schemas`' newest version along `table_lenses` twice into fresh
/// files, once deferring the DDL and once replaying each version's, and
/// require the same open result and the same file, then the same again
/// after reopening each.
fn check(name: &str, schemas: Vec<JazzSchema>, table_lenses: Vec<Vec<TableLens>>) {
    let lenses: Vec<MigrationLens> = table_lenses
        .into_iter()
        .enumerate()
        .map(|(i, t)| {
            MigrationLens::new(schemas[i].version_id(), schemas[i + 1].version_id(), t).unwrap()
        })
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let open = |file: &str, replay: bool| {
        let path = dir.path().join(file);
        jazz::db::replay_fresh_ddl_for_test(replay);
        let r = block_on(Db::open_at(
            cfg(&schemas, &lenses),
            &path,
            FileOptions::default(),
        ));
        jazz::db::replay_fresh_ddl_for_test(false);
        let r = r.map(drop).map_err(|e| e.to_string());
        let first = (
            r.clone(),
            if r.is_ok() {
                stored_schema(&path)
            } else {
                vec![]
            },
        );
        // Reopen under the same config: the deferred file must reopen alike.
        let again = block_on(Db::open_at(
            cfg(&schemas, &lenses),
            &path,
            FileOptions::default(),
        ))
        .map(drop)
        .map_err(|e| e.to_string());
        let second = if again.is_ok() {
            stored_schema(&path)
        } else {
            vec![]
        };
        (first, again, second)
    };
    let (a, b) = (open("deferred.db", false), open("replayed.db", true));
    eprintln!(
        "[{name}] deferred open: {:?}, replayed open: {:?}, objects {}",
        a.0.0,
        b.0.0,
        a.0.1.len()
    );
    assert_eq!(a.0.0, b.0.0, "{name}: open result");
    for (x, y) in a.0.1.iter().zip(&b.0.1) {
        assert_eq!(x, y, "{name}");
    }
    assert_eq!(a.0.1.len(), b.0.1.len(), "{name}");
    assert_eq!(a.1, b.1, "{name}: reopen result");
    assert_eq!(a.2, b.2, "{name}: after reopen");
}

/// Two columns added by one migration (one with a lens default), an index
/// and a table added later, and a column added to that later table.
#[test]
fn mixed_adds_defaults_indexes_new_tables() {
    let v0 = schema(vec![
        T::new("todos")
            .column("title", ColumnType::Text)
            .column_with_default("rank", ColumnType::BigInt, jazz::tools::Value::BigInt(0))
            .index_only(["title"]),
    ]);
    let v1 = schema(vec![
        T::new("todos")
            .column("title", ColumnType::Text)
            .column_with_default("rank", ColumnType::BigInt, jazz::tools::Value::BigInt(0))
            .nullable_column("note", ColumnType::Text)
            .column_with_default("count", ColumnType::BigInt, jazz::tools::Value::BigInt(5))
            .index_only(["title"]),
        T::new("tags").column("label", ColumnType::Text),
    ]);
    let v2 = schema(vec![
        T::new("todos")
            .column("title", ColumnType::Text)
            .column_with_default("rank", ColumnType::BigInt, jazz::tools::Value::BigInt(0))
            .nullable_column("note", ColumnType::Text)
            .column_with_default("count", ColumnType::BigInt, jazz::tools::Value::BigInt(5))
            .index_only(["title"])
            .index_only(["note"]),
        T::new("tags")
            .column("label", ColumnType::Text)
            .nullable_column("blob", ColumnType::Bytea),
    ]);
    check(
        "adds",
        vec![v0, v1, v2],
        vec![
            vec![tl(
                "todos",
                "todos",
                vec![add("note", null()), add("count", Value::I64(5))],
            )],
            vec![tl("tags", "tags", vec![add("blob", null())])],
        ],
    );
}

/// A rename, a copy, a drop, the dropped column added again, and the table
/// renamed.
#[test]
fn mixed_renames_copies_drops_readds() {
    let v0 = schema(vec![
        T::new("todos")
            .column("title", ColumnType::Text)
            .nullable_column("extra", ColumnType::Integer),
    ]);
    let v1 = schema(vec![
        T::new("todos")
            .column("name", ColumnType::Text)
            .nullable_column("extra", ColumnType::Integer),
    ]);
    let v2 = schema(vec![
        T::new("todos")
            .column("name", ColumnType::Text)
            .nullable_column("extra", ColumnType::Integer)
            .column("name2", ColumnType::Text),
    ]);
    let v3 = schema(vec![
        T::new("todos")
            .column("name", ColumnType::Text)
            .column("name2", ColumnType::Text),
    ]);
    let v4 = schema(vec![
        T::new("todos")
            .column("name", ColumnType::Text)
            .column("name2", ColumnType::Text)
            .nullable_column("extra", ColumnType::Integer),
    ]);
    let v5 = schema(vec![
        T::new("tasks")
            .column("name", ColumnType::Text)
            .column("name2", ColumnType::Text)
            .nullable_column("extra", ColumnType::Integer),
    ]);
    check(
        "renames",
        vec![v0, v1, v2, v3, v4, v5],
        vec![
            vec![tl(
                "todos",
                "todos",
                vec![LensOp::RenameColumn {
                    from: "title".into(),
                    to: "name".into(),
                }],
            )],
            vec![tl(
                "todos",
                "todos",
                vec![LensOp::CopyColumn {
                    from: "name".into(),
                    to: "name2".into(),
                }],
            )],
            vec![tl("todos", "todos", vec![drop_("extra", null())])],
            vec![tl("todos", "todos", vec![add("extra", null())])],
            vec![tl("todos", "tasks", vec![])],
        ],
    );
}

/// A column dropped, added again with another type, dropped and added
/// back with its first type.
#[test]
fn mixed_type_change_and_back() {
    let v0 = schema(vec![
        T::new("t")
            .column("k", ColumnType::Text)
            .nullable_column("x", ColumnType::Integer),
    ]);
    let v1 = schema(vec![T::new("t").column("k", ColumnType::Text)]);
    let v2 = schema(vec![
        T::new("t")
            .column("k", ColumnType::Text)
            .nullable_column("x", ColumnType::Text),
    ]);
    let v3 = schema(vec![T::new("t").column("k", ColumnType::Text)]);
    let v4 = schema(vec![
        T::new("t")
            .column("k", ColumnType::Text)
            .nullable_column("x", ColumnType::Integer),
    ]);
    check(
        "retype",
        vec![v0, v1, v2, v3, v4],
        vec![
            vec![tl("t", "t", vec![drop_("x", null())])],
            vec![tl("t", "t", vec![add("x", null())])],
            vec![tl("t", "t", vec![drop_("x", null())])],
            vec![tl("t", "t", vec![add("x", null())])],
        ],
    );
}

/// A column's type changed in place, by an empty lens.
#[test]
fn mixed_direct_type_change() {
    let v0 = schema(vec![
        T::new("t")
            .column("k", ColumnType::Text)
            .nullable_column("x", ColumnType::Integer),
    ]);
    let v1 = schema(vec![
        T::new("t")
            .column("k", ColumnType::Text)
            .nullable_column("x", ColumnType::Text),
    ]);
    check(
        "direct-retype",
        vec![v0, v1],
        vec![vec![tl("t", "t", vec![])]],
    );
}

/// A table removed, added again with a new column, then a new table: each
/// version reached by an empty lens.
#[test]
fn mixed_tables_removed_and_readded() {
    let v0 = schema(vec![
        T::new("a").column("x", ColumnType::Text),
        T::new("b").column("y", ColumnType::Text),
    ]);
    let v1 = schema(vec![T::new("a").column("x", ColumnType::Text)]);
    let v2 = schema(vec![
        T::new("a").column("x", ColumnType::Text),
        T::new("b")
            .column("y", ColumnType::Text)
            .nullable_column("z", ColumnType::Text),
    ]);
    let v3 = schema(vec![
        T::new("a").column("x", ColumnType::Text),
        T::new("b")
            .column("y", ColumnType::Text)
            .nullable_column("z", ColumnType::Text),
        T::new("c").column("w", ColumnType::Text),
    ]);
    check("tables", vec![v0, v1, v2, v3], vec![vec![], vec![], vec![]]);
}

/// An enum gains a variant, then is reordered (renumbering its tags), and
/// an enum column is added.
#[test]
fn mixed_enums() {
    let e = |v: &[&str]| ColumnType::Enum {
        variants: v.iter().map(|s| s.to_string()).collect(),
    };
    let v0 = schema(vec![T::new("t").column("status", e(&["a", "b"]))]);
    let v1 = schema(vec![T::new("t").column("status", e(&["a", "b", "c"]))]);
    let v2 = schema(vec![
        T::new("t")
            .column("status", e(&["c", "a", "b"]))
            .nullable_column("kind", e(&["x", "y"])),
    ]);
    check(
        "enums",
        vec![v0, v1, v2],
        vec![
            vec![tl("t", "t", vec![])],
            vec![tl("t", "t", vec![add("kind", null())])],
        ],
    );
}

/// A branch column added with a lens default.
#[test]
fn mixed_branch_columns() {
    let v0 = schema(vec![
        T::new("docs")
            .column("space", ColumnType::Text)
            .column("body", ColumnType::Text)
            .branch_by("space"),
    ]);
    let v1 = schema(vec![
        T::new("docs")
            .column("space", ColumnType::Text)
            .column("body", ColumnType::Text)
            .column_with_default(
                "region",
                ColumnType::Text,
                jazz::tools::Value::Text("eu".into()),
            )
            .branch_by("space")
            .branch_by("region"),
    ]);
    check(
        "branch",
        vec![v0, v1],
        vec![vec![tl(
            "docs",
            "docs",
            vec![add("region", Value::String("eu".into()))],
        )]],
    );
}
