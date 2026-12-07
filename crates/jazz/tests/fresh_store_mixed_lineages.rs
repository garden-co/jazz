//! A store that has no tables yet, opened along the app's migrations,
//! creates each table once with every column later versions added
//! (`DeferredDdl`). Each lineage pins the file it ends up with (every app
//! table's columns in order with their defaults, its history table, indexes
//! and triggers, the newest version's stored names and the stored columns'
//! types), that no table was altered after it was created, and that
//! reopening the file changes nothing: several columns added in one
//! migration (their order), lens defaults, indexes and tables added later,
//! renames, copies, drops and re-adds, type changes, tables removed and
//! re-added, enums and branch columns.

use jazz::db::{Db, DbConfig, DbIdentity, FileOptions, block_on};
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::protocol::{LensOp, MigrationLens, TableLens};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use crate::common::store_file::{assert_each_object_created_once, describe};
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

/// Open `schemas`' newest version along `table_lenses` into a fresh file
/// and require the end state `expected` ([`describe`]), no table altered
/// after it was created, and the same file again after reopening it.
fn check(schemas: Vec<JazzSchema>, table_lenses: Vec<Vec<TableLens>>, expected: &str) {
    let lenses: Vec<MigrationLens> = table_lenses
        .into_iter()
        .enumerate()
        .map(|(i, t)| {
            MigrationLens::new(schemas[i].version_id(), schemas[i + 1].version_id(), t).unwrap()
        })
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let open = || {
        drop(
            block_on(Db::open_at(
                cfg(&schemas, &lenses),
                &path,
                FileOptions::default(),
            ))
            .unwrap(),
        )
    };
    open();
    assert_eq!(describe(&path), expected.trim_start());
    assert_each_object_created_once(&path);
    let opened = stored_schema(&path);
    open();
    assert_eq!(stored_schema(&path), opened, "reopening changed the file");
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
        vec![v0, v1, v2],
        vec![
            vec![tl(
                "todos",
                "todos",
                vec![add("note", null()), add("count", Value::I64(5))],
            )],
            vec![tl("tags", "tags", vec![add("blob", null())])],
        ],
        r#"
tags~6632de: label~9a8d1c, $createdAt, $updatedAt, $createdBy, $updatedBy, blob~cb2e47 = NULL
  indexes: tags~6632de__by_clock
  triggers: __lv_del, __lv_del_blob~cb2e47, __lv_ins, __lv_ins_blob~cb2e47, __lv_upd of label~9a8d1c, __lv_upd_blob~cb2e47 of blob~cb2e47, __seq_v1_ins, __seq_v1_upd of _clock
todos: title~e4b369, rank~2900b1, $createdAt, $updatedAt, $createdBy, $updatedBy, note~7e7f18 = NULL, count~446e5b = 5
  indexes: todos__by_clock, todos__ix(note~7e7f18), todos__ix(title~e4b369)
  triggers: __lv_del, __lv_del_note~7e7f18, __lv_ins, __lv_ins_note~7e7f18, __lv_upd of title~e4b369, __lv_upd_note~7e7f18 of note~7e7f18, __seq_v1_ins, __seq_v1_upd of _clock
names of version 1:
  todos -> todos
  todos.rank -> rank~2900b1
  todos.title -> title~e4b369
names of version 2:
  tags -> tags~6632de
  tags.label -> label~9a8d1c
  todos -> todos
  todos.count -> count~446e5b
  todos.note -> note~7e7f18
  todos.rank -> rank~2900b1
  todos.title -> title~e4b369
names of version 3:
  tags -> tags~6632de
  tags.blob -> blob~cb2e47
  tags.label -> label~9a8d1c
  todos -> todos
  todos.count -> count~446e5b
  todos.note -> note~7e7f18
  todos.rank -> rank~2900b1
  todos.title -> title~e4b369
stored columns:
  tags~6632de.blob~cb2e47: {"Nullable":"Bytes"}
  tags~6632de.label~9a8d1c: "String"
  todos.count~446e5b: "I64"
  todos.note~7e7f18: {"Nullable":"String"}
  todos.rank~2900b1: "I64"
  todos.title~e4b369: "String"
"#,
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
        r#"
todos: title~18443a, extra~5df19e, $createdAt, $updatedAt, $createdBy, $updatedBy, name2~a7ce22 = NULL, extra~72f6cf = NULL
  indexes: todos__by_clock
  triggers: __lv_del, __lv_del_name2~a7ce22, __lv_ins, __lv_ins_name2~a7ce22, __lv_upd of title~18443a, __lv_upd_name2~a7ce22 of name2~a7ce22, __seq_v1_ins, __seq_v1_upd of _clock
names of version 1:
  todos -> todos
  todos.extra -> extra~5df19e
  todos.title -> title~18443a
names of version 2:
  todos -> todos
  todos.extra -> extra~5df19e
  todos.name -> title~18443a
names of version 3:
  todos -> todos
  todos.extra -> extra~5df19e
  todos.name -> title~18443a
  todos.name2 -> name2~a7ce22
names of version 4:
  todos -> todos
  todos.name -> title~18443a
  todos.name2 -> name2~a7ce22
names of version 5:
  todos -> todos
  todos.extra -> extra~72f6cf
  todos.name -> title~18443a
  todos.name2 -> name2~a7ce22
names of version 6:
  tasks -> todos
  tasks.extra -> extra~72f6cf
  tasks.name -> title~18443a
  tasks.name2 -> name2~a7ce22
stored columns:
  todos.extra~5df19e: {"Nullable":"I32"}
  todos.extra~72f6cf: {"Nullable":"I32"}
  todos.name2~a7ce22: "String"
  todos.title~18443a: "String"
"#,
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
        vec![v0, v1, v2, v3, v4],
        vec![
            vec![tl("t", "t", vec![drop_("x", null())])],
            vec![tl("t", "t", vec![add("x", null())])],
            vec![tl("t", "t", vec![drop_("x", null())])],
            vec![tl("t", "t", vec![add("x", null())])],
        ],
        r#"
t: k~94d22b, x~9e12a8, $createdAt, $updatedAt, $createdBy, $updatedBy
  indexes: t__by_clock
  triggers: __lv_del, __lv_ins, __lv_upd of k~94d22b
names of version 1:
  t -> t
  t.k -> k~94d22b
  t.x -> x~9e12a8
stored columns:
  t.k~94d22b: "String"
  t.x~9e12a8: {"Nullable":"I32"}
"#,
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
        vec![v0, v1],
        vec![vec![tl("t", "t", vec![])]],
        r#"
t: k~94d22b, x~9e12a8, $createdAt, $updatedAt, $createdBy, $updatedBy, x~f83389 = NULL
  indexes: t__by_clock
  triggers: __lv_del, __lv_del_x~f83389, __lv_ins, __lv_ins_x~f83389, __lv_upd of k~94d22b, __lv_upd_x~f83389 of x~f83389, __seq_v1_ins, __seq_v1_upd of _clock
names of version 1:
  t -> t
  t.k -> k~94d22b
  t.x -> x~9e12a8
names of version 2:
  t -> t
  t.k -> k~94d22b
  t.x -> x~f83389
stored columns:
  t.k~94d22b: "String"
  t.x~9e12a8: {"Nullable":"I32"}
  t.x~f83389: {"Nullable":"String"}
"#,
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
    check(
        vec![v0, v1, v2, v3],
        vec![vec![], vec![], vec![]],
        r#"
a: x~639c39, $createdAt, $updatedAt, $createdBy, $updatedBy
  indexes: a__by_clock
  triggers: __lv_del, __lv_ins, __lv_upd of x~639c39, __seq_v1_ins, __seq_v1_upd of _clock
b: y~0eed65, $createdAt, $updatedAt, $createdBy, $updatedBy
  indexes: b__by_clock
  triggers: __lv_del, __lv_ins, __lv_upd of y~0eed65, __seq_v1_ins, __seq_v1_upd of _clock
b~844659: y~f67a12, z~3d81c9, $createdAt, $updatedAt, $createdBy, $updatedBy
  indexes: b~844659__by_clock
  triggers: __lv_del, __lv_ins, __lv_upd of y~f67a12, z~3d81c9, __seq_v1_ins, __seq_v1_upd of _clock
c~50ae9f: w~899836, $createdAt, $updatedAt, $createdBy, $updatedBy
  indexes: c~50ae9f__by_clock
  triggers: __lv_del, __lv_ins, __lv_upd of w~899836, __seq_v1_ins, __seq_v1_upd of _clock
names of version 1:
  a -> a
  a.x -> x~639c39
  b -> b
  b.y -> y~0eed65
names of version 2:
  a -> a
  a.x -> x~639c39
names of version 3:
  a -> a
  a.x -> x~639c39
  b -> b~844659
  b.y -> y~f67a12
  b.z -> z~3d81c9
names of version 4:
  a -> a
  a.x -> x~639c39
  b -> b~844659
  b.y -> y~f67a12
  b.z -> z~3d81c9
  c -> c~50ae9f
  c.w -> w~899836
stored columns:
  a.x~639c39: "String"
  b.y~0eed65: "String"
  b~844659.y~f67a12: "String"
  b~844659.z~3d81c9: {"Nullable":"String"}
  c~50ae9f.w~899836: "String"
"#,
    );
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
        vec![v0, v1, v2],
        vec![
            vec![tl("t", "t", vec![])],
            vec![tl("t", "t", vec![add("kind", null())])],
        ],
        r#"
t: status~feff19, $createdAt, $updatedAt, $createdBy, $updatedBy, kind~a9a2d8 = NULL
  indexes: t__by_clock
  triggers: __seq_v1_ins, __seq_v1_upd of _clock
names of version 1:
  t -> t
  t.status -> status~feff19
names of version 2:
  t -> t
  t.status -> status~feff19
names of version 3:
  t -> t
  t.kind -> kind~a9a2d8
  t.status -> status~feff19
stored columns:
  t.kind~a9a2d8: {"Nullable":{"EnumTag":{"registry_id":0,"name":"jazz.enum","variants":[]}}}
  t.status~feff19: {"EnumTag":{"registry_id":0,"name":"jazz.enum","variants":[]}}
"#,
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
        vec![v0, v1],
        vec![vec![tl(
            "docs",
            "docs",
            vec![add("region", Value::String("eu".into()))],
        )]],
        r#"
docs: space~1237ac, body~2f8131, $createdAt, $updatedAt, $createdBy, $updatedBy, region~8589a6 = 'eu'
  indexes: docs__by_clock
  triggers: __lv_del, __lv_del_region~8589a6, __lv_ins, __lv_ins_region~8589a6, __lv_upd of space~1237ac, body~2f8131, __lv_upd_region~8589a6 of region~8589a6, __seq_v1_ins, __seq_v1_upd of _clock
names of version 1:
  docs -> docs
  docs.body -> body~2f8131
  docs.space -> space~1237ac
names of version 2:
  docs -> docs
  docs.body -> body~2f8131
  docs.region -> region~8589a6
  docs.space -> space~1237ac
stored columns:
  docs.body~2f8131: "String"
  docs.region~8589a6: "String"
  docs.space~1237ac: "String"
"#,
    );
}
