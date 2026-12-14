//! Declared composite current indexes, exercised through the public schema
//! builder and the `Db` read/write API, in memory and over durable
//! file-backed storage.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::collections::BTreeMap;

use jazz::db::{
    CurrentRow, Db, DbConfig, DbIdentity, FileOptions, InsertOptions, ReadOpts, UpdateOptions,
    block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{MigrationLens, SchemaVersion, TableLens};
use jazz::query::{OrderDirection, Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, Schema, SchemaBuilder, SchemaHash, TableSchemaBuilder};

use crate::common::{self, allow_all_policies, duplex_transport, physical_column, unhashed};

fn row(byte: u8) -> RowUuid {
    RowUuid::from_bytes([byte; 16])
}

fn cursor_fields(row: &CurrentRow) -> BTreeMap<String, Value> {
    row.cells()
        .map(|(name, value)| {
            (
                name.to_owned(),
                value.cloned().unwrap_or(Value::Nullable(None)),
            )
        })
        .chain([("id".into(), Value::Uuid(row.row_uuid().0))])
        .collect()
}

fn tasks_table() -> TableSchemaBuilder {
    TableSchemaBuilder::new("tasks")
        .column("owner", ColumnType::Text)
        .column("rank", ColumnType::Integer)
        .column("title", ColumnType::Text)
        .policies(allow_all_policies())
}

fn public_schema() -> Schema {
    SchemaBuilder::new()
        .table(tasks_table().composite_index(["owner", "rank"]))
        .build()
}

/// The store file inside a test's scratch directory.
fn store_path(directory: &std::path::Path) -> std::path::PathBuf {
    directory.join("jazz.sqlite")
}

/// A durable file-backed store in `directory`, opened with `schema`.
fn open_file_db(directory: &std::path::Path, schema: &JazzSchema) -> Db {
    block_on(Db::open_at(
        DbConfig::new(
            schema.clone(),
            DbIdentity {
                node: NodeUuid::from_bytes([0xc1; 16]),
                author: AuthorSubject::SYSTEM,
            },
        ),
        &store_path(directory),
        FileOptions::default(),
    ))
    .unwrap()
}

fn insert_task(db: &Db, id: RowUuid, owner: &str, rank: i32, title: &str) {
    block_on(db.insert(
        "tasks",
        BTreeMap::from([
            ("owner".to_owned(), Value::String(owner.to_owned())),
            ("rank".to_owned(), Value::I32(rank)),
            ("title".to_owned(), Value::String(title.to_owned())),
        ]),
        InsertOptions {
            row_id: Some(id),
            ..Default::default()
        },
    ))
    .unwrap();
}

/// Titles of `owner`'s top two tasks by descending rank: the equality-prefix,
/// ordered-page shape a `(owner, rank)` composite index is declared for.
fn top_two_titles(db: &Db, owner: &str) -> Vec<String> {
    let query = db
        .prepare_query(
            &Query::from("tasks")
                .filter(eq(col("owner"), lit(Value::String(owner.to_owned()))))
                .order_by("rank", OrderDirection::Desc)
                .limit(2),
        )
        .unwrap();
    block_on(db.all(&query, ReadOpts::default()))
        .unwrap()
        .into_iter()
        .map(|row| match row.cell("title") {
            Some(Value::String(title)) => title,
            other => panic!("expected a title, got {other:?}"),
        })
        .collect()
}

/// A table that declares a `(owner, rank)` composite index answers alice's
/// "top two by rank" page correctly, keeps answering it after rows move
/// between owners and ranks, and still does after a restart that recovers the
/// composite-index schema and its index from the store file.
///
/// ```text
/// alice ──insert 3 tasks, bob 1──► db ──top2(alice)──► [ship, plan]
/// alice ──bob's task → alice rank 9; ship → rank 0──► top2(alice) = [review, plan]
/// db ──close──► reopen same directory ──top2(alice)──► [review, plan]
/// ```
#[test]
fn composite_index_schema_serves_ordered_pages_across_updates_and_reopen() {
    let schema = JazzSchema::new(&public_schema()).expect("composite schema compiles");
    let directory = tempfile::tempdir().unwrap();
    {
        let db = open_file_db(directory.path(), &schema);
        insert_task(&db, row(1), "alice", 3, "ship");
        insert_task(&db, row(2), "alice", 1, "draft");
        insert_task(&db, row(3), "alice", 2, "plan");
        insert_task(&db, row(4), "bob", 5, "review");
        assert_eq!(top_two_titles(&db, "alice"), ["ship", "plan"]);
        assert_eq!(top_two_titles(&db, "bob"), ["review"]);

        // Both indexed columns change: the row must leave bob's prefix and
        // enter alice's at its new position; `ship` must move down in place.
        block_on(db.update(
            "tasks",
            row(4),
            BTreeMap::from([
                ("owner".to_owned(), Value::String("alice".to_owned())),
                ("rank".to_owned(), Value::I32(9)),
            ]),
            UpdateOptions::default(),
        ))
        .unwrap();
        block_on(db.update(
            "tasks",
            row(1),
            BTreeMap::from([("rank".to_owned(), Value::I32(0))]),
            UpdateOptions::default(),
        ))
        .unwrap();
        assert_eq!(top_two_titles(&db, "alice"), ["review", "plan"]);
        assert!(top_two_titles(&db, "bob").is_empty());
    }

    let reopened = open_file_db(directory.path(), &schema);
    assert_eq!(top_two_titles(&reopened, "alice"), ["review", "plan"]);
    assert!(top_two_titles(&reopened, "bob").is_empty());
}

/// Composite indexes are part of schema identity, but only as a set: the
/// column order inside one index matters, the order in which a developer
/// declares distinct indexes does not, and schemas that differ only in
/// declaration order compare equal. Declarations the runtime could not
/// maintain as one ordered index are rejected when the schema is compiled.
#[test]
fn composite_index_declarations_are_canonical_and_validated() {
    let declared = |indexes: &[[&str; 2]]| {
        let mut table = tasks_table();
        for columns in indexes {
            table = table.composite_index(*columns);
        }
        SchemaBuilder::new().table(table).build()
    };
    let forward = declared(&[["owner", "rank"], ["rank", "owner"]]);
    let reversed = declared(&[["rank", "owner"], ["owner", "rank"]]);
    assert_eq!(forward, reversed);
    assert_eq!(
        SchemaHash::compute(&forward),
        SchemaHash::compute(&reversed)
    );
    assert_ne!(
        SchemaHash::compute(&declared(&[["owner", "rank"]])),
        SchemaHash::compute(&declared(&[["rank", "owner"]])),
        "column order inside an index is identity"
    );
    assert_ne!(
        SchemaHash::compute(&declared(&[["owner", "rank"]])),
        SchemaHash::compute(&declared(&[])),
        "declaring an index is identity"
    );

    let rejected = |table: TableSchemaBuilder| {
        JazzSchema::new(&SchemaBuilder::new().table(table).build()).is_err()
    };
    assert!(
        rejected(tasks_table().composite_index(["owner"])),
        "one column"
    );
    assert!(
        rejected(tasks_table().composite_index(["owner", "missing"])),
        "undeclared column"
    );
    assert!(
        rejected(tasks_table().composite_index(["owner", "owner"])),
        "repeated column"
    );
    assert!(
        rejected(
            tasks_table()
                .composite_index(["owner", "rank"])
                .composite_index(["owner", "rank"])
        ),
        "duplicate index"
    );
    assert!(
        rejected(
            tasks_table()
                .column("blob", ColumnType::Bytea)
                .composite_index(["owner", "blob"])
        ),
        "unordered column type"
    );
}

/// Name and definition of every index SQLite holds for `tasks` in the
/// store file, in name order.
fn stored_task_indexes(directory: &std::path::Path) -> Vec<(String, String)> {
    let conn = rusqlite::Connection::open(store_path(directory)).unwrap();
    let mut statement = conn
        .prepare(
            "SELECT name, sql FROM sqlite_master \
             WHERE type = 'index' AND tbl_name = 'tasks' AND sql IS NOT NULL ORDER BY name",
        )
        .unwrap();
    statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Durable-encoding receipt for the composite index. Its name is its stored
/// key list, so reopening a store under any schema version that declares
/// the same index re-creates nothing; a silent respelling of the name or of
/// its key columns would build a second copy of every entry beside the
/// first. The index keys the declared columns in declared order (a text
/// column by its key expression) and ends in the row id.
#[test]
fn composite_index_definition_in_the_store_file_is_pinned() {
    let schema = JazzSchema::new(&public_schema()).expect("composite schema compiles");
    let directory = tempfile::tempdir().unwrap();
    {
        let db = open_file_db(directory.path(), &schema);
        insert_task(&db, row(0x0a), "alice", 7, "ship");
    }
    let composite = stored_task_indexes(directory.path())
        .into_iter()
        .filter(|(name, _)| name.contains(','))
        .collect::<Vec<_>>();
    assert_eq!(
        composite,
        [(
            "tasks__ix(owner~0e84cb,rank~6c58ea)".to_owned(),
            concat!(
                "CREATE INDEX \"tasks__ix(owner~0e84cb,rank~6c58ea)\" ON \"tasks\"(",
                "\"owner~0e84cb\", \"rank~6c58ea\", id)"
            )
            .to_owned()
        )]
    );
    let before = stored_task_indexes(directory.path());
    {
        let db = open_file_db(directory.path(), &schema);
        assert_eq!(top_two_titles(&db, "alice"), ["ship"]);
    }
    assert_eq!(
        stored_task_indexes(directory.path()),
        before,
        "reopening creates no index twice"
    );
}

/// Leading bytes of the row ids of `tasks` in `(owner, rank)` order, read
/// from the store file by a scan SQLite must serve from the composite index
/// (`INDEXED BY` fails the statement when the index cannot serve it). The
/// test row uuids are `[n; 16]`.
fn composite_index_row_order(directory: &std::path::Path) -> Vec<u8> {
    let conn = rusqlite::Connection::open(store_path(directory)).unwrap();
    let (owner, rank) = (
        physical_column(&conn, "tasks", "owner"),
        physical_column(&conn, "tasks", "rank"),
    );
    let index = format!(
        "tasks__ix({},{})",
        owner.trim_matches('"'),
        rank.trim_matches('"')
    );
    let mut statement = conn
        .prepare(&format!(
            "SELECT id FROM tasks INDEXED BY \"{index}\" \
             WHERE {owner} IS NOT NULL ORDER BY {owner}, {rank}, id"
        ))
        .unwrap();
    statement
        .query_map([], |row| row.get::<_, Vec<u8>>(0))
        .unwrap()
        .map(|id| id.unwrap()[0])
        .collect()
}

/// Asserts that `owner`'s page is served from the composite index, not by
/// scanning and sorting the table.
fn assert_page_uses_composite_index(db: &Db, owner: &str) {
    let page = db
        .prepare_query(
            &Query::from("tasks")
                .filter(eq(col("owner"), lit(Value::String(owner.to_owned()))))
                .order_by("rank", OrderDirection::Desc)
                .limit(2),
        )
        .unwrap();
    let (_, plan) = db.explain_query_plan(&page, None).unwrap();
    assert!(unhashed(&plan).contains("tasks__ix(owner,rank)"), "{plan}");
    assert!(!plan.contains("TEMP B-TREE FOR ORDER BY"), "{plan}");
}

/// Alice resumes her task list inside a tied rank. The composite index seeks
/// past both boundary values and serves the remaining ties in id order.
#[test]
fn cursor_page_seeks_past_the_tied_row() {
    let schema = JazzSchema::new(&public_schema()).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let db = open_file_db(directory.path(), &schema);
    for id in 1..=4 {
        insert_task(&db, row(id), "alice", 7, "tied");
    }
    let query = Query::from("tasks")
        .filter(eq(col("owner"), lit(Value::String("alice".into()))))
        .order_by("rank", OrderDirection::Desc)
        .limit(2);
    let first = block_on(db.all(&db.prepare_query(&query).unwrap(), ReadOpts::default())).unwrap();
    let last = first.last().unwrap();
    let next = db
        .prepare_query(&query.clone().after(cursor_fields(last)))
        .unwrap();
    let prepared = next;
    let rows = block_on(db.all(&prepared, ReadOpts::default())).unwrap();
    assert_eq!(
        rows.iter().map(|r| r.row_uuid()).collect::<Vec<_>>(),
        [row(2), row(1)]
    );
    let (_, plan) = db.explain_query_plan(&prepared, None).unwrap();
    let plan = unhashed(&plan);
    assert!(plan.contains("(rank,id)<(?,?)"), "{plan}");
    assert!(!plan.contains("TEMP B-TREE"), "{plan}");
}

/// Admit `composite` as the identity-lens descendant of `plain`, as a
/// deploy does: the store builds its indexes now and installs it as the
/// write schema when it next opens under it.
fn admit_composite_descendant(db: &Db, plain: &JazzSchema, composite: &JazzSchema) {
    let target = SchemaVersion::new(composite.clone());
    let lens = MigrationLens::new(
        plain.version_id(),
        target.id,
        vec![TableLens {
            source_table: "tasks".into(),
            target_table: "tasks".into(),
            ops: vec![],
        }],
    )
    .unwrap();
    block_on(db.admit_schema_with_lenses(target.schema.clone(), &[lens])).unwrap();
}

/// Adding a composite index to an existing app is a schema change: the
/// composite schema is a new schema version. A store written under the
/// plain schema takes the index whether the composite schema arrives by
/// reopening the file with it or by a deploy admitting it through an
/// identity lens first. Either way the index is backfilled with the rows written
/// before it existed and maintained for rows written after, across a
/// reopen, in `(owner, rank)` order.
///
/// ```text
/// open(plain) ──insert r1 alice/2, r2 bob/1──► close
/// open(plain + composite) ──insert r3 alice/1──► close
/// open(plain + composite) ──insert r4 bob/0──► close
///     index order = [r3 alice/1, r1 alice/2, r4 bob/0, r2 bob/1]
///
/// open(plain) ──insert r1, r2──► admit composite via identity lens ──► close
///     ──► open(plain + composite) ──insert r3, r4──► same order
/// ```
#[test]
fn adding_composite_index_to_existing_store_maintains_and_backfills_it() {
    let plain = JazzSchema::new(&SchemaBuilder::new().table(tasks_table()).build())
        .expect("plain schema compiles");
    let composite = JazzSchema::new(&public_schema()).expect("composite schema compiles");
    assert_ne!(
        plain.version_id(),
        composite.version_id(),
        "declaring a composite index is a new schema version"
    );

    // The composite schema reaches the file by reopening it.
    let reopened = tempfile::tempdir().unwrap();
    {
        let db = open_file_db(reopened.path(), &plain);
        insert_task(&db, row(1), "alice", 2, "plan");
        insert_task(&db, row(2), "bob", 1, "review");
    }
    assert!(
        stored_task_indexes(reopened.path())
            .iter()
            .all(|(name, _)| !name.contains(',')),
        "the plain schema declares no composite index"
    );
    {
        let db = open_file_db(reopened.path(), &composite);
        insert_task(&db, row(3), "alice", 1, "draft");
        assert_page_uses_composite_index(&db, "alice");
        assert_eq!(top_two_titles(&db, "alice"), ["plan", "draft"]);
    }
    {
        let db = open_file_db(reopened.path(), &composite);
        insert_task(&db, row(4), "bob", 0, "triage");
        assert_eq!(top_two_titles(&db, "bob"), ["review", "triage"]);
    }
    assert_eq!(composite_index_row_order(reopened.path()), [3, 1, 4, 2]);

    // The composite schema reaches the store as an admitted descendant.
    let published = tempfile::tempdir().unwrap();
    {
        let db = open_file_db(published.path(), &plain);
        insert_task(&db, row(1), "alice", 2, "plan");
        insert_task(&db, row(2), "bob", 1, "review");
        admit_composite_descendant(&db, &plain, &composite);
    }
    {
        let db = open_file_db(published.path(), &composite);
        insert_task(&db, row(3), "alice", 1, "draft");
        assert_page_uses_composite_index(&db, "alice");
        assert_eq!(top_two_titles(&db, "alice"), ["plan", "draft"]);
    }
    {
        let db = open_file_db(published.path(), &composite);
        insert_task(&db, row(4), "bob", 0, "triage");
        assert_eq!(top_two_titles(&db, "bob"), ["review", "triage"]);
    }
    assert_eq!(composite_index_row_order(published.path()), [3, 1, 4, 2]);
}

/// Durable-encoding receipt for schema version ids. The id is a UUIDv5 over
/// the schema's canonical bytes and addresses every catalogue record, so it
/// must never drift for an existing schema: a schema without composite
/// indexes keeps its frozen `jazz-schema-v1-large-value-kinds` id (this value
/// predates composite indexes), and a schema that declares one is addressed
/// under the distinct `jazz-schema-v2-composite-indexes` domain, with its
/// indexes in canonical order so declaration order is not identity.
#[test]
fn schema_version_ids_are_pinned_for_plain_and_composite_schemas() {
    let plain = JazzSchema::new(&SchemaBuilder::new().table(tasks_table()).build())
        .expect("plain schema compiles");
    assert_eq!(
        plain.version_id().0.to_string(),
        "ea0daf2b-1053-5c20-87ac-ac6cec6e0a05"
    );
    let composite = JazzSchema::new(&public_schema()).expect("composite schema compiles");
    assert_eq!(
        composite.version_id().0.to_string(),
        "f68ae7b9-71bd-5411-9bd8-40f52d154e79"
    );
    let two = |first: [&str; 2], second: [&str; 2]| {
        JazzSchema::new(
            &SchemaBuilder::new()
                .table(tasks_table().composite_index(first).composite_index(second))
                .build(),
        )
        .expect("composite schema compiles")
        .version_id()
    };
    assert_eq!(
        two(["owner", "rank"], ["rank", "owner"]).0.to_string(),
        "e07667f6-7076-597e-ad37-f1829ff8bd96"
    );
    assert_eq!(
        two(["owner", "rank"], ["rank", "owner"]),
        two(["rank", "owner"], ["owner", "rank"])
    );
}

/// The public `composite_indexes` field is a plain `Vec`, so a schema can be
/// built without the builder's canonical sort. Such a hand-built, unsorted
/// table is the same schema as the sorted one everywhere schemas are
/// compared, hashed, or encoded: equality, `SchemaHash`, the serialized public
/// schema, and the compiled schema's version id all agree.
#[test]
fn hand_built_unsorted_composite_indexes_are_canonical() {
    let sorted = SchemaBuilder::new()
        .table(
            tasks_table()
                .composite_index(["owner", "rank"])
                .composite_index(["rank", "owner"]),
        )
        .build();
    let mut unsorted = sorted.clone();
    for (_, table) in &mut unsorted {
        table.composite_indexes.reverse();
        assert_eq!(table.composite_indexes[0][0].as_str(), "rank");
    }

    assert_eq!(unsorted, sorted);
    assert_eq!(SchemaHash::compute(&unsorted), SchemaHash::compute(&sorted));
    assert_eq!(
        serde_json::to_string(&unsorted).unwrap(),
        serde_json::to_string(&sorted).unwrap()
    );
    assert_eq!(
        JazzSchema::new(&unsorted).unwrap().version_id(),
        JazzSchema::new(&sorted).unwrap().version_id()
    );

    let mut different = sorted.clone();
    for (_, table) in &mut different {
        table.composite_indexes.pop();
    }
    assert_ne!(different, sorted, "the set of indexes is still identity");
}

/// A composite index's logical name cannot collide with a single-column
/// index, whatever the column is called. `composite_5_owner_4_rank` is the
/// column name that would have spelled the `(owner, rank)` composite index's
/// former `by_app_composite_5_owner_4_rank` name as `by_app_<column>`.
///
/// The logical global-current table is a public lowering descriptor, not a
/// query result, so this inspects its index names directly.
#[test]
fn composite_index_logical_names_cannot_collide_with_single_column_indexes() {
    let schema = JazzSchema::new(
        &SchemaBuilder::new()
            .table(
                tasks_table()
                    .column("composite_5_owner_4_rank", ColumnType::Text)
                    .index_only(["composite_5_owner_4_rank"])
                    .composite_index(["owner", "rank"]),
            )
            .build(),
    )
    .expect("schema compiles");
    let global_current = &schema.tables()[0].global_current_storage_table();
    let names = global_current
        .indices
        .iter()
        .map(|index| index.name.as_str())
        .collect::<Vec<_>>();
    assert!(
        names.contains(&"by_app_composite_5_owner_4_rank"),
        "{names:?}"
    );
    assert!(names.contains(&"by_composite_5_owner_4_rank"), "{names:?}");
    let distinct = names.iter().collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        distinct.len(),
        names.len(),
        "duplicate index name: {names:?}"
    );
}

/// A settled row a history-complete authority seeds (the server
/// bootstrap/import path) lands in the same table, and is served by the
/// same composite index, as a local write: alice's seeded row and her local
/// row share one `(owner, rank)` page.
#[test]
fn settled_rows_are_served_by_the_composite_index() {
    let schema = JazzSchema::new(&public_schema()).expect("composite schema compiles");
    let db = block_on(Db::open_history_complete(DbConfig::new(
        schema.clone(),
        DbIdentity {
            node: NodeUuid::from_bytes([0xc1; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap();
    jazz::db::block_on(db.insert(
        "tasks",
        BTreeMap::from([
            ("owner".to_owned(), Value::String("alice".to_owned())),
            ("rank".to_owned(), Value::I32(7)),
            ("title".to_owned(), Value::String("ship".to_owned())),
        ]),
        jazz::db::InsertOptions {
            row_id: Some(row(0x0a)),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
    insert_task(&db, row(0x0b), "alice", 3, "plan");
    insert_task(&db, row(0x0c), "bob", 9, "review");
    assert_page_uses_composite_index(&db, "alice");
    assert_eq!(top_two_titles(&db, "alice"), ["ship", "plan"]);
    assert_eq!(top_two_titles(&db, "bob"), ["review"]);
}

/// A composite index may end in a provenance timestamp: a chat's newest
/// page by `$createdAt` (or `$updatedAt`, read as its create stamp until
/// the first update) is served from the index, without sorting the chat.
#[test]
fn composite_indexes_can_order_by_provenance_timestamps() {
    for stamp in ["$createdAt", "$updatedAt"] {
        let schema = JazzSchema::new(
            &SchemaBuilder::new()
                .table(tasks_table().composite_index(["owner", stamp]))
                .build(),
        )
        .unwrap();
        let db = block_on(Db::open(DbConfig::new(
            schema,
            DbIdentity {
                node: NodeUuid::from_bytes([1; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        for n in 0..20u8 {
            block_on(db.insert(
                "tasks",
                BTreeMap::from([
                    ("owner".to_owned(), Value::String("ada".to_owned())),
                    ("rank".to_owned(), Value::I32(i32::from(n))),
                    ("title".to_owned(), Value::String(format!("t{n}"))),
                ]),
                InsertOptions {
                    row_id: Some(row(n + 1)),
                    ..Default::default()
                },
            ))
            .unwrap();
        }
        let page = db
            .prepare_query(
                &Query::from("tasks")
                    .filter(eq(col("owner"), lit(Value::String("ada".to_owned()))))
                    .order_by(stamp, OrderDirection::Desc)
                    .limit(3),
            )
            .unwrap();
        let (_, plan) = db.explain_query_plan(&page, None).unwrap();
        assert!(plan.contains("tasks__ix"), "{stamp}: {plan}");
        assert!(
            !plan.contains("TEMP B-TREE FOR ORDER BY"),
            "{stamp}: {plan}"
        );
        assert_eq!(
            block_on(db.all(&page, ReadOpts::default())).unwrap().len(),
            3
        );
    }
}

/// A single-column index that a composite one leads is not created (the
/// composite serves its reads, and writes keep one entry fewer), and a read
/// that names row ids seeks them rather than scanning a declared index that
/// also covers its other filter.
#[test]
fn composite_indexes_subsume_their_prefixes_and_id_reads_seek_by_id() {
    let schema = JazzSchema::new(
        &SchemaBuilder::new()
            .table(
                tasks_table()
                    .index_only(["owner"])
                    .composite_index(["owner", "rank"]),
            )
            .build(),
    )
    .unwrap();
    let db = block_on(Db::open(DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([1; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap();
    for n in 0..20u8 {
        block_on(db.insert(
            "tasks",
            BTreeMap::from([
                ("owner".to_owned(), Value::String("ada".to_owned())),
                ("rank".to_owned(), Value::I32(i32::from(n))),
                ("title".to_owned(), Value::String(format!("t{n}"))),
            ]),
            InsertOptions {
                row_id: Some(row(n + 1)),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    let ada =
        || Query::from("tasks").filter(eq(col("owner"), lit(Value::String("ada".to_owned()))));
    let (_, plan) = db
        .explain_query_plan(&db.prepare_query(&ada()).unwrap(), None)
        .unwrap();
    assert!(unhashed(&plan).contains("tasks__ix(owner,rank)"), "{plan}");

    let point = db
        .prepare_query(&ada().filter(eq(col("id"), lit(Value::Uuid(row(5).0)))))
        .unwrap();
    let (_, plan) = db.explain_query_plan(&point, None).unwrap();
    assert!(plan.contains("(id=? AND _branch=?)"), "{plan}");
    let rows = block_on(db.all(&point, ReadOpts::default())).unwrap();
    assert_eq!(rows.len(), 1);
}

/// #3399: reopening an existing store under a schema that adds a column to
/// `index_only` builds that column's index over the rows already stored.
/// The index set is not part of the schema version: a deployment may
/// refresh it without a new version.
#[test]
fn adding_an_index_only_column_to_an_existing_store_backfills_its_index() {
    let narrow = JazzSchema::new(
        &SchemaBuilder::new()
            .table(tasks_table().index_only(["owner"]))
            .build(),
    )
    .expect("narrow schema compiles");
    let wider = JazzSchema::new(
        &SchemaBuilder::new()
            .table(tasks_table().index_only(["owner", "title"]))
            .build(),
    )
    .expect("wider schema compiles");
    assert_eq!(narrow.version_id(), wider.version_id());

    let directory = tempfile::tempdir().unwrap();
    {
        let db = open_file_db(directory.path(), &narrow);
        insert_task(&db, row(1), "alice", 2, "plan");
        insert_task(&db, row(2), "bob", 1, "review");
    }
    // The value index on a column (not its large-value marker index).
    let index_on = |column: &str| {
        stored_task_indexes(directory.path())
            .into_iter()
            .find(|(name, _)| unhashed(name) == format!("tasks__ix({column})"))
    };
    assert!(index_on("owner").is_some());
    assert_eq!(
        index_on("title"),
        None,
        "the narrow schema indexes no title"
    );
    {
        let db = open_file_db(directory.path(), &wider);
        let titles = |title: &str| {
            let query = db
                .prepare_query(
                    &Query::from("tasks")
                        .filter(eq(col("title"), lit(Value::String(title.into())))),
                )
                .unwrap();
            block_on(db.all(&query, ReadOpts::default())).unwrap().len()
        };
        assert_eq!((titles("plan"), titles("review")), (1, 1));
    }
    let (name, _) = index_on("title").expect("reopening builds the title index");
    let conn = rusqlite::Connection::open(store_path(directory.path())).unwrap();
    let entries: i64 = conn
        .query_row(
            &format!("SELECT count(*) FROM tasks INDEXED BY \"{name}\""),
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(entries, 2, "the index holds the rows stored before it");
}

/// Alice pages through ties and NULLs with uniform and mixed sort directions.
/// Uniform directions follow the declared index across NULL boundaries.
#[test]
fn cursor_pages_match_the_full_order_across_nulls_and_ties() {
    let schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("tasks")
                .nullable_column("rank", ColumnType::Integer)
                .nullable_column("name", ColumnType::Text)
                .nullable_column("bucket", ColumnType::Integer)
                .column("visible", ColumnType::Boolean)
                .composite_index(["rank", "name", "bucket"])
                .policies(common::read_and_allow_all_writes(
                    jazz::tools::PolicyExpr::eq_literal(
                        "visible",
                        jazz::tools::Value::Boolean(true),
                    ),
                )),
        )
        .build();
    let dir = tempfile::tempdir().unwrap();
    let db = open_file_db(dir.path(), &JazzSchema::new(&schema).unwrap());
    for (i, (rank, name)) in [
        (None, None),
        (Some(2), None),
        (Some(1), Some("z")),
        (None, Some("z")),
        (Some(2), Some("b")),
        (None, None),
        (Some(2), Some("b")),
        (Some(2), Some("a")),
        (None, None),
        (Some(2), Some("b")),
    ]
    .into_iter()
    .enumerate()
    {
        let mut cells = BTreeMap::from([("visible".to_owned(), Value::Bool(i < 8))]);
        if i % 3 == 1 {
            cells.insert("bucket".into(), Value::I32(1));
        }
        if let Some(rank) = rank {
            cells.insert("rank".to_owned(), Value::I32(rank));
        }
        if let Some(name) = name {
            cells.insert("name".to_owned(), Value::String(name.into()));
        }
        block_on(db.insert(
            "tasks",
            cells,
            InsertOptions {
                row_id: Some(row(i as u8 + 1)),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    use OrderDirection::{Asc, Desc};
    // On an unbranched table ID settles ties, even when a nullable key
    // appears again after ID in the opposite direction.
    let repeated = Query::from("tasks")
        .order_by("rank", Asc)
        .order_by("id", Asc)
        .order_by("rank", Desc)
        .limit(1);
    let read_first = |query: &Query| {
        block_on(db.all(&db.prepare_query(query).unwrap(), ReadOpts::default())).unwrap()
    };
    let first = read_first(&repeated);
    assert_eq!(first[0].row_uuid(), row(1));
    let next = read_first(&repeated.after(cursor_fields(&first[0])));
    assert_eq!(next[0].row_uuid(), row(4));

    for (rank, name, bucket) in [
        (Asc, Asc, Asc),
        (Desc, Desc, Desc),
        (Asc, Desc, Asc),
        (Desc, Asc, Desc),
    ] {
        let query = Query::from("tasks")
            .order_by("rank", rank)
            .order_by("name", name)
            .order_by("bucket", bucket);
        let read = |q: &jazz::db::PreparedQuery| {
            block_on(db.all_for_identity(
                q,
                ReadOpts::default(),
                AuthorSubject::for_test_bytes([11; 16]),
            ))
            .unwrap()
        };
        let all = read(&db.prepare_query(&query).unwrap());
        assert_eq!(all.len(), 8);
        let mut first_statement = None;
        let mut page_shapes = std::collections::HashSet::new();
        for (i, last) in all.iter().enumerate() {
            let next = db
                .prepare_query(
                    &query
                        .clone()
                        .limit(2)
                        .filter(jazz::query::ne(col("id"), lit(Value::Uuid(row(99).0))))
                        .after(cursor_fields(last)),
                )
                .unwrap();
            let page = read(&next);
            let want = &all[i + 1..(i + 3).min(all.len())];
            assert_eq!(
                page.iter().map(|r| r.row_uuid()).collect::<Vec<_>>(),
                want.iter().map(|r| r.row_uuid()).collect::<Vec<_>>()
            );
            let (sql, plan) = db.explain_query_plan(&next, None).unwrap();
            let expected = first_statement.get_or_insert_with(|| sql.clone());
            assert_eq!(&sql, expected, "every cursor uses the same SQL");
            assert!(
                page_shapes.insert(*next.shape()),
                "each cursor position identifies its page"
            );
            if rank == name && name == bucket {
                let plan = unhashed(&plan);
                assert!(
                    plan.contains("SEARCH")
                        && !plan.contains("TEMP B-TREE")
                        && !plan.contains("SCAN t "),
                    "{sql}\n{plan}"
                );
            }
        }

        let page = db
            .prepare_query(&query.limit(2).after(cursor_fields(&all[0])))
            .unwrap();
        let mut stream = block_on(db.subscribe_for_identity(
            &page,
            ReadOpts::default(),
            AuthorSubject::for_test_bytes([11; 16]),
        ))
        .unwrap();
        use jazz::db::SubscriptionEvent::Delta;
        let Some(Delta {
            reset: true, added, ..
        }) = stream.try_next_event()
        else {
            panic!("expected opening cursor page")
        };
        assert_eq!(
            added.iter().map(|r| r.row_uuid()).collect::<Vec<_>>(),
            [all[1].row_uuid(), all[2].row_uuid()]
        );
        let set_visible = |visible| {
            block_on(db.update(
                "tasks",
                all[1].row_uuid(),
                BTreeMap::from([("visible".into(), Value::Bool(visible))]),
                UpdateOptions::default(),
            ))
            .unwrap()
        };
        set_visible(false);
        let Some(Delta {
            reset: false,
            added,
            removed,
            ..
        }) = stream.try_next_event()
        else {
            panic!("expected cursor page refill")
        };
        assert_eq!(
            removed.iter().map(|r| r.row_uuid).collect::<Vec<_>>(),
            [all[1].row_uuid()]
        );
        assert_eq!(
            added.iter().map(|r| r.row_uuid()).collect::<Vec<_>>(),
            [all[3].row_uuid()]
        );
        set_visible(true);
    }
}

/// Alice subscribes after a task ranked 10. A new task ranked 11 enters
/// the page even though its ID sorts before the cursor's ID.
#[test]
fn cursor_subscription_rechecks_inserted_tasks_by_rank() {
    use jazz::db::SubscriptionEvent::Delta;

    let dir = tempfile::tempdir().unwrap();
    let db = open_file_db(dir.path(), &JazzSchema::new(&public_schema()).unwrap());
    insert_task(&db, row(2), "alice", 10, "cursor");
    let query = Query::from("tasks").order_by("rank", OrderDirection::Asc);
    let first = block_on(db.all(&db.prepare_query(&query).unwrap(), ReadOpts::default())).unwrap();
    let page = db
        .prepare_query(&query.after(cursor_fields(&first[0])).limit(2))
        .unwrap();
    let mut stream = block_on(db.subscribe(&page, ReadOpts::default())).unwrap();
    assert!(
        matches!(stream.try_next_event(), Some(Delta { reset: true, added, .. }) if added.is_empty())
    );

    insert_task(&db, row(1), "alice", 11, "next");
    let Some(Delta {
        reset: false,
        added,
        ..
    }) = stream.try_next_event()
    else {
        panic!("expected the newly inserted task to enter the cursor page");
    };
    assert_eq!(
        added.iter().map(|task| task.row_uuid()).collect::<Vec<_>>(),
        [row(1)]
    );
}

/// Alice sorts tasks by descending rank, breaking ties by ascending ID.
#[test]
fn cursor_pages_respect_an_explicit_id_direction() {
    use OrderDirection::{Asc, Desc};
    let dir = tempfile::tempdir().unwrap();
    let db = open_file_db(dir.path(), &JazzSchema::new(&public_schema()).unwrap());
    for (id, rank) in [(1, 9), (2, 7), (3, 9), (4, 9)] {
        insert_task(&db, row(id), "alice", rank, "task");
    }
    let query = Query::from("tasks")
        .order_by("rank", Desc)
        .order_by("id", Asc)
        .limit(2);
    let first = block_on(db.all(&db.prepare_query(&query).unwrap(), ReadOpts::default())).unwrap();
    let last = first.last().unwrap();
    let next = db
        .prepare_query(&query.clone().after(cursor_fields(last)))
        .unwrap();
    let page = block_on(db.all(&next, ReadOpts::default())).unwrap();
    assert_eq!(
        page.iter().map(|task| task.row_uuid()).collect::<Vec<_>>(),
        [row(4), row(2)]
    );
}

/// Alice resumes an indexed text list using a saved row. A missing projected
/// sort key is reported at cursor preparation.
#[test]
fn cursor_page_uses_the_stored_index_and_saved_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_file_db(dir.path(), &JazzSchema::new(&public_schema()).unwrap());
    for id in 1..=4 {
        insert_task(&db, row(id), "alice", 7, "tied");
    }
    let list = Query::from("tasks")
        .order_by("owner", OrderDirection::Asc)
        .order_by("rank", OrderDirection::Asc);
    let first = block_on(db.all(
        &db.prepare_query(&list.clone().limit(2)).unwrap(),
        ReadOpts::default(),
    ))
    .unwrap();
    let last = &first[1];
    block_on(db.delete("tasks", last.row_uuid(), Default::default())).unwrap();
    let mut fields = cursor_fields(last);
    let next = db
        .prepare_query(&list.clone().after(fields.clone()))
        .unwrap();
    fields.insert("rank".into(), Value::String("7".into()));
    assert!(
        db.prepare_query(&list.clone().after(fields.clone()))
            .unwrap_err()
            .to_string()
            .contains("wrong type")
    );
    let prepared = next;
    let (_, plan) = db.explain_query_plan(&prepared, None).unwrap();
    assert!(
        unhashed(&plan).contains("(owner,rank,id)>(?,?,?)"),
        "{plan}"
    );
    let rows = block_on(db.all(&prepared, ReadOpts::default())).unwrap();
    assert_eq!(
        rows.iter().map(|r| r.row_uuid()).collect::<Vec<_>>(),
        [row(3), row(4)]
    );
    let partial = block_on(db.all(
        &db.prepare_query(&list.clone().select(["title"])).unwrap(),
        ReadOpts::default(),
    ))
    .unwrap();
    assert!(
        db.prepare_query(&list.clone().after(cursor_fields(&partial[0])))
            .unwrap_err()
            .to_string()
            .contains("missing selected order column")
    );
    // Only (owner, rank) is indexed. Paging by rank alone still works.
    insert_task(&db, row(5), "bob", 6, "lower rank");
    insert_task(&db, row(6), "bob", 8, "higher rank");
    for (direction, expected) in [
        (OrderDirection::Asc, vec![row(3), row(4), row(6)]),
        (OrderDirection::Desc, vec![row(1), row(5)]),
    ] {
        let query = Query::from("tasks").order_by("rank", direction);
        let page = db
            .prepare_query(&query.clone().after(cursor_fields(last)))
            .unwrap();
        let rows = block_on(db.all(&page, ReadOpts::default())).unwrap();
        assert_eq!(
            rows.iter().map(|r| r.row_uuid()).collect::<Vec<_>>(),
            expected
        );
    }
}

/// Alice’s replica subscribes from a saved cursor. The server skips the cursor
/// row and enforces Alice’s read policy before applying the limit.
#[test]
fn cursor_page_syncs_only_the_next_visible_task() {
    let alice = AuthorSubject::for_test_bytes([1; 16]);
    let bob = AuthorSubject::for_test_bytes([2; 16]);
    let schema =
        common::compile_schema(
            &SchemaBuilder::new()
                .table(tasks_table().policies(common::read_and_allow_all_writes(
                    common::session_eq("owner", &["identity", "subject"]),
                )))
                .build(),
        );
    let config = |node, author| {
        DbConfig::new(
            schema.clone(),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author,
            },
        )
    };
    let server = block_on(Db::open_history_complete(config(0, AuthorSubject::SYSTEM))).unwrap();
    insert_task(&server, row(1), &alice.principal_parts().1, 0, "cursor");
    insert_task(
        &server,
        row(2),
        &bob.principal_parts().1,
        0,
        "private to Bob",
    );
    insert_task(
        &server,
        row(3),
        &alice.principal_parts().1,
        0,
        "next for Alice",
    );
    let client = block_on(Db::open(config(1, alice))).unwrap();
    let (client_side, server_side) = duplex_transport::duplex();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice).unwrap();
    let page = client
        .prepare_query(
            &Query::from("tasks")
                .limit(1)
                .after(BTreeMap::from([("id".into(), Value::Uuid(row(1).0))])),
        )
        .unwrap();
    let _stream = block_on(client.subscribe(&page, ReadOpts::default())).unwrap();
    for _ in 0..4 {
        block_on(client.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    block_on(client.tick()).unwrap();
    let local = client.prepare_query(&Query::from("tasks")).unwrap();
    let rows = block_on(client.all(
        &local,
        ReadOpts {
            tier: jazz::db::ReadTier::LocalOnly,
            ..ReadOpts::default()
        },
    ))
    .unwrap();
    assert_eq!(
        rows.iter().map(|row| row.row_uuid()).collect::<Vec<_>>(),
        [row(3)]
    );
}

/// Alice pages across an enum in declaration order. A descending text page
/// includes chunked text below an inline cursor, but the materialized text
/// of a chunked row cannot reconstruct its physical cursor.
#[test]
fn cursor_pages_follow_enum_and_chunked_text_order() {
    let schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("tasks")
                .column("label", ColumnType::Text)
                .column(
                    "priority",
                    ColumnType::Enum {
                        variants: vec!["urgent".into(), "later".into()],
                    },
                )
                .index_only(["label", "priority"])
                .policies(allow_all_policies()),
        )
        .build();
    let dir = tempfile::tempdir().unwrap();
    let db = open_file_db(dir.path(), &JazzSchema::new(&schema).unwrap());
    for (i, label) in ["x".repeat(100_000), "alpha".into(), "omega".into()]
        .into_iter()
        .enumerate()
    {
        let cells = BTreeMap::from([
            ("label".into(), Value::String(label)),
            (
                "priority".into(),
                Value::String(if i == 1 { "urgent" } else { "later" }.into()),
            ),
        ]);
        block_on(db.insert(
            "tasks",
            cells,
            InsertOptions {
                row_id: Some(row(i as u8 + 1)),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    for (key, direction, wanted) in [
        ("label", OrderDirection::Desc, [row(3), row(2), row(1)]),
        ("priority", OrderDirection::Asc, [row(2), row(1), row(3)]),
    ] {
        let query = Query::from("tasks").order_by(key, direction);
        let read = |q: &jazz::db::PreparedQuery| block_on(db.all(q, ReadOpts::default())).unwrap();
        let all = read(&db.prepare_query(&query).unwrap());
        assert_eq!(all.iter().map(|r| r.row_uuid()).collect::<Vec<_>>(), wanted);
        let next = db
            .prepare_query(&query.clone().after(cursor_fields(&all[1])))
            .unwrap();
        let (_, plan) = db.explain_query_plan(&next, None).unwrap();
        assert!(unhashed(&plan).contains(&format!("({key},id)")), "{plan}");
        assert_eq!(
            read(&next).iter().map(|r| r.row_uuid()).collect::<Vec<_>>(),
            wanted[2..]
        );
        if key == "label" {
            assert!(
                db.prepare_query(&query.clone().after(cursor_fields(&all[2])))
                    .unwrap_err()
                    .to_string()
                    .contains("chunked text")
            );
        }
    }
}

/// Alice sees each matching task once when multiple OR alternatives match it
/// and the ordered query has a page window.
#[test]
fn overlapping_ordered_filters_apply_the_page_window_once() {
    use jazz::query::{all_of, any_of, is_null};

    let dir = tempfile::tempdir().unwrap();
    let db = open_file_db(dir.path(), &JazzSchema::new(&public_schema()).unwrap());
    for id in 1..=3 {
        insert_task(&db, row(id), "alice", 1, "task");
    }
    let mut alternatives = vec![all_of([is_null(col("rank"))])];
    alternatives
        .extend((0..5).map(|_| all_of([eq(col("owner"), lit(Value::String("alice".into())))])));
    let query = Query::from("tasks")
        .filter(any_of(alternatives))
        .order_by("id", OrderDirection::Asc)
        .offset(1)
        .limit(2);
    let rows = block_on(db.all(&db.prepare_query(&query).unwrap(), ReadOpts::default())).unwrap();
    assert_eq!(
        rows.iter().map(|r| r.row_uuid()).collect::<Vec<_>>(),
        [row(2), row(3)]
    );
}

/// Alice resumes a TypeScript cursor on the Rust binding. The shared bytes
/// pin the request format and an older decoder must refuse the entire request.
#[test]
fn cursor_query_v1_uses_the_rust_planner() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/cursor_query_v1.json")).unwrap();
    let bytes = hex::decode(fixture["query_hex"].as_str().unwrap()).unwrap();
    assert!(postcard::take_from_bytes::<String>(&bytes).is_err());
    let schema = SchemaBuilder::new()
        .table(tasks_table().index_only(["rank"]))
        .build();
    let dir = tempfile::tempdir().unwrap();
    let db = open_file_db(dir.path(), &JazzSchema::new(&schema).unwrap());
    insert_task(&db, row(1), "alice", 7, "before");
    insert_task(&db, row(2), "alice", 7, "next");
    let page = db.prepare_client_query(&bytes).unwrap();
    let jazz_schema = JazzSchema::new(&schema).unwrap();
    let query = page.query();
    assert!(query.after.is_some() && query.filters.is_empty());
    for (q, key) in [
        (query.clone(), "query_hex"),
        (query.clone().limit(25), "limited_query_hex"),
    ] {
        let pinned = hex::decode(fixture[key].as_str().unwrap()).unwrap();
        assert_eq!(postcard::to_allocvec(&q).unwrap(), pinned);
        assert_eq!(postcard::from_bytes::<Query>(&pinned).unwrap(), q);
        let shape = q.validate(&jazz_schema).unwrap();
        if q.limit.is_none() {
            assert_eq!(
                hex::encode(shape.canonical_bytes()),
                fixture["shape_preimage_hex"].as_str().unwrap()
            );
        }
        shape.bind(BTreeMap::new()).unwrap();
        let mut later = q.clone();
        later
            .after
            .as_mut()
            .unwrap()
            .insert("id".into(), Value::Uuid(row(2).0));
        assert_ne!(
            shape.shape_id(),
            later.validate(&jazz_schema).unwrap().shape_id()
        );
        let mut first = q.clone();
        first.after = None;
        assert_ne!(
            shape.shape_id(),
            first.validate(&jazz_schema).unwrap().shape_id()
        );
    }

    let rows = block_on(db.all(&page, ReadOpts::default())).unwrap();
    assert_eq!(
        rows.iter().map(|r| r.row_uuid()).collect::<Vec<_>>(),
        [row(2)]
    );
}
