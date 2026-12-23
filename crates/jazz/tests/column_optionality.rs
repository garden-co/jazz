//! A migration that makes an optional column required (SPEC 10.11): stored rows
//! stay as they are, and every version that requires the column reads a stored
//! null as that version's null default.
//!
//! The differential tests compare each query shape with a store that holds
//! the defaults themselves, so a read that forgets the default, wherever it
//! does (a filter, an index, a wake, the rows a server sends), shows.

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

use crate::common::{allow_all_policies, allow_all_writes, compile_schema, exists, outer_eq};
use jazz::db::*;
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, LensOp, MigrationLens, TableLens};
use jazz::query::*;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, PolicyExpr, SchemaBuilder,
    TableSchemaBuilder,
};

const NULL: Value = Value::Nullable(None);

/// The columns the task app's migration makes required.
const CHANGED: [&str; 6] = ["priority", "status", "note", "code", "owner", "watchers"];

fn text(value: &str) -> Value {
    Value::String(value.into())
}

fn some(value: Value) -> Value {
    Value::Nullable(Some(Box::new(value)))
}

fn id(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

/// The user a null owner reads as.
const ANN: u8 = 40;

fn user(n: u8) -> Value {
    Value::Uuid(id(n).0)
}

fn null_default(column: &str) -> Value {
    match column {
        "priority" => Value::I32(3),
        "status" => text("paid"),
        "note" => text("n/a"),
        "owner" => user(ANN),
        "watchers" => Value::Array(vec![user(ANN)]),
        _ => text("none"),
    }
}

/// `tasks`, whose [`CHANGED`] columns are optional or required; `labels`,
/// joined to it by `code`; `users`, whom its `owner` and `watchers` reference;
/// and `secrets`, readable while a task of the same
/// title has the default priority.
fn task_app(optional: bool) -> JazzSchema {
    let tasks = TableSchemaBuilder::new("tasks")
        .column("title", ColumnType::Text)
        .column("priority", ColumnType::Integer)
        .column(
            "status",
            ColumnType::Enum {
                variants: vec!["open".into(), "paid".into(), "void".into()],
            },
        )
        .column("note", ColumnType::Text)
        .column("code", ColumnType::Text)
        .fk_column("owner", "users")
        .array_fk_column("watchers", "users");
    let mut schema = SchemaBuilder::new()
        .table(
            tasks
                .composite_index(["status", "priority"])
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("labels")
                .column("code", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("users")
                .column("name", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("secrets")
                .column("title", ColumnType::Text)
                .policies(allow_all_writes().with_select(exists(
                    "tasks",
                    vec![
                        outer_eq("title", "title"),
                        PolicyExpr::eq_literal("priority", jazz::tools::Value::Integer(3)),
                    ],
                ))),
        )
        .build();
    let tasks = schema
        .get_mut(&jazz::tools::TableName::from("tasks"))
        .unwrap();
    for column in &mut tasks.columns.columns {
        column.nullable = optional && CHANGED.contains(&column.name.as_str());
    }
    compile_schema(&schema)
}

fn table_lens(table: &str, ops: Vec<LensOp>) -> TableLens {
    TableLens {
        source_table: table.into(),
        target_table: table.into(),
        ops,
    }
}

fn require(column: &str, default: Value) -> LensOp {
    LensOp::RequireColumn {
        column: column.into(),
        default,
    }
}

/// The two versions of the task app, whose columns are optional and then
/// required, and the lens between them.
fn task_versions() -> (JazzSchema, JazzSchema, MigrationLens) {
    let (from, to) = (task_app(true), task_app(false));
    let ops = CHANGED
        .iter()
        .map(|column| require(column, null_default(column)))
        .collect();
    let lens = MigrationLens::new(
        from.version_id(),
        to.version_id(),
        vec![
            table_lens("tasks", ops),
            table_lens("labels", vec![]),
            table_lens("secrets", vec![]),
            table_lens("users", vec![]),
        ],
    )
    .unwrap();
    (from, to, lens)
}

fn config(schema: &JazzSchema, node: u8) -> DbConfig {
    config_as(schema, node, AuthorSubject::SYSTEM)
}

fn config_as(schema: &JazzSchema, node: u8, author: AuthorSubject) -> DbConfig {
    let node = NodeUuid::from_bytes([node; 16]);
    DbConfig::new(schema.clone(), DbIdentity { node, author })
}

/// `config` for `schema`, with the lenses into it when it is `to`.
fn version_config(
    schema: &JazzSchema,
    node: u8,
    (from, to, lens): &(JazzSchema, JazzSchema, MigrationLens),
) -> DbConfig {
    let config = config(schema, node);
    if schema.version_id() == to.version_id() {
        config.with_migrations(vec![from.clone()], vec![lens.clone()])
    } else {
        config
    }
}

fn open(config: DbConfig) -> Db {
    block_on(Db::open(config)).unwrap()
}

fn core(schema: &JazzSchema, node: u8) -> Db {
    let db = open(config(schema, node));
    block_on(db.set_authority()).unwrap();
    db
}

fn connect(client: &Db, server: &Db) -> Upstream {
    connect_as(client, server, AuthorSubject::SYSTEM)
}

fn connect_as(client: &Db, server: &Db, author: AuthorSubject) -> Upstream {
    let (up, down) = duplex();
    let link = block_on(client.connect_upstream(up));
    block_on(server.accept_subscriber(down, author)).unwrap();
    link
}

fn pump<'a>(server: &Db, clients: impl IntoIterator<Item = &'a Db> + Clone) {
    for _ in 0..6 {
        for client in clients.clone() {
            block_on(client.tick()).unwrap();
        }
        block_on(server.tick()).unwrap();
    }
    for client in clients {
        block_on(client.tick()).unwrap();
    }
}

fn cells(cells: &[(&str, Value)]) -> BTreeMap<String, Value> {
    cells
        .iter()
        .map(|(column, value)| ((*column).to_owned(), value.clone()))
        .collect()
}

fn insert(db: &Db, table: &str, n: u8, row: &[(&str, Value)]) {
    let options = InsertOptions {
        row_id: Some(id(n)),
        ..Default::default()
    };
    block_on(db.insert(table, cells(row), options)).unwrap();
}

fn update(db: &Db, table: &str, n: u8, patch: &[(&str, Value)]) -> Result<(), String> {
    block_on(db.update(table, id(n), cells(patch), Default::default()))
        .map(|_| ())
        .map_err(|error| error.message)
}

fn show(row: &CurrentRow) -> String {
    row.cells()
        .map(|(column, value)| format!("{column}={value:?}"))
        .collect::<Vec<_>>()
        .join(" ")
}

fn read_at(db: &Db, query: &Query, as_of: Option<u64>) -> Result<Vec<String>, String> {
    let prepared = db.prepare_query(query).map_err(|error| error.message)?;
    let options = ReadOpts {
        tier: ReadTier::LocalOnly,
        as_of: as_of.map(AsOf::Time),
        ..Default::default()
    };
    block_on(db.all(&prepared, options))
        .map(|rows| rows.iter().map(show).collect())
        .map_err(|error| error.message)
}

fn read(db: &Db, query: &Query) -> Vec<String> {
    read_at(db, query, None).unwrap()
}

/// A live query, with the rows its events so far leave.
struct Live {
    stream: SubscriptionStream,
    rows: Vec<SubscriptionOutputRow>,
}

impl Live {
    fn open(db: &Db, query: &Query) -> Self {
        let prepared = db.prepare_query(query).unwrap();
        Self {
            stream: block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap(),
            rows: Vec::new(),
        }
    }

    fn rows(&mut self) -> Vec<String> {
        while let Some(event) = self.stream.try_next_event() {
            let SubscriptionEvent::Delta {
                reset,
                added,
                updated,
                removed,
                ..
            } = event
            else {
                continue;
            };
            if reset {
                self.rows.clear();
            }
            self.rows.retain(|row| {
                !removed.iter().any(|gone| gone.row_uuid == row.row_uuid())
                    && !updated.iter().any(|new| new.row_uuid() == row.row_uuid())
            });
            let mut placed: Vec<_> = added.into_iter().chain(updated).collect();
            placed.sort_by_key(|row| row.index);
            for row in placed {
                self.rows.insert(row.index.min(self.rows.len()), row);
            }
        }
        self.rows.iter().map(|row| show(&row.row)).collect()
    }
}

/// Every query shape that reads one of the changed columns.
fn shapes() -> Vec<(&'static str, Query)> {
    let tasks = || Query::from("tasks");
    let asc = OrderDirection::Asc;
    let int = |n| lit(Value::I32(n));
    let paid = || eq(col("status"), lit(text("paid")));
    vec![
        ("every row", tasks()),
        ("int = default", tasks().filter(eq(col("priority"), int(3)))),
        ("int = other", tasks().filter(eq(col("priority"), int(5)))),
        (
            "int != default",
            tasks().filter(ne(col("priority"), int(3))),
        ),
        ("int > 2", tasks().filter(gt(col("priority"), int(2)))),
        (
            "int in a list",
            tasks().filter(in_list(col("priority"), [int(3), int(9)])),
        ),
        ("enum = default", tasks().filter(paid())),
        (
            "text = default",
            tasks().filter(eq(col("note"), lit(text("n/a")))),
        ),
        (
            "two columns",
            tasks().filter(paid()).filter(eq(col("priority"), int(3))),
        ),
        ("ordered by int", tasks().order_by("priority", asc)),
        (
            "page ordered by enum",
            tasks().order_by("status", asc).limit(2),
        ),
        (
            "ordered by a column not selected",
            tasks().select(["title"]).order_by("priority", asc),
        ),
        (
            "page by both columns of an index",
            tasks().filter(paid()).order_by("priority", asc).limit(3),
        ),
        ("sum", tasks().sum("priority")),
        ("least enum", tasks().min("status")),
        (
            "grouped by int",
            tasks()
                .aggregate([Aggregate::count()])
                .group_by("priority")
                .order_by("priority", asc),
        ),
        (
            "grouped by enum",
            tasks()
                .aggregate([Aggregate::count()])
                .group_by("status")
                .order_by("status", asc),
        ),
        (
            "joined",
            Query::from("labels").join_via_column("tasks", "code", "code", []),
        ),
        (
            "included children",
            Query::from("labels")
                .array_subquery(ArraySubquery::new("tasks", "tasks", "code", "code")),
        ),
        (
            "flat join",
            Query::from("labels").flat_join("tasks", "labels.code", "tasks.code"),
        ),
        ("policy", Query::from("secrets")),
        (
            "reference = default",
            tasks().filter(eq(col("owner"), lit(user(ANN)))),
        ),
        (
            "included parent",
            tasks().array_subquery(ArraySubquery::new("o", "users", "id", "owner")),
        ),
        (
            "included parent, required",
            tasks().array_subquery(
                ArraySubquery::new("o", "users", "id", "owner")
                    .requirement(ArraySubqueryRequirement::AtLeastOne),
            ),
        ),
        (
            "included by an array of references",
            tasks().array_subquery(ArraySubquery::new("ws", "users", "id", "watchers")),
        ),
        (
            "children of a reference",
            Query::from("users").array_subquery(ArraySubquery::new("ts", "tasks", "owner", "id")),
        ),
        (
            "joined by a reference",
            Query::from("users").join_via("tasks", "owner", []),
        ),
        (
            "array contains",
            tasks().filter(contains(col("watchers"), lit(user(ANN)))),
        ),
    ]
}

/// A write to `tasks`; `None` is a null, or the default where the store's
/// columns are required.
enum Write {
    Insert(u8, Vec<(&'static str, Option<Value>)>),
    Update(u8, Vec<(&'static str, Option<Value>)>),
    Delete(u8),
    /// Give a user this name, or delete them.
    User(u8, Option<&'static str>),
}

impl Write {
    fn apply(&self, db: &Db, optional: bool) {
        let row = |row: &[(&'static str, Option<Value>)]| -> Vec<(&str, Value)> {
            row.iter()
                .map(|(column, value)| {
                    let value = match value {
                        None if optional => NULL,
                        None => null_default(column),
                        Some(value) if optional && CHANGED.contains(column) => some(value.clone()),
                        Some(value) => value.clone(),
                    };
                    (*column, value)
                })
                .collect()
        };
        match self {
            Self::Insert(n, cells) => insert(db, "tasks", *n, &row(cells)),
            Self::Update(n, cells) => update(db, "tasks", *n, &row(cells)).unwrap(),
            Self::Delete(n) => {
                block_on(db.delete("tasks", id(*n), Default::default())).unwrap();
            }
            Self::User(n, Some(name)) => {
                let name = cells(&[("name", text(name))]);
                block_on(db.upsert("users", id(*n), name, Default::default())).unwrap();
            }
            Self::User(n, None) => {
                block_on(db.delete("users", id(*n), Default::default())).unwrap();
            }
        }
    }
}

fn writes() -> Vec<Write> {
    let row = |title,
               priority: Option<i32>,
               status: Option<&str>,
               note: Option<&str>,
               code: Option<&str>| {
        vec![
            ("title", Some(text(title))),
            ("priority", priority.map(Value::I32)),
            ("status", status.map(text)),
            ("note", note.map(text)),
            ("code", code.map(text)),
            ("owner", code.map(|_| user(41))),
            ("watchers", code.map(|_| Value::Array(vec![user(41)]))),
        ]
    };
    let int = |n| Some(Value::I32(n));
    vec![
        Write::User(41, Some("bob")),
        // Its owner reads as a user who doesn't exist yet.
        Write::Insert(1, row("a", None, None, None, None)),
        Write::User(ANN, Some("ann")),
        Write::Insert(2, row("b", Some(5), Some("open"), Some("x"), Some("red"))),
        Write::Insert(3, row("c", Some(1), Some("void"), None, None)),
        Write::Update(2, vec![("priority", None)]),
        Write::Update(2, vec![("status", None), ("code", None)]),
        Write::Update(2, vec![("owner", None), ("watchers", None)]),
        Write::User(ANN, Some("anna")),
        Write::Update(1, vec![("owner", Some(user(41)))]),
        Write::User(ANN, None),
        Write::User(41, None),
        Write::Update(1, vec![("priority", int(9))]),
        Write::Update(1, vec![("priority", None), ("note", Some(text("y")))]),
        Write::Update(3, vec![("title", Some(text("c2")))]),
        Write::Delete(2),
        Write::Delete(3),
    ]
}

fn seed(db: &Db) {
    for (n, code) in [(20, "none"), (21, "red")] {
        insert(db, "labels", n, &[("code", text(code))]);
    }
    for (n, title) in [(30, "a"), (31, "b"), (32, "c")] {
        insert(db, "secrets", n, &[("title", text(title))]);
    }
}

/// Alice's app has optional columns and writes nulls. Bob's app is one
/// client per query shape, holding only that live query, so it has only the
/// rows the server chose for it. After each write his rows must be those of a
/// reference store of his version, given the default wherever alice wrote null
/// (or the null, when his columns are optional too).
///
/// ```text
/// alice (optional) ──null──▶ server ──rows of one query──▶ bob ×28
///        └──────── the same write, by value ─────────▶ reference
/// ```
///
/// Bob is a signed-in user, so the rows he gets are also those his version's
/// permissions allow: the server runs with the permissions of that version.
fn matches_reference(bob_optional: bool) {
    let bob_user = AuthorSubject::for_test_bytes([9; 16]);
    let versions = task_versions();
    let (from, to, lens) = &versions;
    let server = if bob_optional {
        let server = core(from, 0);
        block_on(server.admit_schema_with_lenses(to.clone(), std::slice::from_ref(lens))).unwrap();
        server
    } else {
        let server = open(version_config(to, 0, &versions));
        block_on(server.set_authority()).unwrap();
        server
    };
    let schema = task_app(bob_optional);
    let reference_server = core(&schema, 1);
    let reference = open(config_as(&schema, 9, bob_user));
    let _reference_link = connect_as(&reference, &reference_server, bob_user);
    let shapes = shapes();
    let bobs: Vec<Db> = (0..shapes.len())
        .map(|n| {
            let config = config_as(&schema, 10 + n as u8, bob_user);
            open(if bob_optional {
                config
            } else {
                config.with_migrations(vec![from.clone()], vec![lens.clone()])
            })
        })
        .collect();
    let mut links: Vec<_> = bobs
        .iter()
        .map(|bob| connect_as(bob, &server, bob_user))
        .collect();
    let mut live: Vec<_> = shapes
        .iter()
        .zip(&bobs)
        .map(|((_, query), bob)| (Live::open(bob, query), Live::open(&reference, query)))
        .collect();
    pump(&server, &bobs);
    let alice = open(version_config(&task_app(true), 2, &versions));
    links.push(connect(&alice, &server));
    let everyone: Vec<&Db> = bobs.iter().chain([&alice]).collect();
    seed(&alice);
    seed(&reference_server);
    let mut wrong = Vec::new();
    for (n, write) in writes().iter().enumerate() {
        write.apply(&alice, true);
        write.apply(&reference_server, bob_optional);
        pump(&reference_server, [&reference]);
        pump(&server, everyone.iter().copied());
        for (((shape, query), bob), (live, expected)) in shapes.iter().zip(&bobs).zip(&mut live) {
            let (live, expected) = (live.rows(), expected.rows());
            let once = read(bob, query);
            let once_expected = read(&reference, query);
            if live != expected {
                wrong.push(format!(
                    "write {n}, live, {shape}:\n  got  {live:?}\n  want {expected:?}"
                ));
            }
            if once != once_expected {
                wrong.push(format!(
                    "write {n}, once, {shape}:\n  got  {once:?}\n  want {once_expected:?}"
                ));
            }
        }
    }
    // Row 1 has the default priority, or a null, and the others are gone.
    let allowed = usize::from(!bob_optional);
    assert_eq!(read(&reference, &Query::from("secrets")).len(), allowed);
    assert!(
        wrong.is_empty(),
        "{} differ:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(12)].join("\n")
    );
}

/// The new version reads alice's nulls as the default in every query shape,
/// live and once.
#[test]
fn required_version_reads_older_nulls_as_the_default() {
    matches_reference(false);
}

/// The version whose column is optional goes on reading null as null.
#[test]
fn optional_version_reads_nulls_as_null() {
    matches_reference(true);
}

fn millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// A store reopened under the version that requires the columns reads
/// history, and every shape as of each past moment, with the defaults.
#[test]
fn history_and_time_travel_read_the_default() {
    let directory = tempfile::tempdir().unwrap();
    let versions = task_versions();
    let (from, to, lens) = &versions;
    let path = directory.path().join("core.sqlite");
    let at = |schema: &JazzSchema| {
        let db = block_on(Db::open_at(
            version_config(schema, 0, &versions),
            &path,
            FileOptions::default(),
        ))
        .unwrap();
        block_on(db.set_authority()).unwrap();
        db
    };
    let db = at(from);
    block_on(db.admit_schema_with_lenses(to.clone(), std::slice::from_ref(lens))).unwrap();
    drop(db);
    let reference = core(to, 1);
    let mut moments = Vec::new();
    let db = at(from);
    seed(&db);
    seed(&reference);
    for write in writes() {
        write.apply(&db, true);
        write.apply(&reference, false);
        std::thread::sleep(Duration::from_millis(4));
        moments.push(millis());
        std::thread::sleep(Duration::from_millis(4));
    }
    drop(db);
    let db = at(to);
    for (shape, query) in shapes() {
        for moment in std::iter::once(None).chain(moments.iter().copied().map(Some)) {
            assert_eq!(
                read_at(&db, &query, moment).unwrap(),
                read_at(&reference, &query, moment).unwrap(),
                "{shape} at {moment:?}"
            );
        }
    }
    let history = Query::from("history.tasks")
        .filter(eq(col("id"), lit(Value::Uuid(id(1).0))))
        .order_by("$acceptedAt", OrderDirection::Asc)
        .select(["title", "priority", "status", "note"]);
    let filtered = history
        .clone()
        .filter(eq(col("priority"), lit(Value::I32(3))));
    for query in [history, filtered] {
        let rows = read(&db, &query);
        assert!(!rows.is_empty());
        assert_eq!(rows, read(&reference, &query));
    }
}

// The rest use one table, `t(title, n)`.

/// `t` with an integer column `name`, and `extra` to make versions distinct.
fn small(name: &str, optional: bool, extra: bool) -> JazzSchema {
    let mut table = TableSchemaBuilder::new("t").column("title", ColumnType::Text);
    table = if optional {
        table.nullable_column(name, ColumnType::Integer)
    } else {
        table.column(name, ColumnType::Integer)
    };
    if extra {
        table = table.nullable_column("extra", ColumnType::Text);
    }
    compile_schema(
        &SchemaBuilder::new()
            .table(
                table
                    .composite_index([name, "title"])
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn small_lens(from: &JazzSchema, to: &JazzSchema, ops: Vec<LensOp>) -> MigrationLens {
    MigrationLens::new(
        from.version_id(),
        to.version_id(),
        vec![table_lens("t", ops)],
    )
    .unwrap()
}

/// A server that admitted `schemas` in order, and a client of each.
struct Lineage {
    schemas: Vec<JazzSchema>,
    lenses: Vec<MigrationLens>,
    server: Db,
    clients: Vec<Db>,
    links: Vec<Upstream>,
    _live: Vec<SubscriptionStream>,
}

impl Lineage {
    fn open(schemas: Vec<JazzSchema>, ops: Vec<Vec<LensOp>>) -> Self {
        let lenses: Vec<_> = schemas
            .windows(2)
            .zip(ops)
            .map(|(pair, ops)| small_lens(&pair[0], &pair[1], ops))
            .collect();
        let server = core(&schemas[0], 0);
        for (schema, lens) in schemas[1..].iter().zip(&lenses) {
            block_on(server.admit_schema_with_lenses(schema.clone(), std::slice::from_ref(lens)))
                .unwrap();
        }
        let mut lineage = Self {
            schemas,
            lenses,
            server,
            clients: Vec::new(),
            links: Vec::new(),
            _live: Vec::new(),
        };
        for version in 0..lineage.schemas.len() {
            let client = open(
                config(&lineage.schemas[version], version as u8 + 1).with_migrations(
                    lineage.schemas[..version].to_vec(),
                    lineage.lenses[..version].to_vec(),
                ),
            );
            lineage.links.push(connect(&client, &lineage.server));
            let prepared = client.prepare_query(&Query::from("t")).unwrap();
            lineage
                ._live
                .push(block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap());
            lineage.clients.push(client);
        }
        lineage.sync();
        lineage
    }

    fn sync(&self) {
        pump(&self.server, &self.clients);
    }

    /// Column `column` of each row by title, as client `version` reads it.
    fn reads(&self, version: usize, column: &str) -> Vec<Value> {
        column_of(&self.clients[version], column)
    }
}

fn column_of(db: &Db, column: &str) -> Vec<Value> {
    let query = Query::from("t").order_by("title", OrderDirection::Asc);
    let prepared = db.prepare_query(&query).unwrap();
    let options = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..Default::default()
    };
    block_on(db.all(&prepared, options))
        .unwrap()
        .iter()
        .map(|row| {
            row.cells()
                .find(|(name, _)| *name == column)
                .and_then(|(_, value)| value.cloned())
                .unwrap()
        })
        .collect()
}

/// Editing another column of a row keeps its null; writing the default keeps
/// the default, for every version; and a required column refuses null.
#[test]
fn writes_of_a_required_version_keep_a_null_until_they_set_the_column() {
    let lineage = Lineage::open(
        vec![small("n", true, false), small("n", false, false)],
        vec![vec![require("n", Value::I32(3))]],
    );
    let [alice, bob] = &lineage.clients[..] else {
        unreachable!()
    };
    insert(alice, "t", 1, &[("title", text("a")), ("n", NULL)]);
    lineage.sync();
    assert_eq!(lineage.reads(1, "n"), [Value::I32(3)]);

    update(bob, "t", 1, &[("title", text("a2"))]).unwrap();
    lineage.sync();
    assert_eq!(lineage.reads(0, "n"), [NULL]);

    assert!(update(bob, "t", 1, &[("n", NULL)]).is_err());
    update(bob, "t", 1, &[("n", Value::I32(3))]).unwrap();
    lineage.sync();
    assert_eq!(lineage.reads(0, "n"), [some(Value::I32(3))]);
    assert_eq!(lineage.reads(1, "n"), [Value::I32(3)]);
}

/// Moving a row to another branch writes no column, so it keeps a null.
#[test]
fn a_moved_row_keeps_its_null() {
    let schema = |optional| {
        let table = TableSchemaBuilder::new("t").column("space", ColumnType::Text);
        let table = if optional {
            table.nullable_column("n", ColumnType::Integer)
        } else {
            table.column("n", ColumnType::Integer)
        };
        compile_schema(
            &SchemaBuilder::new()
                .table(table.branch_by("space").policies(allow_all_policies()))
                .build(),
        )
    };
    let (from, to) = (schema(true), schema(false));
    let db = core(&from, 0);
    let lens = small_lens(&from, &to, vec![require("n", Value::I32(3))]);
    block_on(db.admit_schema_with_lenses(to.clone(), &[lens])).unwrap();
    let new = block_on(db.register_schema_view(to)).unwrap();
    let space = |name| BranchSelector::new([("space", text(name))]);
    let read = |db: &Db, name| {
        let prepared = db.prepare_query(&Query::from("t").select(["n"])).unwrap();
        let on = ReadOpts::default().branch_view(space(name), None);
        let rows = block_on(db.all(&prepared, on)).unwrap();
        rows.iter().map(show).collect::<Vec<_>>()
    };
    let options = InsertOptions {
        row_id: Some(id(1)),
        target: ExactWriteTarget::Branch(space("a")),
        ..Default::default()
    };
    block_on(db.insert("t", cells(&[("n", NULL)]), options)).unwrap();
    // To a branch without the row, and back over the tombstone it left.
    for (source, destination) in [("a", "b"), ("b", "a")] {
        let tx = block_on(new.mergeable_tx()).unwrap();
        block_on(tx.move_between_branches("t", space(source), space(destination), id(1))).unwrap();
        block_on(tx.commit()).unwrap();
        assert_eq!(read(&new, destination), ["n=Some(I32(3))"]);
        assert_eq!(read(&db, destination), ["n=Some(Nullable(None))"]);
        assert!(read(&db, source).is_empty());
    }
}

/// A version that requires the column can't create a row without it, though
/// the store would hold the null.
#[test]
fn a_new_row_of_a_required_version_needs_the_column() {
    let lineage = Lineage::open(
        vec![small("n", true, false), small("m", false, false)],
        vec![vec![
            LensOp::RenameColumn {
                from: "n".into(),
                to: "m".into(),
            },
            require("m", Value::I32(3)),
        ]],
    );
    let [alice, bob] = &lineage.clients[..] else {
        unreachable!()
    };
    let options = |n| InsertOptions {
        row_id: Some(id(n)),
        ..Default::default()
    };
    let title = || cells(&[("title", text("x"))]);
    let refused = |result: Result<(), Error>| {
        let error = result.unwrap_err().message;
        assert!(
            error.contains("missing required field `m` in `t`"),
            "{error}"
        );
    };
    let create = |db: &Db, n| block_on(db.insert("t", title(), options(n))).map(drop);
    let upsert =
        |db: &Db, n| block_on(db.upsert("t", id(n), title(), Default::default())).map(drop);
    let restore =
        |db: &Db, n| block_on(db.restore("t", id(n), Some(title()), Default::default())).map(drop);

    refused(create(bob, 1));
    refused(upsert(bob, 1));
    let view = lineage
        .server
        .register_schema_view(lineage.schemas[1].clone());
    refused(create(&block_on(view).unwrap(), 1));
    // The optional version may, and the row arrives with its null.
    create(alice, 1).unwrap();
    lineage.sync();
    assert_eq!(lineage.reads(1, "m"), [Value::I32(3)]);
    // An upsert of a row that exists is an edit, which keeps the null.
    upsert(bob, 1).unwrap();
    lineage.sync();
    assert_eq!(lineage.reads(0, "n"), [NULL]);

    block_on(bob.delete("t", id(1), Default::default())).unwrap();
    refused(restore(bob, 1));
    lineage.sync();
    restore(alice, 1).unwrap();
    lineage.sync();
    assert_eq!(lineage.reads(0, "n"), [NULL]);
    assert_eq!(lineage.reads(1, "m"), [Value::I32(3)]);

    // An upsert in the transaction that deleted the row creates it again.
    let tx = block_on(bob.mergeable_tx()).unwrap();
    block_on(tx.delete("t", id(1), Default::default())).unwrap();
    refused(block_on(tx.upsert("t", id(1), title(), Default::default())).map(drop));
}

/// Writes both versions made offline read alike once synced.
///
/// ```text
/// alice (optional)  ──╳  row 2 = null, row 1 = null ──▶ server
/// bob   (required)  ──╳  row 3 = 8 ────────────────────▶ server
/// ```
#[test]
fn offline_writes_of_both_versions_meet() {
    let mut lineage = Lineage::open(
        vec![small("n", true, false), small("n", false, false)],
        vec![vec![require("n", Value::I32(3))]],
    );
    insert(
        &lineage.clients[0],
        "t",
        1,
        &[("title", text("a")), ("n", some(Value::I32(7)))],
    );
    lineage.sync();
    lineage.links.clear();
    let [alice, bob] = &lineage.clients[..] else {
        unreachable!()
    };
    insert(alice, "t", 2, &[("title", text("b")), ("n", NULL)]);
    update(alice, "t", 1, &[("n", NULL)]).unwrap();
    insert(bob, "t", 3, &[("title", text("c")), ("n", Value::I32(8))]);
    lineage.links = lineage
        .clients
        .iter()
        .map(|client| connect(client, &lineage.server))
        .collect();
    lineage.sync();
    assert_eq!(lineage.reads(0, "n"), [NULL, NULL, some(Value::I32(8))]);
    assert_eq!(
        lineage.reads(1, "n"),
        [Value::I32(3), Value::I32(3), Value::I32(8)]
    );
}

/// A version that only goes on requiring the column reads by its source's
/// default.
#[test]
fn a_later_version_inherits_the_default() {
    let lineage = Lineage::open(
        vec![
            small("n", true, false),
            small("n", false, false),
            small("n", false, true),
        ],
        vec![
            vec![require("n", Value::I32(3))],
            vec![LensOp::AddColumn {
                column: "extra".into(),
                default: NULL,
            }],
        ],
    );
    insert(
        &lineage.clients[0],
        "t",
        1,
        &[("title", text("a")), ("n", NULL)],
    );
    lineage.sync();
    assert_eq!(lineage.reads(0, "n"), [NULL]);
    assert_eq!(lineage.reads(1, "n"), [Value::I32(3)]);
    assert_eq!(lineage.reads(2, "n"), [Value::I32(3)]);
}

/// One migration may rename the column and make it required.
#[test]
fn a_column_can_be_renamed_as_it_becomes_required() {
    let lineage = Lineage::open(
        vec![small("n", true, false), small("rank", false, false)],
        vec![vec![
            LensOp::RenameColumn {
                from: "n".into(),
                to: "rank".into(),
            },
            require("rank", Value::I32(3)),
        ]],
    );
    insert(
        &lineage.clients[0],
        "t",
        1,
        &[("title", text("a")), ("n", NULL)],
    );
    lineage.sync();
    assert_eq!(lineage.reads(1, "rank"), [Value::I32(3)]);
    assert_eq!(lineage.reads(0, "n"), [NULL]);
}

fn admit(from: &JazzSchema, to: &JazzSchema, ops: Vec<LensOp>) -> Result<(), String> {
    let db = core(from, 0);
    block_on(db.admit_schema_with_lenses(to.clone(), &[small_lens(from, to, ops)]))
        .map(|_| ())
        .map_err(|error| error.message)
}

/// A migration that makes a column required without a default, or with
/// one the column can't hold, is refused, naming the column.
#[test]
fn a_default_must_be_a_value_of_the_column() {
    let (optional, required) = (small("n", true, false), small("n", false, false));
    let error = admit(&optional, &required, vec![]).unwrap_err();
    assert!(error.contains('n'), "{error}");
    for default in [NULL, text("three"), Value::Bool(true)] {
        let error = admit(&optional, &required, vec![require("n", default)]).unwrap_err();
        assert!(error.contains("t.n"), "{error}");
    }
    // The wrong direction.
    admit(&required, &optional, vec![require("n", Value::I32(1))]).unwrap_err();
}

/// Two lenses into one version must agree on what it reads a null as.
///
/// ```text
/// v1 (n optional) ──3──▶ v2 (n required) ──▶ v3 (n required)
///        └─────────────────5, refused────────▲
/// ```
#[test]
fn a_versions_default_cannot_change() {
    let schemas = [
        small("n", true, false),
        small("n", false, false),
        small("n", false, true),
    ];
    let db = core(&schemas[0], 0);
    let ops = |default| vec![require("n", Value::I32(default))];
    block_on(db.admit_schema_with_lenses(
        schemas[1].clone(),
        &[small_lens(&schemas[0], &schemas[1], ops(3))],
    ))
    .unwrap();
    let both = |default| {
        let add = LensOp::AddColumn {
            column: "extra".into(),
            default: NULL,
        };
        let mut direct = ops(default);
        direct.push(add.clone());
        block_on(db.admit_schema_with_lenses(
            schemas[2].clone(),
            &[
                small_lens(&schemas[1], &schemas[2], vec![add]),
                small_lens(&schemas[0], &schemas[2], direct),
            ],
        ))
    };
    let error = both(5).unwrap_err().message;
    assert!(error.contains("another default"), "{error}");
    // The refused migration left nothing behind.
    both(3).unwrap();
}

/// A client whose app bundle has another default than its server doesn't
/// quietly miss rows: its remote reads fail and say why.
#[test]
fn a_client_with_another_default_than_its_server_is_refused() {
    let lineage = Lineage::open(
        vec![small("n", true, false), small("n", false, false)],
        vec![vec![require("n", Value::I32(3))]],
    );
    let [optional, required] = &lineage.schemas[..] else {
        unreachable!()
    };
    insert(
        &lineage.clients[0],
        "t",
        1,
        &[("title", text("a")), ("n", NULL)],
    );
    lineage.sync();
    let read = |default: i32, node| {
        let lens = small_lens(optional, required, vec![require("n", Value::I32(default))]);
        let client = open(
            config(required, node).with_migrations(vec![optional.clone()], vec![lens.clone()]),
        );
        let _link = connect(&client, &lineage.server);
        let query = postcard::to_allocvec(&Query::from("t")).unwrap();
        let mut read = std::pin::pin!(client.all_serialized_query(
            &query,
            ReadOpts::for_read_tier(ReadTier::Remote),
            None,
            None,
            None,
        ));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..20 {
            if let std::task::Poll::Ready(result) = read.as_mut().poll(&mut context) {
                return result
                    .map(|result| match result {
                        SerializedReadResult::Rows(rows) => rows.len(),
                        _ => panic!("a read of one table answers rows"),
                    })
                    .map_err(|error| error.message);
            }
            pump(&lineage.server, [&client]);
        }
        panic!("the read never settled");
    };
    assert_eq!(read(3, 8), Ok(1));
    let error = read(5, 9).unwrap_err();
    assert!(
        error.contains("as 5, and can't read it as another default, 3"),
        "{error}"
    );
}

/// A merging column can't become required.
#[test]
fn a_merging_column_cannot_become_required() {
    let build = |change: &dyn Fn(ColumnDescriptor) -> ColumnDescriptor, optional: bool| {
        let mut n = change(ColumnDescriptor::new("n", ColumnType::Integer));
        n.nullable = optional;
        let table = jazz::tools::TableSchema::with_policies(
            jazz::tools::RowDescriptor::new(vec![
                ColumnDescriptor::new("title", ColumnType::Text),
                n,
            ]),
            allow_all_policies(),
        );
        compile_schema(&[("t".into(), table)].into_iter().collect())
    };
    let counter = |column: ColumnDescriptor| column.merge_strategy(ColumnMergeStrategy::Counter);
    let error = admit(
        &small("n", true, false),
        &build(&counter, false),
        vec![require("n", Value::I32(0))],
    )
    .unwrap_err();
    assert!(error.contains("merging column"), "{error}");
}

/// A column that a version reads nulls of by a default can't become a counter
/// in a later one: an update adds to the stored value, and a null has none.
#[test]
fn a_column_read_by_a_default_cannot_become_a_counter() {
    let n = ColumnDescriptor::new("n", ColumnType::Integer)
        .merge_strategy(ColumnMergeStrategy::Counter);
    let table = jazz::tools::TableSchema::with_policies(
        jazz::tools::RowDescriptor::new(vec![ColumnDescriptor::new("title", ColumnType::Text), n]),
        allow_all_policies(),
    );
    let counter = compile_schema(&[("t".into(), table)].into_iter().collect());
    let (optional, required) = (small("n", true, false), small("n", false, false));
    let db = core(&optional, 0);
    let admit = |from: &JazzSchema, to: &JazzSchema, ops| {
        let lens = small_lens(from, to, ops);
        block_on(db.admit_schema_with_lenses(to.clone(), &[lens]))
    };
    admit(&optional, &required, vec![require("n", Value::I32(3))]).unwrap();
    let error = admit(&required, &counter, vec![]).unwrap_err().message;
    assert!(error.contains("merge strategy on t.n"), "{error}");
}

/// A store opened again reads by the same default, and finds rows by it
/// through an index.
#[test]
fn a_reopened_store_seeks_by_the_default() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("core.sqlite");
    let (from, to) = (small("n", true, false), small("n", false, false));
    let lens = small_lens(&from, &to, vec![require("n", Value::I32(3))]);
    let versions = (from.clone(), to.clone(), lens.clone());
    let at = |schema: &JazzSchema| {
        let config = version_config(schema, 0, &versions);
        let db = block_on(Db::open_at(config, &path, FileOptions::default())).unwrap();
        block_on(db.set_authority()).unwrap();
        db
    };
    let db = at(&from);
    block_on(db.admit_schema_with_lenses(to.clone(), &[lens])).unwrap();
    for n in 1..=100 {
        let value = if n == 50 {
            NULL
        } else {
            some(Value::I32(100 + i32::from(n)))
        };
        insert(&db, "t", n, &[("title", text("x")), ("n", value)]);
    }
    drop(db);
    let db = at(&to);
    let query = Query::from("t").filter(eq(col("n"), lit(Value::I32(3))));
    assert_eq!(read(&db, &query).len(), 1);
    let prepared = db.prepare_query(&query).unwrap();
    let (_, plan) = block_on(db.explain_query_plan(&prepared, None)).unwrap();
    assert!(plan.contains("SEARCH") && plan.contains("INDEX"), "{plan}");
}

/// A single-column index serves the version that requires the column too,
/// for filters and for order, also when it is declared after the migration.
#[test]
fn a_single_column_index_finds_and_orders_by_the_default() {
    let app = |optional: bool, indexed: bool| {
        let table = TableSchemaBuilder::new("t").column("title", ColumnType::Text);
        let table = if optional {
            table.nullable_column("n", ColumnType::Integer)
        } else {
            table.column("n", ColumnType::Integer)
        };
        let indexed: &[&str] = if indexed { &["n"] } else { &[] };
        compile_schema(
            &SchemaBuilder::new()
                .table(
                    table
                        .index_only(indexed.iter().copied())
                        .policies(allow_all_policies()),
                )
                .build(),
        )
    };
    for indexed_before in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("core.sqlite");
        let (from, to) = (app(true, indexed_before), app(false, indexed_before));
        let lens = small_lens(&from, &to, vec![require("n", Value::I32(3))]);
        let versions = (from.clone(), to.clone(), lens.clone());
        let db = block_on(Db::open_at(config(&from, 0), &path, FileOptions::default())).unwrap();
        block_on(db.set_authority()).unwrap();
        block_on(db.admit_schema_with_lenses(to, &[lens])).unwrap();
        for (n, value) in [
            (1, some(Value::I32(5))),
            (2, NULL),
            (3, some(Value::I32(1))),
        ] {
            insert(&db, "t", n, &[("title", text("x")), ("n", value)]);
        }
        drop(db);
        let config = version_config(&app(false, true), 0, &versions);
        let db = block_on(Db::open_at(config, &path, FileOptions::default())).unwrap();
        let plan = |query: &Query| {
            let prepared = db.prepare_query(query).unwrap();
            block_on(db.explain_query_plan(&prepared, None)).unwrap().1
        };
        let equal = Query::from("t").filter(eq(col("n"), lit(Value::I32(3))));
        assert_eq!(read(&db, &equal).len(), 1);
        assert!(plan(&equal).contains("SEARCH"), "{}", plan(&equal));
        let ordered = Query::from("t").order_by("n", OrderDirection::Asc).limit(2);
        let rows = read(&db, &ordered);
        assert!(
            rows[0].contains("I32(1)") && rows[1].contains("I32(3)"),
            "{rows:?}"
        );
        assert!(
            !plan(&ordered).contains("TEMP B-TREE"),
            "{}",
            plan(&ordered)
        );
    }
}

/// Permissions inherited through a reference made required follow the default
/// row: nobody gets in while it doesn't exist, and then whoever may read it.
#[test]
fn permissions_are_inherited_from_the_default_row() {
    let app = |optional: bool| {
        let docs = TableSchemaBuilder::new("t").column("title", ColumnType::Text);
        let docs = if optional {
            docs.nullable_fk_column("owner", "users")
        } else {
            docs.fk_column("owner", "users")
        };
        let inherits = PolicyExpr::inherits(jazz::tools::Operation::Select, "owner");
        let ann = PolicyExpr::eq_literal("name", jazz::tools::Value::Text("ann".into()));
        compile_schema(
            &SchemaBuilder::new()
                .table(docs.policies(allow_all_writes().with_select(inherits)))
                .table(
                    TableSchemaBuilder::new("users")
                        .column("name", ColumnType::Text)
                        .policies(allow_all_writes().with_select(ann)),
                )
                .build(),
        )
    };
    let (from, to) = (app(true), app(false));
    let lens = MigrationLens::new(
        from.version_id(),
        to.version_id(),
        vec![
            table_lens("t", vec![require("owner", user(ANN))]),
            table_lens("users", vec![]),
        ],
    )
    .unwrap();
    let versions = (from.clone(), to.clone(), lens.clone());
    let server = open(version_config(&to, 0, &versions));
    block_on(server.set_authority()).unwrap();
    let alice = open(config(&from, 1));
    let bob_user = AuthorSubject::for_test_bytes([9; 16]);
    let bob = open(config_as(&to, 2, bob_user).with_migrations(vec![from], vec![lens]));
    let _links = (
        connect(&alice, &server),
        connect_as(&bob, &server, bob_user),
    );
    let mut live = Live::open(&bob, &Query::from("t"));
    let mut seen = |write: &dyn Fn()| {
        write();
        pump(&server, [&alice, &bob]);
        let rows = live.rows();
        assert_eq!(rows, read(&bob, &Query::from("t")));
        rows.len()
    };
    let name = |name: &str| {
        let cells = cells(&[("name", text(name))]);
        block_on(server.upsert("users", id(ANN), cells, Default::default())).unwrap();
    };
    let doc = || insert(&alice, "t", 1, &[("title", text("a")), ("owner", NULL)]);
    assert_eq!(seen(&doc), 0, "the default row doesn't exist");
    assert_eq!(seen(&|| name("ann")), 1);
    assert_eq!(seen(&|| name("bob")), 0, "bob may no longer read it");
    assert_eq!(seen(&|| name("ann")), 1);
}

/// Renumbering an enum's tags (a version that lists its variants in another
/// order becomes current) keeps its default the same variant, and the index
/// that finds it.
#[test]
fn an_enum_default_survives_renumbered_tags() {
    let app = |optional: bool, variants: &[&str]| {
        let ty = ColumnType::Enum {
            variants: variants.iter().map(|name| (*name).to_owned()).collect(),
        };
        let table = TableSchemaBuilder::new("t").column("title", ColumnType::Text);
        let table = if optional {
            table.nullable_column("n", ty)
        } else {
            table.column("n", ty)
        };
        compile_schema(
            &SchemaBuilder::new()
                .table(
                    table
                        .composite_index(["n", "title"])
                        .policies(allow_all_policies()),
                )
                .build(),
        )
    };
    let from = app(true, &["todo", "doing", "done"]);
    let to = app(false, &["done", "doing", "todo"]);
    let lens = small_lens(&from, &to, vec![require("n", text("todo"))]);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("core.sqlite");
    let db = block_on(Db::open_at(config(&from, 0), &path, FileOptions::default())).unwrap();
    block_on(db.set_authority()).unwrap();
    for (n, value) in [(1, NULL), (2, some(text("done"))), (3, NULL)] {
        insert(&db, "t", n, &[("title", text("x")), ("n", value)]);
    }
    let db = crate::common::reinstall(db, &path, config(&to, 0), vec![lens]);
    let is = |variant| Query::from("t").filter(eq(col("n"), lit(text(variant))));
    assert_eq!(read(&db, &is("todo")).len(), 2);
    assert_eq!(read(&db, &is("done")).len(), 1);
    assert_eq!(read(&db, &is("doing")).len(), 0);
    let prepared = db.prepare_query(&is("todo")).unwrap();
    let (_, plan) = block_on(db.explain_query_plan(&prepared, None)).unwrap();
    assert!(plan.contains("SEARCH"), "{plan}");
}

/// A link that negotiates `features`.
struct Pipe {
    features: jazz::wire::WireFeatures,
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        let mut joiner = FrameJoiner::default();
        for frame in encode_frames_for_peer(message, self.features)? {
            if let Some(message) = joiner.push(&frame)? {
                self.out.borrow_mut().push_back(message);
            }
        }
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        self.features
    }
}

/// A client whose Jazz lacks null defaults isn't told of a version that reads
/// by them, which it would read wrongly, and goes on syncing its own.
#[test]
fn an_older_jazz_is_not_told_of_a_version_it_would_misread() {
    let (from, to) = (small("n", true, false), small("n", false, false));
    let lens = small_lens(&from, &to, vec![require("n", Value::I32(3))]);
    let server = core(&from, 0);
    block_on(server.admit_schema_with_lenses(to.clone(), &[lens])).unwrap();
    let current = jazz::wire::current_wire_features();
    let older = current & !jazz::wire::FEATURE_NULL_DEFAULTS;
    assert_ne!(current, older);
    for (node, features) in [(1, older), (2, current)] {
        let client = open(config(&from, node));
        let (up, down) = (Rc::default(), Rc::default());
        let pipe = |out: &Rc<_>, inbound: &Rc<_>| Pipe {
            features,
            out: Rc::clone(out),
            inbound: Rc::clone(inbound),
        };
        let _link = block_on(client.connect_upstream(Box::new(pipe(&up, &down))));
        block_on(server.accept_subscriber(Box::new(pipe(&down, &up)), AuthorSubject::SYSTEM))
            .unwrap();
        let mut live = Live::open(&client, &Query::from("t"));
        insert(&client, "t", node, &[("title", text("a")), ("n", NULL)]);
        pump(&server, [&client]);
        assert_eq!(live.rows().len(), usize::from(node));
        assert_eq!(
            block_on(client.register_schema_view(to.clone())).is_ok(),
            features == current
        );
    }
}

/// Connect a persistent client at `path` with a Jazz of `features`, and
/// follow `t`.
fn connect_with(client: &Db, server: &Db, features: jazz::wire::WireFeatures) -> Upstream {
    let (up, down) = (Rc::default(), Rc::default());
    let pipe = |out: &Rc<_>, inbound: &Rc<_>| Pipe {
        features,
        out: Rc::clone(out),
        inbound: Rc::clone(inbound),
    };
    let link = block_on(client.connect_upstream(Box::new(pipe(&up, &down))));
    block_on(server.accept_subscriber(Box::new(pipe(&down, &up)), AuthorSubject::SYSTEM)).unwrap();
    link
}

fn older_features() -> jazz::wire::WireFeatures {
    jazz::wire::current_wire_features() & !jazz::wire::FEATURE_NULL_DEFAULTS
}

fn open_file(config: DbConfig, path: &Path) -> Db {
    block_on(Db::open_at(config, path, FileOptions::default())).unwrap()
}

/// `t(title, n)` and columns `z...`; `sharded` routes `t` by `n`.
fn wide(optional: bool, extra: &[&str], sharded: bool) -> JazzSchema {
    let mut t = TableSchemaBuilder::new("t").column("title", ColumnType::Text);
    t = if optional {
        t.nullable_fk_column("n", "users")
    } else {
        t.fk_column("n", "users")
    };
    for column in extra {
        t = t.nullable_column(column, ColumnType::Text);
    }
    let mut users = TableSchemaBuilder::new("users").column("name", ColumnType::Text);
    if sharded {
        t = t.routed_by("n");
        users = users.root();
    }
    compile_schema(
        &SchemaBuilder::new()
            .table(t.policies(allow_all_policies()))
            .table(users.policies(allow_all_policies()))
            .build(),
    )
}

fn wide_lens(from: &JazzSchema, to: &JazzSchema, ops: Vec<LensOp>) -> MigrationLens {
    let lenses = vec![table_lens("t", ops), table_lens("users", vec![])];
    MigrationLens::new(from.version_id(), to.version_id(), lenses).unwrap()
}

fn add(column: &str) -> LensOp {
    LensOp::AddColumn {
        column: column.into(),
        default: NULL,
    }
}

/// A client whose Jazz lacks null defaults keeps the values of columns added
/// with or after a required one, and has them once its Jazz and its app are
/// updated, before it connects again. Saving a whole row then loses nothing.
#[test]
fn an_older_jazz_keeps_the_columns_of_versions_it_is_not_told_of() {
    let extras: [&[&[&str]]; 4] = [
        &[&["z"]],
        &[&[], &["z"]],
        &[&["y"], &["y", "z"]],
        &[&["z"], &["y"], &["y", "z"]],
    ];
    for (case, sharded) in extras.iter().flat_map(|case| [(case, false), (case, true)]) {
        let mut schemas = vec![wide(true, &[], false)];
        let mut lenses = Vec::new();
        let mut before: &[&str] = &[];
        for (at, extra) in case.iter().enumerate() {
            let next = wide(false, extra, sharded);
            let mut ops: Vec<_> = extra
                .iter()
                .filter(|column| !before.contains(column))
                .map(|column| add(column))
                .collect();
            ops.extend(before.iter().filter(|c| !extra.contains(c)).map(|column| {
                LensOp::DropColumn {
                    column: (*column).into(),
                    backwards_default: NULL,
                }
            }));
            if at == 0 {
                ops.push(require("n", user(ANN)));
            }
            lenses.push(wide_lens(schemas.last().unwrap(), &next, ops));
            schemas.push(next);
            before = extra;
        }
        let (first, last) = (schemas[0].clone(), schemas.last().unwrap().clone());
        let server = core(&first, 0);
        for (schema, lens) in schemas[1..].iter().zip(&lenses) {
            block_on(server.admit_schema_with_lenses(schema.clone(), std::slice::from_ref(lens)))
                .unwrap();
        }
        let updated = |node| {
            config(&last, node)
                .with_migrations(schemas[..schemas.len() - 1].to_vec(), lenses.clone())
        };
        let writer = open(updated(1));
        let _writer_link = connect(&writer, &server);
        let values = [
            ("title", text("new")),
            ("n", user(5)),
            ("z", some(text("real"))),
        ];
        insert(&writer, "t", 1, &values);
        pump(&server, [&writer]);

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("device.sqlite");
        let device = open_file(config(&first, 2), &path);
        let link = connect_with(&device, &server, older_features());
        let mut live = Live::open(&device, &Query::from("t"));
        insert(&device, "t", 2, &[("title", text("old")), ("n", NULL)]);
        pump(&server, [&device, &writer]);
        assert_eq!(live.rows().len(), 2);
        assert_eq!(column_of(&device, "n"), [some(user(5)), NULL]);
        drop((live, link, device));

        let device = open_file(updated(2), &path);
        let label = format!("{case:?} sharded={sharded}");
        assert_eq!(
            column_of(&device, "z"),
            [some(text("real")), NULL],
            "{label}"
        );
        assert_eq!(column_of(&device, "n"), [user(5), user(ANN)], "{label}");
        let _link = connect(&device, &server);
        let mut live = Live::open(&device, &Query::from("t"));
        pump(&server, [&device, &writer]);
        assert_eq!(live.rows().len(), 2);
        assert_eq!(
            column_of(&device, "z"),
            [some(text("real")), NULL],
            "{label}"
        );
        let whole = [
            ("title", text("saved")),
            ("n", column_of(&device, "n")[0].clone()),
            ("z", column_of(&device, "z")[0].clone()),
        ];
        update(&device, "t", 1, &whole).unwrap();
        pump(&server, [&device, &writer]);
        let mut fresh = Live::open(&writer, &Query::from("t"));
        pump(&server, [&writer]);
        assert_eq!(fresh.rows().len(), 2);
        assert_eq!(
            column_of(&writer, "z"),
            [NULL, some(text("real"))],
            "{label}"
        );
        assert_eq!(column_of(&writer, "title"), [text("old"), text("saved")]);
    }
}

/// A server on the last of `versions`, reached one `ops` at a time.
struct Deployed {
    schemas: Vec<JazzSchema>,
    lenses: Vec<MigrationLens>,
    server: Db,
}

impl Deployed {
    fn new(schemas: Vec<JazzSchema>, ops: Vec<Vec<LensOp>>) -> Self {
        let lenses: Vec<_> = schemas
            .windows(2)
            .zip(ops)
            .map(|(pair, ops)| wide_lens(&pair[0], &pair[1], ops))
            .collect();
        let server = core(&schemas[0], 0);
        for (schema, lens) in schemas[1..].iter().zip(&lenses) {
            block_on(server.admit_schema_with_lenses(schema.clone(), std::slice::from_ref(lens)))
                .unwrap();
        }
        Self {
            schemas,
            lenses,
            server,
        }
    }

    fn first(&self, node: u8) -> DbConfig {
        config(&self.schemas[0], node)
    }

    fn last(&self, node: u8) -> DbConfig {
        let (last, before) = self.schemas.split_last().unwrap();
        config(last, node).with_migrations(before.to_vec(), self.lenses.clone())
    }
}

/// The same behind a relay whose Jazz is as old, which keeps the values for
/// its clients, whichever of the two is updated first.
#[test]
fn an_older_relay_passes_the_columns_on() {
    for relay_first in [true, false] {
        let app = Deployed::new(
            vec![wide(true, &[], false), wide(false, &["z"], false)],
            vec![vec![add("z"), require("n", user(ANN))]],
        );
        let writer = open(app.last(1));
        let _writer_link = connect(&writer, &app.server);
        let mut follows = Live::open(&writer, &Query::from("t"));
        let values = [
            ("title", text("a")),
            ("n", user(5)),
            ("z", some(text("real"))),
        ];
        insert(&writer, "t", 1, &values);
        pump(&app.server, [&writer]);

        let directory = tempfile::tempdir().unwrap();
        let relay_path = directory.path().join("relay.sqlite");
        let path = directory.path().join("device.sqlite");
        let settle = |relay: &Db, device: &Db| {
            for _ in 0..4 {
                pump(relay, [device]);
                pump(&app.server, [relay, &writer]);
            }
            pump(relay, [device]);
        };
        // Which of the relay and the device are updated, step by step. A pair
        // speaks what the older of the two does.
        let mut count = 1;
        for (relay_new, device_new) in [(false, false), (relay_first, !relay_first), (true, true)] {
            let of = |is_new: bool| match is_new {
                true => jazz::wire::current_wire_features(),
                false => older_features(),
            };
            let config = |is_new: bool, node| match is_new {
                true => app.last(node),
                false => app.first(node),
            };
            let relay = open_file(config(relay_new, 3), &relay_path);
            let device = open_file(config(device_new, 2), &path);
            let label = format!("relay {relay_new}, device {device_new}");
            let real = some(text("real"));
            if device_new {
                assert_eq!(column_of(&device, "z")[0], real, "{label}, offline");
            }
            let _links = (
                connect_with(&relay, &app.server, of(relay_new)),
                connect_with(&device, &relay, of(relay_new && device_new)),
            );
            let mut live = Live::open(&device, &Query::from("t"));
            settle(&relay, &device);
            // An older relay takes no writes made through a version it can't
            // be told of.
            if relay_new || !device_new {
                count += 1;
                let n = if device_new { user(6) } else { NULL };
                let own = [("title", text(&format!("b{count}"))), ("n", n)];
                insert(&device, "t", count, &own);
                update(&device, "t", 1, &[("title", text(&format!("a{count}")))]).unwrap();
                settle(&relay, &device);
            }
            assert_eq!(live.rows().len(), usize::from(count), "{label}");
            if device_new {
                assert_eq!(column_of(&device, "z")[0], real, "{label}");
            }
            assert_eq!(follows.rows().len(), usize::from(count), "{label}");
            assert_eq!(column_of(&writer, "z")[0], real, "{label}");
        }
    }
}

/// Renamed, copied and dropped columns of a version an older Jazz isn't told
/// of are kept as well.
#[test]
fn an_older_jazz_keeps_renamed_and_copied_columns() {
    let table = |optional: bool, names: [&str; 2], extra: &[&str]| {
        let mut t = TableSchemaBuilder::new("t").column(names[0], ColumnType::Text);
        t = if optional {
            t.nullable_column(names[1], ColumnType::Integer)
        } else {
            t.column(names[1], ColumnType::Integer)
        };
        for column in extra {
            t = t.nullable_column(column, ColumnType::Text);
        }
        compile_schema(
            &SchemaBuilder::new()
                .table(t.policies(allow_all_policies()))
                .build(),
        )
    };
    let from = {
        let mut schema = table(true, ["title", "n"], &["note"]);
        schema = schema.without_permissions();
        schema
    };
    let to = table(false, ["name", "size"], &["copy", "z"]);
    let lens = small_lens(
        &from,
        &to,
        vec![
            LensOp::RenameColumn {
                from: "title".into(),
                to: "name".into(),
            },
            LensOp::RenameColumn {
                from: "n".into(),
                to: "size".into(),
            },
            require("size", Value::I32(3)),
            LensOp::CopyColumn {
                from: "note".into(),
                to: "copy".into(),
            },
            LensOp::DropColumn {
                column: "note".into(),
                backwards_default: some(text("gone")),
            },
            add("z"),
        ],
    );
    let server = core(&table(true, ["title", "n"], &["note"]), 0);
    block_on(server.admit_schema_with_lenses(to.clone(), std::slice::from_ref(&lens))).unwrap();
    let updated = |node| config(&to, node).with_migrations(vec![from.clone()], vec![lens.clone()]);
    let writer = open(updated(1));
    let _writer_link = connect(&writer, &server);
    let values = [
        ("name", text("a new")),
        ("size", Value::I32(5)),
        ("copy", some(text("c"))),
        ("z", some(text("real"))),
    ];
    insert(&writer, "t", 1, &values);
    pump(&server, [&writer]);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("device.sqlite");
    let device = open_file(config(&from, 2), &path);
    let link = connect_with(&device, &server, older_features());
    let mut live = Live::open(&device, &Query::from("t"));
    let old = [
        ("title", text("b old")),
        ("n", NULL),
        ("note", some(text("x"))),
    ];
    insert(&device, "t", 2, &old);
    pump(&server, [&device, &writer]);
    assert_eq!(live.rows().len(), 2);
    assert_eq!(
        column_of(&device, "note"),
        [some(text("gone")), some(text("x"))]
    );
    drop((live, link, device));
    let device = open_file(updated(2), &path);
    let mut follows = Live::open(&writer, &Query::from("t"));
    pump(&server, [&writer]);
    assert_eq!(follows.rows().len(), 2);
    let expected = read(&writer, &Query::from("t"));
    assert!(
        expected[1].contains("\"x\"") && expected[0].contains("real"),
        "{expected:?}"
    );
    assert_eq!(read(&device, &Query::from("t")), expected);
    let _link = connect(&device, &server);
    let mut live = Live::open(&device, &Query::from("t"));
    pump(&server, [&device]);
    assert_eq!(live.rows(), expected);
}

/// The server judges an older client's reads and writes by its own rules,
/// with a null read as the default, whatever versions it told the client of.
#[test]
fn an_older_jazz_is_judged_by_the_rules_of_the_required_column() {
    let app = |optional: bool, extra: bool, ruled: bool| {
        let mut t = TableSchemaBuilder::new("t").column("title", ColumnType::Text);
        t = if optional {
            t.nullable_column("n", ColumnType::Integer)
        } else {
            t.column("n", ColumnType::Integer)
        };
        if extra {
            t = t.nullable_column("z", ColumnType::Text);
        }
        let rule = || PolicyExpr::eq_literal("n", jazz::tools::Value::Integer(3));
        let policies = if ruled {
            jazz::tools::TablePolicies::new()
                .with_select(rule())
                .with_insert(rule())
                .with_update(Some(rule()), rule())
                .with_delete(rule())
        } else {
            allow_all_policies()
        };
        compile_schema(&SchemaBuilder::new().table(t.policies(policies)).build())
    };
    for extra in [false, true] {
        let (from, to) = (app(true, false, false), app(false, extra, true));
        let mut ops = vec![require("n", Value::I32(3))];
        ops.extend(extra.then(|| add("z")));
        let versions = (from.clone(), to.clone(), small_lens(&from, &to, ops));
        let server = open(version_config(&to, 0, &versions));
        block_on(server.set_authority()).unwrap();
        for (n, value) in [(1, 3), (2, 5)] {
            insert(
                &server,
                "t",
                n,
                &[("title", text("s")), ("n", Value::I32(value))],
            );
        }
        let bob = AuthorSubject::for_test_bytes([9; 16]);
        let device = open(config_as(&from, 2, bob));
        let (up, down) = (Rc::default(), Rc::default());
        let pipe = |out: &Rc<_>, inbound: &Rc<_>| Pipe {
            features: older_features(),
            out: Rc::clone(out),
            inbound: Rc::clone(inbound),
        };
        let _link = block_on(device.connect_upstream(Box::new(pipe(&up, &down))));
        block_on(server.accept_subscriber(Box::new(pipe(&down, &up)), bob)).unwrap();
        let mut live = Live::open(&device, &Query::from("t"));
        pump(&server, [&device]);
        assert_eq!(live.rows().len(), 1, "only the row with the default");
        insert(&device, "t", 3, &[("title", text("null")), ("n", NULL)]);
        insert(
            &device,
            "t",
            4,
            &[("title", text("five")), ("n", some(Value::I32(5)))],
        );
        pump(&server, [&device]);
        assert_eq!(live.rows().len(), 2, "the server refused the 5");
        assert_eq!(column_of(&server, "n").len(), 3);
        assert!(update(&device, "t", 3, &[("n", some(Value::I32(5)))]).is_ok());
        pump(&server, [&device]);
        assert_eq!(column_of(&device, "n"), [NULL, some(Value::I32(3))]);
    }
}

/// The default is recorded as pinned here, in a table made with the first
/// one. The store stays in storage format 1, so an earlier Jazz opens it.
#[test]
fn a_default_is_recorded_without_a_new_storage_format() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("core.sqlite");
    let (from, to) = (small("n", true, false), small("n", false, false));
    let db = block_on(Db::open_at(config(&from, 0), &path, FileOptions::default())).unwrap();
    block_on(db.set_authority()).unwrap();
    assert_eq!(null_default_tables(&path), Vec::<String>::new());
    let lens = small_lens(&from, &to, vec![require("n", Value::I32(3))]);
    block_on(db.admit_schema_with_lenses(to.clone(), &[lens])).unwrap();
    drop(db);
    assert_eq!(
        null_default_tables(&path),
        [
            "CREATE TABLE _jazz_null_defaults (tbl TEXT NOT NULL, col TEXT NOT NULL, \
             since BLOB NOT NULL, dflt NOT NULL, PRIMARY KEY (tbl, col, since)) WITHOUT ROWID"
        ]
    );
    let file = rusqlite::Connection::open(&path).unwrap();
    let recorded: (String, String, Vec<u8>, i64) = file
        .query_row(
            "SELECT tbl, col, since, dflt FROM _jazz_null_defaults",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    let since = to.version_id().as_bytes().to_vec();
    assert_eq!(recorded, ("t".into(), "n~6e0658".into(), since, 3));
    let format: i64 = file
        .query_row("SELECT version FROM _jazz_format", [], |row| row.get(0))
        .unwrap();
    assert_eq!(format, 1);
}

fn null_default_tables(path: &Path) -> Vec<String> {
    rusqlite::Connection::open(path)
        .unwrap()
        .prepare("SELECT sql FROM sqlite_schema WHERE name = '_jazz_null_defaults'")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}
