//! A migration that makes an optional column required, or a required column
//! optional (SPEC 10.11): stored rows stay as they are, and every version that
//! requires the column reads a stored null as that version's null default.
//!
//! The differential tests compare each query shape with a store that holds
//! the defaults themselves, so a read that forgets the default, wherever it
//! does (a filter, an index, a wake, the rows a server sends), shows.

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Duration;

use base64::Engine as _;
use sha2::{Digest as _, Sha256};

use crate::common::{allow_all_policies, allow_all_writes, compile_schema, exists, outer_eq};
use jazz::db::*;
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{LensOp, MigrationLens, TableLens};
use jazz::query::*;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, PolicyExpr, SchemaBuilder,
    TableSchemaBuilder,
};

const NULL: Value = Value::Nullable(None);

/// The columns whose optionality the task app's migration changes.
const CHANGED: [&str; 4] = ["priority", "status", "note", "code"];

fn text(value: &str) -> Value {
    Value::String(value.into())
}

fn some(value: Value) -> Value {
    Value::Nullable(Some(Box::new(value)))
}

fn id(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn null_default(column: &str) -> Value {
    match column {
        "priority" => Value::I32(3),
        "status" => text("paid"),
        "note" => text("n/a"),
        _ => text("none"),
    }
}

/// `tasks`, whose [`CHANGED`] columns are optional or required; `labels`,
/// joined to it by `code`; and `secrets`, readable while a task of the same
/// title has the default priority.
fn task_app(optional: bool) -> JazzSchema {
    let mut tasks = TableSchemaBuilder::new("tasks").column("title", ColumnType::Text);
    for column in CHANGED {
        let ty = match column {
            "priority" => ColumnType::Integer,
            "status" => ColumnType::Enum {
                variants: vec!["open".into(), "paid".into(), "void".into()],
            },
            _ => ColumnType::Text,
        };
        tasks = if optional {
            tasks.nullable_column(column, ty)
        } else {
            tasks.column(column, ty)
        };
    }
    compile_schema(
        &SchemaBuilder::new()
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
            .build(),
    )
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

fn relax(column: &str, backwards_default: Value) -> LensOp {
    LensOp::RelaxColumn {
        column: column.into(),
        backwards_default,
    }
}

/// The two versions of the task app and the lens between them, starting from
/// the one whose columns are optional or from the other.
fn task_versions(optional_first: bool) -> (JazzSchema, JazzSchema, MigrationLens) {
    let (from, to) = (task_app(optional_first), task_app(!optional_first));
    let ops = CHANGED
        .iter()
        .map(|column| {
            if optional_first {
                require(column, null_default(column))
            } else {
                relax(column, null_default(column))
            }
        })
        .collect();
    let lens = MigrationLens::new(
        from.version_id(),
        to.version_id(),
        vec![
            table_lens("tasks", ops),
            table_lens("labels", vec![]),
            table_lens("secrets", vec![]),
        ],
    )
    .unwrap();
    (from, to, lens)
}

fn config(schema: &JazzSchema, node: u8) -> DbConfig {
    DbConfig::new(
        schema.clone(),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )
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
    let (up, down) = duplex();
    let link = block_on(client.connect_upstream(up));
    block_on(server.accept_subscriber(down, AuthorSubject::SYSTEM)).unwrap();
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
    ]
}

/// A write to `tasks`; `None` is a null, or the default where the store's
/// columns are required.
enum Write {
    Insert(u8, Vec<(&'static str, Option<Value>)>),
    Update(u8, Vec<(&'static str, Option<Value>)>),
    Delete(u8),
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
        ]
    };
    let int = |n| Some(Value::I32(n));
    vec![
        Write::Insert(1, row("a", None, None, None, None)),
        Write::Insert(2, row("b", Some(5), Some("open"), Some("x"), Some("red"))),
        Write::Insert(3, row("c", Some(1), Some("void"), None, None)),
        Write::Update(2, vec![("priority", None)]),
        Write::Update(2, vec![("status", None), ("code", None)]),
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
/// alice (optional) ──null──▶ server ──rows of one query──▶ bob ×21
///        └──────── the same write, by value ─────────▶ reference
/// ```
fn matches_reference(optional_first: bool, bob_optional: bool, admit_late: bool) {
    let versions = task_versions(optional_first);
    let (from, to, lens) = &versions;
    let server = core(from, 0);
    let admit = || {
        block_on(server.admit_schema_with_lenses(to.clone(), std::slice::from_ref(lens))).unwrap()
    };
    if !admit_late {
        admit();
    }
    let schema = task_app(bob_optional);
    let reference = core(&schema, 1);
    let shapes = shapes();
    let bobs: Vec<Db> = (0..shapes.len())
        .map(|n| open(version_config(&schema, 10 + n as u8, &versions)))
        .collect();
    let mut links: Vec<_> = bobs.iter().map(|bob| connect(bob, &server)).collect();
    let mut live: Vec<_> = shapes
        .iter()
        .zip(&bobs)
        .map(|((_, query), bob)| (Live::open(bob, query), Live::open(&reference, query)))
        .collect();
    pump(&server, &bobs);
    if admit_late {
        // Bob's live queries of the first version are open as the second
        // comes, and nulls with it.
        admit();
    }
    let alice = open(version_config(&task_app(true), 2, &versions));
    links.push(connect(&alice, &server));
    let everyone: Vec<&Db> = bobs.iter().chain([&alice]).collect();
    seed(&alice);
    seed(&reference);
    let mut wrong = Vec::new();
    for (n, write) in writes().iter().enumerate() {
        write.apply(&alice, true);
        write.apply(&reference, bob_optional);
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
    assert!(
        wrong.is_empty(),
        "{} differ:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(12)].join("\n")
    );
}

/// After optional→required, the new version reads alice's nulls as the
/// default in every query shape, live and once.
#[test]
fn required_version_reads_older_nulls_as_the_default() {
    matches_reference(true, false, false);
}

/// After required→optional, the older version reads newer nulls as the
/// backwards default in every query shape.
#[test]
fn older_required_version_reads_newer_nulls_as_the_backwards_default() {
    matches_reference(false, false, false);
}

/// The same for live queries bob's older version opened before the server
/// admitted the version that can write nulls.
#[test]
fn queries_open_before_the_column_became_optional_read_the_backwards_default() {
    matches_reference(false, false, true);
}

/// Versions whose column is optional go on reading null as null, whichever
/// version came first.
#[test]
fn optional_versions_read_nulls_as_null() {
    std::thread::scope(|scope| {
        scope.spawn(|| matches_reference(true, true, false));
        scope.spawn(|| matches_reference(false, true, false));
    });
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
    for optional_first in [true, false] {
        let versions = task_versions(optional_first);
        let (from, to, lens) = &versions;
        let (optional, required) = (task_app(true), task_app(false));
        let path = directory.path().join(format!("{optional_first}.sqlite"));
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
        let reference = core(&required, 1);
        let mut moments = Vec::new();
        let db = at(&optional);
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
        let db = at(&required);
        for (shape, query) in shapes() {
            for moment in std::iter::once(None).chain(moments.iter().copied().map(Some)) {
                assert_eq!(
                    read_at(&db, &query, moment).unwrap(),
                    read_at(&reference, &query, moment).unwrap(),
                    "{shape} at {moment:?}, optional first: {optional_first}"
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

/// Each version that requires the column keeps its own default as the column
/// goes back and forth, and a version that only goes on requiring it inherits
/// its source's.
#[test]
fn repeated_changes_keep_each_versions_default() {
    let distinct = |name: &str, optional, column: &str| {
        let mut table = TableSchemaBuilder::new("t").column("title", ColumnType::Text);
        table = if optional {
            table.nullable_column(name, ColumnType::Integer)
        } else {
            table.column(name, ColumnType::Integer)
        };
        compile_schema(
            &SchemaBuilder::new()
                .table(
                    table
                        .nullable_column(column, ColumnType::Text)
                        .policies(allow_all_policies()),
                )
                .build(),
        )
    };
    let swap = |drop: &str, add: &str| {
        [
            LensOp::DropColumn {
                column: drop.into(),
                backwards_default: NULL,
            },
            LensOp::AddColumn {
                column: add.into(),
                default: NULL,
            },
        ]
    };
    let mut to_optional = vec![relax("n", Value::I32(3))];
    to_optional.extend(swap("b", "c"));
    let mut to_required = vec![require("n", Value::I32(7))];
    to_required.extend(swap("c", "d"));
    let lineage = Lineage::open(
        vec![
            small("n", true, false),
            small("n", false, false),
            distinct("n", false, "b"),
            distinct("n", true, "c"),
            distinct("n", false, "d"),
        ],
        vec![
            vec![require("n", Value::I32(3))],
            vec![LensOp::AddColumn {
                column: "b".into(),
                default: NULL,
            }],
            to_optional,
            to_required,
        ],
    );
    insert(
        &lineage.clients[0],
        "t",
        1,
        &[("title", text("a")), ("n", NULL)],
    );
    insert(
        &lineage.clients[3],
        "t",
        2,
        &[("title", text("b")), ("n", NULL), ("c", NULL)],
    );
    lineage.sync();
    assert_eq!(lineage.reads(0, "n"), [NULL, NULL]);
    assert_eq!(lineage.reads(1, "n"), [Value::I32(3), Value::I32(3)]);
    assert_eq!(lineage.reads(2, "n"), [Value::I32(3), Value::I32(3)]);
    assert_eq!(lineage.reads(3, "n"), [NULL, NULL]);
    assert_eq!(lineage.reads(4, "n"), [Value::I32(7), Value::I32(7)]);
}

/// Every earlier version that requires the column reads by the backwards
/// default, not only the one the migration starts from.
#[test]
fn a_backwards_default_reaches_every_earlier_version() {
    let lineage = Lineage::open(
        vec![
            small("n", false, false),
            small("n", false, true),
            small("n", true, true),
        ],
        vec![
            vec![LensOp::AddColumn {
                column: "extra".into(),
                default: NULL,
            }],
            vec![relax("n", Value::I32(5))],
        ],
    );
    insert(
        &lineage.clients[2],
        "t",
        1,
        &[("title", text("a")), ("n", NULL), ("extra", NULL)],
    );
    lineage.sync();
    assert_eq!(lineage.reads(0, "n"), [Value::I32(5)]);
    assert_eq!(lineage.reads(1, "n"), [Value::I32(5)]);
    assert_eq!(lineage.reads(2, "n"), [NULL]);
}

/// One migration may rename the column and change its optionality.
#[test]
fn a_column_can_be_renamed_as_its_optionality_changes() {
    for optional_first in [true, false] {
        let change = if optional_first {
            require("rank", Value::I32(3))
        } else {
            relax("rank", Value::I32(3))
        };
        let lineage = Lineage::open(
            vec![
                small("n", optional_first, false),
                small("rank", !optional_first, false),
            ],
            vec![vec![
                LensOp::RenameColumn {
                    from: "n".into(),
                    to: "rank".into(),
                },
                change,
            ]],
        );
        let (optional, name) = if optional_first {
            (0, "n")
        } else {
            (1, "rank")
        };
        let (required, other) = if optional_first {
            (1, "rank")
        } else {
            (0, "n")
        };
        insert(
            &lineage.clients[optional],
            "t",
            1,
            &[("title", text("a")), (name, NULL)],
        );
        lineage.sync();
        assert_eq!(lineage.reads(required, other), [Value::I32(3)]);
        assert_eq!(lineage.reads(optional, name), [NULL]);
    }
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
    admit(&optional, &required, vec![relax("n", Value::I32(1))]).unwrap_err();
    admit(&required, &optional, vec![require("n", Value::I32(1))]).unwrap_err();
}

/// Once a version reads nulls by a default, no later migration gives it
/// another: rows it has shown would change.
#[test]
fn a_versions_default_cannot_change() {
    let schemas = [
        small("n", true, false),
        small("n", false, false),
        small("n", true, true),
    ];
    let db = core(&schemas[0], 0);
    block_on(db.admit_schema_with_lenses(
        schemas[1].clone(),
        &[small_lens(
            &schemas[0],
            &schemas[1],
            vec![require("n", Value::I32(3))],
        )],
    ))
    .unwrap();
    let add = LensOp::AddColumn {
        column: "extra".into(),
        default: NULL,
    };
    let to_optional = |default| {
        let ops = vec![add.clone(), relax("n", Value::I32(default))];
        block_on(db.admit_schema_with_lenses(
            schemas[2].clone(),
            &[small_lens(&schemas[1], &schemas[2], ops)],
        ))
    };
    let error = to_optional(5).unwrap_err().message;
    assert!(error.contains("another default"), "{error}");
    // The refused migration left nothing behind.
    to_optional(3).unwrap();
}

/// Two migrations from one version that requires the column must give it the
/// same backwards default; each version then reads as it says.
///
/// ```text
/// v1 (n required) ──▶ v2 (n optional, 3)
///        └──────────▶ v3 (n optional, 5: refused; 3: admitted)
/// ```
#[test]
fn branches_agree_on_an_earlier_versions_default() {
    let schemas = [
        small("n", false, false),
        small("n", true, false),
        small("n", true, true),
    ];
    let db = core(&schemas[0], 0);
    let ops = |default| vec![relax("n", Value::I32(default))];
    block_on(db.admit_schema_with_lenses(
        schemas[1].clone(),
        &[small_lens(&schemas[0], &schemas[1], ops(3))],
    ))
    .unwrap();
    let branch = |default| {
        let mut ops = ops(default);
        ops.push(LensOp::AddColumn {
            column: "extra".into(),
            default: NULL,
        });
        block_on(db.admit_schema_with_lenses(
            schemas[2].clone(),
            &[small_lens(&schemas[0], &schemas[2], ops)],
        ))
    };
    let error = branch(5).unwrap_err().message;
    assert!(error.contains("another default"), "{error}");
    branch(3).unwrap();
}

/// Branch columns, references and merging columns can't change optionality.
#[test]
fn columns_that_are_not_plain_are_refused() {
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

/// A store opened again reads by the same defaults, and finds rows by them
/// through an index.
#[test]
fn a_reopened_store_seeks_by_the_default() {
    let directory = tempfile::tempdir().unwrap();
    for optional_first in [true, false] {
        let path = directory.path().join(format!("{optional_first}.sqlite"));
        let from = small("n", optional_first, false);
        let to = small("n", !optional_first, false);
        let change = if optional_first {
            require("n", Value::I32(3))
        } else {
            relax("n", Value::I32(3))
        };
        let lens = small_lens(&from, &to, vec![change]);
        let at = |schema: &JazzSchema| {
            let versions = (from.clone(), to.clone(), lens.clone());
            let db = block_on(Db::open_at(
                version_config(schema, 0, &versions),
                &path,
                FileOptions::default(),
            ))
            .unwrap();
            block_on(db.set_authority()).unwrap();
            db
        };
        let db = at(&from);
        block_on(db.admit_schema_with_lenses(to.clone(), std::slice::from_ref(&lens))).unwrap();
        drop(db);
        let (optional, required) = if optional_first {
            (&from, &to)
        } else {
            (&to, &from)
        };
        let db = at(optional);
        for n in 1..=100 {
            let value = if n == 50 {
                NULL
            } else {
                some(Value::I32(100 + i32::from(n)))
            };
            insert(&db, "t", n, &[("title", text("x")), ("n", value)]);
        }
        drop(db);
        let db = at(required);
        let query = Query::from("t").filter(eq(col("n"), lit(Value::I32(3))));
        assert_eq!(read(&db, &query).len(), 1);
        let prepared = db.prepare_query(&query).unwrap();
        let (_, plan) = block_on(db.explain_query_plan(&prepared, None)).unwrap();
        assert!(plan.contains("SEARCH") && plan.contains("INDEX"), "{plan}");
    }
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
/// (Refusing one that could misread its own version is the server
/// runtime's: [`Db::relaxed_required_columns`].)
#[test]
fn an_older_jazz_is_not_told_of_a_version_it_would_misread() {
    let (from, to) = (small("n", true, false), small("n", false, false));
    let lens = small_lens(&from, &to, vec![require("n", Value::I32(3))]);
    let server = core(&from, 0);
    block_on(server.admit_schema_with_lenses(to.clone(), &[lens])).unwrap();
    assert!(!server.relaxed_required_columns());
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

/// Only a migration that makes a required column optional moves a store to
/// storage format 2, which an earlier Jazz refuses to open: under the
/// version that requires the column, it would read the nulls themselves.
#[test]
fn only_a_required_column_made_optional_moves_the_storage_format() {
    let directory = tempfile::tempdir().unwrap();
    for (optional_first, format) in [(true, 1), (false, 2)] {
        let path = directory.path().join(format!("{optional_first}.sqlite"));
        let from = small("n", optional_first, false);
        let to = small("n", !optional_first, false);
        let default = Value::I32(3);
        let change = if optional_first {
            require("n", default)
        } else {
            relax("n", default)
        };
        let db = block_on(Db::open_at(config(&from, 0), &path, FileOptions::default())).unwrap();
        block_on(db.set_authority()).unwrap();
        assert_eq!(storage_format(&path), 1);
        block_on(db.admit_schema_with_lenses(to.clone(), &[small_lens(&from, &to, vec![change])]))
            .unwrap();
        assert_eq!(db.relaxed_required_columns(), !optional_first);
        drop(db);
        assert_eq!(storage_format(&path), format);
    }
}

fn storage_format(path: &Path) -> i64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row("SELECT version FROM _jazz_format", [], |row| row.get(0))
        .unwrap()
}

const CORPUS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/sqlite-storage-v2/server.sqlite.gz.base64"
);
/// SHA-256 of the decoded file (see `fixtures/sqlite-storage-v2/README.md`).
const CORPUS_SHA256: &str = "d2d6b3367e344424f9bea812616e8a331d2680dffc497767ed6d1de43e2dadc2";

/// The versions of the format-2 corpus: `t(title, n)`, `n` required, then
/// optional and renamed `rank`.
fn corpus_versions() -> (JazzSchema, JazzSchema, MigrationLens) {
    let (from, to) = (small("n", false, false), small("rank", true, false));
    let lens = small_lens(
        &from,
        &to,
        vec![
            LensOp::RenameColumn {
                from: "n".into(),
                to: "rank".into(),
            },
            relax("rank", Value::I32(3)),
        ],
    );
    (from, to, lens)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Writes the corpus when `JAZZ_WRITE_SQLITE_STORAGE_CORPUS=2`. Once a
/// release wrote format 2, the committed file is never written again.
#[test]
#[ignore = "#1787: manual corpus producer; run once per new storage format"]
fn produce_sqlite_storage_corpus_v2() {
    if std::env::var("JAZZ_WRITE_SQLITE_STORAGE_CORPUS").as_deref() != Ok("2") {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("server.sqlite");
    let versions = corpus_versions();
    let (from, to, lens) = &versions;
    let write = |db: &Db, n: u8, row: &[(&str, Value)]| {
        let options = InsertOptions {
            row_id: Some(id(n)),
            updated_at_ms: Some(1_700_000_000_000 + u64::from(n)),
            ..Default::default()
        };
        block_on(db.insert("t", cells(row), options)).unwrap();
    };
    let at = |schema: &JazzSchema| {
        let config = version_config(schema, 0, &versions);
        let db = block_on(Db::open_at(config, &path, FileOptions::default())).unwrap();
        block_on(db.set_authority()).unwrap();
        db
    };
    let db = at(from);
    write(&db, 1, &[("title", text("a")), ("n", Value::I32(7))]);
    block_on(db.admit_schema_with_lenses(to.clone(), std::slice::from_ref(lens))).unwrap();
    drop(db);
    let db = at(to);
    write(&db, 2, &[("title", text("b")), ("rank", NULL)]);
    drop(db);
    let bytes = std::fs::read(&path).unwrap();
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    gz.write_all(&bytes).unwrap();
    std::fs::create_dir_all(Path::new(CORPUS).parent().unwrap()).unwrap();
    let encoded = base64::engine::general_purpose::STANDARD.encode(gz.finish().unwrap());
    std::fs::write(CORPUS, encoded).unwrap();
    println!("sha256 {}", hex(&Sha256::digest(&bytes)));
}

fn install_corpus(directory: &Path) -> PathBuf {
    let encoded = std::fs::read_to_string(CORPUS).unwrap();
    let gz = base64::engine::general_purpose::STANDARD
        .decode(encoded.trim())
        .unwrap();
    let mut bytes = Vec::new();
    flate2::read::GzDecoder::new(gz.as_slice())
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(hex(&Sha256::digest(&bytes)), CORPUS_SHA256);
    let path = directory.join("server.sqlite");
    std::fs::write(&path, bytes).unwrap();
    path
}

/// A committed format-2 store reads by its recorded default under both its
/// versions, and its record is the one pinned here.
#[test]
fn a_committed_format_2_store_reads_by_its_default() {
    let directory = tempfile::tempdir().unwrap();
    let path = install_corpus(directory.path());
    assert_eq!(storage_format(&path), 2);
    let versions = corpus_versions();
    let recorded: Vec<(String, String, Vec<u8>, i64, i64)> = rusqlite::Connection::open(&path)
        .unwrap()
        .prepare("SELECT tbl, col, since, dflt, older FROM _jazz_null_defaults")
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let from = versions.0.version_id().as_bytes().to_vec();
    assert_eq!(recorded, [("t".into(), "n~6d2e9e".into(), from, 3, 1)]);
    for (schema, name, expected) in [
        (&versions.0, "n", [Value::I32(7), Value::I32(3)]),
        (&versions.1, "rank", [some(Value::I32(7)), NULL]),
    ] {
        let config = version_config(schema, 0, &versions);
        let db = block_on(Db::open_at(config, &path, FileOptions::default())).unwrap();
        assert_eq!(column_of(&db, name), expected);
    }
}
