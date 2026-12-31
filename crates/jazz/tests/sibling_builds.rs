//! Two builds of one app share a store when their schemas differ only in
//! indexes (`Db::admit_sibling_build`): a browser tab of a newer deploy
//! joins the worker that an older deploy's tab opened, instead of waiting
//! for that tab or making it reload.
//!
//! ```text
//! server(tasks) ◄── worker(tasks, file) ◄── old tab (tasks)
//!                          ▲
//!                          └── new tab (tasks + index), admitted beside
//! ```
//!
//! The rule: the store admits the other build's schema beside its current
//! one, so its indexes are the union of both builds' before the newer tab
//! reads; its current version stays the one it opened with; anything that
//! would store or govern rows differently is refused.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, InsertOptions, Migrations, ReadOpts, SyncMessage,
    Transport, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{LensOp, MigrationLens, TableLens};
use jazz::query::{OrderDirection, Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TableSchemaBuilder};
use jazz::wire::TransportError;

use crate::common::{
    allow_all_policies, compile_schema, duplex_transport, read_and_allow_all_writes,
};

/// The old build's `tasks(owner, rank, title)`, without declared indexes.
fn tasks() -> TableSchemaBuilder {
    TableSchemaBuilder::new("tasks")
        .column("owner", ColumnType::Text)
        .column("rank", ColumnType::Integer)
        .column("title", ColumnType::Text)
        .policies(allow_all_policies())
}

fn schema(table: TableSchemaBuilder) -> JazzSchema {
    compile_schema(&SchemaBuilder::new().table(table).build())
}

/// The old build.
fn plain() -> JazzSchema {
    schema(tasks())
}

/// A newer build that added a `(owner, rank)` composite index: another
/// version (the version id covers composite indexes), storing rows alike.
fn composite() -> JazzSchema {
    schema(tasks().composite_index(["owner", "rank"]))
}

/// The newer build's lineage: the old version, then its own through the
/// empty lens `migrations create` writes for an index-only step.
fn composite_lineage() -> Migrations {
    let (old, new) = (plain(), composite());
    let lens = MigrationLens::new(old.version_id(), new.version_id(), Vec::new()).unwrap();
    Migrations {
        schemas: vec![old, new],
        lenses: vec![lens],
    }
}

fn identity(node: u8) -> DbIdentity {
    DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author: AuthorSubject::SYSTEM,
    }
}

fn server() -> Db {
    let server = block_on(Db::open(DbConfig::new(plain(), identity(1)))).unwrap();
    block_on(server.set_authority()).unwrap();
    server
}

/// The worker's durable store, opened by the old build's tab.
fn worker(directory: &Path) -> Db {
    block_on(Db::open_at(
        DbConfig::new(plain(), identity(2)),
        &directory.join("jazz.sqlite"),
        FileOptions::default(),
    ))
    .unwrap()
}

/// A tab's in-memory replica of `schema`, shipping `migrations`.
fn tab(node: u8, schema: JazzSchema, migrations: Migrations) -> Db {
    let mut config = DbConfig::new(schema, identity(node));
    config.migrations = migrations;
    let tab = block_on(Db::open(config)).unwrap();
    block_on(tab.set_non_durable_client());
    tab
}

fn link(client: &Db, server: &Db) {
    let (client_side, server_side) = duplex_transport::duplex();
    block_on(client.connect_upstream(client_side));
    server
        .accept_subscriber(server_side, AuthorSubject::SYSTEM)
        .unwrap();
}

fn pump(dbs: &[&Db]) {
    for _ in 0..6 {
        for db in dbs {
            block_on(db.tick()).unwrap();
        }
    }
}

fn insert_task(db: &Db, id: u8, owner: &str, rank: i32, title: &str) {
    block_on(db.insert(
        "tasks",
        BTreeMap::from([
            ("owner".to_owned(), Value::String(owner.to_owned())),
            ("rank".to_owned(), Value::I32(rank)),
            ("title".to_owned(), Value::String(title.to_owned())),
        ]),
        InsertOptions {
            row_id: Some(RowUuid::from_bytes([id; 16])),
            ..Default::default()
        },
    ))
    .unwrap();
}

/// `owner`'s top two task titles by descending rank: the shape a
/// `(owner, rank)` composite index serves.
fn top_two(db: &Db, owner: &str) -> Vec<String> {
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

/// The declared indexes SQLite holds for `tasks` in the worker's file.
///
/// White-box on purpose: no public API says whether an index is built, and
/// the contract here is that a newer build's ordered page never runs as a
/// full scan of a store that lacks its index ("unsupported over
/// unscalable"), which query results alone can't show.
fn declared_task_indexes(directory: &Path) -> Vec<String> {
    let conn = rusqlite::Connection::open(directory.join("jazz.sqlite")).unwrap();
    let mut statement = conn
        .prepare(
            "SELECT sql FROM sqlite_master WHERE type = 'index' AND tbl_name = 'tasks' \
             AND sql LIKE '%rank%' ORDER BY name",
        )
        .unwrap();
    statement
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// A tab of a newer build that only added a composite index (another
/// version, storing rows alike) shares the worker an older build's tab
/// opened: the worker admits its version beside its own and builds the
/// index before the tab reads, then both tabs, the worker and the server
/// see each other's rows, and the newer tab's ordered page reads right.
///
/// ```text
/// old tab ─┐                           ┌─► server
///          ├─► worker(admits new beside)
/// new tab ─┘   builds (owner, rank)
/// alice's tasks written on both tabs ──► top2(alice) everywhere
/// ```
#[test]
fn a_build_that_only_adds_a_composite_index_shares_the_store_with_the_older_build() {
    let directory = tempfile::tempdir().unwrap();
    let server = server();
    let worker = worker(directory.path());
    link(&worker, &server);
    let old_tab = tab(3, plain(), Migrations::default());
    link(&old_tab, &worker);
    let old_page = old_tab.prepare_query(&Query::from("tasks")).unwrap();
    let _old_live = block_on(old_tab.subscribe(&old_page, ReadOpts::default())).unwrap();
    pump(&[&old_tab, &worker, &server, &worker, &old_tab]);
    assert!(declared_task_indexes(directory.path()).is_empty());

    block_on(worker.admit_sibling_build(composite(), composite_lineage())).unwrap();
    let built = declared_task_indexes(directory.path());
    assert_eq!(
        built.len(),
        1,
        "the newer build's index, before it reads: {built:?}"
    );

    let new_tab = tab(4, composite(), composite_lineage());
    link(&new_tab, &worker);
    let page = new_tab.prepare_query(&Query::from("tasks")).unwrap();
    let _live = block_on(new_tab.subscribe(&page, ReadOpts::default())).unwrap();
    pump(&[&new_tab, &worker, &server, &worker, &new_tab]);

    insert_task(&old_tab, 1, "alice", 1, "plan");
    insert_task(&new_tab, 2, "alice", 5, "ship");
    insert_task(&old_tab, 3, "alice", 3, "review");
    insert_task(&new_tab, 4, "bob", 9, "other");
    let all = [&old_tab, &new_tab, &worker, &server];
    pump(&[
        &old_tab, &new_tab, &worker, &server, &worker, &old_tab, &new_tab,
    ]);

    for (name, db) in ["old tab", "new tab", "worker", "server"]
        .into_iter()
        .zip(all)
    {
        assert_eq!(top_two(db, "alice"), ["ship", "review"], "{name}");
    }
    assert_eq!(
        declared_task_indexes(directory.path()),
        built,
        "no index is dropped for the older build"
    );
}

/// Admitting the same sibling again changes nothing, and a tab of the
/// older build joining a worker that already holds the newer one's index
/// needs no admission: the store keeps the union.
#[test]
fn admitting_a_sibling_twice_is_a_no_op() {
    let directory = tempfile::tempdir().unwrap();
    let worker = worker(directory.path());
    block_on(worker.admit_sibling_build(composite(), composite_lineage())).unwrap();
    let built = declared_task_indexes(directory.path());
    block_on(worker.admit_sibling_build(composite(), composite_lineage())).unwrap();
    block_on(worker.admit_sibling_build(plain(), Migrations::default())).unwrap();
    assert_eq!(declared_task_indexes(directory.path()), built);
}

/// A build that only added a single-column index runs the same version;
/// admitting it builds that index, as an index-only deploy does.
#[test]
fn a_build_that_only_adds_a_single_column_index_gets_its_index_built() {
    let directory = tempfile::tempdir().unwrap();
    let worker = worker(directory.path());
    let indexed = schema(tasks().index_only(["rank"]));
    assert_eq!(indexed.version_id(), plain().version_id());
    block_on(worker.admit_sibling_build(indexed, Migrations::default())).unwrap();
    assert_eq!(declared_task_indexes(directory.path()).len(), 1);
}

/// Anything that stores or governs rows differently is refused, and
/// nothing is admitted: a new column, other policies, or a sibling version
/// reached through a lens that changes rows. Those builds keep waiting for,
/// or reloading, the other build's tabs.
#[test]
fn a_build_that_differs_in_more_than_indexes_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let worker = worker(directory.path());

    let with_column = schema(
        tasks()
            .column("note", ColumnType::Text)
            .composite_index(["owner", "rank"]),
    );
    let lens = MigrationLens::new(
        plain().version_id(),
        with_column.version_id(),
        vec![TableLens {
            source_table: "tasks".into(),
            target_table: "tasks".into(),
            ops: vec![LensOp::AddColumn {
                column: "note".into(),
                default: Value::String(String::new()),
            }],
        }],
    )
    .unwrap();
    let lineage = Migrations {
        schemas: vec![plain(), with_column.clone()],
        lenses: vec![lens],
    };
    assert!(block_on(worker.admit_sibling_build(with_column, lineage)).is_err());

    let locked = schema(
        tasks()
            .policies(read_and_allow_all_writes(PolicyExpr::False))
            .composite_index(["owner", "rank"]),
    );
    let lens = MigrationLens::new(plain().version_id(), locked.version_id(), Vec::new()).unwrap();
    let lineage = Migrations {
        schemas: vec![plain(), locked.clone()],
        lenses: vec![lens],
    };
    assert!(block_on(worker.admit_sibling_build(locked, lineage)).is_err());

    assert!(
        block_on(worker.admit_sibling_build(composite(), Migrations::default())).is_err(),
        "a sibling version needs the lens from the store's version"
    );
    assert!(
        declared_task_indexes(directory.path()).is_empty(),
        "nothing admitted"
    );
}

/// One side of a duplex link that counts the messages it sends.
struct Counted {
    outbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    sent: Rc<Cell<usize>>,
}

impl Transport for Counted {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.sent.set(self.sent.get() + 1);
        self.outbound.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

/// Link `client` to `server`: how many messages the server sends it.
fn counted_link(client: &Db, server: &Db) -> Rc<Cell<usize>> {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let (to_server, to_client) = (Rc::new(Cell::new(0)), Rc::new(Cell::new(0)));
    block_on(client.connect_upstream(Box::new(Counted {
        outbound: up.clone(),
        inbound: down.clone(),
        sent: to_server,
    })));
    server
        .accept_subscriber(
            Box::new(Counted {
                outbound: down,
                inbound: up,
                sent: to_client.clone(),
            }),
            AuthorSubject::SYSTEM,
        )
        .unwrap();
    to_client
}

/// Admitting a build the store already serves, again or after the other
/// build, is a no-op for the tabs on it: alice's subscribed tab hears
/// nothing more, for a build that added a single-column index (the same
/// version, whose entry the store widens to both builds' indexes) as for
/// one that added a composite index (a version beside its own).
///
/// ```text
/// alice's tab ◄── worker ──admit B──► (tab catches up)
///                        ──admit B, admit A again──► (tab hears nothing)
/// ```
#[test]
fn admitting_a_build_the_store_serves_resets_no_session() {
    let single = schema(tasks().index_only(["rank"]));
    for (label, build, lineage) in [
        ("single-column", single, Migrations::default()),
        ("composite", composite(), composite_lineage()),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let worker = worker(directory.path());
        let alice = tab(3, plain(), Migrations::default());
        let heard = counted_link(&alice, &worker);
        let page = alice.prepare_query(&Query::from("tasks")).unwrap();
        let _live = block_on(alice.subscribe(&page, ReadOpts::default())).unwrap();
        pump(&[&alice, &worker, &alice]);

        block_on(worker.admit_sibling_build(build.clone(), lineage.clone())).unwrap();
        pump(&[&alice, &worker, &alice]);
        let after_first = heard.get();

        block_on(worker.admit_sibling_build(build.clone(), lineage.clone())).unwrap();
        block_on(worker.admit_sibling_build(plain(), Migrations::default())).unwrap();
        pump(&[&alice, &worker, &alice]);
        assert_eq!(
            heard.get(),
            after_first,
            "{label}: a repeat admission reaches no tab"
        );
    }
}

/// After a build that added a single-column index shares the store, a
/// schema view of either build registers on it (the store serves a superset
/// of each one's indexes); a view declaring an index the store hasn't built
/// is still refused.
#[test]
fn a_view_of_either_build_registers_once_they_share_the_store() {
    let directory = tempfile::tempdir().unwrap();
    let worker = worker(directory.path());
    let indexed = schema(tasks().index_only(["rank"]));
    block_on(worker.admit_sibling_build(indexed.clone(), Migrations::default())).unwrap();

    assert!(
        block_on(worker.register_schema_view(indexed)).is_ok(),
        "the joining build"
    );
    assert!(
        block_on(worker.register_schema_view(plain())).is_ok(),
        "the opener's build"
    );
    let unbuilt = schema(tasks().index_only(["title"]));
    let error = match block_on(worker.register_schema_view(unbuilt)) {
        Ok(_) => panic!("a view planning on an unbuilt index registered"),
        Err(error) => error,
    };
    assert!(
        error.message.contains("index metadata conflicts"),
        "{error:?}"
    );
}
