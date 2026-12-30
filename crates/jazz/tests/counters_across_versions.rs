//! Counters and g-sets in columns that not every admitted version declares,
//! or that versions declare differently. A counter write travels as the
//! change it makes, and a plain number as itself, so the authority reads
//! each write by the version its writer declares.

use crate::common;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};

use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};
use jazz::db::{
    Db, DbConfig, DbIdentity, ErrorCode, FileOptions, InsertOptions, ReadOpts, Reason,
    SubscriptionStream, SyncMessage, Transport, TransportError, Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{LensOp, MigrationLens, TableLens};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, HistoryRetention, OpenTransactionId,
    RowDescriptor, Schema, TableName, TableSchema,
};

/// Which columns an app version declares besides `docs.title`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum N {
    /// No `docs.n` and no table `later`.
    Absent,
    Plain,
    Counter,
}

/// `docs(title, n)`, and with `n` the table `later(title, n)`. `n` is a
/// number of `ty`.
fn version(ty: &ColumnType, n: N) -> JazzSchema {
    let zero = match ty {
        ColumnType::Integer => jazz::tools::Value::Integer(0),
        _ => jazz::tools::Value::BigInt(0),
    };
    let number = ColumnDescriptor::new("n", ty.clone()).default(zero);
    let title = || ColumnDescriptor::new("title", ColumnType::Text);
    let table = |name: &str, columns| {
        (
            TableName::new(name),
            TableSchema::with_policies(RowDescriptor::new(columns), allow_all_policies()),
        )
    };
    let tables = match n {
        N::Absent => vec![table("docs", vec![title()])],
        N::Plain | N::Counter => {
            let number = if n == N::Counter {
                number.merge_strategy(ColumnMergeStrategy::Counter)
            } else {
                number
            };
            vec![
                table("docs", vec![title(), number.clone()]),
                table("later", vec![title(), number]),
            ]
        }
    };
    compile_schema(&tables.into_iter().collect::<Schema>())
}

/// An app's versions in order, the genesis first, and the steps between.
struct App {
    ty: ColumnType,
    versions: Vec<JazzSchema>,
    lenses: Vec<MigrationLens>,
}

fn config(schema: JazzSchema, node: NodeUuid) -> DbConfig {
    DbConfig::new(
        schema,
        DbIdentity {
            node,
            author: AuthorSubject::SYSTEM,
        },
    )
}

struct Client {
    db: Db,
    _up: Upstream,
    _held: Vec<SubscriptionStream>,
}

impl App {
    fn new(ty: ColumnType, declared: &[N]) -> Self {
        let versions: Vec<_> = declared.iter().map(|n| version(&ty, *n)).collect();
        let lens = |at: usize| {
            let table = |name: &str, ops| TableLens {
                source_table: name.into(),
                target_table: name.into(),
                ops,
            };
            let tables = if declared[at] == N::Absent {
                let add = LensOp::AddColumn {
                    column: "n".into(),
                    default: number(&ty, 0),
                };
                vec![table("docs", vec![add])]
            } else {
                vec![table("docs", vec![]), table("later", vec![])]
            };
            let (from, to) = (&versions[at], &versions[at + 1]);
            MigrationLens::new(from.version_id(), to.version_id(), tables).unwrap()
        };
        let lenses = (0..versions.len() - 1).map(lens).collect();
        Self {
            ty,
            versions,
            lenses,
        }
    }

    /// With one more version, which declares what the first does and a table
    /// of its own: `n` as the first has it, in a version that is not the first.
    fn then_plain_again(mut self) -> Self {
        let title = ColumnDescriptor::new("title", ColumnType::Text);
        let extra =
            TableSchema::with_policies(RowDescriptor::new(vec![title]), allow_all_policies());
        let mut tables = self.versions[0].public_schema().clone();
        tables.insert(TableName::new("extra"), extra);
        let again = compile_schema(&tables);
        let same = |name: &str| TableLens {
            source_table: name.into(),
            target_table: name.into(),
            ops: vec![],
        };
        let from = self.versions.last().unwrap().version_id();
        let tables = vec![same("docs"), same("later")];
        self.lenses
            .push(MigrationLens::new(from, again.version_id(), tables).unwrap());
        self.versions.push(again);
        self
    }

    /// The authority's file, opened under the genesis as a server core opens it.
    fn core(&self, path: &Path) -> Db {
        let core = block_on(Db::open_at(
            config(self.versions[0].clone(), NodeUuid::from_bytes([0xc0; 16])),
            path,
            FileOptions::default(),
        ))
        .unwrap();
        block_on(core.set_authority()).unwrap();
        core
    }

    fn admit_into(&self, core: &Db) {
        for (schema, lens) in self.versions[1..].iter().zip(&self.lenses) {
            block_on(core.admit_schema_with_lenses(schema.clone(), std::slice::from_ref(lens)))
                .unwrap();
        }
    }

    fn config(&self, at: usize, node: NodeUuid) -> DbConfig {
        config(self.versions[at].clone(), node)
            .with_migrations(self.versions[..at].to_vec(), self.lenses[..at].to_vec())
    }

    /// A client on version `at`, subscribed to every table it declares.
    fn client(&self, server: &Db, at: usize) -> Client {
        self.client_of(&[server], at)
    }

    /// `servers` is the core and, for a client of a relay, the relay after it.
    fn client_of(&self, servers: &[&Db], at: usize) -> Client {
        let db = block_on(Db::open(self.config(at, next_node()))).unwrap();
        self.attach(db, servers, at)
    }

    fn attach(&self, db: Db, servers: &[&Db], at: usize) -> Client {
        db.track_upstream_rejections();
        let up = match servers {
            [core] => connect_pinned(&db, core, &self.versions[at]),
            [.., relay] => connect(&db, relay),
            [] => unreachable!("a client has a server"),
        };
        pump(servers, &db);
        let tables = &self.versions[at].runtime().tables;
        let held = tables
            .iter()
            .map(|table| {
                let all = db.prepare_query(&Query::from(table.name.as_str())).unwrap();
                block_on(db.subscribe(&all, ReadOpts::default())).unwrap()
            })
            .collect();
        pump(servers, &db);
        Client {
            db,
            _up: up,
            _held: held,
        }
    }

    /// `n` of a new row of `table`, inserted by a client on version `at`.
    fn insert(&self, servers: &[&Db], at: usize, table: &str, n: i64) -> RowUuid {
        let writer = self.client_of(servers, at);
        let cells = BTreeMap::from([
            ("title".to_owned(), Value::String("a".to_owned())),
            ("n".to_owned(), number(&self.ty, n)),
        ]);
        let row = block_on(writer.db.insert(table, cells, InsertOptions::default()))
            .unwrap()
            .row_uuid();
        pump(servers, &writer.db);
        assert_eq!(rejections(&writer.db), [""; 0]);
        row
    }

    fn set(&self, client: &Client, table: &str, row: RowUuid, n: i64) {
        let cells = BTreeMap::from([("n".to_owned(), number(&self.ty, n))]);
        block_on(client.db.update(table, row, cells, Default::default())).unwrap();
    }
}

/// A node of its own for each client: these are in memory, so one that
/// reused an earlier one's node would number its writes from the start.
fn next_node() -> NodeUuid {
    static NODE: AtomicU32 = AtomicU32::new(1);
    let node = NODE.fetch_add(1, Ordering::Relaxed);
    NodeUuid::from_bytes([node.to_be_bytes(); 4].concat().try_into().unwrap())
}

fn rejections(db: &Db) -> Vec<String> {
    let rejected = db.take_upstream_rejections();
    rejected.iter().map(|error| format!("{error:?}")).collect()
}

fn connect(client: &Db, server: &Db) -> Upstream {
    let (client_side, server_side) = duplex();
    let up = block_on(client.connect_upstream(client_side));
    block_on(server.accept_subscriber(server_side, AuthorSubject::SYSTEM)).unwrap();
    up
}

/// `client` pinned to the bundle a deployment of `app` publishes.
fn connect_pinned(client: &Db, core: &Db, app: &JazzSchema) -> Upstream {
    let bundle = block_on(core.publish_bundle(app.public_schema())).unwrap();
    let (client_side, server_side) = duplex();
    let up = block_on(client.connect_upstream(client_side));
    block_on(core.accept_pinned_subscriber(server_side, AuthorSubject::SYSTEM, None, Some(bundle)))
        .unwrap();
    up
}

fn pump(servers: &[&Db], client: &Db) {
    for _ in 0..12 {
        block_on(client.tick()).unwrap();
        for server in servers.iter().rev().chain(servers) {
            block_on(server.tick()).unwrap();
        }
    }
    block_on(client.tick()).unwrap();
}

fn number(ty: &ColumnType, n: i64) -> Value {
    match ty {
        ColumnType::Integer => Value::I32(n as i32),
        ColumnType::BigInt => Value::I64(n),
        other => panic!("{other:?}"),
    }
}

fn read(db: &Db, table: &str, row: RowUuid) -> i64 {
    let all = db.prepare_query(&Query::from(table)).unwrap();
    let mut value = block_on(db.all(&all, ReadOpts::default()))
        .unwrap()
        .into_iter()
        .find(|current| current.row_uuid() == row)
        .and_then(|current| current.cell("n"));
    while let Some(Value::Nullable(Some(inner))) = value {
        value = Some(*inner);
    }
    match value {
        Some(Value::I32(n)) => n.into(),
        Some(Value::I64(n)) => n,
        other => panic!("`n` is {other:?}"),
    }
}

/// Alice sets 13 and bob 15 over a 10 both saw, then bob writes back what
/// he then holds, and changes the title; what a client joining later reads.
fn concurrent(app: &App, servers: &[&Db], at: usize, table: &str) -> i64 {
    let row = app.insert(servers, at, table, 10);
    let (alice, bob) = (app.client_of(servers, at), app.client_of(servers, at));
    app.set(&alice, table, row, 13);
    app.set(&bob, table, row, 15);
    for client in [&alice, &bob, &alice] {
        pump(servers, &client.db);
    }
    let held = read(&bob.db, table, row);
    app.set(&bob, table, row, held);
    let title = BTreeMap::from([("title".to_owned(), Value::String("b".to_owned()))]);
    block_on(bob.db.update(table, row, title, Default::default())).unwrap();
    for client in [&bob, &alice] {
        pump(servers, &client.db);
        assert_eq!(rejections(&client.db), [""; 0]);
    }
    let joined = read(&app.client_of(servers, at).db, table, row);
    for client in [&alice, &bob] {
        assert_eq!(
            read(&client.db, table, row),
            joined,
            "a client holds the core's value"
        );
    }
    joined
}

const NUMBERS: [ColumnType; 2] = [ColumnType::Integer, ColumnType::BigInt];

/// Concurrent changes to a counter in a column or a table added later add
/// up, in the core's first life and after each of two restarts, directly
/// and through a relay that reopens too.
#[test]
fn a_counter_added_later_counts_live_and_after_restarts() {
    for ty in NUMBERS {
        let app = App::new(ty.clone(), &[N::Absent, N::Counter]);
        let dir = tempfile::tempdir().unwrap();
        for life in 1..=3 {
            let core = app.core(&dir.path().join("core.sqlite"));
            if life == 1 {
                app.admit_into(&core);
            }
            for table in ["docs", "later"] {
                assert_eq!(
                    concurrent(&app, &[&core], 1, table),
                    18,
                    "{ty:?} {table} life {life}"
                );
            }
            for at in 0..2 {
                let path = dir.path().join(format!("relay{at}.sqlite"));
                let relay = block_on(Db::open_at(
                    app.config(at, NodeUuid::from_bytes([0xe0 + at as u8; 16])),
                    &path,
                    FileOptions::default(),
                ))
                .unwrap();
                let _up = connect_pinned(&relay, &core, &app.versions[1]);
                pump(&[&core], &relay);
                assert_eq!(
                    concurrent(&app, &[&core, &relay], 1, "later"),
                    18,
                    "{ty:?} a relay on version {at}, life {life}"
                );
            }
        }
    }
}

/// Where versions disagree on whether a number counts, each update reads as
/// its writer's version declares it, whichever version came first, the
/// genesis included, live and after a restart.
#[test]
fn versions_that_disagree_each_write_by_their_own() {
    use N::{Absent, Counter, Plain};
    for ty in NUMBERS {
        for declared in [
            &[Plain, Counter][..],
            &[Counter, Plain],
            &[Absent, Plain, Counter],
            &[Absent, Counter, Plain],
        ] {
            let app = App::new(ty.clone(), declared);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("core.sqlite");
            for life in 1..=2 {
                let core = app.core(&path);
                if life == 1 {
                    app.admit_into(&core);
                }
                let servers = [&core];
                let last = declared.len() - 1;
                for (at, table) in [
                    (last - 1, "docs"),
                    (last, "docs"),
                    (last - 1, "later"),
                    (last, "later"),
                ] {
                    let label = format!("{ty:?} {declared:?} writer {at} {table} life {life}");
                    let expected = if declared[at] == Counter { 18 } else { 15 };
                    assert_eq!(concurrent(&app, &servers, at, table), expected, "{label}");
                    // One of each version, after the other.
                    let row = app.insert(&servers, at, table, 100);
                    for (writer, n) in [(at, 101), (2 * last - 1 - at, 105), (at, 104)] {
                        let client = app.client(&core, writer);
                        app.set(&client, table, row, n);
                        pump(&servers, &client.db);
                        assert_eq!(rejections(&client.db), [""; 0], "{label}");
                        let held = read(&app.client(&core, at).db, table, row);
                        assert_eq!(held, n, "{label}, set by {writer}");
                    }
                }
            }
        }
    }
}

/// A client on a file makes an update offline, its app then moves to a
/// version that declares the number otherwise, and it connects: the update
/// is rejected with the column and the reason, not misread. One made after
/// the app moved is sent.
#[test]
fn an_offline_update_the_server_would_misread_is_rejected() {
    use N::{Counter, Plain};
    for declared in [[Plain, Counter], [Counter, Plain]] {
        {
            let app = App::new(ColumnType::BigInt, &declared);
            let dir = tempfile::tempdir().unwrap();
            let core = app.core(&dir.path().join("core.sqlite"));
            app.admit_into(&core);
            let servers = [&core];
            let (moved, kept) = (
                app.insert(&servers, 0, "docs", 100),
                app.insert(&servers, 0, "docs", 100),
            );
            let path = dir.path().join("client.sqlite");
            let node = next_node();
            let open = |at| {
                block_on(Db::open_at(
                    app.config(at, node),
                    &path,
                    FileOptions::default(),
                ))
                .unwrap()
            };
            {
                let client = app.attach(open(0), &servers, 0);
                app.set(&client, "docs", moved, 101);
            }
            let db = open(1);
            db.track_upstream_rejections();
            // Decided before it connects.
            for _ in 0..4 {
                block_on(db.tick()).unwrap();
            }
            let rejected = rejections(&db);
            assert_eq!(rejected.len(), 1, "{rejected:?}");
            for part in ["`docs.n`", "a counter", "a plain number"] {
                assert!(rejected[0].contains(part), "{part}: {rejected:?}");
            }
            assert_eq!(read(&db, "docs", moved), 100, "rolled back");
            let client = app.attach(db, &servers, 1);
            app.set(&client, "docs", kept, 101);
            pump(&servers, &client.db);
            assert_eq!(rejections(&client.db), [""; 0]);
            let joined = app.client(&core, 1);
            assert_eq!(read(&joined.db, "docs", moved), 100);
            assert_eq!(read(&joined.db, "docs", kept), 101);
        }
    }
}

/// The core applies an update and its answer is lost. A client whose app then
/// moved to a version that declares the number otherwise, or a relay that did
/// between the client and the core, cannot send it again, nor tell whether it
/// was applied: the rejection says so by its reason, and the update stays.
///
/// ```text
/// client (n plain)   ── 101 ──► core: applied     ◄─ answer lost
/// client (n counter) ── refuses to send it again: outcome_unknown
/// ```
#[test]
fn an_update_whose_answer_was_lost_is_rejected_as_unknown() {
    use N::{Counter, Plain};
    for declared in [[Plain, Counter], [Counter, Plain]] {
        for relayed in [false, true] {
            let app = App::new(ColumnType::BigInt, &declared);
            let dir = tempfile::tempdir().unwrap();
            let core = app.core(&dir.path().join("core.sqlite"));
            app.admit_into(&core);
            let row = app.insert(&[&core], 0, "docs", 100);
            let path = dir.path().join("client.sqlite");
            let node = next_node();
            let open = |at| {
                let config = app.config(at, node);
                block_on(Db::open_at(config, &path, FileOptions::default())).unwrap()
            };
            {
                let client = app.attach(open(0), &[&core], 0);
                app.set(&client, "docs", row, 101);
                block_on(client.db.tick()).unwrap();
            }
            block_on(core.tick()).unwrap();
            assert_eq!(read(&app.client(&core, 0).db, "docs", row), 101, "applied");

            let relay = block_on(Db::open(app.config(1, next_node()))).unwrap();
            let _up = connect_pinned(&relay, &core, &app.versions[1]);
            pump(&[&core], &relay);
            let through_relay = [&core, &relay];
            // Another client's reads: the relay holds the row.
            let _reader = app.client_of(&through_relay, 1);
            let (servers, at): (&[&Db], _) = if relayed {
                (&through_relay, 0)
            } else {
                (&through_relay[..1], 1)
            };
            let client = app.attach(open(at), servers, at);
            pump(servers, &client.db);
            let rejected = client.db.take_upstream_rejections();
            let label = format!("{declared:?}, relayed {relayed}: {rejected:?}");
            assert_eq!(rejected.len(), 1, "{label}");
            let error = &rejected[0].error;
            assert_eq!(error.code, ErrorCode::WriteRejected, "{label}");
            assert_eq!(error.reason, Some(Reason::OutcomeUnknown), "{label}");
            assert!(error.message.contains("`docs.n`"), "{label}");
            for db in [&client.db, &app.client(&core, 1).db] {
                assert_eq!(read(db, "docs", row), 101, "{label}");
            }
        }
    }
}

/// Upgrading only Jazz, from a build that recorded no versions: an update of a
/// number the app's versions disagree on, pending from before, is refused
/// though the app's version did not change, since nothing says it did not.
#[test]
fn a_pending_update_of_an_older_build_to_a_disputed_number_is_refused() {
    let app = App::new(ColumnType::BigInt, &[N::Plain, N::Counter]);
    let dir = tempfile::tempdir().unwrap();
    let core = app.core(&dir.path().join("core.sqlite"));
    app.admit_into(&core);
    let servers = [&core];
    let row = app.insert(&servers, 1, "docs", 100);
    let path = dir.path().join("client.sqlite");
    let node = next_node();
    let open = || {
        let config = app.config(1, node);
        block_on(Db::open_at(config, &path, FileOptions::default())).unwrap()
    };
    {
        let client = app.attach(open(), &servers, 1);
        app.set(&client, "docs", row, 101);
    }
    let raw = rusqlite::Connection::open(&path).unwrap();
    let forget = "DELETE FROM _jazz_meta WHERE k = 'pending_versions.v1'";
    assert_eq!(raw.execute(forget, []).unwrap(), 1);
    drop(raw);
    let client = app.attach(open(), &servers, 1);
    pump(&servers, &client.db);
    let rejected = client.db.take_upstream_rejections();
    assert_eq!(rejected.len(), 1, "{rejected:?}");
    assert_eq!(rejected[0].error.reason, Some(Reason::OutcomeUnknown));
    assert_eq!(read(&client.db, "docs", row), 100);
}

/// An offline upsert that creates its row says its number whole, but the row
/// may exist by the time it arrives, and then it is an update: it is refused
/// like one once the app moved. An insert is sent.
#[test]
fn an_offline_upsert_is_refused_like_an_update_and_an_insert_is_sent() {
    let app = App::new(ColumnType::BigInt, &[N::Plain, N::Counter]);
    let dir = tempfile::tempdir().unwrap();
    let core = app.core(&dir.path().join("core.sqlite"));
    app.admit_into(&core);
    let servers = [&core];
    let path = dir.path().join("client.sqlite");
    let node = next_node();
    let open = |at| {
        let config = app.config(at, node);
        block_on(Db::open_at(config, &path, FileOptions::default())).unwrap()
    };
    let cells = |n| {
        BTreeMap::from([
            ("title".to_owned(), Value::String("a".to_owned())),
            ("n".to_owned(), number(&app.ty, n)),
        ])
    };
    let upserted = RowUuid::from_bytes([7; 16]);
    let inserted = {
        let client = app.attach(open(0), &servers, 0);
        block_on(
            client
                .db
                .upsert("docs", upserted, cells(5), Default::default()),
        )
        .unwrap();
        block_on(client.db.insert("docs", cells(6), InsertOptions::default()))
            .unwrap()
            .row_uuid()
    };
    let client = app.attach(open(1), &servers, 1);
    pump(&servers, &client.db);
    let rejected = client.db.take_upstream_rejections();
    assert_eq!(rejected.len(), 1, "{rejected:?}");
    assert_eq!(rejected[0].rows[0].row, upserted);
    assert_eq!(rejected[0].error.reason, Some(Reason::OutcomeUnknown));
    assert_eq!(read(&app.client(&core, 1).db, "docs", inserted), 6);
}

/// A relay whose own version lacks a number that versions disagree on cannot
/// say how its sessions meant it, so an update of it is refused; what the
/// session writes next still goes through.
#[test]
fn a_relay_without_a_disputed_number_gets_its_updates_refused() {
    use N::{Absent, Counter, Plain};
    let app = App::new(ColumnType::BigInt, &[Absent, Counter, Plain]);
    let dir = tempfile::tempdir().unwrap();
    let core = app.core(&dir.path().join("core.sqlite"));
    app.admit_into(&core);
    let relay = block_on(Db::open(app.config(0, next_node()))).unwrap();
    let _up = connect_pinned(&relay, &core, &app.versions[0]);
    pump(&[&core], &relay);
    let servers = [&core, &relay];
    for at in [1, 2] {
        let row = app.insert(&servers, at, "docs", 100);
        let client = app.client_of(&servers, at);
        app.set(&client, "docs", row, 101);
        pump(&servers, &client.db);
        assert_eq!(rejections(&client.db).len(), 1, "version {at}");
        let title = BTreeMap::from([("title".to_owned(), Value::String("b".to_owned()))]);
        block_on(client.db.update("docs", row, title, Default::default())).unwrap();
        pump(&servers, &client.db);
        assert_eq!(rejections(&client.db), [""; 0], "version {at}");
        assert_eq!(read(&client.db, "docs", row), 100);
        assert_eq!(read(&app.client(&core, 1).db, "docs", row), 100);
    }
}

/// A client's pending count applies again over what the core sends meanwhile,
/// read by the client's own version though versions disagree.
#[test]
fn a_pending_count_applies_over_a_newer_total() {
    let app = App::new(ColumnType::BigInt, &[N::Plain, N::Counter]);
    let dir = tempfile::tempdir().unwrap();
    let core = app.core(&dir.path().join("core.sqlite"));
    app.admit_into(&core);
    let servers = [&core];
    let row = app.insert(&servers, 1, "docs", 100);
    let (alice, bob) = (app.client(&core, 1), app.client(&core, 1));
    app.set(&bob, "docs", row, 110);
    pump(&servers, &bob.db);
    app.set(&alice, "docs", row, 105);
    assert_eq!(read(&alice.db, "docs", row), 105);
    // The core has sent bob's total, and not seen alice's count.
    block_on(alice.db.tick()).unwrap();
    assert_eq!(read(&alice.db, "docs", row), 115, "110, and her 5 on top");
    pump(&servers, &alice.db);
    assert_eq!(rejections(&alice.db), [""; 0]);
    assert_eq!(read(&app.client(&core, 1).db, "docs", row), 115);
}

/// The versions of commits that settled are dropped: an app that moves back
/// and forth keeps at most the one before the newest.
#[test]
fn versions_of_settled_commits_are_dropped() {
    let app = App::new(ColumnType::BigInt, &[N::Plain, N::Counter]);
    let dir = tempfile::tempdir().unwrap();
    let core = app.core(&dir.path().join("core.sqlite"));
    app.admit_into(&core);
    let servers = [&core];
    let row = app.insert(&servers, 0, "docs", 100);
    let path = dir.path().join("client.sqlite");
    let node = next_node();
    for (life, at) in [0, 1, 0, 1, 0].into_iter().enumerate() {
        let config = app.config(at, node);
        let db = block_on(Db::open_at(config, &path, FileOptions::default())).unwrap();
        let client = app.attach(db, &servers, at);
        app.set(&client, "docs", row, 101 + life as i64);
        pump(&servers, &client.db);
        assert_eq!(rejections(&client.db), [""; 0]);
        let stored = "SELECT length(v) FROM _jazz_meta WHERE k = 'pending_versions.v1'";
        let bytes: i64 = rusqlite::Connection::open(&path)
            .unwrap()
            .query_row(stored, [], |row| row.get(0))
            .unwrap();
        assert!(bytes <= 2 * 24, "life {life}: {bytes} bytes");
    }
}

/// G-sets added later, or declared by only one version, keep the elements two
/// clients add at once, live and after a restart, on rows from before the
/// column too, whether or not the table keeps history.
#[test]
fn a_g_set_added_later_keeps_concurrent_elements() {
    let set = |items: &[&str]| {
        let items = items.iter().map(|item| Value::String((*item).to_owned()));
        Value::Array(items.collect())
    };
    let title = || ColumnDescriptor::new("title", ColumnType::Text);
    let element = || Box::new(ColumnType::Text);
    let declare = |tags: Option<bool>, latest: bool, extra: bool| {
        let mut columns = vec![title()];
        if let Some(merges) = tags {
            let tags = ColumnDescriptor::new("tags", ColumnType::Array { element: element() })
                .default(jazz::tools::Value::Array(vec![]));
            columns.push(if merges {
                tags.merge_strategy(ColumnMergeStrategy::GSet)
            } else {
                tags
            });
        }
        let table =
            |columns| TableSchema::with_policies(RowDescriptor::new(columns), allow_all_policies());
        let mut docs = table(columns);
        if latest {
            docs.history = HistoryRetention::Latest;
        }
        let mut tables = vec![(TableName::new("docs"), docs)];
        if extra {
            tables.push((TableName::new("extra"), table(vec![title()])));
        }
        compile_schema(&tables.into_iter().collect::<Schema>())
    };
    for latest in [false, true] {
        for tags in [
            [None, Some(true)],
            [Some(false), Some(true)],
            [Some(true), Some(false)],
        ] {
            let versions = vec![
                declare(tags[0], latest, false),
                declare(tags[1], latest, true),
            ];
            let added = tags[0].is_none().then(|| LensOp::AddColumn {
                column: "tags".into(),
                default: set(&[]),
            });
            let docs = TableLens {
                source_table: "docs".into(),
                target_table: "docs".into(),
                ops: added.into_iter().collect(),
            };
            let (from, to) = (versions[0].version_id(), versions[1].version_id());
            let app = App {
                ty: ColumnType::BigInt,
                lenses: vec![MigrationLens::new(from, to, vec![docs]).unwrap()],
                versions,
            };
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("core.sqlite");
            for life in 1..=2 {
                let label = format!("latest {latest}, {tags:?}, life {life}");
                let core = app.core(&path);
                let writer = app.client(&core, 0);
                let cells = BTreeMap::from([("title".to_owned(), Value::String("a".to_owned()))]);
                let row = block_on(writer.db.insert("docs", cells, InsertOptions::default()))
                    .unwrap()
                    .row_uuid();
                pump(&[&core], &writer.db);
                if life == 1 {
                    app.admit_into(&core);
                }
                let (alice, bob) = (app.client(&core, 1), app.client(&core, 1));
                for (client, item) in [(&alice, "x"), (&bob, "y")] {
                    let cells = BTreeMap::from([("tags".to_owned(), set(&[item]))]);
                    block_on(client.db.update("docs", row, cells, Default::default())).unwrap();
                }
                for client in [&alice, &bob, &alice] {
                    pump(&[&core], &client.db);
                    assert_eq!(rejections(&client.db), [""; 0], "{label}");
                }
                let reader = app.client(&core, 1);
                let all = reader.db.prepare_query(&Query::from("docs")).unwrap();
                let rows = block_on(reader.db.all(&all, ReadOpts::default())).unwrap();
                let held = rows.iter().find(|held| held.row_uuid() == row).unwrap();
                assert_eq!(held.cell("tags"), Some(set(&["x", "y"])), "{label}");
            }
        }
    }
}

/// A client's app moves from a plain `docs.n` to a counter, offline and with
/// a write pending. Its first commit under the counter fails as it commits, as
/// on a full disk, and its next one counts from 100 to 101. That one is
/// recorded as made under the counter all the same: it is sent on a reopen,
/// and refused once the app moves on to a version where `n` is plain again.
#[test]
fn a_failed_commit_loses_no_pending_version() {
    use N::{Counter, Plain};
    for (then, refused, held) in [(1, 0, 101), (2, 1, 100)] {
        let app = App::new(ColumnType::BigInt, &[Plain, Counter]).then_plain_again();
        let dir = tempfile::tempdir().unwrap();
        let core = app.core(&dir.path().join("core.sqlite"));
        app.admit_into(&core);
        let servers = [&core];
        let (row, other) = (
            app.insert(&servers, 0, "docs", 100),
            app.insert(&servers, 0, "docs", 7),
        );
        let path = dir.path().join("client.sqlite");
        let node = next_node();
        let open = |at| {
            let config = app.config(at, node);
            block_on(Db::open_at(config, &path, FileOptions::default())).unwrap()
        };
        let retitle = |db: &Db, row| {
            let cells = BTreeMap::from([("title".to_owned(), Value::String("b".to_owned()))]);
            block_on(db.update("docs", row, cells, Default::default()))
        };
        {
            let client = app.attach(open(0), &servers, 0);
            retitle(&client.db, row).unwrap();
        }
        {
            let db = open(1);
            // A commit that records a version breaks a constraint SQLite
            // checks only as it commits.
            let raw = rusqlite::Connection::open(&path).unwrap();
            raw.execute_batch(
                "CREATE TABLE test_parent (id INTEGER PRIMARY KEY); \
                 CREATE TABLE test_child (id INTEGER REFERENCES test_parent (id) \
                 DEFERRABLE INITIALLY DEFERRED); \
                 CREATE TRIGGER test_fails AFTER INSERT ON _jazz_meta \
                 WHEN NEW.k = 'pending_versions.v1' \
                 BEGIN INSERT INTO test_child VALUES (1); END;",
            )
            .unwrap();
            retitle(&db, other).unwrap_err();
            raw.execute_batch("DROP TRIGGER test_fails").unwrap();
            // Numbered by the clock: a later commit than the failed one.
            std::thread::sleep(std::time::Duration::from_millis(5));
            let count = BTreeMap::from([("n".to_owned(), number(&app.ty, 101))]);
            block_on(db.update("docs", row, count, Default::default())).unwrap();
        }
        let client = app.attach(open(then), &servers, then);
        pump(&servers, &client.db);
        let rejected = rejections(&client.db);
        assert_eq!(rejected.len(), refused, "version {then}: {rejected:?}");
        assert!(
            rejected.iter().all(|error| error.contains("`docs.n`")),
            "{rejected:?}"
        );
        assert_eq!(read(&app.client(&core, then).db, "docs", row), held);
    }
}

/// An offline update is sent after an app update that leaves the number as
/// it was, and after a plain reopen.
#[test]
fn an_offline_update_the_server_reads_alike_is_sent() {
    let app = App::new(ColumnType::BigInt, &[N::Absent, N::Counter]);
    let dir = tempfile::tempdir().unwrap();
    let core = app.core(&dir.path().join("core.sqlite"));
    app.admit_into(&core);
    let servers = [&core];
    let row = app.insert(&servers, 1, "docs", 100);
    let path = dir.path().join("client.sqlite");
    let node = next_node();
    let open = || {
        block_on(Db::open_at(
            app.config(1, node),
            &path,
            FileOptions::default(),
        ))
        .unwrap()
    };
    let client = app.attach(open(), &servers, 1);
    app.set(&client, "docs", row, 105);
    drop(client);
    let client = app.attach(open(), &servers, 1);
    pump(&servers, &client.db);
    assert_eq!(rejections(&client.db), [""; 0]);
    assert_eq!(read(&app.client(&core, 1).db, "docs", row), 105);
}

/// A relay's server reads what it forwards by the relay's version, so a
/// relay refuses an update of a session whose version declares the number
/// otherwise, and forwards one whose version agrees.
#[test]
fn a_relay_refuses_an_update_its_server_would_misread() {
    use N::{Counter, Plain};
    for declared in [[Plain, Counter], [Counter, Plain]] {
        let app = App::new(ColumnType::BigInt, &declared);
        let dir = tempfile::tempdir().unwrap();
        let core = app.core(&dir.path().join("core.sqlite"));
        app.admit_into(&core);
        let relay = block_on(Db::open(app.config(1, next_node()))).unwrap();
        let _up = connect_pinned(&relay, &core, &app.versions[1]);
        pump(&[&core], &relay);
        let servers = [&core, &relay];
        let row = app.insert(&servers, 0, "docs", 100);
        for (at, refused, held) in [(0, 1, 100), (1, 0, 101)] {
            let client = app.client_of(&servers, at);
            app.set(&client, "docs", row, 101);
            pump(&servers, &client.db);
            let rejected = rejections(&client.db);
            assert_eq!(rejected.len(), refused, "{rejected:?}");
            assert!(
                rejected.iter().all(|error| error.contains("`docs.n`")),
                "{rejected:?}"
            );
            assert_eq!(read(&app.client(&core, 1).db, "docs", row), held);
        }
    }
}

/// The ranges of `counter_totals.v1` in the store at `path`; `None` where
/// it has no such record.
fn totals(path: &Path) -> Option<Vec<(i64, i64)>> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let ranges = conn
        .prepare("SELECT first, last FROM _jazz_counter_totals_v1 ORDER BY first")
        .ok()?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    Some(ranges)
}

/// The core records where it stored updates of counters that builds before
/// jazz#6810 could misread: one range per open, from its first such update
/// to its last, so versions an older build wrote in between stay outside.
/// A counter every version reads alike and the genesis declares needs none.
#[test]
fn the_core_records_where_later_counters_hold_totals() {
    let newest = |path: &Path| -> i64 {
        let conn = rusqlite::Connection::open(path).unwrap();
        let later: String = conn
            .query_row(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name GLOB 'later*' \
                 AND name NOT GLOB '*__h' ORDER BY length(name)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let newest = format!("SELECT MAX(_clock) FROM \"{later}\"");
        conn.query_row(&newest, [], |row| row.get(0)).unwrap()
    };
    let app = App::new(ColumnType::BigInt, &[N::Absent, N::Counter]);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("core.sqlite");
    let mut expected = Vec::new();
    for life in 1..=3 {
        let core = app.core(&path);
        if life == 1 {
            app.admit_into(&core);
        }
        assert_eq!(
            totals(&path).unwrap_or_default(),
            expected,
            "an open adds nothing"
        );
        let servers = [&core];
        let row = app.insert(&servers, 1, "later", 10);
        assert_eq!(
            totals(&path).unwrap_or_default(),
            expected,
            "nor does an insert"
        );
        let client = app.client(&core, 1);
        let set = |n| {
            app.set(&client, "later", row, n);
            pump(&servers, &client.db);
            newest(&path)
        };
        let first = set(11);
        set(12);
        app.insert(&servers, 1, "later", 5);
        let last = set(13);
        assert!(first < last);
        expected.push((first, last));
        assert_eq!(totals(&path).as_ref(), Some(&expected), "life {life}");
    }

    let app = App::new(ColumnType::BigInt, &[N::Counter]);
    let path = dir.path().join("genesis.sqlite");
    let core = app.core(&path);
    assert_eq!(concurrent(&app, &[&core], 0, "docs"), 18);
    assert_eq!(totals(&path), None);
}

/// A range covers the core's commit even when it noted a later position
/// first: a transaction staged its first such update and was dropped, then
/// the clock stepped back, so the update that commits lands below the
/// position the dropped one was drawn at.
///
/// ```text
/// clock  9 s: stage, drop      5 s: stage, commit
/// range                        [5 s, 5 s]
/// ```
#[test]
fn a_dropped_transaction_and_a_clock_set_back_leave_the_commit_in_a_range() {
    const START_MS: u64 = 1_800_000_000_000;
    let app = App::new(ColumnType::BigInt, &[N::Absent, N::Counter]);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("core.sqlite");
    let clock = Rc::new(std::cell::Cell::new(START_MS));
    let read = clock.clone();
    let core = block_on(Db::open_at(
        config(app.versions[0].clone(), NodeUuid::from_bytes([0xc0; 16]))
            .with_clock(move || read.get()),
        &path,
        FileOptions::default(),
    ))
    .unwrap();
    block_on(core.set_authority()).unwrap();
    app.admit_into(&core);
    let later = block_on(core.register_schema_view(app.versions[1].clone())).unwrap();
    let n = |n| BTreeMap::from([("n".to_owned(), number(&app.ty, n))]);
    let mut cells = n(1);
    cells.insert("title".to_owned(), Value::String("a".to_owned()));
    let row = block_on(later.insert("later", cells, InsertOptions::default()))
        .unwrap()
        .row_uuid();
    let stage = |value| {
        let open = OpenTransactionId::new();
        block_on(later.begin_mergeable(open)).unwrap();
        block_on(
            later
                .tx_ref(open)
                .update("later", row, n(value), Default::default()),
        )
        .unwrap();
        open
    };
    clock.set(START_MS + 9_000);
    later.abandon_transaction_handle(stage(2)).unwrap();
    clock.set(START_MS + 5_000);
    let at = block_on(later.commit_mergeable_handle(stage(3))).unwrap().0 as i64;
    drop((later, core));
    let ranges = totals(&path).unwrap();
    assert!(
        ranges
            .iter()
            .any(|(first, last)| (*first..=*last).contains(&at)),
        "{at} is in none of {ranges:?}"
    );
}

/// `counter_totals.v1` as a store holds it: the table's definition, and a
/// range written by hand, which a later open keeps and adds its own after.
#[test]
fn the_counter_totals_table_is_pinned() {
    let app = App::new(ColumnType::BigInt, &[N::Absent, N::Counter]);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("core.sqlite");
    let count = |core: &Db| assert_eq!(concurrent(&app, &[core], 1, "later"), 18);
    {
        let core = app.core(&path);
        app.admit_into(&core);
        count(&core);
    }
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        let sql: String = conn
            .query_row(
                "SELECT sql FROM sqlite_master WHERE name = '_jazz_counter_totals_v1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            sql,
            "CREATE TABLE _jazz_counter_totals_v1 (first INTEGER PRIMARY KEY, last INTEGER NOT \
             NULL)"
        );
        conn.execute_batch(
            "DELETE FROM _jazz_counter_totals_v1; \
             INSERT INTO _jazz_counter_totals_v1 (first, last) VALUES (3, 7);",
        )
        .unwrap();
    }
    count(&app.core(&path));
    let ranges = totals(&path).unwrap();
    assert_eq!(ranges.len(), 2, "{ranges:?}");
    assert_eq!(ranges[0], (3, 7));
}

/// `pending_versions.v1` as a client's store holds it: one row of
/// `_jazz_meta`, a blob of the pending commit's tx and its version's id. One
/// written by hand decides whether the commit is sent.
#[test]
fn the_pending_versions_row_is_pinned() {
    let app = App::new(ColumnType::BigInt, &[N::Plain, N::Counter]);
    let dir = tempfile::tempdir().unwrap();
    let core = app.core(&dir.path().join("core.sqlite"));
    app.admit_into(&core);
    let servers = [&core];
    for (by_hand, refused) in [(0, 1), (1, 0)] {
        let row = app.insert(&servers, 0, "docs", 100);
        let path = dir.path().join(format!("client-{by_hand}.sqlite"));
        let node = next_node();
        let open = |at| {
            let config = app.config(at, node);
            block_on(Db::open_at(config, &path, FileOptions::default())).unwrap()
        };
        {
            let client = app.attach(open(0), &servers, 0);
            app.set(&client, "docs", row, 101);
        }
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            let stored: Vec<u8> = conn
                .query_row(
                    "SELECT v FROM _jazz_meta WHERE k = 'pending_versions.v1' \
                     AND typeof(v) = 'blob'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            let (tx, version) = stored.split_at(8);
            assert_ne!(tx, [0; 8]);
            assert_eq!(version, app.versions[0].version_id().as_bytes());
            let mut written = tx.to_vec();
            written.extend(app.versions[by_hand].version_id().as_bytes());
            conn.execute(
                "UPDATE _jazz_meta SET v = ?1 WHERE k = 'pending_versions.v1'",
                [written],
            )
            .unwrap();
        }
        let db = open(1);
        db.track_upstream_rejections();
        for _ in 0..4 {
            block_on(db.tick()).unwrap();
        }
        assert_eq!(rejections(&db).len(), refused, "made under {by_hand}");
    }
}

/// A client's link that keeps the commits it sent.
struct Tapped {
    inner: Box<dyn Transport>,
    sent: Rc<RefCell<Vec<SyncMessage>>>,
}

impl Transport for Tapped {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.sent.borrow_mut().push(message.clone());
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inner.try_recv()
    }
}

/// A cross-shard part names no version, so a shard refuses its update of a
/// number versions disagree on, and takes one they agree on.
#[test]
fn a_part_updates_no_number_that_versions_disagree_on() {
    use N::{Absent, Counter, Plain};
    for (declared, taken) in [
        (&[Absent, Counter][..], true),
        (&[Absent, Counter, Plain], false),
        (&[Plain, Counter], false),
    ] {
        let app = App::new(ColumnType::BigInt, declared);
        let dir = tempfile::tempdir().unwrap();
        let core = app.core(&dir.path().join("core.sqlite"));
        app.admit_into(&core);
        let servers = [&core];
        let row = app.insert(&servers, 1, "docs", 100);
        let client = app.client(&core, 1);
        let sent = Rc::new(RefCell::new(Vec::new()));
        let bundle = block_on(core.publish_bundle(app.versions[1].public_schema())).unwrap();
        let (client_side, server_side) = duplex();
        let _up = block_on(client.db.connect_upstream(Box::new(Tapped {
            inner: client_side,
            sent: sent.clone(),
        })));
        block_on(core.accept_pinned_subscriber(
            server_side,
            AuthorSubject::SYSTEM,
            None,
            Some(bundle),
        ))
        .unwrap();
        pump(&servers, &client.db);
        app.set(&client, "docs", row, 101);
        // Sent, but not taken by the core.
        block_on(client.db.tick()).unwrap();
        let sent = sent.borrow();
        let commit = sent.iter().find_map(|message| match message {
            SyncMessage::Commit {
                id, ops, acting, ..
            } => Some((id, ops, acting)),
            _ => None,
        });
        let Some((id, ops, acting)) = commit else {
            panic!("no commit among {sent:?}");
        };
        let checked = block_on(core.check_part(
            AuthorSubject::SYSTEM,
            None,
            acting.clone(),
            (*id.node.as_bytes(), id.time.0),
            ops.clone(),
        ));
        assert_eq!(checked.is_ok(), taken, "{declared:?}: {checked:?}");
        if let Err(error) = checked {
            assert!(error.message.contains("`docs.n`"), "{error:?}");
        }
    }
}

/// A thin client keeps no store: its write runs on the core through its own
/// version's view, whose reading of the number it is. Its updates count, or
/// replace, as that version declares, beside another version's.
#[test]
fn a_thin_client_writes_by_its_own_version() {
    use N::{Absent, Counter, Plain};
    for ty in NUMBERS {
        for declared in [&[Absent, Counter][..], &[Plain, Counter], &[Counter, Plain]] {
            let app = App::new(ty.clone(), declared);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("core.sqlite");
            for life in 1..=2 {
                let core = app.core(&path);
                if life == 1 {
                    app.admit_into(&core);
                }
                let servers = [&core];
                let row = app.insert(&servers, 1, "docs", 100);
                let writer = app.client(&core, 1);
                app.set(&writer, "docs", row, 103);
                let bundle =
                    block_on(core.publish_bundle(app.versions[1].public_schema())).unwrap();
                let thin = block_on(core.pinned_view(app.versions[1].version_id(), Some(&bundle)))
                    .unwrap()
                    .expect("an admitted version");
                let cells = BTreeMap::from([("n".to_owned(), number(&ty, 110))]);
                block_on(thin.update("docs", row, cells, Default::default())).unwrap();
                assert_eq!(read(&thin, "docs", row), 110);
                pump(&servers, &writer.db);
                assert_eq!(rejections(&writer.db), [""; 0]);
                // The client changed 100 to 103 before it saw the 110.
                let expected = if declared[1] == Counter { 113 } else { 103 };
                assert_eq!(
                    read(&thin, "docs", row),
                    expected,
                    "{ty:?} {declared:?} life {life}"
                );
            }
        }
    }
}

/// A link of this build, which loses the commits it is to send while
/// `losing`.
struct Current {
    inner: Box<dyn Transport>,
    losing: bool,
}

impl Transport for Current {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if self.losing && matches!(message, SyncMessage::Commit { .. }) {
            return Ok(());
        }
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inner.try_recv()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        jazz::wire::current_wire_features()
    }

    fn features_known(&self) -> bool {
        true
    }
}

fn connect_current(client: &Db, server: &Db, losing: bool) -> Upstream {
    let current = |inner, losing| Box::new(Current { inner, losing });
    let (client_side, server_side) = duplex();
    let up = block_on(client.connect_upstream(current(client_side, losing)));
    block_on(server.accept_subscriber(current(server_side, false), AuthorSubject::SYSTEM)).unwrap();
    up
}

/// The store at `path`, opened by a host that doesn't know the app's schema.
fn open_without_tables(path: &Path, node: NodeUuid) -> Db {
    let config = config(compile_schema(&Schema::default()), node);
    let db = block_on(Db::open_at(config, path, FileOptions::default())).unwrap();
    block_on(db.become_replica()).unwrap();
    db.track_upstream_rejections();
    db
}

/// A store opened without tables uploads an offline update of a number as
/// the version it was made under means it, whether the server had the next
/// version before the update, after it, or got it between two connections of
/// this store.
#[test]
fn a_store_opened_without_tables_uploads_a_number_as_its_writer_meant_it() {
    use N::{Counter, Plain};
    for declared in [[Plain, Counter], [Counter, Plain]] {
        for admitted in ["before", "after", "while connected"] {
            let app = App::new(ColumnType::BigInt, &declared);
            let dir = tempfile::tempdir().unwrap();
            let core = app.core(&dir.path().join("core.sqlite"));
            if admitted == "before" {
                app.admit_into(&core);
            }
            let servers = [&core];
            let row = app.insert(&servers, 0, "docs", 100);
            let path = dir.path().join("client.sqlite");
            let node = next_node();
            {
                let config = app.config(0, node);
                let db = block_on(Db::open_at(config, &path, FileOptions::default())).unwrap();
                app.set(&app.attach(db, &servers, 0), "docs", row, 101);
            }
            if admitted == "after" {
                app.admit_into(&core);
            }
            let db = open_without_tables(&path, node);
            if admitted == "while connected" {
                let up = connect_current(&db, &core, true);
                pump(&servers, &db);
                app.admit_into(&core);
                pump(&servers, &db);
                assert_eq!(db.pending_upload_count(), 1);
                drop(up);
            }
            let _up = connect_current(&db, &core, false);
            pump(&servers, &db);
            let case = format!("{declared:?}, version 1 admitted {admitted}");
            assert_eq!(rejections(&db), [""; 0], "{case}");
            assert_eq!(db.pending_upload_count(), 0, "{case}");
            assert_eq!(read(&app.client(&core, 1).db, "docs", row), 101, "{case}");
        }
    }
}

/// Where unsent updates of two versions mean a number differently, no one
/// version reads both right: a store opened without tables keeps them all. So
/// it does where the newest was made under a version without the number.
#[test]
fn a_store_opened_without_tables_keeps_numbers_no_one_version_reads_right() {
    use N::{Absent, Counter, Plain};
    for (declared, first, then) in [
        (vec![Plain, Counter], 0, 1),
        (vec![Counter, Plain], 0, 1),
        (vec![Absent, Plain, Counter], 1, 0),
    ] {
        let app = App::new(ColumnType::BigInt, &declared);
        let dir = tempfile::tempdir().unwrap();
        let core = app.core(&dir.path().join("core.sqlite"));
        app.admit_into(&core);
        let servers = [&core];
        let row = app.insert(&servers, first, "docs", 100);
        let path = dir.path().join("client.sqlite");
        let node = next_node();
        {
            let config = app.config(first, node);
            let db = block_on(Db::open_at(config, &path, FileOptions::default())).unwrap();
            app.set(&app.attach(db, &servers, first), "docs", row, 101);
        }
        {
            let config = app.config(then, node);
            let db = block_on(Db::open_at(config, &path, FileOptions::default())).unwrap();
            let mut cells = BTreeMap::from([("title".to_owned(), Value::String("b".to_owned()))]);
            if declared[then] != Absent {
                cells.insert("n".to_owned(), number(&app.ty, 7));
            }
            block_on(db.insert("docs", cells, InsertOptions::default())).unwrap();
        }
        let db = open_without_tables(&path, node);
        let _up = connect_current(&db, &core, false);
        pump(&servers, &db);
        assert_eq!(rejections(&db), [""; 0], "{declared:?}");
        assert_eq!(db.pending_upload_count(), 2, "{declared:?}");
        assert_eq!(
            read(&app.client(&core, first).db, "docs", row),
            100,
            "{declared:?}"
        );
    }
}

/// An older build didn't record which version wrote an update. Where the
/// app's versions mean its number differently, a store opened without tables
/// keeps it: no server could be told how to read it.
#[test]
fn a_store_opened_without_tables_keeps_a_number_of_an_unknown_version() {
    use N::{Counter, Plain};
    for declared in [[Plain, Counter], [Counter, Plain]] {
        let app = App::new(ColumnType::BigInt, &declared);
        let dir = tempfile::tempdir().unwrap();
        let core = app.core(&dir.path().join("core.sqlite"));
        app.admit_into(&core);
        let servers = [&core];
        let row = app.insert(&servers, 0, "docs", 100);
        let path = dir.path().join("client.sqlite");
        let node = next_node();
        {
            let config = app.config(0, node);
            let db = block_on(Db::open_at(config, &path, FileOptions::default())).unwrap();
            app.set(&app.attach(db, &servers, 0), "docs", row, 101);
        }
        let forget = "DELETE FROM _jazz_meta WHERE k = 'pending_versions.v1'";
        let forgotten = rusqlite::Connection::open(&path)
            .unwrap()
            .execute(forget, []);
        assert_eq!(forgotten.unwrap(), 1);
        let db = open_without_tables(&path, node);
        let _up = connect_current(&db, &core, false);
        pump(&servers, &db);
        assert_eq!(rejections(&db), [""; 0], "{declared:?}");
        assert_eq!(db.pending_upload_count(), 1, "{declared:?}");
        assert_eq!(
            read(&app.client(&core, 1).db, "docs", row),
            100,
            "{declared:?}"
        );
    }
}
