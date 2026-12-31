//! Stores without tables opened under the app's current version alone, by
//! what its tooling computed (`DbConfig::with_current_version`), beside
//! servers, relays and clients that admitted the app's whole history.

use crate::common;

use std::collections::BTreeMap;
use std::path::Path;

use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};
use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, InsertOptions, Migrations, ReadOpts, Reason,
    RemoteLinkHint, SubscriptionStream, SyncMessage, Transport, Upstream, block_on,
    current_version,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{LensOp, MigrationLens, TableLens};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};
use jazz::wire::{TransportError, WireFeatures, current_wire_features};

fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn docs() -> TableSchemaBuilder {
    TableSchemaBuilder::new("docs").policies(allow_all_policies())
}

fn rank(table: TableSchemaBuilder) -> TableSchemaBuilder {
    table.column_with_default("rank", ColumnType::BigInt, jazz::tools::Value::BigInt(7))
}

fn compiled(table: TableSchemaBuilder) -> JazzSchema {
    compile_schema(&SchemaBuilder::new().table(table).build())
}

/// The app's versions: `docs(title, old)`; `title` renamed to `name` and
/// `rank` added; `old` dropped (older versions read "gone") and `name`
/// copied to `label`; `note` added.
fn versions() -> Vec<JazzSchema> {
    let named = |old: bool| {
        let table = docs().column("name", ColumnType::Text);
        rank(if old {
            table.column("old", ColumnType::Text)
        } else {
            table
        })
    };
    let copied = || named(false).column("label", ColumnType::Text);
    vec![
        compiled(
            docs()
                .column("title", ColumnType::Text)
                .column("old", ColumnType::Text),
        ),
        compiled(named(true)),
        compiled(copied()),
        compiled(copied().nullable_column("note", ColumnType::Text)),
    ]
}

fn lenses(versions: &[JazzSchema]) -> Vec<MigrationLens> {
    let ops = vec![
        vec![
            LensOp::RenameColumn {
                from: "title".into(),
                to: "name".into(),
            },
            LensOp::AddColumn {
                column: "rank".into(),
                default: Value::I64(7),
            },
        ],
        vec![
            LensOp::DropColumn {
                column: "old".into(),
                backwards_default: text("gone"),
            },
            LensOp::CopyColumn {
                from: "name".into(),
                to: "label".into(),
            },
        ],
        vec![LensOp::AddColumn {
            column: "note".into(),
            default: Value::Nullable(None),
        }],
    ];
    ops.into_iter()
        .enumerate()
        .map(|(at, ops)| {
            let table = TableLens {
                source_table: "docs".into(),
                target_table: "docs".into(),
                ops,
            };
            let (from, to) = (versions[at].version_id(), versions[at + 1].version_id());
            MigrationLens::new(from, to, vec![table]).unwrap()
        })
        .collect()
}

fn config(at: usize, node: u8, alone: bool) -> DbConfig {
    let versions = versions();
    let lenses = lenses(&versions);
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author: AuthorSubject::SYSTEM,
    };
    let schema = versions[at].clone();
    let migrations = Migrations {
        schemas: versions[..at].to_vec(),
        lenses: lenses[..at].to_vec(),
    };
    let config = DbConfig::new(schema.clone(), identity)
        .with_migrations(migrations.schemas.clone(), migrations.lenses.clone());
    if !alone {
        return config;
    }
    // As the app ships it: through its encoding.
    let current = block_on(current_version(&schema, &migrations)).unwrap();
    let encoded = serde_json::to_vec(&current).unwrap();
    config.with_current_version(serde_json::from_slice(&encoded).unwrap())
}

/// The authority, holding the first `count` versions.
fn core(count: usize) -> Db {
    let (versions, node) = (versions(), 0xc0);
    let core = block_on(Db::open(config(0, node, false))).unwrap();
    block_on(core.set_authority()).unwrap();
    let lenses = lenses(&versions);
    for at in 1..count {
        block_on(core.admit_schema_with_lenses(versions[at].clone(), &lenses[at - 1..at])).unwrap();
    }
    core
}

fn memory(at: usize, node: u8) -> Db {
    let db = block_on(Db::open(config(at, node, true))).unwrap();
    assert_eq!(db.skipped_versions_for_test(), at, "opened alone");
    block_on(db.become_replica()).unwrap();
    db
}

/// A client that admits the app's whole history.
fn whole(at: usize, node: u8) -> Db {
    let db = block_on(Db::open(config(at, node, false))).unwrap();
    block_on(db.become_replica()).unwrap();
    db
}

fn file(at: usize, node: u8, alone: bool, path: &Path) -> Db {
    let config = config(at, node, alone);
    let db = block_on(Db::open_at(config, path, FileOptions::default())).unwrap();
    block_on(db.become_replica()).unwrap();
    db
}

/// `db` as a browser's tab, whose worker keeps its writes.
fn tab(db: Db) -> Db {
    block_on(db.set_non_durable_client());
    block_on(db.set_remote_link_hint(RemoteLinkHint::Live));
    db
}

/// A link that says it negotiated this build's features, as a real one does.
struct Current(Box<dyn Transport>);

impl Transport for Current {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.0.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.0.try_recv()
    }

    fn features(&self) -> WireFeatures {
        current_wire_features()
    }
}

struct Link {
    _up: Upstream,
    _held: SubscriptionStream,
}

/// Connect `client` to the last of `servers` and subscribe to `docs`.
fn attach(client: &Db, servers: &[&Db]) -> Link {
    client.track_upstream_rejections();
    let (client_side, server_side) = duplex();
    let up = block_on(client.connect_upstream(Box::new(Current(client_side))));
    let server = servers.last().unwrap();
    block_on(server.accept_subscriber(Box::new(Current(server_side)), AuthorSubject::SYSTEM))
        .unwrap();
    pump(client, servers);
    let all = client.prepare_query(&Query::from("docs")).unwrap();
    let held = block_on(client.subscribe(&all, ReadOpts::default())).unwrap();
    pump(client, servers);
    Link {
        _up: up,
        _held: held,
    }
}

fn pump(client: &Db, servers: &[&Db]) {
    for _ in 0..12 {
        block_on(client.tick()).unwrap();
        for server in servers.iter().rev().chain(servers) {
            block_on(server.tick()).unwrap();
        }
    }
    block_on(client.tick()).unwrap();
    let rejected = client.take_upstream_rejections();
    assert!(rejected.is_empty(), "{rejected:?}");
}

fn insert(db: &Db, cells: &[(&str, &str)]) -> RowUuid {
    let cells: BTreeMap<_, _> = cells
        .iter()
        .map(|(name, value)| ((*name).to_owned(), text(value)))
        .collect();
    block_on(db.insert("docs", cells, InsertOptions::default()))
        .unwrap()
        .row_uuid()
}

fn set(db: &Db, row: RowUuid, column: &str, value: &str) {
    let cells = BTreeMap::from([(column.to_owned(), text(value))]);
    block_on(db.update("docs", row, cells, Default::default())).unwrap();
}

fn read(db: &Db, row: RowUuid, columns: &[&str]) -> Vec<String> {
    let all = db.prepare_query(&Query::from("docs")).unwrap();
    let rows = block_on(db.all(&all, ReadOpts::default())).unwrap();
    let found = rows.iter().find(|found| found.row_uuid() == row);
    let found = found.unwrap_or_else(|| panic!("{row:?} is not among {} rows", rows.len()));
    columns
        .iter()
        .map(|column| {
            let mut value = found.cell(column).unwrap();
            while let Value::Nullable(Some(inner)) = value {
                value = *inner;
            }
            match value {
                Value::String(text) => text,
                Value::I64(n) => n.to_string(),
                Value::Nullable(None) => "null".to_owned(),
                other => format!("{other:?}"),
            }
        })
        .collect()
}

/// alice runs the first build, bob the current one, opened alone. Each reads
/// the other's rows and edits by its own names: a rename shares the column,
/// an older row reads the added column's default and the copy, a newer row
/// gives the dropped column its backwards default. bob is sent no version.
///
/// ```text
/// alice (v1) ── insert, update ──► core ◄── insert, update ── bob (v3 alone)
/// ```
#[test]
fn a_client_opened_alone_shares_rows_with_an_older_client() {
    let core = core(3);
    let alice = whole(0, 1);
    let _alice = attach(&alice, &[&core]);
    let old = insert(&alice, &[("title", "a"), ("old", "x")]);
    pump(&alice, &[&core]);

    let bob = memory(2, 2);
    let _bob = attach(&bob, &[&core]);
    assert_eq!(bob.skipped_versions_for_test(), 2, "no version was sent");
    let columns = ["name", "label", "rank"];
    assert_eq!(read(&bob, old, &columns), ["a", "a", "7"]);

    let new = insert(&bob, &[("name", "b"), ("label", "l")]);
    set(&bob, old, "name", "a2");
    pump(&bob, &[&core]);
    pump(&alice, &[&core]);
    assert_eq!(read(&alice, new, &["title", "old"]), ["b", "gone"]);
    assert_eq!(read(&alice, old, &["title", "old"]), ["a2", "x"]);

    set(&alice, new, "title", "b2");
    pump(&alice, &[&core]);
    pump(&bob, &[&core]);
    assert_eq!(read(&bob, new, &columns), ["b2", "l", "7"]);
}

/// A server deploys the next version while bob, opened alone, is connected:
/// he is sent it, keeps reading by his own, and carol, who runs it, sees his
/// writes. The same with bob joining a server already ahead of him, as after
/// an app went back to its earlier version.
#[test]
fn a_client_opened_alone_syncs_with_a_server_holding_a_newer_version() {
    for ahead in [false, true] {
        let core = core(if ahead { 4 } else { 3 });
        let bob = memory(2, 2);
        let _bob = attach(&bob, &[&core]);
        if !ahead {
            let (versions, at) = (versions(), 3);
            let lenses = lenses(&versions);
            block_on(core.admit_schema_with_lenses(versions[at].clone(), &lenses[at - 1..at]))
                .unwrap();
            pump(&bob, &[&core]);
        }
        let row = insert(&bob, &[("name", "b"), ("label", "l")]);
        pump(&bob, &[&core]);
        let carol = memory(3, 3);
        let _carol = attach(&carol, &[&core]);
        assert_eq!(read(&carol, row, &["name", "note"]), ["b", "null"]);
        set(&carol, row, "note", "n");
        set(&carol, row, "name", "c");
        pump(&carol, &[&core]);
        pump(&bob, &[&core]);
        assert_eq!(read(&bob, row, &["name", "label"]), ["c", "l"]);
        assert_eq!(read(&carol, row, &["name", "note"]), ["c", "n"]);
    }
}

/// bob's page is newer than its server, which has yet to deploy his version.
/// Opened alone, he fares as when he admits the whole history: his reads wait
/// and his write is refused, because his version is not deployed. Once it is,
/// the same page is sent the server's row, and its next write arrives: carol,
/// on the server's earlier version, reads it by hers.
///
/// ```text
/// bob (v4 alone) ── insert ──► core (v1..v3): refused
///                              core deploys v4
/// bob (v4 alone) ── insert ──► core ──► carol (v3)
/// ```
#[test]
fn a_client_opened_alone_ahead_of_its_server_writes_once_it_deploys() {
    for alone in [false, true] {
        let core = core(3);
        let carol = whole(2, 3);
        let _carol = attach(&carol, &[&core]);
        let before = insert(&carol, &[("name", "a"), ("label", "l")]);
        pump(&carol, &[&core]);

        let bob = if alone { memory(3, 2) } else { whole(3, 2) };
        let _bob = attach(&bob, &[&core]);
        let count = |db: &Db| {
            let all = db.prepare_query(&Query::from("docs")).unwrap();
            block_on(db.all(&all, ReadOpts::default())).unwrap().len()
        };
        assert_eq!(count(&bob), 0, "his read waits for the deploy");
        insert(&bob, &[("name", "early"), ("label", "m")]);
        for _ in 0..12 {
            block_on(bob.tick()).unwrap();
            block_on(core.tick()).unwrap();
        }
        let refused = bob.take_upstream_rejections();
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert_eq!(
            refused[0].error.reason,
            Some(Reason::SchemaVersionNotDeployed)
        );

        let (versions, at) = (versions(), 3);
        let lenses = lenses(&versions);
        block_on(core.admit_schema_with_lenses(versions[at].clone(), &lenses[at - 1..at])).unwrap();
        pump(&bob, &[&core]);
        assert_eq!(read(&bob, before, &["name", "note"]), ["a", "null"]);
        let row = insert(&bob, &[("name", "b"), ("label", "m"), ("note", "n")]);
        pump(&bob, &[&core]);
        pump(&carol, &[&core]);
        assert_eq!(read(&carol, row, &["name", "label"]), ["b", "m"]);
        assert_eq!(read(&bob, row, &["name", "note"]), ["b", "n"]);
        assert_eq!([count(&carol), count(&bob)], [2, 2], "not the refused one");
    }
}

/// A shared worker opened alone on a file serves alice's tab of the first
/// build, with writes she made before she reached it, and bob's of the
/// current one: the worker admits her version when she joins, and loses
/// neither's rows, online or not.
///
/// ```text
/// alice (v1 tab, unsent) ─┐
///                         ├─► worker (v3 alone, file) ──► core
/// bob (v3 tab alone) ─────┘
/// ```
#[test]
fn a_worker_opened_alone_serves_a_tab_of_an_older_build() {
    let core = core(3);
    let dir = tempfile::tempdir().unwrap();
    let worker = file(2, 9, true, &dir.path().join("worker.sqlite"));
    assert_eq!(
        worker.skipped_versions_for_test(),
        0,
        "a file holds every version"
    );
    let _worker = attach(&worker, &[&core]);
    let bob = memory(2, 2);
    let _bob = attach(&bob, &[&core, &worker]);
    let new = insert(&bob, &[("name", "b"), ("label", "l")]);
    pump(&bob, &[&core, &worker]);
    assert_eq!(bob.skipped_versions_for_test(), 2, "he was sent none");

    let alice = whole(0, 1);
    let old = insert(&alice, &[("title", "a"), ("old", "x")]);
    let _alice = attach(&alice, &[&core, &worker]);
    assert_eq!(read(&alice, new, &["title", "old"]), ["b", "gone"]);
    pump(&bob, &[&core, &worker]);
    assert_eq!(read(&bob, old, &["name", "label"]), ["a", "a"]);
    let carol = memory(2, 3);
    let _carol = attach(&carol, &[&core]);
    assert_eq!(read(&carol, old, &["name", "label"]), ["a", "a"]);
}

/// The same with a worker that keeps its store in memory, so it opened alone:
/// it admits alice's version when she joins, and only then.
#[test]
fn a_worker_in_memory_admits_an_older_tabs_version_when_it_joins() {
    let core = core(3);
    let worker = memory(2, 9);
    let _worker = attach(&worker, &[&core]);
    let bob = memory(2, 2);
    let _bob = attach(&bob, &[&core, &worker]);
    let new = insert(&bob, &[("name", "b"), ("label", "l")]);
    pump(&bob, &[&core, &worker]);
    assert_eq!(worker.skipped_versions_for_test(), 2);

    let alice = whole(0, 1);
    let old = insert(&alice, &[("title", "a"), ("old", "x")]);
    let _alice = attach(&alice, &[&core, &worker]);
    assert_eq!(worker.skipped_versions_for_test(), 0, "her version is held");
    assert_eq!(read(&alice, new, &["title", "old"]), ["b", "gone"]);
    pump(&bob, &[&core, &worker]);
    assert_eq!(read(&bob, old, &["name", "label", "rank"]), ["a", "a", "7"]);
}

/// alice's tab of the first build inserts through a worker opened alone and
/// now offline: bob's current tab reads the later columns her insert left
/// out by their defaults and copies, from the worker's own rows.
#[test]
fn a_worker_opened_alone_fills_the_columns_an_older_tab_leaves_out() {
    for alone in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let worker = file(3, 9, alone, &dir.path().join("worker.sqlite"));
        let core = core(4);
        let link = attach(&worker, &[&core]);
        assert!(worker.detach_connection(&link._up));
        block_on(worker.set_remote_link_hint(RemoteLinkHint::Failed));
        let alice = tab(whole(0, 1));
        let _alice = attach(&alice, &[&worker]);
        let row = insert(&alice, &[("title", "a"), ("old", "x")]);
        pump(&alice, &[&worker]);
        let columns = ["name", "label", "rank", "note"];
        let expected = ["a", "a", "7", "null"];
        assert_eq!(read(&worker, row, &columns), expected, "worker, {alone}");
        let bob = tab(memory(3, 2));
        let _bob = attach(&bob, &[&worker]);
        assert_eq!(read(&bob, row, &columns), expected, "bob, {alone}");
    }
}

/// alice writes offline into a file, opened alone or not, under version
/// `from`; her app updates (or goes back) to `to` before she is online. Her
/// writes are read right away, and reach a server and bob.
#[test]
fn offline_writes_survive_the_app_moving_to_another_version() {
    for (from, to, alone) in [
        (0, 2, false),
        (1, 2, false),
        (1, 3, true),
        (2, 3, true),
        (2, 2, true),
        (3, 2, true),
        (2, 1, true),
    ] {
        let label = format!("{from} to {to}, alone {alone}");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alice.sqlite");
        let title = |at: usize| if at == 0 { "title" } else { "name" };
        let extra = |at: usize| if at < 2 { "old" } else { "label" };
        let row = {
            let alice = file(from, 1, alone, &path);
            let row = insert(&alice, &[(title(from), "a"), (extra(from), "x")]);
            set(&alice, row, title(from), "a2");
            row
        };
        let alice = file(to, 1, true, &path);
        assert_eq!(alice.skipped_versions_for_test(), 0, "{label}");
        assert_eq!(read(&alice, row, &[title(to)]), ["a2"], "{label}");
        let core = core(4);
        let _alice = attach(&alice, &[&core]);
        let bob = memory(2, 2);
        let _bob = attach(&bob, &[&core]);
        assert_eq!(read(&bob, row, &["name"]), ["a2"], "{label}");
        // An older version's insert fills the copy; its update does not.
        let copied = if from < 2 { "a" } else { "x" };
        assert_eq!(read(&bob, row, &["label"]), [copied], "{label}");
        let carol = whole(0, 3);
        let _carol = attach(&carol, &[&core]);
        let old = if from < 2 { "x" } else { "gone" };
        assert_eq!(read(&carol, row, &["title", "old"]), ["a2", old], "{label}");
    }
}

/// The app's versions as `level` goes from optional to required (a stored
/// null then reads as 3), and `note` is added after that.
fn leveled() -> (Vec<JazzSchema>, Vec<MigrationLens>) {
    let table = |optional: bool| {
        let table = docs().column("name", ColumnType::Text);
        let table = match optional {
            true => table.nullable_column("level", ColumnType::BigInt),
            false => table.column("level", ColumnType::BigInt),
        };
        table.composite_index(["level", "name"])
    };
    let versions = vec![
        compiled(table(true)),
        compiled(table(false)),
        compiled(table(false).nullable_column("note", ColumnType::Text)),
    ];
    let steps = [
        LensOp::RequireColumn {
            column: "level".into(),
            default: Value::I64(3),
        },
        LensOp::AddColumn {
            column: "note".into(),
            default: Value::Nullable(None),
        },
    ];
    let lenses = steps.into_iter().enumerate().map(|(at, op)| {
        let table = TableLens {
            source_table: "docs".into(),
            target_table: "docs".into(),
            ops: vec![op],
        };
        let (from, to) = (versions[at].version_id(), versions[at + 1].version_id());
        MigrationLens::new(from, to, vec![table]).unwrap()
    });
    let lenses = lenses.collect();
    (versions, lenses)
}

/// alice's first build leaves the optional `level` empty; bob's build, which
/// requires it, opened alone. He finds her row by the default and she still
/// reads it as empty, also through his in-memory worker, which admits her
/// version when she joins.
#[test]
fn a_client_opened_alone_reads_an_older_versions_nulls_as_the_default() {
    let (versions, lenses) = leveled();
    let open = |at: usize, node: u8, alone: bool| {
        let node = NodeUuid::from_bytes([node; 16]);
        let author = AuthorSubject::SYSTEM;
        let migrations = Migrations {
            schemas: versions[..at].to_vec(),
            lenses: lenses[..at].to_vec(),
        };
        let mut config = DbConfig::new(versions[at].clone(), DbIdentity { node, author })
            .with_migrations(migrations.schemas.clone(), migrations.lenses.clone());
        if alone {
            let current = block_on(current_version(&versions[at], &migrations)).unwrap();
            let encoded = serde_json::to_vec(&current).unwrap();
            config = config.with_current_version(serde_json::from_slice(&encoded).unwrap());
        }
        let db = block_on(Db::open(config)).unwrap();
        if alone {
            assert_eq!(db.skipped_versions_for_test(), at);
        }
        db
    };
    let at_level = |db: &Db, level: Value| {
        let query = Query::from("docs").filter(eq(col("level"), lit(level)));
        let query = db.prepare_query(&query).unwrap();
        let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
        rows.iter().map(|row| row.row_uuid()).collect::<Vec<_>>()
    };
    for at in [1, 2] {
        let core = open(at, 0xc0, false);
        block_on(core.set_authority()).unwrap();
        let alice = open(0, 1, false);
        block_on(alice.become_replica()).unwrap();
        let empty = insert(&alice, &[("name", "a")]);
        let _alice = attach(&alice, &[&core]);

        let worker = open(at, 9, true);
        block_on(worker.become_replica()).unwrap();
        let _worker = attach(&worker, &[&core]);
        let bob = open(at, 2, true);
        block_on(bob.become_replica()).unwrap();
        let _bob = attach(&bob, &[&core, &worker]);
        assert_eq!(read(&bob, empty, &["name", "level"]), ["a", "3"]);
        assert_eq!(at_level(&bob, Value::I64(3)), [empty]);
        assert_eq!(bob.skipped_versions_for_test(), at, "he was sent none");

        let carol = open(0, 3, false);
        block_on(carol.become_replica()).unwrap();
        let _carol = attach(&carol, &[&core, &worker]);
        assert_eq!(worker.skipped_versions_for_test(), 0, "her version is held");
        assert_eq!(read(&carol, empty, &["name", "level"]), ["a", "null"]);
        assert_eq!(at_level(&worker, Value::I64(3)), [empty]);
    }
}

/// What the tooling computes is committed with the app and read by later
/// releases, so its encoding is pinned: alice opens by the bytes an earlier
/// build wrote. A change of its meaning takes another `format` (which an
/// older or newer build then ignores, opening along the migrations) and a
/// new fixture beside this one. `JAZZ_UPDATE_FIXTURES=1` writes it.
#[test]
fn the_shipped_encoding_is_pinned() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/current_version_v1.json");
    let versions = versions();
    let migrations = Migrations {
        schemas: versions[..3].to_vec(),
        lenses: lenses(&versions)[..3].to_vec(),
    };
    let current = block_on(current_version(&versions[3], &migrations)).unwrap();
    if std::env::var_os("JAZZ_UPDATE_FIXTURES").is_some() {
        let computed = serde_json::to_string_pretty(&current).unwrap() + "\n";
        std::fs::write(&path, &computed).unwrap();
    }
    let pinned = std::fs::read_to_string(&path).unwrap();
    // By content: the repo's formatter lays the file out its own way.
    assert_eq!(
        serde_json::to_value(&current).unwrap(),
        serde_json::from_str::<serde_json::Value>(&pinned).unwrap()
    );

    let alice = config(3, 0xa1, false).with_current_version(serde_json::from_str(&pinned).unwrap());
    let alice = block_on(Db::open(alice)).unwrap();
    block_on(alice.become_replica()).unwrap();
    assert_eq!(alice.skipped_versions_for_test(), 3);
    let row = insert(&alice, &[("name", "plan"), ("label", "plan")]);
    assert_eq!(read(&alice, row, &["name", "label", "rank"]).len(), 3);
}
