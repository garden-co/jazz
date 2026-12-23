//! A column keeps its merge setting when the store reopens, whichever
//! admitted version declares it. A server core reopens under its genesis
//! schema (#4769), so the columns later versions added are known only from
//! the admitted versions: a merge setting not taken from them leaves the
//! column last-write-wins, and a concurrent text edit the authority accepted
//! disappears with no error.

use crate::common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};

use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};
use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, InsertOptions, ReadOpts, SubscriptionStream, Upstream,
    block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{LensOp, MigrationLens, TableLens};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, HistoryRetention, RowDescriptor, Schema,
    TableName, TableSchema,
};

fn text(name: &str, merge: Option<ColumnMergeStrategy>) -> ColumnDescriptor {
    let column = ColumnDescriptor::new(name, ColumnType::Text);
    match merge {
        Some(strategy) => column.merge_strategy(strategy),
        None => column,
    }
}

fn table(name: &str, columns: Vec<ColumnDescriptor>) -> (TableName, TableSchema) {
    (
        TableName::new(name),
        TableSchema::with_policies(RowDescriptor::new(columns), allow_all_policies()),
    )
}

/// `notes(title markdown)`: the genesis version.
fn genesis() -> JazzSchema {
    compile_schema(&Schema::from([table(
        "notes",
        vec![text("title", Some(ColumnMergeStrategy::Markdown))],
    )]))
}

/// [`genesis`] plus a column `notes.body` and a table `docs(body)`, both
/// merging by `merge`.
fn later(merge: Option<ColumnMergeStrategy>) -> JazzSchema {
    compile_schema(&Schema::from([
        table(
            "notes",
            vec![
                text("title", Some(ColumnMergeStrategy::Markdown)),
                text("body", merge).nullable(),
            ],
        ),
        table("docs", vec![text("body", merge)]),
    ]))
}

/// The step from [`genesis`] to `target`, a [`later`] version.
fn adds(target: &JazzSchema) -> MigrationLens {
    MigrationLens::new(
        genesis().version_id(),
        target.version_id(),
        vec![TableLens {
            source_table: "notes".into(),
            target_table: "notes".into(),
            ops: vec![LensOp::AddColumn {
                column: "body".into(),
                default: Value::Nullable(None),
            }],
        }],
    )
    .unwrap()
}

/// The step between two [`later`] versions, which store the same columns
/// and differ in their merge settings only.
fn same_columns(source: &JazzSchema, target: &JazzSchema) -> MigrationLens {
    let table = |name: &str| TableLens {
        source_table: name.into(),
        target_table: name.into(),
        ops: Vec::new(),
    };
    MigrationLens::new(
        source.version_id(),
        target.version_id(),
        vec![table("docs"), table("notes")],
    )
    .unwrap()
}

/// The versions an app deployed after its genesis, in order.
#[derive(Clone)]
struct Lineage(Vec<JazzSchema>);

impl Lineage {
    fn new(merges: &[Option<ColumnMergeStrategy>]) -> Self {
        Self(merges.iter().map(|merge| later(*merge)).collect())
    }

    fn lenses(&self) -> Vec<MigrationLens> {
        let mut lenses = vec![adds(&self.0[0])];
        lenses.extend(
            self.0
                .windows(2)
                .map(|pair| same_columns(&pair[0], &pair[1])),
        );
        lenses
    }

    fn admit_into(&self, core: &Db) {
        for (schema, lens) in self.0.iter().zip(self.lenses()) {
            // One it holds already is admitted again to no effect.
            block_on(core.admit_schema_with_lenses(schema.clone(), &[lens])).unwrap();
        }
    }
}

/// A node of its own for each client: they are in memory, so one that reused
/// an earlier client's node would number its writes from the start again.
/// Never a server's, whose nodes start with 0xc0 or more.
fn next_node() -> NodeUuid {
    static NODE: AtomicU32 = AtomicU32::new(1);
    let node = NODE.fetch_add(1, Ordering::Relaxed);
    NodeUuid::from_bytes([node.to_be_bytes(); 4].concat().try_into().unwrap())
}

/// A server's node.
fn server_node(node: u8) -> NodeUuid {
    NodeUuid::from_bytes([node; 16])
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

/// The authority's file, opened under its genesis as a server core opens it.
fn core_at(path: &Path) -> Db {
    core_on(&genesis(), path)
}

/// [`core_at`] for an app whose first version is `genesis`.
fn core_on(genesis: &JazzSchema, path: &Path) -> Db {
    let core = block_on(Db::open_at(
        config(genesis.clone(), server_node(0xc0)),
        path,
        FileOptions::default(),
    ))
    .unwrap();
    block_on(core.set_authority()).unwrap();
    core
}

/// A client on the lineage's newest version, subscribed to both tables.
struct Client {
    db: Db,
    _up: Upstream,
    _held: Vec<SubscriptionStream>,
}

/// `servers` is the core and, for a client of a relay, the relay after it.
fn client(servers: &[&Db], lineage: &Lineage) -> Client {
    let node = next_node();
    let (last, before) = lineage.0.split_last().unwrap();
    let mut history = vec![genesis()];
    history.extend(before.iter().cloned());
    let db = block_on(Db::open(
        config(last.clone(), node).with_migrations(history, lineage.lenses()),
    ))
    .unwrap();
    db.track_upstream_rejections();
    let up = match servers {
        [core] => connect_deployed(&db, core, last),
        [.., relay] => connect(&db, relay),
        [] => unreachable!("a client has a server"),
    };
    pump(servers, &db);
    let held = ["notes", "docs"]
        .map(|table| {
            let all = db.prepare_query(&Query::from(table)).unwrap();
            block_on(db.subscribe(&all, ReadOpts::default())).unwrap()
        })
        .into();
    pump(servers, &db);
    Client {
        db,
        _up: up,
        _held: held,
    }
}

/// `client` connected to `core`, pinned to the permissions bundle a
/// deployment of `app` publishes: its session is governed by that version,
/// not by the genesis the core runs under.
fn connect_deployed(client: &Db, core: &Db, app: &JazzSchema) -> Upstream {
    let bundle = block_on(core.publish_bundle(app.public_schema())).unwrap();
    let (client_side, server_side) = duplex();
    let up = block_on(client.connect_upstream(client_side));
    block_on(core.accept_pinned_subscriber(server_side, AuthorSubject::SYSTEM, None, Some(bundle)))
        .unwrap();
    up
}

fn connect(client: &Db, server: &Db) -> Upstream {
    let (client_side, server_side) = duplex();
    let up = block_on(client.connect_upstream(client_side));
    block_on(server.accept_subscriber(server_side, AuthorSubject::SYSTEM)).unwrap();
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

/// `text` as `table.column` takes it.
fn cell(table: &str, column: &str, text: &str) -> (String, Value) {
    let value = Value::String(text.to_owned());
    let value = match (table, column) {
        ("notes", "body") => Value::Nullable(Some(Box::new(value))),
        _ => value,
    };
    (column.to_owned(), value)
}

fn read(db: &Db, table: &str, column: &str, row: RowUuid) -> String {
    let all = db.prepare_query(&Query::from(table)).unwrap();
    let mut value = block_on(db.all(&all, ReadOpts::default()))
        .unwrap()
        .into_iter()
        .find(|current| current.row_uuid() == row)
        .and_then(|current| current.cell(column));
    while let Some(Value::Nullable(Some(inner))) = value {
        value = Some(*inner);
    }
    match value {
        Some(Value::String(text)) => text,
        other => panic!("`{table}.{column}` is {other:?}"),
    }
}

/// Edits of one text that every setting merges differently: Markdown keeps
/// a link's target whole, Html a tag, and last write wins keeps bob's text.
const BASE: &str = r#"[a](http://x.y/z) <p class="a">"#;
const ALICE: &str = r#"[a](http://x.y/q) <p class="b">"#;
const BOB: &str = r#"[a](http://w.y/z) <p id="c" class="a">"#;

fn merged_as(strategy: ColumnMergeStrategy) -> &'static str {
    match strategy {
        ColumnMergeStrategy::Text => r#"[a](http://w.y/q) <p id="c" class="b">"#,
        ColumnMergeStrategy::Markdown => r#"[a](http://w.y/z) <p id="c" class="b">"#,
        ColumnMergeStrategy::Html => r#"[a](http://w.y/q) <p id="c" class="a">"#,
        other => panic!("{other:?} merges no text"),
    }
}

/// A row whose `table.column` holds `text`, written by a client on the
/// lineage's newest version.
fn seed(servers: &[&Db], lineage: &Lineage, (table, column): (&str, &str), text: &str) -> RowUuid {
    let writer = client(servers, lineage);
    let mut row = BTreeMap::from([cell(table, column, text)]);
    if table == "notes" {
        row.entry("title".to_owned())
            .or_insert(Value::String(String::new()));
    }
    let row = block_on(writer.db.insert(table, row, InsertOptions::default()))
        .unwrap()
        .row_uuid();
    pump(servers, &writer.db);
    let rejections = writer.db.take_upstream_rejections();
    assert!(rejections.is_empty(), "{rejections:?}");
    row
}

/// Alice and bob edit one row's text, `prefix` then [`BASE`], neither seeing
/// the other's edit; what both hold after `prefix` once the core took
/// alice's, then bob's.
fn edit_row(
    servers: &[&Db],
    lineage: &Lineage,
    (table, column): (&str, &str),
    row: RowUuid,
    prefix: &str,
) -> String {
    let (alice, bob) = (client(servers, lineage), client(servers, lineage));
    for client in [&alice, &bob] {
        assert_eq!(
            read(&client.db, table, column, row),
            format!("{prefix}{BASE}")
        );
    }
    for (client, text) in [(&alice, ALICE), (&bob, BOB)] {
        let cells = BTreeMap::from([cell(table, column, &format!("{prefix}{text}"))]);
        block_on(client.db.update(table, row, cells, Default::default())).unwrap();
    }
    for client in [&alice, &bob, &alice] {
        pump(servers, &client.db);
        let rejections = client.db.take_upstream_rejections();
        assert!(rejections.is_empty(), "{rejections:?}");
    }
    // The core runs under its genesis, which cannot name these columns: a
    // client that joins now shows what it holds.
    let core = read(&client(servers, lineage).db, table, column, row);
    for client in [&alice, &bob] {
        let held = read(&client.db, table, column, row);
        assert_eq!(held, core, "a client holds the core's text");
    }
    core.strip_prefix(prefix)
        .expect("the prefix nobody edited")
        .to_owned()
}

/// [`edit_row`] on a row of its own.
fn overlapping_edits(servers: &[&Db], lineage: &Lineage, column: (&str, &str)) -> String {
    let row = seed(servers, lineage, column, BASE);
    edit_row(servers, lineage, column, row, "")
}

/// A column of the genesis, one added later, and one of a table added later.
const COLUMNS: [(&str, &str); 3] = [("notes", "title"), ("notes", "body"), ("docs", "body")];

/// Overlapping edits to a column of the genesis, a column added later and a
/// table added later all survive in the core's first life and after each of
/// two restarts.
///
/// ```text
/// life 1:    core(genesis) ── admit later ── alice, bob ──edit──► both kept
/// life 2, 3: core(genesis, reopened)      ── alice, bob ──edit──► both kept
///                                            (was: bob's only, for what `later` added)
/// ```
#[test]
fn text_columns_added_later_still_merge_after_the_core_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("core.sqlite");
    let lineage = Lineage::new(&[Some(ColumnMergeStrategy::Markdown)]);
    for life in 1..=3 {
        let core = core_at(&path);
        if life == 1 {
            lineage.admit_into(&core);
        }
        let kept = COLUMNS.map(|column| overlapping_edits(&[&core], &lineage, column));
        assert_eq!(
            kept,
            [merged_as(ColumnMergeStrategy::Markdown); 3],
            "{COLUMNS:?}, life {life}"
        );
    }
}

/// Versions that disagree on a column's text merge settle on one, whichever
/// was admitted first, and a restart changes nothing: merging wins over last
/// write wins, then Html over Markdown over Text. The second version adds no
/// column, so a running core must notice a change of the setting alone.
///
/// ```text
/// core(genesis) ── admit a ── edits ── admit b ──► edits ── restart ──► edits
///               ── admit b ── edits ── admit a ──► edits ── restart ──► edits
///                                                  └── all four merge alike ──┘
/// ```
#[test]
fn versions_that_disagree_merge_alike_in_any_order_and_after_a_restart() {
    use ColumnMergeStrategy::{Html, Markdown, Text};
    for (weaker, stronger) in [
        (None, Text),
        (None, Markdown),
        (Some(Text), Markdown),
        (Some(Markdown), Html),
    ] {
        for merges in [[weaker, Some(stronger)], [Some(stronger), weaker]] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("core.sqlite");
            let lineage = Lineage::new(&merges);
            for life in ["before", "after"] {
                let core = core_at(&path);
                if life == "before" {
                    let first = Lineage(lineage.0[..1].to_vec());
                    first.admit_into(&core);
                    overlapping_edits(&[&core], &first, ("docs", "body"));
                    lineage.admit_into(&core);
                }
                for column in [("notes", "body"), ("docs", "body")] {
                    assert_eq!(
                        overlapping_edits(&[&core], &lineage, column),
                        merged_as(stronger),
                        "{merges:?}, {column:?}, {life} the restart"
                    );
                }
            }
        }
    }
}

/// A version that only gives a column its text merge takes effect on a
/// running core, for rows written before it: short ones, ones longer than a
/// merging column keeps inline but inline as they were written, and ones
/// stored in chunks. A restart changes nothing.
#[test]
fn a_changed_setting_alone_merges_rows_already_stored_of_any_length() {
    const DOCS: (&str, &str) = ("docs", "body");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("core.sqlite");
    let lineage = Lineage::new(&[None, Some(ColumnMergeStrategy::Markdown)]);
    let first = Lineage(lineage.0[..1].to_vec());
    let prefixes = [0, 200, 1_000, 40_000].map(|words| "word ".repeat(words));

    let core = core_at(&path);
    first.admit_into(&core);
    // Two rows of each length: one edited in each life.
    let rows = prefixes
        .each_ref()
        .map(|prefix| [(); 2].map(|()| seed(&[&core], &first, DOCS, &format!("{prefix}{BASE}"))));
    // The core has applied writes under the first version's setting.
    assert_eq!(overlapping_edits(&[&core], &first, DOCS), BOB);
    lineage.admit_into(&core);

    let mut core = Some(core);
    for life in 0..2 {
        let core = core.take().unwrap_or_else(|| core_at(&path));
        for (prefix, rows) in prefixes.iter().zip(&rows) {
            assert_eq!(
                edit_row(&[&core], &lineage, DOCS, rows[life], prefix),
                merged_as(ColumnMergeStrategy::Markdown),
                "a prefix of {} bytes, life {life}",
                prefix.len()
            );
        }
    }
}

/// Dropping a column's text merge in a later version does not stop it
/// merging, before or after a restart, whether the genesis or a later
/// version declared it: a version admitted earlier still names it, and its
/// clients may still be writing.
#[test]
fn a_text_merge_a_later_version_drops_keeps_merging() {
    let merging = Lineage::new(&[Some(ColumnMergeStrategy::Markdown)]);
    let dropped = compile_schema(&Schema::from([
        table(
            "notes",
            vec![text("title", None), text("body", None).nullable()],
        ),
        table("docs", vec![text("body", None)]),
    ]));
    let lineage = Lineage(vec![merging.0[0].clone(), dropped]);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("core.sqlite");
    for life in 1..=2 {
        let core = core_at(&path);
        if life == 1 {
            lineage.admit_into(&core);
        }
        let kept = COLUMNS.map(|column| overlapping_edits(&[&core], &lineage, column));
        assert_eq!(
            kept,
            [merged_as(ColumnMergeStrategy::Markdown); 3],
            "{COLUMNS:?}, life {life}"
        );
    }
}

/// Clients of a relay end with the core's merge, before and after both the
/// relay and the core reopen their files. The relay's app is still on the
/// genesis, so it knows the later columns only from the core's catalogue.
///
/// ```text
/// alice, bob (later) ──► relay (genesis, on a file) ──► core (genesis, on a file)
/// ```
#[test]
fn clients_of_a_reopened_relay_hold_the_core_s_merge() {
    let dir = tempfile::tempdir().unwrap();
    let lineage = Lineage::new(&[Some(ColumnMergeStrategy::Markdown)]);
    for life in 1..=2 {
        let core = core_at(&dir.path().join("core.sqlite"));
        if life == 1 {
            lineage.admit_into(&core);
        }
        let relay = block_on(Db::open_at(
            config(genesis(), server_node(0xe0)),
            &dir.path().join("relay.sqlite"),
            FileOptions::default(),
        ))
        .unwrap();
        let _up = connect_deployed(&relay, &core, &lineage.0[0]);
        pump(&[&core], &relay);
        let kept = COLUMNS.map(|column| overlapping_edits(&[&core, &relay], &lineage, column));
        assert_eq!(
            kept,
            [merged_as(ColumnMergeStrategy::Markdown); 3],
            "{COLUMNS:?}, life {life}"
        );
    }
}

/// A restarted core takes inserts into a table a later version gave a
/// counter, and updates of a g-set in a table added later. Restoring those
/// settings as text merges are would refuse both, since their merges take no
/// column that only other versions name, and the clients would roll the
/// writes back.
#[test]
fn a_restarted_core_still_takes_counter_inserts_and_g_set_updates() {
    let counter = ColumnDescriptor::new("count", ColumnType::Integer)
        .default(jazz::tools::Value::Integer(0))
        .merge_strategy(ColumnMergeStrategy::Counter);
    let tags = ColumnDescriptor::new(
        "tags",
        ColumnType::Array {
            element: Box::new(ColumnType::Text),
        },
    )
    .merge_strategy(ColumnMergeStrategy::GSet);
    let later = compile_schema(&Schema::from([
        table(
            "notes",
            vec![text("title", Some(ColumnMergeStrategy::Markdown)), counter],
        ),
        table("docs", vec![tags]),
    ]));
    let lens = MigrationLens::new(
        genesis().version_id(),
        later.version_id(),
        vec![TableLens {
            source_table: "notes".into(),
            target_table: "notes".into(),
            ops: vec![LensOp::AddColumn {
                column: "count".into(),
                default: Value::I32(0),
            }],
        }],
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("core.sqlite");
    block_on(core_at(&path).admit_schema_with_lenses(later.clone(), std::slice::from_ref(&lens)))
        .unwrap();

    let core = core_at(&path);
    let alice = block_on(Db::open(
        config(later.clone(), server_node(0xa1)).with_migrations(vec![genesis()], vec![lens]),
    ))
    .unwrap();
    alice.track_upstream_rejections();
    let _up = connect_deployed(&alice, &core, &later);
    pump(&[&core], &alice);
    let title = BTreeMap::from([("title".to_owned(), Value::String("a note".to_owned()))]);
    block_on(alice.insert("notes", title, InsertOptions::default())).unwrap();
    let tags = |tags: &[&str]| {
        let tags = tags.iter().map(|tag| Value::String((*tag).to_owned()));
        BTreeMap::from([("tags".to_owned(), Value::Array(tags.collect()))])
    };
    let doc = block_on(alice.insert("docs", tags(&["one"]), InsertOptions::default()))
        .unwrap()
        .row_uuid();
    pump(&[&core], &alice);
    block_on(alice.update("docs", doc, tags(&["one", "two"]), Default::default())).unwrap();
    pump(&[&core], &alice);
    let rejections = alice.take_upstream_rejections();
    assert!(rejections.is_empty(), "{rejections:?}");
}

/// The step between two [`titled`] versions.
fn notes_step(source: &JazzSchema, target: &JazzSchema) -> MigrationLens {
    let notes = TableLens {
        source_table: "notes".into(),
        target_table: "notes".into(),
        ops: Vec::new(),
    };
    MigrationLens::new(source.version_id(), target.version_id(), vec![notes]).unwrap()
}

/// `notes(title)`, its text merging by `merge`.
fn titled(merge: Option<ColumnMergeStrategy>) -> JazzSchema {
    compile_schema(&Schema::from([table("notes", vec![text("title", merge)])]))
}

/// A client on `versions[at]`, subscribed to the notes.
fn titled_client(core: &Db, versions: &[JazzSchema], at: usize) -> Client {
    let node = next_node();
    let lenses = versions[..=at]
        .windows(2)
        .map(|pair| notes_step(&pair[0], &pair[1]))
        .collect();
    let db = block_on(Db::open(
        config(versions[at].clone(), node).with_migrations(versions[..at].to_vec(), lenses),
    ))
    .unwrap();
    db.track_upstream_rejections();
    let up = connect_deployed(&db, core, &versions[at]);
    pump(&[core], &db);
    let all = db.prepare_query(&Query::from("notes")).unwrap();
    let held = block_on(db.subscribe(&all, ReadOpts::default())).unwrap();
    pump(&[core], &db);
    Client {
        db,
        _up: up,
        _held: vec![held],
    }
}

fn titled_row(core: &Db, versions: &[JazzSchema], at: usize, text: &str) -> RowUuid {
    let writer = titled_client(core, versions, at);
    let row = BTreeMap::from([cell("notes", "title", text)]);
    let row = block_on(writer.db.insert("notes", row, InsertOptions::default()))
        .unwrap()
        .row_uuid();
    pump(&[core], &writer.db);
    assert!(writer.db.take_upstream_rejections().is_empty());
    row
}

/// Alice, on version `a`, and bob, on version `b`, edit a row's title from
/// the same base; what both and a client joining afterwards hold.
fn titled_edits(
    core: &Db,
    versions: &[JazzSchema],
    (a, b): (usize, usize),
    row: RowUuid,
    prefix: &str,
) -> String {
    let (alice, bob) = (
        titled_client(core, versions, a),
        titled_client(core, versions, b),
    );
    for (client, text) in [(&alice, ALICE), (&bob, BOB)] {
        let base = read(&client.db, "notes", "title", row);
        assert_eq!(base, format!("{prefix}{BASE}"));
        let cells = BTreeMap::from([cell("notes", "title", &format!("{prefix}{text}"))]);
        block_on(client.db.update("notes", row, cells, Default::default())).unwrap();
    }
    for client in [&alice, &bob, &alice] {
        pump(&[core], &client.db);
        let rejections = client.db.take_upstream_rejections();
        assert!(rejections.is_empty(), "{rejections:?}");
    }
    let joined = titled_client(core, versions, 0);
    let held = read(&joined.db, "notes", "title", row);
    for client in [&alice, &bob] {
        assert_eq!(read(&client.db, "notes", "title", row), held);
    }
    held.strip_prefix(prefix).unwrap().to_owned()
}

/// A text merge a later version gives a column of the genesis takes effect:
/// on a running core and after a restart, whichever version came first,
/// for rows written before it at any length, and for clients still on a
/// version that does not merge.
///
/// ```text
/// core(genesis: title) ── rows ── admit title markdown ──► edits ── restart ──► edits
///                                  alice, bob on either version: both kept (was: bob's only)
/// ```
#[test]
fn a_text_merge_added_to_a_genesis_column_takes_effect() {
    use ColumnMergeStrategy::{Html, Markdown, Text};
    let prefixes = [0, 1_000, 40_000].map(|words| "word ".repeat(words));
    for (settings, expected) in [
        (vec![None, Some(Markdown)], Markdown),
        (vec![Some(Markdown), None], Markdown),
        (vec![None, Some(Html), Some(Text)], Html),
        (vec![None, Some(Text), Some(Html)], Html),
    ] {
        let versions: Vec<_> = settings.iter().map(|merge| titled(*merge)).collect();
        let last = versions.len() - 1;
        let writers = [(last, last), (0, 0), (0, last), (last, 0)];
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("core.sqlite");
        let mut core = Some(core_on(&versions[0], &path));
        let rows: Vec<_> = prefixes
            .iter()
            .flat_map(|prefix| writers.map(|writers| (prefix, writers)))
            .map(|(prefix, writers)| {
                let rows = [(); 2].map(|()| {
                    titled_row(
                        core.as_ref().unwrap(),
                        &versions,
                        0,
                        &format!("{prefix}{BASE}"),
                    )
                });
                (prefix, writers, rows)
            })
            .collect();
        for pair in versions.windows(2) {
            let lens = notes_step(&pair[0], &pair[1]);
            let core = core.as_ref().unwrap();
            block_on(core.admit_schema_with_lenses(pair[1].clone(), &[lens])).unwrap();
        }
        for life in 0..2 {
            let core = core.take().unwrap_or_else(|| core_on(&versions[0], &path));
            for (prefix, writers, rows) in &rows {
                assert_eq!(
                    titled_edits(&core, &versions, *writers, rows[life], prefix),
                    merged_as(expected),
                    "{settings:?}, writers {writers:?}, prefix {}, life {life}",
                    prefix.len()
                );
            }
        }
    }
}

/// A version of `notes(title, body)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Notes {
    /// Without `body`.
    Titles,
    /// `body` merges text, and the table keeps its history.
    Merging,
    /// `body` does not merge, and the table keeps its latest version only.
    Latest,
}

fn notes(version: Notes) -> JazzSchema {
    let mut columns = vec![text("title", None)];
    match version {
        Notes::Titles => {}
        Notes::Merging => {
            columns.push(text("body", Some(ColumnMergeStrategy::Markdown)).nullable());
        }
        Notes::Latest => columns.push(text("body", None).nullable()),
    }
    let (name, mut notes) = table("notes", columns);
    if version == Notes::Latest {
        notes.history = HistoryRetention::Latest;
    }
    compile_schema(&Schema::from([(name, notes)]))
}

/// A text merge does not reach a table some version keeps latest-only: such
/// a table holds no chunked value, and a merging column chunks texts from
/// 4 KB on, so the core would refuse texts its latest-only version takes.
/// A 10 KB insert, an update to one, and edits of one stored in chunks
/// before the table was latest-only are accepted and read back, whichever
/// version came first, on a running core and after a restart. Where the
/// genesis itself merges, the core refuses them, as it always did.
///
/// ```text
/// core(genesis) ── admit merging, latest-only (either order) ── 10 KB texts ──► taken
///                                                  restart  ── 10 KB texts ──► taken (was: refused)
/// ```
#[test]
fn a_text_merge_leaves_a_latest_only_table_s_long_texts_alone() {
    use Notes::{Latest, Merging, Titles};
    let long = "word ".repeat(2_000);
    for (declared, taken) in [
        (&[Titles, Merging, Latest][..], true),
        (&[Titles, Latest, Merging], true),
        (&[Latest, Merging], true),
        (&[Merging, Latest], false),
    ] {
        let versions: Vec<_> = declared.iter().map(|version| notes(*version)).collect();
        let steps: Vec<_> = declared
            .windows(2)
            .zip(versions.windows(2))
            .map(|(declared, pair)| {
                let mut step = TableLens {
                    source_table: "notes".into(),
                    target_table: "notes".into(),
                    ops: Vec::new(),
                };
                if declared[0] == Titles {
                    step.ops.push(LensOp::AddColumn {
                        column: "body".into(),
                        default: Value::Nullable(None),
                    });
                }
                let (from, to) = (pair[0].version_id(), pair[1].version_id());
                MigrationLens::new(from, to, vec![step]).unwrap()
            })
            .collect();
        let admit = |core: &Db, at: usize| {
            let lens = std::slice::from_ref(&steps[at - 1]);
            block_on(core.admit_schema_with_lenses(versions[at].clone(), lens)).unwrap();
        };
        let latest = declared.iter().position(|v| *v == Latest).unwrap();
        let open = |core: &Db, at: usize| {
            let node = next_node();
            let config = config(versions[at].clone(), node)
                .with_migrations(versions[..at].to_vec(), steps[..at].to_vec());
            let db = block_on(Db::open(config)).unwrap();
            db.track_upstream_rejections();
            let up = connect_deployed(&db, core, &versions[at]);
            pump(&[core], &db);
            let all = db.prepare_query(&Query::from("notes")).unwrap();
            let held = block_on(db.subscribe(&all, ReadOpts::default())).unwrap();
            pump(&[core], &db);
            Client {
                db,
                _up: up,
                _held: vec![held],
            }
        };
        // Whether the core took what `client` wrote last.
        let settled = |core: &Db, client: &Client| {
            pump(&[core], &client.db);
            let rejections = client.db.take_upstream_rejections();
            for rejection in &rejections {
                let message = format!("{rejection:?}");
                assert!(message.contains("latest-only table"), "{message}");
            }
            rejections.is_empty()
        };
        let insert = |client: &Client, body: &str| {
            let title = Value::String("a".to_owned());
            let row = BTreeMap::from([("title".to_owned(), title), cell("notes", "body", body)]);
            block_on(client.db.insert("notes", row, InsertOptions::default()))
                .unwrap()
                .row_uuid()
        };
        let update = |client: &Client, row: RowUuid, body: &str| {
            let cells = BTreeMap::from([cell("notes", "body", body)]);
            block_on(client.db.update("notes", row, cells, Default::default())).unwrap();
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("core.sqlite");
        let mut core = Some(core_on(&versions[0], &path));
        // Stored in chunks where the version before latest-only merges.
        let writer = match latest.checked_sub(1) {
            Some(before) if declared[before] == Merging => before,
            _ => latest,
        };
        let chunked = {
            let core = core.as_ref().unwrap();
            for at in 1..=writer {
                admit(core, at);
            }
            let client = open(core, writer);
            let rows = [(); 2].map(|()| insert(&client, &long));
            assert!(settled(core, &client));
            for at in writer + 1..versions.len() {
                admit(core, at);
            }
            rows
        };
        for life in 0..2 {
            let label = format!("{declared:?}, life {life}");
            let core = core.take().unwrap_or_else(|| core_on(&versions[0], &path));
            let client = open(&core, latest);
            let edited = format!("{long}, edited");
            for row in chunked {
                let body = read(&client.db, "notes", "body", row);
                assert!(body.starts_with(&long), "{label}: a chunked text reads");
            }
            update(&client, chunked[life], &edited);
            assert_eq!(
                settled(&core, &client),
                taken,
                "{label}: edits a chunked text"
            );
            let short = insert(&client, "short");
            assert!(settled(&core, &client), "{label}: inserts a short text");
            update(&client, short, &long);
            assert_eq!(settled(&core, &client), taken, "{label}: updates to 10 KB");
            let inserted = insert(&client, &long);
            assert_eq!(settled(&core, &client), taken, "{label}: inserts 10 KB");
            if taken {
                let joined = open(&core, latest);
                for (row, body) in [(chunked[life], &edited), (short, &long), (inserted, &long)] {
                    assert_eq!(&read(&joined.db, "notes", "body", row), body, "{label}");
                }
            }
        }
    }
}

/// A thin client keeps no store: its write runs on the core through its own
/// version's view, so the text merge of another version never reaches it. On
/// the latest-only version it inserts a 10 KB text and updates to one,
/// whichever version came first, before and after a restart.
#[test]
fn a_thin_client_writes_long_texts_to_a_latest_only_table() {
    use Notes::{Latest, Merging, Titles};
    let long = "word ".repeat(2_000);
    for declared in [
        &[Titles, Merging, Latest][..],
        &[Latest, Merging],
        &[Merging, Latest],
    ] {
        let versions: Vec<_> = declared.iter().map(|version| notes(*version)).collect();
        let latest = declared.iter().position(|v| *v == Latest).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("core.sqlite");
        for life in 0..2 {
            let core = core_on(&versions[0], &path);
            if life == 0 {
                for (at, pair) in versions.windows(2).enumerate() {
                    let mut step = TableLens {
                        source_table: "notes".into(),
                        target_table: "notes".into(),
                        ops: Vec::new(),
                    };
                    if declared[at] == Titles {
                        step.ops.push(LensOp::AddColumn {
                            column: "body".into(),
                            default: Value::Nullable(None),
                        });
                    }
                    let (from, to) = (pair[0].version_id(), pair[1].version_id());
                    let lens = MigrationLens::new(from, to, vec![step]).unwrap();
                    block_on(core.admit_schema_with_lenses(pair[1].clone(), &[lens])).unwrap();
                }
            }
            let bundle = block_on(core.publish_bundle(versions[latest].public_schema())).unwrap();
            let thin = block_on(core.pinned_view(versions[latest].version_id(), Some(&bundle)))
                .unwrap()
                .expect("an admitted version");
            let insert = |body: &str| {
                let title = Value::String("a".to_owned());
                let row =
                    BTreeMap::from([("title".to_owned(), title), cell("notes", "body", body)]);
                block_on(thin.insert("notes", row, InsertOptions::default()))
                    .unwrap_or_else(|error| panic!("{declared:?}, life {life}: {error:?}"))
                    .row_uuid()
            };
            let (inserted, updated) = (insert(&long), insert("short"));
            let cells = BTreeMap::from([cell("notes", "body", &long)]);
            block_on(thin.update("notes", updated, cells, Default::default()))
                .unwrap_or_else(|error| panic!("{declared:?}, life {life}: {error:?}"));
            for row in [inserted, updated] {
                assert_eq!(read(&thin, "notes", "body", row), long);
            }
        }
    }
}
