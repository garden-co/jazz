//! A relay (a browser's shared worker, a native relay) can lack the row an
//! edit was built on: its store came back without its newest changes, or the
//! writer reached another relay. It stores and uploads the edit for the
//! server to decide, and the edit ends as it does through a relay that holds
//! the row (jazz#6847).

use crate::common;
use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};
use jazz::db::*;
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, OpenTransactionId, RowDescriptor, Schema,
    TableName, TableSchema,
};
use std::collections::BTreeMap;
use std::path::Path;

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn open(node: u8, author: AuthorSubject, path: &Path) -> Db {
    let columns = RowDescriptor::new(vec![
        ColumnDescriptor::new("title", ColumnType::Text),
        ColumnDescriptor::new("notes", ColumnType::Text)
            .merge_strategy(ColumnMergeStrategy::Markdown),
        ColumnDescriptor::new("n", ColumnType::BigInt).merge_strategy(ColumnMergeStrategy::Counter),
    ]);
    let table = TableSchema::with_policies(columns, allow_all_policies());
    let schema = compile_schema(
        &[(TableName::new("notes"), table)]
            .into_iter()
            .collect::<Schema>(),
    );
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author,
    };
    let config = DbConfig::new(schema, identity);
    let db = block_on(Db::open_at(config, path, FileOptions::default())).unwrap();
    db.track_upstream_rejections();
    db
}

fn connect(client: &Db, server: &Db) -> Upstream {
    let (a, b) = duplex();
    let up = block_on(client.connect_upstream(a));
    block_on(server.accept_subscriber(b, alice())).unwrap();
    up
}

fn pump(dbs: &[&Db]) {
    for _ in 0..14 {
        for db in dbs.iter().chain(dbs.iter().rev()) {
            block_on(db.tick()).unwrap();
        }
    }
}

fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn cells(cells: &[(&str, Value)]) -> BTreeMap<String, Value> {
    (cells.iter())
        .map(|(name, value)| ((*name).to_owned(), value.clone()))
        .collect()
}

fn hold(db: &Db) -> SubscriptionStream {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.subscribe(&query, ReadOpts::default())).unwrap()
}

type Note = Option<[Option<Value>; 3]>;

/// `rows` as `db` shows them: title, notes and count.
fn state(db: &Db, rows: &[RowUuid]) -> Vec<Note> {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    let all = block_on(db.all(&query, ReadOpts::default())).unwrap();
    (rows.iter())
        .map(|row| {
            let found = all.iter().find(|r| r.row_uuid() == *row)?;
            Some(["title", "notes", "n"].map(|name| found.cell(name)))
        })
        .collect()
}

fn told(db: &Db) -> Vec<String> {
    (db.take_upstream_rejections().iter())
        .map(|r| r.error.message.clone())
        .collect()
}

/// Alice's offline write; `r` is her long note, the deleted one and so on (see
/// [`through`]). Returns the rows it created.
fn write(case: &str, db: &Db, r: &[RowUuid]) -> Vec<RowUuid> {
    let up = |row: RowUuid, changed: &[(&str, Value)]| {
        block_on(db.update("notes", row, cells(changed), Default::default()))
            .map(drop)
            .unwrap()
    };
    match case {
        "update" => up(r[0], &[("title", text("new"))]),
        "two updates" => {
            up(r[0], &[("title", text("new"))]);
            up(r[0], &[("title", text("newer"))]);
        }
        "many updates + insert" => {
            for i in 0..5 {
                up(r[0], &[("title", text(&format!("t{i}")))]);
                up(r[1], &[("title", text(&format!("u{i}")))]);
            }
            let n = block_on(db.insert(
                "notes",
                cells(&[
                    ("title", text("ins")),
                    ("notes", text("x")),
                    ("n", Value::I64(1)),
                ]),
                Default::default(),
            ))
            .unwrap()
            .row_uuid();
            up(n, &[("title", text("ins2"))]);
            return vec![n];
        }
        "delete" => {
            block_on(db.delete("notes", r[0], Default::default())).unwrap();
        }
        "restore" => {
            block_on(db.restore("notes", r[2], None, Default::default())).unwrap();
        }
        "delete+restore" => {
            block_on(db.delete("notes", r[0], Default::default())).unwrap();
            block_on(db.restore("notes", r[0], None, Default::default())).unwrap();
        }
        "upsert" => {
            block_on(db.upsert(
                "notes",
                r[0],
                cells(&[
                    ("title", text("ups")),
                    ("notes", text("alpha\n\nomega\n")),
                    ("n", Value::I64(10)),
                ]),
                Default::default(),
            ))
            .unwrap();
        }
        "counter" => {
            up(r[0], &[("n", Value::I64(13))]);
            up(r[0], &[("n", Value::I64(15))]);
        }
        "markdown edits" => {
            up(r[0], &[("notes", text("alpha\n\nmid\n\nomega client\n"))]);
            up(r[0], &[("notes", text("alpha\n\nmid\n\nomega client!\n"))]);
        }
        "text_edit" => {
            block_on(db.update_with_large_value_mutations(
                "notes",
                r[0],
                BTreeMap::new(),
                vec![LargeValueUpdate::TextEdit {
                    column: "notes".into(),
                    text: "alpha\n\nmid\n\nomega edit\n".into(),
                    edited_from: "alpha\n\nmid\n\nomega\n".into(),
                }],
                Default::default(),
            ))
            .unwrap();
        }
        "large value splice" => {
            for i in 0..2 {
                block_on(db.update_with_large_value_mutations(
                    "notes",
                    r[1],
                    BTreeMap::new(),
                    vec![LargeValueUpdate::Splice {
                        column: "title".into(),
                        within: LargeValueUpdatePage::text(0..0),
                        splices: vec![LargeValueUpdateSplice::text(0, 0, &format!("<s{i}>"))],
                    }],
                    Default::default(),
                ))
                .unwrap();
            }
        }
        "tx one held" => {
            let tx = block_on(db.mergeable_tx()).unwrap();
            block_on(tx.update(
                "notes",
                r[0],
                cells(&[("title", text("tx0"))]),
                Default::default(),
            ))
            .unwrap();
            block_on(tx.update(
                "notes",
                r[3],
                cells(&[("title", text("tx3"))]),
                Default::default(),
            ))
            .unwrap();
            block_on(tx.commit()).unwrap();
        }
        "serializable" => {
            let id = OpenTransactionId::new();
            block_on(db.begin_serializable(id)).unwrap();
            block_on(db.tx_ref(id).update(
                "notes",
                r[0],
                cells(&[("title", text("ser"))]),
                Default::default(),
            ))
            .unwrap();
            block_on(db.commit_serializable_handle(id)).unwrap();
        }
        "update+delete" => {
            up(r[0], &[("title", text("x"))]);
            block_on(db.delete("notes", r[0], Default::default())).unwrap();
        }
        _ => unreachable!("{case}"),
    }
    vec![]
}

/// How Alice's new relay stands when her offline write reaches it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Relay {
    Holds,
    Lacks,
    /// Lacks the rows, and the server is out of reach at first.
    LacksOffline,
    /// As `LacksOffline`, and restarts before the server is back.
    Restarts,
    /// As `Restarts`, and Alice's tab never comes back.
    RestartsWriterGone,
}

/// Alice's tab holds four notes and goes offline; Bob edits the first one's
/// text and count, and she makes `case`. Her tab comes back to another relay.
///
/// ```text
/// alice (offline) ──write──► new relay (lacks the row) ──upload──► server
///                                 ▲                                  │
///                                 └────────── row, then fate ────────┘
/// ```
///
/// Returns the server's notes afterwards; every replica must agree.
fn through(case: &str, relay_is: Relay) -> Vec<Note> {
    use Relay::*;
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let server = open(0, AuthorSubject::SYSTEM, &at("server"));
    block_on(server.set_authority()).unwrap();
    let tab = open(1, alice(), &at("tab"));
    block_on(tab.set_non_durable_client());
    block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
    let _held = hold(&tab);
    let first = connect(&tab, &server);
    let long = "0123456789abcdef".repeat(20_000);
    let mut rows: Vec<_> = ["old", &long, "gone", "kept"]
        .iter()
        .map(|title| {
            let note = cells(&[
                ("title", text(title)),
                ("notes", text("alpha\n\nmid\n\nomega\n")),
                ("n", Value::I64(10)),
            ]);
            let written = block_on(tab.insert("notes", note, Default::default())).unwrap();
            written.row_uuid()
        })
        .collect();
    pump(&[&tab, &server]);
    block_on(tab.delete("notes", rows[2], Default::default())).unwrap();
    pump(&[&tab, &server]);
    assert_eq!(told(&tab), [""; 0]);
    assert!(tab.detach_connection(&first));
    // A serializable write would rightly conflict with Bob's.
    if case != "serializable" {
        let bobs = cells(&[
            ("notes", text("alpha other\n\nmid\n\nomega\n")),
            ("n", Value::I64(17)),
        ]);
        block_on(server.update("notes", rows[0], bobs, Default::default())).unwrap();
    }
    rows.extend(write(case, &tab, &rows));

    let mut relay = open(3, alice(), &at("relay"));
    let mut up = None;
    let mut relay_held = None;
    match relay_is {
        Holds => {
            up = Some(connect(&relay, &server));
            relay_held = Some(hold(&relay));
            pump(&[&relay, &server]);
        }
        Lacks => up = Some(connect(&relay, &server)),
        _ => block_on(relay.set_remote_link_hint(RemoteLinkHint::Failed)),
    }
    let other_tab = open(5, alice(), &at("other tab"));
    block_on(other_tab.set_non_durable_client());
    let mut other_up = connect(&other_tab, &relay);
    let _other_held = hold(&other_tab);
    let mut tab_up = connect(&tab, &relay);
    if up.is_none() {
        let before = state(&tab, &rows);
        pump(&[&tab, &relay, &other_tab]);
        assert!(relay.pending_upload_count() > 0, "{case}: saved");
        // The relay applied nothing, and took nothing from the writer.
        assert_eq!(state(&tab, &rows), before, "{case}: the writer's view");
        if matches!(relay_is, Restarts | RestartsWriterGone) {
            assert!(tab.detach_connection(&tab_up));
            assert!(other_tab.detach_connection(&other_up));
            block_on(relay.close()).unwrap();
            drop(relay);
            relay = open(3, alice(), &at("relay"));
            assert!(relay.pending_upload_count() > 0, "{case}: still saved");
            other_up = connect(&other_tab, &relay);
            if relay_is == Restarts {
                tab_up = connect(&tab, &relay);
            }
        }
        up = Some(connect(&relay, &server));
        block_on(relay.set_remote_link_hint(RemoteLinkHint::Live));
    }
    pump(&[&tab, &relay, &server, &other_tab]);

    let ended = state(&server, &rows);
    assert_eq!(told(&tab), [""; 0], "{case}, {relay_is:?}");
    assert_eq!(relay.pending_upload_count(), 0, "{case}, {relay_is:?}");
    assert_eq!(state(&other_tab, &rows), ended, "{case}, {relay_is:?}");
    if relay_is != RestartsWriterGone {
        assert_eq!(state(&tab, &rows), ended, "{case}, {relay_is:?}");
        assert_eq!(tab.pending_upload_count(), 0, "{case}, {relay_is:?}");
    }
    drop((up, relay_held, tab_up, other_up));
    ended
}

/// Every kind of write Alice makes offline ends the same on the server, and
/// for each of her tabs, whether or not her relay holds the rows.
#[test]
fn every_kind_of_write_ends_as_through_a_relay_that_holds_its_rows() {
    // The first note afterwards: her write merged with Bob's.
    let merged = "alpha other\n\nmid\n\nomega\n";
    let first = |title: &str, notes: &str, n: i64| {
        Some([Some(text(title)), Some(text(notes)), Some(Value::I64(n))])
    };
    let cases = [
        ("update", first("new", merged, 17)),
        ("two updates", first("newer", merged, 17)),
        ("many updates + insert", first("t4", merged, 17)),
        ("delete", None),
        ("restore", first("old", merged, 17)),
        ("delete+restore", first("old", merged, 17)),
        ("upsert", first("ups", "alpha other\n\nomega\n", 17)),
        ("counter", first("old", merged, 22)),
        (
            "markdown edits",
            first("old", "alpha other\n\nmid\n\nomega client!\n", 17),
        ),
        (
            "text_edit",
            first("old", "alpha other\n\nmid\n\nomega edit\n", 17),
        ),
        ("large value splice", first("old", merged, 17)),
        ("tx one held", first("tx0", merged, 17)),
        ("serializable", first("ser", "alpha\n\nmid\n\nomega\n", 10)),
        ("update+delete", None),
    ];
    for (case, first) in cases {
        let expected = through(case, Relay::Holds);
        assert_eq!(expected[0], first, "{case}");
        for relay in [
            Relay::Lacks,
            Relay::LacksOffline,
            Relay::Restarts,
            Relay::RestartsWriterGone,
        ] {
            let ended = through(case, relay);
            assert!(ended == expected, "{case}, {relay:?}: {:?}", ended[0]);
        }
    }
}

/// The worker's store comes back from disk without the note Alice's open tab
/// still shows. Her edits of it land, offline and online.
#[test]
fn a_worker_that_lost_its_newest_rows_still_takes_edits_of_them() {
    for offline in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| dir.path().join(name);
        let server = open(0, AuthorSubject::SYSTEM, &at("server"));
        block_on(server.set_authority()).unwrap();
        // What had reached the disk: a store that synced before the note.
        let saved = open(3, alice(), &at("saved"));
        let up = connect(&saved, &server);
        pump(&[&saved, &server]);
        drop(up);
        block_on(saved.close()).unwrap();
        drop(saved);
        std::fs::copy(at("saved"), at("live")).unwrap();

        let worker = open(3, alice(), &at("live"));
        let _worker_up = connect(&worker, &server);
        let tab = open(1, alice(), &at("tab"));
        block_on(tab.set_non_durable_client());
        let tab_up = connect(&tab, &worker);
        let _held = hold(&tab);
        let note = cells(&[
            ("title", text("old")),
            ("notes", text("")),
            ("n", Value::I64(0)),
        ]);
        let row = block_on(server.insert("notes", note, Default::default()))
            .unwrap()
            .row_uuid();
        pump(&[&tab, &worker, &server]);
        assert!(state(&tab, &[row])[0].is_some());
        assert!(tab.detach_connection(&tab_up));
        drop(worker);

        let worker = open(3, alice(), &at("saved"));
        let mut up = None;
        if offline {
            block_on(worker.set_remote_link_hint(RemoteLinkHint::Failed));
        } else {
            up = Some(connect(&worker, &server));
        }
        let _tab_up = connect(&tab, &worker);
        let retitle = |title: &str| {
            let title = cells(&[("title", text(title))]);
            block_on(tab.update("notes", row, title, Default::default())).unwrap();
            pump(&[&tab, &worker, &server]);
        };
        retitle("new");
        if offline {
            up = Some(connect(&worker, &server));
            block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
            pump(&[&tab, &worker, &server]);
        }
        let title = |db: &Db| state(db, &[row])[0].clone().and_then(|[title, ..]| title);
        assert_eq!(title(&server), Some(text("new")), "offline {offline}");
        retitle("again");
        assert_eq!(told(&tab), [""; 0], "offline {offline}");
        for db in [&server, &worker, &tab] {
            assert_eq!(title(db), Some(text("again")), "offline {offline}");
        }
        drop(up);
    }
}
