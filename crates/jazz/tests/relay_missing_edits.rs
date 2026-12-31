//! Two tabs share a worker, and one edits on top of what the other just
//! wrote. The worker comes back without its store before anything reached the
//! server, and hears from the second tab first. It waits a little for the
//! first tab to send its edit again, then leaves what was made on top of it to
//! the server (SPEC 4 §4.6, "Base of a write"; jazz#6847).

use crate::common;
use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};
use jazz::binding_host::Binding;
use jazz::db::{
    Db, DbConfig, DbIdentity, ErrorCode, ReadOpts, Reason, RemoteLinkHint, SubscriptionStream,
    Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, RowDescriptor, Schema, TableName,
    TableSchema,
};
use jazz::tx::DurabilityTier;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

/// The user both tabs and their worker are signed in as.
fn user() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn open(node: u8, author: AuthorSubject) -> Db {
    open_app(node, author, false)
}

/// `open`, for a `newer` version of the app: it has one more table.
fn open_app(node: u8, author: AuthorSubject, newer: bool) -> Db {
    let columns = RowDescriptor::new(vec![
        ColumnDescriptor::new("title", ColumnType::Text),
        ColumnDescriptor::new("body", ColumnType::Text).merge_strategy(ColumnMergeStrategy::Text),
        ColumnDescriptor::new("likes", ColumnType::BigInt)
            .merge_strategy(ColumnMergeStrategy::Counter),
    ]);
    let table = TableSchema::with_policies(columns, allow_all_policies());
    let mut tables = vec![(TableName::new("docs"), table)];
    if newer {
        let columns = RowDescriptor::new(vec![ColumnDescriptor::new("name", ColumnType::Text)]);
        let table = TableSchema::with_policies(columns, allow_all_policies());
        tables.push((TableName::new("tags"), table));
    }
    let schema = compile_schema(&tables.into_iter().collect::<Schema>());
    let node = NodeUuid::from_bytes([node; 16]);
    let db = block_on(Db::open(DbConfig::new(schema, DbIdentity { node, author }))).unwrap();
    db.track_upstream_rejections();
    db
}

fn open_worker(node: u8, wait: Duration) -> Db {
    let worker = open(node, user());
    block_on(worker.set_remote_link_hint(RemoteLinkHint::Failed));
    worker.set_base_wait_for_test(wait);
    worker
}

fn connect(client: &Db, server: &Db) -> Upstream {
    let (a, b) = duplex();
    let up = block_on(client.connect_upstream(a));
    block_on(server.accept_subscriber(b, user())).unwrap();
    up
}

fn pump(dbs: &[&Db]) {
    for _ in 0..14 {
        for db in dbs.iter().chain(dbs.iter().rev()) {
            block_on(db.tick()).unwrap();
        }
    }
}

fn hold(db: &Db) -> SubscriptionStream {
    let query = db.prepare_query(&Query::from("docs")).unwrap();
    block_on(db.subscribe(&query, ReadOpts::default())).unwrap()
}

/// A doc's title, body and likes.
type Doc = (String, String, i64);

#[track_caller]
fn read(db: &Db, row: RowUuid) -> Doc {
    let query = db.prepare_query(&Query::from("docs")).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    let doc = rows.iter().find(|r| r.row_uuid() == row);
    let doc = doc.expect("the doc");
    let text = |column| match doc.cell(column) {
        Some(Value::String(text)) => text,
        other => panic!("{column}: {other:?}"),
    };
    let Some(Value::I64(likes)) = doc.cell("likes") else {
        panic!("likes")
    };
    (text("title"), text("body"), likes)
}

fn shows(db: &Db, row: RowUuid) -> bool {
    let query = db.prepare_query(&Query::from("docs")).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    rows.iter().any(|r| r.row_uuid() == row)
}

fn doc(title: &str, body: &str, likes: i64) -> Doc {
    (title.to_owned(), body.to_owned(), likes)
}

/// Change the doc from what `db` shows.
#[track_caller]
fn edit(db: &Db, row: RowUuid, title: Option<&str>, body: &str) {
    let mut cells = BTreeMap::from([
        ("body".to_owned(), Value::String(body.to_owned())),
        ("likes".to_owned(), Value::I64(read(db, row).2 + 1)),
    ]);
    cells.extend(title.map(|title| ("title".to_owned(), Value::String(title.to_owned()))));
    block_on(db.update("docs", row, cells, Default::default())).unwrap();
}

struct Net {
    server: Db,
    /// The worker that came back without its store, still offline.
    worker: Db,
    alice: Db,
    bob: Db,
    dan: Db,
    row: RowUuid,
    /// A doc nobody but Alice writes.
    other: RowUuid,
    _views: [SubscriptionStream; 3],
}

/// Offline, Bob edits the doc, and Alice makes `edits` on top of his edit.
/// Carol edits the doc at the server. The worker's store is lost. Dan's tab
/// is open too.
///
/// ```text
/// Bob's tab ──edit──► worker ──► Alice's tab ──her edits──► worker ✗
/// Carol ──────────────────────────edit──────────────────────────────────► server
/// ```
fn lose_bobs_edit(wait: Duration, edits: impl Fn(&Db, RowUuid, RowUuid)) -> Net {
    lose_bobs_edit_in(false, wait, edits)
}

/// `lose_bobs_edit`, where all but the worker that comes back may run a
/// `newer` version of the app.
fn lose_bobs_edit_in(newer: bool, wait: Duration, edits: impl Fn(&Db, RowUuid, RowUuid)) -> Net {
    let open = |node, author| open_app(node, author, newer);
    let server = open(0xc0, AuthorSubject::SYSTEM);
    block_on(server.set_authority()).unwrap();
    let insert = |title: &str| {
        let cells = BTreeMap::from([
            ("title".to_owned(), Value::String(title.to_owned())),
            (
                "body".to_owned(),
                Value::String("one\ntwo\nthree\n".to_owned()),
            ),
            ("likes".to_owned(), Value::I64(0)),
        ]);
        block_on(server.insert("docs", cells, Default::default()))
            .unwrap()
            .row_uuid()
    };
    let (row, other) = (insert("doc"), insert("other"));
    let lost = open(3, user());
    block_on(lost.set_remote_link_hint(RemoteLinkHint::Failed));
    let [alice, bob, dan] = [11, 12, 13].map(|node| {
        let tab = open(node, user());
        block_on(tab.set_non_durable_client());
        block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
        tab
    });
    let _views = [&alice, &bob, &dan].map(hold);
    let up = connect(&lost, &server);
    block_on(lost.set_remote_link_hint(RemoteLinkHint::Live));
    let links = [&alice, &bob, &dan].map(|tab| connect(tab, &lost));
    pump(&[&alice, &bob, &dan, &lost, &server]);
    assert!(lost.detach_connection(&up));
    block_on(lost.set_remote_link_hint(RemoteLinkHint::Failed));

    edit(&bob, row, Some("bob's"), "one bob\ntwo\nthree\n");
    pump(&[&bob, &lost, &alice]);
    edits(&alice, row, other);
    pump(&[&alice, &lost, &dan]);
    edit(&server, row, None, "one\ntwo carol\nthree\n");
    for (tab, link) in [&alice, &bob, &dan].into_iter().zip(&links) {
        assert!(tab.detach_connection(link));
    }
    Net {
        server,
        worker: open_worker(4, wait),
        alice,
        bob,
        dan,
        row,
        other,
        _views,
    }
}

/// Two edits of the doc, then one of another.
fn three_edits(alice: &Db, row: RowUuid, other: RowUuid) {
    edit(alice, row, None, "one bob\ntwo\nthree alice\n");
    edit(alice, row, None, "one bob\ntwo\nthree alice again\n");
    edit(alice, other, Some("alice's"), "one\ntwo\nthree\n");
}

impl Net {
    fn sync(&self) {
        pump(&[&self.alice, &self.bob, &self.worker, &self.server]);
    }

    fn go_online(&self) {
        connect(&self.worker, &self.server);
        block_on(self.worker.set_remote_link_hint(RemoteLinkHint::Live));
    }
}

/// Alice's tab reaches the new worker first, Bob's a little later: his edit
/// goes up before hers, and all three users' words, titles and likes stay.
/// The same whether the worker is online by then.
#[test]
fn edits_wait_for_the_one_they_were_made_on() {
    for online_first in [false, true] {
        let net = lose_bobs_edit(Duration::from_secs(600), three_edits);
        if online_first {
            net.go_online();
        }
        connect(&net.alice, &net.worker);
        pump(&[&net.alice, &net.worker, &net.server]);
        assert_eq!(read(&net.server, net.row).2, 1, "Carol's like alone");
        assert_eq!(net.alice.pending_upload_count(), 3, "none refused yet");

        connect(&net.bob, &net.worker);
        pump(&[&net.alice, &net.bob, &net.worker, &net.server]);
        if !online_first {
            net.go_online();
        }
        net.sync();
        let end = doc("bob's", "one bob\ntwo carol\nthree alice again\n", 4);
        for db in [&net.server, &net.worker, &net.alice, &net.bob] {
            assert_eq!(read(db, net.row), end, "online first {online_first}");
        }
        assert_eq!(read(&net.server, net.other).0, "alice's");
        for tab in [&net.alice, &net.bob] {
            assert!(tab.take_upstream_rejections().is_empty());
            assert_eq!(tab.pending_upload_count(), 0);
        }
    }
}

/// Bob's tab is gone for good. Alice's edits on top of his are refused once
/// the wait is over, as built on an edit nobody can decide: she hears of each
/// once, and waiting for one reports it. What she wrote after them lands.
#[test]
fn edits_on_one_that_never_returns_are_refused_and_told() {
    let net = lose_bobs_edit(Duration::from_millis(50), three_edits);
    let refused = net.alice.pending_upload_txs("docs", net.row).unwrap();
    let landed = net.alice.pending_upload_txs("docs", net.other).unwrap();
    net.go_online();
    connect(&net.alice, &net.worker);
    pump(&[&net.alice, &net.worker, &net.server]);
    std::thread::sleep(Duration::from_millis(60));
    pump(&[&net.alice, &net.worker, &net.server]);

    let told = net.alice.take_upstream_rejections();
    let refusal = (ErrorCode::WriteRejected, Some(Reason::PredecessorRejected));
    let told = told.iter().map(|told| (told.error.code, told.error.reason));
    assert_eq!(told.collect::<Vec<_>>(), [refusal, refusal]);
    assert_eq!(net.alice.pending_upload_count(), 0);
    let wait = |tx| block_on(net.alice.wait_for_transaction(tx, DurabilityTier::Global));
    assert_eq!(refused.len(), 2);
    for tx in refused {
        let error = wait(tx).expect_err("refused");
        assert_eq!((error.code, error.reason), refusal, "{error}");
    }
    assert!(landed.into_iter().all(|tx| wait(tx).is_ok()));
    assert_eq!(
        read(&net.server, net.row),
        doc("doc", "one\ntwo carol\nthree\n", 1)
    );
    assert_eq!(read(&net.alice, net.row), read(&net.server, net.row));
    assert_eq!(read(&net.server, net.other).0, "alice's");
}

/// What Alice may do on top of Bob's edit besides typing: change a plain
/// column, count, delete the doc, or write two docs in one transaction. Each
/// lands once his edit is back.
#[test]
fn every_kind_of_edit_waits() {
    type Edits = fn(&Db, RowUuid, RowUuid);
    let bobs = "one bob\ntwo carol\nthree\n";
    let kinds: [(&str, Edits, Option<Doc>); 4] = [
        (
            "plain",
            |alice, row, _| {
                let title = Value::String("alice's".to_owned());
                let cells = BTreeMap::from([("title".to_owned(), title)]);
                block_on(alice.update("docs", row, cells, Default::default())).unwrap();
            },
            Some(doc("alice's", bobs, 2)),
        ),
        (
            "counter",
            |alice, row, _| {
                let likes = Value::I64(read(alice, row).2 + 1);
                let cells = BTreeMap::from([("likes".to_owned(), likes)]);
                block_on(alice.update("docs", row, cells, Default::default())).unwrap();
            },
            Some(doc("bob's", bobs, 3)),
        ),
        (
            "delete",
            |alice, row, _| {
                block_on(alice.delete("docs", row, Default::default())).unwrap();
            },
            None,
        ),
        (
            "transaction",
            |alice, row, other| {
                let tx = block_on(alice.mergeable_tx()).unwrap();
                for id in [row, other] {
                    let title = Value::String("alice's".to_owned());
                    let cells = BTreeMap::from([("title".to_owned(), title)]);
                    block_on(tx.update("docs", id, cells, Default::default())).unwrap();
                }
                block_on(tx.commit()).unwrap();
            },
            Some(doc("alice's", bobs, 2)),
        ),
    ];
    for (kind, edits, end) in kinds {
        let net = lose_bobs_edit(Duration::from_secs(600), edits);
        net.go_online();
        connect(&net.alice, &net.worker);
        pump(&[&net.alice, &net.worker, &net.server]);
        assert_eq!(net.alice.pending_upload_count(), 1, "{kind}");
        connect(&net.bob, &net.worker);
        net.sync();
        for db in [&net.server, &net.alice, &net.bob] {
            match &end {
                Some(end) => assert_eq!(read(db, net.row), *end, "{kind}"),
                None => assert!(!shows(db, net.row), "{kind}"),
            }
        }
        for tab in [&net.alice, &net.bob] {
            assert!(tab.take_upstream_rejections().is_empty(), "{kind}");
            assert_eq!(tab.pending_upload_count(), 0, "{kind}");
        }
    }
}

/// Dan types on top of Alice's edit, which she made on top of Bob's. The tabs
/// come back in the worst order, and each edit waits for the one before it.
#[test]
fn a_chain_of_edits_lands_in_order() {
    let net = lose_bobs_edit(Duration::from_secs(600), |alice, row, _| {
        edit(alice, row, None, "one bob\ntwo\nthree alice\n");
    });
    edit(&net.dan, net.row, None, "one bob\ntwo\nthree alice dan\n");
    net.go_online();
    for tab in [&net.dan, &net.alice, &net.bob] {
        connect(tab, &net.worker);
        pump(&[&net.dan, &net.alice, &net.bob, &net.worker, &net.server]);
    }
    let end = doc("bob's", "one bob\ntwo carol\nthree alice dan\n", 4);
    for db in [&net.server, &net.dan, &net.alice, &net.bob] {
        assert_eq!(read(db, net.row), end);
    }
    for tab in [&net.dan, &net.alice, &net.bob] {
        assert!(tab.take_upstream_rejections().is_empty());
        assert_eq!(tab.pending_upload_count(), 0);
    }
}

/// The wait for Bob's edit is over, but the offline worker still holds
/// Alice's: her tab runs a newer version of the app, which the worker can only
/// learn from the server. It rests until then, and does not ask to run again
/// and again.
#[test]
fn a_worker_rests_when_an_edit_is_held_for_another_reason() {
    for bob_returns in [false, true] {
        let mut net = lose_bobs_edit_in(true, Duration::from_millis(20), three_edits);
        let worker = std::mem::replace(&mut net.worker, open(5, user()));
        let id = DbIdentity {
            node: NodeUuid::from_bytes([4; 16]),
            author: user(),
        };
        let worker = block_on(Binding::new(worker, id, false)).unwrap();
        let asked = Rc::new(Cell::new(false));
        let flag = Rc::clone(&asked);
        *worker.hooks.schedule_tick.borrow_mut() = Some(Box::new(move || flag.set(true)));

        connect(&net.alice, &worker.db);
        if bob_returns {
            connect(&net.bob, &worker.db);
        }
        let tabs_and_worker = || {
            for _ in 0..4 {
                block_on(net.alice.tick()).unwrap();
                block_on(net.bob.tick()).unwrap();
                block_on(worker.tick()).unwrap();
            }
        };
        tabs_and_worker();
        std::thread::sleep(Duration::from_millis(30));
        tabs_and_worker();

        let mut runs = 0;
        while asked.replace(false) && runs < 20 {
            block_on(worker.tick()).unwrap();
            runs += 1;
        }
        assert!(runs < 20, "Bob returns {bob_returns}: it never rests");
        assert_eq!(net.alice.pending_upload_count(), 3, "still held");
    }
}
