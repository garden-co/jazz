//! What an app writes to a row while a repair of it (a transaction that only
//! encrypts it again) is on its way to the authority: the repair's refusal,
//! whatever its cause, never takes the write with it. Plain databases, so
//! that each step is the test's.

mod common;

use std::collections::BTreeMap;
use std::path::Path;

use common::*;
use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, ReadTier, RemoteLinkHint, Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    CmpOp, ColumnType, OpenTransactionId, PolicyExpr, PolicyValue, SchemaBuilder, TablePolicies,
    TableSchemaBuilder,
};

/// `items(state, body)`: anyone may update an open one.
fn items() -> JazzSchema {
    let open = PolicyExpr::Cmp {
        column: "state".to_owned(),
        op: CmpOp::Eq,
        value: PolicyValue::Literal(jazz::tools::Value::Text("open".to_owned())),
    };
    let policies = TablePolicies::new()
        .with_select(PolicyExpr::True)
        .with_insert(PolicyExpr::True)
        .with_delete(PolicyExpr::True)
        .with_update(Some(open), PolicyExpr::True);
    let table = TableSchemaBuilder::new("items")
        .column("state", ColumnType::Text)
        .column("body", ColumnType::Text)
        .policies(policies);
    JazzSchema::new(&SchemaBuilder::new().table(table).build()).unwrap()
}

fn open(node: u8, who: AuthorSubject, path: Option<&Path>) -> Db {
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author: who,
    };
    let config = DbConfig::new(items(), identity);
    match path {
        Some(path) => block_on(Db::open_at(config, path, FileOptions::default())).unwrap(),
        None => block_on(Db::open(config)).unwrap(),
    }
}

/// A tab's database: memory, over a relay that uploads for it.
fn tab(node: u8, who: AuthorSubject, relay: &Db) -> (Db, Upstream) {
    let tab = open(node, who, None);
    block_on(tab.set_non_durable_client());
    block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
    let link = link_as(&tab, relay, who).0;
    (tab, link)
}

fn authority() -> (Db, [RowUuid; 3]) {
    let server = open(0, AuthorSubject::SYSTEM, None);
    block_on(server.set_authority()).unwrap();
    let rows = ["open", "open", "locked"].map(|state| {
        let cells = BTreeMap::from([
            ("state".to_owned(), text(state)),
            ("body".to_owned(), text("as written")),
        ]);
        block_on(server.insert("items", cells, Default::default()))
            .unwrap()
            .row_uuid()
    });
    (server, rows)
}

fn body(value: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("body".to_owned(), text(value))])
}

/// A repair of `rows`, committed on `db`.
fn repair(db: &Db, rows: &[RowUuid]) {
    let id = OpenTransactionId::new();
    block_on(db.begin_serializable(id)).unwrap();
    for row in rows {
        let cells = body("sealed again");
        block_on(
            db.tx_ref(id)
                .update("items", *row, cells, Default::default()),
        )
        .unwrap();
    }
    block_on(db.commit_reseal_handle(id)).unwrap();
}

fn bodies(db: &Db) -> BTreeMap<RowUuid, Value> {
    all(db, Query::from("items"))
        .unwrap()
        .iter()
        .map(|row| (row.row_uuid(), row.cell("body").unwrap()))
        .collect()
}

fn follow(db: &Db) -> impl Sized + use<> {
    let query = db.prepare_query(&Query::from("items")).unwrap();
    block_on(db.subscribe(&query, Default::default())).unwrap()
}

/// The app's edits of `rows[0]` and its deletion of `rows[1]`.
fn write(db: &Db, rows: &[RowUuid]) {
    block_on(db.update("items", rows[0], body("draft"), Default::default())).unwrap();
    block_on(db.update("items", rows[0], body("edited"), Default::default())).unwrap();
    block_on(db.delete("items", rows[1], Default::default())).unwrap();
}

fn assert_kept(dbs: &[&Db], rows: &[RowUuid]) {
    let kept = BTreeMap::from([(rows[0], text("edited")), (rows[2], text("as written"))]);
    for db in dbs {
        assert_eq!(bodies(db), kept);
        assert_eq!(db.pending_upload_count(), 0);
    }
}

/// Contract: edits and a deletion made over a repair that is then refused go
/// up as written over the version the repair was made over; so do those over
/// a second repair made over the first.
#[test]
fn writes_over_a_refused_repair_are_kept() {
    for repairs in [1, 2] {
        let alice = account(0xa1);
        let (server, rows) = authority();
        let db = open(1, alice, None);
        let _link = link_as(&db, &server, alice);
        let _open = follow(&db);
        pump(&server, &db);
        for _ in 0..repairs {
            repair(&db, &rows);
        }
        write(&db, &rows);
        pump(&server, &db);
        assert_kept(&[&db, &server], &rows);
    }
}

/// Contract: a write that waits for a repair's answer asks the host for no
/// turn meanwhile; a new connection does.
#[test]
fn a_write_that_waits_for_a_repair_lets_the_host_rest() {
    let alice = account(0xa1);
    let (server, rows) = authority();
    let db = open(1, alice, None);
    let link = link_as(&db, &server, alice);
    let _open = follow(&db);
    pump(&server, &db);
    repair(&db, &rows);
    write(&db, &rows);
    assert!(db.owes_requests_sent());
    for _ in 0..3 {
        block_on(db.tick()).unwrap();
        assert!(!db.owes_requests_sent());
        // Waits behind them.
        block_on(db.update("items", rows[0], body("edited"), Default::default())).unwrap();
        assert!(!db.owes_requests_sent());
    }
    drop(link);
    let _link = link_as(&db, &server, alice);
    assert!(db.owes_requests_sent(), "the repair is sent again");
    pump(&server, &db);
    assert_kept(&[&db, &server], &rows);
}

/// Contract: over an accepted repair they are writes like any other.
#[test]
fn writes_over_an_accepted_repair_are_kept() {
    let alice = account(0xa1);
    let (server, rows) = authority();
    let db = open(1, alice, None);
    let _link = link_as(&db, &server, alice);
    let _open = follow(&db);
    pump(&server, &db);
    repair(&db, &rows[..2]);
    write(&db, &rows);
    pump(&server, &db);
    assert_kept(&[&db, &server], &rows);
}

/// Contract: the app's own refused edit still takes the edits built on it,
/// and the app is told of both.
#[test]
fn writes_over_the_apps_own_refused_write_are_refused() {
    let alice = account(0xa1);
    let (server, rows) = authority();
    let db = open(1, alice, None);
    db.track_upstream_rejections();
    let _link = link_as(&db, &server, alice);
    let _open = follow(&db);
    pump(&server, &db);
    let id = OpenTransactionId::new();
    block_on(db.begin_serializable(id)).unwrap();
    for row in rows {
        block_on(
            db.tx_ref(id)
                .update("items", row, body("mine"), Default::default()),
        )
        .unwrap();
    }
    block_on(db.commit_serializable_handle(id)).unwrap();
    block_on(db.update("items", rows[0], body("on mine"), Default::default())).unwrap();
    pump(&server, &db);
    for db in [&db, &server] {
        assert_eq!(bodies(db)[&rows[0]], text("as written"));
    }
    let told = db.take_upstream_rejections();
    assert_eq!(told.len(), 2, "{told:?}");
    assert!(told[0].serializable && !told[1].serializable);
    assert_eq!(told[1].rows[0].row, rows[0]);
    assert_eq!(db.upload_status().rejected, 2);
}

/// Contract: they are kept too if the app closes before the repair is
/// answered, or once it was refused and before they were sent.
#[test]
fn writes_over_a_refused_repair_survive_a_restart() {
    for turns in 0..4 {
        let alice = account(0xa1);
        let (server, rows) = authority();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.db");
        let db = open(1, alice, Some(&path));
        let link = link_as(&db, &server, alice);
        let opened = follow(&db);
        pump(&server, &db);
        repair(&db, &rows);
        write(&db, &rows);
        for _ in 0..turns {
            block_on(db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        drop((opened, link, db));
        let db = open(1, alice, Some(&path));
        let _link = link_as(&db, &server, alice);
        let _open = follow(&db);
        pump(&server, &db);
        pump(&server, &db);
        assert_kept(&[&db, &server], &rows);
    }
}

/// Contract: so are a browser tab's, over its own repair and over another
/// tab's, at whatever moment it learns that the repair was refused.
///
/// ```text
/// tab 1 ──repair──► worker ──► authority ✗
/// tab 1 or tab 2 ──edits, deletion──► worker ──(once answered)──► ✓
/// ```
#[test]
fn a_tabs_writes_over_a_refused_repair_are_kept() {
    for same in [true, false] {
        for turns in 0..8 {
            let alice = account(0xa1);
            let (server, rows) = authority();
            let worker = open(7, alice, None);
            block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
            let _up = link_as(&worker, &server, alice);
            let (first, _first) = tab(8, alice, &worker);
            let (second, _second) = tab(9, alice, &worker);
            let _open = (follow(&first), follow(&second));
            let settle = |turns: usize| {
                for _ in 0..turns {
                    for db in [&first, &second, &worker, &server] {
                        block_on(db.tick()).unwrap();
                    }
                }
            };
            settle(20);
            repair(&first, &rows);
            settle(turns);
            write(if same { &first } else { &second }, &rows);
            settle(30);
            assert_kept(&[&first, &second, &worker, &server], &rows);
        }
    }
}

/// Contract: so are they if the worker refuses the repair itself, since it
/// was made over the app's own write of a locked row, which the authority had
/// refused before the tab knew.
///
/// ```text
/// tab ──write of the locked row──► worker ──► authority ✗
/// tab ──repair (over that write)──► worker ✗
/// tab 1 or tab 2 ──edits, deletion──► worker ──► authority ✓
/// ```
#[test]
fn a_tabs_writes_over_a_repair_its_worker_refuses_are_kept() {
    for same in [true, false] {
        for (before, after) in (0..6).flat_map(|before| (0..3).map(move |after| (before, after))) {
            let alice = account(0xa1);
            let (server, rows) = authority();
            let worker = open(7, alice, None);
            block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
            let _up = link_as(&worker, &server, alice);
            let (first, _first) = tab(8, alice, &worker);
            let (second, _second) = tab(9, alice, &worker);
            let _open = (follow(&first), follow(&second));
            let settle = |turns: usize| {
                for _ in 0..turns {
                    for db in [&first, &second, &worker, &server] {
                        block_on(db.tick()).unwrap();
                    }
                }
            };
            settle(20);
            block_on(first.update("items", rows[2], body("mine"), Default::default())).unwrap();
            settle(before);
            repair(&first, &rows);
            settle(after);
            write(if same { &first } else { &second }, &rows);
            settle(30);
            assert_kept(&[&first, &second, &worker, &server], &rows);
        }
    }
}

/// Contract: so are they if the worker starts again under its open tabs, at
/// whatever moment around the refusal, before the tab was told of it.
///
/// ```text
/// tab 1 ──repair──► worker ──► authority ✗
///                   worker (told) ──✗ closed, started again
/// tab 1 or tab 2 ──edits, deletion──► worker ──► authority ✓
/// ```
#[test]
fn a_tabs_writes_over_a_refused_repair_survive_a_restart_of_its_worker() {
    for same in [true, false] {
        for (sent, answered) in (0..4).flat_map(|sent| (0..4).map(move |answer| (sent, answer))) {
            let alice = account(0xa1);
            let (server, rows) = authority();
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("worker.db");
            let start = || {
                let worker = open(7, alice, Some(&path));
                block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
                let up = link_as(&worker, &server, alice);
                (up, worker)
            };
            let (up, worker) = start();
            let (first, one) = tab(8, alice, &worker);
            let (second, two) = tab(9, alice, &worker);
            let _open = (follow(&first), follow(&second));
            let settle = |worker: &Db, turns: usize| {
                for _ in 0..turns {
                    for db in [&first, &second, worker, &server] {
                        block_on(db.tick()).unwrap();
                    }
                }
            };
            settle(&worker, 20);
            repair(&first, &rows);
            settle(&worker, sent);
            // The tabs do nothing meanwhile.
            for _ in 0..answered {
                block_on(worker.tick()).unwrap();
                block_on(server.tick()).unwrap();
            }
            write(if same { &first } else { &second }, &rows);
            first.detach_connection(&one);
            second.detach_connection(&two);
            drop((up, worker));
            let (_up, worker) = start();
            let _links = [&first, &second].map(|tab| link_as(tab, &worker, alice));
            settle(&worker, 40);
            assert_kept(&[&first, &second, &worker, &server], &rows);
        }
    }
}

/// Contract: the app is told of no refused repair, through its refusals or
/// its upload status, though it is told of its own write that is refused for
/// its own sake, with a restart in between or not.
#[test]
fn a_refused_repair_is_not_told_as_the_apps_write() {
    for turns in [None, Some(0), Some(1), Some(2), Some(3)] {
        let alice = account(0xa1);
        let (server, rows) = authority();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.db");
        let opened = || {
            let db = open(1, alice, Some(&path));
            db.track_upstream_rejections();
            let link = link_as(&db, &server, alice);
            let live = follow(&db);
            (link, live, db)
        };
        let mut app = opened();
        pump(&server, &app.2);
        repair(&app.2, &rows);
        write(&app.2, &rows);
        // The authority locked this row.
        block_on(
            app.2
                .update("items", rows[2], body("mine"), Default::default()),
        )
        .unwrap();
        let mut told = Vec::new();
        let mut counted = 0;
        if let Some(turns) = turns {
            for _ in 0..turns {
                block_on(app.2.tick()).unwrap();
                block_on(server.tick()).unwrap();
            }
            told.extend(app.2.take_upstream_rejections());
            counted += app.2.upload_status().rejected;
            drop(app);
            app = opened();
        }
        pump(&server, &app.2);
        pump(&server, &app.2);
        told.extend(app.2.take_upstream_rejections());
        counted += app.2.upload_status().rejected;
        let of: Vec<_> = told
            .iter()
            .map(|refusal| (refusal.serializable, refusal.rows[0].row))
            .collect();
        assert_eq!(of, [(false, rows[2])], "{turns:?}: {told:?}");
        assert_eq!(counted, 1, "{turns:?}");
        assert_kept(&[&app.2, &server], &rows);
    }
}

/// Contract: nor is a tab's told by its worker, which reports what a tab
/// that is gone wrote, started again before the answer.
#[test]
fn a_closed_tabs_refused_repair_is_not_told_as_a_write() {
    let alice = account(0xa1);
    let (server, rows) = authority();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("worker.db");
    let worker = open(7, alice, Some(&path));
    worker.track_upstream_rejections();
    block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
    let up = link_as(&worker, &server, alice);
    let (first, link) = tab(8, alice, &worker);
    let live = follow(&first);
    for _ in 0..20 {
        for db in [&first, &worker, &server] {
            block_on(db.tick()).unwrap();
        }
    }
    drop(up);
    repair(&first, &rows);
    block_on(first.update("items", rows[2], body("mine"), Default::default())).unwrap();
    pump(&worker, &first);
    drop((live, link, first, worker));
    let worker = open(7, alice, Some(&path));
    worker.track_upstream_rejections();
    let _up = link_as(&worker, &server, alice);
    pump(&server, &worker);
    pump(&server, &worker);
    let told = worker.take_upstream_rejections();
    assert_eq!(told.len(), 1, "{told:?}");
    assert_eq!(
        (told[0].serializable, told[0].rows[0].row),
        (false, rows[2])
    );
    assert_eq!(worker.pending_upload_count(), 0);
}

/// Contract: whatever a device does while its connection comes and goes, the
/// app is told of a refused write once, and never of a refused repair.
#[test]
fn a_refusal_is_told_once_however_often_the_device_reconnects() {
    for connections in 1..4 {
        let alice = account(0xa1);
        let (server, rows) = authority();
        let db = open(1, alice, None);
        db.track_upstream_rejections();
        let mut link = link_as(&db, &server, alice);
        let _open = follow(&db);
        pump(&server, &db);
        block_on(db.update("items", rows[2], body("mine"), Default::default())).unwrap();
        repair(&db, &rows[1..2]);
        repair(&db, &rows);
        block_on(db.tick()).unwrap();
        for _ in 0..connections {
            drop(link);
            link = link_as(&db, &server, alice);
        }
        pump(&server, &db);
        pump(&server, &db);
        let told: Vec<_> = db
            .take_upstream_rejections()
            .iter()
            .map(|refusal| (refusal.serializable, refusal.rows.len()))
            .collect();
        assert_eq!(told, [(false, 1)], "{connections} connections");
        assert_eq!(db.upload_status().rejected, 1);
        assert_eq!(db.pending_upload_count(), 0);
    }
}

/// The app's transaction: it reads every item, and writes to `row`.
fn transact(db: &Db, row: RowUuid) {
    let id = OpenTransactionId::new();
    block_on(db.begin_serializable(id)).unwrap();
    let items = db.prepare_query(&Query::from("items")).unwrap();
    let tx = db.tx_ref(id);
    let read = block_on(tx.all_prepared_at(&items, false, None, ReadTier::LocalOnly));
    assert_eq!(read.unwrap().len(), 3);
    block_on(tx.update("items", row, body("draft"), Default::default())).unwrap();
    block_on(db.commit_serializable_handle(id)).unwrap();
}

/// Contract: a serializable transaction of the app that read a row over a
/// repair which is then refused is judged as if it had read the version
/// beneath the repair: it is accepted, and so are the edits built on it,
/// whichever row it writes, with a restart at any step. What is beneath the
/// repair may be an edit that was accepted since.
///
/// ```text
/// db: repair ✗ ── tx: reads all, writes a row ── edit   ──► both accepted
/// ```
#[test]
fn a_transaction_that_read_a_row_over_a_refused_repair_is_kept() {
    // The rows of each repair: the second waits for the first, and the
    // transaction for both.
    let cases = (0..2).flat_map(|row| {
        [
            (row, vec![vec![0, 2]], false),
            (row, vec![vec![0, 2], vec![0, 2]], false),
            (row, vec![vec![0, 2], vec![2]], false),
            (row, vec![vec![0, 2]], true),
        ]
    });
    let restarts = [None, Some(0), Some(1), Some(2), Some(3), Some(4), Some(5)];
    for ((written, repairs, edited), steps) in
        cases.flat_map(|case| restarts.map(|steps| (case.clone(), steps)))
    {
        let alice = account(0xa1);
        let (server, rows) = authority();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.db");
        let opened = || {
            let db = open(1, alice, Some(&path));
            let link = link_to_lose(&db, &server, alice);
            let live = follow(&db);
            (link, live, db)
        };
        let mut app = opened();
        pump(&server, &app.2);
        if edited {
            block_on(
                app.2
                    .update("items", rows[0], body("first"), Default::default()),
            )
            .unwrap();
            block_on(app.2.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        for repaired in &repairs {
            let repaired: Vec<_> = repaired.iter().map(|at| rows[*at]).collect();
            repair(&app.2, &repaired);
        }
        if edited {
            block_on(app.2.tick()).unwrap();
        }
        let row = rows[written];
        transact(&app.2, row);
        block_on(
            app.2
                .update("items", row, body("edited"), Default::default()),
        )
        .unwrap();
        if let Some(steps) = steps {
            for step in 0..steps {
                let next = if step % 2 == 0 { &app.2 } else { &server };
                block_on(next.tick()).unwrap();
            }
            // What it sent last does not arrive.
            server.disconnect_subscriber(app.0.1);
            drop(app);
            app = opened();
        }
        pump(&server, &app.2);
        pump(&server, &app.2);
        for db in [&app.2, &server] {
            assert_eq!(
                bodies(db)[&row],
                text("edited"),
                "row {written}, repairs of {repairs:?}, edited {edited}, a restart after {steps:?}"
            );
            assert_eq!(db.pending_upload_count(), 0);
        }
    }
}

/// Contract: a tab whose own write reached the worker after a newer one of
/// another tab learns what became of the row once the server has both: it
/// does not go on showing one it deleted.
///
/// ```text
/// first:  repair ✗ ─ repair ✗ ── delete ──────►│
/// second: ────────────────────────── edit ─►│  │
///                    worker ──repair, edit──► server ──delete──► server
/// ```
#[test]
fn a_tab_shows_no_row_it_deleted_before_another_tabs_edit() {
    for repairs in 0..3 {
        let alice = account(0xa1);
        let (server, rows) = authority();
        let worker = open(7, alice, None);
        block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
        let up = link_as(&worker, &server, alice);
        let (first, _first) = tab(8, alice, &worker);
        let (second, _second) = tab(9, alice, &worker);
        let _live = (follow(&first), follow(&second));
        let turns = |dbs: &[&Db]| {
            for _ in 0..20 {
                for db in dbs {
                    block_on(db.tick()).unwrap();
                }
            }
        };
        turns(&[&first, &second, &worker, &server]);
        drop(up);
        for _ in 0..repairs {
            repair(&first, &rows);
        }
        turns(&[&first, &worker]);
        block_on(first.delete("items", rows[1], Default::default())).unwrap();
        block_on(second.update("items", rows[1], body("mine"), Default::default())).unwrap();
        turns(&[&second, &worker]);
        turns(&[&first, &worker]);
        let _up = link_as(&worker, &server, alice);
        turns(&[&first, &second, &worker, &server]);
        let left = bodies(&server);
        assert_eq!(left.len(), 2);
        for db in [&first, &second, &worker] {
            assert_eq!(bodies(db), left, "after {repairs} repairs");
        }
    }
}

/// Contract: what waits for a repair's answer arrives in the order the app
/// made it: writes to the repaired rows and to others, and a transaction
/// over both, whichever way the repair is answered.
#[test]
fn writes_that_wait_for_a_repair_arrive_in_order() {
    use jazz::e2ee::TransactionFate;
    for repaired in [2, 3] {
        let alice = account(0xa1);
        let (server, rows) = authority();
        let db = open(1, alice, None);
        let _link = link_as(&db, &server, alice);
        let _open = follow(&db);
        pump(&server, &db);
        repair(&db, &rows[..repaired]);
        let insert = |value: &str| {
            let mut cells = body(value);
            cells.insert("state".to_owned(), text("open"));
            let written = block_on(db.insert("items", cells, Default::default())).unwrap();
            written.mergeable_tx_id()
        };
        let update = |row: RowUuid, value: &str| {
            let written = block_on(db.update("items", row, body(value), Default::default()));
            written.unwrap().mergeable_tx_id()
        };
        let mut made = vec![insert("before"), update(rows[0], "over the repair")];
        made.push(insert("between"));
        let both = OpenTransactionId::new();
        block_on(db.begin_mergeable(both)).unwrap();
        let mut cells = body("beside it");
        cells.insert("state".to_owned(), text("open"));
        block_on(db.tx_ref(both).insert("items", cells, Default::default())).unwrap();
        block_on(
            db.tx_ref(both)
                .update("items", rows[1], body("in one go"), Default::default()),
        )
        .unwrap();
        made.push(block_on(db.commit_mergeable_handle(both)).unwrap().0);
        made.push(insert("after"));
        pump(&server, &db);
        let landed: Vec<u64> = made
            .iter()
            .map(|tx| match block_on(db.transaction_fate(*tx)).unwrap() {
                TransactionFate::Accepted(at) => at,
                fate => panic!("{fate:?}"),
            })
            .collect();
        assert!(landed.is_sorted(), "{landed:?}");
        assert_eq!(bodies(&server)[&rows[0]], text("over the repair"));
        assert_eq!(bodies(&server)[&rows[1]], text("in one go"));
    }
}

/// Contract: a write that waits for a repair's answer, made offline and
/// over a restart, holds as any offline write: it is on the device at once,
/// its wait for the authority ends once the connection is back.
#[test]
fn a_write_over_an_unanswered_repair_waits_as_an_offline_write() {
    use futures::FutureExt;
    use jazz::tx::DurabilityTier::{Global, Local};
    for repaired in [2, 3] {
        let alice = account(0xa1);
        let (server, rows) = authority();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.db");
        {
            let db = open(1, alice, Some(&path));
            let link = link_as(&db, &server, alice);
            let _open = follow(&db);
            pump(&server, &db);
            drop(link);
            repair(&db, &rows[..repaired]);
            write(&db, &rows);
        }
        for _ in 0..3 {
            let db = open(1, alice, Some(&path));
            block_on(db.tick()).unwrap();
            assert_eq!(bodies(&db)[&rows[0]], text("edited"));
        }
        let db = open(1, alice, Some(&path));
        let last = block_on(db.update("items", rows[0], body("edited"), Default::default()));
        let last = last.unwrap().mergeable_tx_id();
        assert!(matches!(
            db.wait_for_transaction(last, Local).now_or_never(),
            Some(Ok(_))
        ));
        assert!(
            db.wait_for_transaction(last, Global)
                .now_or_never()
                .is_none()
        );
        let _link = link_as(&db, &server, alice);
        let _open = follow(&db);
        pump(&server, &db);
        assert!(matches!(
            db.wait_for_transaction(last, Global).now_or_never(),
            Some(Ok(_))
        ));
        assert_kept(&[&db, &server], &rows);
    }
}

/// Contract: the mark is entry 0 of the stored commit's `own` list, and no
/// transaction of an app has one, the first in an empty store or a later.
#[test]
fn only_a_repair_is_marked() {
    let alice = account(0xa1);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("device.db");
    {
        let db = open(1, alice, Some(&path));
        block_on(db.set_remote_link_hint(RemoteLinkHint::Live));
        let server = open(0, AuthorSubject::SYSTEM, None);
        let _link = link_as(&db, &server, alice);
        let insert = || {
            let id = OpenTransactionId::new();
            block_on(db.begin_serializable(id)).unwrap();
            let mut cells = body("the app's");
            cells.insert("state".to_owned(), text("open"));
            let written = block_on(db.tx_ref(id).insert("items", cells, Default::default()));
            block_on(db.commit_serializable_handle(id)).unwrap();
            written.unwrap().row_uuid()
        };
        let row = insert();
        insert();
        repair(&db, &[row]);
        insert();
    }
    let store = rusqlite::Connection::open(&path).unwrap();
    let mut stored = store
        .prepare("SELECT tx, own FROM _jazz_pending ORDER BY tx")
        .unwrap();
    let own: Vec<(i64, String)> = stored
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    println!("{own:?}");
    assert_eq!(own.len(), 4);
    for (at, (tx, own)) in own.iter().enumerate() {
        assert!(*tx > 0);
        let entries: Vec<u64> = serde_json::from_str(own).unwrap();
        assert_eq!(entries.contains(&0), at == 2, "{own}");
        assert!(at != 2 || own.starts_with("[0,"), "{own}");
    }
}
