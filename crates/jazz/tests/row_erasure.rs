//! Erasing rows (SPEC 4 §4.11, `Db::erase_rows`): the authority deletes
//! every version of each listed row on every branch, with the chunks only
//! they referenced, and leaves a tombstone with no content at the
//! erasure's own position. The row is never written again: an update,
//! delete, restore or insert of its id is refused with `row_erased`, also
//! when it comes from a replica that was offline. Replicas get the
//! tombstone the way they get any write.
//!
//! What the erasure deleted shows in no public read, so the tests that pin
//! it count the stored rows in the SQLite file, as the truncation tests do.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, ErrorCode, FileOptions, InsertOptions, ReadOpts, Reason,
    SubscriptionEvent, SyncMessage, Transport, TransportError, WireKind, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, RowDescriptor, Schema, TableName,
    TableSchema,
};

use crate::common::{allow_all_policies, compile_schema};

/// `notes(doc, cursor, body)`, full history, with `body` merging as text.
fn schema() -> JazzSchema {
    compile_schema(&Schema::from([(
        TableName::new("notes"),
        TableSchema {
            columns: RowDescriptor::new(vec![
                ColumnDescriptor::new("doc", ColumnType::Text),
                ColumnDescriptor::new("cursor", ColumnType::Text),
                ColumnDescriptor::new("body", ColumnType::Text)
                    .merge_strategy(ColumnMergeStrategy::Text),
            ]),
            indexed_columns: None,
            composite_indexes: Vec::new(),
            policies: allow_all_policies(),
            specialised_indexes: Vec::new(),
            sharding: None,
            branch_by: Vec::new(),
            history: Default::default(),
        },
    )]))
}

fn open_at(node: u8, path: &Path) -> Db {
    block_on(Db::open_at(
        DbConfig::new(
            schema(),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author: AuthorSubject::SYSTEM,
            },
        ),
        path,
        FileOptions::default(),
    ))
    .unwrap()
}

fn authority_at(path: &Path) -> Db {
    let db = open_at(0, path);
    block_on(db.set_authority()).unwrap();
    db
}

struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        jazz::wire::current_wire_features()
    }
}

fn link(client: &Db, server: &Db) -> jazz::db::Upstream {
    link_over(client, server, Rc::new(RefCell::new(VecDeque::new())))
}

/// [`link`], with the client's messages to the server passing through `up`.
fn link_over(
    client: &Db,
    server: &Db,
    up: Rc<RefCell<VecDeque<SyncMessage>>>,
) -> jazz::db::Upstream {
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let link = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
    })));
    server
        .accept_subscriber(
            Box::new(Pipe {
                out: down,
                inbound: up,
            }),
            AuthorSubject::SYSTEM,
        )
        .unwrap();
    link
}

fn pump(server: &Db, clients: &[&Db]) {
    for _ in 0..6 {
        for client in clients {
            block_on(client.tick()).unwrap();
        }
        block_on(server.tick()).unwrap();
    }
    for client in clients {
        block_on(client.tick()).unwrap();
    }
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn cells(doc: &str, cursor: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("doc".to_owned(), text(doc)),
        ("cursor".to_owned(), text(cursor)),
        ("body".to_owned(), text("hello")),
    ])
}

fn insert(db: &Db, id: RowUuid, doc: &str, cursor: &str) {
    try_insert(db, id, doc, cursor).unwrap();
}

fn try_insert(db: &Db, id: RowUuid, doc: &str, cursor: &str) -> Result<(), jazz::db::Error> {
    block_on(db.insert(
        "notes",
        cells(doc, cursor),
        InsertOptions {
            row_id: Some(id),
            ..Default::default()
        },
    ))
    .map(|_| ())
}

fn set(db: &Db, id: RowUuid, column: &str, value: &str) {
    try_set(db, id, column, value).unwrap();
}

fn try_set(db: &Db, id: RowUuid, column: &str, value: &str) -> Result<(), jazz::db::Error> {
    block_on(db.update(
        "notes",
        id,
        BTreeMap::from([(column.to_owned(), text(value))]),
        Default::default(),
    ))
    .map(|_| ())
}

/// The position of `notes` row `id`'s current version in the store at `path`.
fn position(path: &Path, id: RowUuid) -> u64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    let stored: String = conn
        .query_row(
            "SELECT stored_tbl FROM _jazz_names WHERE tbl = 'notes' AND col = '' LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    conn.query_row(
        &format!("SELECT _clock FROM \"{stored}\" WHERE id = ?1"),
        [id.0.as_bytes().to_vec()],
        |r| r.get::<_, i64>(0),
    )
    .unwrap() as u64
}

/// `(doc, cursor)` of each row in `doc` (every row for `None`).
fn read(db: &Db, doc: Option<&str>) -> Vec<(String, String)> {
    let mut query = Query::from("notes");
    if let Some(doc) = doc {
        query = query.filter(eq(col("doc"), lit(text(doc))));
    }
    let prepared = db.prepare_query(&query).unwrap();
    block_on(db.all(&prepared, ReadOpts::default()))
        .unwrap()
        .iter()
        .map(|row| {
            let cell = |name: &str| match row.cells().find(|(cell, _)| *cell == name) {
                Some((_, Some(Value::String(text)))) => text.clone(),
                other => panic!("{name}: {other:?}"),
            };
            (cell("doc"), cell("cursor"))
        })
        .collect()
}

/// The stored versions of `notes` row `id` at `path`: `(current, history)`,
/// the current one as `(_state, every stored cell NULL)`.
fn stored(path: &Path, id: RowUuid) -> (Option<(i64, bool)>, i64) {
    let conn = rusqlite::Connection::open(path).unwrap();
    let table: String = conn
        .query_row(
            "SELECT stored_tbl FROM _jazz_names WHERE tbl = 'notes' AND col = '' LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let columns: Vec<String> = conn
        .prepare("SELECT stored_col FROM _jazz_names WHERE tbl = 'notes' AND col <> ''")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let nulls = columns
        .iter()
        .map(|column| format!("\"{column}\" IS NULL"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let current = conn
        .query_row(
            &format!("SELECT _state, {nulls} FROM \"{table}\" WHERE id = ?1"),
            [id.0.as_bytes().to_vec()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .ok();
    let history = conn
        .query_row(
            &format!("SELECT count(*) FROM \"{table}__h\" WHERE id = ?1"),
            [id.0.as_bytes().to_vec()],
            |row| row.get(0),
        )
        .unwrap();
    (current, history)
}

/// Deleted (2), no content (1), purged (8).
const TOMBSTONE: i64 = 2 | 1 | 8;

/// Alice edits two notes on the authority; the app's backend erases the
/// first. Its history is gone and its current version is a tombstone with
/// every cell NULL; reads leave it out. The other note keeps all of it.
/// An id the table never held is skipped, and erasing again changes
/// nothing.
#[test]
fn erasure_deletes_every_version_and_leaves_an_empty_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("authority.sqlite");
    let db = authority_at(&path);
    for id in [row(1), row(2)] {
        insert(&db, id, "a", "0");
        for step in 1..4 {
            set(&db, id, "cursor", &step.to_string());
        }
    }
    block_on(db.tick()).unwrap();

    let erasure = block_on(db.erase_rows("notes", &[row(1), row(9)])).unwrap();

    assert_eq!(erasure.rows, [row(1)]);
    assert_eq!(erasure.versions_deleted, 3);
    assert_eq!(stored(&path, row(1)), (Some((TOMBSTONE, true)), 0));
    assert_eq!(stored(&path, row(2)).1, 3);
    assert_eq!(read(&db, None), [("a".into(), "3".into())]);

    block_on(db.tick()).unwrap();
    let again = block_on(db.erase_rows("notes", &[row(1)])).unwrap();
    assert_eq!(again.rows, []);
}

/// Alice's note holds cursors large enough to be chunked. Erasing it
/// releases every chunk its versions referenced.
#[test]
fn erasure_releases_the_rows_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let db = authority_at(&dir.path().join("authority.sqlite"));
    let large = |fill: &str| fill.repeat(jazz::large_values::INLINE_VALUE_MAX_BYTES + 1);
    insert(&db, row(1), "a", &large("x"));
    set(&db, row(1), "cursor", &large("y"));
    assert_eq!(db.large_value_nodes_for_test().unwrap().1, 2);
    block_on(db.tick()).unwrap();

    block_on(db.erase_rows("notes", &[row(1)])).unwrap();
    block_on(db.tick()).unwrap();

    assert_eq!(db.large_value_nodes_for_test().unwrap().1, 0);
}

/// After an erasure the row is never written again by the backend: an
/// update, a delete, a restore and an insert of its id are all refused
/// with `row_erased`, and the tombstone stays as it was.
#[test]
fn an_erased_row_is_never_written_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("authority.sqlite");
    let db = authority_at(&path);
    insert(&db, row(1), "a", "0");
    block_on(db.tick()).unwrap();
    block_on(db.erase_rows("notes", &[row(1)])).unwrap();

    let refusals = [
        try_set(&db, row(1), "cursor", "1"),
        block_on(db.delete("notes", row(1), Default::default())).map(|_| ()),
        block_on(db.restore("notes", row(1), None, Default::default())).map(|_| ()),
        block_on(db.restore(
            "notes",
            row(1),
            Some(cells("a", "back")),
            Default::default(),
        ))
        .map(|_| ()),
        try_insert(&db, row(1), "a", "again"),
    ];

    for refusal in refusals {
        let error = refusal.expect_err("an erased row");
        assert_eq!(error.code, ErrorCode::WriteRejected, "{error:?}");
        assert_eq!(error.reason, Some(Reason::RowErased), "{error:?}");
    }
    assert_eq!(stored(&path, row(1)), (Some((TOMBSTONE, true)), 0));
}

/// The authority and Bob, who held note 1 and was offline while the
/// backend erased it; `edits` are what Bob did offline.
struct Away {
    server: Db,
    bob: Db,
    server_path: std::path::PathBuf,
    _kept: (
        tempfile::TempDir,
        jazz::db::SubscriptionStream,
        jazz::db::Upstream,
    ),
}

fn erased_while_bob_is_away(edits: impl FnOnce(&Db)) -> Away {
    let dir = tempfile::tempdir().unwrap();
    let server_path = dir.path().join("server.sqlite");
    let server = authority_at(&server_path);
    let bob = open_at(2, &dir.path().join("bob.sqlite"));
    let upstream = link(&bob, &server);
    bob.track_upstream_rejections();
    let in_a = Query::from("notes").filter(eq(col("doc"), lit(text("a"))));
    let sub =
        block_on(bob.subscribe(&bob.prepare_query(&in_a).unwrap(), ReadOpts::default())).unwrap();
    insert(&server, row(1), "a", "0");
    insert(&server, row(2), "a", "0");
    pump(&server, &[&bob]);
    assert_eq!(read(&bob, Some("a")).len(), 2);

    assert!(bob.detach_connection(&upstream));
    block_on(server.erase_rows("notes", &[row(1)])).unwrap();
    edits(&bob);
    let upstream = link(&bob, &server);
    pump(&server, &[&bob]);
    Away {
        server,
        bob,
        server_path,
        _kept: (dir, sub, upstream),
    }
}

/// Bob was offline during the erasure. When he reconnects, his live read
/// over doc `a` (resumed from before the erasure) loses the erased note and
/// keeps the other.
#[test]
fn a_replica_resuming_after_an_erasure_loses_the_row() {
    let away = erased_while_bob_is_away(|_| {});
    let bob = &away.bob;

    assert_eq!(read(bob, Some("a")), [("a".into(), "0".into())]);
}

/// Bob edits the erased note offline; when he reconnects, the authority
/// refuses the edit with `row_erased` and the tombstone stays. His edit of
/// the other note, a commit of its own, applies.
#[test]
fn an_offline_edit_of_an_erased_row_is_refused() {
    let away = erased_while_bob_is_away(|bob| {
        set(bob, row(1), "cursor", "bob");
        set(bob, row(2), "cursor", "bob");
    });
    let (server, bob, server_path) = (&away.server, &away.bob, &away.server_path);

    let rejected = block_on(bob.rejected_transactions()).unwrap();
    assert_eq!(rejected.len(), 1, "{rejected:?}");
    assert_eq!(rejected[0].error.code, ErrorCode::WriteRejected);
    assert_eq!(rejected[0].error.reason, Some(Reason::RowErased));
    assert_eq!(stored(server_path, row(1)), (Some((TOMBSTONE, true)), 0));
    assert_eq!(read(server, None), [("a".into(), "bob".into())]);
}

/// A commit is atomic: Bob's offline transaction that edits the erased
/// note and the other one is refused whole, so neither edit applies
/// (SPEC 4 §4.11 names this).
#[test]
fn a_commit_that_writes_an_erased_row_is_refused_whole() {
    use jazz::tools::OpenTransactionId;
    let away = erased_while_bob_is_away(|bob| {
        let open = OpenTransactionId::new();
        block_on(bob.begin_mergeable(open)).unwrap();
        let tx = bob.tx_ref(open);
        for id in [row(1), row(2)] {
            block_on(tx.update(
                "notes",
                id,
                BTreeMap::from([("cursor".to_owned(), text("bob"))]),
                Default::default(),
            ))
            .unwrap();
        }
        block_on(bob.commit_mergeable_handle(open)).unwrap();
    });
    let (server, bob) = (&away.server, &away.bob);

    let rejected = block_on(bob.rejected_transactions()).unwrap();
    assert_eq!(rejected.len(), 1, "{rejected:?}");
    assert_eq!(rejected[0].error.reason, Some(Reason::RowErased));
    assert_eq!(read(server, None), [("a".into(), "0".into())]);
}

/// Bob watches doc `a` while the backend erases a note in it: his live
/// read loses the row at the next sync, as for a delete. A row with a
/// change not yet fanned out to Bob is refused as retryable until the
/// authority's next tick, since that fanout reads the version the change
/// superseded.
#[test]
fn a_live_read_loses_an_erased_row() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(&dir.path().join("server.sqlite"));
    let bob = open_at(2, &dir.path().join("bob.sqlite"));
    let _upstream = link(&bob, &server);
    let in_a = Query::from("notes").filter(eq(col("doc"), lit(text("a"))));
    let _sub =
        block_on(bob.subscribe(&bob.prepare_query(&in_a).unwrap(), ReadOpts::default())).unwrap();
    insert(&server, row(1), "a", "0");
    insert(&server, row(2), "a", "0");
    pump(&server, &[&bob]);
    assert_eq!(read(&bob, Some("a")).len(), 2);
    set(&server, row(1), "cursor", "1");
    let error = block_on(server.erase_rows("notes", &[row(1)])).expect_err("pending fanout");
    assert_eq!(error.code, ErrorCode::Backpressure);

    block_on(server.tick()).unwrap();
    block_on(server.erase_rows("notes", &[row(1)])).unwrap();
    pump(&server, &[&bob]);

    assert_eq!(read(&bob, Some("a")), [("a".into(), "0".into())]);
}

/// Bob receives the backend's erasure while watching the note. Its prior
/// versions are gone from his store, and a new write is rejected offline.
#[test]
fn a_replica_scrubs_history_and_refuses_writes_after_erasure() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(&dir.path().join("server.sqlite"));
    let bob_path = dir.path().join("bob.sqlite");
    let bob = open_at(2, &bob_path);
    let upstream = link(&bob, &server);
    let query = Query::from("notes");
    let _bob =
        block_on(bob.subscribe(&bob.prepare_query(&query).unwrap(), ReadOpts::default())).unwrap();
    insert(&server, row(1), "a", "0");
    pump(&server, &[&bob]);
    set(&server, row(1), "cursor", "1");
    pump(&server, &[&bob]);
    assert_eq!(stored(&bob_path, row(1)).1, 1);

    block_on(server.erase_rows("notes", &[row(1)])).unwrap();
    pump(&server, &[&bob]);
    assert!(bob.detach_connection(&upstream));

    assert_eq!(stored(&bob_path, row(1)), (Some((TOMBSTONE, true)), 0));
    let error = block_on(bob.update(
        "notes",
        row(1),
        BTreeMap::from([("cursor".into(), text("2"))]),
        Default::default(),
    ))
    .unwrap_err();
    assert_eq!(error.reason, Some(Reason::RowErased));
}

/// A read of `history.notes` lists nothing of an erased row.
#[test]
fn a_history_read_lists_nothing_of_an_erased_row() {
    let dir = tempfile::tempdir().unwrap();
    let db = authority_at(&dir.path().join("authority.sqlite"));
    insert(&db, row(1), "a", "0");
    set(&db, row(1), "cursor", "1");
    let history = || {
        let query = Query::from("history.notes").filter(eq(col("id"), lit(Value::Uuid(row(1).0))));
        let prepared = db.prepare_query(&query).unwrap();
        block_on(db.all(&prepared, ReadOpts::default()))
            .unwrap()
            .len()
    };
    assert_eq!(history(), 2);
    block_on(db.tick()).unwrap();

    block_on(db.erase_rows("notes", &[row(1)])).unwrap();

    assert_eq!(history(), 0);
}

/// Reads that include deleted rows list the deleted row 2 and not the erased
/// row 1, whose tombstone would read as a row of NULLs: a current read, a
/// live one, a count, a read as of a snapshot after the erasure, and the
/// history of both rows.
#[test]
fn a_read_with_deleted_rows_leaves_an_erased_one_out() {
    let dir = tempfile::tempdir().unwrap();
    let db = authority_at(&dir.path().join("authority.sqlite"));
    for id in [1, 2, 3] {
        insert(&db, row(id), "a", "0");
    }
    for id in [1, 2] {
        block_on(db.delete("notes", row(id), Default::default())).unwrap();
    }
    block_on(db.tick()).unwrap();
    let mut opts = ReadOpts::default();
    opts.read_view.include_deleted = true;
    let ids = |query: &Query, opts: ReadOpts| {
        let prepared = db.prepare_query(query).unwrap();
        let mut ids: Vec<_> = block_on(db.all(&prepared, opts))
            .unwrap()
            .iter()
            .map(|row| row.row_uuid())
            .collect();
        ids.sort();
        ids
    };
    let notes = Query::from("notes");
    assert_eq!(ids(&notes, opts.clone()), [row(1), row(2), row(3)]);
    let mut live =
        block_on(db.subscribe(&db.prepare_query(&notes).unwrap(), opts.clone())).unwrap();
    let opening = block_on(live.next_event()).unwrap();
    assert!(matches!(opening, SubscriptionEvent::Delta { .. }));

    let before = block_on(db.capture_snapshot()).unwrap();

    block_on(db.erase_rows("notes", &[row(1)])).unwrap();
    block_on(db.tick()).unwrap();

    assert_eq!(ids(&notes, opts.clone()), [row(2), row(3)]);
    let SubscriptionEvent::Delta {
        removed,
        added,
        updated,
        ..
    } = live.try_next_event().expect("the erased row leaves")
    else {
        panic!("a delta");
    };
    assert_eq!((removed.len(), added.len(), updated.len()), (1, 0, 0));
    for snapshot in [before, block_on(db.capture_snapshot()).unwrap()] {
        let mut past = opts.clone();
        past.read_view.source = jazz::protocol::ReadViewSourceSpec::Snapshot { snapshot };
        assert_eq!(ids(&notes, past), [row(2), row(3)]);
    }
    for (id, versions) in [(1, 0), (2, 1)] {
        let history =
            Query::from("history.notes").filter(eq(col("id"), lit(Value::Uuid(row(id).0))));
        assert_eq!(ids(&history, opts.clone()).len(), versions, "row {id}");
    }
    let count = db.prepare_query(&notes.clone().count()).unwrap();
    let counted = block_on(db.all(&count, opts)).unwrap();
    assert_eq!(
        counted[0].cells().collect::<Vec<_>>(),
        [("count", Some(&Value::U64(2)))]
    );
}

/// A serializable transaction that read a row before its erasure
/// conflicts, as across any write of the row.
#[test]
fn a_serializable_transaction_across_an_erasure_conflicts() {
    use jazz::tools::OpenTransactionId;
    let dir = tempfile::tempdir().unwrap();
    let db = authority_at(&dir.path().join("authority.sqlite"));
    insert(&db, row(1), "a", "0");
    insert(&db, row(2), "a", "0");
    block_on(db.tick()).unwrap();
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    let tx = db.tx_ref(open);
    let prepared = db.prepare_query(&Query::from("notes")).unwrap();
    assert_eq!(block_on(tx.all_prepared(&prepared)).unwrap().len(), 2);
    block_on(db.erase_rows("notes", &[row(1)])).unwrap();
    block_on(tx.update(
        "notes",
        row(2),
        BTreeMap::from([("doc".to_owned(), text("tx"))]),
        Default::default(),
    ))
    .unwrap();

    let error = block_on(db.commit_serializable_handle(open)).expect_err("the row was erased");

    assert_eq!(error.code, ErrorCode::TransactionConflict, "{error:?}");
}

/// Take `turn`s until `future` is done.
fn drive<T>(future: impl Future<Output = T>, turn: &impl Fn()) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..100 {
        if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        turn();
    }
    panic!("not done within 100 turns");
}

/// Bob's serializable transaction reads the notes, deleted ones included,
/// and an update of note 2 goes up with it. A replica of an older version
/// also listed the erased note 1, at its tombstone, where this one doesn't.
/// The authority accepts the commit either way: the tombstone never changes.
/// It conflicts where Bob listed note 1 as it was before the erasure.
#[test]
fn a_serializable_read_may_list_an_erased_row_at_its_tombstone_only() {
    use jazz::tools::OpenTransactionId;
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Listed {
        No,
        AtTombstone,
        BeforeErasure,
    }
    for listed in [Listed::No, Listed::AtTombstone, Listed::BeforeErasure] {
        let dir = tempfile::tempdir().unwrap();
        let server = authority_at(&dir.path().join("server.sqlite"));
        let bob = open_at(2, &dir.path().join("bob.sqlite"));
        let up = Rc::new(RefCell::new(VecDeque::new()));
        let _upstream = link_over(&bob, &server, up.clone());
        let notes = bob.prepare_query(&Query::from("notes")).unwrap();
        let mut opts = ReadOpts::default();
        opts.read_view.include_deleted = true;
        let _sub = block_on(bob.subscribe(&notes, opts.clone())).unwrap();
        insert(&server, row(1), "a", "0");
        insert(&server, row(2), "a", "0");
        block_on(server.delete("notes", row(1), Default::default())).unwrap();
        pump(&server, &[&bob]);
        let deleted_at = position(&dir.path().join("server.sqlite"), row(1));
        let erased_at = block_on(server.erase_rows("notes", &[row(1)])).unwrap().at;
        pump(&server, &[&bob]);

        // Bob ticks, his commit's read is edited on its way, the server ticks.
        let edited = std::cell::Cell::new(0);
        let turn = || {
            block_on(bob.tick()).unwrap();
            for message in up.borrow_mut().iter_mut() {
                let SyncMessage::Commit {
                    kind: WireKind::Serializable { reads, .. },
                    ..
                } = message
                else {
                    continue;
                };
                let at = match listed {
                    Listed::No => None,
                    Listed::AtTombstone => Some(erased_at),
                    Listed::BeforeErasure => Some(deleted_at),
                };
                let id = *row(1).0.as_bytes();
                reads[0].rows.splice(0..0, at.map(|at| (id, None, at)));
                edited.set(edited.get() + 1);
            }
            block_on(server.tick()).unwrap();
        };
        let open = OpenTransactionId::new();
        block_on(bob.begin_serializable(open)).unwrap();
        let tx = bob.tx_ref(open);
        let read_notes = drive(tx.all_prepared_with(&notes, true), &turn).unwrap();
        assert_eq!(read_notes.len(), 1);
        let patch = BTreeMap::from([("doc".to_owned(), text("tx"))]);
        drive(tx.update("notes", row(2), patch, Default::default()), &turn).unwrap();
        // The verdict shows in the server's rows below.
        let _ = drive(bob.commit_serializable_handle(open), &turn);
        for _ in 0..8 {
            turn();
        }
        assert_eq!(edited.get(), 1);

        let applied = read(&server, Some("tx")).len() == 1;
        assert_eq!(applied, listed != Listed::BeforeErasure, "{listed:?}");
    }
}

/// Only the authority erases; a table with `branchBy`, a system table and
/// an unknown table are refused; a row a cross-shard commit holds is
/// refused as retryable.
#[test]
fn what_an_erasure_refuses() {
    use jazz::db::shard::{CommitRef, HeldRow};
    let dir = tempfile::tempdir().unwrap();
    let alice = open_at(1, &dir.path().join("alice.sqlite"));
    insert(&alice, row(1), "a", "0");
    let error = block_on(alice.erase_rows("notes", &[row(1)])).expect_err("a replica");
    assert_eq!(error.code, ErrorCode::Protocol);

    let branched = compile_schema(&Schema::from([(
        TableName::new("todos"),
        TableSchema {
            columns: RowDescriptor::new(vec![
                ColumnDescriptor::new("branch_id", ColumnType::Uuid),
                ColumnDescriptor::new("title", ColumnType::Text),
            ]),
            indexed_columns: None,
            composite_indexes: Vec::new(),
            policies: allow_all_policies(),
            specialised_indexes: Vec::new(),
            sharding: None,
            branch_by: vec!["branch_id".into()],
            history: Default::default(),
        },
    )]));
    let db = block_on(Db::open_at(
        DbConfig::new(
            branched,
            DbIdentity {
                node: NodeUuid::from_bytes([0; 16]),
                author: AuthorSubject::SYSTEM,
            },
        ),
        &dir.path().join("branched.sqlite"),
        FileOptions::default(),
    ))
    .unwrap();
    block_on(db.set_authority()).unwrap();
    let error = block_on(db.erase_rows("todos", &[row(1)])).expect_err("branchBy");
    assert!(error.message.contains("`branchBy`"), "{}", error.message);

    let server = authority_at(&dir.path().join("server.sqlite"));
    let error = block_on(server.erase_rows("__e2ee_merge_resolutions", &[row(1)]))
        .expect_err("a system table");
    assert!(error.message.contains("system table"), "{}", error.message);
    let error = block_on(server.erase_rows("missing", &[row(1)])).expect_err("unknown");
    assert_eq!(error.code, ErrorCode::Schema);

    insert(&server, row(1), "a", "0");
    let (stored, _) = server.stored_column_for_test("notes", "doc");
    let part = CommitRef {
        node: [9; 16],
        tx: 1,
    };
    block_on(server.shard().hold(
        part,
        &[HeldRow {
            table: stored,
            row: *row(1).0.as_bytes(),
        }],
        b"part",
    ))
    .unwrap();
    let error = block_on(server.erase_rows("notes", &[row(1)])).expect_err("held");
    assert_eq!(error.code, ErrorCode::Backpressure);
}
