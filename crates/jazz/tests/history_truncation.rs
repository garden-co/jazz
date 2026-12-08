//! Truncating a row's history (SPEC 4 §4.10, `Db::truncate_history`): the
//! authority gives each listed row a new version with its current content
//! on every branch, keeps the version that one supersedes, and deletes
//! every older one. Writes that need the removed
//! versions (a text merge or a chunked edit over one) are refused with
//! `base_truncated`; plain writes apply as on a latest-only table; a
//! replica that resumes from before the truncation still loses a row that
//! left its result.
//!
//! What the truncation deleted has no effect a public read shows (a read
//! at a past cut just omits the row), so the tests that pin it count the
//! stored history rows in the SQLite file, as the latest-only tests do.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, ErrorCode, FileOptions, InsertOptions, ReadOpts, Reason, SyncMessage,
    Transport, TransportError, block_on,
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
    features: jazz::wire::WireFeatures,
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        let mut joiner = jazz::db::FrameJoiner::default();
        for frame in jazz::db::encode_frames_for_peer(message, self.features)? {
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

fn link(client: &Db, server: &Db) -> jazz::db::Upstream {
    link_with_features(client, server, jazz::wire::current_wire_features())
}

fn link_with_features(
    client: &Db,
    server: &Db,
    features: jazz::wire::WireFeatures,
) -> jazz::db::Upstream {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let link = block_on(client.connect_upstream(Box::new(Pipe {
        features,
        out: up.clone(),
        inbound: down.clone(),
    })));
    server
        .accept_subscriber(
            Box::new(Pipe {
                features,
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

fn insert(db: &Db, id: RowUuid, doc: &str, cursor: &str) {
    block_on(db.insert(
        "notes",
        BTreeMap::from([
            ("doc".to_owned(), text(doc)),
            ("cursor".to_owned(), text(cursor)),
            ("body".to_owned(), text("hello")),
        ]),
        InsertOptions {
            row_id: Some(id),
            ..Default::default()
        },
    ))
    .unwrap();
}

fn set(db: &Db, id: RowUuid, column: &str, value: &str) {
    block_on(db.update(
        "notes",
        id,
        BTreeMap::from([(column.to_owned(), text(value))]),
        Default::default(),
    ))
    .unwrap();
}

/// `(doc, cursor, body)` of each row in `doc` (every row for `None`).
fn read(db: &Db, doc: Option<&str>) -> Vec<(String, String, String)> {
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
            (cell("doc"), cell("cursor"), cell("body"))
        })
        .collect()
}

/// Accepted superseded versions of `notes` row `id` in the store at `path`.
fn history_rows(path: &Path, id: RowUuid) -> i64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    let stored: String = conn
        .query_row(
            "SELECT stored_tbl FROM _jazz_names WHERE tbl = 'notes' AND col = '' LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    conn.query_row(
        &format!(
            "SELECT count(*) FROM \"{stored}__h\" WHERE id = ?1 AND _writer = X'' \
             AND _clock BETWEEN 0 AND {}",
            (1i64 << 52) - 1
        ),
        [id.0.as_bytes().to_vec()],
        |row| row.get(0),
    )
    .unwrap()
}

/// Alice edits two notes four times each on the authority, then the app's
/// backend truncates the history of the first. That row keeps only the
/// version the truncation's own version supersedes (its content now); the
/// other keeps all of its history. Both read as before, and an id the
/// table never held is skipped.
#[test]
fn truncation_keeps_the_current_version_and_drops_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("authority.sqlite");
    let db = authority_at(&path);
    for id in [row(1), row(2)] {
        insert(&db, id, "a", "0");
        for step in 1..4 {
            set(&db, id, "cursor", &step.to_string());
        }
    }
    assert_eq!(history_rows(&path, row(1)), 3);

    let truncation = block_on(db.truncate_history("notes", &[row(1), row(9)])).unwrap();

    assert_eq!(truncation.rows, [row(1)]);
    assert_eq!(truncation.versions_deleted, 3);
    assert_eq!(history_rows(&path, row(1)), 1);
    assert_eq!(history_rows(&path, row(2)), 3);
    assert_eq!(
        read(&db, None),
        [
            ("a".into(), "3".into(), "hello".into()),
            ("a".into(), "3".into(), "hello".into())
        ]
    );
}

/// Alice's note holds a cursor large enough to be chunked, and she
/// replaces it with another. Truncating the note's history releases the
/// chunks only the old version referenced; the current value's stay.
#[test]
fn truncation_releases_the_chunks_only_removed_versions_referenced() {
    let dir = tempfile::tempdir().unwrap();
    let db = authority_at(&dir.path().join("authority.sqlite"));
    let large = |fill: &str| fill.repeat(jazz::large_values::INLINE_VALUE_MAX_BYTES + 1);
    insert(&db, row(1), "a", &large("x"));
    set(&db, row(1), "cursor", &large("y"));
    assert_eq!(db.large_value_nodes_for_test().unwrap().1, 2);

    block_on(db.truncate_history("notes", &[row(1)])).unwrap();

    assert_eq!(db.large_value_nodes_for_test().unwrap().1, 1);
    assert_eq!(read(&db, None)[0].1, large("y"));
}

/// A truncation is a write of its own: the row's current version moves to
/// the truncation's position, has no content of its own, and is marked as
/// one whose history was cut, a mark the row's later versions carry. No
/// other table records it.
#[test]
fn a_truncation_writes_a_marked_version_of_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("authority.sqlite");
    let db = authority_at(&path);
    insert(&db, row(1), "a", "0");
    set(&db, row(1), "cursor", "1");
    let truncation = block_on(db.truncate_history("notes", &[row(1)])).unwrap();
    let state = || -> (i64, i64) {
        let conn = rusqlite::Connection::open(&path).unwrap();
        let stored: String = conn
            .query_row(
                "SELECT stored_tbl FROM _jazz_names WHERE tbl = 'notes' AND col = '' LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        conn.query_row(
            &format!("SELECT _clock, _state FROM \"{stored}\" WHERE id = ?1"),
            [row(1).0.as_bytes().to_vec()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    };
    let (clock, marked) = state();
    assert_eq!(clock as u64, truncation.at, "at the truncation's position");
    // No content of its own (1), history dropped (16).
    assert_eq!(marked, 1 | 16);

    set(&db, row(1), "cursor", "2");
    assert_eq!(state().1, 16, "a later content version keeps the mark");
    let tables: i64 = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE name = '_jazz_row_history'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(tables, 0);
}

/// Only the authority holds the history a truncation removes: a replica
/// refuses with a typed error and keeps what it holds.
#[test]
fn only_the_authority_truncates() {
    let dir = tempfile::tempdir().unwrap();
    let alice = open_at(1, &dir.path().join("alice.sqlite"));
    insert(&alice, row(1), "a", "0");

    let error = block_on(alice.truncate_history("notes", &[row(1)])).expect_err("a replica");

    assert_eq!(error.code, ErrorCode::Protocol);
}

/// Bob holds note 1 and goes offline. While he is away, the backend
/// scrubs it: an update, then a truncation. Bob then edits the note's
/// text body over the version he held, which the authority no longer has.
/// The edit has no base to merge over, so it is refused with
/// `base_truncated` instead of overwriting the scrub.
///
/// ```text
/// bob ──holds v1──╳ offline
/// server: v1 → v2 (scrub) → truncate (v1 gone)
/// bob ──body over v1──► server ──✗ base_truncated
/// ```
#[test]
fn a_text_merge_over_a_truncated_base_is_refused() {
    let Away { server, bob, .. } = scrubbed_while_bob_is_away(|bob| {
        set(bob, row(1), "body", "hello bob");
    });

    let rejected = block_on(bob.rejected_transactions()).unwrap();
    assert_eq!(rejected.len(), 1, "{rejected:?}");
    assert_eq!(rejected[0].error.code, ErrorCode::WriteRejected);
    assert_eq!(rejected[0].error.reason, Some(Reason::BaseTruncated));
    assert_eq!(
        read(&server, None),
        [("a".into(), "0".into(), "scrubbed".into())]
    );
}

/// As above, but Bob first moves the note's plain cursor, then edits its
/// body, each a commit of its own. The cursor edit applies over the
/// removed version, as on a latest-only table. The body edit is built on
/// Bob's cursor edit, which the authority holds, but its merge would fall
/// back on the version his chain started from, which it no longer holds:
/// it is refused all the same.
///
/// ```text
/// bob ──cursor over v1──► server ──✓ (blind)
/// bob ──body over his cursor edit (chain from v1)──► server ──✗ base_truncated
/// ```
#[test]
fn a_text_merge_whose_chain_starts_at_a_truncated_base_is_refused() {
    let Away { server, bob, .. } = scrubbed_while_bob_is_away(|bob| {
        set(bob, row(1), "cursor", "bob");
        set(bob, row(1), "body", "hello bob");
    });

    let rejected = block_on(bob.rejected_transactions()).unwrap();
    assert_eq!(rejected.len(), 1, "{rejected:?}");
    assert_eq!(rejected[0].error.reason, Some(Reason::BaseTruncated));
    assert_eq!(
        read(&server, None),
        [("a".into(), "bob".into(), "scrubbed".into())]
    );
}

/// The authority and Bob after [`scrubbed_while_bob_is_away`], with what
/// keeps their stores and Bob's link open.
struct Away {
    server: Db,
    bob: Db,
    _kept: (
        tempfile::TempDir,
        jazz::db::SubscriptionStream,
        jazz::db::Upstream,
    ),
}

/// Bob holds note 1 and goes offline; the server scrubs its body and
/// truncates its history; Bob makes `edits` offline, then reconnects.
fn scrubbed_while_bob_is_away(edits: impl FnOnce(&Db)) -> Away {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(&dir.path().join("server.sqlite"));
    let bob = open_at(2, &dir.path().join("bob.sqlite"));
    let upstream = link(&bob, &server);
    bob.track_upstream_rejections();
    let all = Query::from("notes");
    let sub =
        block_on(bob.subscribe(&bob.prepare_query(&all).unwrap(), ReadOpts::default())).unwrap();
    insert(&server, row(1), "a", "0");
    pump(&server, &[&bob]);
    assert_eq!(read(&bob, None), [("a".into(), "0".into(), "hello".into())]);

    assert!(bob.detach_connection(&upstream));
    set(&server, row(1), "body", "scrubbed");
    block_on(server.tick()).unwrap();
    block_on(server.truncate_history("notes", &[row(1)])).unwrap();
    edits(&bob);
    let upstream = link(&bob, &server);
    pump(&server, &[&bob]);
    Away {
        server,
        bob,
        _kept: (dir, sub, upstream),
    }
}

/// The same text edit over a version the authority still holds merges as
/// usual: only a removed base refuses it.
#[test]
fn a_text_merge_over_a_kept_base_still_merges() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(&dir.path().join("server.sqlite"));
    let bob = open_at(2, &dir.path().join("bob.sqlite"));
    let upstream = link(&bob, &server);
    bob.track_upstream_rejections();
    let all = Query::from("notes");
    let _sub =
        block_on(bob.subscribe(&bob.prepare_query(&all).unwrap(), ReadOpts::default())).unwrap();
    insert(&server, row(1), "a", "0");
    set(&server, row(1), "cursor", "1");
    block_on(server.tick()).unwrap();
    block_on(server.truncate_history("notes", &[row(1)])).unwrap();
    pump(&server, &[&bob]);

    assert!(bob.detach_connection(&upstream));
    set(&bob, row(1), "body", "hello bob");
    let _upstream = link(&bob, &server);
    pump(&server, &[&bob]);

    assert_eq!(block_on(bob.rejected_transactions()).unwrap().len(), 0);
    assert_eq!(
        read(&server, None),
        [("a".into(), "1".into(), "hello bob".into())]
    );
}

/// Bob watches the notes in doc `a` and goes offline. The backend moves
/// note 1 to doc `b` and truncates its history, so its version in `a` is
/// gone, and no read as of when Bob left can find it. Bob still loses the
/// row when he reconnects: his live read's held rows are replaced with the
/// server's (SPEC 8 §8.6), and the row he cached that it no longer holds is
/// asked for whole, which brings its version in `b`.
#[test]
fn a_row_that_left_a_result_before_a_truncation_leaves_the_resumed_replica() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(&dir.path().join("server.sqlite"));
    let bob = open_at(2, &dir.path().join("bob.sqlite"));
    let upstream = link(&bob, &server);
    insert(&server, row(1), "a", "0");
    let in_a = Query::from("notes").filter(eq(col("doc"), lit(text("a"))));
    let _sub =
        block_on(bob.subscribe(&bob.prepare_query(&in_a).unwrap(), ReadOpts::default())).unwrap();
    pump(&server, &[&bob]);
    assert_eq!(
        read(&bob, Some("a")),
        [("a".into(), "0".into(), "hello".into())]
    );

    assert!(bob.detach_connection(&upstream));
    set(&server, row(1), "doc", "b");
    block_on(server.tick()).unwrap();
    block_on(server.truncate_history("notes", &[row(1)])).unwrap();
    let _upstream = link(&bob, &server);
    pump(&server, &[&bob]);

    assert_eq!(read(&bob, Some("a")), []);
}

/// Alice's live reader prunes the truncated note's history. Bob's older
/// peer still reads the current version and keeps its older history.
#[test]
fn only_a_link_with_history_floors_prunes_live_history() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(&dir.path().join("server.sqlite"));
    let alice_path = dir.path().join("alice.sqlite");
    let bob_path = dir.path().join("bob.sqlite");
    let alice = open_at(1, &alice_path);
    let bob = open_at(2, &bob_path);
    let _alice_link = link(&alice, &server);
    let _bob_link = link_with_features(
        &bob,
        &server,
        jazz::wire::current_wire_features() & !jazz::wire::FEATURE_ROWS_V1,
    );
    let query = Query::from("notes");
    let _alice =
        block_on(alice.subscribe(&alice.prepare_query(&query).unwrap(), ReadOpts::default()))
            .unwrap();
    let _bob =
        block_on(bob.subscribe(&bob.prepare_query(&query).unwrap(), ReadOpts::default())).unwrap();
    populate_edit_history(&server, &[&alice, &bob]);
    assert_eq!(history_rows(&alice_path, row(1)), 2);
    assert_eq!(history_rows(&bob_path, row(1)), 2);

    block_on(server.truncate_history("notes", &[row(1)])).unwrap();
    pump(&server, &[&alice, &bob]);

    assert_eq!(
        read(&alice, None),
        [("a".into(), "2".into(), "hello".into())]
    );
    assert_eq!(read(&bob, None), read(&alice, None));
    assert_eq!(history_rows(&alice_path, row(1)), 1);
    assert_eq!(history_rows(&bob_path, row(1)), 3);
}

/// Bob resumes a live read from before truncation. The newest content
/// carries the floor even when it supersedes the truncation marker.
#[test]
fn a_reconnected_reader_prunes_history_after_a_later_write() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(&dir.path().join("server.sqlite"));
    let bob_path = dir.path().join("bob.sqlite");
    let bob = open_at(2, &bob_path);
    let upstream = link(&bob, &server);
    let query = Query::from("notes");
    let _bob =
        block_on(bob.subscribe(&bob.prepare_query(&query).unwrap(), ReadOpts::default())).unwrap();
    populate_edit_history(&server, &[&bob]);
    assert_eq!(history_rows(&bob_path, row(1)), 2);

    assert!(bob.detach_connection(&upstream));
    block_on(server.truncate_history("notes", &[row(1)])).unwrap();
    set(&server, row(1), "cursor", "3");
    block_on(server.tick()).unwrap();
    let _upstream = link(&bob, &server);
    pump(&server, &[&bob]);

    assert_eq!(read(&bob, None), [("a".into(), "3".into(), "hello".into())]);
    assert_eq!(history_rows(&bob_path, row(1)), 1);
}

/// Alice's truncation reaches Bob through a relay. Each replica prunes
/// the history it had before the truncation.
#[test]
fn a_relay_passes_on_a_history_floor() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(&dir.path().join("server.sqlite"));
    let relay_path = dir.path().join("relay.sqlite");
    let bob_path = dir.path().join("bob.sqlite");
    let relay = open_at(1, &relay_path);
    let bob = open_at(2, &bob_path);
    let _relay_link = link(&relay, &server);
    let _bob_link = link(&bob, &relay);
    let query = Query::from("notes");
    let _bob =
        block_on(bob.subscribe(&bob.prepare_query(&query).unwrap(), ReadOpts::default())).unwrap();
    populate_edit_history(&server, &[&bob, &relay]);
    assert_eq!(history_rows(&relay_path, row(1)), 2);
    assert_eq!(history_rows(&bob_path, row(1)), 2);

    block_on(server.truncate_history("notes", &[row(1)])).unwrap();
    pump(&server, &[&bob, &relay]);

    assert_eq!(history_rows(&relay_path, row(1)), 1);
    assert_eq!(history_rows(&bob_path, row(1)), 1);
}

fn populate_edit_history(server: &Db, clients: &[&Db]) {
    insert(server, row(1), "a", "0");
    pump(server, clients);
    for cursor in ["1", "2"] {
        set(server, row(1), "cursor", cursor);
        pump(server, clients);
    }
}

/// A read of `history.notes` lists only what the row still holds after a
/// truncation: its current version.
#[test]
fn a_history_read_after_a_truncation_lists_the_kept_version() {
    let dir = tempfile::tempdir().unwrap();
    let db = authority_at(&dir.path().join("authority.sqlite"));
    insert(&db, row(1), "a", "0");
    set(&db, row(1), "cursor", "1");
    set(&db, row(1), "cursor", "2");
    let history = || {
        let query = Query::from("history.notes").filter(eq(col("id"), lit(Value::Uuid(row(1).0))));
        let prepared = db.prepare_query(&query).unwrap();
        block_on(db.all(&prepared, ReadOpts::default()))
            .unwrap()
            .len()
    };
    assert_eq!(history(), 3);

    block_on(db.truncate_history("notes", &[row(1)])).unwrap();

    assert_eq!(history(), 1);
}

/// A text merge keeps its writer's value as sent beside the merged version
/// (SPEC 4 §4.3), which holds the old text too. Bob appends to a secret
/// body while offline; the backend blanks it; Bob's edit merges in. The
/// truncation deletes the as-sent copy with the versions, so no stored
/// version of the row holds the secret any more.
#[test]
fn truncation_deletes_text_merge_as_sent_copies() {
    let dir = tempfile::tempdir().unwrap();
    let server_path = dir.path().join("server.sqlite");
    let server = authority_at(&server_path);
    let bob = open_at(2, &dir.path().join("bob.sqlite"));
    let upstream = link(&bob, &server);
    let all = Query::from("notes");
    let _sub =
        block_on(bob.subscribe(&bob.prepare_query(&all).unwrap(), ReadOpts::default())).unwrap();
    insert(&server, row(1), "a", "0");
    set(&server, row(1), "body", "SECRET 123");
    pump(&server, &[&bob]);
    assert!(bob.detach_connection(&upstream));
    set(&bob, row(1), "body", "SECRET 123 and more");
    set(&server, row(1), "body", "");
    let _upstream = link(&bob, &server);
    pump(&server, &[&bob]);
    assert_eq!(read(&server, None)[0].2, " and more");
    assert!(
        stored_bodies(&server_path, row(1))
            .iter()
            .any(|body| body.contains("SECRET"))
    );

    block_on(server.tick()).unwrap();
    block_on(server.truncate_history("notes", &[row(1)])).unwrap();

    // The current version and the one it supersedes, kept as a base.
    assert_eq!(
        stored_bodies(&server_path, row(1)),
        [" and more", " and more"]
    );
}

/// Every `body` stored for `notes` row `id`, current and in history,
/// as-sent copies included.
fn stored_bodies(path: &Path, id: RowUuid) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let (stored, body): (String, String) = conn
        .query_row(
            "SELECT stored_tbl, stored_col FROM _jazz_names WHERE tbl = 'notes' AND col = 'body' \
             LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let mut bodies = Vec::new();
    for table in [stored.clone(), format!("{stored}__h")] {
        let mut statement = conn
            .prepare(&format!("SELECT \"{body}\" FROM \"{table}\" WHERE id = ?1"))
            .unwrap();
        bodies.extend(
            statement
                .query_map([id.0.as_bytes().to_vec()], |row| row.get::<_, String>(0))
                .unwrap()
                .map(Result::unwrap),
        );
    }
    bodies
}

/// A row of a table with `branchBy` is read on a branch view over a frozen
/// base from the base's history (SPEC 11 §11.3), so truncating it would
/// make the draft lose the row: such a table is refused, as a latest-only
/// table refuses `branchBy` (SPEC 4 §4.9). So is a system table. Any
/// number of ids goes, in one transaction.
#[test]
fn unsupported_tables_are_refused_and_any_number_of_rows_goes() {
    let dir = tempfile::tempdir().unwrap();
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
    let error = block_on(db.truncate_history("todos", &[row(1)])).expect_err("branchBy");
    assert!(error.message.contains("`branchBy`"), "{}", error.message);

    let db = authority_at(&dir.path().join("authority.sqlite"));
    let error = block_on(db.truncate_history("__e2ee_merge_resolutions", &[row(1)]))
        .expect_err("a system table");
    assert!(error.message.contains("system table"), "{}", error.message);
    let error = block_on(db.truncate_history("missing", &[row(1)])).expect_err("unknown");
    assert_eq!(error.code, ErrorCode::Schema);
    for n in 1..=200u8 {
        insert(&db, row(n), "a", "0");
    }
    block_on(db.tick()).unwrap();
    let ids: Vec<RowUuid> = (1..=200u8).map(row).collect();
    let truncation = block_on(db.truncate_history("notes", &ids)).unwrap();
    assert_eq!(truncation.rows.len(), 200);
}

/// Keyed fanout to sessions, at the authority's next tick, reads the
/// version a write superseded. A truncation of a row written since the
/// last tick is refused as retryable; after the tick it goes ahead.
#[test]
fn a_row_with_fanout_still_pending_is_refused_until_the_next_tick() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(&dir.path().join("server.sqlite"));
    let bob = open_at(2, &dir.path().join("bob.sqlite"));
    let _upstream = link(&bob, &server);
    let all = Query::from("notes");
    let _sub =
        block_on(bob.subscribe(&bob.prepare_query(&all).unwrap(), ReadOpts::default())).unwrap();
    insert(&server, row(1), "a", "0");
    pump(&server, &[&bob]);

    set(&server, row(1), "cursor", "1");
    let error = block_on(server.truncate_history("notes", &[row(1)])).expect_err("pending fanout");
    assert_eq!(error.code, ErrorCode::Backpressure);

    block_on(server.tick()).unwrap();
    block_on(server.truncate_history("notes", &[row(1)])).unwrap();
    pump(&server, &[&bob]);
    assert_eq!(read(&bob, None), [("a".into(), "1".into(), "hello".into())]);
}

/// A cross-shard commit the shard holds carries the row's data and lands
/// later: a truncation of a row it holds is refused as retryable.
#[test]
fn a_row_a_cross_shard_commit_holds_is_refused() {
    use jazz::db::shard::{CommitRef, HeldRow};
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(&dir.path().join("server.sqlite"));
    insert(&server, row(1), "a", "0");
    let (stored, _) = server.stored_column_for_test("notes", "doc");
    let part = CommitRef {
        node: [9; 16],
        tx: 1,
    };
    let held = HeldRow {
        table: stored,
        row: *row(1).0.as_bytes(),
    };
    block_on(server.shard().hold(part, &[held], b"part")).unwrap();

    let error = block_on(server.truncate_history("notes", &[row(1)])).expect_err("held");

    assert_eq!(error.code, ErrorCode::Backpressure);
}

/// Bob's edit reaches the authority, but its answer is lost. The backend
/// truncates the row's history. When Bob resends the edit, the authority
/// still knows it accepted it (a truncation keeps every dedupe entry) and
/// does not apply it again over the newer value.
#[test]
fn a_resend_after_a_truncation_is_not_applied_again() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(&dir.path().join("server.sqlite"));
    let bob = open_at(2, &dir.path().join("bob.sqlite"));
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let upstream = block_on(bob.connect_upstream(Box::new(Pipe {
        features: jazz::wire::current_wire_features(),
        out: up.clone(),
        inbound: down.clone(),
    })));
    server
        .accept_subscriber(
            Box::new(Pipe {
                features: jazz::wire::current_wire_features(),
                out: down.clone(),
                inbound: up,
            }),
            AuthorSubject::SYSTEM,
        )
        .unwrap();
    insert(&server, row(1), "a", "0");
    let all = Query::from("notes");
    let _sub =
        block_on(bob.subscribe(&bob.prepare_query(&all).unwrap(), ReadOpts::default())).unwrap();
    pump(&server, &[&bob]);

    set(&bob, row(1), "cursor", "bob");
    block_on(bob.tick()).unwrap();
    block_on(server.tick()).unwrap();
    down.borrow_mut().clear();
    assert!(bob.detach_connection(&upstream));
    set(&server, row(1), "cursor", "server");
    block_on(server.tick()).unwrap();
    block_on(server.truncate_history("notes", &[row(1)])).unwrap();
    let _upstream = link(&bob, &server);
    pump(&server, &[&bob]);

    assert_eq!(read(&server, None)[0].1, "server");
    assert_eq!(read(&bob, None)[0].1, "server");
}

/// A truncation is a write: a serializable transaction that read the row
/// before it conflicts, as across any write of the row.
#[test]
fn a_serializable_transaction_across_a_truncation() {
    use jazz::tools::OpenTransactionId;
    let dir = tempfile::tempdir().unwrap();
    let db = authority_at(&dir.path().join("authority.sqlite"));
    insert(&db, row(1), "a", "0");
    let attempt = |change: bool| {
        let open = OpenTransactionId::new();
        block_on(db.begin_serializable(open)).unwrap();
        let tx = db.tx_ref(open);
        let prepared = db.prepare_query(&Query::from("notes")).unwrap();
        assert_eq!(block_on(tx.all_prepared(&prepared)).unwrap().len(), 1);
        if change {
            set(&db, row(1), "cursor", "outside");
        }
        block_on(db.truncate_history("notes", &[row(1)])).unwrap();
        block_on(tx.update(
            "notes",
            row(1),
            BTreeMap::from([("doc".to_owned(), text("tx"))]),
            Default::default(),
        ))
        .unwrap();
        block_on(db.commit_serializable_handle(open))
    };

    for change in [false, true] {
        let error = attempt(change).expect_err("the row was written");
        assert_eq!(error.code, ErrorCode::TransactionConflict, "{error:?}");
    }
}

/// An encrypted text-merge column's current cells may derive from merge
/// inputs kept in history (E2EE protocol §5.7): its table is refused.
#[cfg(feature = "e2ee-text-merge")]
#[test]
fn a_table_with_an_encrypted_text_column_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let sealed = compile_schema(&Schema::from([(
        TableName::new("notes"),
        TableSchema {
            columns: RowDescriptor::new(vec![
                ColumnDescriptor::new("body", ColumnType::Bytea)
                    .merge_strategy(ColumnMergeStrategy::Text),
            ]),
            indexed_columns: None,
            composite_indexes: Vec::new(),
            policies: allow_all_policies(),
            branch_by: Vec::new(),
            history: Default::default(),
        },
    )]));
    let db = block_on(Db::open_at(
        DbConfig::new(
            sealed,
            DbIdentity {
                node: NodeUuid::from_bytes([0; 16]),
                author: AuthorSubject::SYSTEM,
            },
        ),
        &dir.path().join("authority.sqlite"),
        FileOptions::default(),
    ))
    .unwrap();
    block_on(db.set_authority()).unwrap();

    let error = block_on(db.truncate_history("notes", &[row(1)])).expect_err("encrypted text");

    assert!(
        error.message.contains("encrypted text column"),
        "{}",
        error.message
    );
}

// ---- a beta.8 store ---------------------------------------------------------

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/row-history-v1/server.sqlite.gz.base64"
);
/// SHA-256 of the decoded SQLite file.
const FIXTURE_SHA256: &str = "0f43edc9534d7587f6af30fcb1652ff3717146baf06a563388763a5abbf50423";

/// A store a beta.8 authority truncated, which recorded the truncation in
/// `_jazz_row_history`, reopens: the table goes, the rows read as before,
/// and the row truncated then is truncated again like any other.
#[test]
fn a_beta_8_store_with_a_row_history_table_reopens_without_it() {
    use base64::Engine;
    use sha2::Digest;
    use std::io::Read;
    let encoded = std::fs::read_to_string(FIXTURE).unwrap();
    let gz = base64::engine::general_purpose::STANDARD
        .decode(encoded.split_whitespace().collect::<String>())
        .unwrap();
    let mut bytes = Vec::new();
    flate2::read::GzDecoder::new(gz.as_slice())
        .read_to_end(&mut bytes)
        .unwrap();
    let digest: String = sha2::Sha256::digest(&bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(digest, FIXTURE_SHA256, "the beta.8 store is pinned");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("server.sqlite");
    std::fs::write(&path, bytes).unwrap();

    let db = authority_at(&path);
    let conn = rusqlite::Connection::open(&path).unwrap();
    let tables: i64 = conn
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE name = '_jazz_row_history'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(tables, 0);
    // Verify the upgrade marked only the row beta.8 recorded, while it still
    // has the exact contents and version history of the fixture.
    let stored: String = conn
        .query_row(
            "SELECT stored_tbl FROM _jazz_names WHERE tbl = 'notes' AND col = '' LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let current = |id: RowUuid| {
        conn.query_row(
            &format!("SELECT (_state & 16) <> 0, _clock FROM \"{stored}\" WHERE id = ?1"),
            [id.0.as_bytes()],
            |row| Ok((row.get::<_, bool>(0)?, row.get::<_, i64>(1)?)),
        )
        .unwrap()
    };
    assert!(current(row(1)).0);
    assert!(!current(row(2)).0);
    assert_eq!(history_rows(&path, row(1)), 0);
    assert_eq!(history_rows(&path, row(2)), 1);
    assert_eq!(
        read(&db, Some("a")),
        [("a".into(), "2".into(), "hello".into())]
    );
    set(&db, row(1), "cursor", "3");
    block_on(db.tick()).unwrap();
    // The set superseded the version beta.8 left; the truncation keeps the
    // set's version as its base and deletes that one.
    let again = block_on(db.truncate_history("notes", &[row(1)])).unwrap();
    assert_eq!(again.versions_deleted, 1);
    assert_eq!(history_rows(&path, row(1)), 1);
    let kept = current(row(1));
    block_on(db.tick()).unwrap();
    let repeated = block_on(db.truncate_history("notes", &[row(1)])).unwrap();
    assert_eq!(repeated.rows, [row(1)]);
    assert_eq!(repeated.versions_deleted, 0);
    assert_eq!(current(row(1)), kept);
}
