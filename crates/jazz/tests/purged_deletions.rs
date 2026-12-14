//! Purged deletions (SPEC 4 §4.9, `INV-HIST-34`, `INV-HIST-35`): an
//! authority removes a deleted space-key delivery whole, its tombstone and
//! history, once the delete is older than its purge horizon and was fanned
//! out. Reads that would need a purged row are answered another way: a
//! resumed read opens fresh, and a read at an older cut is refused.
//!
//! ```text
//! server ──delete d──► tick: fan out ──► bob (watching) drops d
//!   │                    └── purge d (tombstone + history)
//!   └── carol (away) returns ──Read{since}──► opens fresh, drops d
//! ```
//!
//! The deliveries table keeps Jazz's columns but allow-all policies here:
//! the purge goes by positions, never by policies, and the E2EE rule for
//! who may delete a delivery has tests of its own. The authority writes
//! as itself. Bytes and walked rows are not visible through a public API,
//! so the tests that pin them read the SQLite file or a test counter.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, FileOptions, InsertOptions, ReadOpts, ReadTier,
    SyncMessage, Transport, TransportError, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::deployment::artifact::system_tables::{SPACE_DELIVERIES, with_e2ee_fragment};
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};

use crate::common::{allow_all_policies, compile_schema};

const HOUR_MS: u64 = 60 * 60 * 1000;

/// An app with one space table, Jazz's E2EE fragment, and allow-all
/// policies on every table.
fn schema() -> JazzSchema {
    let app = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("rooms")
                .column("name", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .build();
    let mut schema = with_e2ee_fragment(&app);
    for table in schema.values_mut() {
        table.policies = allow_all_policies();
    }
    compile_schema(&schema)
}

/// A store's clock (Unix ms), which a test moves.
#[derive(Clone)]
struct Clock(Rc<Cell<u64>>);

impl Clock {
    fn now() -> Self {
        Self(Rc::new(Cell::new(jazz::db::shard::wall_clock_ms())))
    }

    fn advance(&self, ms: u64) {
        self.0.set(self.0.get() + ms);
    }
}

fn config(node: u8) -> DbConfig {
    DbConfig::new(
        schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )
}

/// The authority at `path`, keeping deleted deliveries for `horizon_ms`.
fn authority(path: &Path, clock: &Clock, horizon_ms: u64) -> Db {
    let time = clock.0.clone();
    let db = block_on(Db::open_at(
        config(0)
            .with_clock(move || time.get())
            .with_purge_horizon_ms(horizon_ms),
        path,
        FileOptions::default(),
    ))
    .unwrap();
    block_on(db.set_authority()).unwrap();
    db
}

fn replica(node: u8, path: &Path) -> Db {
    block_on(Db::open_at(config(node), path, FileOptions::default())).unwrap()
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
}

fn link(client: &Db, server: &Db) -> jazz::db::Upstream {
    let up = Rc::new(RefCell::new(VecDeque::new()));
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

/// A client's end of a link that also logs what it receives.
struct Recording {
    pipe: Pipe,
    log: Rc<RefCell<Vec<SyncMessage>>>,
}

impl Transport for Recording {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.pipe.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        let message = self.pipe.try_recv()?;
        self.log.borrow_mut().push(message.clone());
        Some(message)
    }
}

/// [`link`], also handing back the log of what the client receives.
fn recorded_link(client: &Db, server: &Db) -> (jazz::db::Upstream, Rc<RefCell<Vec<SyncMessage>>>) {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let log = Rc::new(RefCell::new(Vec::new()));
    let link = block_on(client.connect_upstream(Box::new(Recording {
        pipe: Pipe {
            out: up.clone(),
            inbound: down.clone(),
        },
        log: log.clone(),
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
    (link, log)
}

/// The row images a client was shipped, per [`recorded_link`]'s log.
fn shipped(log: &RefCell<Vec<SyncMessage>>) -> usize {
    log.borrow()
        .iter()
        .map(|message| match message {
            SyncMessage::Rows { images, .. } => images.len(),
            _ => 0,
        })
        .sum()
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

fn uuid(n: u8) -> Value {
    Value::Uuid(uuid::Uuid::from_bytes([n; 16]))
}

/// The row id of version `version`'s delivery to recipient `recipient`.
fn delivery_id(version: u8, recipient: u8) -> RowUuid {
    let mut bytes = [0xd0; 16];
    bytes[0] = version;
    bytes[1] = recipient;
    RowUuid::from_bytes(bytes)
}

/// Deliver key version `version` of the one space to each of `recipients`.
fn deliver(db: &Db, version: u8, recipients: impl IntoIterator<Item = u8>) {
    for recipient in recipients {
        block_on(db.insert(
            SPACE_DELIVERIES,
            BTreeMap::from([
                ("scopeId".to_owned(), uuid(1)),
                ("identifier".to_owned(), uuid(2)),
                ("keyEpochId".to_owned(), uuid(version | 0x80)),
                ("senderAccountId".to_owned(), uuid(3)),
                ("recipientAccountId".to_owned(), uuid(recipient)),
                ("recipientAccountEpochId".to_owned(), uuid(!recipient)),
                ("envelope".to_owned(), Value::Bytes(vec![version; 200])),
            ]),
            InsertOptions {
                row_id: Some(delivery_id(version, recipient)),
                ..Default::default()
            },
        ))
        .unwrap();
    }
}

/// Delete version `version`'s deliveries to `recipients`, as compaction does.
fn supersede(db: &Db, version: u8, recipients: impl IntoIterator<Item = u8>) {
    for recipient in recipients {
        block_on(db.delete(
            SPACE_DELIVERIES,
            delivery_id(version, recipient),
            DeleteOptions::default(),
        ))
        .unwrap();
    }
}

fn deliveries() -> Query {
    Query::from(SPACE_DELIVERIES)
}

/// The delivery rows `db` holds: a local read, which asks no upstream (a
/// one-shot read the server answers would itself evict stale copies).
fn held(db: &Db) -> BTreeSet<RowUuid> {
    let prepared = db.prepare_query(&deliveries()).unwrap();
    block_on(db.all(&prepared, ReadOpts::for_read_tier(ReadTier::LocalOnly)))
        .unwrap()
        .iter()
        .map(|row| row.row_uuid())
        .collect()
}

fn stored_name(conn: &rusqlite::Connection, table: &str) -> String {
    conn.query_row(
        "SELECT stored_tbl FROM _jazz_names WHERE tbl = ?1 AND col = '' LIMIT 1",
        [table],
        |row| row.get(0),
    )
    .unwrap()
}

/// Rows of the deliveries table, live and deleted, and of its history, in
/// the store at `path`.
fn stored_rows(path: &Path) -> (i64, i64) {
    let conn = rusqlite::Connection::open(path).unwrap();
    let stored = stored_name(&conn, SPACE_DELIVERIES);
    let count = |table: &str| -> i64 {
        conn.query_row(&format!("SELECT count(*) FROM \"{table}\""), [], |row| {
            row.get(0)
        })
        .unwrap()
    };
    (count(&stored), count(&format!("{stored}__h")))
}

/// Bytes of the pages the deliveries table, its history and their indexes
/// use in the store at `path` (free pages excluded).
fn stored_bytes(path: &Path) -> i64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    let stored = stored_name(&conn, SPACE_DELIVERIES);
    conn.query_row(
        "SELECT sum(d.pgsize) FROM dbstat AS d JOIN sqlite_master AS m ON m.name = d.name \
         WHERE m.tbl_name IN (?1, ?1 || '__h')",
        [&stored],
        |row| row.get(0),
    )
    .unwrap()
}

/// After ten rotations among forty members, each superseding the last
/// version's deliveries, the authority stores about one version's worth:
/// the deliveries table, its history and its indexes stay within a small
/// factor of what the first version took. With a horizon nothing has
/// passed yet, they hold every version.
#[test]
fn purged_deliveries_store_about_one_versions_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Clock::now();
    let members = 1..=40;
    let rotate = |server: &Db| {
        deliver(server, 1, members.clone());
        block_on(server.tick()).unwrap();
        for version in 2..=10 {
            deliver(server, version, members.clone());
            supersede(server, version - 1, members.clone());
            block_on(server.tick()).unwrap();
        }
    };

    let one_path = dir.path().join("one.sqlite");
    let one = authority(&one_path, &clock, 0);
    deliver(&one, 1, members.clone());
    let one_version = stored_bytes(&one_path);

    let path = dir.path().join("purged.sqlite");
    let server = authority(&path, &clock, 0);
    rotate(&server);
    for _ in 0..3 {
        block_on(server.tick()).unwrap();
    }
    assert_eq!(stored_rows(&path), (40, 0), "one version's live rows only");
    let purged = stored_bytes(&path);
    assert!(
        purged <= 3 * one_version,
        "{purged} bytes stored, one version takes {one_version}"
    );

    let kept_path = dir.path().join("kept.sqlite");
    let kept = authority(&kept_path, &clock, HOUR_MS);
    rotate(&kept);
    assert_eq!(stored_rows(&kept_path), (400, 360));
    let unpurged = stored_bytes(&kept_path);
    assert!(
        unpurged >= 8 * one_version,
        "{unpurged} bytes stored without a purge, one version takes {one_version}"
    );
}

/// Bob watches the deliveries throughout; Carol watched them, closed her
/// app, and opens it again after the authority purged version 1's
/// deliveries; Dave reads them for the first time. Carol's read would
/// resume from the position it last settled, which the purged deletes
/// left no trace after, so it opens fresh instead and is shipped its
/// whole result; all three end with the same rows as the authority.
/// (Today an opening's member list would evict her stale copies anyway;
/// the fresh opening does not rely on it.)
///
/// ```text
/// carol ──closes──┐
/// server: delete v1 ── tick (fan out to bob, purge) ──┐
/// carol ──reopens, Read{since}──► fresh opening drops v1 ┘
/// ```
#[test]
fn a_replica_away_across_a_purge_ends_like_a_new_one() {
    resume_across_a_purge(false);
}

/// [`a_replica_away_across_a_purge_ends_like_a_new_one`], with a new
/// version delivered while Carol is away, so a resume would compare her
/// prior result, which history no longer holds the purged rows for.
///
/// This variant checks the end state across a purge and a rotation, not
/// the fresh-opening rule: with it removed, the resumed read ships Carol as
/// many rows as a fresh opening does, and the rows it holds replace hers
/// (ch. 8 §8.6), so her stale copies go either way. The rule itself is
/// guarded by the variant without a rotation.
#[test]
fn a_replica_away_across_a_purge_and_a_rotation_ends_like_a_new_one() {
    resume_across_a_purge(true);
}

fn resume_across_a_purge(rotate: bool) {
    let dir = tempfile::tempdir().unwrap();
    let clock = Clock::now();
    let server = authority(&dir.path().join("server.sqlite"), &clock, 0);
    let bob = replica(2, &dir.path().join("bob.sqlite"));
    let carol = replica(3, &dir.path().join("carol.sqlite"));
    let _bob_link = link(&bob, &server);
    let carol_link = link(&carol, &server);
    deliver(&server, 1, [1, 2, 3]);
    let watch = |db: &Db| {
        block_on(db.subscribe(
            &db.prepare_query(&deliveries()).unwrap(),
            ReadOpts::default(),
        ))
        .unwrap()
    };
    let _bob_watch = watch(&bob);
    let carol_watch = watch(&carol);
    pump(&server, &[&bob, &carol]);
    assert_eq!(held(&carol).len(), 3);

    // Carol's app closes: what her reads held was kept in memory only.
    assert!(carol.detach_connection(&carol_link));
    drop(carol_watch);
    drop(carol);
    if rotate {
        deliver(&server, 2, [1, 2, 3]);
    }
    supersede(&server, 1, [1, 2]);
    pump(&server, &[&bob]);
    assert_eq!(
        stored_rows(&dir.path().join("server.sqlite")).1,
        0,
        "purged"
    );

    let carol = replica(3, &dir.path().join("carol.sqlite"));
    let (_carol_link, carol_log) = recorded_link(&carol, &server);
    let _carol_watch = watch(&carol);
    let dave = replica(4, &dir.path().join("dave.sqlite"));
    let _dave_link = link(&dave, &server);
    let _dave_watch = watch(&dave);
    pump(&server, &[&bob, &carol, &dave]);

    let expected = held(&server);
    assert_eq!(expected.len(), if rotate { 4 } else { 1 });
    assert_eq!(held(&bob), expected, "online throughout");
    assert_eq!(held(&carol), expected, "away across the purge");
    assert_eq!(held(&dave), expected, "new");
    // Her read resumed from before the purge, so it opened fresh: it was
    // shipped its whole result, not only what changed after it settled.
    assert_eq!(shipped(&carol_log), expected.len(), "a fresh opening");
}

/// Bob watches the deliveries when Alice's device deletes one, and when
/// the authority deletes another. Each tick fans deletes out before it
/// purges, even with no horizon, so Bob is sent each deleted image: his
/// copies become tombstones, as for any delete, rather than vanishing as a
/// row the server no longer has would.
#[test]
fn a_watching_replica_is_sent_the_delete_before_the_purge() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Clock::now();
    let server = authority(&dir.path().join("server.sqlite"), &clock, 0);
    let alice = replica(1, &dir.path().join("alice.sqlite"));
    let bob = replica(2, &dir.path().join("bob.sqlite"));
    let _alice_link = link(&alice, &server);
    let _bob_link = link(&bob, &server);
    deliver(&server, 1, [1, 2]);
    let watch = |db: &Db| {
        block_on(db.subscribe(
            &db.prepare_query(&deliveries()).unwrap(),
            ReadOpts::default(),
        ))
        .unwrap()
    };
    let _alice_watch = watch(&alice);
    let _bob_watch = watch(&bob);
    pump(&server, &[&alice, &bob]);
    assert_eq!(held(&bob).len(), 2);

    supersede(&alice, 1, [1]);
    // Alice uploads; one authority tick applies the delete.
    block_on(alice.tick()).unwrap();
    block_on(server.tick()).unwrap();
    supersede(&server, 1, [2]);
    block_on(server.tick()).unwrap();
    pump(&server, &[&alice, &bob]);
    assert_eq!(stored_rows(&dir.path().join("server.sqlite")), (0, 0));
    assert_eq!(held(&bob), BTreeSet::new());
    let with_deleted = ReadOpts {
        read_view: jazz::protocol::ReadViewSpec {
            source: jazz::protocol::ReadViewSourceSpec::Current,
            include_deleted: true,
        },
        ..ReadOpts::for_read_tier(ReadTier::LocalOnly)
    };
    let tombstones: BTreeSet<RowUuid> =
        block_on(bob.all(&bob.prepare_query(&deliveries()).unwrap(), with_deleted))
            .unwrap()
            .iter()
            .filter(|row| row.is_deleted())
            .map(|row| row.row_uuid())
            .collect();
    assert_eq!(
        tombstones,
        BTreeSet::from([delivery_id(1, 1), delivery_id(1, 2)])
    );
}

/// With a one-hour horizon, a deleted delivery stays until the
/// authority's clock passes the hour after its delete, then goes. A
/// delete stamped long ago (an explicit `$updatedAt`) waits as long: the
/// horizon counts from when the authority accepted it.
#[test]
fn a_deleted_delivery_waits_out_the_horizon() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("server.sqlite");
    let clock = Clock::now();
    let server = authority(&path, &clock, HOUR_MS);
    deliver(&server, 1, [1, 2]);
    supersede(&server, 1, [1]);
    block_on(server.delete(
        SPACE_DELIVERIES,
        delivery_id(1, 2),
        DeleteOptions {
            updated_at_ms: Some(1_000),
            ..Default::default()
        },
    ))
    .unwrap();
    block_on(server.tick()).unwrap();
    block_on(server.tick()).unwrap();
    assert_eq!(stored_rows(&path), (2, 2), "both kept within the hour");

    clock.advance(HOUR_MS - 1_000);
    block_on(server.tick()).unwrap();
    assert_eq!(stored_rows(&path), (2, 2), "still within the hour");
    clock.advance(2_000);
    block_on(server.tick()).unwrap();
    assert_eq!(stored_rows(&path), (0, 0), "both purged");
}

/// A purge pass that fails, as on a storage failure, fails no tick: the
/// tick's later work still runs, and the pass is tried again after a wait
/// that doubles with each failure in a row, then purges as usual.
///
/// ```text
/// tick: purge ✗, waits 1s ── tick: no pass ── +1s: purge ✗, waits 2s
///   ── +1s: no pass ── +1s: purged
/// ```
#[test]
fn a_failing_purge_backs_off_and_fails_no_tick() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("server.sqlite");
    let clock = Clock::now();
    let server = authority(&path, &clock, 0);
    deliver(&server, 1, [1, 2]);
    supersede(&server, 1, [1, 2]);
    server.fail_next_purges_for_test(2);
    let tick = |what: &str| {
        block_on(server.tick()).unwrap_or_else(|error| panic!("{what}: the tick failed: {error}"));
        stored_rows(&path)
    };
    assert_eq!(tick("first pass"), (2, 2), "the first pass failed");
    assert_eq!(tick("at once"), (2, 2), "no pass before its wait");
    clock.advance(1_000);
    assert_eq!(tick("after 1s"), (2, 2), "the second pass failed too");
    clock.advance(1_000);
    assert_eq!(tick("after 1s more"), (2, 2), "the second wait is longer");
    clock.advance(1_000);
    assert_eq!(tick("after 2s"), (0, 0), "purged once the wait is over");
}

/// The pass resumes where it stopped: after it walked 300 live
/// deliveries, purging three new deletes walks those three rows, not the
/// table.
#[test]
fn a_purge_walks_only_the_rows_written_since_the_last() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Clock::now();
    let path = dir.path().join("server.sqlite");
    let server = authority(&path, &clock, 0);
    for version in 1..=3 {
        deliver(&server, version, 1..=100);
    }
    for _ in 0..3 {
        block_on(server.tick()).unwrap();
    }
    let before = jazz::db::purge_rows_walked_for_test();
    supersede(&server, 1, 1..=3);
    block_on(server.tick()).unwrap();
    assert_eq!(jazz::db::purge_rows_walked_for_test() - before, 3);
    assert_eq!(stored_rows(&path), (297, 0));
}

/// A serializable transaction on the authority began before a delivery
/// was deleted and purged. Its snapshot would show the delivery as never
/// there, so its read of the deliveries conflicts and a retry reads anew.
/// A read of another table at the same snapshot is unaffected.
#[test]
fn a_transaction_snapshot_below_a_purge_conflicts() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Clock::now();
    let server = authority(&dir.path().join("server.sqlite"), &clock, 0);
    deliver(&server, 1, [1, 2]);
    let tx = OpenTransactionId::new();
    block_on(server.begin_serializable(tx)).unwrap();
    supersede(&server, 1, [1]);
    block_on(server.tick()).unwrap();

    let read = |query: &Query| {
        block_on(
            server
                .tx_ref(tx)
                .all_prepared(&server.prepare_query(query).unwrap()),
        )
    };
    assert!(read(&Query::from("rooms")).is_ok());
    let error = read(&deliveries()).unwrap_err();
    assert_eq!(
        error.code,
        jazz::db::ErrorCode::TransactionConflict,
        "{error}"
    );
    assert!(error.message.contains("purged"), "{error}");

    let retry = OpenTransactionId::new();
    block_on(server.begin_serializable(retry)).unwrap();
    let rows = block_on(
        server
            .tx_ref(retry)
            .all_prepared(&server.prepare_query(&deliveries()).unwrap()),
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
}

/// A snapshot reference captured before a delivery was deleted and
/// purged cannot be read on the deliveries any more: it would show the
/// delivery as never there. A history read of the deliveries is refused
/// on the authority outright.
#[test]
fn a_snapshot_or_history_read_past_a_purge_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Clock::now();
    let server = authority(&dir.path().join("server.sqlite"), &clock, 0);
    deliver(&server, 1, [1, 2]);
    let snapshot = block_on(server.capture_snapshot()).unwrap();
    supersede(&server, 1, [1]);
    block_on(server.tick()).unwrap();

    let at_snapshot = ReadOpts {
        read_view: jazz::protocol::ReadViewSpec {
            source: jazz::protocol::ReadViewSourceSpec::Snapshot { snapshot },
            include_deleted: false,
        },
        ..Default::default()
    };
    let error = block_on(server.all(
        &server.prepare_query(&deliveries()).unwrap(),
        at_snapshot.clone(),
    ))
    .unwrap_err();
    assert_eq!(error.code, jazz::db::ErrorCode::Query, "{error}");
    assert!(error.message.contains("purged"), "{error}");
    assert!(
        block_on(server.all(
            &server.prepare_query(&Query::from("rooms")).unwrap(),
            at_snapshot
        ))
        .is_ok()
    );

    let history = Query::from(format!("history.{SPACE_DELIVERIES}"))
        .filter(eq(col("id"), lit(Value::Uuid(delivery_id(1, 2).0))));
    let error = block_on(server.all(
        &server.prepare_query(&history).unwrap(),
        ReadOpts::default(),
    ))
    .unwrap_err();
    assert!(error.message.contains("purges"), "{error}");
}

/// A purge pass walks about a page of rows, but never stops inside a
/// commit position: a transaction that deleted more deliveries than a page
/// holds is purged whole, so the passes after it, which resume past that
/// position, leave none of them behind.
#[test]
fn a_purge_page_finishes_the_position_it_stops_in() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("server.sqlite");
    let clock = Clock::now();
    let server = authority(&path, &clock, 0);
    for version in 1..=2 {
        deliver(&server, version, 1..=200);
    }
    let tx = OpenTransactionId::new();
    block_on(server.begin_mergeable(tx)).unwrap();
    for version in 1..=2 {
        for recipient in 1..=200 {
            block_on(server.tx_ref(tx).delete(
                SPACE_DELIVERIES,
                delivery_id(version, recipient),
                DeleteOptions::default(),
            ))
            .unwrap();
        }
    }
    block_on(server.commit_mergeable_handle(tx)).unwrap();
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    assert_eq!(stored_rows(&path), (0, 0), "a deleted delivery was left");
}

/// A read is refused by what the authority purged, not by how far its
/// passes walked: a pass over live deliveries purges nothing, so a
/// snapshot from before it still reads them.
#[test]
fn a_walk_that_purged_nothing_refuses_no_read() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Clock::now();
    let server = authority(&dir.path().join("server.sqlite"), &clock, 0);
    deliver(&server, 1, [1]);
    let snapshot = block_on(server.capture_snapshot()).unwrap();
    deliver(&server, 2, 1..=3);
    block_on(server.tick()).unwrap();
    let before = jazz::db::purge_rows_walked_for_test();
    deliver(&server, 3, 1..=3);
    block_on(server.tick()).unwrap();
    assert!(
        jazz::db::purge_rows_walked_for_test() > before,
        "the pass walked"
    );

    let at_snapshot = ReadOpts {
        read_view: jazz::protocol::ReadViewSpec {
            source: jazz::protocol::ReadViewSourceSpec::Snapshot { snapshot },
            include_deleted: false,
        },
        ..Default::default()
    };
    let rows = block_on(server.all(&server.prepare_query(&deliveries()).unwrap(), at_snapshot))
        .expect("nothing was purged");
    assert_eq!(rows.len(), 1);
}

/// A replica never purges, whatever its horizon: it keeps the tombstones
/// of deliveries the authority deleted and purged, as they reached it.
#[test]
fn a_replica_never_purges() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Clock::now();
    let server = authority(&dir.path().join("server.sqlite"), &clock, 0);
    let path = dir.path().join("replica.sqlite");
    let time = clock.0.clone();
    let replica = block_on(Db::open_at(
        config(1)
            .with_clock(move || time.get())
            .with_purge_horizon_ms(0),
        &path,
        FileOptions::default(),
    ))
    .unwrap();
    let _link = link(&replica, &server);
    let _watch = block_on(replica.subscribe(
        &replica.prepare_query(&deliveries()).unwrap(),
        ReadOpts::default(),
    ))
    .unwrap();
    deliver(&server, 1, [1, 2]);
    pump(&server, &[&replica]);
    assert_eq!(held(&replica).len(), 2);

    supersede(&server, 1, [1, 2]);
    pump(&server, &[&replica]);
    clock.advance(1_000);
    pump(&server, &[&replica]);
    assert_eq!(stored_rows(&dir.path().join("server.sqlite")), (0, 0));
    assert!(held(&replica).is_empty());
    assert_eq!(stored_rows(&path).0, 2, "the replica purged its tombstones");
}

/// Only a store marked as the authority purges. A local store with no
/// upstream, a device that may connect one later, keeps a deleted
/// delivery's tombstone and history whatever its horizon, and answers a
/// history read of the deliveries; the same store marked as the authority
/// purges both and refuses that read.
#[test]
fn only_a_store_marked_as_the_authority_purges() {
    for marked in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.sqlite");
        let clock = Clock::now();
        let time = clock.0.clone();
        let db = block_on(Db::open_at(
            config(0)
                .with_clock(move || time.get())
                .with_purge_horizon_ms(0),
            &path,
            FileOptions::default(),
        ))
        .unwrap();
        if marked {
            block_on(db.set_authority()).unwrap();
        }
        deliver(&db, 1, [1, 2]);
        supersede(&db, 1, [1]);
        clock.advance(1_000);
        block_on(db.tick()).unwrap();
        let history = Query::from(format!("history.{SPACE_DELIVERIES}"))
            .filter(eq(col("id"), lit(Value::Uuid(delivery_id(1, 1).0))));
        let read = block_on(db.all(&db.prepare_query(&history).unwrap(), ReadOpts::default()));
        if marked {
            assert_eq!(
                stored_rows(&path),
                (1, 0),
                "the authority kept the deleted row"
            );
            assert!(read.is_err(), "the authority answered a history read");
        } else {
            assert_eq!(stored_rows(&path), (2, 1), "a local store purged");
            assert!(read.is_ok(), "{read:?}");
        }
    }
}

/// A store keeps what its authority purged when it is opened again without
/// being marked as the authority (by a tool, or by a server before it marks
/// it): a history read of the deliveries would miss the purged rows, so it
/// is refused there too. A store that never purged answers it (above).
#[test]
fn a_history_read_is_refused_wherever_the_store_purged() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("server.sqlite");
    let clock = Clock::now();
    let server = authority(&path, &clock, 0);
    deliver(&server, 1, [1, 2]);
    supersede(&server, 1, [1]);
    block_on(server.tick()).unwrap();
    assert_eq!(stored_rows(&path), (1, 0), "the authority purged one");
    drop(server);

    let reopened = replica(0, &path);
    let history = Query::from(format!("history.{SPACE_DELIVERIES}"))
        .filter(eq(col("id"), lit(Value::Uuid(delivery_id(1, 1).0))));
    let error = block_on(reopened.all(
        &reopened.prepare_query(&history).unwrap(),
        ReadOpts::default(),
    ))
    .map(|rows| rows.len())
    .expect_err("a history read missing the purged delivery was answered");
    assert!(error.message.contains("purges"), "{error}");
}

/// A subscription is refused exactly as a one-shot read is: a live history
/// query of the deliveries would miss every purged row, and one at a cut
/// below the purge would show a row deleted after it as never there.
#[test]
fn a_subscription_past_a_purge_is_refused_as_a_read_is() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Clock::now();
    let server = authority(&dir.path().join("server.sqlite"), &clock, 0);
    deliver(&server, 1, [1, 2]);
    let snapshot = block_on(server.capture_snapshot()).unwrap();
    supersede(&server, 1, [1]);
    block_on(server.tick()).unwrap();

    let at_snapshot = ReadOpts {
        read_view: jazz::protocol::ReadViewSpec {
            source: jazz::protocol::ReadViewSourceSpec::Snapshot { snapshot },
            include_deleted: false,
        },
        ..Default::default()
    };
    let history = Query::from(format!("history.{SPACE_DELIVERIES}"))
        .filter(eq(col("id"), lit(Value::Uuid(delivery_id(1, 2).0))));
    for (query, opts) in [(deliveries(), at_snapshot), (history, ReadOpts::default())] {
        let prepared = server.prepare_query(&query).unwrap();
        let read = block_on(server.all(&prepared, opts.clone())).unwrap_err();
        let someone = AuthorSubject::for_test_bytes([7; 16]);
        let subscriptions = [
            block_on(server.subscribe(&prepared, opts.clone())),
            block_on(server.subscribe_for_identity(&prepared, opts.clone(), someone)),
            block_on(server.restore_subscription_for_identity(&prepared, opts.clone(), someone)),
        ];
        for subscribed in subscriptions {
            let Err(error) = subscribed else {
                panic!("a subscription past the purge was accepted; all() refused it: {read}");
            };
            assert_eq!(
                (error.code, &error.message),
                (read.code, &read.message),
                "{error}"
            );
        }
    }
}

/// The purge state's encoding, version 1, as a store writes it: the table
/// `_jazz_purged_v1` with its exact definition, holding per stored table
/// the position walked through and the newest delete position purged.
/// Reopening the store reads it back: a read at a cut below the purge is
/// still refused.
#[test]
fn the_purge_state_is_stored_as_encoding_version_1() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("server.sqlite");
    let clock = Clock::now();
    let server = authority(&path, &clock, 0);
    assert_eq!(
        rusqlite::Connection::open(&path)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE name = '_jazz_purged_v1'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
        0,
        "no state before a pass walks a row"
    );
    deliver(&server, 1, [1, 2]);
    let snapshot = block_on(server.capture_snapshot()).unwrap();
    supersede(&server, 1, [1]);
    let deleted_at: i64 = {
        let conn = rusqlite::Connection::open(&path).unwrap();
        let stored = stored_name(&conn, SPACE_DELIVERIES);
        conn.query_row(
            &format!("SELECT max(_clock) FROM \"{stored}\""),
            [],
            |row| row.get(0),
        )
        .unwrap()
    };
    block_on(server.tick()).unwrap();

    let conn = rusqlite::Connection::open(&path).unwrap();
    let ddl: String = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE name = '_jazz_purged_v1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        ddl,
        "CREATE TABLE _jazz_purged_v1 \
         (tbl TEXT PRIMARY KEY, walked INTEGER NOT NULL, purged INTEGER NOT NULL) WITHOUT ROWID"
    );
    let stored = stored_name(&conn, SPACE_DELIVERIES);
    let (table, walked, purged): (String, i64, i64) = conn
        .query_row(
            "SELECT tbl, walked, purged FROM _jazz_purged_v1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(table, stored);
    assert_eq!(purged, deleted_at, "the newest purged delete's position");
    assert!(walked >= purged, "walked {walked} past it");
    drop(conn);
    drop(server);

    let server = authority(&path, &clock, 0);
    let at_snapshot = ReadOpts {
        read_view: jazz::protocol::ReadViewSpec {
            source: jazz::protocol::ReadViewSourceSpec::Snapshot { snapshot },
            include_deleted: false,
        },
        ..Default::default()
    };
    assert!(
        block_on(server.all(&server.prepare_query(&deliveries()).unwrap(), at_snapshot)).is_err(),
        "the reopened store still knows what it purged"
    );
}

/// Carol's device runs a serializable transaction that reads the
/// deliveries, among them one the authority deletes and purges before her
/// commit arrives. The authority validates her reads against its current
/// state, where that delivery is gone, so the commit conflicts: a snapshot
/// from before a purge needs no rule of its own.
#[test]
fn a_serializable_commit_that_read_a_purged_delivery_conflicts() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Clock::now();
    let server = authority(&dir.path().join("server.sqlite"), &clock, 0);
    let carol = replica(3, &dir.path().join("carol.sqlite"));
    let _link = link(&carol, &server);
    deliver(&server, 1, [1, 2]);
    let prepared = carol.prepare_query(&deliveries()).unwrap();
    let _watch = block_on(carol.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &[&carol]);

    let tx = OpenTransactionId::new();
    block_on(carol.begin_serializable(tx)).unwrap();
    let read = drive(&server, &carol, carol.tx_ref(tx).all_prepared(&prepared)).unwrap();
    assert_eq!(read.len(), 2);
    drive(
        &server,
        &carol,
        carol.tx_ref(tx).insert(
            "rooms",
            BTreeMap::from([("name".to_owned(), Value::String("lobby".to_owned()))]),
            Default::default(),
        ),
    )
    .unwrap();
    let receipt = drive(&server, &carol, carol.commit_serializable_handle(tx)).unwrap();
    supersede(&server, 1, [1]);
    block_on(server.tick()).unwrap();
    assert_eq!(
        stored_rows(&dir.path().join("server.sqlite")),
        (1, 0),
        "purged"
    );

    let error = drive(
        &server,
        &carol,
        carol.wait_for_transaction(receipt.0, jazz::tx::DurabilityTier::Global),
    )
    .unwrap_err();
    crate::common::assert_serialization_conflict(&error);
}

/// Poll `future`, pumping `client`'s link to `server` between polls.
fn drive<T>(server: &Db, client: &Db, future: impl std::future::Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..64 {
        if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        pump(server, &[client]);
    }
    panic!("operation did not complete");
}
