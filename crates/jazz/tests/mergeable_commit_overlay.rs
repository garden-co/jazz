//! A mergeable transaction's commit keeps the writes its staging already
//! applied (the batch's overlay) instead of undoing them and applying them
//! again, when nothing else has used the store since they were staged. The
//! commit still checks the whole unit as a replay would (SPEC 7): a row the
//! unit deleted is no evidence, rows can't ground each other in a cycle,
//! and every write holds on the state the whole unit leaves behind.
//!
//! Counted through `Db::commit_replays_for_test` rather than timed, so each
//! test is exact: it says which path the commit took.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;

use jazz::db::shard::hlc_ms;
use jazz::db::{
    AsOf, Db, DbConfig, DbIdentity, DeleteOptions, FileOptions, InsertOptions, ReadOpts,
    UpdateOptions, WriteIdentity, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnType, OpenTransactionId, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder,
};
use jazz::tx::DurabilityTier;

use common::{compile_schema, exists, outer_eq};

/// `boards` anyone writes. A `member` needs an open board; a `founder`
/// needs a board its own transaction inserted. A `node` hangs under a
/// parent that exists.
fn schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("boards")
                    .column("state", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::True)
                            .with_insert(PolicyExpr::True)
                            .with_update(Some(PolicyExpr::True), PolicyExpr::True)
                            .with_delete(PolicyExpr::True),
                    ),
            )
            .table(
                TableSchemaBuilder::new("members")
                    .fk_column("board_id", "boards")
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::True)
                            .with_insert(exists(
                                "boards",
                                vec![
                                    outer_eq("id", "board_id"),
                                    PolicyExpr::eq_literal("state", "open".into()),
                                ],
                            )),
                    ),
            )
            .table(
                TableSchemaBuilder::new("founders")
                    .fk_column("board_id", "boards")
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::True)
                            .with_insert(exists(
                                "boards",
                                vec![
                                    outer_eq("id", "board_id"),
                                    PolicyExpr::InsertedByThisTransaction,
                                ],
                            )),
                    ),
            )
            .table(
                TableSchemaBuilder::new("nodes")
                    .fk_column("parent_id", "nodes")
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::True)
                            .with_insert(exists("nodes", vec![outer_eq("id", "parent_id")]))
                            .with_update(
                                Some(PolicyExpr::True),
                                exists("nodes", vec![outer_eq("id", "parent_id")]),
                            ),
                    ),
            )
            .build(),
    )
}

fn identity(node: u8, author: AuthorSubject) -> DbIdentity {
    DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author,
    }
}

fn authority() -> Db {
    block_on(Db::open_history_complete(DbConfig::new(
        schema(),
        identity(0xee, AuthorSubject::SYSTEM),
    )))
    .unwrap()
}

/// When [`clocked_authority`]'s clock starts, Unix ms: past the epoch that
/// positions count from.
const START_MS: u64 = 1_800_000_000_000;

/// An authority on a clock the test sets, at [`START_MS`].
fn clocked_authority() -> (Db, Rc<Cell<u64>>) {
    let clock = Rc::new(Cell::new(START_MS));
    let read = clock.clone();
    let db = block_on(Db::open_history_complete(
        DbConfig::new(schema(), identity(0xee, AuthorSubject::SYSTEM))
            .with_clock(move || read.get()),
    ))
    .unwrap();
    (db, clock)
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x61; 16])
}

fn as_alice() -> InsertOptions {
    InsertOptions {
        identity: WriteIdentity::session(alice(), Default::default()),
        ..Default::default()
    }
}

fn uuid(row: RowUuid) -> Value {
    Value::Uuid(uuid::Uuid::from_bytes(*row.as_bytes()))
}

fn count(db: &Db, table: &str) -> usize {
    let prepared = db.prepare_query(&Query::from(table)).unwrap();
    block_on(db.all(&prepared, ReadOpts::default()))
        .unwrap()
        .len()
}

fn begin(db: &Db) -> OpenTransactionId {
    let open = OpenTransactionId::new();
    block_on(db.begin_mergeable(open)).unwrap();
    open
}

fn stage_board(db: &Db, open: OpenTransactionId, state: &str) -> RowUuid {
    block_on(db.tx_ref(open).insert(
        "boards",
        BTreeMap::from([("state".to_owned(), Value::String(state.to_owned()))]),
        as_alice(),
    ))
    .unwrap()
    .row_uuid()
}

fn stage_member(db: &Db, open: OpenTransactionId, board: RowUuid) {
    block_on(db.tx_ref(open).insert(
        "members",
        BTreeMap::from([("board_id".to_owned(), uuid(board))]),
        as_alice(),
    ))
    .expect("the board is staged and open");
}

/// A root, its own parent, as only the database may write it.
fn root_node(db: &Db) -> RowUuid {
    let root = RowUuid::from_bytes([1; 16]);
    block_on(db.insert(
        "nodes",
        BTreeMap::from([("parent_id".to_owned(), uuid(root))]),
        InsertOptions {
            row_id: Some(root),
            identity: WriteIdentity::Database,
            ..Default::default()
        },
    ))
    .unwrap();
    root
}

/// Commit `open`, expecting it refused for its whole unit's state, through
/// the staging overlay, and leaving nothing behind.
fn assert_refused_on_the_overlay(db: &Db, open: OpenTransactionId, tables: &[&str]) {
    let before = db.commit_replays_for_test();
    let error = block_on(db.commit_mergeable_handle(open)).expect_err("refused at commit");
    assert_eq!(
        db.commit_replays_for_test(),
        before,
        "the commit kept the overlay"
    );
    assert!(error.is_authorization_denied(), "{}", error.message);
    assert!(
        error
            .message
            .contains("on the state the whole transaction leaves behind"),
        "{}",
        error.message
    );
    assert!(db.held_for_test().is_nothing(), "the overlay is undone");
    for table in tables {
        assert_eq!(count(db, table), 0, "nothing of the unit landed in {table}");
    }
}

/// Alice stages many writes one by one and commits: the commit keeps what
/// staging applied, replays nothing, and her rows land.
///
/// ```text
/// alice ──insert──insert── … ──commit──► store
///          (overlay stays applied; the commit releases it)
/// ```
#[test]
fn a_commit_keeps_the_writes_its_staging_applied() {
    let db = authority();
    let open = begin(&db);
    const N: usize = 100;
    for _ in 0..N {
        stage_board(&db, open, "open");
    }
    block_on(db.commit_mergeable_handle(open)).unwrap();
    assert_eq!(db.commit_replays_for_test(), 0);
    assert!(db.held_for_test().is_nothing());
    assert_eq!(count(&db, "boards"), N);

    // The next transaction does the same, after the first's commit.
    let open = begin(&db);
    let board = stage_board(&db, open, "open");
    stage_member(&db, open, board);
    block_on(db.commit_mergeable_handle(open)).unwrap();
    assert_eq!(db.commit_replays_for_test(), 0);
    assert_eq!(count(&db, "boards"), N + 1);
    assert_eq!(count(&db, "members"), 1);
}

/// Anything else that uses the store between alice's stages undoes her
/// overlay: a read outside her transaction, or another transaction's
/// stage. Her commit then replays her writes, as before, and they land.
///
/// ```text
/// alice ──insert──insert──┐ read ┌──insert──commit (replays 3)
/// bob   ──insert──────────┘      └── (undoes alice's overlay)
/// ```
#[test]
fn a_commit_after_another_use_of_the_store_replays() {
    let db = authority();
    let open = begin(&db);
    stage_board(&db, open, "open");
    stage_board(&db, open, "open");
    assert_eq!(count(&db, "boards"), 0, "staged writes wait for the commit");
    stage_board(&db, open, "open");
    block_on(db.commit_mergeable_handle(open)).unwrap();
    assert_eq!(db.commit_replays_for_test(), 3);
    assert_eq!(count(&db, "boards"), 3);

    let alice_tx = begin(&db);
    let bob_tx = begin(&db);
    stage_board(&db, alice_tx, "open");
    stage_board(&db, bob_tx, "open");
    block_on(db.commit_mergeable_handle(alice_tx)).unwrap();
    assert_eq!(db.commit_replays_for_test(), 4, "bob's stage undid alice's");
    block_on(db.commit_mergeable_handle(bob_tx)).unwrap();
    assert_eq!(
        db.commit_replays_for_test(),
        5,
        "alice's commit undid bob's"
    );
    assert_eq!(count(&db, "boards"), 5);
}

/// A row the unit deleted is no evidence: alice's member passed as it was
/// staged, on the board staged before it, but the unit then deletes the
/// board, so the commit refuses it, without replaying.
///
/// ```text
/// alice ──board──member──delete board──commit ──✗ (no board at the end)
/// ```
#[test]
fn a_deleted_row_is_no_evidence_on_the_overlay() {
    let db = authority();
    let open = begin(&db);
    let board = stage_board(&db, open, "open");
    stage_member(&db, open, board);
    block_on(db.tx_ref(open).delete(
        "boards",
        board,
        DeleteOptions {
            identity: WriteIdentity::Database,
            ..Default::default()
        },
    ))
    .unwrap();
    assert_refused_on_the_overlay(&db, open, &["boards", "members"]);

    // The store goes on: the same unit without the delete commits.
    let open = begin(&db);
    let board = stage_board(&db, open, "open");
    stage_member(&db, open, board);
    block_on(db.commit_mergeable_handle(open)).unwrap();
    assert_eq!(count(&db, "members"), 1);
    assert_eq!(db.commit_replays_for_test(), 0);
}

/// Rows can't ground each other: each link of alice's cycle passed as it
/// was staged, and the commit refuses the cycle without replaying.
///
/// ```text
/// root ◄── x ◄── y,  then x ──► y:  x and y only ground each other ──✗
/// ```
#[test]
fn a_cycle_is_refused_on_the_overlay() {
    let db = authority();
    let root = root_node(&db);
    let open = begin(&db);
    let insert = |parent: RowUuid| {
        block_on(db.tx_ref(open).insert(
            "nodes",
            BTreeMap::from([("parent_id".to_owned(), uuid(parent))]),
            as_alice(),
        ))
        .unwrap()
        .row_uuid()
    };
    let x = insert(root);
    let y = insert(x);
    block_on(db.tx_ref(open).update(
        "nodes",
        x,
        BTreeMap::from([("parent_id".to_owned(), uuid(y))]),
        UpdateOptions {
            identity: WriteIdentity::session(alice(), Default::default()),
            ..Default::default()
        },
    ))
    .expect("y is staged, so x's new parent passes as it is staged");
    assert_refused_on_the_overlay(&db, open, &[]);
    assert_eq!(count(&db, "nodes"), 1, "only the root");
}

/// Every write holds on the state the whole unit leaves behind (SPEC 7):
/// alice's member needs an open board, and the unit closes the board after
/// staging her, so the commit refuses it without replaying.
///
/// ```text
/// alice ──board(open)──member──close board──commit ──✗
/// ```
#[test]
fn a_write_must_hold_on_the_unit_s_end_state_on_the_overlay() {
    let db = authority();
    let open = begin(&db);
    let board = stage_board(&db, open, "open");
    stage_member(&db, open, board);
    block_on(db.tx_ref(open).update(
        "boards",
        board,
        BTreeMap::from([("state".to_owned(), Value::String("closed".to_owned()))]),
        UpdateOptions {
            identity: WriteIdentity::session(alice(), Default::default()),
            ..Default::default()
        },
    ))
    .unwrap();
    assert_refused_on_the_overlay(&db, open, &["boards", "members"]);
}

/// What the commit's checks take from staging rather than from a replay is
/// all there: the database's own (unchecked) writes ground alice's from the
/// first round, and a board the unit inserted counts as inserted by this
/// transaction.
///
/// ```text
/// db    ──board(open)─┐
/// alice ──────────────┴─member──board──founder(board)──commit ──✓
/// ```
#[test]
fn trusted_rows_and_fresh_inserts_ground_the_unit_on_the_overlay() {
    let db = authority();
    let open = begin(&db);
    let trusted = block_on(db.tx_ref(open).insert(
        "boards",
        BTreeMap::from([("state".to_owned(), Value::String("open".to_owned()))]),
        InsertOptions {
            identity: WriteIdentity::Database,
            ..Default::default()
        },
    ))
    .unwrap()
    .row_uuid();
    stage_member(&db, open, trusted);
    let board = stage_board(&db, open, "closed");
    block_on(db.tx_ref(open).insert(
        "founders",
        BTreeMap::from([("board_id".to_owned(), uuid(board))]),
        as_alice(),
    ))
    .expect("alice's transaction inserted the board");
    block_on(db.commit_mergeable_handle(open)).expect("the unit grounds");
    assert_eq!(db.commit_replays_for_test(), 0);
    assert_eq!(count(&db, "members"), 1);
    assert_eq!(count(&db, "founders"), 1);
}

/// On a replica the commit keeps the overlay too: alice's writes stay at
/// the version her staging gave them, upload, and the authority accepts
/// them.
///
/// ```text
/// alice's replica ──board──member──commit (no replay)──upload──► core ──✓
/// ```
#[test]
fn a_replica_commit_keeps_its_overlay_and_uploads() {
    let core = authority();
    let replica = block_on(Db::open(DbConfig::new(schema(), identity(0x0a, alice())))).unwrap();
    let (client_side, server_side) = common::duplex_transport::duplex();
    block_on(replica.connect_upstream(client_side));
    core.accept_subscriber(server_side, alice()).unwrap();

    let open = begin(&replica);
    let board = block_on(replica.tx_ref(open).insert(
        "boards",
        BTreeMap::from([("state".to_owned(), Value::String("open".to_owned()))]),
        InsertOptions::default(),
    ))
    .unwrap()
    .row_uuid();
    block_on(replica.tx_ref(open).insert(
        "members",
        BTreeMap::from([("board_id".to_owned(), uuid(board))]),
        InsertOptions::default(),
    ))
    .unwrap();
    let receipt = block_on(replica.commit_mergeable_handle(open)).unwrap();
    assert_eq!(replica.commit_replays_for_test(), 0);
    assert_eq!(count(&replica, "members"), 1);

    let mut wait = std::pin::pin!(replica.wait_for_transaction(receipt.0, DurabilityTier::Global));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let mut settled = None;
    for _ in 0..200 {
        if let std::task::Poll::Ready(output) = wait.as_mut().poll(&mut context) {
            settled = Some(output);
            break;
        }
        block_on(replica.tick()).unwrap();
        block_on(core.tick()).unwrap();
    }
    settled
        .expect("the authority settled the commit")
        .expect("accepted");
    assert_eq!(count(&core, "boards"), 1);
    assert_eq!(count(&core, "members"), 1);
}

/// A fast-path commit lands at the position its overlay drew when it
/// opened, so no other commit may land after that draw and before it: a
/// reader would see the later position before the earlier one. Every other
/// use of the store undoes the overlay first, so any commit in between
/// leaves the batch to replay at a fresh position after it. Each case puts
/// another commit between alice's first stage and her commit, with the
/// clock moving on, and checks the commits land in the order they
/// happened.
///
/// ```text
/// clock   1000            2000                       3000
/// alice ──stage A (draws P)─────────────────────────── commit A ─► after bob
/// bob                     ──stage B──commit B (P'>P)
/// ```
#[test]
fn a_commit_between_the_overlay_s_draw_and_its_commit_lands_first() {
    let (db, clock) = clocked_authority();
    let mut last = 0;
    // Each commit lands after the one before, at the time its position was
    // drawn: `at` ms into the test.
    let mut landed = |seq: u64, what: &str, at: u64| {
        assert!(seq > last, "{what} landed at {seq}, not after {last}");
        assert_eq!(hlc_ms(seq), START_MS + at, "{what}'s position");
        last = seq;
    };

    // Another transaction stages and commits in between.
    clock.set(START_MS + 1_000);
    let alice = begin(&db);
    stage_board(&db, alice, "open");
    clock.set(START_MS + 2_000);
    let bob = begin(&db);
    stage_board(&db, bob, "open");
    landed(
        block_on(db.commit_mergeable_handle(bob)).unwrap().0,
        "bob",
        2_000,
    );
    clock.set(START_MS + 3_000);
    let before = db.commit_replays_for_test();
    landed(
        block_on(db.commit_mergeable_handle(alice)).unwrap().0,
        "alice",
        3_000,
    );
    assert_eq!(db.commit_replays_for_test(), before + 1, "alice replays");

    // The same, with alice staging again after bob's commit.
    clock.set(START_MS + 4_000);
    let alice = begin(&db);
    stage_board(&db, alice, "open");
    clock.set(START_MS + 5_000);
    let bob = begin(&db);
    stage_board(&db, bob, "open");
    landed(
        block_on(db.commit_mergeable_handle(bob)).unwrap().0,
        "bob",
        5_000,
    );
    clock.set(START_MS + 6_000);
    stage_board(&db, alice, "open");
    landed(
        block_on(db.commit_mergeable_handle(alice)).unwrap().0,
        "alice",
        6_000,
    );

    // A standalone write commits in between.
    clock.set(START_MS + 7_000);
    let alice = begin(&db);
    stage_board(&db, alice, "open");
    clock.set(START_MS + 8_000);
    let carol = block_on(db.insert(
        "boards",
        BTreeMap::from([("state".to_owned(), Value::String("open".to_owned()))]),
        InsertOptions::default(),
    ))
    .unwrap();
    landed(carol.mergeable_tx_id(), "carol", 8_000);
    clock.set(START_MS + 9_000);
    landed(
        block_on(db.commit_mergeable_handle(alice)).unwrap().0,
        "alice",
        9_000,
    );

    // Nothing in between: alice keeps her overlay, after everything before.
    clock.set(START_MS + 10_000);
    let alice = begin(&db);
    stage_board(&db, alice, "open");
    clock.set(START_MS + 11_000);
    let before = db.commit_replays_for_test();
    landed(
        block_on(db.commit_mergeable_handle(alice)).unwrap().0,
        "alice",
        10_000,
    );
    assert_eq!(
        db.commit_replays_for_test(),
        before,
        "alice keeps her overlay"
    );
    assert_eq!(count(&db, "boards"), 8);
}

/// A read of the past answered while alice's write is staged reads the same
/// after she commits: the read uses the store, so her commit replays at a
/// position of its own, after the time read, rather than land at her
/// overlay's, before it.
///
/// ```text
/// alice ──stage────────────────────commit
/// host  ─────────read as of 2 s ─✓        read as of 2 s ─✓ (the same)
/// ```
#[test]
fn a_read_of_the_past_stays_as_answered_across_a_staged_commit() {
    let (db, clock) = clocked_authority();
    let past = || {
        let prepared = db.prepare_query(&Query::from("boards")).unwrap();
        let as_of = ReadOpts::default().as_of(AsOf::Time(START_MS + 2_000));
        block_on(db.all(&prepared, as_of)).unwrap().len()
    };
    // The clock passes the time read before anything reads it.
    let first = begin(&db);
    stage_board(&db, first, "open");
    block_on(db.commit_mergeable_handle(first)).unwrap();
    clock.set(START_MS + 1_000);
    let alice = begin(&db);
    stage_board(&db, alice, "open");
    clock.set(START_MS + 3_000);
    assert_eq!(past(), 1);
    let before = db.commit_replays_for_test();
    let landed = block_on(db.commit_mergeable_handle(alice)).unwrap().0;
    assert_eq!(db.commit_replays_for_test(), before + 1, "alice replays");
    assert_eq!(hlc_ms(landed), START_MS + 3_000);
    assert_eq!(past(), 1, "alice's board is not in the past read");
    assert_eq!(count(&db, "boards"), 2);
}

/// A latest-only table keeps no history of a row a commit deletes
/// (`INV-HIST-26`), whichever way the transaction commits. The version a
/// transaction both updated and deleted stays, as for any write.
///
/// ```text
/// db ──delete 1──delete 2──update 3──delete 3──(read)──commit
/// history left: 1: none   2: none   3: one version
/// ```
#[test]
fn a_latest_only_delete_leaves_no_history_on_the_overlay() {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("cursors")
                    .column("at", ColumnType::Text)
                    .policies(common::allow_all_policies())
                    .latest_only(),
            )
            .build(),
    );
    let at = |value: &str| BTreeMap::from([("at".to_owned(), Value::String(value.to_owned()))]);
    let dir = tempfile::tempdir().unwrap();
    for replays in [false, true] {
        let path = dir.path().join(format!("{replays}.sqlite"));
        let db = block_on(Db::open_at(
            DbConfig::new(schema.clone(), identity(0xee, AuthorSubject::SYSTEM)),
            &path,
            FileOptions::default(),
        ))
        .unwrap();
        block_on(db.set_authority()).unwrap();
        let rows = ["a", "b", "c"].map(|value| {
            block_on(db.insert("cursors", at(value), InsertOptions::default()))
                .unwrap()
                .row_uuid()
        });
        let open = begin(&db);
        let delete = |row| {
            block_on(
                db.tx_ref(open)
                    .delete("cursors", row, DeleteOptions::default()),
            )
            .unwrap();
        };
        delete(rows[0]);
        delete(rows[1]);
        block_on(
            db.tx_ref(open)
                .update("cursors", rows[2], at("d"), UpdateOptions::default()),
        )
        .unwrap();
        delete(rows[2]);
        if replays {
            assert_eq!(count(&db, "cursors"), 3, "nothing is committed yet");
        }
        let before = db.commit_replays_for_test();
        block_on(db.commit_mergeable_handle(open)).unwrap();
        let replayed = db.commit_replays_for_test() - before;
        assert_eq!(replayed, if replays { 4 } else { 0 });
        assert_eq!(count(&db, "cursors"), 0);
        drop(db);

        let conn = rusqlite::Connection::open(&path).unwrap();
        let history: String = conn
            .query_row(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name GLOB 'cursors*__h'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let kept: Vec<Vec<u8>> = conn
            .prepare(&format!("SELECT id FROM \"{history}\""))
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(kept, [rows[2].as_bytes().to_vec()], "replays: {replays}");
    }
}

/// The two stores a batch commits on: a core, and a replica that owes its
/// commits to one.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kept {
    Core,
    Replica,
}

const KEPT: [Kept; 2] = [Kept::Core, Kept::Replica];

/// A store in a file, so a second connection can reach it. Its page cache is
/// small, so a large batch is written to the file while it is staged.
fn stored(dir: &std::path::Path, kept: Kept) -> Db {
    let path = dir.join("store.sqlite");
    let options = FileOptions {
        cache_kib: 1024,
        ..FileOptions::default()
    };
    match kept {
        Kept::Core => {
            let db = block_on(Db::open_at(
                DbConfig::new(schema(), identity(0xee, AuthorSubject::SYSTEM)),
                &path,
                options,
            ))
            .unwrap();
            block_on(db.set_authority()).unwrap();
            db
        }
        Kept::Replica => {
            let db = block_on(Db::open_at(
                DbConfig::new(schema(), identity(0x0a, alice())),
                &path,
                options,
            ))
            .unwrap();
            block_on(db.become_replica());
            db
        }
    }
}

fn try_stage_board(
    db: &Db,
    open: OpenTransactionId,
    state: &str,
) -> Result<RowUuid, jazz::db::Error> {
    block_on(db.tx_ref(open).insert(
        "boards",
        BTreeMap::from([("state".to_owned(), Value::String(state.to_owned()))]),
        InsertOptions::default(),
    ))
    .map(|written| written.row_uuid())
}

fn states(db: &Db) -> Vec<String> {
    let prepared = db.prepare_query(&Query::from("boards")).unwrap();
    let mut states: Vec<String> = block_on(db.all(&prepared, ReadOpts::default()))
        .unwrap()
        .iter()
        .map(|row| match row.cell("state") {
            Some(Value::String(state)) => state,
            other => panic!("{other:?}"),
        })
        .collect();
    states.sort();
    states
}

/// What reaches a core that `replica` now syncs with: every upload it holds.
fn uploaded(replica: &Db) -> Vec<String> {
    let core = authority();
    let (client_side, server_side) = common::duplex_transport::duplex();
    let _upstream = block_on(replica.connect_upstream(client_side));
    core.accept_subscriber(server_side, alice()).unwrap();
    for _ in 0..50 {
        block_on(replica.tick()).unwrap();
        block_on(core.tick()).unwrap();
    }
    states(&core)
}

/// `db` holds exactly `expected`, with no transaction left open, now and
/// after a reopen, and a replica's core gets exactly that from either.
fn assert_holds(db: Db, dir: &std::path::Path, kept: Kept, expected: &[&str], case: &str) {
    assert_eq!(states(&db), expected, "{kept:?}, {case}");
    assert!(db.held_for_test().is_nothing(), "{kept:?}, {case}");
    // The file as it is before the live handle uploads.
    let copy = tempfile::tempdir().unwrap();
    for file in std::fs::read_dir(dir).unwrap() {
        let file = file.unwrap();
        if file.file_type().unwrap().is_file() {
            std::fs::copy(file.path(), copy.path().join(file.file_name())).unwrap();
        }
    }
    if kept == Kept::Replica {
        assert_eq!(uploaded(&db), expected, "{case}, at the core");
    }
    drop(db);
    let db = stored(copy.path(), kept);
    assert_eq!(states(&db), expected, "{kept:?}, {case}, reopened");
    if kept == Kept::Replica {
        assert_eq!(uploaded(&db), expected, "{case}, reopened, at the core");
    }
}

fn end_overlay(db: &Db) {
    block_on(db.rollback_sqlite_transaction_for_test());
}

/// A commit whose overlay has ended replays the batch, and leaves the state it
/// would leave on the overlay.
///
/// ```text
/// alice ──stage──stage──(overlay ends)──commit──► replayed, once
/// ```
#[test]
fn a_commit_replays_once_its_overlay_has_ended() {
    for kept in KEPT {
        let dir = tempfile::tempdir().unwrap();
        let db = stored(dir.path(), kept);
        let open = begin(&db);
        for state in ["a", "b", "c"] {
            try_stage_board(&db, open, state).unwrap();
        }
        end_overlay(&db);
        block_on(db.commit_mergeable_handle(open)).unwrap();
        assert_eq!(db.commit_replays_for_test(), 3, "{kept:?}");
        assert_holds(db, dir.path(), kept, &["a", "b", "c"], "committed");
    }
}

/// A write staged after the batch's overlay ended joins the batch: it lands
/// once with the commit, and not at all when the batch is dropped.
///
/// ```text
/// alice ──stage a──(overlay ends)──stage b──┬─commit──► a, b
///                                           └─drop────► nothing
/// ```
#[test]
fn a_write_staged_after_its_overlay_ended_stays_in_its_batch() {
    for kept in KEPT {
        for commit in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let db = stored(dir.path(), kept);
            let open = begin(&db);
            try_stage_board(&db, open, "a").unwrap();
            end_overlay(&db);
            try_stage_board(&db, open, "b").unwrap();
            if commit {
                block_on(db.commit_mergeable_handle(open)).unwrap();
                assert_holds(db, dir.path(), kept, &["a", "b"], "committed");
            } else {
                db.abandon_transaction_handle(open).unwrap();
                assert_holds(db, dir.path(), kept, &[], "dropped");
            }
        }
    }
}

/// Refuse a row matching `when` inserted into `table`, with an error that ends
/// the transaction it is in.
fn refuse_inserts(dir: &std::path::Path, table: &str, when: &str) {
    rusqlite::Connection::open(dir.join("store.sqlite"))
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER refuses BEFORE INSERT ON \"{table}\" WHEN {when} \
             BEGIN SELECT RAISE(ROLLBACK, 'refused by the test'); END"
        ))
        .unwrap();
}

/// The table `boards`' current rows are stored in.
fn stored_boards(dir: &std::path::Path) -> String {
    rusqlite::Connection::open(dir.join("store.sqlite"))
        .unwrap()
        .query_row(
            "SELECT m.name FROM sqlite_master m, pragma_table_info(m.name) c \
             WHERE m.type = 'table' AND c.name LIKE 'state~%' AND m.name LIKE '%boards%' \
             ORDER BY length(m.name) LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

/// A refused staged write that ends the overlay is the only one refused: what
/// the app staged before and after it lands once on commit, and not at all when
/// it gives up.
///
/// ```text
/// alice ──stage a──stage bad (refused)──stage b──┬─commit──► a, b
///                                                └─drop────► nothing
/// ```
#[test]
fn a_refused_staged_write_takes_no_other_with_it() {
    for kept in KEPT {
        for (after, commit) in [(true, true), (true, false), (false, true)] {
            let dir = tempfile::tempdir().unwrap();
            let db = stored(dir.path(), kept);
            block_on(db.tick()).unwrap();
            let table = stored_boards(dir.path());
            let column: String = rusqlite::Connection::open(dir.path().join("store.sqlite"))
                .unwrap()
                .query_row(
                    "SELECT name FROM pragma_table_info(?1) WHERE name LIKE 'state~%'",
                    [&table],
                    |row| row.get(0),
                )
                .unwrap();
            refuse_inserts(dir.path(), &table, &format!("NEW.\"{column}\" = 'bad'"));

            let open = begin(&db);
            try_stage_board(&db, open, "a").unwrap();
            let refused = try_stage_board(&db, open, "bad").expect_err("the trigger refuses it");
            assert!(
                refused.message.contains("refused by the test"),
                "{}",
                refused.message
            );
            if after {
                try_stage_board(&db, open, "b").unwrap();
            }
            let expected: &[&str] = match (after, commit) {
                (_, false) => &[],
                (true, true) => &["a", "b"],
                (false, true) => &["a"],
            };
            if commit {
                block_on(db.commit_mergeable_handle(open)).unwrap();
            } else {
                db.abandon_transaction_handle(open).unwrap();
            }
            let case = format!("staged after: {after}, committed: {commit}");
            assert_holds(db, dir.path(), kept, expected, &case);
        }
    }
}

/// A commit refused as it records its upload, on the overlay it kept, leaves
/// neither its rows nor a part of its upload. The app's retry lands once.
#[test]
fn a_commit_refused_as_it_records_its_upload_leaves_the_store_as_it_was() {
    for table in ["_jazz_pending", "_jazz_pending_ops", "_jazz_pending_rows"] {
        for retry in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let db = stored(dir.path(), Kept::Replica);
            refuse_inserts(dir.path(), table, "1");
            let open = begin(&db);
            try_stage_board(&db, open, "a").unwrap();
            try_stage_board(&db, open, "b").unwrap();
            let failed =
                block_on(db.commit_mergeable_handle(open)).expect_err("the trigger refuses it");
            assert_eq!(db.commit_replays_for_test(), 0, "it kept the overlay");
            assert!(
                failed.message.contains("refused by the test"),
                "{table}: {}",
                failed.message
            );
            assert!(states(&db).is_empty(), "{table}");
            rusqlite::Connection::open(dir.path().join("store.sqlite"))
                .unwrap()
                .execute_batch("DROP TRIGGER refuses")
                .unwrap();
            if retry {
                let open = begin(&db);
                try_stage_board(&db, open, "a").unwrap();
                block_on(db.commit_mergeable_handle(open)).unwrap();
            }
            let expected: &[&str] = if retry { &["a"] } else { &[] };
            assert_holds(db, dir.path(), Kept::Replica, expected, table);
        }
    }
}

/// Run `case` on each store in a child process of its own, as the test
/// `name`: a file size limit is the whole process's.
#[cfg(target_os = "linux")]
fn in_a_child_with_file_limits(name: &str, stores: &[Kept], case: fn(Kept)) {
    const CHILD: &str = "JAZZ_TEST_OVERLAY_FILE_LIMIT";
    if let Ok(kept) = std::env::var(CHILD) {
        // A write past the limit then answers with an error.
        unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
        return case(KEPT.into_iter().find(|k| format!("{k:?}") == kept).unwrap());
    }
    let name = format!("mergeable_commit_overlay::{name}");
    for kept in stores {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--nocapture"])
            .env(CHILD, format!("{kept:?}"))
            .output()
            .unwrap();
        let output = String::from_utf8_lossy(&child.stdout).into_owned()
            + &String::from_utf8_lossy(&child.stderr);
        assert!(child.status.success(), "{kept:?}: {output}");
        assert!(output.contains("1 passed"), "{kept:?} ran: {output}");
    }
}

/// Let this process write no file past `bytes`.
#[cfg(target_os = "linux")]
fn limit_files(bytes: libc::rlim_t) {
    unsafe {
        let mut now = std::mem::zeroed::<libc::rlimit>();
        assert_eq!(libc::getrlimit(libc::RLIMIT_FSIZE, &mut now), 0);
        now.rlim_cur = bytes.min(now.rlim_max);
        assert_eq!(libc::setrlimit(libc::RLIMIT_FSIZE, &now), 0);
    }
}

/// A large batch is written to the file while it is staged. One write the file
/// refuses ends the overlay; the commit lands every other, once.
#[cfg(target_os = "linux")]
#[test]
fn a_commit_after_a_refused_large_write_lands_each_staged_write_once() {
    in_a_child_with_file_limits(
        "a_commit_after_a_refused_large_write_lands_each_staged_write_once",
        &KEPT,
        |kept| {
            let dir = tempfile::tempdir().unwrap();
            let db = stored(dir.path(), kept);
            let open = begin(&db);
            limit_files(2 << 20);
            let mut staged = Vec::new();
            let mut failed = 0;
            for n in 0..160 {
                let state = format!("{n:04}{}", "x".repeat(50_000));
                match try_stage_board(&db, open, &state) {
                    Ok(_) => staged.push(state),
                    Err(_) => {
                        failed += 1;
                        limit_files(libc::RLIM_INFINITY);
                    }
                }
            }
            assert_eq!(failed, 1, "one write met the limit");
            block_on(db.commit_mergeable_handle(open)).unwrap();
            let expected: Vec<&str> = staged.iter().map(String::as_str).collect();
            assert_holds(db, dir.path(), kept, &expected, "committed");
        },
    );
}

/// The file refuses a kept overlay as its commit reaches it: the store is as it
/// was, and the app's retry lands once.
#[cfg(target_os = "linux")]
#[test]
fn a_commit_refused_at_its_last_write_leaves_the_store_as_it_was() {
    in_a_child_with_file_limits(
        "a_commit_refused_at_its_last_write_leaves_the_store_as_it_was",
        &[Kept::Core],
        |kept| {
            for retry in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let db = stored(dir.path(), kept);
                let open = begin(&db);
                try_stage_board(&db, open, "a").unwrap();
                try_stage_board(&db, open, "b").unwrap();
                limit_files(0);
                let failed = block_on(db.commit_mergeable_handle(open));
                limit_files(libc::RLIM_INFINITY);
                failed.expect_err("the file took no write");
                assert_eq!(db.commit_replays_for_test(), 0, "it kept the overlay");
                assert!(states(&db).is_empty(), "{kept:?}");
                if retry {
                    let open = begin(&db);
                    try_stage_board(&db, open, "a").unwrap();
                    block_on(db.commit_mergeable_handle(open)).unwrap();
                }
                let expected: &[&str] = if retry { &["a"] } else { &[] };
                assert_holds(db, dir.path(), kept, expected, "refused at its last write");
            }
        },
    );
}

/// How many triggers keep the store's commit position as it is written, and
/// whether an open has to scan for it.
fn position_kept(dir: &std::path::Path, db: Db, kept: Kept) -> (i64, usize) {
    drop(db);
    let triggers = rusqlite::Connection::open(dir.join("store.sqlite"))
        .unwrap()
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE type = 'trigger' AND name GLOB '*__seq_v1_*'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let scans = stored(dir, kept).seq_scans_for_test().len();
    (triggers, scans)
}

/// A write of its own, which keeps the store's commit position from here on.
fn insert_next(db: &Db) -> Result<(), jazz::db::Error> {
    block_on(db.insert(
        "boards",
        BTreeMap::from([("state".to_owned(), Value::String("next".to_owned()))]),
        InsertOptions::default(),
    ))
    .map(|_| ())
}

/// A new store's first commit starts to keep its commit position in the file.
/// Refused, it leaves that to the next one, whichever way it commits.
///
/// ```text
/// first commit ──refused──► next commit ──► the position is in the file
/// ```
#[test]
fn a_refused_first_commit_leaves_the_commit_position_to_the_next() {
    for replays in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = stored(dir.path(), Kept::Core);
        let open = begin(&db);
        // The member's board is gone at the commit.
        let board = stage_board(&db, open, "open");
        stage_member(&db, open, board);
        block_on(
            db.tx_ref(open)
                .delete("boards", board, DeleteOptions::default()),
        )
        .unwrap();
        if replays {
            states(&db);
        }
        block_on(db.commit_mergeable_handle(open)).expect_err("the member has no board");
        assert_eq!(db.commit_replays_for_test() > 0, replays);
        insert_next(&db).unwrap();
        let (triggers, scans) = position_kept(dir.path(), db, Kept::Core);
        assert!(triggers > 0, "replays: {replays}");
        assert_eq!(scans, 0, "replays: {replays}");
    }
}

/// The same on a replica, whose first commit is refused as it records its
/// upload: on its overlay, by replay, and as a write of its own.
#[test]
fn a_replica_s_refused_first_commit_leaves_the_commit_position_to_the_next() {
    for first in ["on the overlay", "by replay", "on its own"] {
        let dir = tempfile::tempdir().unwrap();
        let db = stored(dir.path(), Kept::Replica);
        let raw = rusqlite::Connection::open(dir.path().join("store.sqlite")).unwrap();
        raw.execute_batch(
            "CREATE TRIGGER refuses BEFORE INSERT ON _jazz_pending \
             BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
        )
        .unwrap();
        let refused = if first == "on its own" {
            insert_next(&db)
        } else {
            let open = begin(&db);
            stage_board(&db, open, "open");
            if first == "by replay" {
                states(&db);
            }
            let refused = block_on(db.commit_mergeable_handle(open)).map(|_| ());
            assert_eq!(db.commit_replays_for_test() > 0, first == "by replay");
            refused
        };
        let refused = refused.expect_err("the trigger refuses it");
        assert!(refused.message.contains("refused by the test"), "{first}");
        raw.execute_batch("DROP TRIGGER refuses").unwrap();
        drop(raw);
        insert_next(&db).unwrap();
        let (triggers, scans) = position_kept(dir.path(), db, Kept::Replica);
        assert!(triggers > 0, "{first}");
        assert_eq!(scans, 0, "{first}");
    }
}

/// And when the first commit is dropped before it ends.
#[test]
fn a_dropped_first_commit_leaves_the_commit_position_to_the_next() {
    for kept in KEPT {
        for replays in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let db = stored(dir.path(), kept);
            let open = begin(&db);
            stage_board(&db, open, "open");
            if replays {
                states(&db);
            }
            db.pause_after_seq_cover_for_test();
            {
                let mut commit = Box::pin(db.commit_mergeable_handle(open));
                let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                assert!(commit.as_mut().poll(&mut context).is_pending());
            }
            insert_next(&db).unwrap();
            assert_eq!(states(&db), ["next"], "{kept:?}, replays: {replays}");
            let (triggers, scans) = position_kept(dir.path(), db, kept);
            assert!(triggers > 0, "{kept:?}, replays: {replays}");
            assert_eq!(scans, 0, "{kept:?}, replays: {replays}");
        }
    }
}

/// The times a kept commit gives its rows are when its transaction's first
/// write was staged; a commit that applies its writes again gives them its
/// own. On a core that is `$createdAt` and `$acceptedAt`, on a replica
/// `$createdAt` until the core accepts the commit and stamps both.
///
/// ```text
/// clock    +1 s     +5 s        +9 s
///          stage ── commit ──── sync
/// core     both ──────────────────────────►
/// replica  $createdAt ───────── both ─────►
/// ```
#[test]
fn a_kept_commit_takes_its_times_from_its_first_staged_write() {
    let (staged, committed, synced) = (START_MS + 1_000, START_MS + 5_000, START_MS + 9_000);
    let time = |db: &Db, query: Query, column: &str| {
        let prepared = db.prepare_query(&query.select([column])).unwrap();
        let rows = block_on(db.all(&prepared, ReadOpts::default())).unwrap();
        match rows[0].cell(column) {
            Some(Value::U64(at)) => at,
            Some(Value::Nullable(Some(at))) => match *at {
                Value::U64(at) => at,
                other => panic!("{column}: {other:?}"),
            },
            other => panic!("{column}: {other:?}"),
        }
    };
    let created_at = |db: &Db| time(db, Query::from("boards"), "$createdAt");
    let accepted_at = |db: &Db, row: RowUuid| {
        let versions = Query::from("history.boards").filter(eq(col("id"), lit(uuid(row))));
        // Milliseconds in its high bits, as a transaction's id holds them.
        time(db, versions, "$acceptedAt") >> 18
    };
    for replays in [false, true] {
        for kept in KEPT {
            let dir = tempfile::tempdir().unwrap();
            let (core, clock) = clocked_authority();
            let replica = {
                let read = clock.clone();
                let config = DbConfig::new(schema(), identity(0x0a, alice()));
                let config = config.with_clock(move || read.get());
                block_on(Db::open_at(
                    config,
                    &dir.path().join("replica.sqlite"),
                    FileOptions::default(),
                ))
                .unwrap()
            };
            block_on(replica.become_replica());
            let db = match kept {
                Kept::Core => &core,
                Kept::Replica => &replica,
            };
            let set_clock = |ms: u64| {
                clock.set(ms);
                core.set_clock_for_test(Some(ms as i64));
                replica.set_clock_for_test(Some(ms as i64));
            };
            set_clock(staged);
            let open = begin(db);
            let board = stage_board(db, open, "open");
            set_clock(committed);
            if replays {
                states(db);
            }
            block_on(db.commit_mergeable_handle(open)).unwrap();
            let written = if replays { committed } else { staged };
            let case = format!("{kept:?}, replays: {replays}");
            assert_eq!(created_at(db), written, "{case}");

            set_clock(synced);
            let (up, down) = common::duplex_transport::duplex();
            let _upstream = block_on(replica.connect_upstream(up));
            core.accept_subscriber(down, alice()).unwrap();
            for _ in 0..50 {
                block_on(replica.tick()).unwrap();
                block_on(core.tick()).unwrap();
            }
            let accepted = match kept {
                Kept::Core => written,
                Kept::Replica => synced,
            };
            assert_eq!(accepted_at(&core, board), accepted, "{case}");
            assert_eq!(created_at(&core), accepted, "{case}");
            if kept == Kept::Replica {
                assert_eq!(created_at(&replica), accepted, "{case}, settled");
            }
        }
    }
}
