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
use jazz::query::Query;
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
