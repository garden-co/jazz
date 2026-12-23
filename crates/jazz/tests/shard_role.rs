//! The shard role (SPEC 15 §15.6): a store opened with a clock draws
//! commit positions from a hybrid clock, closes at a position it observes,
//! and lands a cross-shard part at the position its gateway fixed, serving
//! nothing as settled past a part it still holds. An unsharded store takes
//! none of it.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::shard::{
    CommitRef, HLC_COUNTER_BITS, HLC_EPOCH_MS, HLC_MAX_OFFSET_MS, Held, HeldRow, Resolution, hlc,
    hlc_ms, wall_clock_ms,
};
use jazz::db::{
    Db, DbConfig, DbIdentity, InsertOptions, Outcome, SyncMessage, Transport, TransportError,
    Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::records::Value;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use common::{allow_all_policies, compile_schema};
use jazz::db::{Acting, WireOp};

const NOW: u64 = 1_790_000_000_000;

fn config(node: u8) -> DbConfig {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("docs")
                    .column("title", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            // Writable by anyone, readable by no session: an update of a
            // note needs read permission on it, so a session's is refused.
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(common::allow_all_writes()),
            )
            .build(),
    );
    DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )
}

/// A shard on a virtual clock the test moves.
fn shard(node: u8) -> (Db, Rc<Cell<u64>>) {
    let now = Rc::new(Cell::new(NOW));
    let clock = now.clone();
    let db = block_on(Db::open(config(node).with_clock(move || clock.get()))).unwrap();
    (db, now)
}

/// A shard kept in `path`, on the clock `now`.
fn shard_at(path: &std::path::Path, now: &Rc<Cell<u64>>) -> Db {
    let clock = now.clone();
    block_on(Db::open_at(
        config(1).with_clock(move || clock.get()),
        path,
        jazz::db::FileOptions::default(),
    ))
    .unwrap()
}

/// Holds `part` (writing `rows`), which must be held at once: its position.
fn held_at(db: &Db, part: CommitRef, rows: &[HeldRow]) -> u64 {
    match db.shard().hold(part, rows, b"the part").unwrap() {
        Held::At(at) => at,
        other => panic!("not held: {other:?}"),
    }
}

/// Polls `future` once, with a waker that does nothing.
fn poll_once<F: std::future::Future>(future: std::pin::Pin<&mut F>) -> std::task::Poll<F::Output> {
    future.poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
}

fn doc_row(row: RowUuid) -> HeldRow {
    HeldRow {
        table: "docs".to_owned(),
        row: *row.0.as_bytes(),
    }
}

/// The docs a store holds, by title.
fn titles(db: &Db) -> Vec<String> {
    let prepared = db.prepare_query(&jazz::query::Query::from("docs")).unwrap();
    let mut titles: Vec<String> = block_on(db.all(&prepared, Default::default()))
        .unwrap()
        .iter()
        .map(|row| match row.cell("title") {
            Some(Value::String(title)) => title,
            other => panic!("title {other:?}"),
        })
        .collect();
    titles.sort();
    titles
}

fn insert(db: &Db, title: &str) {
    block_on(db.insert(
        "docs",
        BTreeMap::from([("title".to_owned(), Value::String(title.to_owned()))]),
        InsertOptions::default(),
    ))
    .unwrap();
}

/// The position the store's newest commit landed at, as it serves it once
/// nothing is held.
fn newest(db: &Db) -> u64 {
    db.shard().served_through()
}

#[test]
fn every_authority_takes_the_shard_role() {
    let db = block_on(Db::open(config(1))).unwrap();
    assert!(
        db.shard().is_shard(),
        "an unsharded server is a shard of one"
    );
    let before = hlc(wall_clock_ms());
    insert(&db, "one");
    assert!(
        newest(&db) >= before,
        "a store opened without a clock draws positions from the system clock"
    );
}

/// A store whose positions counted up by one (stopped at the epoch, as
/// one written before positions were clock times) continues above them on
/// the clock once reopened.
#[test]
fn a_store_numbered_by_one_continues_on_the_clock() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let counted = Rc::new(Cell::new(HLC_EPOCH_MS));
    {
        let db = shard_at(&path, &counted);
        insert(&db, "one");
        insert(&db, "two");
        assert_eq!(newest(&db), 2, "a stopped clock counts up by one");
    }
    let now = Rc::new(Cell::new(NOW));
    let db = shard_at(&path, &now);
    insert(&db, "three");
    assert_eq!(
        newest(&db),
        hlc(NOW),
        "the reopened store numbers on its clock"
    );
    now.set(HLC_EPOCH_MS);
    insert(&db, "four");
    assert_eq!(
        newest(&db),
        hlc(NOW) + 1,
        "and never below what it numbered"
    );
}

#[test]
fn a_replica_of_an_upstream_takes_no_shard_role() {
    let (db, _now) = shard(1);
    let (writer, _upstream, _, _) = writer_of(&db);
    let part = CommitRef {
        node: [9; 16],
        tx: 1,
    };
    assert!(!writer.shard().is_shard());
    for error in [
        writer.shard().observe(5).unwrap_err(),
        writer.shard().hold(part, &[], b"").unwrap_err(),
        writer.shard().fix(part, 5).unwrap_err(),
    ] {
        assert!(error.to_string().contains("not supported"), "{error}");
    }
    assert_eq!(writer.shard().lowest_hold(), None);
}

#[test]
fn a_shard_draws_positions_from_its_clock() {
    assert_eq!(hlc_ms(hlc(NOW)), NOW);
    assert_eq!(hlc(NOW + 1) - hlc(NOW), 1 << HLC_COUNTER_BITS);
    let (db, now) = shard(1);
    assert!(db.shard().is_shard());
    insert(&db, "one");
    let first = newest(&db);
    assert_eq!(first, hlc(NOW), "the clock's first position");
    insert(&db, "two");
    assert_eq!(newest(&db), first + 1, "within a ms, the counter");
    now.set(NOW + 10);
    insert(&db, "three");
    assert_eq!(newest(&db), hlc(NOW + 10), "the clock moved on");
    // A clock that steps back never takes a position back.
    now.set(NOW);
    insert(&db, "four");
    assert_eq!(newest(&db), hlc(NOW + 10) + 1);
}

#[test]
fn observing_a_position_closes_the_shard_there() {
    let (db, _now) = shard(1);
    let at = hlc(NOW + 100);
    assert_eq!(db.shard().observe(at).unwrap(), at);
    assert_eq!(db.shard().served_through(), at, "settled through it");
    insert(&db, "after");
    assert_eq!(newest(&db), at + 1, "nothing lands at or below it");
}

/// A position further ahead of the clock than the offset bound is
/// observed only as far as the bound; observed again once the clock has
/// caught up, it closes the shard there.
#[test]
fn a_far_ahead_position_is_observed_up_to_the_offset_bound() {
    let (db, now) = shard(1);
    let bound = hlc(NOW + HLC_MAX_OFFSET_MS);
    let far = hlc(NOW + HLC_MAX_OFFSET_MS + 1_000);
    assert_eq!(db.shard().observe(far).unwrap(), bound);
    assert_eq!(db.shard().served_through(), bound);
    insert(&db, "after");
    assert_eq!(
        newest(&db),
        bound + 1,
        "nothing lands at or below the bound"
    );
    now.set(NOW + 1_000);
    assert_eq!(db.shard().observe(far).unwrap(), far);
    assert_eq!(db.shard().served_through(), far);
}

#[test]
fn a_hold_keeps_what_is_served_as_settled_below_it() {
    let (db, _now) = shard(1);
    insert(&db, "before");
    let part = CommitRef {
        node: [9; 16],
        tx: 1,
    };
    let held = held_at(&db, part, &[]);
    assert_eq!(held_at(&db, part, &[]), held, "held once");
    assert_eq!(db.shard().lowest_hold(), Some(held));
    insert(&db, "meanwhile");
    assert_eq!(
        db.shard().served_through(),
        held - 1,
        "a commit accepted past the hold is not yet settled"
    );
    assert!(db.shard().close_snapshot(held).is_err());
    let mut snapshot = db.capture_snapshot().unwrap();
    snapshot.global_base = jazz::time::GlobalTime(held + 1);
    let query = db.prepare_query(&jazz::query::Query::from("docs")).unwrap();
    let frozen = || {
        block_on(db.all(
            &query,
            jazz::db::ReadOpts {
                read_view: jazz::protocol::ReadViewSpec {
                    source: jazz::protocol::ReadViewSourceSpec::Snapshot {
                        snapshot: snapshot.clone(),
                    },
                    include_deleted: false,
                },
                ..Default::default()
            },
        ))
    };
    assert!(frozen().is_err());
    assert_eq!(db.capture_snapshot().unwrap().global_base.0, held - 1);
    let error = db.shard().fix(part, held - 1).unwrap_err();
    assert!(
        error.to_string().contains("below the part's hold"),
        "{error}"
    );
    let other = CommitRef {
        node: [9; 16],
        tx: 2,
    };
    assert!(db.shard().fix(other, held).is_err(), "fixed only once held");
    db.shard().release(part).unwrap();
    assert_eq!(db.shard().lowest_hold(), None);
    assert_eq!(db.shard().served_through(), held + 1);
    db.shard().close_snapshot(held).unwrap();
    assert_eq!(frozen().unwrap().len(), 2);
}

struct Pipe {
    features: jazz::wire::WireFeatures,
    send: Rc<RefCell<VecDeque<SyncMessage>>>,
    recv: Rc<RefCell<VecDeque<SyncMessage>>>,
    log: Rc<RefCell<Vec<SyncMessage>>>,
}

impl Transport for Pipe {
    fn features(&self) -> jazz::wire::WireFeatures {
        self.features
    }
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.log.borrow_mut().push(message.clone());
        self.send.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.recv.borrow_mut().pop_front()
    }
}

type Log = Rc<RefCell<Vec<SyncMessage>>>;

/// A writer connected to `db`, with what each side sent.
fn writer_of(db: &Db) -> (Db, Upstream, Log, Log) {
    writer_on(db, 2)
}

fn writer_on(db: &Db, node: u8) -> (Db, Upstream, Log, Log) {
    let writer = block_on(Db::open(config(node))).unwrap();
    let (upstream, sent_up, sent_down) = connect(&writer, db);
    (writer, upstream, sent_up, sent_down)
}

/// `writer` connected to `db`, with what each side sent.
fn connect(writer: &Db, db: &Db) -> (Upstream, Log, Log) {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let sent_up = Rc::new(RefCell::new(Vec::new()));
    let sent_down = Rc::new(RefCell::new(Vec::new()));
    let upstream = block_on(writer.connect_upstream(Box::new(Pipe {
        features: 0,
        send: up.clone(),
        recv: down.clone(),
        log: sent_up.clone(),
    })));
    db.accept_subscriber(
        Box::new(Pipe {
            features: 0,
            send: down.clone(),
            recv: up.clone(),
            log: sent_down.clone(),
        }),
        AuthorSubject::SYSTEM,
    )
    .unwrap();
    for _ in 0..4 {
        block_on(writer.tick()).unwrap();
        block_on(db.tick()).unwrap();
    }
    (upstream, sent_up, sent_down)
}

/// The writer's next commit, uploaded but not yet arrived.
fn upload(writer: &Db, sent_up: &Log, row: Option<RowUuid>) -> CommitRef {
    block_on(writer.insert(
        "docs",
        BTreeMap::from([("title".to_owned(), Value::String("theirs".to_owned()))]),
        InsertOptions {
            row_id: row,
            ..Default::default()
        },
    ))
    .unwrap();
    block_on(writer.tick()).unwrap();
    sent_up
        .borrow()
        .iter()
        .rev()
        .find_map(|m| match m {
            SyncMessage::Commit { id, .. } => Some(CommitRef::from(id)),
            _ => None,
        })
        .expect("the writer uploaded its commit")
}

fn pump(db: &Db, writer: &Db) {
    for _ in 0..4 {
        block_on(db.tick()).unwrap();
        block_on(writer.tick()).unwrap();
    }
}

fn fate(sent_down: &Log) -> Outcome {
    sent_down
        .borrow()
        .iter()
        .rev()
        .find_map(|m| match m {
            SyncMessage::Fate { outcome, .. } => Some(outcome.clone()),
            _ => None,
        })
        .expect("a fate")
}

/// A writer's commit, held and fixed by its gateway before it arrives,
/// lands at the fixed position: under a commit the shard accepted since the
/// hold, and settled only once it landed.
#[test]
fn a_fixed_part_lands_at_its_fixed_position() {
    let (db, _now) = shard(1);
    let (writer, _upstream, sent_up, sent_down) = writer_of(&db);
    let part = upload(&writer, &sent_up, None);
    let held = held_at(&db, part, &[]);
    insert(&db, "the shard's own");
    let own = held + 1;
    assert_eq!(db.shard().served_through(), held - 1);
    // Every other shard's hold for the commit was lower: it lands at this
    // one's.
    db.shard().fix(part, held).unwrap();
    pump(&db, &writer);
    assert_eq!(db.shard().lowest_hold(), None, "it landed");
    assert_eq!(db.shard().served_through(), own, "and everything settled");
    let Outcome::Accepted { at, .. } = fate(&sent_down) else {
        panic!("refused");
    };
    assert_eq!(at, held, "at its fixed position");
}

/// A part's fixed position is its commit's decision, checked against the
/// decider's clock: up to twice the offset bound past this shard's own
/// clock, the part takes it and lands there (INV-SHARD-26). Further ahead
/// is refused: no clock within the bound could have drawn it.
#[test]
fn a_part_takes_a_fixed_position_up_to_twice_the_offset_bound_ahead() {
    let (db, _now) = shard(1);
    let (writer, _upstream, sent_up, sent_down) = writer_of(&db);
    let part = upload(&writer, &sent_up, None);
    held_at(&db, part, &[]);
    let beyond = hlc(NOW + 2 * HLC_MAX_OFFSET_MS) + 1;
    let error = db.shard().fix(part, beyond).unwrap_err();
    assert!(error.to_string().contains("more than twice"), "{error}");
    let decided = hlc(NOW + HLC_MAX_OFFSET_MS + 200);
    db.shard().fix(part, decided).unwrap();
    pump(&db, &writer);
    let Outcome::Accepted { at, .. } = fate(&sent_down) else {
        panic!("refused");
    };
    assert_eq!(
        at, decided,
        "at the decided position, past this shard's own bound"
    );
    insert(&db, "after");
    assert!(newest(&db) > decided, "nothing lands at or below it later");
}

/// A held part whose position is not fixed yet waits for it rather than
/// being numbered on its own (INV-SHARD-27): the commit's other parts land
/// at the position fixed for it, so landing this one anywhere else would
/// split the commit. Once fixed, it lands there.
#[test]
fn a_held_part_lands_only_at_a_fixed_position() {
    let (db, _now) = shard(1);
    let (writer, _upstream, sent_up, sent_down) = writer_of(&db);
    let part = upload(&writer, &sent_up, None);
    let held = held_at(&db, part, &[]);
    pump(&db, &writer);
    assert!(
        !sent_down
            .borrow()
            .iter()
            .any(|m| matches!(m, SyncMessage::Fate { .. })),
        "the unfixed part waits"
    );
    assert_eq!(
        db.shard().lowest_hold(),
        Some(held),
        "its hold still stands"
    );
    insert(&db, "meanwhile");
    db.shard().fix(part, held).unwrap();
    pump(&db, &writer);
    let Outcome::Accepted { at, .. } = fate(&sent_down) else {
        panic!("refused");
    };
    assert_eq!(at, held, "it lands at its fixed position");
}

/// The shard's own local write to a row a part holds waits until the part
/// lands, then lands above it: the part is never refused for a newer
/// version of its row (INV-SHARD-19).
#[test]
fn a_local_write_of_a_held_row_waits_for_the_part() {
    let (db, _now) = shard(1);
    let (writer, _upstream, sent_up, sent_down) = writer_of(&db);
    let row = RowUuid::from_bytes([7; 16]);
    let part = upload(&writer, &sent_up, Some(row));
    let held = held_at(&db, part, &[doc_row(row)]);
    let mine = db.upsert(
        "docs",
        row,
        BTreeMap::from([("title".to_owned(), Value::String("mine".to_owned()))]),
        Default::default(),
    );
    let mut mine = std::pin::pin!(mine);
    assert!(
        poll_once(mine.as_mut()).is_pending(),
        "the local write waits"
    );
    db.shard().fix(part, held).unwrap();
    pump(&db, &writer);
    let Outcome::Accepted { at, .. } = fate(&sent_down) else {
        panic!("the part was refused");
    };
    assert_eq!(at, held, "at its fixed position");
    let std::task::Poll::Ready(written) = poll_once(mine.as_mut()) else {
        panic!("the local write still waits once the part landed");
    };
    written.unwrap();
    assert_eq!(titles(&db), vec!["mine"]);
    assert!(newest(&db) > held, "above the part");
}

/// Alice's staged commit waits on Bob's hold without blocking its release.
/// The release and the commit must each finish on their next poll.
#[test]
fn a_staged_commit_leaves_the_shard_free_to_release_its_hold() {
    let (db, _now) = shard(1);
    let row = RowUuid::from_bytes([7; 16]);
    let part = CommitRef {
        node: [2; 16],
        tx: 1,
    };
    let tx = db.mergeable_tx().unwrap();
    tx.insert(
        "docs",
        BTreeMap::from([("title".into(), Value::String("mine".into()))]),
        InsertOptions {
            row_id: Some(row),
            ..Default::default()
        },
    )
    .unwrap();
    held_at(&db, part, &[doc_row(row)]);

    let mut commit = std::pin::pin!(tx.commit());
    assert!(poll_once(commit.as_mut()).is_pending());
    let role = db.shard();
    let mut release = std::pin::pin!(role.release(part));
    assert!(matches!(
        poll_once(release.as_mut()),
        std::task::Poll::Ready(Ok(()))
    ));
    assert!(matches!(
        poll_once(commit.as_mut()),
        std::task::Poll::Ready(Ok(_))
    ));
    assert_eq!(titles(&db), vec!["mine"]);
}

/// Another session's commit to a row a part holds waits while the hold
/// stands, with what that session sent after it, and lands above it once
/// the hold goes. Another part's hold of the row is queued, and granted
/// once the first part's hold goes.
#[test]
fn a_hold_makes_other_writers_of_its_rows_wait() {
    let (db, _now) = shard(1);
    let row = RowUuid::from_bytes([7; 16]);
    let part = CommitRef {
        node: [9; 16],
        tx: 1,
    };
    let held = held_at(&db, part, &[doc_row(row)]);
    let second = CommitRef {
        node: [9; 16],
        tx: 2,
    };
    assert_eq!(
        db.shard().hold(second, &[doc_row(row)], b"").unwrap(),
        Held::Queued
    );
    assert_eq!(
        db.shard().hold(second, &[doc_row(row)], b"").unwrap(),
        Held::Queued
    );
    assert!(db.shard().take_granted().unwrap().is_empty(), "not yet");
    let (writer, _upstream, sent_up, sent_down) = writer_of(&db);
    upload(&writer, &sent_up, Some(row));
    upload(&writer, &sent_up, None);
    pump(&db, &writer);
    assert!(
        !sent_down
            .borrow()
            .iter()
            .any(|m| matches!(m, SyncMessage::Fate { .. })),
        "the commit, and the one after it, wait"
    );
    assert!(titles(&db).is_empty());
    db.shard().release(part).unwrap();
    let granted = db.shard().take_granted().unwrap();
    assert_eq!(granted.len(), 1);
    assert_eq!(granted[0].0, second, "the queued hold is granted");
    assert!(granted[0].1 > held);
    // The session's commit now waits on the second part.
    pump(&db, &writer);
    assert!(titles(&db).is_empty(), "still held, by the second part");
    db.shard().release(second).unwrap();
    pump(&db, &writer);
    assert_eq!(titles(&db), vec!["theirs", "theirs"]);
    let Outcome::Accepted { at, .. } = fate(&sent_down) else {
        panic!("refused");
    };
    assert!(at > held, "above the hold");
}

/// Holds and fixed positions are durable: a shard reopened between a
/// part's fix and its arrival still holds it, and lands it at the fixed
/// position when its writer sends it again.
#[test]
fn holds_and_fixes_survive_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shard.sqlite");
    let now = Rc::new(Cell::new(NOW));
    let db = shard_at(&path, &now);
    let row = RowUuid::from_bytes([7; 16]);
    let writer = block_on(Db::open(config(2))).unwrap();
    let (upstream, sent_up, _) = connect(&writer, &db);
    // The writer's commit is in flight when the shard goes down.
    let part = upload(&writer, &sent_up, Some(row));
    let held = held_at(&db, part, &[doc_row(row)]);
    db.shard().fix(part, held).unwrap();
    drop(upstream);
    drop(db);

    let db = shard_at(&path, &now);
    assert_eq!(db.shard().lowest_hold(), Some(held), "the hold stands");
    assert_eq!(
        db.shard().part(part).unwrap().as_deref(),
        Some(&b"the part"[..]),
        "with its part's data"
    );
    assert_eq!(db.shard().holds(), vec![(part, held, Some(held))]);
    assert_eq!(db.shard().served_through(), held - 1);
    let (_upstream, _, sent_down) = connect(&writer, &db);
    pump(&db, &writer);
    let Outcome::Accepted { at, .. } = fate(&sent_down) else {
        panic!("refused");
    };
    assert_eq!(at, held, "at its fixed position");
    assert_eq!(db.shard().lowest_hold(), None, "it landed");
    drop(db);
    let db = shard_at(&path, &now);
    assert_eq!(db.shard().lowest_hold(), None, "and its hold went with it");
}

/// A reopened shard keeps no record of the positions it observed past what
/// it numbered, so once it observed one it waits out its offset bound past
/// its clock before numbering: a session's
/// commit waits until its clock passes the bound, then lands above any
/// position the shard may have closed at before, at its clock (not ahead
/// of it, where its peers would refuse to fix a part).
#[test]
fn a_reopened_shard_waits_out_its_offset_bound() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shard.sqlite");
    let now = Rc::new(Cell::new(NOW));
    let db = shard_at(&path, &now);
    insert(&db, "before");
    drop(db);
    let db = shard_at(&path, &now);
    assert_eq!(
        db.shard().waits_out(),
        None,
        "a shard that observed nothing past what it numbered waits nothing out"
    );
    let closed = db.shard().observe(hlc(NOW + 400)).unwrap();
    assert_eq!(db.shard().served_through(), closed);
    drop(db);
    let db = shard_at(&path, &now);
    assert_eq!(db.shard().waits_out(), Some(NOW + HLC_MAX_OFFSET_MS));
    let (writer, _upstream, sent_up, sent_down) = writer_on(&db, 2);
    upload(&writer, &sent_up, None);
    pump(&db, &writer);
    assert_eq!(titles(&db), vec!["before"], "the commit waits");
    now.set(NOW + HLC_MAX_OFFSET_MS + 1);
    pump(&db, &writer);
    assert_eq!(db.shard().waits_out(), None);
    let Outcome::Accepted { at, .. } = fate(&sent_down) else {
        panic!("refused");
    };
    assert_eq!(at, hlc(NOW + HLC_MAX_OFFSET_MS + 1), "at its clock");
    assert!(newest(&db) > closed, "nothing lands at or below the close");
}

/// A cross-shard commit is decided once on its decider: aborted when the
/// abort comes first (the part's resend is then refused, and a hold of it
/// answers the decision), committed when the part landed first (an abort
/// then answers that).
#[test]
fn a_decider_decides_a_cross_shard_commit_once() {
    let (db, _now) = shard(1);
    let (writer, _upstream, sent_up, sent_down) = writer_of(&db);
    let part = upload(&writer, &sent_up, None);
    held_at(&db, part, &[]);
    assert_eq!(db.shard().resolution(part).unwrap(), None);
    assert_eq!(db.shard().abort(part).unwrap(), Resolution::Aborted);
    assert_eq!(db.shard().lowest_hold(), None, "the hold went");
    assert_eq!(db.shard().abort(part).unwrap(), Resolution::Aborted);
    pump(&db, &writer);
    let Outcome::Refused { .. } = fate(&sent_down) else {
        panic!("the part landed after its commit was aborted");
    };
    assert!(titles(&db).is_empty());
    assert_eq!(
        db.shard().hold(part, &[], b"").unwrap(),
        Held::Decided(Resolution::Aborted)
    );

    let (writer, _upstream, sent_up, sent_down) = writer_on(&db, 3);
    let part = upload(&writer, &sent_up, None);
    let held = held_at(&db, part, &[]);
    db.shard().fix(part, held).unwrap();
    pump(&db, &writer);
    let Outcome::Accepted { .. } = fate(&sent_down) else {
        panic!("refused");
    };
    assert_eq!(db.shard().abort(part).unwrap(), Resolution::Committed(held));
    assert_eq!(
        db.shard().resolution(part).unwrap(),
        Some(Resolution::Committed(held))
    );
    assert_eq!(
        db.shard().hold(part, &[], b"").unwrap(),
        Held::Decided(Resolution::Committed(held))
    );
}

/// Queued holds are durable: a shard reopened while a hold waits behind
/// another part's still has it queued, with its part, and grants it once
/// the rows are free.
#[test]
fn queued_holds_survive_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shard.sqlite");
    let now = Rc::new(Cell::new(NOW));
    let db = shard_at(&path, &now);
    let row = RowUuid::from_bytes([7; 16]);
    let first = CommitRef {
        node: [9; 16],
        tx: 1,
    };
    let second = CommitRef {
        node: [9; 16],
        tx: 2,
    };
    held_at(&db, first, &[doc_row(row)]);
    assert_eq!(
        db.shard()
            .hold(second, &[doc_row(row)], b"the second part")
            .unwrap(),
        Held::Queued
    );
    drop(db);

    let db = shard_at(&path, &now);
    assert_eq!(
        db.shard()
            .hold(second, &[doc_row(row)], b"the second part")
            .unwrap(),
        Held::Queued,
        "still queued, not held twice"
    );
    now.set(NOW + HLC_MAX_OFFSET_MS + 1);
    assert!(db.shard().take_granted().unwrap().is_empty(), "not yet");
    db.shard().release(first).unwrap();
    let granted = db.shard().take_granted().unwrap();
    assert_eq!(granted.len(), 1);
    assert_eq!(granted[0].0, second, "the queued hold is granted");
    assert_eq!(
        db.shard().part(second).unwrap().as_deref(),
        Some(&b"the second part"[..]),
        "with its part"
    );
    db.shard().release(second).unwrap();
    drop(db);
    let db = shard_at(&path, &now);
    assert!(db.shard().holds().is_empty());
    assert!(
        db.shard().take_granted().unwrap().is_empty(),
        "nothing queued"
    );
}

/// The ops of the writer's last uploaded commit.
fn uploaded_ops(sent_up: &Log) -> Vec<WireOp> {
    sent_up
        .borrow()
        .iter()
        .rev()
        .find_map(|m| match m {
            SyncMessage::Commit { ops, .. } => Some(ops.clone()),
            _ => None,
        })
        .expect("the writer uploaded its commit")
}

/// A store that held parts before holds kept their part's data has the
/// older `_jazz_shard_holds`, without its `part` column: it gains the
/// column, so its old hold still stands (with no data) and new holds keep
/// theirs.
#[test]
fn holds_from_before_parts_were_kept_upgrade_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shard.sqlite");
    let now = Rc::new(Cell::new(NOW));
    let db = shard_at(&path, &now);
    insert(&db, "before");
    let served = db.shard().served_through();
    drop(db);
    let old = CommitRef {
        node: [9; 16],
        tx: 1,
    };
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE _jazz_shard_holds (at INTEGER PRIMARY KEY, node BLOB NOT NULL, tx INTEGER NOT NULL, fixed INTEGER, UNIQUE (node, tx));\
             CREATE TABLE _jazz_shard_held_rows (node BLOB NOT NULL, tx INTEGER NOT NULL, tbl TEXT NOT NULL, id BLOB NOT NULL, PRIMARY KEY (tbl, id));",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO _jazz_shard_holds (at, node, tx, fixed) VALUES (?1, ?2, ?3, NULL)",
            rusqlite::params![(served + 1) as i64, old.node.to_vec(), old.tx as i64],
        )
        .unwrap();
    }
    let db = shard_at(&path, &now);
    assert_eq!(
        db.shard().lowest_hold(),
        Some(served + 1),
        "the old hold stands"
    );
    assert_eq!(
        db.shard().part(old).unwrap().as_deref(),
        Some(&b""[..]),
        "with no data"
    );
    let new = CommitRef {
        node: [9; 16],
        tx: 2,
    };
    held_at(&db, new, &[]);
    assert_eq!(
        db.shard().part(new).unwrap().as_deref(),
        Some(&b"the part"[..]),
        "a new hold keeps its part"
    );
}

/// A queued hold released before it was granted stays released across a
/// reopen: the shard forgets its durable record too, so nothing grants it
/// later and blocks its rows for good (INV-SHARD-24).
#[test]
fn a_released_queued_hold_stays_released_across_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shard.sqlite");
    let now = Rc::new(Cell::new(NOW));
    let db = shard_at(&path, &now);
    let row = RowUuid::from_bytes([7; 16]);
    let first = CommitRef {
        node: [9; 16],
        tx: 1,
    };
    let second = CommitRef {
        node: [9; 16],
        tx: 2,
    };
    held_at(&db, first, &[doc_row(row)]);
    assert_eq!(
        db.shard()
            .hold(second, &[doc_row(row)], b"the second part")
            .unwrap(),
        Held::Queued
    );
    db.shard().release(first).unwrap();
    db.shard().release(second).unwrap();
    drop(db);
    let db = shard_at(&path, &now);
    now.set(NOW + HLC_MAX_OFFSET_MS + 1);
    assert!(
        db.shard().take_granted().unwrap().is_empty(),
        "nothing comes back"
    );
    assert!(db.shard().holds().is_empty());
}

/// An abort on the decider stands across a reopen, with no hold left: the
/// fate and the hold's release are written together, and a reopened shard
/// drops any hold whose commit is decided (INV-SHARD-20, INV-SHARD-23).
#[test]
fn an_abort_leaves_no_hold_across_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shard.sqlite");
    let now = Rc::new(Cell::new(NOW));
    let db = shard_at(&path, &now);
    let row = RowUuid::from_bytes([7; 16]);
    let part = CommitRef {
        node: [9; 16],
        tx: 1,
    };
    held_at(&db, part, &[doc_row(row)]);
    assert_eq!(db.shard().abort(part).unwrap(), Resolution::Aborted);
    drop(db);
    let db = shard_at(&path, &now);
    assert!(db.shard().holds().is_empty(), "no hold stands");
    assert_eq!(
        db.shard().hold(part, &[doc_row(row)], b"the part").unwrap(),
        Held::Decided(Resolution::Aborted),
        "a hold of it answers the decision"
    );
    insert(&db, "a later write");
}

/// Holds are granted in the order asked: a hold of a free row that a queued
/// hold waits for queues behind it, rather than jumping ahead.
#[test]
fn a_new_hold_queues_behind_a_queued_one() {
    let (db, _now) = shard(1);
    let row = RowUuid::from_bytes([7; 16]);
    let first = CommitRef {
        node: [9; 16],
        tx: 1,
    };
    let second = CommitRef {
        node: [9; 16],
        tx: 2,
    };
    let third = CommitRef {
        node: [9; 16],
        tx: 3,
    };
    held_at(&db, first, &[doc_row(row)]);
    assert_eq!(
        db.shard().hold(second, &[doc_row(row)], b"second").unwrap(),
        Held::Queued
    );
    db.shard().release(first).unwrap();
    assert_eq!(
        db.shard().hold(third, &[doc_row(row)], b"third").unwrap(),
        Held::Queued,
        "the row is free, but the second hold asked first"
    );
    let granted: Vec<CommitRef> = db
        .shard()
        .take_granted()
        .unwrap()
        .into_iter()
        .map(|(c, _)| c)
        .collect();
    assert_eq!(granted, vec![second], "the second hold first");
    db.shard().release(second).unwrap();
    let granted: Vec<CommitRef> = db
        .shard()
        .take_granted()
        .unwrap()
        .into_iter()
        .map(|(c, _)| c)
        .collect();
    assert_eq!(granted, vec![third], "then the third");
}

/// A shard checks a cross-shard part when it holds it, as its writer's
/// session would commit it, and writes nothing: a part its session may
/// write passes, one it may not is refused (and its hold is never taken,
/// so no fix of it can be refused later).
#[test]
fn a_part_is_checked_as_its_session_without_writing() {
    let (db, _now) = shard(1);
    let (writer, _upstream, sent_up, _sent_down) = writer_of(&db);
    let session = AuthorSubject::for_test_bytes([5; 16]);
    let part = upload(&writer, &sent_up, None);
    db.check_part(
        session,
        None,
        Acting::Own,
        (part.node, part.tx),
        uploaded_ops(&sent_up),
    )
    .expect("a doc anyone may write");
    assert!(titles(&db).is_empty(), "the check wrote nothing");
    assert_eq!(db.shard().resolution(part).unwrap(), None, "nor a fate");
    pump(&db, &writer);
    assert_eq!(titles(&db), vec!["theirs"], "the part itself lands after");

    // A note, then its update: the update needs read permission on it.
    let note = RowUuid::from_bytes([8; 16]);
    block_on(writer.insert(
        "notes",
        BTreeMap::from([("title".to_owned(), Value::String("a note".to_owned()))]),
        InsertOptions {
            row_id: Some(note),
            ..Default::default()
        },
    ))
    .unwrap();
    pump(&db, &writer);
    block_on(writer.update(
        "notes",
        note,
        BTreeMap::from([("title".to_owned(), Value::String("changed".to_owned()))]),
        Default::default(),
    ))
    .unwrap();
    block_on(writer.tick()).unwrap();
    let update = uploaded_ops(&sent_up);
    let error = db
        .check_part(session, None, Acting::Own, ([6; 16], 1), update)
        .expect_err("a session may not update a note it cannot read");
    assert!(error.to_string().contains("read"), "{error}");
}

/// Alice requests a snapshot beyond a follower's last entry. Even with
/// its clock ahead, the follower must leave room for the next log entry.
/// After a restart the host restores the role before accepting requests.
#[test]
fn exact_close_on_a_follower_must_not_outrun_its_leader() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replica.sqlite");
    let now = Rc::new(Cell::new(NOW + 100));
    let replica = shard_at(&path, &now);
    let first = hlc(NOW);
    let cut = hlc(NOW + 10);
    replica.shard().number_at(first).unwrap();
    insert(&replica, "first");
    replica.shard().close_snapshot(first).unwrap();
    assert!(replica.shard().close_snapshot(cut).is_err());
    assert_eq!(newest(&replica), first);
    drop(replica);

    let replica = shard_at(&path, &now);
    replica.shard().follow(first).unwrap();
    assert!(replica.shard().close_snapshot(cut).is_err());
    replica.shard().number_at(first + 1).unwrap();
    insert(&replica, "next");
    assert_eq!(newest(&replica), first + 1);
    replica.shard().follow(cut).unwrap();
    replica.shard().close_snapshot(cut).unwrap();

    replica.shard().lead().unwrap();
    now.set(NOW + 100 + HLC_MAX_OFFSET_MS);
    let tick = hlc(now.get());
    assert!(replica.shard().close_snapshot(tick).is_err());
    replica.shard().close_snapshot(tick - 1).unwrap();
    assert_eq!(newest(&replica), tick - 1);
}

/// A replica applies its leader's log at the leader's positions: a local
/// write, a hold and a fixed position land where the leader numbered them,
/// however far its own clock is off, and an observed position is followed
/// past the replica's offset bound. Taking over, it waits until its clock
/// passes the highest position it applied plus the offset bound.
#[test]
fn a_replica_numbers_at_its_leaders_positions_and_waits_out_the_bound_to_lead() {
    let (leader, leader_now) = shard(1);
    let (replica, replica_now) = shard(2);
    replica_now.set(NOW - 2_000);
    leader_now.set(NOW + 50);
    insert(&leader, "one");
    let one = newest(&leader);
    replica.shard().number_at(one).unwrap();
    insert(&replica, "one");
    assert_eq!(newest(&replica), one, "at the leader's position");
    assert!(
        replica.shard().number_at(one).is_err(),
        "never at or below what it numbered"
    );
    let part = CommitRef {
        node: [7; 16],
        tx: 3,
    };
    let rows = [doc_row(RowUuid::from_bytes([5; 16]))];
    let hold = held_at(&leader, part, &rows);
    replica.shard().number_at(hold).unwrap();
    assert_eq!(held_at(&replica, part, &rows), hold);
    let fixed = hold + 10;
    leader.shard().fix(part, fixed).unwrap();
    replica.shard().follow(fixed).unwrap();
    replica.shard().fix(part, fixed).unwrap();
    assert_eq!(replica.shard().holds(), leader.shard().holds());
    let far = hlc(NOW + 400);
    assert_eq!(leader.shard().observe(far).unwrap(), far);
    replica.shard().follow(far).unwrap();
    assert_eq!(replica.shard().numbered(), leader.shard().numbered());
    replica.shard().release(part).unwrap();
    replica.shard().lead().unwrap();
    assert_eq!(
        replica.shard().waits_out(),
        Some(hlc_ms(far) + HLC_MAX_OFFSET_MS),
        "the highest position it applied, plus the bound"
    );
    replica_now.set(hlc_ms(far) + HLC_MAX_OFFSET_MS + 1);
    assert_eq!(replica.shard().waits_out(), None);
    insert(&replica, "two");
    assert_eq!(newest(&replica), hlc(replica_now.get()), "at its own clock");
}

/// A queued hold is checked again once granted, when it is already held
/// but not yet fixed: the check is a trial and lands nothing, so it runs
/// (INV-SHARD-25) though the part itself waits for its fix (INV-SHARD-27).
#[test]
fn a_granted_part_is_checked_before_it_is_fixed() {
    let (db, _now) = shard(1);
    let (writer, _upstream, sent_up, _sent_down) = writer_of(&db);
    let session = AuthorSubject::for_test_bytes([5; 16]);
    let part = upload(&writer, &sent_up, None);
    held_at(&db, part, &[]);
    db.check_part(
        session,
        None,
        Acting::Own,
        (part.node, part.tx),
        uploaded_ops(&sent_up),
    )
    .expect("a held, unfixed part is checked");
    assert_eq!(
        db.shard().resolution(part).unwrap(),
        None,
        "and nothing landed"
    );
}

/// A follower that takes over as leader and restarts before its wait ends
/// still waits out the offset bound on reopen (INV-SHARD-21).
#[test]
fn a_new_leader_restarted_mid_wait_waits_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replica.sqlite");
    let now = Rc::new(Cell::new(NOW));
    let db = shard_at(&path, &now);
    insert(&db, "applied from its old leader");
    db.shard().lead().unwrap();
    assert!(db.shard().waits_out().is_some(), "the new leader waits");
    drop(db);
    let db = shard_at(&path, &now);
    assert!(
        db.shard().waits_out().is_some(),
        "and waits again after a restart mid-wait"
    );
}

#[test]
fn exact_tx_old_supplied_position_is_refused_for_a_session() {
    let (db, now) = shard(1);
    let cells = |title: &str| BTreeMap::from([("title".to_owned(), Value::String(title.into()))]);
    let row = db
        .insert("docs", cells("old"), Default::default())
        .unwrap()
        .row_uuid();
    let old = newest(&db);
    now.set(NOW + 120_000);
    db.update("docs", row, cells("new"), Default::default())
        .unwrap();
    let open = jazz::tools::OpenTransactionId::new();
    db.begin_serializable_at(open, old).unwrap();
    let query = db.prepare_query(&jazz::query::Query::from("docs")).unwrap();
    let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
    let read = block_on(db.tx_ref(open).all_prepared_at(
        &query,
        false,
        Some(alice),
        jazz::db::ReadTier::LocalFirst,
    ));
    assert!(read.is_err(), "served old history to a session");
}

#[test]
fn a_snapshot_dot_cannot_read_a_commit_above_a_hold() {
    let (db, _) = shard(1);
    let part = CommitRef {
        node: [9; 16],
        tx: 1,
    };
    held_at(&db, part, &[]);
    let (writer, _upstream, sent_up, _) = writer_of(&db);
    let mut snapshot = db.capture_snapshot().unwrap();
    let uploaded = upload(&writer, &sent_up, None);
    snapshot.dots.push(jazz::tx::TxId {
        node: NodeUuid::from_bytes(uploaded.node),
        time: jazz::time::TxTime(uploaded.tx),
    });
    pump(&db, &writer);
    assert!(db.shard().numbered() > newest(&db));
    let query = db.prepare_query(&jazz::query::Query::from("docs")).unwrap();
    let read = || {
        block_on(db.all(
            &query,
            jazz::db::ReadOpts {
                read_view: jazz::protocol::ReadViewSpec {
                    source: jazz::protocol::ReadViewSourceSpec::Snapshot {
                        snapshot: snapshot.clone(),
                    },
                    include_deleted: false,
                },
                ..Default::default()
            },
        ))
    };
    assert!(read().is_err());
    db.shard().release(part).unwrap();
    assert_eq!(read().unwrap().len(), 1);
}

#[test]
fn exact_sync_read_closes_an_idle_shard_before_answering() {
    let (db, now) = shard(1);
    insert(&db, "before");
    now.set(NOW + 20);
    let at = hlc(NOW + 10);
    let inbound = Rc::new(RefCell::new(VecDeque::new()));
    let replies = Rc::new(RefCell::new(VecDeque::new()));
    db.accept_subscriber(
        Box::new(Pipe {
            send: replies.clone(),
            recv: inbound.clone(),
            log: Default::default(),
            features: jazz::wire::FEATURE_EXACT_SNAPSHOTS,
        }),
        AuthorSubject::SYSTEM,
    )
    .unwrap();
    inbound.borrow_mut().push_back(SyncMessage::Read {
        id: 1,
        query: Box::new(jazz::query::Query::from("docs")),
        binding: Default::default(),
        include_deleted: false,
        tier: jazz::db::ReadTier::Remote,
        wait: None,
        view: Box::new(jazz::protocol::ReadViewSourceSpec::Current),
        since: None,
        span: jazz::db::ReadSpan::Once {
            at: Some(at),
            mode: None,
        },
    });
    block_on(db.tick()).unwrap();
    assert_eq!(newest(&db), at);
    assert!(
        replies
            .borrow()
            .iter()
            .any(|m| matches!(m, SyncMessage::Settled { id: 1, .. }))
    );
}
