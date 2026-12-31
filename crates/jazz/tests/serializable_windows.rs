//! Serializable transactions that read a window (`limit`, `offset`, `one`)
//! after staging writes that move rows out of or into it (issue 5521).
//!
//! The app reads through the transaction's overlay of staged writes, but the
//! read is recorded, and re-run at commit by the authority, without it. A
//! staged write that moves a row out of the window promotes the next one into
//! what the app sees; the recorded read must hold that row too, or a
//! concurrent change to it goes unnoticed. The recorded window is widened by
//! the transaction's staged rows of the window's table (from offset
//! `offset - n` when there is one). A window that depends on other rows the
//! transaction wrote cannot be bounded that way and is refused as not
//! supported yet.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use crate::common::duplex_transport;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use duplex_transport::duplex;
use jazz::db::{
    Db, DbConfig, DbIdentity, ReadOpts, ReadTier, RemoteLinkHint, SubscriptionStream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{ArraySubquery, ArraySubqueryRequirement, OrderDirection, Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};
use jazz::tx::DurabilityTier;

use common::{allow_all_policies, compile_schema};

const MAX_TURNS: usize = 200;

fn schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("jobs")
                    .column("queue", ColumnType::Text)
                    .column("status", ColumnType::Text)
                    .column("created", ColumnType::Integer)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("claims")
                    .column("job", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("queues")
                    .column("name", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn open(node: u8, author: AuthorSubject) -> Db {
    block_on(Db::open(DbConfig::new(
        schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )))
    .unwrap()
}

fn author(node: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([node; 16])
}

fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn status(status: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("status".to_owned(), text(status))])
}

/// The job queue: queued jobs, oldest first.
fn queued() -> Query {
    Query::from("jobs")
        .filter(eq(col("status"), lit(text("queued"))))
        .order_by("created", OrderDirection::Asc)
}

fn a() -> RowUuid {
    RowUuid::from_bytes([0xa1; 16])
}
fn b() -> RowUuid {
    RowUuid::from_bytes([0xb1; 16])
}
fn c() -> RowUuid {
    RowUuid::from_bytes([0xc1; 16])
}

const WORKER: u8 = 0xa0;
const ALICE: u8 = 0x60;
const BOB: u8 = 0x61;

/// The authority; alice and bob, clients connected to it directly; and a
/// worker (a replica of the authority) with alice's tab, which commits
/// through the worker as its relay.
struct Net {
    core: Db,
    alice: Db,
    bob: Db,
    worker: Db,
    tab: Db,
}

impl Net {
    fn new() -> Self {
        let core = open(0xc0, AuthorSubject::SYSTEM);
        let alice = open(ALICE, author(ALICE));
        let bob = open(BOB, author(BOB));
        let worker = open(WORKER, author(WORKER));
        let tab = open(WORKER + 1, author(WORKER));
        for (db, node) in [(&alice, ALICE), (&bob, BOB)] {
            let (client_side, server_side) = duplex();
            block_on(db.connect_upstream(client_side));
            core.accept_subscriber(server_side, author(node)).unwrap();
            jazz::db::block_on(db.set_remote_link_hint(RemoteLinkHint::Live));
        }
        let (client_side, server_side) = duplex();
        block_on(worker.connect_upstream(client_side));
        core.accept_subscriber(server_side, author(WORKER)).unwrap();
        jazz::db::block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
        jazz::db::block_on(tab.set_non_durable_client());
        jazz::db::block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
        let (client_side, server_side) = duplex();
        block_on(tab.connect_upstream(client_side));
        worker
            .accept_subscriber(server_side, author(WORKER))
            .unwrap();
        Net {
            core,
            alice,
            bob,
            worker,
            tab,
        }
    }

    fn pump(&self) {
        block_on(self.tab.tick()).unwrap();
        block_on(self.worker.tick()).unwrap();
        block_on(self.alice.tick()).unwrap();
        block_on(self.bob.tick()).unwrap();
        block_on(self.core.tick()).unwrap();
        block_on(self.alice.tick()).unwrap();
        block_on(self.bob.tick()).unwrap();
        block_on(self.worker.tick()).unwrap();
        block_on(self.tab.tick()).unwrap();
    }

    fn drive<T>(&self, future: impl Future<Output = T>) -> T {
        let mut future = pin!(future);
        let mut context = Context::from_waker(Waker::noop());
        for _ in 0..MAX_TURNS {
            if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
                return output;
            }
            self.pump();
        }
        panic!("operation did not complete within {MAX_TURNS} turns");
    }

    /// Seed settled jobs at the authority: `(row, queue, created)`, queued.
    fn seed_jobs(&self, jobs: &[(RowUuid, &str, i32)]) {
        for &(row, queue, created) in jobs {
            let cells = BTreeMap::from([
                ("queue".to_owned(), text(queue)),
                ("status".to_owned(), text("queued")),
                ("created".to_owned(), Value::I32(created)),
            ]);
            jazz::db::block_on(self.core.insert(
                "jobs",
                cells,
                jazz::db::InsertOptions {
                    row_id: Some(row),
                    identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                    ..Default::default()
                },
            ))
            .unwrap();
        }
    }

    fn seed_queues(&self, names: &[(u8, &str)]) {
        for &(byte, name) in names {
            let cells = BTreeMap::from([("name".to_owned(), text(name))]);
            jazz::db::block_on(self.core.insert(
                "queues",
                cells,
                jazz::db::InsertOptions {
                    row_id: Some(RowUuid::from_bytes([byte; 16])),
                    identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                    ..Default::default()
                },
            ))
            .unwrap();
        }
    }

    /// `db` subscribes to every job (as a worker showing the queue would),
    /// so its replica holds them while the stream lives.
    fn hydrate(&self, db: &Db) -> SubscriptionStream {
        let prepared = db.prepare_query(&Query::from("jobs")).unwrap();
        let mut stream =
            block_on(db.subscribe(&prepared, ReadOpts::for_read_tier(ReadTier::Remote))).unwrap();
        for _ in 0..MAX_TURNS {
            if stream.try_next_event().is_some() {
                return stream;
            }
            self.pump();
        }
        panic!("the jobs subscription never opened");
    }

    /// Bob changes `job` and his change settles at the authority.
    fn bob_sets(&self, job: RowUuid, column: &str, to: &str) {
        let _jobs = self.hydrate(&self.bob);
        let cells = BTreeMap::from([(column.to_owned(), text(to))]);
        let write = block_on(self.bob.update("jobs", job, cells, Default::default())).unwrap();
        self.drive(
            self.bob
                .wait_for_transaction(write.mergeable_tx_id(), DurabilityTier::Global),
        )
        .unwrap();
    }

    /// The rows of `query` on `db`, inside transaction `open`.
    fn read(&self, db: &Db, open: OpenTransactionId, query: &Query) -> Vec<RowUuid> {
        let prepared = db.prepare_query(query).unwrap();
        self.drive(db.tx_ref(open).all_prepared(&prepared))
            .unwrap()
            .iter()
            .map(|row| row.row_uuid())
            .collect()
    }

    fn update(&self, db: &Db, open: OpenTransactionId, job: RowUuid, to: &str) {
        self.drive(
            db.tx_ref(open)
                .update("jobs", job, status(to), Default::default()),
        )
        .unwrap();
    }

    fn claim(&self, db: &Db, open: OpenTransactionId, job: RowUuid) {
        let cells = BTreeMap::from([("job".to_owned(), text(&format!("{job:?}")))]);
        self.drive(db.tx_ref(open).insert("claims", cells, Default::default()))
            .unwrap();
    }

    /// Commit `open` on `db` and wait for the authority's verdict.
    fn finish(&self, db: &Db, open: OpenTransactionId) -> Result<(), jazz::db::Error> {
        let receipt = self.drive(db.commit_serializable_handle(open))?;
        self.drive(db.wait_for_transaction(receipt.0, DurabilityTier::Global))
            .map(drop)
    }

    /// The claims the authority holds.
    fn claims(&self) -> usize {
        let prepared = self.core.prepare_query(&Query::from("claims")).unwrap();
        block_on(self.core.all(&prepared, ReadOpts::default()))
            .unwrap()
            .len()
    }
}

/// A conflict, refused at commit (the replica already knew) or by the
/// authority.
fn assert_conflict(outcome: Result<(), jazz::db::Error>) {
    let error = outcome.expect_err("the commit must conflict");
    if error.code == jazz::db::ErrorCode::TransactionConflict {
        return;
    }
    common::assert_serialization_conflict(&error);
}

/// A conflict the authority found when it re-ran the recorded reads: the
/// committing replica never heard of the change.
fn assert_rejected_by_authority(outcome: Result<(), jazz::db::Error>) {
    common::assert_serialization_conflict(&outcome.expect_err("the authority must reject it"));
}

fn seed_abc(net: &Net) {
    net.seed_jobs(&[(a(), "q", 1), (b(), "q", 2), (c(), "q", 3)]);
}

/// The issue's job queue on `db`: take the oldest queued job (A), mark it
/// done, take the next one (B, which only the overlay promotes into the
/// window), and claim it without writing it. `between` runs before the
/// commit.
fn claim_next(net: &Net, db: &Db, between: impl FnOnce()) -> Result<(), jazz::db::Error> {
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    assert_eq!(net.read(db, open, &queued().limit(1)), vec![a()]);
    net.update(db, open, a(), "done");
    assert_eq!(
        net.read(db, open, &queued().limit(1)),
        vec![b()],
        "the overlay promotes B"
    );
    net.claim(db, open, b());
    between();
    net.finish(db, open)
}

/// The issue's repro. Alice's replica holds the queue; she marks A done,
/// takes the next job, B (promoted into `one()` by her staged write), and
/// claims it. Bob claims B before she commits. Before the fix her read was
/// recorded as `[A]`, which still held at the authority, so B was claimed
/// twice; now it is recorded as the first two queued jobs, `[A, B]`.
///
/// ```
/// alice: one(queued) = A ─ A done ─ one(queued) = B ─ claim B ─ commit ──✗
/// bob:                                         B claimed ──► authority
/// ```
#[test]
fn a_change_to_a_row_a_staged_write_promoted_into_a_window_conflicts() {
    let net = Net::new();
    seed_abc(&net);
    let _jobs = net.hydrate(&net.alice);
    assert_conflict(claim_next(&net, &net.alice, || {
        net.bob_sets(b(), "status", "claimed")
    }));
    assert_eq!(net.claims(), 0, "B is not claimed twice");
}

/// The same from alice's tab, through its worker. The tab's replica holds
/// only what its reads hydrated, so it does not hear of bob's change: the
/// tab records the widened read, the relay forwards it unchanged, and the
/// authority's re-run of it rejects the claim.
///
/// ```
/// tab ──claim B (read [A, B])──► worker ──► authority ──✗
/// bob ──B claimed──────────────────────────► authority
/// ```
#[test]
fn a_relayed_change_to_a_promoted_row_conflicts() {
    let net = Net::new();
    seed_abc(&net);
    assert_rejected_by_authority(claim_next(&net, &net.tab, || {
        net.bob_sets(b(), "status", "claimed")
    }));
    assert_eq!(net.claims(), 0, "B is not claimed twice");
}

/// A replica that holds only what alice's reads asked for: a windowed read
/// after a staged write hydrates its widened window, so the overlay can
/// promote B at all (before the fix the replica held only A, and alice's
/// second read found no queued job). Alice's replica never hears of bob's
/// change; the authority, re-running her widened read, rejects the claim.
#[test]
fn a_windowed_read_hydrates_the_rows_a_staged_write_can_promote() {
    let net = Net::new();
    seed_abc(&net);
    assert_rejected_by_authority(claim_next(&net, &net.alice, || {
        net.bob_sets(b(), "status", "claimed")
    }));
    assert_eq!(net.claims(), 0, "B is not claimed twice");
}

/// Alice has fetched only A. In her mergeable transaction the server
/// supplies B after she marks A done, then C after she deletes B.
#[test]
fn a_mergeable_remote_read_fetches_the_next_queued_job() {
    let net = Net::new();
    seed_abc(&net);
    let db = &net.alice;
    let open = OpenTransactionId::new();
    block_on(db.begin_mergeable(open)).unwrap();
    let tx = db.tx_ref(open);
    let first = db.prepare_query(&queued().limit(1)).unwrap();
    let next_job = || {
        net.drive(tx.all_prepared_at(&first, false, None, ReadTier::Remote))
            .unwrap()
            .iter()
            .map(|row| row.row_uuid())
            .collect::<Vec<_>>()
    };
    assert_eq!(next_job(), vec![a()]);
    net.update(db, open, a(), "done");
    assert_eq!(next_job(), vec![b()]);
    net.drive(tx.delete("jobs", b(), Default::default()))
        .unwrap();
    assert_eq!(next_job(), vec![c()]);
}

/// Alice moves A to the back of the queue. The second page now needs C,
/// which the server would normally leave out of the first two jobs.
#[test]
fn a_mergeable_remote_page_accounts_for_a_staged_sort_change() {
    let net = Net::new();
    seed_abc(&net);
    let db = &net.alice;
    let open = OpenTransactionId::new();
    block_on(db.begin_mergeable(open)).unwrap();
    let tx = db.tx_ref(open);
    let page = db.prepare_query(&queued().offset(1).limit(1)).unwrap();
    let second_job = || {
        let rows = net
            .drive(tx.all_prepared_at(&page, false, None, ReadTier::Remote))
            .unwrap();
        assert_eq!(rows.len(), 1);
        rows[0].row_uuid()
    };
    assert_eq!(second_job(), b());
    let later = BTreeMap::from([("created".to_owned(), Value::I32(4))]);
    net.drive(tx.update("jobs", a(), later, Default::default()))
        .unwrap();
    assert_eq!(second_job(), c());
}

/// Alice's tab reads the first job whose queue exists. Staging another
/// queue in a mergeable transaction must still let her read that job
/// from the worker, even though the policy depends on the queues table.
#[test]
fn a_mergeable_window_still_reads_after_a_write_to_a_policy_table() {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("queues")
                    .column("name", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("jobs")
                    .column("queue", ColumnType::Text)
                    .policies(common::allow_all_writes().with_select(common::exists(
                        "queues",
                        vec![common::outer_eq("name", "queue")],
                    ))),
            )
            .build(),
    );
    let alice = author(ALICE);
    let db = |node| {
        block_on(Db::open(DbConfig::new(
            schema.clone(),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author: alice,
            },
        )))
        .unwrap()
    };
    let worker = db(WORKER);
    let tab = db(ALICE);
    let name = |name: &str| BTreeMap::from([("name".to_owned(), text(name))]);
    block_on(worker.insert("queues", name("q"), Default::default())).unwrap();
    let job = block_on(worker.insert(
        "jobs",
        BTreeMap::from([("queue".to_owned(), text("q"))]),
        Default::default(),
    ))
    .unwrap();
    block_on(tab.set_non_durable_client());
    let (up, down) = duplex();
    block_on(tab.connect_upstream(up));
    worker.accept_subscriber(down, alice).unwrap();

    let open = OpenTransactionId::new();
    block_on(tab.begin_mergeable(open)).unwrap();
    let tx = tab.tx_ref(open);
    block_on(tx.insert("queues", name("other"), Default::default())).unwrap();
    let first = tab.prepare_query(&Query::from("jobs").limit(1)).unwrap();
    let mut read = pin!(tx.all_prepared_at(&first, false, Some(alice), ReadTier::LocalFirst));
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..MAX_TURNS {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            let rows = result.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].row_uuid(), job.row_uuid());
            return;
        }
        block_on(tab.tick()).unwrap();
        block_on(worker.tick()).unwrap();
    }
    panic!("the worker did not answer the limited read");
}

fn remote_page(
    net: &Net,
    open: OpenTransactionId,
    query: &Query,
    include_deleted: bool,
) -> Vec<RowUuid> {
    let db = &net.alice;
    let prepared = db.prepare_query(query).unwrap();
    net.drive(
        db.tx_ref(open)
            .all_prepared_at(&prepared, include_deleted, None, ReadTier::Remote),
    )
    .unwrap()
    .iter()
    .map(|row| row.row_uuid())
    .collect()
}

fn assert_no_local_jobs(db: &Db) {
    let jobs = db.prepare_query(&queued()).unwrap();
    let local = ReadOpts::for_read_tier(ReadTier::LocalOnly);
    assert!(block_on(db.all(&jobs, local)).unwrap().is_empty());
}

/// Alice's staged claim has no bearing on the history of job A.
#[test]
fn a_mergeable_limit_on_history_still_reads_the_stored_version() {
    let net = Net::new();
    seed_abc(&net);
    let db = &net.alice;
    let open = OpenTransactionId::new();
    block_on(db.begin_mergeable(open)).unwrap();
    net.claim(db, open, a());
    let history = Query::from("history.jobs")
        .filter(eq(col("id"), lit(Value::Uuid(a().0))))
        .limit(1);
    assert_eq!(remote_page(&net, open, &history, false).len(), 1);
}

/// Alice includes deleted queues and orders by deletion time. Her staged
/// claim must not make the required jobs relation lose that read option.
#[test]
fn a_mergeable_limited_relation_can_order_by_deletion_time() {
    let net = Net::new();
    seed_abc(&net);
    net.seed_queues(&[(1, "q")]);
    let db = &net.alice;
    let open = OpenTransactionId::new();
    block_on(db.begin_mergeable(open)).unwrap();
    net.claim(db, open, a());
    let busy = Query::from("queues")
        .array_subquery(
            ArraySubquery::new("open", "jobs", "queue", "name")
                .requirement(ArraySubqueryRequirement::AtLeastOne),
        )
        .order_by("$deletedAt", OrderDirection::Desc)
        .limit(1);
    assert_eq!(
        remote_page(&net, open, &busy, true),
        vec![RowUuid::from_bytes([1; 16])]
    );
}

fn stage_older_job(net: &Net) -> OpenTransactionId {
    let db = &net.alice;
    let open = OpenTransactionId::new();
    block_on(db.begin_mergeable(open)).unwrap();
    let cells = BTreeMap::from([
        ("queue".to_owned(), text("q")),
        ("status".to_owned(), text("queued")),
        ("created".to_owned(), Value::I32(0)),
    ]);
    net.drive(db.tx_ref(open).insert("jobs", cells, Default::default()))
        .unwrap();
    open
}

/// Alice's staged insert pushes B onto the page. The original prefix
/// just fits in a usize, so asking the server for another row would overflow.
#[test]
fn a_mergeable_page_keeps_the_original_prefix_when_it_cannot_grow() {
    let net = Net::new();
    seed_abc(&net);
    let open = stage_older_job(&net);
    let page = queued().offset(2).limit(usize::MAX - 2);
    assert_eq!(remote_page(&net, open, &page, false), vec![b(), c()]);
}

/// Alice's zero limit fetches no jobs from the authority even after an insert.
#[test]
fn a_mergeable_zero_limit_leaves_the_replica_cold() {
    let net = Net::new();
    seed_abc(&net);
    let open = stage_older_job(&net);
    assert!(remote_page(&net, open, &queued().limit(0), false).is_empty());
    assert_no_local_jobs(&net.alice);
}

/// Alice deletes the first queue. Fetching a second parent would bring
/// all its jobs to her device even though she asked for just one per queue.
#[test]
fn a_mergeable_parent_window_does_not_fetch_the_next_queues_children() {
    let net = Net::new();
    net.seed_queues(&[(1, "empty"), (2, "q")]);
    seed_abc(&net);
    let db = &net.alice;
    let open = OpenTransactionId::new();
    block_on(db.begin_mergeable(open)).unwrap();
    let tx = db.tx_ref(open);
    let queues = Query::from("queues")
        .order_by("name", OrderDirection::Asc)
        .limit(1)
        .array_subquery(
            ArraySubquery::new("next", "jobs", "queue", "name")
                .order_by("created", OrderDirection::Asc)
                .limit(1),
        );
    let empty = RowUuid::from_bytes([1; 16]);
    assert_eq!(remote_page(&net, open, &queues, false), vec![empty]);
    net.drive(tx.delete("queues", empty, Default::default()))
        .unwrap();
    remote_page(&net, open, &queues, false);
    assert_no_local_jobs(db);
}

/// Without a concurrent change the widened read still holds at the
/// authority: alice's claim commits, directly and from her tab, whether
/// her replica held the queue or hydrated only what she read.
#[test]
fn a_promoted_window_commits_when_nothing_changed() {
    for tab in [false, true] {
        for hydrated in [false, true] {
            let net = Net::new();
            seed_abc(&net);
            let db = if tab { &net.tab } else { &net.alice };
            let _jobs = hydrated.then(|| net.hydrate(db));
            claim_next(&net, db, || {}).expect("the claim commits");
            assert_eq!(net.claims(), 1, "tab: {tab}, hydrated: {hydrated}");
        }
    }
}

/// The widening is bounded by alice's staged rows of the window's table:
/// bob's change to C, past `limit + 1` in the queue, does not conflict.
#[test]
fn a_change_past_the_widened_window_commits() {
    let net = Net::new();
    seed_abc(&net);
    let _jobs = net.hydrate(&net.alice);
    claim_next(&net, &net.alice, || net.bob_sets(c(), "status", "claimed"))
        .expect("C is outside every recorded window");
    assert_eq!(net.claims(), 1);
}

/// A staged insert ahead of an offset window pushes a row in from before
/// it: alice's second page (`offset 1, limit 1`) shows A once she queues an
/// older job. Her read is recorded from offset 0, so bob moving A to
/// another queue (A stays queued, so the authority's second page is still
/// B) conflicts. Widening only the limit, to `offset 1, limit 2` = `[B, C]`,
/// would miss it.
///
/// ```
/// stored:  A B C        alice's overlay:  Z A B C      page 2: A
/// recorded: offset 0, limit 3 = [A, B, C]
/// ```
#[test]
fn an_offset_window_records_rows_pushed_in_from_before_it() {
    let net = Net::new();
    seed_abc(&net);
    let _jobs = net.hydrate(&net.alice);
    let db = &net.alice;
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    let cells = BTreeMap::from([
        ("queue".to_owned(), text("q")),
        ("status".to_owned(), text("queued")),
        ("created".to_owned(), Value::I32(0)),
    ]);
    net.drive(db.tx_ref(open).insert("jobs", cells, Default::default()))
        .unwrap();
    assert_eq!(
        net.read(db, open, &queued().offset(1).limit(1)),
        vec![a()],
        "the staged job ahead of A shifts A into the window"
    );
    net.claim(db, open, a());
    net.bob_sets(a(), "queue", "elsewhere");
    assert_conflict(net.finish(db, open));
    assert_eq!(net.claims(), 0);
}

/// A relation's window widens the same way, per parent: the queue's next
/// job is promoted by alice's staged write, and bob's change to it
/// conflicts.
#[test]
fn a_change_to_a_row_promoted_into_a_relation_window_conflicts() {
    let net = Net::new();
    seed_abc(&net);
    net.seed_queues(&[(0x01, "q")]);
    let _jobs = net.hydrate(&net.alice);
    let next = Query::from("queues").array_subquery(
        ArraySubquery::new("next", "jobs", "queue", "name")
            .filter(eq(col("status"), lit(text("queued"))))
            .order_by("created", OrderDirection::Asc)
            .limit(1),
    );
    let db = &net.alice;
    let next_job = |open| {
        let prepared = db.prepare_query(&next).unwrap();
        let rows = net.drive(db.tx_ref(open).all_prepared(&prepared)).unwrap();
        assert_eq!(rows.len(), 1);
        format!("{:?}", rows[0])
    };
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    let first = next_job(open);
    net.update(db, open, a(), "done");
    let second = next_job(open);
    assert_ne!(first, second, "the overlay promotes B into the relation");
    net.claim(db, open, b());
    net.bob_sets(b(), "status", "claimed");
    assert_conflict(net.finish(db, open));
    assert_eq!(net.claims(), 0);
}

/// A window whose membership depends on other rows: a queue is listed only
/// while it has a queued job. One staged write (A done) can drop any number
/// of queues, so no count of staged rows bounds what the overlay promotes,
/// and recording every busy queue would cost the whole table. Alice's read
/// is refused as not supported yet. A write to a table the window does not
/// depend on (a claim) leaves it readable.
#[test]
fn a_window_admitted_by_rows_the_transaction_wrote_is_not_supported_yet() {
    let net = Net::new();
    net.seed_jobs(&[(a(), "a", 1), (b(), "b", 2)]);
    net.seed_queues(&[(0x01, "a"), (0x02, "b")]);
    let _jobs = net.hydrate(&net.alice);
    let busy = Query::from("queues")
        .array_subquery(
            ArraySubquery::new("open", "jobs", "queue", "name")
                .filter(eq(col("status"), lit(text("queued"))))
                .requirement(ArraySubqueryRequirement::AtLeastOne),
        )
        .order_by("name", OrderDirection::Asc)
        .limit(1);
    let db = &net.alice;
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    let queue_a = vec![RowUuid::from_bytes([0x01; 16])];
    assert_eq!(net.read(db, open, &busy), queue_a);
    net.claim(db, open, a());
    assert_eq!(
        net.read(db, open, &busy),
        queue_a,
        "claims do not decide it"
    );
    net.update(db, open, a(), "done");
    let prepared = db.prepare_query(&busy).unwrap();
    let error = net
        .drive(db.tx_ref(open).all_prepared(&prepared))
        .expect_err("the read is refused");
    assert_eq!(error.code, jazz::db::ErrorCode::Query, "{error}");
    assert!(
        error.message.contains("`queues`")
            && error.message.contains("`jobs`")
            && error
                .message
                .contains("not supported in serializable transactions yet"),
        "{error}"
    );
}
