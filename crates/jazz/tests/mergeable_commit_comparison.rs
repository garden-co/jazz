//! A mergeable commit either keeps the writes its staging applied or, when
//! something else used the store since, applies them again. Nobody can tell
//! which: random histories run once each way, from fixed seeds, and everything
//! an app sees of the two is compared (results and errors of every call, rows
//! with their stamps, history, subscriptions, and all of it again on the other
//! end of a sync and after a reopen).
//!
//! `mergeable_commit_overlay` holds the cases by name; this looks for
//! combinations nobody thought of.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::Path;
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, ExactWriteTarget, FileOptions, InsertOptions,
    ReadOpts, RestoreOptions, SubscriptionEvent, SubscriptionStream, UpdateOptions, UpsertOptions,
    WriteIdentity, WriteTarget, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase};
use jazz::query::{Query, col, in_list, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnMergeStrategy, ColumnType, OpenTransactionId, PolicyExpr, SchemaBuilder, TableName,
    TablePolicies, TableSchemaBuilder,
};
use jazz_types::legacy_test_future::ResultFutureExt;

use crate::common::{
    allow_all_policies, compile_schema, duplex_transport::duplex, exists, outer_eq, session_eq,
};

/// Every table and its app columns. Between them they take each route a
/// commit's checks and storage have.
const TABLES: [(&str, &[&str]); 8] = [
    // Anyone writes; what the next three's policies look for.
    ("boards", &["state"]),
    // Needs an open board.
    ("members", &["board_id"]),
    // Needs a board its own transaction inserted.
    ("founders", &["board_id"]),
    // Needs a parent that exists, itself not included.
    ("nodes", &["parent_id"]),
    // Keeps no history of a deleted row.
    ("cursors", &["at"]),
    // On branches, with a merged text and a long one.
    ("docs", &["branch_id", "notes", "body"]),
    // Written by its owner.
    ("owned", &["owner", "size"]),
    // A counter.
    ("stats", &["count"]),
];

const BOARDS: usize = 0;
const MEMBERS: usize = 1;
const FOUNDERS: usize = 2;
const NODES: usize = 3;
const CURSORS: usize = 4;
const DOCS: usize = 5;
const OWNED: usize = 6;
const STATS: usize = 7;

fn schema() -> JazzSchema {
    let owner = || session_eq("owner", &["identity", "subject"]);
    let on_board = |condition| {
        TablePolicies::new()
            .with_select(PolicyExpr::True)
            .with_insert(exists(
                "boards",
                vec![outer_eq("id", "board_id"), condition],
            ))
            .with_delete(PolicyExpr::True)
    };
    let under_parent = || exists("nodes", vec![outer_eq("id", "parent_id")]);
    let mut schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("boards")
                .column("state", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("members")
                .fk_column("board_id", "boards")
                .policies(on_board(PolicyExpr::eq_literal("state", "open".into()))),
        )
        .table(
            TableSchemaBuilder::new("founders")
                .fk_column("board_id", "boards")
                .policies(on_board(PolicyExpr::InsertedByThisTransaction)),
        )
        .table(
            TableSchemaBuilder::new("nodes")
                .fk_column("parent_id", "nodes")
                .policies(
                    TablePolicies::new()
                        .with_select(PolicyExpr::True)
                        .with_insert(under_parent())
                        .with_update(Some(PolicyExpr::True), under_parent())
                        .with_delete(PolicyExpr::True),
                ),
        )
        .table(
            TableSchemaBuilder::new("cursors")
                .column("at", ColumnType::Text)
                .policies(allow_all_policies())
                .latest_only(),
        )
        .table(
            TableSchemaBuilder::new("docs")
                .column("branch_id", ColumnType::Uuid)
                .column("notes", ColumnType::Text)
                .column("body", ColumnType::Text)
                .branch_by("branch_id")
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("owned")
                .column("owner", ColumnType::Text)
                .column("size", ColumnType::Integer)
                .policies(
                    TablePolicies::new()
                        .with_select(PolicyExpr::True)
                        .with_insert(owner())
                        .with_update(Some(owner()), PolicyExpr::True)
                        .with_delete(owner()),
                ),
        )
        .table(
            TableSchemaBuilder::new("stats")
                .column("count", ColumnType::BigInt)
                .policies(allow_all_policies()),
        )
        .build();
    let mut merge = |table: &str, column: &str, strategy| {
        let table = schema.get_mut(&TableName::new(table)).unwrap();
        let mut columns = table.columns.columns.iter_mut();
        columns.find(|c| c.name == column).unwrap().merge_strategy = Some(strategy);
    };
    merge("docs", "notes", ColumnMergeStrategy::Markdown);
    merge("stats", "count", ColumnMergeStrategy::Counter);
    compile_schema(&schema)
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }

    /// True `percent` times of a hundred.
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[self.below(from.len() as u64) as usize]
    }
}

/// The two sessions: 0 is alice, 1 is bob.
fn author(session: u64) -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x61 + session as u8; 16])
}

fn row(table: usize, n: u64) -> RowUuid {
    let mut bytes = [7; 16];
    bytes[..2].copy_from_slice(&[table as u8 + 1, n as u8 + 1]);
    bytes[6] = 0x47;
    bytes[8] = 0x87;
    RowUuid::from_bytes(bytes)
}

fn id_of(row: RowUuid) -> Value {
    Value::Uuid(uuid::Uuid::from_bytes(*row.as_bytes()))
}

fn text(text: impl Into<String>) -> Value {
    Value::String(text.into())
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    Insert,
    Update,
    Upsert,
    Delete,
    Restore,
}

/// A branch of `docs`: the one written, and the one it shows where it has no
/// version of its own.
#[derive(Clone, Copy, Debug)]
struct Branch {
    head: u8,
    base: Option<u8>,
}

#[derive(Clone, Debug)]
struct Write {
    kind: Kind,
    table: usize,
    row: RowUuid,
    cells: Vec<(&'static str, Value)>,
    by: WriteIdentity,
    branch: Option<Branch>,
    /// An explicit `$updatedAt`, as a backfill sets.
    updated_at: Option<u64>,
}

impl Write {
    fn new(
        kind: Kind,
        (table, n): (usize, u64),
        cells: &[(&'static str, Value)],
        by: &WriteIdentity,
    ) -> Self {
        Self {
            kind,
            table,
            row: row(table, n),
            cells: cells.to_vec(),
            by: by.clone(),
            branch: None,
            updated_at: None,
        }
    }
}

fn selector(branch: u8) -> BranchSelector {
    BranchSelector::new([(
        "branch_id",
        Value::Uuid(uuid::Uuid::from_bytes([branch; 16])),
    )])
}

/// Make `write` on `$on`, a `Db` or an open transaction (`TxRef`), which take
/// the same calls. A macro, as the two share no trait.
macro_rules! make {
    ($on:expr, $write:expr) => {{
        let write: &Write = $write;
        let (table, row) = (TABLES[write.table].0, write.row);
        let (identity, updated_at_ms) = (write.by.clone(), write.updated_at);
        let mut cells: BTreeMap<String, Value> = write
            .cells
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect();
        let exact = match write.branch {
            None => ExactWriteTarget::Root,
            Some(Branch { head, .. }) => ExactWriteTarget::Branch(selector(head)),
        };
        let target = match write.branch {
            None => WriteTarget::Root,
            Some(Branch { head, base }) => WriteTarget::BranchView {
                head: selector(head),
                base: base.map(|base| BranchViewBase::Current(selector(base))),
            },
        };
        match write.kind {
            Kind::Insert => {
                if let Some(Branch { head, .. }) = write.branch {
                    let id = Value::Uuid(uuid::Uuid::from_bytes([head; 16]));
                    cells.insert("branch_id".to_owned(), id);
                }
                let options = InsertOptions {
                    row_id: Some(row),
                    identity,
                    target: exact,
                    updated_at_ms,
                    ..InsertOptions::default()
                };
                block_on($on.insert(table, cells, options)).map(|_| ())
            }
            Kind::Update => {
                let options = UpdateOptions {
                    identity,
                    target,
                    updated_at_ms,
                };
                block_on($on.update(table, row, cells, options)).map(|_| ())
            }
            Kind::Upsert => {
                let options = UpsertOptions {
                    identity,
                    target,
                    updated_at_ms,
                };
                block_on($on.upsert(table, row, cells, options)).map(|_| ())
            }
            Kind::Delete => {
                let options = DeleteOptions {
                    identity,
                    target,
                    updated_at_ms,
                };
                block_on($on.delete(table, row, options)).map(|_| ())
            }
            Kind::Restore => {
                let options = RestoreOptions {
                    identity,
                    target: exact,
                    updated_at_ms,
                };
                block_on($on.restore(table, row, None, options)).map(|_| ())
            }
        }
        .map_err(|error| error.to_string())
    }};
}

const START_MS: u64 = 1_800_000_000_000;

/// Any write to any of a few rows, so that writes meet: some hold, some are
/// refused as they are staged, some at the commit.
fn any_write(rng: &mut Rng, by: &WriteIdentity, session: u64) -> Write {
    let table = rng.pick(&[
        BOARDS, BOARDS, MEMBERS, MEMBERS, MEMBERS, FOUNDERS, FOUNDERS, NODES, NODES, NODES,
        CURSORS, DOCS, DOCS, OWNED, STATS,
    ]);
    let n = rng.below(4);
    let kind = match rng.below(100) {
        0..=49 => Kind::Insert,
        50..=69 => Kind::Update,
        70..=79 => Kind::Upsert,
        80..=94 => Kind::Delete,
        _ => Kind::Restore,
    };
    let cells = match table {
        BOARDS => vec![("state", text(rng.pick(&["open", "open", "closed"])))],
        MEMBERS | FOUNDERS => vec![("board_id", id_of(row(BOARDS, rng.below(4))))],
        NODES => vec![("parent_id", id_of(row(NODES, rng.below(4))))],
        CURSORS => vec![("at", text(format!("{}", rng.below(99))))],
        DOCS => {
            // Now and then too long to be stored in its row.
            let times = if rng.chance(12) { 9_000 } else { 3 };
            let notes = format!("line {}\nline {}\n", rng.below(9), rng.below(9));
            let body = format!("{}-", rng.below(1_000)).repeat(times);
            vec![("notes", text(notes)), ("body", text(body))]
        }
        OWNED => {
            let owner = if rng.chance(80) { session } else { 1 - session };
            let owner = author(owner).principal_parts().1;
            vec![
                ("owner", text(owner)),
                ("size", Value::I32(rng.below(50) as i32)),
            ]
        }
        _ => vec![("count", Value::I64(rng.below(20) as i64))],
    };
    let mut write = Write::new(kind, (table, n), &cells, by);
    if table == DOCS {
        write.branch = Some(rng.pick(&[
            Branch {
                head: 1,
                base: None,
            },
            Branch {
                head: 2,
                base: Some(1),
            },
        ]));
    }
    write.updated_at = rng.chance(8).then(|| START_MS - 5_000 + rng.below(4_000));
    write
}

/// Writes whose checks hold as each is staged and may not at the commit: the
/// evidence is changed or deleted again, or two rows hold each other up. `n`
/// numbers rows nothing else uses.
fn evidence_that_changes(rng: &mut Rng, by: &WriteIdentity, n: u64) -> Vec<Write> {
    let database = &WriteIdentity::Database;
    let (board, first, second) = ((BOARDS, n), (NODES, n), (NODES, n + 40));
    let open = [("state", text("open"))];
    let closed = [("state", text("closed"))];
    let on_board = [("board_id", id_of(row(BOARDS, n)))];
    let under = |(table, n)| [("parent_id", id_of(row(table, n)))];
    match rng.below(5) {
        0 => vec![
            Write::new(Kind::Insert, board, &open, by),
            Write::new(Kind::Insert, (MEMBERS, n), &on_board, by),
            Write::new(Kind::Delete, board, &[], database),
        ],
        1 => vec![
            Write::new(Kind::Insert, board, &open, database),
            Write::new(Kind::Insert, (MEMBERS, n), &on_board, by),
            Write::new(Kind::Update, board, &closed, by),
        ],
        2 => vec![
            Write::new(Kind::Insert, board, &open, by),
            Write::new(Kind::Insert, (FOUNDERS, n), &on_board, by),
        ],
        3 => vec![
            Write::new(Kind::Insert, first, &under((NODES, 0)), by),
            Write::new(Kind::Insert, second, &under(first), by),
            Write::new(Kind::Update, first, &under(second), by),
        ],
        _ => vec![
            Write::new(Kind::Insert, (CURSORS, n), &[("at", text("x"))], by),
            Write::new(Kind::Delete, (CURSORS, n), &[], by),
            Write::new(Kind::Upsert, (CURSORS, n), &[("at", text("y"))], by),
        ],
    }
}

/// The rows `query` finds, sorted.
fn read(db: &Db, query: &Query, view: ReadOpts) -> Vec<String> {
    let prepared = db.prepare_query(query).unwrap();
    let mut rows: Vec<String> = block_on(db.all(&prepared, view))
        .unwrap()
        .iter()
        .map(|row| format!("{:?} {:?}", row.row_uuid(), row.cells().collect::<Vec<_>>()))
        .collect();
    rows.sort();
    rows
}

/// How `table` is read: `docs` on its second branch, which shows the first
/// where it has no version of its own.
fn view(table: usize) -> ReadOpts {
    let opts = ReadOpts::default();
    if table == DOCS {
        opts.branch_view(selector(2), Some(BranchViewBase::Current(selector(1))))
    } else {
        opts
    }
}

/// `table`'s rows with who wrote them and when.
fn rows(db: &Db, table: usize) -> Vec<String> {
    let (name, columns) = TABLES[table];
    let stamps = [
        "$createdAt",
        "$updatedAt",
        "$createdBy.identity.subject",
        "$updatedBy.identity.subject",
    ];
    let query = Query::from(name).select(columns.iter().copied().chain(stamps));
    read(db, &query, view(table))
}

/// Every version of `table`'s rows, with when the core accepted it.
fn history(db: &Db, table: usize) -> Vec<String> {
    let (name, columns) = TABLES[table];
    let ids = (0..80)
        .map(|n| lit(id_of(row(table, n))))
        .collect::<Vec<_>>();
    let query = Query::from(&format!("history.{name}"))
        .filter(in_list(col("id"), ids))
        .select(columns.iter().copied().chain(["$acceptedAt", "$updatedAt"]));
    if table != DOCS {
        return read(db, &query, ReadOpts::default());
    }
    let on = |branch| ReadOpts::default().branch_view(selector(branch), None);
    [read(db, &query, on(1)), read(db, &query, on(2))].concat()
}

fn subscribe(db: &Db) -> Vec<SubscriptionStream> {
    TABLES
        .iter()
        .enumerate()
        .map(|(table, (name, _))| {
            let prepared = db.prepare_query(&Query::from(*name)).unwrap();
            block_on(db.subscribe(&prepared, view(table))).unwrap()
        })
        .collect()
}

/// What `streams` were told since they were last asked.
fn told(streams: &mut [SubscriptionStream]) -> Vec<String> {
    let mut told = Vec::new();
    for stream in streams {
        while let Some(event) = stream.try_next_event() {
            let SubscriptionEvent::Delta {
                reset,
                added,
                updated,
                removed,
                ..
            } = event
            else {
                told.push(format!("{event:?}"));
                continue;
            };
            let mut changes: Vec<String> = (added.iter().map(|row| ("+", row)))
                .chain(updated.iter().map(|row| ("~", row)))
                .map(|(what, row)| {
                    let cells = row.row.cells().collect::<Vec<_>>();
                    format!("{what}{:?} {cells:?}", row.row.row_uuid())
                })
                .chain(removed.iter().map(|row| format!("-{row:?}")))
                .collect();
            changes.sort();
            told.push(format!("reset {reset}: {changes:?}"));
        }
    }
    told
}

/// Which end of the sync the transactions commit on.
#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    Core,
    Replica,
}

/// What an app saw of one history, and how its transactions committed.
#[derive(Default)]
struct Seen {
    lines: Vec<String>,
    commits: usize,
    refused: usize,
    /// Commits that applied their writes again.
    replayed: usize,
}

fn open(path: &Path, end: End, clock: &Rc<Cell<u64>>) -> Db {
    let node = match end {
        End::Core => 0xee,
        End::Replica => 0x0a,
    };
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author: AuthorSubject::SYSTEM,
    };
    let read = clock.clone();
    let config = DbConfig::new(schema(), identity).with_clock(move || read.get());
    let db = block_on(Db::open_at(config, path, FileOptions::default())).unwrap();
    if end == End::Core {
        block_on(db.set_authority()).unwrap();
    }
    db
}

/// Run the history of `seed` with its transactions on `end`. With `replay`,
/// something reads the store right before each commit, so every commit
/// applies its writes again.
fn run(seed: u64, end: End, replay: bool) -> Seen {
    let rng = &mut Rng(seed);
    let mut seen = Seen::default();
    let dir = tempfile::tempdir().unwrap();
    let clock = Rc::new(Cell::new(START_MS));
    let path = |end| dir.path().join(format!("{end:?}.sqlite"));
    let core = open(&path(End::Core), End::Core, &clock);
    let replica = open(&path(End::Replica), End::Replica, &clock);
    let (up, down) = duplex();
    let upstream = block_on(replica.connect_upstream(up));
    core.accept_subscriber(down, AuthorSubject::SYSTEM).unwrap();
    let (db, peer) = match end {
        End::Core => (&core, &replica),
        End::Replica => (&replica, &core),
    };
    let set_clock = |ms: u64| {
        clock.set(ms);
        core.set_clock_for_test(Some(ms as i64));
        replica.set_clock_for_test(Some(ms as i64));
    };
    let sync = || {
        for _ in 0..4 {
            block_on(replica.tick()).unwrap();
            block_on(core.tick()).unwrap();
        }
    };
    set_clock(START_MS);
    let mut streams = [subscribe(db), subscribe(peer)];
    // The node everything else hangs under.
    let itself = [("parent_id", id_of(row(NODES, 0)))];
    let root = Write::new(Kind::Insert, (NODES, 0), &itself, &WriteIdentity::Database);
    make!(core, &root).unwrap();
    sync();

    for tx in 0..12 {
        // The clock stands still while a transaction is open: the two ways to
        // commit then stamp the same time.
        set_clock(clock.get() + 1_000 + rng.below(500));
        let session = rng.below(2);
        // A replica's own writes are the database's; the core also takes a
        // session's, checked by its policies.
        let by = |rng: &mut Rng| match (end, rng.below(100)) {
            (End::Core, 0..=69) => WriteIdentity::session(author(session), Default::default()),
            (End::Core, 70..=79) => WriteIdentity::Attribution(author(session)),
            _ => WriteIdentity::Database,
        };
        if rng.chance(15) {
            let identity = by(rng);
            let write = any_write(rng, &identity, session);
            let done = make!(db, &write);
            seen.lines
                .push(format!("{tx} on its own {write:?}: {done:?}"));
        }

        let open = OpenTransactionId::new();
        block_on(db.begin_mergeable(open)).unwrap();
        let mut writes = Vec::new();
        for _ in 0..1 + rng.below(6) {
            let identity = by(rng);
            writes.push(any_write(rng, &identity, session));
        }
        if rng.chance(45) {
            let identity = by(rng);
            writes.extend(evidence_that_changes(rng, &identity, 20 + tx));
        }
        for write in &writes {
            if rng.chance(8) {
                let (name, _) = TABLES[write.table];
                let prepared = db.prepare_query(&Query::from(name)).unwrap();
                let read = block_on(db.tx_ref(open).all_prepared(&prepared)).unwrap();
                seen.lines.push(format!("{tx} sees {} {name}", read.len()));
            }
            let staged = make!(db.tx_ref(open), write);
            seen.lines.push(format!("{tx} {write:?}: {staged:?}"));
        }
        if rng.chance(8) {
            db.abandon_transaction_handle(open).unwrap();
        } else {
            if replay {
                rows(db, BOARDS);
            }
            let before = db.commit_replays_for_test();
            let done = block_on(db.commit_mergeable_handle(open));
            seen.commits += 1;
            seen.refused += usize::from(done.is_err());
            seen.replayed += usize::from(db.commit_replays_for_test() > before);
            let done = done.map(|_| ()).map_err(|error| error.to_string());
            seen.lines.push(format!("{tx} commit: {done:?}"));
        }

        for table in 0..TABLES.len() {
            seen.lines.push(format!("{tx} {:?}", rows(db, table)));
        }
        sync();
        for table in 0..TABLES.len() {
            seen.lines
                .push(format!("{tx} peer {:?}", rows(peer, table)));
        }
        for (streams, whose) in streams.iter_mut().zip(["own", "peer"]) {
            seen.lines.push(format!("{tx} {whose} {:?}", told(streams)));
        }
    }

    // A latest-only table's can't be read.
    for table in (0..TABLES.len()).filter(|table| *table != CURSORS) {
        seen.lines
            .push(format!("history {:?}", history(&core, table)));
    }
    drop((streams, upstream, core, replica));
    for end in [End::Core, End::Replica] {
        let db = open(&path(end), end, &clock);
        for table in 0..TABLES.len() {
            let rows = rows(&db, table);
            seen.lines.push(format!("{end:?} reopened {rows:?}"));
        }
    }
    seen
}

/// alice's and bob's transactions run twice: once committed right after they
/// are staged, once after something else read the store. Every call answers
/// the same, and both ends of the sync show the same rows, history and
/// subscription deltas.
///
/// ```text
///          ┌─ commit ─────────► on what staging applied ─┐
/// stage… ──┤                                             ├─► the same
///          └─ read ─ commit ──► every write again ───────┘
/// ```
fn assert_committed_alike(end: End) {
    let (mut commits, mut refused, mut again) = (0, 0, [0, 0]);
    for seed in 1..=SEEDS {
        let kept = run(seed, end, false);
        let replayed = run(seed, end, true);
        for (kept, replayed) in kept.lines.iter().zip(&replayed.lines) {
            assert_eq!(kept, replayed, "seed {seed}");
        }
        assert_eq!(kept.lines.len(), replayed.lines.len(), "seed {seed}");
        commits += kept.commits;
        refused += kept.refused;
        again[0] += kept.replayed;
        again[1] += replayed.replayed;
    }
    // The histories commit both ways, and are refused now and then.
    let reached = format!("{commits} commits, {refused} refused, {again:?} applied again");
    assert!(again[0] * 4 < again[1], "{reached}");
    assert!(again[1] * 10 > commits * 8, "{reached}");
    assert!(refused > 0 || end == End::Replica, "{reached}");
}

/// How many histories: a few seconds' worth in a debug build.
const SEEDS: u64 = 5;

/// A core checks its sessions' writes by their policies, at staging and at
/// the commit.
#[test]
fn random_histories_on_a_core_commit_alike_kept_and_replayed() {
    assert_committed_alike(End::Core);
}

/// A replica uploads what it commits, and the core decides.
#[test]
fn random_histories_on_a_replica_commit_alike_kept_and_replayed() {
    assert_committed_alike(End::Replica);
}
