//! Rules that read other tables as of a moment: a past read or a
//! serializable transaction's. SQLite makes the rows changed since once per
//! statement (`past_once` in `compile.rs`).
//!
//! - Random schemas, rules and writes show every reader the same rows as the
//!   form that goes through the changed rows for each row judged. Inputs:
//!   `JAZZ_SEED` (one seed) and `JAZZ_PAST_RULES_SCHEMAS` (how many, default 30).
//! - A read that lacks a column its rules name fails, rather than show other
//!   rows.
//! - A rule that fits managed storage's limits without that form still does.
//! - Both hold for rules that follow a row's parents, which find each past
//!   parent by its id (`Ctx::past_by_id`).
//! - The work grows with the rows read plus the rows changed, not with their
//!   product, counted in SQLite's steps.

use std::collections::BTreeMap;

use jazz::db::*;
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{
    BranchSelector, BranchViewBase, ReadViewSourceSpec, ReadViewSpec, SnapshotRef,
};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::time::{GlobalTime, TxTime};
use jazz::tools::{
    ColumnType, OpenTransactionId, Operation, PolicyExpr, SchemaBuilder, TableSchemaBuilder,
};
use jazz::tx::TxId;

use crate::common::{allow_all_policies, exists, outer_eq, read_and_allow_all_writes, session_eq};

const TABLES: [&str; 4] = ["t0", "t1", "t2", "t3"];
const ORGS: usize = 3;
const USERS: usize = 3;
const ME: [&str; 2] = ["identity", "subject"];

/// The rows of `TABLES` and `members`, by table.
#[derive(Default)]
struct Rows {
    live: [Vec<RowUuid>; 5],
    deleted: [Vec<RowUuid>; 5],
    restored: usize,
}

struct Rng(u64);

impl Rng {
    fn next(&mut self, n: usize) -> usize {
        self.0 = (self.0.wrapping_mul(6364136223846793005)).wrapping_add(1442695040888963407);
        ((self.0 >> 33) as usize) % n
    }
}

fn user(n: usize) -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x40 + n as u8; 16])
}

fn id(kind: u8, n: usize) -> RowUuid {
    let mut bytes = [kind; 16];
    bytes[8..].copy_from_slice(&(n as u64).to_be_bytes());
    RowUuid::from_bytes(bytes)
}

fn maybe(value: Option<Value>) -> Value {
    Value::Nullable(value.map(Box::new))
}

/// A comparison in a row of table `level`, or of `members` past the last one.
fn comparison(rng: &mut Rng, level: usize) -> PolicyExpr {
    match rng.next(7) {
        0 => PolicyExpr::IsNull {
            column: "org".into(),
        },
        1 if level < TABLES.len() => {
            let rank = jazz::tools::Value::BigInt(rng.next(3) as i64);
            PolicyExpr::eq_literal("rank", rank)
        }
        // A claim no session has.
        2 => session_eq("name", &["claims", "missing"]),
        3 => PolicyExpr::eq_literal("name", jazz::tools::Value::Text("a".into())),
        _ => session_eq("name", &ME),
    }
}

/// What `exists` asks of another row: a schema takes a comparison, and that
/// one more row exists.
fn evidence(rng: &mut Rng, level: usize, depth: usize) -> PolicyExpr {
    let mut all = vec![outer_eq("org", "org")];
    match rng.next(4) {
        0 => all.push(PolicyExpr::not(comparison(rng, level))),
        1 => all.push(PolicyExpr::or(vec![
            comparison(rng, level),
            comparison(rng, level),
        ])),
        _ => all.push(comparison(rng, level)),
    }
    if depth > 0 && rng.next(4) > 0 {
        let to = rng.next(TABLES.len() + 1);
        all.push(evidence(rng, to, depth - 1));
    }
    let name = TABLES.get(level).copied().unwrap_or("members");
    exists(name, all)
}

/// A rule for a row of table `level`. It asks for its parent's rule once at
/// most and a few steps up: SQL that names it twice doubles at each step.
fn rule(rng: &mut Rng, level: usize, depth: usize, parent: bool) -> PolicyExpr {
    if depth == 0 || rng.next(8) == 0 {
        return comparison(rng, level);
    }
    let two = |rng: &mut Rng| {
        let first = rule(rng, level, depth - 1, parent);
        vec![first, rule(rng, level, depth - 1, false)]
    };
    let to = rng.next(TABLES.len() + 1);
    match rng.next(10) {
        0 => PolicyExpr::not(comparison(rng, level)),
        1 => PolicyExpr::and(two(rng)),
        2 | 3 => PolicyExpr::or(two(rng)),
        4 | 5 if parent => PolicyExpr::or(vec![
            PolicyExpr::inherits_with_depth(Operation::Select, "parent", 3),
            rule(rng, level, depth - 1, false),
        ]),
        6 => PolicyExpr::not(evidence(rng, to, 0)),
        _ => evidence(rng, to, depth - 1),
    }
}

/// `None` for rules a schema refuses.
fn schema(rng: &mut Rng) -> Option<JazzSchema> {
    let mut builder = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("orgs")
                .column("name", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("members")
                .nullable_fk_column("org", "orgs")
                .nullable_column("name", ColumnType::Text)
                .policies(read_and_allow_all_writes(session_eq("name", &ME))),
        );
    // Half of them follow no parent: a user's own serializable read of one that
    // does is refused.
    for (level, table) in TABLES.into_iter().enumerate() {
        // Its own table's rows, or the table's before it.
        let parent = TABLES[level.saturating_sub(rng.next(2))];
        let mut policies = read_and_allow_all_writes(rule(rng, level, 4, level < 2));
        if rng.next(3) == 0 {
            policies =
                policies.with_history(jazz::tools::HistoryPolicy::Rule(rule(rng, level, 2, false)));
        }
        builder = builder.table(
            TableSchemaBuilder::new(table)
                .nullable_fk_column("org", "orgs")
                .nullable_fk_column("parent", parent)
                .nullable_column("name", ColumnType::Text)
                .column("rank", ColumnType::BigInt)
                .policies(policies),
        );
    }
    builder = builder.table(
        TableSchemaBuilder::new("pages")
            .column("branch_id", ColumnType::Uuid)
            .nullable_fk_column("org", "orgs")
            .nullable_fk_column("parent", TABLES[rng.next(4)])
            .nullable_column("name", ColumnType::Text)
            .column("rank", ColumnType::BigInt)
            .branch_by("branch_id")
            .policies(read_and_allow_all_writes(rule(rng, 3, 3, true))),
    );
    JazzSchema::new(&builder.build()).ok()
}

fn on(n: u8) -> BranchSelector {
    BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes([n; 16])))])
}

/// A page on one of two branches: the same few rows on both, so that one masks the other.
fn write_page(db: &Db, rng: &mut Rng) {
    let name = (rng.next(4) > 0).then(|| Value::String(user(rng.next(USERS)).principal_parts().1));
    let org = (rng.next(4) > 0).then(|| Value::Uuid(id(1, rng.next(ORGS)).0));
    let cells = BTreeMap::from([
        ("org".to_owned(), maybe(org)),
        ("name".to_owned(), maybe(name)),
        ("rank".to_owned(), Value::I64(rng.next(3) as i64)),
        ("parent".to_owned(), maybe(None)),
    ]);
    let row = id(0x50, rng.next(8));
    let to = on(1 + rng.next(2) as u8);
    let target = ExactWriteTarget::Branch(to.clone());
    let exact = WriteTarget::BranchView {
        head: to,
        base: None,
    };
    if rng.next(5) == 0 {
        let _ = block_on(db.delete(
            "pages",
            row,
            DeleteOptions {
                target: exact.clone(),
                ..Default::default()
            },
        ));
    } else {
        let done = block_on(db.insert(
            "pages",
            cells.clone(),
            InsertOptions {
                row_id: Some(row),
                target: target.clone(),
                ..Default::default()
            },
        ));
        if done.is_err() {
            let _ = block_on(db.update(
                "pages",
                row,
                cells,
                UpdateOptions {
                    target: exact.clone(),
                    ..Default::default()
                },
            ));
        }
    }
}

fn write(db: &Db, rng: &mut Rng, rows: &mut Rows, n: usize) {
    let to = rng.next(5);
    let table = TABLES.get(to).copied().unwrap_or("members");
    let name = match rng.next(USERS + 2) {
        n if n < USERS => Some(Value::String(user(n).principal_parts().1)),
        n if n == USERS => Some(Value::String("a".into())),
        _ => None,
    };
    let org = rng.next(ORGS + 1);
    let mut cells = BTreeMap::from([
        (
            "org".to_owned(),
            maybe((org < ORGS).then(|| Value::Uuid(id(1, org).0))),
        ),
        ("name".to_owned(), maybe(name)),
    ]);
    if to < TABLES.len() {
        cells.insert("rank".to_owned(), Value::I64(rng.next(3) as i64));
    }
    if rng.next(5) == 0 {
        // One deleted before, if any, is back.
        if !rows.deleted[to].is_empty() {
            let row = rows.deleted[to].remove(rng.next(rows.deleted[to].len()));
            block_on(db.restore(table, row, None, RestoreOptions::default())).unwrap();
            rows.live[to].push(row);
            rows.restored += 1;
        }
        return;
    }
    let known = &mut rows.live[to];
    match rng.next(7).min(5) {
        // The same few rows, changed again and again.
        5 if !known.is_empty() => {
            let row = known[rng.next(known.len().min(3))];
            block_on(db.update(table, row, cells, UpdateOptions::default())).unwrap();
        }
        0 if !known.is_empty() => {
            let row = known[rng.next(known.len())];
            block_on(db.update(table, row, cells, UpdateOptions::default())).unwrap();
        }
        1 if !known.is_empty() => {
            let row = known.remove(rng.next(known.len()));
            rows.deleted[to].push(row);
            block_on(db.delete(table, row, DeleteOptions::default())).unwrap();
        }
        _ => {
            let row = id(0x10 + to as u8, n);
            known.push(row);
            if to < TABLES.len() {
                // A row of either table `parent` may point at, so sometimes none.
                let around = &rows.live[to.saturating_sub(rng.next(2))];
                let parent =
                    (rng.next(4) > 0).then(|| around[rng.next(around.len().max(1))..].first());
                let parent = parent.flatten().map(|row| Value::Uuid(row.0));
                cells.insert("parent".to_owned(), maybe(parent));
            }
            let options = InsertOptions {
                row_id: Some(row),
                ..Default::default()
            };
            block_on(db.insert(table, cells, options)).unwrap();
        }
    }
}

/// A moment after every write so far and before every later one.
fn moment() -> AsOf {
    let pause = std::time::Duration::from_millis(2);
    std::thread::sleep(pause);
    let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as u64;
    std::thread::sleep(pause);
    AsOf::Time(now)
}

fn authority(schema: JazzSchema) -> Db {
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([1; 16]),
        author: AuthorSubject::SYSTEM,
    };
    let db: Db = block_on(Db::open(DbConfig::new(schema, identity))).unwrap();
    block_on(db.set_authority()).unwrap();
    db
}

fn insert(db: &Db, table: &str, row: RowUuid, cells: BTreeMap<String, Value>) {
    let options = InsertOptions {
        row_id: Some(row),
        ..Default::default()
    };
    block_on(db.insert(table, cells, options)).unwrap();
}

/// Another device of the system's, whose uploads a snapshot can name.
struct Device {
    db: Db,
    _link: Upstream,
}

impl Device {
    fn new(server: &Db, schema: JazzSchema) -> Self {
        Self::of(server, schema, 2, AuthorSubject::SYSTEM)
    }

    fn of(server: &Db, schema: JazzSchema, node: u8, author: AuthorSubject) -> Self {
        let identity = DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        };
        let db: Db = block_on(Db::open(DbConfig::new(schema, identity))).unwrap();
        let (up, down) = jazz::db::duplex();
        let link = block_on(db.connect_upstream(up));
        block_on(db.set_remote_link_hint(RemoteLinkHint::Live));
        block_on(server.accept_subscriber(down, author)).unwrap();
        let device = Self { db, _link: link };
        device.sync(server);
        device
    }

    fn sync(&self, server: &Db) {
        for _ in 0..8 {
            block_on(self.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
    }

    /// Changes a row the server has, and uploads that.
    fn update(
        &self,
        server: &Db,
        table: &str,
        row: RowUuid,
        cells: BTreeMap<String, Value>,
    ) -> TxId {
        let query = self.db.prepare_query(&Query::from(table)).unwrap();
        let _loaded = block_on(self.db.subscribe(&query, ReadOpts::default())).unwrap();
        self.sync(server);
        let write = block_on(self.db.update(table, row, cells, UpdateOptions::default())).unwrap();
        self.sync(server);
        TxId {
            node: NodeUuid::from_bytes([2; 16]),
            time: TxTime(write.mergeable_tx_id()),
        }
    }
}

/// A read of what a transaction begun at `past` sees that has `named` too, as
/// the server reads it for a connected client's serializable one.
fn within(past: AsOf, named: &[TxId]) -> ReadOpts {
    let snapshot = SnapshotRef {
        owner: NodeUuid::from_bytes([2; 16]),
        global_base: GlobalTime(past.position()),
        local_base: TxTime(0),
        dots: named.to_vec(),
    };
    ReadOpts {
        read_view: ReadViewSpec {
            source: ReadViewSourceSpec::Snapshot { snapshot },
            include_deleted: false,
        },
        ..ReadOpts::for_read_tier(ReadTier::LocalOnly)
    }
}

/// `user`'s own serializable transaction over a connection.
struct Connected {
    device: Device,
    user: usize,
    tx: OpenTransactionId,
}

impl Connected {
    /// One for each user, from here on.
    fn open(server: &Db, schema: &JazzSchema) -> Vec<Self> {
        let each = (0..USERS).map(|user| Self::begin(server, schema, user));
        each.collect()
    }

    fn begin(server: &Db, schema: &JazzSchema, user: usize) -> Self {
        let node = 0x10 + user as u8;
        let device = Device::of(server, schema.clone(), node, self::user(user));
        let tx = OpenTransactionId::new();
        block_on(device.db.begin_serializable(tx)).unwrap();
        let connected = Self { device, user, tx };
        // Pins the snapshot.
        connected.read(server, "orgs").unwrap();
        connected
    }

    /// Writes a row in the transaction, which its later reads show.
    fn insert(&self, table: &str, row: RowUuid, cells: BTreeMap<String, Value>) {
        let options = InsertOptions {
            row_id: Some(row),
            ..Default::default()
        };
        block_on(self.device.db.tx_ref(self.tx).insert(table, cells, options)).unwrap();
    }

    fn read(&self, server: &Db, table: &str) -> Result<Vec<String>, ErrorCode> {
        self.read_in(server, table, &ReadViewSourceSpec::Current)
    }

    fn read_in(
        &self,
        server: &Db,
        table: &str,
        view: &ReadViewSourceSpec,
    ) -> Result<Vec<String>, ErrorCode> {
        let db = &self.device.db;
        let query = db.prepare_query(&Query::from(table)).unwrap();
        let tx = db.tx_ref(self.tx);
        let mut read =
            std::pin::pin!(tx.all_prepared_in(&query, false, None, ReadTier::Remote, view));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..200 {
            if let std::task::Poll::Ready(rows) = read.as_mut().poll(&mut context) {
                let row = |row: &CurrentRow| {
                    format!("{:?} {:?}", row.row_uuid(), row.cells().collect::<Vec<_>>())
                };
                return rows
                    .map(|rows| rows.iter().map(row).collect())
                    .map_err(|error| error.code);
            }
            block_on(db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        panic!("no answer for {table}");
    }
}

/// What the reads in transactions over connections compared.
#[derive(Debug, Default)]
struct Compared {
    /// Reads whose rules made the changed rows once, and found rows by id.
    once: usize,
    by_id: usize,
    shown: usize,
    refused: BTreeMap<String, usize>,
    /// Reads whose rule reads no table as of the snapshot, so there is one form.
    one_form: usize,
    /// Too long in the new form, on managed storage.
    fell_back: usize,
}

/// Reads `tables` in every transaction in both forms, which show the same.
fn compare_transactions(
    server: &Db,
    transactions: &[Connected],
    tables: &[&str],
    done: &mut Compared,
) {
    for connected in transactions {
        for table in tables {
            let read = |once: bool| {
                take_past_forms();
                take_compiled_again();
                let rows = with_past_rows_once(once, || connected.read(server, table));
                (rows, take_past_forms(), take_compiled_again())
            };
            let (before, [no_once, no_by_id, each], _) = read(false);
            let (now, [once, by_id, _], again) = read(true);
            assert_eq!((no_once, no_by_id), (0, 0), "{table}: the form before");
            let what = format!("{table}, user {}", connected.user);
            let refused = before == Err(ErrorCode::Storage);
            if !(cfg!(feature = "durable-object-limits") && refused) {
                assert_eq!(now, before, "{what}");
            }
            // Both forms were compiled, or the rule has just one.
            assert_eq!(once + by_id > 0, each > 0, "{what}: {once} {by_id} {each}");
            match now {
                Err(code) => *done.refused.entry(format!("{code:?}")).or_insert(0) += 1,
                Ok(_) if each == 0 => done.one_form += 1,
                Ok(_) if again > 0 => done.fell_back += 1,
                Ok(rows) => {
                    done.shown += rows.len();
                    done.once += usize::from(once > 0);
                    done.by_id += usize::from(by_id > 0);
                }
            }
        }
    }
}

/// What a serializable transaction over a connection sees after the rows its
/// rules read changed, in both forms. Each row that shows does so through one
/// that was changed or unchanged, and still does today through another: the
/// server refuses a read that would show a row the user lost since.
#[test]
fn a_transaction_sees_what_its_rules_read_when_it_began() {
    let name = |n: usize| {
        let name = Value::String(user(n).principal_parts().1);
        ("name".to_owned(), name)
    };
    let org = |n: usize| ("org".to_owned(), Value::Uuid(id(1, n).0));
    let parent = |n: usize| ("parent".to_owned(), maybe(Some(Value::Uuid(id(3, n).0))));
    let up = PolicyExpr::inherits(Operation::Select, "parent");
    let member = exists(
        "members",
        vec![outer_eq("org", "org"), session_eq("name", &ME)],
    );
    let mine = PolicyExpr::or(vec![session_eq("name", &ME), up]);
    let folders = read_and_allow_all_writes(mine).with_history(jazz::tools::HistoryPolicy::All);
    let builder = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("orgs")
                .column("name", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("members")
                .fk_column("org", "orgs")
                .column("name", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("folders")
                .column("name", ColumnType::Text)
                .nullable_fk_column("parent", "folders")
                .policies(folders),
        )
        .table(
            TableSchemaBuilder::new("tasks")
                .fk_column("org", "orgs")
                .policies(read_and_allow_all_writes(member)),
        );
    let schema = JazzSchema::new(&builder.build()).unwrap();
    let db = authority(schema.clone());
    for n in 0..8 {
        let cells = BTreeMap::from([("name".to_owned(), Value::String("org".into()))]);
        insert(&db, "orgs", id(1, n), cells);
        insert(&db, "tasks", id(4, n), BTreeMap::from([org(n)]));
    }
    // The user's memberships in 0, 1 and 2, and another's in 4 and 5.
    for (n, of) in [(0, 0), (1, 0), (2, 0), (4, 1), (5, 1)] {
        insert(&db, "members", id(2, n), BTreeMap::from([org(n), name(of)]));
    }
    // Folders 0, 1 and 7 are the user's, 2 is another's. 3 to 6 lie in one of
    // those, 13 to 16 in 3 to 6, and 17 in 7.
    for (n, of) in [(0, 0), (1, 0), (2, 1), (7, 0)] {
        let cells = BTreeMap::from([name(of), ("parent".to_owned(), maybe(None))]);
        insert(&db, "folders", id(3, n), cells);
    }
    for (n, of) in [
        (3, 0),
        (4, 2),
        (5, 0),
        (6, 2),
        (13, 3),
        (14, 4),
        (15, 5),
        (16, 6),
        (17, 7),
    ] {
        insert(
            &db,
            "folders",
            id(3, n),
            BTreeMap::from([name(1), parent(of)]),
        );
    }
    let connected = Connected::begin(&db, &schema, 0);
    let update = |table: &str, row: RowUuid, cells| {
        block_on(db.update(table, row, cells, UpdateOptions::default())).unwrap();
    };
    // Moved to another organization, and removed; each replaced.
    update("members", id(2, 1), BTreeMap::from([org(7)]));
    insert(&db, "members", id(2, 11), BTreeMap::from([org(1), name(0)]));
    block_on(db.delete("members", id(2, 2), DeleteOptions::default())).unwrap();
    insert(&db, "members", id(2, 12), BTreeMap::from([org(2), name(0)]));
    // Added, and made the user's.
    insert(&db, "members", id(2, 13), BTreeMap::from([org(3), name(0)]));
    update("members", id(2, 4), BTreeMap::from([name(0)]));
    update("members", id(2, 5), BTreeMap::from([org(6)]));
    insert(&db, "members", id(2, 15), BTreeMap::from([org(5), name(0)]));
    let shown = |table: &str, kind: u8, rows: usize| {
        [false, true].map(|once| {
            take_past_forms();
            let read = with_past_rows_once(once, || connected.read(&db, table));
            let [made_once, by_id, each] = take_past_forms();
            if read.is_ok() {
                assert_eq!(made_once + by_id > 0, once, "{table}");
                assert_eq!(each > 0, !once, "{table}");
            }
            read.map(|read| {
                let shows = |n: &usize| {
                    let row = format!("{:?} ", id(kind, *n));
                    read.iter().any(|read| read.starts_with(&row))
                };
                (0..rows).filter(shows).collect::<Vec<_>>()
            })
        })
    };
    let tasks = Ok(vec![0, 1, 2]);
    assert_eq!(shown("tasks", 4, 8), [tasks.clone(), tasks]);
    // Nothing `folders` reads has changed.
    let before = Ok(vec![0, 1, 3, 5, 7, 13, 15, 17]);
    assert_eq!(shown("folders", 3, 18), [before.clone(), before]);
    // Moved to the user's other folder, from another's to the user's, deleted
    // and restored, and written again as it was.
    update("folders", id(3, 3), BTreeMap::from([parent(1)]));
    update("folders", id(3, 4), BTreeMap::from([parent(0)]));
    block_on(db.delete("folders", id(3, 5), DeleteOptions::default())).unwrap();
    block_on(db.restore("folders", id(3, 5), None, RestoreOptions::default())).unwrap();
    update("folders", id(3, 6), BTreeMap::from([parent(1)]));
    update("folders", id(3, 7), BTreeMap::from([name(0)]));
    // A rule that calls itself can't be traced to the rows it moved, so the
    // server refuses the read once one of them changed.
    let refused = Err(ErrorCode::TransactionConflict);
    assert_eq!(shown("folders", 3, 18), [refused.clone(), refused]);
}

/// Runs `read` with the changed rows made once, or for each row judged.
fn with_past_rows_once<T>(once: bool, read: impl FnOnce() -> T) -> T {
    set_past_rows_once(once);
    let result = read();
    set_past_rows_once(true);
    result
}

#[test]
fn rules_over_past_rows_show_the_same() {
    // Unoptimized, such rules take more than a test thread's 2 MB of stack.
    let body = std::thread::Builder::new().stack_size(16 << 20);
    body.spawn(compare).unwrap().join().unwrap();
}

/// How a reader reads a table.
#[derive(Clone, Copy, Debug)]
enum Reading {
    AsOf,
    /// In a transaction that began then, and has a later write too.
    Within,
}

fn compare() {
    let number = |name| std::env::var(name).ok().map(|n| n.parse::<u64>().unwrap());
    let one = number("JAZZ_SEED");
    let schemas = number("JAZZ_PAST_RULES_SCHEMAS").unwrap_or(30);
    let seeds = one.map_or(0..schemas, |seed| seed..seed + 1);
    let (mut shown, mut hidden, mut pages, mut restored) = (0, 0, 0, 0);
    let mut only_once = 0;
    let mut refused = BTreeMap::new();
    let (mut left_out, mut failed) = (0, 0);
    let mut connected = Compared::default();
    for seed in seeds {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let schema = schema(&mut rng).expect("the schema takes these rules");
        let db = authority(schema.clone());
        let device = Device::new(&db, schema.clone());
        let mut named = Vec::new();
        let mut transactions = Vec::new();
        for org in 0..ORGS {
            let cells = BTreeMap::from([("name".to_owned(), Value::String("org".into()))]);
            insert(&db, "orgs", id(1, org), cells);
        }
        let mut rows = Rows::default();
        let mut past = None;
        for n in 0..90 {
            if n == 30 {
                past = Some(moment());
                transactions = Connected::open(&db, &schema);
                for connected in &transactions {
                    // A membership of their own, and a row in each table.
                    let cells = |rng: &mut Rng| {
                        let name = Value::String(user(connected.user).principal_parts().1);
                        let org = Value::Uuid(id(1, rng.next(ORGS)).0);
                        BTreeMap::from([
                            ("name".to_owned(), maybe((rng.next(2) == 0).then_some(name))),
                            ("org".to_owned(), maybe(Some(org))),
                        ])
                    };
                    connected.insert("members", id(0x30, 0), cells(&mut rng));
                    for (n, table) in TABLES.into_iter().enumerate() {
                        let mut cells = cells(&mut rng);
                        cells.insert("rank".to_owned(), Value::I64(rng.next(3) as i64));
                        connected.insert(table, id(0x31 + n as u8, 0), cells);
                    }
                }
            }
            write(&db, &mut rng, &mut rows, n);
            if n == 60 {
                // Most tables' first row, changed again and again.
                let tables = TABLES.into_iter().chain(["members"]);
                for (table, live) in tables.zip(&rows.live) {
                    if let Some(row) = live.first() {
                        let org = Value::Uuid(id(1, rng.next(ORGS)).0);
                        let cells = BTreeMap::from([("org".to_owned(), maybe(Some(org)))]);
                        named.push(device.update(&db, table, *row, cells));
                    }
                }
            }
            if n % 2 == 0 {
                write_page(&db, &mut rng);
            }
        }
        restored += rows.restored;
        let past = past.expect("a moment between the writes");
        compare_transactions(&db, &transactions, &TABLES, &mut connected);
        let plain = TABLES.into_iter().chain(["members"]).map(|t| (t, None));
        // A branch alone, and over another.
        let branched = [None, Some(BranchViewBase::current(on(2)))].map(|b| ("pages", Some(b)));
        for (table, view) in plain.chain(branched) {
            let query = db.prepare_query(&Query::from(table)).unwrap();
            let options = || {
                let options = ReadOpts::for_read_tier(ReadTier::LocalOnly);
                match &view {
                    Some(base) => options.branch_view(on(1), base.clone()),
                    None => options,
                }
                .as_of(past)
            };
            let all = db.all_for_identity(&query, options(), AuthorSubject::SYSTEM);
            let all = block_on(all).unwrap().len();
            for reader in 0..USERS {
                let read = |reading: Reading| {
                    let rows = block_on(async {
                        match reading {
                            Reading::AsOf => {
                                db.all_for_identity(&query, options(), user(reader)).await
                            }
                            Reading::Within => {
                                let options = within(past, &named);
                                db.all_for_identity(&query, options, user(reader)).await
                            }
                        }
                    });
                    let row = |row: &CurrentRow| {
                        format!("{:?} {:?}", row.row_uuid(), row.cells().collect::<Vec<_>>())
                    };
                    // Without the statement, which an error quotes.
                    rows.map(|rows| rows.iter().map(row).collect::<Vec<_>>())
                        .map_err(|error| error.code)
                };
                let readings: &[_] = match view {
                    None => &[Reading::AsOf, Reading::Within],
                    Some(_) => &[Reading::AsOf],
                };
                for &reading in readings {
                    let each = with_past_rows_once(false, || read(reading));
                    let once = with_past_rows_once(true, || read(reading));
                    // On managed storage either form can nest too deep.
                    if cfg!(feature = "durable-object-limits") && each == Err(ErrorCode::Storage) {
                        only_once += usize::from(once.is_ok());
                    } else {
                        let what = format!("{table} {view:?}, reader {reader}, {reading:?}");
                        assert_eq!(once, each, "seed {seed}: {what}");
                    }
                    // Without one of the columns a rule reads, the read fails, or
                    // the column decided nothing.
                    for nth in 0..3 {
                        leave_out_past_column(Some(nth));
                        let without = read(reading);
                        if leave_out_past_column(None) == 0 || once.is_err() {
                            break;
                        }
                        left_out += 1;
                        failed += usize::from(without.is_err());
                        if without.is_ok() {
                            let what = format!("{table} {view:?}, reader {reader}, {reading:?}");
                            assert_eq!(without, once, "seed {seed}, without column {nth}: {what}");
                        }
                    }
                    match once {
                        Ok(rows) => {
                            shown += rows.len();
                            if view.is_some() {
                                pages += rows.len();
                            }
                            if let Reading::AsOf = reading {
                                hidden += all.saturating_sub(rows.len());
                            }
                        }
                        Err(code) => *refused.entry(format!("{code:?}")).or_insert(0) += 1,
                    }
                }
            }
        }
    }
    let found = format!(
        "{shown} shown ({pages} pages), {hidden} hidden, {restored} restored, \
         {refused:?} refused, {only_once} only once, \
         {left_out} without a column, of which {failed} failed"
    );
    println!("{found}");
    println!("over connections: {connected:?}");
    assert!(
        one.is_some() || connected.once > 20,
        "too little compared over connections: {connected:?}"
    );
    assert!(
        one.is_some()
            || (shown > 400 && pages > 50 && hidden > 500 && restored > 50 && failed > 500),
        "too little compared: {found}"
    );
}

/// Tasks and letters shown to their organization's members, letters by a long
/// text too, and folders to those of any folder above them. A folder's replaced
/// versions show to everyone: the default history rule judges each as of its
/// own moment, so no two share the rows changed since.
fn work_schema() -> JazzSchema {
    let member = |more: Vec<PolicyExpr>| {
        let mut all = vec![outer_eq("org", "org"), session_eq("name", &ME)];
        all.extend(more);
        exists("members", all)
    };
    let columns = |table: &str| {
        TableSchemaBuilder::new(table)
            .fk_column("org", "orgs")
            .nullable_fk_column("parent", "folders")
    };
    let builder = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("orgs")
                .column("name", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("members")
                .fk_column("org", "orgs")
                .column("name", ColumnType::Text)
                .column("about", ColumnType::Text)
                .policies(read_and_allow_all_writes(session_eq("name", &ME))),
        )
        .table(columns("tasks").policies(read_and_allow_all_writes(member(vec![]))))
        .table(
            columns("letters").policies(read_and_allow_all_writes(member(vec![PolicyExpr::not(
                PolicyExpr::eq_literal("about", jazz::tools::Value::Text("gone".into())),
            )]))),
        )
        .table(
            columns("folders").policies(
                read_and_allow_all_writes(PolicyExpr::or(vec![
                    member(vec![]),
                    PolicyExpr::inherits(Operation::Select, "parent"),
                ]))
                .with_history(jazz::tools::HistoryPolicy::All),
            ),
        )
        // Folders whose replaced versions are judged each as of its own moment.
        .table(
            TableSchemaBuilder::new("shelves")
                .fk_column("org", "orgs")
                .nullable_column("name", ColumnType::Text)
                .nullable_fk_column("parent", "shelves")
                .policies(read_and_allow_all_writes(PolicyExpr::or(vec![
                    session_eq("name", &ME),
                    PolicyExpr::inherits(Operation::Select, "parent"),
                ]))),
        )
        // The same for a claim the reader lacks: no parent can show a row.
        .table(
            TableSchemaBuilder::new("cellars")
                .fk_column("org", "orgs")
                .nullable_fk_column("parent", "cellars")
                .policies(read_and_allow_all_writes(PolicyExpr::or(vec![
                    session_eq("org", &["claims", "org"]),
                    PolicyExpr::inherits(Operation::Select, "parent"),
                ]))),
        );
    JazzSchema::new(&builder.build()).unwrap()
}

/// SQLite's steps for a past read of `table`'s `judged` rows by a user after
/// `changed` of the rows its rule reads changed, and the rows it shows.
fn steps(table: &str, judged: usize, changed: usize, once: bool) -> (u64, usize) {
    let db = authority(work_schema());
    let about = || ("about".to_owned(), Value::String("long ".repeat(200)));
    let org = |n: usize| ("org".to_owned(), Value::Uuid(id(1, n).0));
    let name = |n: usize| {
        let name = Value::String(user(n % USERS).principal_parts().1);
        ("name".to_owned(), name)
    };
    // Every reader is a member of one organization of ten.
    let orgs = judged.max(1_000) / 10;
    for n in 0..orgs {
        let cells = BTreeMap::from([("name".to_owned(), Value::String("org".into()))]);
        insert(&db, "orgs", id(1, n), cells);
        insert(
            &db,
            "members",
            id(2, n),
            BTreeMap::from([org(n), name(n), about()]),
        );
    }
    for n in 0..judged {
        // Folders in chains of four.
        let parent = (matches!(table, "folders" | "shelves" | "cellars") && n % 4 != 0)
            .then(|| Value::Uuid(id(3, n - 1).0));
        let cells = BTreeMap::from([org(n % orgs), ("parent".to_owned(), maybe(parent))]);
        insert(&db, table, id(3, n), cells);
    }
    let past = moment();
    for n in 0..changed {
        let (table, row, cells) = match table {
            "folders" | "shelves" | "cellars" => (table, id(3, n), BTreeMap::from([org(0)])),
            _ => ("members", id(2, n), BTreeMap::from([name(USERS - 1)])),
        };
        block_on(db.update(table, row, cells, UpdateOptions::default())).unwrap();
    }
    let query = db.prepare_query(&Query::from(table)).unwrap();
    let options = ReadOpts::for_read_tier(ReadTier::LocalOnly).as_of(past);
    take_vm_steps_for_test();
    let rows = with_past_rows_once(once, || {
        block_on(db.all_for_identity(&query, options, user(0)))
    });
    (take_vm_steps_for_test(), rows.unwrap().len())
}

#[test]
fn a_rule_goes_through_the_changed_rows_once() {
    take_compiled_again();
    // (table, rows judged, rows changed, most steps), about a quarter above
    // what each takes. Gone through for each row judged, 200 changed rows take
    // 2,000 tasks 5,100,000 steps.
    let cases = [
        ("tasks", 1_000, 0, 60_000),
        ("tasks", 1_000, 100, 90_000),
        ("tasks", 2_000, 200, 175_000),
        ("letters", 1_000, 0, 65_000),
        ("letters", 1_000, 100, 90_000),
        ("letters", 2_000, 200, 175_000),
        ("folders", 1_000, 0, 300_000),
        ("folders", 1_000, 100, 315_000),
        ("folders", 2_000, 200, 630_000),
        // Making the table's rows for each step up takes 1,600,000 steps for
        // 100 changed of 1,000.
        ("shelves", 1_000, 0, 235_000),
        ("shelves", 1_000, 100, 246_000),
        ("shelves", 1_000, 200, 258_000),
        ("shelves", 4_000, 100, 950_000),
        ("cellars", 1_000, 100, 19_000),
    ];
    for (table, judged, changed, most) in cases {
        let (steps, _) = steps(table, judged, changed, true);
        println!("{table}: {judged} judged, {changed} changed, {steps} steps");
        assert!(
            steps <= most,
            "{table}: {judged} rows judged after {changed} changes took {steps} steps"
        );
    }
    assert_eq!(take_compiled_again(), 0);
    // Finding parents by their id costs little extra while none of them
    // changed.
    for table in ["folders", "shelves", "cellars"] {
        let [before, now] = [false, true].map(|quick| steps(table, 1_000, 0, quick).0);
        println!("{table}: none changed, {before} steps before, {now} now");
        assert!(now <= before + before / 5, "{table}: {now}, not {before}");
    }
    // The form it replaces shows the same rows, for far more work.
    let (each, shown) = steps("tasks", 1_000, 25, false);
    let (once, now) = steps("tasks", 1_000, 25, true);
    assert!(shown > 0 && now == shown, "{now} shown, not {shown}");
    assert!(each > 4 * once, "{each} steps, not many more than {once}");
}

/// One row that many others are judged by may change many times: a member's, or
/// the folder all others lie in. Its past version is sought, rather than found
/// among all of them for each row judged.
#[test]
fn a_row_that_changed_often_is_found_as_fast() {
    let member = || {
        exists(
            "members",
            vec![outer_eq("org", "org"), session_eq("name", &ME)],
        )
    };
    let up = || PolicyExpr::inherits(Operation::Select, "parent");
    let mine = || session_eq("name", &ME);
    let rules = [
        ("looked up", "members", member()),
        ("own", "folders", PolicyExpr::or(vec![mine(), up()])),
        ("member", "folders", PolicyExpr::or(vec![member(), up()])),
        (
            "guarded",
            "folders",
            PolicyExpr::or(vec![
                mine(),
                PolicyExpr::and(vec![PolicyExpr::not(member()), up()]),
            ]),
        ),
    ];
    for (name, table, rule) in rules {
        let few = busy_row_steps(&rule, table, 2);
        let many = busy_row_steps(&rule, table, 1_000);
        println!("{name}: {few:?} steps after 2 changes, {many:?} after 1,000");
        for (few, many) in few.into_iter().zip(many) {
            // Each version may be gone through once, not once per row judged.
            assert!(many < few + 150_000, "{name}: {many} steps, not {few}");
        }
    }
}

/// SQLite's steps for a user's reads of 300 folders after one row of `table`
/// changed `times` times: as of then, in a transaction begun then, and in one
/// that has a later write too.
fn busy_row_steps(rule: &PolicyExpr, table: &str, times: usize) -> [u64; 3] {
    let builder = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("orgs")
                .column("name", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("members")
                .fk_column("org", "orgs")
                .column("name", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("folders")
                .fk_column("org", "orgs")
                .column("name", ColumnType::Text)
                .nullable_fk_column("parent", "folders")
                .policies(read_and_allow_all_writes(rule.clone())),
        );
    let schema = JazzSchema::new(&builder.build()).unwrap();
    let db = authority(schema.clone());
    let org = |n: usize| ("org".to_owned(), Value::Uuid(id(1, n).0));
    let name = |n: usize| {
        let name = Value::String(user(n).principal_parts().1);
        ("name".to_owned(), name)
    };
    for n in 0..10 {
        let cells = BTreeMap::from([("name".to_owned(), Value::String("org".into()))]);
        insert(&db, "orgs", id(1, n), cells);
        insert(&db, "members", id(2, n), BTreeMap::from([org(n), name(1)]));
    }
    for n in 0..300 {
        let parent = maybe((n > 0).then(|| Value::Uuid(id(3, 0).0)));
        let cells = BTreeMap::from([org(n % 10), name(1), ("parent".to_owned(), parent)]);
        insert(&db, "folders", id(3, n), cells);
    }
    let past = moment();
    let device = Device::new(&db, schema);
    let cells = BTreeMap::from([name(0), ("parent".to_owned(), maybe(None))]);
    let named = device.update(&db, "folders", id(3, 1), cells);
    for n in 0..times {
        let cells = BTreeMap::from([org(n % 10)]);
        let row = id(if table == "folders" { 3 } else { 2 }, 0);
        block_on(db.update(table, row, cells, UpdateOptions::default())).unwrap();
    }
    let query = db.prepare_query(&Query::from("folders")).unwrap();
    let count = |options: ReadOpts| {
        let read = || block_on(db.all_for_identity(&query, options.clone(), user(0))).unwrap();
        take_vm_steps_for_test();
        let shown = with_past_rows_once(false, read).len();
        println!("before: {} steps", take_vm_steps_for_test());
        assert_eq!(read().len(), shown);
        take_vm_steps_for_test()
    };
    let as_of = ReadOpts::for_read_tier(ReadTier::LocalOnly).as_of(past);
    [as_of, within(past, &[]), within(past, &[named])].map(count)
}

/// A server's own SQLite takes longer statements than managed storage, so a
/// rule past that length keeps the form that takes less work.
#[cfg(not(feature = "durable-object-limits"))]
#[test]
fn a_long_rule_is_compiled_once_without_managed_storage() {
    let body = std::thread::Builder::new().stack_size(64 << 20);
    let long_rule = || {
        // About twice the length managed storage takes.
        let member = exists(
            "members",
            vec![outer_eq("org", "org"), session_eq("name", &ME)],
        );
        let builder = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("orgs")
                    .column("name", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("members")
                    .fk_column("org", "orgs")
                    .column("name", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("folders")
                    .fk_column("org", "orgs")
                    .policies(read_and_allow_all_writes(PolicyExpr::or(vec![member; 60]))),
            );
        let db = authority(JazzSchema::new(&builder.build()).unwrap());
        let org = || ("org".to_owned(), Value::Uuid(id(1, 0).0));
        let name = |name: String| ("name".to_owned(), Value::String(name));
        insert(&db, "orgs", id(1, 0), BTreeMap::from([name("org".into())]));
        let me = user(0).principal_parts().1;
        let member = BTreeMap::from([org(), name(me)]);
        insert(&db, "members", id(2, 0), member.clone());
        insert(&db, "folders", id(3, 0), BTreeMap::from([org()]));
        let past = moment();
        // Changed, but still a member: a past read shows what one may read now.
        block_on(db.update("members", id(2, 0), member, UpdateOptions::default())).unwrap();
        let query = db.prepare_query(&Query::from("folders")).unwrap();
        take_compiled_again();
        let options = ReadOpts::for_read_tier(ReadTier::LocalOnly).as_of(past);
        let rows = block_on(db.all_for_identity(&query, options, user(0))).unwrap();
        assert_eq!((rows.len(), take_compiled_again()), (1, 0));
    };
    body.spawn(long_rule).unwrap().join().unwrap();
}

/// One transaction writes the same row on two branches, so its versions there
/// differ in nothing but the branch. A rule that reads the row as of before
/// gets each branch's own text.
#[test]
fn a_past_row_on_two_branches_keeps_its_texts_apart() {
    let table = |name: &str, rule| {
        TableSchemaBuilder::new(name)
            .column("branch_id", ColumnType::Uuid)
            .column("kind", ColumnType::Text)
            .column("name", ColumnType::Text)
            .branch_by("branch_id")
            .policies(read_and_allow_all_writes(rule))
    };
    let note = vec![
        outer_eq("kind", "kind"),
        outer_eq("branch_id", "branch_id"),
        session_eq("name", &ME),
    ];
    let builder = SchemaBuilder::new()
        .table(table("notes", PolicyExpr::True))
        .table(table("pages", exists("notes", note)));
    let db = authority(JazzSchema::new(&builder.build()).unwrap());
    let cells = |name: &str| {
        BTreeMap::from([
            ("kind".to_owned(), Value::String("k".into())),
            ("name".to_owned(), Value::String(name.into())),
        ])
    };
    let options = |row, branch| InsertOptions {
        row_id: Some(row),
        target: ExactWriteTarget::Branch(on(branch)),
        ..Default::default()
    };
    // The note's name on each branch, in one transaction.
    let write = |names: [&str; 2], new: bool| {
        let tx = OpenTransactionId::new();
        block_on(db.begin_mergeable(tx)).unwrap();
        for (branch, name) in [1, 2].into_iter().zip(names) {
            let note = id(9, 0);
            if new {
                let insert = db.tx_ref(tx);
                block_on(insert.insert("notes", cells(name), options(note, branch))).unwrap();
            } else {
                let target = WriteTarget::BranchView {
                    head: on(branch),
                    base: None,
                };
                let options = UpdateOptions {
                    target,
                    ..Default::default()
                };
                let update = db.tx_ref(tx);
                block_on(update.update("notes", note, cells(name), options)).unwrap();
            }
        }
        block_on(db.commit_mergeable_handle(tx)).unwrap();
    };
    for branch in [1, 2] {
        let page = options(id(8, branch.into()), branch);
        block_on(db.insert("pages", cells("page"), page)).unwrap();
    }
    let me = user(0).principal_parts().1;
    write([&me, "other"], true);
    let past = moment();
    write(["other", &me], false);
    let query = db.prepare_query(&Query::from("pages")).unwrap();
    for once in [false, true] {
        let shown = [(1, true), (1, false), (2, true), (2, false)].map(|(branch, as_of)| {
            let options =
                ReadOpts::for_read_tier(ReadTier::LocalOnly).branch_view(on(branch), None);
            let options = if as_of { options.as_of(past) } else { options };
            let read = || block_on(db.all_for_identity(&query, options, user(0)));
            with_past_rows_once(once, read).unwrap().len()
        });
        // The past shows a reader what they may read both then and now.
        assert_eq!(shown, [0, 0, 0, 1], "changed rows made once: {once}");
    }
}

/// A user's own transaction may read a branch over a frozen base, which has a
/// position of its own: it can name a write of theirs from after it.
#[test]
fn a_frozen_base_names_a_later_write_in_a_transaction() {
    let member = exists(
        "members",
        vec![outer_eq("org", "org"), session_eq("name", &ME)],
    );
    let branched = |table: &str| {
        TableSchemaBuilder::new(table)
            .column("branch_id", ColumnType::Uuid)
            .column("org", ColumnType::BigInt)
            .column("name", ColumnType::Text)
            .branch_by("branch_id")
    };
    let all = jazz::tools::HistoryPolicy::All;
    let pages = read_and_allow_all_writes(member).with_history(all);
    let orgs = TableSchemaBuilder::new("orgs").column("name", ColumnType::Text);
    let builder = SchemaBuilder::new()
        .table(orgs.policies(allow_all_policies()))
        .table(branched("members").policies(allow_all_policies()))
        .table(branched("pages").policies(pages));
    let schema = JazzSchema::new(&builder.build()).unwrap();
    // Each form in a world of its own: on one connection, what the first read
    // brought there would stand in for what the second misses.
    for once in [false, true] {
        let db = authority(schema.clone());
        let me = || Value::String(user(0).principal_parts().1);
        let cells = |org| {
            BTreeMap::from([
                ("org".to_owned(), Value::I64(org)),
                ("name".to_owned(), me()),
            ])
        };
        let options = |row| InsertOptions {
            row_id: Some(row),
            target: ExactWriteTarget::Branch(on(2)),
            ..Default::default()
        };
        // Page 0 shows by a membership from before the base, 1 and 2 by ones that
        // the base names, and 3 by one it doesn't.
        for org in 0..4 {
            let page = options(id(8, org));
            block_on(db.insert("pages", cells(org as i64), page)).unwrap();
        }
        block_on(db.insert("members", cells(0), options(id(2, 0)))).unwrap();
        let mut base = block_on(db.capture_snapshot()).unwrap();
        let device = Device::of(&db, schema.clone(), 0x10, user(0));
        let join = |row, org: i64| {
            let member = device.db.insert("members", cells(org), options(id(2, row)));
            TxId {
                time: TxTime(block_on(member).unwrap().mergeable_tx_id()),
                node: NodeUuid::from_bytes([0x10; 16]),
            }
        };
        base.dots.extend([join(1, 1), join(2, 2)]);
        join(3, 3);
        // The first moves on, so that what the base names is an older version. A
        // new one stands in for it: a row the user lost since would be refused.
        let moved = UpdateOptions {
            target: WriteTarget::BranchView {
                head: on(2),
                base: None,
            },
            ..Default::default()
        };
        block_on(device.db.update("members", id(2, 1), cells(9), moved)).unwrap();
        join(4, 1);
        device.sync(&db);
        let view = ReadViewSourceSpec::BranchView {
            head: on(1),
            base: Some(jazz::protocol::BranchViewBase::snapshot(on(2), base)),
        };
        let tx = OpenTransactionId::new();
        block_on(device.db.begin_serializable(tx)).unwrap();
        let connected = Connected {
            device,
            user: 0,
            tx,
        };
        connected.read(&db, "orgs").unwrap();
        take_past_forms();
        let rows = with_past_rows_once(once, || connected.read_in(&db, "pages", &view)).unwrap();
        let [made_once, _, each] = take_past_forms();
        assert_eq!((made_once > 0, each > 0), (once, !once));
        let shows = |n: &usize| {
            let row = format!("{:?} ", id(8, *n));
            rows.iter().any(|read| read.starts_with(&row))
        };
        let shown: Vec<_> = (0..4).filter(shows).collect();
        assert_eq!(shown, [0, 1, 2], "changed rows made once: {once}");
    }
}

/// Making past rows once can take a longer statement. Where that is past the
/// length managed storage allows, a rule is compiled as it would be without:
/// it fits as long as before, and is refused with the same error.
#[cfg(feature = "durable-object-limits")]
#[test]
fn a_rule_near_the_longest_statement_keeps_fitting() {
    let body = std::thread::Builder::new().stack_size(16 << 20);
    body.spawn(long_rules).unwrap().join().unwrap();
}

/// A shape of a rule by its size, and the sizes to try.
#[cfg(feature = "durable-object-limits")]
type Shape = (
    &'static str,
    fn(usize) -> PolicyExpr,
    std::ops::Range<usize>,
);

/// The shape whose rules name columns with long names, one of them longer
/// with each size, to pass the limit in small steps.
#[cfg(feature = "durable-object-limits")]
const LONG: &str = "long conditions";

#[cfg(feature = "durable-object-limits")]
fn long_names(size: usize) -> [String; 2] {
    ["long".repeat(40), format!("longer{}", "x".repeat(8 * size))]
}

/// The reader is a member of the row's organization, or one more way in.
#[cfg(feature = "durable-object-limits")]
fn a_member() -> PolicyExpr {
    exists(
        "members",
        vec![outer_eq("org", "org"), session_eq("name", &ME)],
    )
}

#[cfg(feature = "durable-object-limits")]
fn long_rules() {
    let shapes: [Shape; 4] = [
        (
            "memberships",
            |n| PolicyExpr::or(vec![a_member(); n]),
            1..30,
        ),
        (
            "memberships, or a parent",
            |n| {
                let up = PolicyExpr::inherits(Operation::Select, "parent");
                PolicyExpr::or([vec![a_member(); n], vec![up]].concat())
            },
            1..30,
        ),
        (
            "a parent past conditions",
            |n| {
                let none = PolicyExpr::eq_literal("name", jazz::tools::Value::Text("-".into()));
                let none = exists("members", vec![outer_eq("org", "org"), none]);
                let up = PolicyExpr::inherits(Operation::Select, "parent");
                let up = PolicyExpr::and([vec![PolicyExpr::not(none); n], vec![up]].concat());
                PolicyExpr::or(vec![a_member(), up])
            },
            1..30,
        ),
        // Few values, but long names.
        (
            LONG,
            |n| {
                let [long, longer] = long_names(n);
                let names = [vec![long; 13], vec![longer]].concat();
                let empty = |column| PolicyExpr::IsNull { column };
                let empty = PolicyExpr::or(names.into_iter().map(empty).collect());
                let member = exists(
                    "members",
                    vec![outer_eq("org", "org"), session_eq("name", &ME), empty],
                );
                PolicyExpr::or(vec![member; 3])
            },
            // Fewer always fit.
            40..200,
        ),
    ];
    let mut again = 0;
    for (what, rule, sizes) in shapes {
        let (mut fitted, mut fitted_own, mut refused) = (0, [0; 2], None);
        for size in sizes {
            let (server, own, own_past) = read_past(rule(size), (what == LONG).then_some(size));
            again += take_compiled_again();
            // Over their own connection the server checks more in one
            // statement, so less fits. A parent rule is refused there.
            for (at, [without, with]) in [own, own_past].into_iter().enumerate() {
                let way = ["in a transaction", "in the past"][at];
                if without.is_some() {
                    assert_eq!(with, without, "{what}, {size}, own connection, {way}");
                    fitted_own[at] = size;
                }
            }
            let [without, with] = server;
            // Another limit quotes the statement, which differs.
            let same = |error: &Error| match error.message.as_str() {
                message @ "statement too long" => message.to_owned(),
                message => message.chars().take(30).collect(),
            };
            match (without, with) {
                (Ok(without), Ok(with)) => {
                    assert_eq!((without, with), (3, 3), "{what}, {size}");
                    fitted = size;
                }
                // It may fit where the other form does not.
                (Err(_), Ok(with)) => assert_eq!(with, 3, "{what}, {size}"),
                (Err(without), Err(with)) => {
                    assert_eq!(same(&with), same(&without), "{what}, {size}");
                    refused = Some(same(&without));
                    break;
                }
                (Ok(_), Err(with)) => panic!("{what}, {size} fits no more: {}", same(&with)),
            }
        }
        println!("{what}: {fitted} fit ({fitted_own:?} over an own connection), then {refused:?}");
        assert!(
            fitted_own[1] > 0,
            "{what} never fits over an own connection"
        );
        assert!(fitted > 0 && refused.is_some(), "{what} reached no limit");
    }
    assert!(again > 0, "no statement was too long");
}

/// What [`read_past`] reads, in its order.
#[cfg(feature = "durable-object-limits")]
type ReadPast = (
    [Result<usize, Error>; 2],
    [Option<String>; 2],
    [Option<String>; 2],
);

/// What a user reads of three rows as of before each changed, all theirs to
/// read by `rule`, without making past rows once and with: from the server's
/// store, and over their own connection in a serializable transaction and as
/// of a past time (the rows, or `None` for an error).
#[cfg(feature = "durable-object-limits")]
fn read_past(rule: PolicyExpr, long: Option<usize>) -> ReadPast {
    let mut members = TableSchemaBuilder::new("members")
        .nullable_fk_column("org", "orgs")
        .nullable_column("name", ColumnType::Text);
    for name in long.into_iter().flat_map(long_names) {
        members = members.nullable_column(&name, ColumnType::Text);
    }
    let builder = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("orgs")
                .column("name", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(members.policies(read_and_allow_all_writes(session_eq("name", &ME))))
        .table(
            TableSchemaBuilder::new("folders")
                .nullable_fk_column("org", "orgs")
                .nullable_fk_column("parent", "folders")
                .policies(read_and_allow_all_writes(rule)),
        );
    let schema = JazzSchema::new(&builder.build()).unwrap();
    let db = authority(schema.clone());
    let org = Value::Uuid(id(1, 0).0);
    let cells = BTreeMap::from([("name".to_owned(), Value::String("org".into()))]);
    insert(&db, "orgs", id(1, 0), cells);
    let member = BTreeMap::from([
        ("org".to_owned(), maybe(Some(org.clone()))),
        (
            "name".to_owned(),
            maybe(Some(Value::String(user(0).principal_parts().1))),
        ),
    ]);
    insert(&db, "members", id(2, 0), member.clone());
    let folder = || BTreeMap::from([("org".to_owned(), maybe(Some(org.clone())))]);
    for n in 0..3 {
        insert(&db, "folders", id(3, n), folder());
    }
    // The reader's own store, connected to the server's.
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([2; 16]),
        author: user(0),
    };
    let client: Db = block_on(Db::open(DbConfig::new(schema, identity))).unwrap();
    let (up, down) = jazz::db::duplex();
    let _link = block_on(client.connect_upstream(up));
    block_on(client.set_remote_link_hint(RemoteLinkHint::Live));
    block_on(db.accept_subscriber(down, user(0))).unwrap();
    // Connected, the transactions know which snapshot they start from.
    for _ in 0..8 {
        block_on(client.tick()).unwrap();
        block_on(db.tick()).unwrap();
    }
    let past = moment();
    let own = db.prepare_query(&Query::from("folders")).unwrap();
    let transactions = [(); 2].map(|()| {
        let tx = OpenTransactionId::new();
        block_on(client.begin_serializable(tx)).unwrap();
        // Pins the snapshot.
        let orgs = client.prepare_query(&Query::from("orgs")).unwrap();
        let pinned = client.tx_ref(tx);
        let current = ReadViewSourceSpec::Current;
        let pinned = pinned.all_prepared_in(&orgs, false, None, ReadTier::Remote, &current);
        assert!(settle(&db, &client, pinned).is_some());
        tx
    });
    for n in 0..3 {
        block_on(db.update("folders", id(3, n), folder(), UpdateOptions::default())).unwrap();
    }
    // Evidence that changed makes the server's check of its own longer.
    let options = UpdateOptions::default;
    block_on(db.update("members", id(2, 0), member.clone(), options())).unwrap();
    let options = |tier| ReadOpts::for_read_tier(tier).as_of(past);
    let server = [false, true].map(|once| {
        let read = || block_on(db.all_for_identity(&own, options(ReadTier::LocalOnly), user(0)));
        with_past_rows_once(once, read).map(|rows| rows.len())
    });
    let query = client.prepare_query(&Query::from("folders")).unwrap();
    let current = ReadViewSourceSpec::Current;
    let mut forms = [false, true].into_iter();
    let within = transactions.map(|tx| {
        let tx = client.tx_ref(tx);
        let read = tx.all_prepared_in(&query, false, None, ReadTier::Remote, &current);
        with_past_rows_once(forms.next().unwrap(), || settle(&db, &client, read))
            .map(|rows| format!("{rows:?}"))
    });
    let folders = postcard::to_allocvec(&Query::from("folders")).unwrap();
    let as_of = [false, true].map(|once| {
        let options = options(ReadTier::Remote);
        let read = client.all_serialized_query_answered(&folders, options, None, None, None);
        with_past_rows_once(once, || settle(&db, &client, read))
            .map(|(rows, ..)| format!("{rows:?}"))
    });
    (server, within, as_of)
}

/// `read`'s answer from the server, or `None` if it fails or none comes.
#[cfg(feature = "durable-object-limits")]
fn settle<T>(server: &Db, client: &Db, read: impl Future<Output = Result<T, Error>>) -> Option<T> {
    let mut read = std::pin::pin!(read);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..50 {
        if let std::task::Poll::Ready(answer) = read.as_mut().poll(&mut context) {
            return answer.ok();
        }
        block_on(client.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    None
}

/// Folders in folders, shown to who may read the folder above, up to a few or
/// the default number of steps, some only past folders that meet a condition;
/// and tasks in them. Shelves are folders on branches.
fn chain_schema(rng: &mut Rng) -> JazzSchema {
    let member = || {
        exists(
            "members",
            vec![outer_eq("org", "org"), session_eq("name", &ME)],
        )
    };
    let base = |rng: &mut Rng| match rng.next(4) {
        0 => session_eq("name", &ME),
        1 => member(),
        _ => PolicyExpr::or(vec![session_eq("name", &ME), member()]),
    };
    let chain = |rng: &mut Rng, base: PolicyExpr| {
        let up = match rng.next(3) {
            0 => PolicyExpr::inherits(Operation::Select, "parent"),
            _ => PolicyExpr::inherits_with_depth(Operation::Select, "parent", 1 + rng.next(4)),
        };
        let rank = jazz::tools::Value::BigInt(rng.next(3) as i64);
        let open = PolicyExpr::not(PolicyExpr::eq_literal("rank", rank));
        let up = match rng.next(4) {
            0 => PolicyExpr::and(vec![open, up]),
            1 => PolicyExpr::and(vec![PolicyExpr::not(member()), open, up]),
            _ => up,
        };
        PolicyExpr::or(vec![base, up])
    };
    let columns = |table: &str, parent: &str| {
        TableSchemaBuilder::new(table)
            .nullable_fk_column("org", "orgs")
            .nullable_fk_column("parent", parent)
            .nullable_column("name", ColumnType::Text)
            .column("rank", ColumnType::BigInt)
    };
    let own = base(rng);
    let mut folders = read_and_allow_all_writes(chain(rng, own));
    match rng.next(4) {
        0 => folders = folders.with_history(jazz::tools::HistoryPolicy::All),
        1 => {
            let own = base(rng);
            let rule = chain(rng, own);
            folders = folders.with_history(jazz::tools::HistoryPolicy::Rule(rule));
        }
        _ => {}
    }
    let own = base(rng);
    let shelves = read_and_allow_all_writes(chain(rng, own));
    let task = PolicyExpr::or(vec![
        session_eq("name", &ME),
        PolicyExpr::inherits(Operation::Select, "parent"),
    ]);
    let builder = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("orgs")
                .column("name", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("members")
                .nullable_fk_column("org", "orgs")
                .nullable_column("name", ColumnType::Text)
                .policies(read_and_allow_all_writes(session_eq("name", &ME))),
        )
        .table(columns("folders", "folders").policies(folders))
        .table(columns("tasks", "folders").policies(read_and_allow_all_writes(task)))
        .table(
            columns("shelves", "shelves")
                .column("branch_id", ColumnType::Uuid)
                .branch_by("branch_id")
                .policies(shelves),
        );
    JazzSchema::new(&builder.build()).unwrap()
}

/// How often each kind of change was made.
#[derive(Debug, Default)]
struct Changes {
    moved: usize,
    loops: usize,
    deleted: usize,
    restored: usize,
}

/// One change to a folder, task, membership or shelf: a new one, or another
/// parent, owner or organization for one there is. Folders are few, so they
/// change again and again, and their parents make loops.
fn change(db: &Db, rng: &mut Rng, gone: &mut [bool; FOLDERS], done: &mut Changes) {
    let name = |rng: &mut Rng| {
        (rng.next(3) == 0).then(|| Value::String(user(rng.next(USERS)).principal_parts().1))
    };
    let org = |rng: &mut Rng| (rng.next(2) == 0).then(|| Value::Uuid(id(1, rng.next(ORGS)).0));
    let cells = |rng: &mut Rng, parent: Option<usize>, kind: u8| {
        BTreeMap::from([
            ("name".to_owned(), maybe(name(rng))),
            ("org".to_owned(), maybe(org(rng))),
            ("rank".to_owned(), Value::I64(rng.next(3) as i64)),
            (
                "parent".to_owned(),
                maybe(parent.map(|n| Value::Uuid(id(kind, n).0))),
            ),
        ])
    };
    let options = |row, target| InsertOptions {
        row_id: Some(row),
        target,
        ..Default::default()
    };
    match rng.next(10) {
        0 => {
            let member = BTreeMap::from([
                ("name".to_owned(), maybe(name(rng))),
                ("org".to_owned(), maybe(org(rng))),
            ]);
            block_on(db.update(
                "members",
                id(2, rng.next(USERS)),
                member,
                Default::default(),
            ))
            .unwrap();
        }
        1 => {
            let parent = Some(rng.next(FOLDERS));
            let task = cells(rng, parent, 3);
            block_on(db.update("tasks", id(4, rng.next(FOLDERS)), task, Default::default()))
                .unwrap();
        }
        2 | 3 => {
            let to = on(1 + rng.next(2) as u8);
            let n = rng.next(SHELVES);
            let parent = (rng.next(4) > 0).then(|| rng.next(SHELVES));
            let shelf = cells(rng, parent, 5);
            let target = ExactWriteTarget::Branch(to.clone());
            let new = db.insert("shelves", shelf.clone(), options(id(5, n), target));
            if block_on(new).is_err() {
                let target = WriteTarget::BranchView {
                    head: to,
                    base: None,
                };
                if rng.next(4) == 0 {
                    let options = DeleteOptions {
                        target,
                        ..Default::default()
                    };
                    let _ = block_on(db.delete("shelves", id(5, n), options));
                } else {
                    let options = UpdateOptions {
                        target,
                        ..Default::default()
                    };
                    let _ = block_on(db.update("shelves", id(5, n), shelf, options));
                }
            }
        }
        kind => {
            let n = rng.next(FOLDERS);
            let row = id(3, n);
            if gone[n] {
                block_on(db.restore("folders", row, None, RestoreOptions::default())).unwrap();
                gone[n] = false;
                done.restored += 1;
            } else if kind == 4 {
                block_on(db.delete("folders", row, DeleteOptions::default())).unwrap();
                gone[n] = true;
                done.deleted += 1;
            } else {
                // Mostly the folder before it, so that chains get long.
                let parent = match rng.next(6) {
                    0 => None,
                    1 | 2 => Some(rng.next(FOLDERS)),
                    _ => n.checked_sub(1),
                };
                done.moved += 1;
                done.loops += usize::from(parent.is_some_and(|parent| parent >= n));
                let folder = cells(rng, parent, 3);
                block_on(db.update("folders", row, folder, UpdateOptions::default())).unwrap();
            }
        }
    }
}

const FOLDERS: usize = 24;
const SHELVES: usize = 8;

#[test]
fn rules_over_past_parents_show_the_same() {
    let body = std::thread::Builder::new().stack_size(16 << 20);
    body.spawn(compare_chains).unwrap().join().unwrap();
}

fn compare_chains() {
    let number = |name| std::env::var(name).ok().map(|n| n.parse::<u64>().unwrap());
    let one = number("JAZZ_SEED");
    let schemas = number("JAZZ_PAST_RULES_SCHEMAS").unwrap_or(30);
    let seeds = one.map_or(0..schemas, |seed| seed..seed + 1);
    let (mut shown, mut hidden, mut in_transaction, mut shelves) = (0, 0, 0, 0);
    let mut only_by_id = 0;
    let mut refused = BTreeMap::new();
    let mut done = Changes::default();
    let mut connected = Compared::default();
    for seed in seeds {
        let mut rng = Rng(seed.wrapping_mul(0xD1B5_4A32_D192_ED03) | 1);
        let schema = chain_schema(&mut rng);
        let db = authority(schema.clone());
        let device = Device::new(&db, schema.clone());
        for org in 0..ORGS {
            let cells = BTreeMap::from([("name".to_owned(), Value::String("org".into()))]);
            insert(&db, "orgs", id(1, org), cells);
        }
        for n in 0..USERS {
            let member = BTreeMap::from([
                ("org".to_owned(), maybe(Some(Value::Uuid(id(1, n).0)))),
                (
                    "name".to_owned(),
                    maybe(Some(Value::String(user(n).principal_parts().1))),
                ),
            ]);
            insert(&db, "members", id(2, n), member);
        }
        for n in 0..FOLDERS {
            // Chains of up to twelve, past the default depth, each under one
            // user's folder.
            let owner = (n % 12 == 0).then(|| Value::String(user(n / 12).principal_parts().1));
            let parent = (n % 12 != 0).then(|| Value::Uuid(id(3, n - 1).0));
            let cells = BTreeMap::from([
                ("name".to_owned(), maybe(owner)),
                ("org".to_owned(), maybe(None)),
                ("rank".to_owned(), Value::I64((n % 5) as i64)),
                ("parent".to_owned(), maybe(parent)),
            ]);
            insert(&db, "folders", id(3, n), cells.clone());
            let mut task = cells;
            let parent = Value::Uuid(id(3, n).0);
            task.insert("parent".to_owned(), maybe(Some(parent)));
            task.insert("name".to_owned(), maybe(None));
            insert(&db, "tasks", id(4, n), task);
        }
        for n in 0..SHELVES {
            let owner = (n % 4 == 0).then(|| Value::String(user(n / 4).principal_parts().1));
            let parent = (n % 4 != 0).then(|| Value::Uuid(id(5, n - 1).0));
            let cells = BTreeMap::from([
                ("name".to_owned(), maybe(owner)),
                ("org".to_owned(), maybe(None)),
                ("rank".to_owned(), Value::I64(3)),
                ("parent".to_owned(), maybe(parent)),
            ]);
            let options = InsertOptions {
                row_id: Some(id(5, n)),
                target: ExactWriteTarget::Branch(on(1 + (n % 2) as u8)),
                ..Default::default()
            };
            block_on(db.insert("shelves", cells, options)).unwrap();
        }
        let mut gone = [false; FOLDERS];
        for _ in 0..20 {
            change(&db, &mut rng, &mut gone, &mut done);
        }
        let past = moment();
        let transactions = Connected::open(&db, &schema);
        for connected in &transactions {
            // Folders of their own, above and below others.
            for n in 0..3 {
                let name = Value::String(user(connected.user).principal_parts().1);
                let parent = Value::Uuid(id(3, rng.next(FOLDERS)).0);
                let cells = BTreeMap::from([
                    ("name".to_owned(), maybe((n == 0).then_some(name))),
                    ("org".to_owned(), maybe(None)),
                    ("rank".to_owned(), Value::I64(rng.next(3) as i64)),
                    ("parent".to_owned(), maybe((n > 0).then_some(parent))),
                ]);
                connected.insert("folders", id(0x33, n), cells);
            }
        }
        let mut named = Vec::new();
        for n in 0..60 {
            change(&db, &mut rng, &mut gone, &mut done);
            let folder = rng.next(FOLDERS);
            if n % 10 == 9 && !gone[folder] {
                // Mostly changed before and after this too.
                let parent = maybe(Some(Value::Uuid(id(3, rng.next(FOLDERS)).0)));
                let cells = BTreeMap::from([("parent".to_owned(), parent)]);
                named.push(device.update(&db, "folders", id(3, folder), cells));
            }
        }
        compare_transactions(&db, &transactions, &["folders", "tasks"], &mut connected);
        let plain = ["folders", "tasks"].map(|table| (table, None));
        let branched = [None, Some(BranchViewBase::current(on(2)))].map(|b| ("shelves", Some(b)));
        for (table, view) in plain.into_iter().chain(branched) {
            let query = db.prepare_query(&Query::from(table)).unwrap();
            let options = || {
                let options = ReadOpts::for_read_tier(ReadTier::LocalOnly);
                match &view {
                    Some(base) => options.branch_view(on(1), base.clone()),
                    None => options,
                }
                .as_of(past)
            };
            let all = db.all_for_identity(&query, options(), AuthorSubject::SYSTEM);
            let all = block_on(all).unwrap().len();
            for reader in 0..USERS {
                let read = |reading: Reading| {
                    let rows = block_on(async {
                        match reading {
                            Reading::AsOf => {
                                db.all_for_identity(&query, options(), user(reader)).await
                            }
                            Reading::Within => {
                                let options = within(past, &named);
                                db.all_for_identity(&query, options, user(reader)).await
                            }
                        }
                    });
                    let row = |row: &CurrentRow| {
                        format!("{:?} {:?}", row.row_uuid(), row.cells().collect::<Vec<_>>())
                    };
                    rows.map(|rows| rows.iter().map(row).collect::<Vec<_>>())
                        .map_err(|error| error.code)
                };
                let readings: &[_] = match view {
                    None => &[Reading::AsOf, Reading::Within],
                    Some(_) => &[Reading::AsOf],
                };
                for &reading in readings {
                    let each = with_past_rows_once(false, || read(reading));
                    let by_id = with_past_rows_once(true, || read(reading));
                    if cfg!(feature = "durable-object-limits") && each == Err(ErrorCode::Storage) {
                        only_by_id += usize::from(by_id.is_ok());
                    } else {
                        let what = format!("{table} {view:?}, reader {reader}, {reading:?}");
                        assert_eq!(by_id, each, "seed {seed}: {what}");
                    }
                    match by_id {
                        Ok(rows) => {
                            shown += rows.len();
                            match reading {
                                Reading::AsOf => hidden += all.saturating_sub(rows.len()),
                                Reading::Within => in_transaction += rows.len(),
                            }
                            if view.is_some() {
                                shelves += rows.len();
                            }
                        }
                        Err(code) => *refused.entry(format!("{code:?}")).or_insert(0) += 1,
                    }
                }
            }
        }
    }
    let found = format!(
        "{shown} shown ({in_transaction} in transactions, {shelves} shelves), {hidden} hidden, {done:?}, \
         {refused:?} refused, {only_by_id} only by id"
    );
    println!("{found}");
    println!("over connections: {connected:?}");
    assert!(
        one.is_some() || (in_transaction > 80 && shelves > 20 && hidden > 500 && done.loops > 50),
        "too little compared: {found}"
    );
}

/// The forms that take less work can be longer: a rule that follows parents
/// names its conditions on the way up twice. Where that takes a statement past
/// the length managed storage allows, the rule is compiled as before.
#[cfg(feature = "durable-object-limits")]
#[test]
fn a_long_rule_that_follows_parents_keeps_fitting() {
    let body = std::thread::Builder::new().stack_size(16 << 20);
    body.spawn(long_chains).unwrap().join().unwrap();
}

#[cfg(feature = "durable-object-limits")]
fn long_chains() {
    let column = |n: usize| format!("{}{n}", "long".repeat(75));
    let mut fitted = 0;
    for conditions in (40..).step_by(5) {
        // Conditions that hold and bind no value.
        let group = |of: &[usize]| {
            let empty = |n: &usize| PolicyExpr::IsNull {
                column: column(n % 4),
            };
            PolicyExpr::or(of.iter().map(empty).collect())
        };
        let all: Vec<usize> = (0..conditions).collect();
        let mut up: Vec<_> = all.chunks(20).map(group).collect();
        up.push(PolicyExpr::inherits(Operation::Select, "parent"));
        let rule = PolicyExpr::or(vec![session_eq("name", &ME), PolicyExpr::and(up)]);
        let mut folders = TableSchemaBuilder::new("folders")
            .nullable_fk_column("parent", "folders")
            .nullable_column("name", ColumnType::Text);
        for n in 0..4 {
            folders = folders.nullable_column(&column(n), ColumnType::Text);
        }
        let folders = folders.policies(
            read_and_allow_all_writes(rule).with_history(jazz::tools::HistoryPolicy::All),
        );
        let db = authority(JazzSchema::new(&SchemaBuilder::new().table(folders).build()).unwrap());
        let folder = |n: usize| {
            let name = (n == 0).then(|| Value::String(user(0).principal_parts().1));
            let parent = (n > 0).then(|| Value::Uuid(id(3, n - 1).0));
            BTreeMap::from([
                ("name".to_owned(), maybe(name)),
                ("parent".to_owned(), maybe(parent)),
            ])
        };
        for n in 0..3 {
            insert(&db, "folders", id(3, n), folder(n));
        }
        let past = moment();
        for n in 0..3 {
            block_on(db.update("folders", id(3, n), folder(n), Default::default())).unwrap();
        }
        let query = db.prepare_query(&Query::from("folders")).unwrap();
        let [before, now] = [false, true].map(|by_id| {
            with_past_rows_once(by_id, || {
                let options = ReadOpts::for_read_tier(ReadTier::LocalOnly).as_of(past);
                let rows = block_on(db.all_for_identity(&query, options, user(0)));
                rows.map(|rows| rows.len()).map_err(|error| error.code)
            })
        });
        if before.is_err() {
            break;
        }
        assert_eq!((before, now), (Ok(3), Ok(3)), "{conditions} conditions");
        fitted = conditions;
    }
    assert!(fitted > 40, "a rule that fits was not among them");
    println!("{fitted} conditions fit");
}

/// Managed storage limits how long and how deep a statement is, and how many
/// values it takes. A rule that follows parents and fits all three where past
/// rows are read as for any table still does where they are found by their id:
/// every combination of [`Large`], in growing sizes until none fits.
/// `JAZZ_PAST_RULES_SCHEMAS` is how many of them (default 8), `JAZZ_SEED` picks
/// one.
#[cfg(feature = "durable-object-limits")]
#[test]
fn a_large_rule_that_follows_parents_keeps_fitting() {
    let number = |name| {
        std::env::var(name)
            .ok()
            .map(|n| n.parse::<usize>().unwrap())
    };
    let some = number("JAZZ_PAST_RULES_SCHEMAS").unwrap_or(8).min(LARGE);
    let chosen: Vec<_> = match number("JAZZ_SEED") {
        Some(one) => vec![one % LARGE],
        // Prime to their number, so that they come from all over.
        None => (0..some).map(|n| n * 101 % LARGE).collect(),
    };
    let next = std::sync::atomic::AtomicUsize::new(0);
    let done = std::sync::Mutex::new(Fitted::default());
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let worker = std::thread::Builder::new().stack_size(64 << 20);
            let work = || {
                while let Some(n) =
                    chosen.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
                {
                    large_chains(&Large::nth(*n), &done);
                }
            };
            worker.spawn_scoped(scope, work).unwrap();
        }
    });
    let done = done.into_inner().unwrap();
    println!("{done:?}");
    if chosen.len() >= 8 {
        assert!(done.fit > 200 && done.by_id > 200, "{done:?}");
        assert!(done.limits.len() > 1, "{done:?}");
    }
}

/// What a rule that follows parents is made of, for each size.
#[cfg(feature = "durable-object-limits")]
#[derive(Debug)]
struct Large {
    /// Which of the [`LARGE`] it is, for `JAZZ_SEED`.
    n: usize,
    /// Conditions on a column being set, unset or equal to a value, or that
    /// the reader is a member.
    condition: usize,
    /// All of them, any, by turns inside each other, in groups, or negated.
    joined: usize,
    /// Before the parent's rule, beside it as ways in, or both.
    place: usize,
    long_names: bool,
    /// Whether the history rule shows everything, not the default.
    all_history: bool,
}

#[cfg(feature = "durable-object-limits")]
const LARGE: usize = 4 * 5 * 3 * 2 * 2;

/// How many reads fitted before, and of these by id, too long for that, and
/// how many fit only now; what the ones that no longer fitted ran into.
#[cfg(feature = "durable-object-limits")]
#[derive(Debug, Default)]
struct Fitted {
    fit: usize,
    by_id: usize,
    fell_back: usize,
    only_now: usize,
    limits: BTreeMap<String, usize>,
}

#[cfg(feature = "durable-object-limits")]
impl Large {
    fn nth(n: usize) -> Self {
        Self {
            n,
            condition: n % 4,
            joined: n / 4 % 5,
            place: n / 20 % 3,
            long_names: n / 60 % 2 == 1,
            all_history: n / 120 == 1,
        }
    }

    fn column(&self, n: usize) -> String {
        let long = if self.long_names { "long" } else { "" };
        format!("c{}{}", long.repeat(30), n % 8)
    }

    fn rule(&self, size: usize) -> PolicyExpr {
        let one = |n: usize| {
            let column = self.column(n);
            match self.condition {
                0 => PolicyExpr::IsNotNull { column },
                1 => PolicyExpr::not(PolicyExpr::IsNull { column }),
                2 => {
                    let value = jazz::tools::Value::Text(format!("set{}", n % 2));
                    PolicyExpr::eq_literal(column, value)
                }
                _ => exists(
                    "members",
                    vec![outer_eq("org", "org"), session_eq("name", &ME)],
                ),
            }
        };
        let conditions = || match self.joined {
            0 => PolicyExpr::and((0..size).map(one).collect()),
            1 => PolicyExpr::or((0..size).map(one).collect()),
            2 => (1..size).fold(one(0), |inner, n| match n % 2 {
                0 => PolicyExpr::and(vec![inner, one(n)]),
                _ => PolicyExpr::or(vec![inner, one(n)]),
            }),
            3 => {
                let all: Vec<_> = (0..size).collect();
                let any = |of: &[usize]| PolicyExpr::or(of.iter().map(|n| one(*n)).collect());
                PolicyExpr::and(all.chunks(4).map(any).collect())
            }
            _ => (1..size).fold(one(0), |inner, n| {
                PolicyExpr::not(PolicyExpr::and(vec![inner, one(n)]))
            }),
        };
        let up = PolicyExpr::inherits(Operation::Select, "parent");
        let mut ways = vec![session_eq("name", &ME)];
        if self.place > 0 {
            ways.push(conditions());
        }
        ways.push(match self.place {
            1 => up,
            _ => PolicyExpr::and(vec![conditions(), up]),
        });
        PolicyExpr::or(ways)
    }

    fn schema(&self, size: usize) -> JazzSchema {
        let mut folders = TableSchemaBuilder::new("folders")
            .column("org", ColumnType::BigInt)
            .column("name", ColumnType::Text)
            .nullable_fk_column("parent", "folders");
        for n in 0..8 {
            folders = folders.nullable_column(&self.column(n), ColumnType::Text);
        }
        let mut policies = read_and_allow_all_writes(self.rule(size));
        if self.all_history {
            policies = policies.with_history(jazz::tools::HistoryPolicy::All);
        }
        let members = TableSchemaBuilder::new("members")
            .column("org", ColumnType::BigInt)
            .column("name", ColumnType::Text);
        let orgs = TableSchemaBuilder::new("orgs").column("name", ColumnType::Text);
        let builder = SchemaBuilder::new()
            .table(orgs.policies(allow_all_policies()))
            .table(members.policies(allow_all_policies()))
            .table(folders.policies(policies));
        JazzSchema::new(&builder.build()).unwrap()
    }
}

#[cfg(feature = "durable-object-limits")]
fn large_chains(large: &Large, done: &std::sync::Mutex<Fitted>) {
    // A schema keeps each combination of ways into such groups as a rule of its
    // own: 4,096 of them at this size, and four times as many a group later.
    let most = match (large.condition, large.joined) {
        (3, 3) => 24,
        _ => 200,
    };
    for size in 1..=most {
        let schema = large.schema(size);
        let db = authority(schema.clone());
        let name = |n: usize| {
            let name = Value::String(user(n).principal_parts().1);
            ("name".to_owned(), name)
        };
        let org = || ("org".to_owned(), Value::I64(1));
        insert(&db, "members", id(2, 0), BTreeMap::from([org(), name(0)]));
        // Two chains, the first below the user's folder.
        for n in 0..6 {
            let parent = (n > 1).then(|| Value::Uuid(id(3, n - 2).0));
            let mut cells = BTreeMap::from([org(), name(usize::from(n > 0))]);
            cells.insert("parent".to_owned(), maybe(parent));
            for n in 0..8 {
                let set = maybe(Some(Value::String(format!("set{}", n % 2))));
                cells.insert(large.column(n), set);
            }
            insert(&db, "folders", id(3, n), cells);
        }
        let own = Connected::begin(&db, &schema, 0);
        let past = moment();
        let mut any = false;
        let mut compare = |what: &str, read: &dyn Fn() -> Result<Vec<String>, ErrorCode>| {
            let before = with_past_rows_once(false, read);
            take_past_forms();
            take_compiled_again();
            let now = with_past_rows_once(true, read);
            let ([_, by_id, _], again) = (take_past_forms(), take_compiled_again());
            let mut done = done.lock().unwrap();
            match (&before, &now) {
                (Ok(_), _) => {
                    assert_eq!(now, before, "{large:?}, size {size}, {what}");
                    any = true;
                    done.fit += 1;
                    done.by_id += usize::from(by_id > 0 && again == 0);
                    done.fell_back += usize::from(again > 0);
                }
                (Err(_), Ok(_)) => done.only_now += 1,
                (Err(_), Err(_)) => {}
            }
        };
        compare("a transaction", &|| own.read(&db, "folders"));
        let query = db.prepare_query(&Query::from("folders")).unwrap();
        let error = std::cell::RefCell::new(None);
        let as_of = |options: &dyn Fn() -> ReadOpts| {
            let rows = block_on(db.all_for_identity(&query, options(), user(0)));
            let rows = rows.map_err(|failed| {
                let limit = ["too large", "too long", "variable number", "parser stack"];
                let limit = limit.iter().find(|limit| failed.message.contains(**limit));
                let limit = limit.map_or(failed.message.clone(), |limit| (*limit).to_owned());
                *error.borrow_mut() = Some(limit);
                failed.code
            })?;
            let row = |row: &CurrentRow| format!("{:?}", row.row_uuid());
            Ok(rows.iter().map(row).collect())
        };
        // One change the past doesn't see, and one it names.
        let moved =
            |n| BTreeMap::from([("parent".to_owned(), maybe(Some(Value::Uuid(id(3, n).0))))]);
        block_on(db.update("folders", id(3, 4), moved(1), UpdateOptions::default())).unwrap();
        let named = Device::new(&db, schema).update(&db, "folders", id(3, 3), moved(0));
        compare("the past", &|| {
            as_of(&|| ReadOpts::for_read_tier(ReadTier::LocalOnly).as_of(past))
        });
        compare("a snapshot", &|| as_of(&|| within(past, &[named])));
        if !any {
            let mut done = done.lock().unwrap();
            let limit = error.take().unwrap_or_default();
            *done.limits.entry(limit).or_insert(0) += 1;
            return;
        }
    }
    assert!(most < 200, "{large:?} always fits");
    let mut done = done.lock().unwrap();
    *done.limits.entry("too many ways".to_owned()).or_insert(0) += 1;
}
