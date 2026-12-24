//! Read workers (`jazz::db::read_pool`): reads served beside a file
//! store's writer, each on a read-only connection of its own. A read held
//! on one worker holds up neither the writer nor reads on the others; a
//! read sees every write committed before it was handed over; a worker's
//! caches follow the writer's schema changes; cancelled, failing and
//! writing reads end without touching the store.
//!
//! Interleavings are fixed with the pool's pinned hook (a worker waits
//! there, its snapshot pinned, until the test lets it go) and with the
//! pool's wake callback, never with timing.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};

use jazz::db::read_pool::{ReadOutcome, ReadPool, ReadPoolConfig, ReadPoolTuning, ReadTicket};
use jazz::db::{AsOf, CurrentRow, Db, DbConfig, DbIdentity, FileOptions, ReadOpts, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{IndexOp, MatchMode, OrderDirection, Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnType, HistoryPolicy, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder,
};

use crate::common::{allow_all_policies, compile_schema};

fn items() -> TableSchemaBuilder {
    TableSchemaBuilder::new("items")
        .column("label", ColumnType::Text)
        .policies(allow_all_policies())
}

fn v1() -> JazzSchema {
    compile_schema(&SchemaBuilder::new().table(items()).build())
}

/// v1 and a `notes` table.
fn v2() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(items())
            .table(
                TableSchemaBuilder::new("notes")
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn config(schema: JazzSchema) -> DbConfig {
    DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([1; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("jazz-read-pool-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

fn insert(db: &Db, table: &str, column: &str, value: &str) {
    block_on(db.insert(
        table,
        BTreeMap::from([(column.to_owned(), Value::String(value.to_owned()))]),
        Default::default(),
    ))
    .unwrap();
}

/// The labels of every item, sorted.
fn labels(db: &Db) -> Vec<String> {
    let prepared = db.prepare_query(&Query::from("items")).unwrap();
    let mut labels: Vec<String> = block_on(db.all(&prepared, ReadOpts::default()))
        .unwrap()
        .into_iter()
        .map(|row| match row.cell("label") {
            Some(Value::String(label)) => label,
            other => panic!("label: {other:?}"),
        })
        .collect();
    labels.sort();
    labels
}

/// A writer on a fresh file store and a pool of `workers` on it, whose
/// workers open as the writer did. `woken` hears each finished read.
struct Fixture {
    pool: ReadPool,
    woken: Receiver<()>,
    writer: Db,
    path: PathBuf,
}

impl Fixture {
    fn new(name: &str, workers: usize) -> Self {
        Self::with_schema(name, workers, v1)
    }

    /// A fixture whose writer and workers open under `schema()`.
    fn with_schema(name: &str, workers: usize, schema: fn() -> JazzSchema) -> Self {
        Self::with_tuning(name, workers, schema, ReadPoolTuning::default())
    }

    /// A fixture whose pool runs with `tuning`.
    fn with_tuning(
        name: &str,
        workers: usize,
        schema: fn() -> JazzSchema,
        tuning: ReadPoolTuning,
    ) -> Self {
        let path = scratch(name);
        let writer =
            block_on(Db::open_at(config(schema()), &path, FileOptions::default())).unwrap();
        let generation = writer.track_cache_generation().unwrap();
        let (wake, woken) = channel();
        let wake = Mutex::new(wake);
        let pool = ReadPool::start_with(
            &path,
            None,
            generation,
            ReadPoolConfig {
                workers,
                cache_kib: 1024,
                name: "jazz-read-test".to_owned(),
            },
            tuning,
            Arc::new(move |file| block_on(Db::open_file(config(schema()), file))),
            Arc::new(move || {
                let _ = wake.lock().unwrap().send(());
            }),
        )
        .unwrap();
        Self {
            pool,
            woken,
            writer,
            path,
        }
    }

    /// The file's `PRAGMA schema_version`.
    fn schema_version(&self) -> i64 {
        rusqlite::Connection::open(&self.path)
            .unwrap()
            .query_row("PRAGMA schema_version", [], |row| row.get(0))
            .unwrap()
    }

    /// Wait for `ticket`'s outcome.
    fn wait<R: Send + 'static>(&self, ticket: &ReadTicket<R>) -> ReadOutcome<R> {
        loop {
            if let Some(outcome) = ticket.take() {
                return outcome;
            }
            self.woken.recv().expect("the pool is running");
        }
    }

    /// Wait for `ticket`'s value and the position it was read at.
    fn done<R: Send + 'static>(&self, ticket: &ReadTicket<R>) -> (R, u64) {
        match self.wait(ticket) {
            ReadOutcome::Done { value, at } => (value, at),
            ReadOutcome::NeedsWriter => panic!("the read needed the writer"),
            ReadOutcome::Failed(error) | ReadOutcome::Unavailable(error) => {
                panic!("the read failed: {error}")
            }
        }
    }
}

/// Holds the first read a worker pins at the pinned hook until released;
/// later reads pass.
struct Hold {
    pinned: Receiver<()>,
    release: Sender<()>,
}

fn hold_first(pool: &ReadPool) -> Hold {
    let (pinned_tx, pinned) = channel();
    let (release, release_rx) = channel::<()>();
    let first = Mutex::new(Some((pinned_tx, release_rx)));
    pool.set_pinned_hook_for_test(Some(Arc::new(move || {
        let held = first.lock().unwrap().take();
        if let Some((pinned, release)) = held {
            pinned.send(()).unwrap();
            let _ = release.recv();
        }
    })));
    Hold { pinned, release }
}

/// alice's read is held on one worker, its snapshot pinned. Meanwhile the
/// writer commits bob's item, and carol's read on the other worker
/// finishes and sees it. Released, alice's read answers as of its
/// snapshot, before bob's write, at an earlier position than carol's.
///
/// ```text
/// worker 0: alice ──pin──────── held ─────────────── release ──► [a]
/// writer  :           insert b ─┐
/// worker 1:                     └─ carol ──► [a, b]
/// ```
#[test]
fn a_held_read_holds_up_neither_the_writer_nor_other_reads() {
    let fixture = Fixture::new("held", 2);
    insert(&fixture.writer, "items", "label", "a");
    let hold = hold_first(&fixture.pool);
    let alice = fixture.pool.submit(labels);
    hold.pinned.recv().unwrap();

    insert(&fixture.writer, "items", "label", "b");
    let carol = fixture.pool.submit(labels);
    let (carol_saw, carol_at) = fixture.done(&carol);
    assert_eq!(carol_saw, ["a", "b"]);

    hold.release.send(()).unwrap();
    let (alice_saw, alice_at) = fixture.done(&alice);
    assert_eq!(alice_saw, ["a"]);
    assert!(alice_at < carol_at, "{alice_at} < {carol_at}");
}

/// Every write that returned before a read was handed over is in its
/// snapshot, on every worker: a client's read after its own write sees it.
#[test]
fn a_read_sees_every_write_committed_before_it_was_handed_over() {
    let fixture = Fixture::new("read-your-writes", 3);
    let mut expected = Vec::new();
    for n in 0..12 {
        let label = format!("i{n:02}");
        insert(&fixture.writer, "items", "label", &label);
        expected.push(label);
        let (saw, _) = fixture.done(&fixture.pool.submit(labels));
        assert_eq!(saw, expected);
    }
}

/// A cancelled read ends with no outcome, whether it was still queued or
/// already running, and its worker serves the next read.
#[test]
fn a_cancelled_read_has_no_outcome_and_frees_its_worker() {
    let fixture = Fixture::new("cancel", 1);
    insert(&fixture.writer, "items", "label", "a");
    let hold = hold_first(&fixture.pool);
    let running = fixture.pool.submit(labels);
    hold.pinned.recv().unwrap();
    let queued = fixture.pool.submit(labels);

    drop(queued);
    running.cancel();
    hold.release.send(()).unwrap();

    let (saw, _) = fixture.done(&fixture.pool.submit(labels));
    assert_eq!(saw, ["a"]);
    assert!(running.take().is_none());
    assert_eq!(fixture.pool.stats().cancelled, 2);
}

/// A read that would write is handed back for the writer to run: the
/// worker's connection refuses the write, and the store is unchanged.
#[test]
fn a_read_that_would_write_is_handed_back_to_the_writer() {
    let fixture = Fixture::new("would-write", 1);
    let ticket = fixture.pool.submit(|db: &Db| {
        let _ = block_on(db.insert(
            "items",
            BTreeMap::from([("label".to_owned(), Value::String("x".to_owned()))]),
            Default::default(),
        ));
    });
    assert!(matches!(fixture.wait(&ticket), ReadOutcome::NeedsWriter));
    assert!(labels(&fixture.writer).is_empty());
    assert_eq!(fixture.pool.stats().needs_writer, 1);
}

/// A worker's caches follow the writer: once the writer admits v2 (a new
/// table), a read handed over afterwards serves v2 sessions and its
/// table, though the worker opened before v2 existed.
#[test]
fn a_worker_opened_before_a_schema_change_serves_it_afterwards() {
    let fixture = Fixture::new("schema-change", 1);
    // The worker opens now, under v1 alone.
    let (saw, _) = fixture.done(&fixture.pool.submit(labels));
    assert!(saw.is_empty());
    let opened = fixture.pool.stats().opened;

    block_on(fixture.writer.admit_schema_with_lenses(v2(), &[])).unwrap();
    let version = v2().version_id();
    let v2_writer = block_on(fixture.writer.pinned_view(version, None))
        .unwrap()
        .expect("v2 is admitted");
    insert(&v2_writer, "notes", "body", "hello");

    let ticket = fixture.pool.submit(move |db: &Db| {
        let db = block_on(db.pinned_view(version, None))
            .unwrap()
            .expect("the worker knows v2");
        let prepared = db.prepare_query(&Query::from("notes")).unwrap();
        block_on(db.all(&prepared, ReadOpts::default()))
            .unwrap()
            .len()
    });
    assert_eq!(fixture.done(&ticket).0, 1);
    assert!(fixture.pool.stats().opened > opened, "the worker reopened");
}

/// A read that panics fails alone: the next read on the same worker is
/// served, on a freshly opened store.
#[test]
fn a_panicking_read_fails_alone() {
    let fixture = Fixture::new("panic", 1);
    insert(&fixture.writer, "items", "label", "a");
    let ticket = fixture.pool.submit(|_: &Db| -> () { panic!("boom") });
    match fixture.wait(&ticket) {
        ReadOutcome::Failed(error) => assert!(error.message.contains("boom"), "{error}"),
        other => panic!("expected a failure, got {other:?}"),
    }
    let (saw, _) = fixture.done(&fixture.pool.submit(labels));
    assert_eq!(saw, ["a"]);
}

/// Dropping the pool joins its workers and closes their connections, a
/// held read's included, so the writer's close checkpoints the WAL away.
#[test]
fn dropping_the_pool_lets_the_writer_close_cleanly() {
    let fixture = Fixture::new("close", 2);
    insert(&fixture.writer, "items", "label", "a");
    let hold = hold_first(&fixture.pool);
    let held = fixture.pool.submit(labels);
    hold.pinned.recv().unwrap();
    let Fixture {
        pool, writer, path, ..
    } = fixture;
    // The held read is cancelled, then released; the pool's drop joins it.
    held.cancel();
    drop(hold.release);
    drop(pool);
    assert!(held.take().is_none());
    drop(writer);
    assert!(!wal(&path).exists(), "the last close checkpointed the WAL");
}

fn wal(path: &Path) -> PathBuf {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    PathBuf::from(wal)
}

/// Row writes leave a worker's caches as they are: a worker serving reads
/// between a stream of ordinary inserts opens its store once.
#[test]
fn row_writes_do_not_reopen_a_worker() {
    let fixture = Fixture::new("row-writes", 1);
    for n in 0..20 {
        insert(&fixture.writer, "items", "label", &format!("i{n:02}"));
        let (saw, _) = fixture.done(&fixture.pool.submit(labels));
        assert_eq!(saw.len(), n + 1);
    }
    assert_eq!(fixture.pool.stats().opened, 1);
}

/// A worker measures its schema and statement memory when it opens, not at
/// each read (SQLite walks the whole schema for it, so with many tables it
/// would cost far more than a small read); a schema change opens the store
/// again, which measures again.
#[test]
fn reads_do_not_measure_the_schema_each_time() {
    let fixture = Fixture::new("measured", 1);
    for n in 0..20 {
        insert(&fixture.writer, "items", "label", &format!("i{n:02}"));
        fixture.done(&fixture.pool.submit(labels));
        assert!(fixture.pool.worker_memory()[0] > 0);
    }
    assert_eq!(fixture.pool.stats().measured, 1);
    block_on(fixture.writer.admit_schema_with_lenses(v2(), &[])).unwrap();
    fixture.done(&fixture.pool.submit(labels));
    let stats = fixture.pool.stats();
    assert_eq!((stats.opened, stats.measured), (2, 2));
}

// ---- caches across a writer's transaction, and failures outside a read ----

/// v1 with one more enum variant on `items.kind`: a new schema version
/// whose admission changes no table (no DDL, so `schema_version` stays).
fn kinds(variants: &[&str]) -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(items().column(
                "kind",
                ColumnType::Enum {
                    variants: variants.iter().map(|v| (*v).to_owned()).collect(),
                },
            ))
            .build(),
    )
}

/// A worker that (re)opens while the writer's transaction admitting a new
/// version is in flight loads its caches without it, as its snapshot is.
/// Once the admission commits, its next read reopens and serves the new
/// version: the caches it loaded mid-transaction are not kept.
///
/// ```text
/// writer : admit v1b ─ (counted, not committed) ───────────── commit
/// worker :                 read ──► no v1b (its snapshot)           read ──► v1b
/// ```
#[test]
fn caches_loaded_during_a_writers_transaction_are_not_kept_after_it() {
    let fixture = Fixture::with_schema("mid-transaction", 1, || kinds(&["a"]));
    let v1b = kinds(&["a", "b"]).version_id();
    let knows_v1b = move |db: &Db| block_on(db.pinned_view(v1b, None)).unwrap().is_some();
    // The tables a first write makes lazily exist before: the admission
    // runs no DDL, which would reopen the worker anyway.
    block_on(fixture.writer.insert(
        "items",
        BTreeMap::from([
            ("label".to_owned(), Value::String("a".to_owned())),
            ("kind".to_owned(), Value::String("a".to_owned())),
        ]),
        Default::default(),
    ))
    .unwrap();
    assert!(!fixture.done(&fixture.pool.submit(knows_v1b)).0);
    let schema_version = fixture.schema_version();

    let change = jazz::catalogue::CatalogueChange {
        admit: vec![(kinds(&["a", "b"]), vec![])],
        ..Default::default()
    };
    let during = std::cell::Cell::new(None);
    block_on(
        fixture
            .writer
            .apply_catalogue_checked(change, &[], async |_| {
                during.set(Some(fixture.done(&fixture.pool.submit(knows_v1b)).0));
                Ok(())
            }),
    )
    .unwrap();
    assert_eq!(during.get(), Some(false), "the snapshot holds no v1b yet");
    assert_eq!(fixture.schema_version(), schema_version, "no DDL");
    assert!(
        block_on(fixture.writer.pinned_view(v1b, None))
            .unwrap()
            .is_some()
    );

    assert!(
        fixture.done(&fixture.pool.submit(knows_v1b)).0,
        "the worker serves v1b once it committed"
    );
}

/// A panic opening a worker's store (outside any read) hands the read it
/// was opening for back unrun and faults the pool, as an open that errs
/// does; the worker serves the next read, and the fault clears.
#[test]
fn a_panic_while_opening_hands_that_read_back() {
    let path = scratch("open-panic");
    let writer = block_on(Db::open_at(config(v1()), &path, FileOptions::default())).unwrap();
    insert(&writer, "items", "label", "a");
    let generation = writer.track_cache_generation().unwrap();
    let (wake, woken) = channel();
    let wake = Mutex::new(wake);
    let panics = std::sync::atomic::AtomicBool::new(true);
    let pool = ReadPool::start(
        &path,
        None,
        generation,
        ReadPoolConfig {
            workers: 1,
            cache_kib: 1024,
            name: "jazz-read-test".to_owned(),
        },
        Arc::new(move |file| {
            if panics.swap(false, std::sync::atomic::Ordering::AcqRel) {
                panic!("the host could not open");
            }
            block_on(Db::open_file(config(v1()), file))
        }),
        Arc::new(move || {
            let _ = wake.lock().unwrap().send(());
        }),
    )
    .unwrap();
    let fixture = Fixture {
        pool,
        woken,
        writer,
        path,
    };
    match fixture.wait(&fixture.pool.submit(labels)) {
        ReadOutcome::Unavailable(error) => {
            assert!(error.message.contains("could not open"), "{error}")
        }
        other => panic!("expected the read back unrun, got {other:?}"),
    }
    assert!(
        fixture.pool.fault().is_some(),
        "a failed open faults the pool"
    );
    assert_eq!(fixture.done(&fixture.pool.submit(labels)).0, ["a"]);
    assert_eq!(fixture.pool.fault(), None, "and opening again clears it");
}

/// Writes a client makes as its own node (thin clients' origin writes,
/// which claim the node) leave a worker's caches as they are.
#[test]
fn origin_writes_do_not_reopen_a_worker() {
    use jazz::db::{InsertOptions, WriteIdentity};
    use jazz::time::TxTime;
    use jazz::tx::TxId;
    let fixture = Fixture::new("origin-writes", 1);
    let user = AuthorSubject::for_test_bytes([3; 16]);
    let client = NodeUuid::from_bytes([
        b'j', b'z', b'R', b'B', 0, 0, 0x80, 0, 0x80, 0, 0, 0, 0, 0, 0, 1,
    ]);
    let write = |n: u64| {
        block_on(
            fixture
                .writer
                .write_as_origin(TxId::new(TxTime(n), client), &user, async |db| {
                    db.insert(
                        "items",
                        BTreeMap::from([("label".to_owned(), Value::String(format!("i{n:02}")))]),
                        InsertOptions {
                            identity: WriteIdentity::session(user, Default::default()),
                            ..Default::default()
                        },
                    )
                    .await
                }),
        )
        .unwrap();
    };
    // The first claims the node and interns the user: caches may change.
    write(1);
    let (saw, _) = fixture.done(&fixture.pool.submit(labels));
    assert_eq!(saw.len(), 1);
    let opened = fixture.pool.stats().opened;
    for n in 2..12 {
        write(n);
        let (saw, _) = fixture.done(&fixture.pool.submit(labels));
        assert_eq!(saw.len(), n as usize);
    }
    assert_eq!(fixture.pool.stats().opened, opened);
}

// ---- history rules and past reads on a worker ----

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn bob() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xb0; 16])
}

/// `column = session.identity.subject`.
fn is_me(column: &str) -> PolicyExpr {
    PolicyExpr::eq_session(column, vec!["identity".into(), "subject".into()])
}

/// Notes the owner and the reviewer read, under the history rule
/// `history`.
fn notes(history: HistoryPolicy) -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("owner", ColumnType::Text)
                    .column("reviewer", ColumnType::Text)
                    .column("title", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::Or(vec![is_me("owner"), is_me("reviewer")]))
                            .with_insert(PolicyExpr::True)
                            .with_update(Some(PolicyExpr::True), PolicyExpr::True)
                            .with_history(history),
                    ),
            )
            .build(),
    )
}

fn note() -> RowUuid {
    RowUuid::from_bytes([1; 16])
}

fn note_cells(
    owner: AuthorSubject,
    reviewer: Option<AuthorSubject>,
    title: &str,
) -> BTreeMap<String, Value> {
    let subject = |author: AuthorSubject| author.principal_parts().1;
    BTreeMap::from([
        ("owner".to_owned(), Value::String(subject(owner))),
        (
            "reviewer".to_owned(),
            Value::String(reviewer.map_or(String::new(), subject)),
        ),
        ("title".to_owned(), Value::String(title.to_owned())),
    ])
}

fn titles(rows: Vec<CurrentRow>) -> Vec<String> {
    rows.iter()
        .map(|row| match row.cell("title") {
            Some(Value::String(title)) => title,
            other => panic!("title: {other:?}"),
        })
        .collect()
}

/// A schema, made afresh for each [`Db`] that opens under it.
type Schema = fn() -> JazzSchema;

/// What alice and bob each read of the note: its history, the note now,
/// and the note as of `past` (Unix ms), or why a read was refused.
type Reads = Vec<Result<Vec<String>, String>>;

fn history_reads(db: &Db, past: u64) -> Reads {
    let history = Query::from("history.notes")
        .filter(eq(col("id"), lit(Value::Uuid(note().0))))
        .order_by("$acceptedAt", OrderDirection::Asc);
    let now = Query::from("notes");
    let mut reads = Vec::new();
    for who in [alice(), bob()] {
        for (query, opts) in [
            (&history, ReadOpts::default()),
            (&now, ReadOpts::default()),
            (
                &now,
                ReadOpts {
                    as_of: Some(AsOf::Time(past)),
                    ..Default::default()
                },
            ),
        ] {
            let prepared = db.prepare_query(query).unwrap();
            reads.push(
                block_on(db.all_for_identity(&prepared, opts, who))
                    .map(titles)
                    .map_err(|error| error.message),
            );
        }
    }
    reads
}

/// Each history rule lists the same versions to the same people on a
/// worker as on the writer, and a read as of a past position sees the
/// same state: alice wrote a draft, gave it bob to review, then gave him
/// the note (he stays its reviewer).
#[test]
fn history_rules_and_past_reads_answer_the_same_on_a_worker() {
    let schemas: [(&str, Schema); 3] = [
        ("history-none", || notes(HistoryPolicy::None)),
        ("history-all", || notes(HistoryPolicy::All)),
        ("history-reviewer", || {
            notes(HistoryPolicy::Rule(is_me("reviewer")))
        }),
    ];
    for (name, schema) in schemas {
        let fixture = Fixture::with_schema(name, 1, schema);
        let writer = &fixture.writer;
        block_on(writer.insert(
            "notes",
            note_cells(alice(), None, "draft"),
            jazz::db::InsertOptions {
                row_id: Some(note()),
                ..Default::default()
            },
        ))
        .unwrap();
        // A millisecond of its own between the draft and the edits.
        let ms = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
        };
        let drafted = ms();
        while ms() <= drafted + 1 {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let past = drafted + 1;
        while ms() <= past + 1 {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        for cells in [
            note_cells(alice(), Some(bob()), "for review"),
            note_cells(bob(), Some(bob()), "his"),
        ] {
            block_on(writer.update("notes", note(), cells, Default::default())).unwrap();
        }
        let on_writer = history_reads(writer, past);
        // Under `readHistory: none` no one reads the past.
        let reads_draft = on_writer.iter().any(|read| {
            read.as_ref()
                .is_ok_and(|titles| titles.contains(&"draft".to_owned()))
        });
        assert_eq!(reads_draft, name != "history-none", "{name}: {on_writer:?}");
        let (on_worker, _) =
            fixture.done(&fixture.pool.submit(move |db: &Db| history_reads(db, past)));
        assert_eq!(on_worker, on_writer, "{name}");
    }
}

/// A pool with `workers`, of which `allowed` may hold a connection.
fn allowing(name: &str, workers: usize, allowed: usize) -> Fixture {
    Fixture::with_tuning(
        name,
        workers,
        v1,
        ReadPoolTuning {
            allowance: Arc::new(AtomicUsize::new(allowed)),
            ..ReadPoolTuning::default()
        },
    )
}

/// The allowance caps open connections: with one allowed of two workers,
/// a read submitted while the first is held waits for that worker rather
/// than opening the idle second one.
#[test]
fn the_allowance_caps_open_connections() {
    let fixture = allowing("allowance-caps", 2, 1);
    insert(&fixture.writer, "items", "label", "a");
    let hold = hold_first(&fixture.pool);
    let first = fixture.pool.submit(labels);
    hold.pinned.recv().unwrap();
    let second = fixture.pool.submit(labels);
    hold.release.send(()).unwrap();
    assert_eq!(fixture.done(&first).0, ["a"]);
    assert_eq!(fixture.done(&second).0, ["a"]);
    assert_eq!(
        fixture.pool.stats().opened,
        1,
        "the second worker never opened"
    );
    assert_eq!(fixture.pool.usage().open(), 1);
}

/// At an allowance of 0 a read submitted anyway (one queued as the
/// allowance fell) is still served, by the first worker, which then
/// closes its connection.
#[test]
fn a_read_submitted_at_no_allowance_runs_and_its_worker_closes() {
    let fixture = allowing("allowance-none", 2, 0);
    insert(&fixture.writer, "items", "label", "a");
    let read = fixture.pool.submit(labels);
    assert_eq!(fixture.done(&read).0, ["a"]);
    assert_eq!(fixture.pool.stats().opened, 1);
    assert_eq!(fixture.pool.usage().open(), 0);
}

/// Lowering the allowance while reads queue hands them to the workers it
/// still admits.
#[test]
fn reads_queued_as_the_allowance_falls_run_on_admitted_workers() {
    let allowance = Arc::new(AtomicUsize::new(2));
    let fixture = Fixture::with_tuning(
        "allowance-falls",
        2,
        v1,
        ReadPoolTuning {
            allowance: Arc::clone(&allowance),
            ..ReadPoolTuning::default()
        },
    );
    insert(&fixture.writer, "items", "label", "a");
    let hold = hold_first(&fixture.pool);
    let first = fixture.pool.submit(labels);
    hold.pinned.recv().unwrap();
    allowance.store(1, Ordering::Relaxed);
    let queued: Vec<_> = (0..3).map(|_| fixture.pool.submit(labels)).collect();
    hold.release.send(()).unwrap();
    assert_eq!(fixture.done(&first).0, ["a"]);
    for read in &queued {
        assert_eq!(fixture.done(read).0, ["a"]);
    }
    assert!(fixture.pool.usage().open() <= 1);
}

/// A worker's idle time counts from when its read ended: one whose read
/// took longer than the idle-close time keeps its connection after it.
#[test]
fn a_long_read_does_not_count_as_idle_time() {
    const IDLE: std::time::Duration = std::time::Duration::from_millis(600);
    let fixture = Fixture::with_tuning(
        "idle-from-end",
        1,
        v1,
        ReadPoolTuning {
            idle_close: IDLE,
            ..ReadPoolTuning::default()
        },
    );
    insert(&fixture.writer, "items", "label", "a");
    let hold = hold_first(&fixture.pool);
    let read = fixture.pool.submit(labels);
    hold.pinned.recv().unwrap();
    std::thread::sleep(IDLE * 2);
    hold.release.send(()).unwrap();
    assert_eq!(fixture.done(&read).0, ["a"]);
    std::thread::sleep(IDLE / 4);
    assert_eq!(
        fixture.pool.usage().open(),
        1,
        "still open after the long read"
    );
}

/// Reads keep being answered while the allowance moves under them, with
/// workers that go cold after each read (so an idle worker waits until
/// it is woken): a read handed to a worker the allowance no longer admits
/// by the time it wakes goes on to an admitted one.
#[test]
fn reads_are_answered_while_the_allowance_moves() {
    let allowance = Arc::new(AtomicUsize::new(2));
    let fixture = Fixture::with_tuning(
        "allowance-moves",
        3,
        v1,
        ReadPoolTuning {
            idle_close: std::time::Duration::ZERO,
            allowance: Arc::clone(&allowance),
        },
    );
    insert(&fixture.writer, "items", "label", "a");
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mover = {
        let (allowance, stop) = (Arc::clone(&allowance), Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut n = 0usize;
            while !stop.load(Ordering::Relaxed) {
                allowance.store(1 + n % 3, Ordering::Relaxed);
                n += 1;
                std::thread::yield_now();
            }
        })
    };
    for _ in 0..2000 {
        let read = fixture.pool.submit(labels);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let outcome = loop {
            if let Some(outcome) = read.take() {
                break outcome;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "a read was left waiting: {:?} open {} allowance {}",
                fixture.pool.stats(),
                fixture.pool.usage().open(),
                allowance.load(Ordering::Relaxed)
            );
            let _ = fixture
                .woken
                .recv_timeout(std::time::Duration::from_millis(50));
        };
        assert!(matches!(outcome, ReadOutcome::Done { .. }));
    }
    stop.store(true, Ordering::Relaxed);
    mover.join().unwrap();
}

/// v1 and a `pages` table with a text index over its body.
fn searchable() -> JazzSchema {
    jazz::use_test_kinds(false);
    compile_schema(
        &SchemaBuilder::new()
            .table(items())
            .table(
                TableSchemaBuilder::new("pages")
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies())
                    .text_index("search", [("body", 1)], "jazz-text/1:en", false),
            )
            .build(),
    )
}

/// How many pages a search for "garden" finds.
fn gardens(db: &Db) -> usize {
    try_gardens(db).unwrap()
}

fn try_gardens(db: &Db) -> Result<usize, jazz::db::Error> {
    let prepared = db.prepare_query(&Query::from("pages").search(
        "search",
        IndexOp::Match {
            text: "garden".into(),
            mode: MatchMode::Any,
        },
    ))?;
    block_on(db.all(&prepared, ReadOpts::default())).map(|rows| rows.len())
}

/// Workers serve a store that declares a search index: reads of other
/// tables and searches, which see each write committed before them. Writes
/// to indexed rows leave a worker's caches as they are.
#[test]
fn workers_search_and_read_beside_an_index() {
    let fixture = Fixture::with_schema("search", 1, searchable);
    insert(&fixture.writer, "items", "label", "a");
    for n in 0..10 {
        assert_eq!(fixture.done(&fixture.pool.submit(gardens)).0, n);
        insert(&fixture.writer, "pages", "body", "a garden");
    }
    assert_eq!(fixture.done(&fixture.pool.submit(labels)).0, ["a"]);
    assert_eq!(fixture.pool.stats().opened, 1);
    assert!(fixture.pool.fault().is_none());
}

/// A search that would first index queued rows is handed back to the
/// writer, which indexes them; other reads are served meanwhile, and
/// searches afterwards.
#[test]
fn a_search_with_rows_to_index_is_handed_back_to_the_writer() {
    let fixture = Fixture::with_schema("search-queued", 1, searchable);
    insert(&fixture.writer, "items", "label", "a");
    insert(&fixture.writer, "pages", "body", "a meadow");
    let body = crate::common::stored(&fixture.writer, "pages", "body");
    // Written beside the engine: its trigger queues the row.
    rusqlite::Connection::open(&fixture.path)
        .unwrap()
        .execute_batch(&format!("UPDATE pages SET \"{body}\" = 'a garden';"))
        .unwrap();
    let ticket = fixture.pool.submit(try_gardens);
    match fixture.wait(&ticket) {
        ReadOutcome::NeedsWriter => {}
        other => panic!("expected the read handed back, got {other:?}"),
    }
    assert_eq!(fixture.done(&fixture.pool.submit(labels)).0, ["a"]);
    assert_eq!(gardens(&fixture.writer), 1);
    assert_eq!(fixture.done(&fixture.pool.submit(gardens)).0, 1);
    assert!(fixture.pool.fault().is_none());
}
