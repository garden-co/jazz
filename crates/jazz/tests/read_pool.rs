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
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};

use jazz::db::read_pool::{ReadOutcome, ReadPool, ReadPoolConfig, ReadTicket};
use jazz::db::{Db, DbConfig, DbIdentity, FileOptions, ReadOpts, block_on};
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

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
        let path = scratch(name);
        let writer = block_on(Db::open_at(config(v1()), &path, FileOptions::default())).unwrap();
        let generation = writer.track_cache_generation().unwrap();
        let (wake, woken) = channel();
        let wake = Mutex::new(wake);
        let pool = ReadPool::start(
            &path,
            None,
            generation,
            ReadPoolConfig {
                workers,
                cache_kib: 1024,
                name: "jazz-read-test".to_owned(),
            },
            Arc::new(|file| block_on(Db::open_file(config(v1()), file))),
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
            ReadOutcome::Failed(error) => panic!("the read failed: {error}"),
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
    // The held read is cancelled and released; the pool's drop joins it.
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
