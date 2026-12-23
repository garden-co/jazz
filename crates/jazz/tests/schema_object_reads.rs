//! How often a store reads `sqlite_master`. SQLite keeps no index on it, so
//! every such statement visits every table, index and trigger the store
//! holds; on a Cloudflare Durable Object each of those rows is billed and
//! counted against CPU. Opening a store, a thin write and a served read
//! must each read it a bounded number of times, whatever the schema's size,
//! and a request on a warm store not at all.

use crate::common;

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;

use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, InsertOptions, OriginWrite, ReadOpts, ReadTier,
    UpdateOptions, WriteIdentity, block_on, take_schema_pragmas_for_test,
    take_schema_reads_for_test,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::time::TxTime;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};
use jazz::tx::TxId;

use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};

/// `tables` tables, each with text (large-capable) columns and two indexes.
fn schema(tables: usize) -> JazzSchema {
    let mut builder = SchemaBuilder::new();
    for n in 0..tables {
        builder = builder.table(
            TableSchemaBuilder::new(&format!("t{n}"))
                .column("title", ColumnType::Text)
                .column("body", ColumnType::Text)
                .column("rank", ColumnType::Integer)
                .composite_index(["rank", "title"])
                .policies(allow_all_policies()),
        );
    }
    compile_schema(&builder.build())
}

fn config(tables: usize, node: u8, author: AuthorSubject) -> DbConfig {
    DbConfig::new(
        schema(tables),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn scratch(name: &str) -> PathBuf {
    static RUNS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let run = RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "jazz-schema-object-reads-{}-{run}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("core.sqlite")
}

fn open_core(tables: usize, path: &std::path::Path) -> Db {
    let core = block_on(Db::open_at(
        config(tables, 0x51, AuthorSubject::SYSTEM),
        path,
        FileOptions::default(),
    ))
    .unwrap();
    block_on(core.set_authority()).unwrap();
    core
}

fn schema_objects(path: &std::path::Path) -> i64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))
        .unwrap()
}

fn body(text: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("title".to_owned(), Value::String(text.to_owned())),
        ("body".to_owned(), Value::String(String::new())),
        ("rank".to_owned(), Value::I32(1)),
    ])
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([1; 16])
}

/// Alice's thin runtime (an unmarked node, so its entries are kept) sends
/// its `seq`th write: an update of row 1 of `t0`, which keeps history.
fn thin_update(core: &Db, seq: u64) {
    let write = block_on(core.write_as_origin(
        TxId::new(TxTime(seq), NodeUuid::from_bytes([0x7f; 16])),
        &alice(),
        async |db| {
            db.update(
                "t0",
                row(1),
                body(&format!("v{seq}")),
                UpdateOptions {
                    identity: WriteIdentity::session(alice(), Default::default()),
                    ..Default::default()
                },
            )
            .await
        },
    ))
    .unwrap();
    assert!(matches!(write, OriginWrite::Written(_)));
}

/// The `sqlite_master` statements an authority core runs: opening a new
/// file, reopening it, Alice's thin writes, and Bob's remote reads it
/// serves.
#[derive(Debug, Default)]
struct Costs {
    objects: i64,
    fresh_open: Vec<String>,
    reopen: Vec<String>,
    /// Schema pragma functions the reopen asked: each bills only the rows it returns (0 or 1), recorded only.
    reopen_pragmas: usize,
    thin_writes: Vec<String>,
    served_reads: Vec<String>,
}

const WRITES: u64 = 20;
const READS: usize = 20;

fn measure(tables: usize) -> Costs {
    let path = scratch(&format!("measure-{tables}"));
    let mut costs = Costs::default();
    take_schema_reads_for_test();
    let core = open_core(tables, &path);
    costs.fresh_open = take_schema_reads_for_test();
    block_on(core.insert(
        "t0",
        body("start"),
        InsertOptions {
            row_id: Some(row(1)),
            ..Default::default()
        },
    ))
    .unwrap();
    drop(core);
    costs.objects = schema_objects(&path);

    take_schema_reads_for_test();
    take_schema_pragmas_for_test();
    let core = open_core(tables, &path);
    costs.reopen = take_schema_reads_for_test();
    costs.reopen_pragmas = take_schema_pragmas_for_test();

    for seq in 1..=WRITES {
        thin_update(&core, seq);
    }
    costs.thin_writes = take_schema_reads_for_test();

    // Bob's replica asks the core for `READS` different one-shot reads;
    // only what the core runs is counted.
    let bob = block_on(Db::open(config(
        tables,
        0x62,
        AuthorSubject::for_test_bytes([2; 16]),
    )))
    .unwrap();
    let (bob_side, core_side) = duplex();
    let _upstream = block_on(bob.connect_upstream(bob_side));
    block_on(core.accept_subscriber(core_side, AuthorSubject::for_test_bytes([2; 16]))).unwrap();
    let pump = |bob: &Db, core: &Db| -> Vec<String> {
        let mut served = Vec::new();
        for _ in 0..20 {
            take_schema_reads_for_test();
            block_on(bob.tick()).unwrap();
            take_schema_reads_for_test();
            block_on(core.tick()).unwrap();
            served.extend(take_schema_reads_for_test());
        }
        served
    };
    pump(&bob, &core);
    for n in 0..READS {
        let query = Query::from(format!("t{}", n % tables).as_str());
        let prepared = bob.prepare_query(&query).unwrap();
        let mut read = Box::pin(bob.all(&prepared, ReadOpts::for_read_tier(ReadTier::Remote)));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut answered = false;
        for _ in 0..40 {
            if let std::task::Poll::Ready(rows) = read.as_mut().poll(&mut cx) {
                rows.unwrap();
                answered = true;
                break;
            }
            costs.served_reads.extend(pump(&bob, &core));
        }
        assert!(answered, "the core answers Bob's read {n}");
    }
    costs
}

fn report(phase: &str, objects: i64, statements: &[String]) {
    eprintln!(
        "  {phase}: {} statements, {} rows",
        statements.len(),
        statements.len() as i64 * objects
    );
    let mut by: BTreeMap<&str, usize> = BTreeMap::new();
    for sql in statements {
        *by.entry(sql.as_str()).or_default() += 1;
    }
    let mut by: Vec<_> = by.into_iter().collect();
    by.sort_by_key(|entry| std::cmp::Reverse(entry.1));
    for (sql, n) in by {
        eprintln!(
            "    {n:>4} x {}",
            sql.split_whitespace().collect::<Vec<_>>().join(" ")
        );
    }
}

/// An authority core with 2 tables and one with 18 read `sqlite_master`
/// the same number of times to open a new store, and once to reopen it:
/// the schema's size changes the rows each read visits, never how many
/// reads there are. Alice's thin writes (an unmarked node, writing a table with
/// history) ask whether `_jazz_origin_entries` exists once, not once per
/// write, and the reads the core serves to Bob's replica ask nothing.
///
/// ```
/// core: open new file ─► reopen ─► alice: 20 thin writes ─► bob: 20 remote reads
///         fixed              1            ≤ 1                       0
/// ```
#[test]
fn a_core_reads_sqlite_master_a_fixed_number_of_times() {
    let small = measure(2);
    let large = measure(18);
    // For the record (`--nocapture`): each phase's statements.
    for (tables, costs) in [(2, &small), (18, &large)] {
        eprintln!("{tables} tables, {} schema objects", costs.objects);
        report("fresh open", costs.objects, &costs.fresh_open);
        report("reopen", costs.objects, &costs.reopen);
        eprintln!(
            "  reopen: {} schema pragmas (each bills only the rows it returns)",
            costs.reopen_pragmas
        );
        report("thin writes", costs.objects, &costs.thin_writes);
        report("served reads", costs.objects, &costs.served_reads);
    }
    assert!(large.objects > 3 * small.objects);
    assert_eq!(
        large.fresh_open.len(),
        small.fresh_open.len(),
        "fresh open: {:#?}",
        large.fresh_open
    );
    assert_eq!(
        large.reopen.len(),
        1,
        "reopen reads every schema object once: {:#?}",
        large.reopen
    );
    assert!(
        large.thin_writes.len() <= 1,
        "thin writes: {:#?}",
        large.thin_writes
    );
    assert!(
        large.served_reads.is_empty(),
        "served reads: {:#?}",
        large.served_reads
    );
}
