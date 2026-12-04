//! Opening a fresh in-memory store under an app with a long migration
//! history (`common::long_lineage`: 80 tables, ~550 columns, 60
//! migrations), as a browser page's local-first schema view does on every
//! load. Reports the median open time with the whole lineage shipped, with
//! only the last few migrations, and with none.
//!
//! A local phase, not an end-to-end claim.
//!
//! `RUNS=5 cargo bench -p jazz-core --bench open_lineage`

use std::time::{Duration, Instant};

use jazz::db::{Db, DbConfig, DbIdentity, block_on};
use jazz::ids::{AuthorSubject, NodeUuid};

#[path = "../tests/common/mod.rs"]
mod common;

fn open(
    schemas: &[jazz::schema::JazzSchema],
    lenses: &[jazz::protocol::MigrationLens],
) -> Duration {
    let (target, earlier) = schemas.split_last().unwrap();
    let config = DbConfig::new(
        target.clone(),
        DbIdentity {
            node: NodeUuid::from_bytes([1; 16]),
            author: AuthorSubject::for_test_bytes([7; 16]),
        },
    )
    .with_migrations(earlier.to_vec(), lenses.to_vec());
    let started = Instant::now();
    let db = block_on(Db::open(config)).expect("opens");
    let took = started.elapsed();
    drop(db);
    took
}

fn main() {
    jazz_benchmark_guard::refuse_contaminated_measurement();
    let runs: usize = std::env::var("RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5);
    let (schemas, lenses) = common::long_lineage::lineage();
    let columns: usize = schemas
        .last()
        .unwrap()
        .tables()
        .iter()
        .map(|t| t.columns.len())
        .sum();
    println!(
        "{} tables, {columns} columns, {} versions",
        schemas.last().unwrap().tables().len(),
        schemas.len()
    );
    for last in [lenses.len(), 20, 5, 0] {
        let from = schemas.len() - 1 - last;
        let mut times: Vec<Duration> = (0..runs)
            .map(|_| open(&schemas[from..], &lenses[from..]))
            .collect();
        times.sort();
        println!(
            "open, last {last:>2} migrations: median {:>8.1} ms (min {:.1}, max {:.1})",
            times[runs / 2].as_secs_f64() * 1e3,
            times[0].as_secs_f64() * 1e3,
            times[runs - 1].as_secs_f64() * 1e3,
        );
    }
}
