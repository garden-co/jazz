//! Opening a fresh in-memory store under an app with a long migration
//! history (`common::long_lineage`: 80 tables, ~550 columns, 60
//! migrations), as a browser page's local-first schema view does on every
//! load. Reports the median open time with the whole lineage shipped, with
//! only the last few migrations, and with none.
//!
//! A local phase, not an end-to-end claim.
//!
//! `RUNS=5 cargo bench -p jazz-core --bench open_lineage`
//!
//! It also times the open as a client makes it: lowering the app's
//! migrations from the JSON bundle it ships, then opening.
//!
//! With `CLIENT_MIGRATIONS=<path>` it also writes the app as a JS client
//! ships it, `{ schema, migrations }` (the newest version's schema and the
//! `ClientMigrations` bundle), for timing the same open in the WASM
//! runtime.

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
    let (schema, bundle) = client_bundle();
    if let Ok(path) = std::env::var("CLIENT_MIGRATIONS") {
        let mut shipped = serde_json::to_value(&bundle).unwrap();
        let current = &bundle.schemas.last().unwrap().hash;
        shipped["currentVersion"] =
            jazz::tools::deployment::published::current_version(&bundle, current).unwrap();
        let json = serde_json::json!({ "schema": schema, "migrations": bundle, "alone": shipped });
        std::fs::write(&path, serde_json::to_vec(&json).unwrap()).unwrap();
        // Each open as the WASM binding takes it.
        std::fs::write(
            format!("{path}.schema"),
            serde_json::json!({ "tables": json["schema"] }).to_string(),
        )
        .unwrap();
        for (name, migrations) in [
            ("whole", Some(&json["migrations"])),
            ("alone", Some(&json["alone"])),
            ("none", None),
        ] {
            let config = jazz::binding_host::OpenConfig {
                identity: jazz::binding_host::OpenIdentity {
                    node: NodeUuid::from_bytes([1; 16]),
                    author: AuthorSubject::for_test_bytes([7; 16]),
                },
                row_id_seed: None,
                history_complete: false,
                initial_sync_flush_every: None,
                migrations: migrations.map(|json| json.to_string().into_bytes()),
                system_node: None,
            };
            let bytes = postcard::to_allocvec(&config).unwrap();
            std::fs::write(format!("{path}.{name}"), bytes).unwrap();
        }
        println!("wrote {path}");
    }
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
            "open, last {last:>2} migrations:               median {:>8.1} ms (min {:.1}, max {:.1})",
            times[runs / 2].as_secs_f64() * 1e3,
            times[0].as_secs_f64() * 1e3,
            times[runs - 1].as_secs_f64() * 1e3,
        );
    }
    // The current version alone, by what the app's tooling computed.
    {
        let (target, earlier) = schemas.split_last().unwrap();
        let migrations = jazz::db::Migrations {
            schemas: earlier.to_vec(),
            lenses: lenses.clone(),
        };
        let started = Instant::now();
        let current = block_on(jazz::db::current_version(target, &migrations)).unwrap();
        println!(
            "compute the current version: {:.1} ms, {} bytes of JSON",
            started.elapsed().as_secs_f64() * 1e3,
            serde_json::to_vec(&current).unwrap().len()
        );
        let mut times: Vec<Duration> = (0..runs)
            .map(|_| {
                let config = DbConfig::new(
                    target.clone(),
                    DbIdentity {
                        node: NodeUuid::from_bytes([1; 16]),
                        author: AuthorSubject::for_test_bytes([7; 16]),
                    },
                )
                .with_migrations(earlier.to_vec(), lenses.to_vec())
                .with_current_version(current.clone());
                let started = Instant::now();
                let db = block_on(Db::open(config)).expect("opens");
                let took = started.elapsed();
                drop(db);
                took
            })
            .collect();
        times.sort();
        // What reaching an earlier version costs a store opened alone.
        let mut fills: Vec<Duration> = (0..runs)
            .map(|_| {
                let config = DbConfig::new(
                    target.clone(),
                    DbIdentity {
                        node: NodeUuid::from_bytes([1; 16]),
                        author: AuthorSubject::for_test_bytes([7; 16]),
                    },
                )
                .with_migrations(earlier.to_vec(), lenses.to_vec())
                .with_current_version(current.clone());
                let db = block_on(Db::open(config)).expect("opens");
                let started = Instant::now();
                block_on(db.register_schema_view(earlier[0].clone())).expect("views");
                started.elapsed()
            })
            .collect();
        fills.sort();
        println!(
            "then an earlier version's view: median {:.1} ms",
            fills[runs / 2].as_secs_f64() * 1e3
        );
        println!(
            "open, the current version alone: median {:.1} ms (min {:.1}, max {:.1})",
            times[runs / 2].as_secs_f64() * 1e3,
            times[0].as_secs_f64() * 1e3,
            times[runs - 1].as_secs_f64() * 1e3,
        );
    }
    // As a client opens: the app's schemas and migrations lowered from the
    // JSON it ships, then the open.
    let bytes = serde_json::to_vec(&bundle).unwrap();
    let mut times: Vec<Duration> = (0..runs)
        .map(|_| {
            let started = Instant::now();
            let (shipped, lenses) =
                jazz::tools::deployment::published::client_migrations(&bytes).expect("lowers");
            let (target, earlier) = shipped.split_last().unwrap();
            let config = DbConfig::new(
                target.clone(),
                DbIdentity {
                    node: NodeUuid::from_bytes([1; 16]),
                    author: AuthorSubject::for_test_bytes([7; 16]),
                },
            )
            .with_migrations(earlier.to_vec(), lenses);
            let db = block_on(Db::open(config)).expect("opens");
            let took = started.elapsed();
            drop(db);
            took
        })
        .collect();
    times.sort();
    println!(
        "lower the client bundle and open, 60 migrations: median {:>8.1} ms (min {:.1}, max {:.1})",
        times[runs / 2].as_secs_f64() * 1e3,
        times[0].as_secs_f64() * 1e3,
        times[runs - 1].as_secs_f64() * 1e3,
    );
}

/// The app as a JS client ships it: the newest version's schema (its
/// table map) and the `ClientMigrations` bundle.
fn client_bundle() -> (
    serde_json::Value,
    jazz::tools::deployment::published::ClientMigrations,
) {
    use common::long_lineage::{Change, history};
    use jazz::tools::deployment::published::{
        ClientMigrations, PublishLensOp, PublishMigrationRequest, PublishTableLens, PublishedSchema,
    };
    use jazz::tools::{ColumnType, SchemaHash, Value};

    let (sources, changes) = history();
    let hash = |m: usize| SchemaHash::compute(&sources[m]).to_hex();
    let bundle = ClientMigrations {
        schemas: sources
            .iter()
            .map(|schema| PublishedSchema {
                hash: SchemaHash::compute(schema).to_hex(),
                schema: schema.clone(),
            })
            .collect(),
        migrations: changes
            .into_iter()
            .enumerate()
            .map(|(m, (table, change))| PublishMigrationRequest {
                from_hash: hash(m),
                to_hash: hash(m + 1),
                forward: vec![PublishTableLens {
                    table,
                    added: false,
                    removed: false,
                    renamed_from: None,
                    operations: vec![match change {
                        Change::Add(column) => PublishLensOp::Introduce {
                            column,
                            column_type: ColumnType::Text,
                            value: Value::Null,
                        },
                        Change::Rename { from, to } => PublishLensOp::Rename {
                            column: from,
                            value: to,
                        },
                    }],
                }],
            })
            .collect(),
    };
    // A JS client's schema is the source's table map.
    let schema = serde_json::to_value(sources.last().unwrap()).unwrap()["tables"].clone();
    (schema, bundle)
}
