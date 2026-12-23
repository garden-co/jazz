//! Thin-client read contention, with and without read workers.
//!
//! A persistent store holds `ROWS` items. One thin session keeps running a
//! slow query (a filter on an unindexed column, so a full scan); meanwhile
//! another session times cheap point reads by id, and a third times
//! single-row inserts. Each runs idle (no slow query) and contended, with
//! read workers off and on, on the same binary.
//!
//! ```text
//! cargo run --release -p jazz-server --example thin_read_contention -- [rows] [samples]
//! ```
//!
//! It prints p50/p99 latencies per case. A local run is a sanity check, not
//! a claim: compare same-base CodSpeed runs for that (AGENTS.md).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use jazz::db::{Db, DbConfig, DbIdentity, FileOptions, InsertOptions, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::thin::{ThinBody, ThinOp, ThinRequest};
use jazz::tools::public_schema::{ColumnType, Schema, SchemaBuilder, TableSchema};
use jazz_server::runtime::{
    AppStore, CommitUnitTrust, NodeRole, ReadWorkers, ServerRuntimeFrameStream,
    ServerRuntimeHandle, ServerSession, StorageConfig,
};

fn schema() -> Schema {
    SchemaBuilder::new()
        .table(
            TableSchema::builder("items")
                .column("label", ColumnType::Text)
                .column("body", ColumnType::Text),
        )
        .build()
}

fn item(n: u64) -> RowUuid {
    RowUuid(uuid::Uuid::from_u128(0x1000_0000_0000_0000 + u128::from(n)))
}

/// `rows` items, written straight into the store file before it opens.
fn seed(path: &Path, rows: u64) {
    let db = block_on(Db::open_at(
        DbConfig::new(
            JazzSchema::new(&schema()).unwrap(),
            DbIdentity {
                node: NodeUuid::from_bytes([0xbe; 16]),
                author: AuthorSubject::SYSTEM,
            },
        ),
        path,
        FileOptions::default(),
    ))
    .unwrap();
    for start in (0..rows).step_by(1000) {
        block_on(async {
            let tx = db.mergeable_tx().await?;
            for n in start..(start + 1000).min(rows) {
                tx.insert(
                    "items",
                    BTreeMap::from([
                        ("label".to_owned(), Value::String(format!("item {n}"))),
                        ("body".to_owned(), Value::String("x".repeat(200))),
                    ]),
                    InsertOptions {
                        row_id: Some(item(n)),
                        ..Default::default()
                    },
                )
                .await?;
            }
            tx.commit().await
        })
        .unwrap();
    }
    block_on(db.close()).unwrap();
}

/// A thin session that sends one request at a time and waits for its
/// answer.
struct Client {
    runtime: ServerRuntimeHandle,
    session: ServerSession,
    stream: ServerRuntimeFrameStream,
    next: u64,
}

impl Client {
    async fn open(runtime: &ServerRuntimeHandle) -> Self {
        let session = runtime
            .open_thin_session(
                AuthorSubject::SYSTEM,
                BTreeMap::new(),
                None,
                CommitUnitTrust::TrustedBackend,
            )
            .await
            .unwrap();
        let stream = runtime.open_wire_stream(session).unwrap();
        let mut client = Self {
            runtime: runtime.clone(),
            session,
            stream,
            next: 0,
        };
        let declared = client
            .call(ThinOp::Schema {
                schema: serde_json::to_vec(&schema()).unwrap(),
            })
            .await;
        assert_eq!(declared, ThinBody::Ok);
        client
    }

    async fn call(&mut self, op: ThinOp) -> ThinBody {
        let id = self.next;
        self.next += 1;
        let room = self
            .runtime
            .admit_thin_request(self.session, 4096, false)
            .await
            .unwrap();
        self.runtime
            .receive_thin_request(self.session, ThinRequest { id, op }, room)
            .unwrap();
        self.runtime.request_wire_tick(self.session).unwrap();
        loop {
            let frames = self.stream.recv().await.expect("open").expect("frames");
            for frame in frames {
                if let jazz::wire::WireFrame::ThinResponse(response) =
                    jazz::wire::decode_frame(&frame).unwrap()
                    && response.id == id
                {
                    if let ThinBody::Error { message, .. } = &response.body {
                        panic!("request failed: {message}");
                    }
                    return response.body;
                }
            }
        }
    }
}

fn query(query: Query) -> ThinOp {
    ThinOp::Query {
        query: postcard::to_allocvec(&query).unwrap(),
        options: Vec::new(),
        transaction: None,
    }
}

fn insert(n: u64) -> ThinOp {
    let descriptor = jazz::records::RecordDescriptor::new([
        ("label", jazz::records::ValueType::String),
        ("body", jazz::records::ValueType::String),
    ]);
    let record = jazz::records::OwnedRecord::new(
        descriptor
            .create(&[
                Value::String(format!("new {n}")),
                Value::String("y".to_owned()),
            ])
            .unwrap(),
        descriptor,
    );
    ThinOp::Insert {
        table: "items".to_owned(),
        cells: jazz::binding_codec::encode_named_cells(&record).unwrap(),
        options: Vec::new(),
        transaction: None,
    }
}

struct Latencies(Vec<Duration>);

impl Latencies {
    fn at(&self, percentile: usize) -> Duration {
        let mut sorted = self.0.clone();
        sorted.sort();
        sorted[(sorted.len() * percentile / 100).min(sorted.len() - 1)]
    }

    fn show(&self) -> String {
        format!(
            "p50 {:>8.2} ms  p99 {:>8.2} ms",
            self.at(50).as_secs_f64() * 1e3,
            self.at(99).as_secs_f64() * 1e3
        )
    }
}

struct Case {
    point_reads: Latencies,
    inserts: Latencies,
    slow_queries: u64,
    slow_ms: f64,
}

fn run_case(dir: &Path, workers: ReadWorkers, contended: bool, rows: u64, samples: usize) -> Case {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let store = AppStore::open(&StorageConfig::data_dir(dir).with_read_workers(workers)).unwrap();
    let runtime = store
        .start_runtime(JazzSchema::new(&schema()).unwrap(), NodeRole::Core, true)
        .unwrap();
    let case = rt.block_on(async {
        let stop = Arc::new(AtomicBool::new(false));
        let slow_count = Arc::new(AtomicU64::new(0));
        let slow_nanos = Arc::new(AtomicU64::new(0));
        let slow = contended.then(|| {
            let (runtime, stop, count, nanos) = (
                runtime.clone(),
                Arc::clone(&stop),
                Arc::clone(&slow_count),
                Arc::clone(&slow_nanos),
            );
            tokio::spawn(async move {
                let mut client = Client::open(&runtime).await;
                while !stop.load(Ordering::Acquire) {
                    let started = Instant::now();
                    client
                        .call(query(Query::from("items").filter(eq(
                            col("label"),
                            lit(Value::String("missing".into())),
                        ))))
                        .await;
                    nanos.fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    count.fetch_add(1, Ordering::Relaxed);
                }
            })
        });
        // Let the slow query start before timing.
        if contended {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let mut reader = Client::open(&runtime).await;
        let mut writer = Client::open(&runtime).await;
        let mut point_reads = Vec::new();
        let mut inserts = Vec::new();
        for n in 0..samples as u64 {
            let id = item((n * 7919) % rows);
            let started = Instant::now();
            reader
                .call(query(
                    Query::from("items").filter(eq(col("id"), lit(Value::Uuid(id.0)))),
                ))
                .await;
            point_reads.push(started.elapsed());
            let started = Instant::now();
            writer.call(insert(n)).await;
            inserts.push(started.elapsed());
        }
        stop.store(true, Ordering::Release);
        if let Some(slow) = slow {
            slow.await.unwrap();
        }
        let count = slow_count.load(Ordering::Relaxed);
        Case {
            point_reads: Latencies(point_reads),
            inserts: Latencies(inserts),
            slow_queries: count,
            slow_ms: if count == 0 {
                0.0
            } else {
                slow_nanos.load(Ordering::Relaxed) as f64 / count as f64 / 1e6
            },
        }
    });
    drop(runtime);
    store.close().unwrap();
    case
}

fn main() {
    let mut args = std::env::args().skip(1);
    let rows: u64 = args.next().map_or(200_000, |rows| rows.parse().unwrap());
    let samples: usize = args.next().map_or(300, |samples| samples.parse().unwrap());
    let dir = tempfile::tempdir().unwrap();
    seed(&dir.path().join("jazz.sqlite"), rows);
    println!(
        "{rows} rows, {samples} samples each; auto = {} workers",
        ReadWorkers::Auto.count()
    );
    // Auto as a governed server (`run_until`) runs it.
    let auto = ReadWorkers::Count(ReadWorkers::Auto.count());
    for (name, workers) in [("off", ReadWorkers::Off), ("auto", auto)] {
        for contended in [false, true] {
            let case = run_case(dir.path(), workers, contended, rows, samples);
            println!(
                "workers {name:<4} {:<10} point read {}   insert {}{}",
                if contended { "contended" } else { "idle" },
                case.point_reads.show(),
                case.inserts.show(),
                if contended {
                    format!(
                        "   (slow query {:.1} ms, {} runs)",
                        case.slow_ms, case.slow_queries
                    )
                } else {
                    String::new()
                }
            );
        }
    }
}
