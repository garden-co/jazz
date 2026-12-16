//! What a read worker costs in memory.
//!
//! A worker opens its own `Db` on the store file: its own SQLite connection
//! (page cache, schema, prepared statements) and its own copies of the
//! store's in-process caches (compiled schema, catalogue, policies, query
//! plans). This runs the same thin reads, from pinned user sessions under
//! deployed policies, with read workers off and on, and reports what the
//! process holds afterwards: the Rust heap (a counting allocator) and
//! SQLite's memory (`sqlite3_memory_used`), each net of the run with
//! workers off. Two synthetic schemas: BigLabel's (three tables, a
//! membership policy) and a wide one (many tables and columns, each with a
//! policy).
//!
//! ```text
//! cargo run --release -p jazz-server --example read_worker_memory
//! ```

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use jazz::db::{Db, DbConfig, DbIdentity, FileOptions, InsertOptions, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{OrderDirection, Query, col, contains, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::thin::{ThinBody, ThinOp, ThinRequest};
use jazz::tools::public_schema::{ColumnType, Schema, SchemaBuilder, TableSchema};
use jazz::tools::{TablePolicies, permissions, policy_expr as pe};
use jazz_server::runtime::{
    AppStore, CommitUnitTrust, NodeRole, ReadWorkers, ServerRuntimeFrameStream,
    ServerRuntimeHandle, ServerSession, StorageConfig,
};

/// Live Rust heap bytes.
struct Counting;

static LIVE: AtomicI64 = AtomicI64::new(0);

// SAFETY: forwards to the system allocator, counting sizes.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size() as i64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size() as i64, Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size() as i64, Ordering::Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        LIVE.fetch_add(new_size as i64 - layout.size() as i64, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn rust_heap() -> i64 {
    LIVE.load(Ordering::Relaxed)
}

fn sqlite_heap() -> i64 {
    jazz_server::storage_cache::resident_bytes() as i64
}

const ISSUER: &str = "https://idp.example";

/// One synthetic app: its schema, rows, and the reads its users make.
struct Case {
    name: &'static str,
    schema: Schema,
    seed: fn(&Db),
    users: Vec<&'static str>,
    queries: fn(&str) -> Vec<Query>,
}

fn row(n: u128) -> RowUuid {
    RowUuid(uuid::Uuid::from_u128(n))
}

fn insert(db: &Db, table: &str, id: RowUuid, cells: Vec<(&str, Value)>) {
    block_on(
        db.insert(
            table,
            cells
                .into_iter()
                .map(|(column, value)| (column.to_owned(), value))
                .collect(),
            InsertOptions {
                row_id: Some(id),
                ..Default::default()
            },
        ),
    )
    .expect("seed row");
}

// BigLabel: organizations, memberships, releases (as its benchmarks have
// it). A member reads their organization's releases.
const LABEL_STAFF: [&str; 2] = [
    "6b1a5e2c-0000-4000-8000-000000000001",
    "6b1a5e2c-0000-4000-8000-000000000002",
];

fn big_label_schema() -> Schema {
    let member_of_organization = || {
        pe::exists(pe::table("memberships").where_(pe::rel::all_of([
            pe::rel::eq_session("user_id", vec!["claims", "sub"]),
            pe::rel::eq_outer("organization_id", "id"),
        ])))
    };
    SchemaBuilder::new()
        .table(
            TableSchema::builder("organizations")
                .column("name", ColumnType::Text)
                .policies(permissions(|p| {
                    p.allow_read().where_(member_of_organization());
                })),
        )
        .table(
            TableSchema::builder("memberships")
                .fk_column("organization_id", "organizations")
                .column("user_id", ColumnType::Text)
                .policies(permissions(|p| {
                    p.allow_read()
                        .where_(pe::eq("user_id", pe::session(vec!["claims", "sub"])));
                })),
        )
        .table(
            TableSchema::builder("releases")
                .fk_column("organization_id", "organizations")
                .column("title", ColumnType::Text)
                .column("search_key", ColumnType::Text)
                .column("released_at", ColumnType::Timestamp)
                .composite_index(["organization_id", "released_at"])
                .policies(permissions(|p| {
                    p.allow_read()
                        .where_(pe::allowed_to_read("organization_id"));
                })),
        )
        .build()
}

fn big_label_seed(db: &Db) {
    for (label, staffer) in LABEL_STAFF.iter().enumerate() {
        let org = row(0x1000 + label as u128);
        insert(
            db,
            "organizations",
            org,
            vec![("name", Value::String(format!("Label {label}")))],
        );
        insert(
            db,
            "memberships",
            row(0x2000 + label as u128),
            vec![
                ("organization_id", Value::Uuid(org.0)),
                ("user_id", Value::String((*staffer).to_owned())),
            ],
        );
    }
    for start in (0..20_000u128).step_by(1000) {
        block_on(async {
            let tx = db.mergeable_tx().await?;
            for n in start..start + 1000 {
                let label = (n % 2) as usize;
                tx.insert(
                    "releases",
                    BTreeMap::from([
                        (
                            "organization_id".to_owned(),
                            Value::Uuid(row(0x1000 + label as u128).0),
                        ),
                        ("title".to_owned(), Value::String(format!("Release {n}"))),
                        (
                            "search_key".to_owned(),
                            Value::String(format!("release {n} midnight harbour")),
                        ),
                        ("released_at".to_owned(), Value::U64(n as u64)),
                    ]),
                    InsertOptions {
                        row_id: Some(row(0x10_0000 + n)),
                        ..Default::default()
                    },
                )
                .await?;
            }
            tx.commit().await
        })
        .expect("seed releases");
    }
}

fn big_label_queries(staffer: &str) -> Vec<Query> {
    let label = LABEL_STAFF.iter().position(|s| *s == staffer).unwrap();
    let org = row(0x1000 + label as u128).0;
    vec![
        Query::from("organizations"),
        Query::from("memberships"),
        Query::from("releases")
            .filter(eq(col("organization_id"), lit(Value::Uuid(org))))
            .order_by("released_at", OrderDirection::Desc)
            .limit(50),
        Query::from("releases")
            .filter(contains(
                col("search_key"),
                lit(Value::String("1234".into())),
            ))
            .order_by("released_at", OrderDirection::Desc)
            .limit(50),
    ]
}

// A wide app: many tables, many columns, each with an owner policy.
const WIDE_TABLES: usize = 150;
const WIDE_COLUMNS: usize = 15;
const WIDE_USERS: [&str; 2] = ["wide-user-a", "wide-user-b"];

fn wide_schema() -> Schema {
    let mut builder = SchemaBuilder::new();
    for table in 0..WIDE_TABLES {
        let mut schema = TableSchema::builder(&format!("table_{table:03}"))
            .column("owner_id", ColumnType::Text)
            .column("updated_at", ColumnType::Timestamp);
        for column in 0..WIDE_COLUMNS {
            schema = schema.column(&format!("field_{column:02}"), ColumnType::Text);
        }
        builder = builder.table(schema.composite_index(["owner_id", "updated_at"]).policies(
            permissions(|p| {
                p.allow_read()
                    .where_(pe::eq("owner_id", pe::session(vec!["claims", "sub"])));
            }),
        ));
    }
    builder.build()
}

fn wide_seed(db: &Db) {
    block_on(async {
        let tx = db.mergeable_tx().await?;
        for table in 0..WIDE_TABLES {
            for n in 0..20u128 {
                let mut cells = BTreeMap::from([
                    (
                        "owner_id".to_owned(),
                        Value::String(WIDE_USERS[(n % 2) as usize].to_owned()),
                    ),
                    ("updated_at".to_owned(), Value::U64(n as u64)),
                ]);
                for column in 0..WIDE_COLUMNS {
                    cells.insert(
                        format!("field_{column:02}"),
                        Value::String(format!("value {n} {column}")),
                    );
                }
                tx.insert(
                    &format!("table_{table:03}"),
                    cells,
                    InsertOptions {
                        row_id: Some(row(((table as u128 + 1) << 32) | n)),
                        ..Default::default()
                    },
                )
                .await?;
            }
        }
        tx.commit().await
    })
    .expect("seed wide tables");
}

fn wide_queries(_user: &str) -> Vec<Query> {
    (0..WIDE_TABLES)
        .map(|table| {
            Query::from(format!("table_{table:03}").as_str())
                .order_by("updated_at", OrderDirection::Desc)
                .limit(50)
        })
        .collect()
}

/// A thin session that sends one request at a time.
struct Client {
    runtime: ServerRuntimeHandle,
    session: ServerSession,
    stream: ServerRuntimeFrameStream,
    next: u64,
}

impl Client {
    async fn open(
        runtime: &ServerRuntimeHandle,
        schema: &Schema,
        user: &str,
        bundle: jazz::catalogue::BundleId,
    ) -> Self {
        let who = AuthorSubject::authenticated(ISSUER, user).unwrap();
        let claims = BTreeMap::from([(
            jazz::query::provider_claim_key("sub"),
            Value::String(user.to_owned()),
        )]);
        let session = runtime
            .open_thin_session(who, claims, Some(bundle), CommitUnitTrust::Session)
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
                schema: serde_json::to_vec(schema).unwrap(),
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
            .admit_thin_request(self.session, 1 << 20, false)
            .await
            .unwrap();
        self.runtime
            .receive_thin_request(self.session, ThinRequest { id, op }, room)
            .unwrap();
        self.runtime.request_wire_tick(self.session).unwrap();
        loop {
            let frames = tokio::time::timeout(Duration::from_secs(60), self.stream.recv())
                .await
                .expect("answered")
                .expect("open")
                .expect("frames");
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

    async fn rows(&mut self, query: &Query) -> usize {
        let body = self
            .call(ThinOp::Query {
                query: postcard::to_allocvec(query).unwrap(),
                options: Vec::new(),
                transaction: None,
            })
            .await;
        let ThinBody::Rows { rows, .. } = body else {
            panic!("expected rows, got {body:?}");
        };
        jazz::binding_codec::decode_rows(&rows)
            .unwrap()
            .iter()
            .map(|batch| batch.rows.len())
            .sum()
    }
}

/// Deploy `source`'s policies as a bundle; its id.
async fn deploy(runtime: &ServerRuntimeHandle, source: &Schema) -> jazz::catalogue::BundleId {
    let mut structural = source.clone();
    for table in structural.values_mut() {
        table.policies = TablePolicies::default();
    }
    let hash = jazz::tools::public_schema::SchemaHash::compute(&structural).to_string();
    let request = jazz_server::portable::deployment::DeployRequest {
        target_schema_hash: hash.clone(),
        schemas: vec![jazz_server::portable::deployment::DeploySchema {
            hash,
            schema: structural,
        }],
        migrations: Vec::new(),
        permissions: source
            .iter()
            .map(|(name, table)| (*name, table.policies.clone()))
            .collect(),
        allow_dropping_history: false,
    };
    let rows = runtime.catalogue().await.unwrap();
    let index = jazz_server::portable::catalogue::CatalogueIndex::from_rows(&rows, None);
    let deployment = jazz_server::portable::deployment::prepare(&index, request, 1_000)
        .unwrap_or_else(|error| panic!("deploy refused: {}", error.body));
    if deployment.staged.response.changed {
        let change = deployment.catalogue_change(&rows).unwrap();
        runtime
            .apply_catalogue(change, deployment.staged.new_bundle())
            .await
            .unwrap();
    }
    jazz::catalogue::BundleId::from_hex(&deployment.staged.response.bundle).unwrap()
}

struct Measured {
    rust: i64,
    sqlite: i64,
    rows: usize,
    cache_bytes: Vec<u64>,
}

/// Each user's reads, `rounds` times over, with `workers`; what the process
/// holds afterwards beyond what it held before the first read.
fn measure(case: &Case, dir: &Path, workers: ReadWorkers, rounds: usize) -> Measured {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let store = AppStore::open(&StorageConfig::data_dir(dir).with_read_workers(workers)).unwrap();
    let runtime = store
        .start_runtime(
            JazzSchema::new(&case.schema).unwrap(),
            NodeRole::Core,
            false,
        )
        .unwrap();
    let measured = rt.block_on(async {
        let bundle = deploy(&runtime, &case.schema).await;
        let mut clients = Vec::new();
        for user in &case.users {
            clients.push((
                *user,
                Client::open(&runtime, &case.schema, user, bundle).await,
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let (rust, sqlite) = (rust_heap(), sqlite_heap());
        let mut rows = 0;
        for _ in 0..rounds {
            for (user, client) in &mut clients {
                for query in (case.queries)(user) {
                    rows += client.rows(&query).await;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        Measured {
            rust: rust_heap() - rust,
            sqlite: sqlite_heap() - sqlite,
            rows,
            cache_bytes: store
                .read_worker_usage()
                .map(|usage| usage.cache_bytes)
                .unwrap_or_default(),
        }
    });
    drop(runtime);
    store.close().unwrap();
    measured
}

fn mib(bytes: i64) -> String {
    format!("{:>7.2} MiB", bytes as f64 / (1024.0 * 1024.0))
}

fn main() {
    let rounds = 8;
    let cases = [
        Case {
            name: "BigLabel (3 tables, 20k releases)",
            schema: big_label_schema(),
            seed: big_label_seed,
            users: LABEL_STAFF.to_vec(),
            queries: big_label_queries,
        },
        Case {
            name: "wide (150 tables x 17 columns, 3k rows)",
            schema: wide_schema(),
            seed: wide_seed,
            users: WIDE_USERS.to_vec(),
            queries: wide_queries,
        },
    ];
    for case in &cases {
        let dir = tempfile::tempdir().unwrap();
        let db = block_on(Db::open_at(
            DbConfig::new(
                JazzSchema::new(&case.schema).unwrap(),
                DbIdentity {
                    node: NodeUuid::from_bytes([0xbe; 16]),
                    author: AuthorSubject::SYSTEM,
                },
            ),
            &dir.path().join("jazz.sqlite"),
            FileOptions::default(),
        ))
        .unwrap();
        (case.seed)(&db);
        block_on(db.close()).unwrap();
        println!("{}: {} rounds of each user's reads", case.name, rounds);
        // Warm the process (allocator pools, one-time statics) first.
        let _ = measure(case, dir.path(), ReadWorkers::Off, 1);
        let off = measure(case, dir.path(), ReadWorkers::Off, rounds);
        println!(
            "  workers off   rust {}  sqlite {}  ({} rows read)",
            mib(off.rust),
            mib(off.sqlite),
            off.rows
        );
        for count in [1, 2, 4] {
            let on = measure(case, dir.path(), ReadWorkers::Count(count), rounds);
            assert_eq!(on.rows, off.rows, "workers read what the store thread does");
            let (rust, sqlite) = (on.rust - off.rust, on.sqlite - off.sqlite);
            println!(
                "  {count} worker(s)   rust {}  sqlite {}  over off; per worker: rust {}  sqlite {}  (workers report {:?} KiB)",
                mib(rust),
                mib(sqlite),
                mib(rust / count as i64),
                mib(sqlite / count as i64),
                on.cache_bytes.iter().map(|b| b / 1024).collect::<Vec<_>>()
            );
        }
    }
}
