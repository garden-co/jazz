//! What many small live queries cost an authority core, against one query
//! over the same rows: sync messages each way, core ticks, statements and
//! SQLite VM steps, to open them and to fan out one write.

use crate::common;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, InsertOptions, ReadOpts, ReadTier, SubscriptionStream,
    SyncMessage, Transport, UpdateOptions, WriteIdentity, block_on, take_schema_pragmas_for_test,
    take_schema_reads_for_test, take_statements_for_test, take_vm_steps_for_test,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, in_list, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};
use jazz::wire::TransportError;

use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};

const ROWS: u8 = 100;

fn schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("items")
                    .column("title", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn config(node: u8, author: AuthorSubject) -> DbConfig {
    DbConfig::new(
        schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn row(n: u8) -> RowUuid {
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&0x019e_0000_0000_7000u64.to_be_bytes());
    bytes[15] = n + 1;
    RowUuid::from_bytes(bytes)
}

fn title(text: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("title".to_owned(), Value::String(text.to_owned()))])
}

/// Messages through one side of a link, by kind.
#[derive(Default)]
struct Counts {
    sent: BTreeMap<String, usize>,
}

impl Counts {
    fn total(&self) -> usize {
        self.sent.values().sum()
    }
}

struct Counting {
    inner: Box<dyn Transport>,
    counts: Rc<RefCell<Counts>>,
}

impl Transport for Counting {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        let debug = format!("{message:?}");
        let kind = debug
            .split(|c: char| !c.is_alphanumeric())
            .next()
            .unwrap_or("?")
            .to_owned();
        *self.counts.borrow_mut().sent.entry(kind).or_default() += 1;
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inner.try_recv()
    }
}

#[derive(Debug, Default)]
struct Phase {
    up: usize,
    down: usize,
    up_kinds: BTreeMap<String, usize>,
    down_kinds: BTreeMap<String, usize>,
    core_ticks: usize,
    core_statements: u64,
    core_vm_steps: u64,
    /// Statements reading `sqlite_master` or a schema pragma: the
    /// former bills every schema object on a Durable Object.
    core_schema_reads: usize,
    core_schema_pragmas: usize,
}

struct Rig {
    core: Db,
    bob: Db,
    up: Rc<RefCell<Counts>>,
    down: Rc<RefCell<Counts>>,
    _dir: std::path::PathBuf,
}

impl Rig {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "jazz-subscription-cost-{}-{name}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let core = block_on(Db::open_at(
            config(0x51, AuthorSubject::SYSTEM),
            &dir.join("core.sqlite"),
            FileOptions::default(),
        ))
        .unwrap();
        block_on(core.set_authority()).unwrap();
        for n in 0..ROWS {
            block_on(core.insert(
                "items",
                title(&format!("item {n}")),
                InsertOptions {
                    row_id: Some(row(n)),
                    ..Default::default()
                },
            ))
            .unwrap();
        }
        let bob_author = AuthorSubject::for_test_bytes([2; 16]);
        let bob = block_on(Db::open(config(0x62, bob_author))).unwrap();
        let (bob_side, core_side) = duplex();
        let up = Rc::new(RefCell::new(Counts::default()));
        let down = Rc::new(RefCell::new(Counts::default()));
        let _upstream = block_on(bob.connect_upstream(Box::new(Counting {
            inner: bob_side,
            counts: up.clone(),
        })));
        block_on(core.accept_subscriber(
            Box::new(Counting {
                inner: core_side,
                counts: down.clone(),
            }),
            bob_author,
        ))
        .unwrap();
        let rig = Self {
            core,
            bob,
            up,
            down,
            _dir: dir,
        };
        rig.settle();
        rig
    }

    /// Tick both until neither sends anything; what the core did meanwhile.
    fn settle(&self) -> Phase {
        let (up0, down0) = (self.up.borrow().total(), self.down.borrow().total());
        let up_kinds0 = self.up.borrow().sent.clone();
        let down_kinds0 = self.down.borrow().sent.clone();
        let mut phase = Phase::default();
        let mut quiet = 0;
        for _ in 0..500 {
            let before = self.up.borrow().total() + self.down.borrow().total();
            block_on(self.bob.tick()).unwrap();
            take_statements_for_test();
            take_vm_steps_for_test();
            take_schema_reads_for_test();
            take_schema_pragmas_for_test();
            block_on(self.core.tick()).unwrap();
            phase.core_ticks += 1;
            phase.core_statements += take_statements_for_test();
            phase.core_vm_steps += take_vm_steps_for_test();
            phase.core_schema_reads += take_schema_reads_for_test().len();
            phase.core_schema_pragmas += take_schema_pragmas_for_test();
            if self.up.borrow().total() + self.down.borrow().total() == before {
                quiet += 1;
                if quiet == 3 {
                    break;
                }
            } else {
                quiet = 0;
            }
        }
        phase.up = self.up.borrow().total() - up0;
        phase.down = self.down.borrow().total() - down0;
        let diff = |now: &BTreeMap<String, usize>, then: &BTreeMap<String, usize>| {
            now.iter()
                .filter_map(|(k, v)| {
                    let d = v - then.get(k).copied().unwrap_or(0);
                    (d > 0).then(|| (k.clone(), d))
                })
                .collect()
        };
        phase.up_kinds = diff(&self.up.borrow().sent, &up_kinds0);
        phase.down_kinds = diff(&self.down.borrow().sent, &down_kinds0);
        phase
    }

    fn subscribe(&self, query: Query) -> SubscriptionStream {
        let prepared = self.bob.prepare_query(&query).unwrap();
        block_on(
            self.bob
                .subscribe(&prepared, ReadOpts::for_read_tier(ReadTier::LocalFirst)),
        )
        .unwrap()
    }

    fn write_one(&self) -> Phase {
        block_on(self.core.update(
            "items",
            row(7),
            title("changed"),
            UpdateOptions {
                identity: WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
        self.settle()
    }
}

fn by_id(n: u8) -> Query {
    Query::from("items").filter(eq(col("id"), lit(Value::Uuid(row(n).0))))
}

fn print(label: &str, phase: &Phase) {
    eprintln!(
        "  {label}: {} up {:?}, {} down {:?}, {} core ticks, {} core statements, {} core VM steps",
        phase.up,
        phase.up_kinds,
        phase.down,
        phase.down_kinds,
        phase.core_ticks,
        phase.core_statements,
        phase.core_vm_steps
    );
}

/// Bob opens 100 live queries, one per row, in one go; then the same rows
/// through one query, and through one over the whole table. Prints what
/// each costs the core to open and to fan out one write to a row they all
/// cover (`--nocapture`), and holds the core to what makes them cheap on a
/// Durable Object: serving subscriptions and fanning out a write never
/// asks about the schema, and one query over the rows costs a fraction of
/// a query per row.
///
/// ```text
///             open                      one write
/// 100 × 1 row  100 reads up              same cost in every case
/// 1 × IN(100)  1 read up, ≤ 1/10 stmts
/// 1 × table    1 read up
/// ```
#[test]
fn many_small_live_queries_against_one() {
    let many = Rig::new("many");
    let _subs: Vec<_> = (0..ROWS).map(|n| many.subscribe(by_id(n))).collect();
    let open_many = many.settle();
    let write_many = many.write_one();

    let one = Rig::new("one");
    let ids = (0..ROWS).map(|n| lit(Value::Uuid(row(n).0)));
    let _sub = one.subscribe(Query::from("items").filter(in_list(col("id"), ids)));
    let open_one = one.settle();
    let write_one = one.write_one();

    let all = Rig::new("all");
    let _sub = all.subscribe(Query::from("items"));
    let open_all = all.settle();
    let write_all = all.write_one();

    eprintln!("{ROWS} live queries, one row each:");
    print("open", &open_many);
    print("one write", &write_many);
    eprintln!("one live query, id IN ({ROWS} ids):");
    print("open", &open_one);
    print("one write", &write_one);
    eprintln!("one live query, whole table ({ROWS} rows):");
    print("open", &open_all);
    print("one write", &write_all);

    for (label, phase) in [
        ("open 100", &open_many),
        ("write 100", &write_many),
        ("open IN", &open_one),
        ("write IN", &write_one),
        ("open all", &open_all),
        ("write all", &write_all),
    ] {
        assert_eq!(
            (phase.core_schema_reads, phase.core_schema_pragmas),
            (0, 0),
            "{label}: the core asked about the schema"
        );
    }
    assert!(
        open_one.core_statements * 10 <= open_many.core_statements,
        "one IN query opens for a tenth of 100 small ones: {} vs {}",
        open_one.core_statements,
        open_many.core_statements
    );
    assert_eq!(write_one.core_statements, write_many.core_statements);
    assert_eq!(write_all.core_statements, write_many.core_statements);
}
