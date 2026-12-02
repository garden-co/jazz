//! The encrypted text merge equivalence fuzz (E2EE protocol §5.7,
//! "Equivalence with plaintext"; `INV-E2EE-MERGE-3`): an app whose
//! `docs.body` is an encrypted text column and the same app in plaintext
//! run the same random schedule, and at every step every key holder reads
//! exactly what the plaintext app's same device reads.
//!
//! ```text
//!   schedule (seeded) ──┬─► encrypted world: authority + key holders (real hooks)
//!                       └─► plaintext twin:  authority + plain clients
//!   after every step, per device: encrypted read == plaintext read
//!     (a row may be left out `merge-pending` while its inputs are fetched;
//!      never a different value, never a value as sent)
//!   at the end, all online: every row equal, none pending
//! ```
//!
//! Steps: whole writes built on what the device shows, null writes, two
//! writes of the cell in one commit (a chain), text edits (`editedFrom`)
//! from the shown value or an older one, inserts, and syncs of random
//! subsets of devices (offline chains and interleavings). Per seed: the
//! strategy (text, markdown, html), nullability, and sometimes a tiny merge
//! budget (overruns fall back to the value as sent on both sides).
//!
//! `JAZZ_E2EE_MERGE_FUZZ_SEEDS` and `JAZZ_E2EE_MERGE_FUZZ_STEPS` scale it;
//! `JAZZ_E2EE_MERGE_FUZZ_SEED` replays one seed.

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, InsertOptions, LargeValueUpdate, ReadOpts, ReadTier, SyncMessage,
    Transport, TransportError, UpdateOptions, Upstream, WriteTarget, block_on,
};
use jazz::e2ee::{E2eeDeclarations, EncryptedColumn, EncryptionEntry, PlainType, TextMerge};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase, SnapshotRef};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::deployment::artifact::system_tables::{
    MERGE_RESOLUTIONS, merge_resolutions_table,
};
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, Operation, PolicyExpr, RowDescriptor,
    Schema, TableName, TablePolicies, TableSchema,
};
use jazz::wire::{WireFeatures, current_wire_features};
use jazz_e2ee::OsRandom;
use jazz_e2ee::registry::Registry;
use jazz_e2ee_client::{ClientConfig, E2eeClient, MemoryStore};
use jazz_sim::distributions::Lcg;

const ACCOUNT: &str = "a11ce000-0000-5000-8000-00000000a11c";
const ENVIRONMENT: &str = "sim";
const DEVICES: usize = 3;

fn app_id() -> jazz::app_id::AppId {
    jazz::app_id::AppId::from_name("jazz-sim-e2ee-text-merges")
}

// ---- the app, twice ----

fn allow_all() -> TablePolicies {
    TablePolicies::new()
        .with_select(PolicyExpr::True)
        .with_insert(PolicyExpr::True)
        .with_update(Some(PolicyExpr::True), PolicyExpr::True)
        .with_delete(PolicyExpr::True)
}

/// The app: `projects(name)` (the space table) and `docs(projectId, title,
/// body)`. Encrypted: `body` is stored as bytes with the text strategy,
/// with `__e2ee_merge_resolutions` (R19). Plaintext: `body` is text with
/// the same strategy.
fn schema(
    encrypted: bool,
    strategy: ColumnMergeStrategy,
    nullable: bool,
    branched: bool,
) -> JazzSchema {
    let table = |columns: Vec<ColumnDescriptor>, branch_by: Vec<String>| TableSchema {
        columns: RowDescriptor::new(columns),
        indexed_columns: None,
        composite_indexes: Vec::new(),
        policies: allow_all(),
        branch_by: branch_by.into_iter().map(Into::into).collect(),
        history: Default::default(),
    };
    let body = if encrypted {
        // Stored as required bytes, as the protocol prescribes.
        ColumnDescriptor::new("body", ColumnType::Bytea).merge_strategy(strategy)
    } else {
        let body = ColumnDescriptor::new("body", ColumnType::Text).merge_strategy(strategy);
        if nullable { body.nullable() } else { body }
    };
    let mut schema = Schema::from([
        (
            TableName::new("projects"),
            table(
                vec![ColumnDescriptor::new("name", ColumnType::Text)],
                Vec::new(),
            ),
        ),
        (
            TableName::new("docs"),
            table(
                [
                    ColumnDescriptor::new("projectId", ColumnType::Uuid).references("projects"),
                    ColumnDescriptor::new("title", ColumnType::Text),
                    body,
                ]
                .into_iter()
                .chain(branched.then(|| ColumnDescriptor::new("branch_id", ColumnType::Uuid)))
                .collect(),
                if branched {
                    vec!["branch_id".to_owned()]
                } else {
                    Vec::new()
                },
            ),
        ),
    ]);
    if encrypted {
        let mut merges = merge_resolutions_table();
        merges.policies = TablePolicies::new().with_select(PolicyExpr::InheritsFrom {
            operation: Operation::Select,
            table_column: "tableId".to_owned(),
            id_column: "rowId".to_owned(),
            tables: vec!["docs".to_owned()],
            branch_column: Some("branch".to_owned()),
        });
        schema.insert(TableName::from(MERGE_RESOLUTIONS), merges);
    }
    JazzSchema::new(&schema).unwrap()
}

fn declarations(strategy: ColumnMergeStrategy, nullable: bool) -> E2eeDeclarations {
    E2eeDeclarations {
        app_id: app_id(),
        environment: ENVIRONMENT.to_owned(),
        settings: Default::default(),
        tables: BTreeMap::from([(
            "docs".to_owned(),
            EncryptionEntry {
                space: "projectId".to_owned(),
                scope: "projects".to_owned(),
                columns: BTreeMap::from([(
                    "body".to_owned(),
                    EncryptedColumn {
                        plain: PlainType {
                            column_type: ColumnType::Text,
                            nullable,
                            default: None,
                        },
                        sealed_type: None,
                        merge: Some(TextMerge {
                            strategy,
                            function: jazz_text::MERGE_FN,
                        }),
                    },
                )]),
                equality: Vec::new(),
            },
        )]),
    }
}

// ---- links ----

struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> WireFeatures {
        current_wire_features()
    }
}

fn link(server: &Db, client: &Db) -> Upstream {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
    })));
    block_on(server.accept_subscriber(
        Box::new(Pipe {
            out: down,
            inbound: up,
        }),
        AuthorSubject::SYSTEM,
    ))
    .unwrap();
    upstream
}

fn identity(node: u8) -> DbIdentity {
    DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author: AuthorSubject::SYSTEM,
    }
}

// ---- branch views ----

/// Where a device reads and writes docs: the root of an unbranched table,
/// or, branched, main, a draft through a live view of main, or the draft
/// through a view frozen at the newest capture.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum View {
    Root,
    Main,
    Draft,
    Frozen,
}

fn branch(byte: u8) -> BranchSelector {
    BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes([byte; 16])))])
}

fn main_branch() -> BranchSelector {
    branch(0x10)
}

fn draft_branch() -> BranchSelector {
    branch(0x20)
}

// ---- a world ----

/// What a device shows for a doc's body: the value, or the code the read
/// left the row out with.
type Shown = Result<Option<String>, &'static str>;

struct Device {
    db: Db,
    client: Option<E2eeClient>,
    _link: Upstream,
    /// Live reads of the docs through each view, so the device holds them,
    /// with the view each reads and the rows it shows now.
    docs: RefCell<
        Vec<(
            View,
            jazz::db::SubscriptionStream,
            BTreeMap<RowUuid, Option<String>>,
        )>,
    >,
}

struct World {
    encrypted: bool,
    nullable: bool,
    branched: bool,
    /// The newest capture of the authority, which frozen views are at.
    snapshot: RefCell<Option<SnapshotRef>>,
    server: Db,
    /// The last device syncs through this relay (a keyless replica that
    /// serves it), which forwards marks and annotations and may lose its
    /// annotations (`Unknown` origins, SPEC 8 §8.13).
    relay: Db,
    _relay_link: Upstream,
    _relay_docs: jazz::db::SubscriptionStream,
    devices: Vec<Device>,
}

/// The project every doc is in: a version 7 UUID, as row IDs are.
const PROJECT: [u8; 16] = [
    0x01, 0x9a, 0x00, 0x00, 0x00, 0x00, 0x70, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x70,
];

impl World {
    fn new(
        encrypted: bool,
        strategy: ColumnMergeStrategy,
        nullable: bool,
        branched: bool,
        budget: u64,
    ) -> Self {
        let schema = |encrypted| schema(encrypted, strategy, nullable, branched);
        let server = block_on(Db::open(DbConfig::new(schema(encrypted), identity(0)))).unwrap();
        block_on(server.set_authority()).unwrap();
        server.set_merge_budget_for_test(budget);
        let relay = block_on(Db::open(DbConfig::new(schema(encrypted), identity(0x60)))).unwrap();
        let relay_link = link(&server, &relay);
        let relay_docs = block_on(relay.subscribe(
            &relay.prepare_query(&Query::from("docs")).unwrap(),
            Default::default(),
        ))
        .unwrap();
        let mut world = World {
            encrypted,
            nullable,
            branched,
            snapshot: RefCell::new(None),
            server,
            relay,
            _relay_link: relay_link,
            _relay_docs: relay_docs,
            devices: Vec::new(),
        };
        let mut key = None;
        for i in 0..DEVICES {
            let client = encrypted.then(|| {
                let client = block_on(E2eeClient::open(ClientConfig {
                    store: Rc::new(MemoryStore::new()),
                    declarations: declarations(strategy, nullable),
                    account_id: ACCOUNT.to_owned(),
                    registry: Registry::builtin(),
                    random: Box::new(OsRandom),
                    device_account: None,
                }))
                .unwrap();
                client.set_merge_budget(budget);
                client.set_merge_mismatch_check(true);
                client
            });
            let mut config = DbConfig::new(schema(encrypted), identity(1 + i as u8));
            if let Some(client) = &client {
                config = config.with_e2ee(client.hooks());
            }
            let db = block_on(Db::open(config)).unwrap();
            db.set_merge_budget_for_test(budget);
            let upstream = if i == DEVICES - 1 {
                link(&world.relay, &db)
            } else {
                link(&world.server, &db)
            };
            world.devices.push(Device {
                db,
                client,
                _link: upstream,
                docs: RefCell::new(Vec::new()),
            });
            for view in world.views() {
                world.watch(i, view);
            }
            world.sync(&[i]);
            if i == 0 {
                block_on(world.devices[0].db.insert(
                    "projects",
                    BTreeMap::from([("name".to_owned(), Value::String("plans".to_owned()))]),
                    InsertOptions {
                        row_id: Some(RowUuid::from_bytes(PROJECT)),
                        ..Default::default()
                    },
                ))
                .unwrap();
                world.sync(&[0]);
            }
            if let Some(client) = &world.devices[i].client {
                assert!(block_on(client.prepare(&world.devices[i].db)).unwrap());
                let db = &world.devices[i].db;
                let scope = block_on(db.table_identity("projects")).unwrap().unwrap().0;
                let address = jazz_e2ee::protocol::records::space::SpaceAddress::new(
                    &scope.to_string(),
                    &uuid::Uuid::from_bytes(PROJECT).to_string(),
                )
                .unwrap();
                let held = key
                    .get_or_insert_with(|| {
                        jazz_e2ee_client::testing::fixture_space_key(
                            &client.device().unwrap(),
                            &address,
                            &app_id(),
                            ENVIRONMENT,
                            ACCOUNT,
                        )
                    })
                    .clone();
                client.record_fixture_rotation_check(held.address());
                block_on(client.keep(held)).unwrap();
            }
        }
        world.sync_all();
        world
    }

    /// The views docs are read and written through.
    fn views(&self) -> Vec<View> {
        match (self.branched, self.snapshot.borrow().is_some()) {
            (false, _) => vec![View::Root],
            (true, false) => vec![View::Main, View::Draft],
            (true, true) => vec![View::Main, View::Draft, View::Frozen],
        }
    }

    fn target(&self, view: View) -> WriteTarget {
        match view {
            View::Root => WriteTarget::Root,
            View::Main => WriteTarget::BranchView {
                head: main_branch(),
                base: None,
            },
            View::Draft => WriteTarget::BranchView {
                head: draft_branch(),
                base: Some(BranchViewBase::Current(main_branch())),
            },
            View::Frozen => WriteTarget::BranchView {
                head: draft_branch(),
                base: Some(BranchViewBase::Snapshot {
                    branch: main_branch(),
                    snapshot: self.snapshot.borrow().clone().expect("a capture"),
                }),
            },
        }
    }

    fn read_opts(&self, view: View, tier: ReadTier) -> ReadOpts {
        let opts = ReadOpts::for_read_tier(tier);
        match self.target(view) {
            WriteTarget::BranchView { head, base } => opts.branch_view(head, base),
            WriteTarget::Root => opts,
        }
    }

    /// Device `i` keeps a live read of the docs through `view`.
    fn watch(&self, i: usize, view: View) {
        let db = &self.devices[i].db;
        // A frozen view needs the authority's state at its cut.
        let tier = if view == View::Frozen {
            ReadTier::Remote
        } else {
            ReadTier::LocalFirst
        };
        let stream = block_on(db.subscribe(
            &db.prepare_query(&Query::from("docs")).unwrap(),
            self.read_opts(view, tier),
        ))
        .unwrap();
        self.devices[i]
            .docs
            .borrow_mut()
            .push((view, stream, BTreeMap::new()));
    }

    /// The authority captures its state: frozen views are at it from now.
    /// Everything in flight settles first, so both twins cut at the same
    /// state (a cut taken while a write crosses the relay could fall on
    /// either side of it, which is timing, not merging).
    fn capture(&self) {
        self.sync_all();
        let first = self.snapshot.borrow().is_none();
        *self.snapshot.borrow_mut() = Some(block_on(self.server.capture_snapshot()).unwrap());
        // Every device syncs past the cut before it reads at it.
        self.sync_all();
        if first {
            for i in 0..self.devices.len() {
                self.watch(i, View::Frozen);
            }
        }
    }

    fn sync(&self, online: &[usize]) {
        self.sync_rounds(online, 12);
    }

    /// `rounds` rounds of ticks: a short one leaves answers in flight.
    fn sync_rounds(&self, online: &[usize], rounds: usize) {
        let relayed = online.contains(&(DEVICES - 1));
        for _ in 0..rounds {
            for &i in online {
                block_on(self.devices[i].db.tick()).unwrap();
            }
            if relayed {
                block_on(self.relay.tick()).unwrap();
            }
            block_on(self.server.tick()).unwrap();
            if relayed {
                block_on(self.relay.tick()).unwrap();
            }
        }
        for &i in online {
            block_on(self.devices[i].db.tick()).unwrap();
        }
    }

    fn sync_all(&self) {
        let all: Vec<usize> = (0..self.devices.len()).collect();
        self.sync(&all);
    }

    fn body(&self, body: Option<&str>) -> Value {
        match body {
            Some(text) if self.nullable && !self.encrypted => {
                Value::Nullable(Some(Box::new(Value::String(text.to_owned()))))
            }
            Some(text) if self.nullable => {
                Value::Nullable(Some(Box::new(Value::String(text.to_owned()))))
            }
            Some(text) => Value::String(text.to_owned()),
            None => Value::Nullable(None),
        }
    }

    fn insert(&self, i: usize, row: RowUuid, body: Option<&str>) -> Result<(), jazz::db::Error> {
        let mut cells = BTreeMap::from([
            (
                "projectId".to_owned(),
                Value::Uuid(uuid::Uuid::from_bytes(PROJECT)),
            ),
            ("title".to_owned(), Value::String("t".to_owned())),
            ("body".to_owned(), self.body(body)),
        ]);
        if self.branched {
            cells.insert(
                "branch_id".to_owned(),
                Value::Uuid(uuid::Uuid::from_bytes([0x10; 16])),
            );
        }
        block_on(self.devices[i].db.insert(
            "docs",
            cells,
            InsertOptions {
                row_id: Some(row),
                target: if self.branched {
                    jazz::db::ExactWriteTarget::Branch(main_branch())
                } else {
                    jazz::db::ExactWriteTarget::Root
                },
                ..Default::default()
            },
        ))
        .map(drop)
    }

    fn update_opts(&self, view: View) -> UpdateOptions {
        UpdateOptions {
            target: self.target(view),
            ..Default::default()
        }
    }

    fn write(
        &self,
        i: usize,
        view: View,
        row: RowUuid,
        body: Option<&str>,
    ) -> Result<(), jazz::db::Error> {
        block_on(self.devices[i].db.update(
            "docs",
            row,
            BTreeMap::from([("body".to_owned(), self.body(body))]),
            self.update_opts(view),
        ))
        .map(drop)
    }

    /// Two writes of the cell in one commit: a chain.
    fn write_twice(
        &self,
        i: usize,
        view: View,
        row: RowUuid,
        first: Option<&str>,
        second: Option<&str>,
    ) -> Result<(), jazz::db::Error> {
        let tx = block_on(self.devices[i].db.mergeable_tx())?;
        for body in [first, second] {
            block_on(tx.update(
                "docs",
                row,
                BTreeMap::from([("body".to_owned(), self.body(body))]),
                self.update_opts(view),
            ))?;
        }
        block_on(tx.commit()).map(drop)
    }

    fn text_edit(
        &self,
        i: usize,
        view: View,
        row: RowUuid,
        edited_from: &str,
        text: &str,
    ) -> Result<(), jazz::db::Error> {
        block_on(self.devices[i].db.update_with_large_value_mutations(
            "docs",
            row,
            BTreeMap::new(),
            vec![LargeValueUpdate::TextEdit {
                column: "body".to_owned(),
                text: text.to_owned(),
                edited_from: edited_from.to_owned(),
            }],
            self.update_opts(view),
        ))
        .map(drop)
    }

    /// What device `i` shows of every doc through every view, locally.
    fn read(&self, i: usize) -> BTreeMap<View, BTreeMap<RowUuid, Shown>> {
        self.views()
            .into_iter()
            .map(|view| (view, self.read_view(i, view)))
            .collect()
    }

    /// What each of device `i`'s live reads shows now, by view: its events
    /// applied to the rows it showed.
    fn live(&self, i: usize) -> Vec<(View, BTreeMap<RowUuid, Option<String>>)> {
        let mut docs = self.devices[i].docs.borrow_mut();
        let mut out = Vec::new();
        for (view, stream, shown) in docs.iter_mut() {
            while let Some(event) = stream.try_next_event() {
                let jazz::db::SubscriptionEvent::Delta {
                    reset,
                    added,
                    updated,
                    removed,
                    ..
                } = event
                else {
                    continue;
                };
                if reset {
                    shown.clear();
                }
                for gone in &removed {
                    shown.remove(&gone.row_uuid);
                }
                for row in added.iter().chain(updated.iter()) {
                    shown.insert(row.row.row_uuid(), text_of(row.row.cell("body")));
                }
            }
            out.push((*view, shown.clone()));
        }
        out
    }

    /// Device `i`'s strict read of the docs through `view`: what it
    /// returns, or the reason it fails.
    fn read_strict(
        &self,
        i: usize,
        view: View,
    ) -> Result<BTreeMap<RowUuid, Option<String>>, String> {
        let db = &self.devices[i].db;
        let query = db.prepare_query(&Query::from("docs")).unwrap();
        match block_on(db.all_strict(&query, self.read_opts(view, ReadTier::LocalOnly))) {
            Ok(rows) => Ok(rows
                .iter()
                .map(|row| (row.row_uuid(), text_of(row.cell("body"))))
                .collect()),
            Err(error) => Err(error
                .reason
                .map(|r| r.as_str().to_owned())
                .unwrap_or(error.message)),
        }
    }

    fn read_view(&self, i: usize, view: View) -> BTreeMap<RowUuid, Shown> {
        let db = &self.devices[i].db;
        let query = Query::from("docs");
        let bytes = postcard::to_allocvec(&query).unwrap();
        let (_, unreadable) = block_on(db.all_serialized_query_reporting(
            &bytes,
            self.read_opts(view, ReadTier::LocalOnly),
            None,
            None,
            None,
        ))
        .unwrap();
        let rows = block_on(db.all(
            &db.prepare_query(&query).unwrap(),
            self.read_opts(view, ReadTier::LocalOnly),
        ))
        .unwrap();
        let mut out: BTreeMap<RowUuid, Shown> = rows
            .iter()
            .map(|row| (row.row_uuid(), Ok(text_of(row.cell("body")))))
            .collect();
        for left in unreadable {
            out.insert(left.id, Err(left.code));
        }
        out
    }
}

fn text_of(value: Option<Value>) -> Option<String> {
    match value {
        Some(Value::String(text)) => Some(text),
        Some(Value::Nullable(Some(inner))) => text_of(Some(*inner)),
        Some(Value::Nullable(None)) | None => None,
        Some(other) => panic!("not text: {other:?}"),
    }
}

// ---- the schedule ----

const WORDS: &[&str] = &[
    "alpha", "beta", "gamma", "delta", "the", "quick", "fox", "a", "b", "é", "日本", "🙂",
];
const MARKUP_MD: &[&str] = &["**", "# ", "- ", "[x](y)", "`", "\n"];
const MARKUP_HTML: &[&str] = &["<b>", "</b>", "<p>", "</p>", "&amp;", "<br/>"];

/// `base` with one random edit: insert, delete, replace or append words
/// (and markup for markdown and html).
fn mutate(rng: &mut Lcg, base: &str, strategy: ColumnMergeStrategy) -> String {
    let mut tokens: Vec<String> = base
        .split(' ')
        .filter(|t| !t.is_empty())
        .map(str::to_owned)
        .collect();
    let word = |rng: &mut Lcg| -> String {
        let markup = match strategy {
            ColumnMergeStrategy::Markdown => MARKUP_MD,
            ColumnMergeStrategy::Html => MARKUP_HTML,
            _ => &[][..],
        };
        if !markup.is_empty() && rng.chance(1, 4) {
            (*rng.choose(markup)).to_owned()
        } else {
            (*rng.choose(WORDS)).to_owned()
        }
    };
    match rng.usize(4) {
        0 => {
            let at = rng.usize(tokens.len() + 1);
            let w = word(rng);
            tokens.insert(at, w);
        }
        1 if !tokens.is_empty() => {
            let at = rng.usize(tokens.len());
            let n = 1 + rng.usize(2.min(tokens.len() - at));
            tokens.drain(at..at + n);
        }
        2 if !tokens.is_empty() => {
            let at = rng.usize(tokens.len());
            tokens[at] = word(rng);
        }
        _ => {
            let w = word(rng);
            tokens.push(w);
        }
    }
    tokens.truncate(40);
    tokens.join(" ")
}

#[derive(Debug, Clone)]
enum Step {
    Insert {
        device: usize,
        row: RowUuid,
        body: Option<String>,
    },
    Write {
        device: usize,
        view: View,
        row: RowUuid,
        body: Option<String>,
    },
    Twice {
        device: usize,
        view: View,
        row: RowUuid,
        first: Option<String>,
        second: Option<String>,
    },
    Edit {
        device: usize,
        view: View,
        row: RowUuid,
        from: String,
        text: String,
    },
    Sync {
        online: Vec<usize>,
        rounds: usize,
    },
    /// The relay loses its annotations (a dropped cache, a restart).
    RelayForgets,
    /// Both authorities capture their state: frozen views are at it.
    Capture,
}

struct Run {
    seed: u64,
    strategy: ColumnMergeStrategy,
    nullable: bool,
    branched: bool,
    budget: u64,
    encrypted: World,
    plain: World,
    rows: Vec<RowUuid>,
    /// Values each plaintext device has shown, per view and row (for stale
    /// edits, and what a live read may still show).
    seen: Vec<BTreeMap<(View, RowUuid), Vec<Option<String>>>>,
    /// Values each plaintext device's live reads have shown, per view and
    /// row.
    live_seen: Vec<BTreeMap<(View, RowUuid), Vec<Option<String>>>>,
    log: Vec<Step>,
    pending_seen: usize,
    marks: usize,
}

impl Run {
    fn new(seed: u64) -> Self {
        let mut rng = Lcg::new(seed);
        let strategy = *rng.choose(&[
            ColumnMergeStrategy::Text,
            ColumnMergeStrategy::Markdown,
            ColumnMergeStrategy::Html,
        ]);
        let nullable = rng.chance(1, 2);
        let branched = rng.chance(1, 3);
        // Sometimes a budget so small that merges overrun it.
        let budget = if rng.chance(1, 5) {
            40
        } else {
            jazz_text::MERGE_WORK_BUDGET
        };
        Run {
            seed,
            strategy,
            nullable,
            branched,
            budget,
            encrypted: World::new(true, strategy, nullable, branched, budget),
            plain: World::new(false, strategy, nullable, branched, budget),
            rows: Vec::new(),
            seen: vec![BTreeMap::new(); DEVICES],
            live_seen: vec![BTreeMap::new(); DEVICES],
            log: Vec::new(),
            pending_seen: 0,
            marks: 0,
        }
    }

    fn fail(&self, what: String) -> ! {
        let decisions = |world: &World| {
            world
                .server
                .merge_decisions_for_test()
                .into_iter()
                .map(|d| {
                    format!(
                        "  at {} base {:?} held {:?} sent {:?} chain {}",
                        d.at,
                        d.base,
                        d.held,
                        d.sent,
                        d.chain.len()
                    )
                })
                .collect::<Vec<_>>()
                .join("\n")
        };
        panic!(
            "seed {} ({:?}, nullable {}, branched {}, budget {}): {what}\nencrypted decisions:\n{}\nplaintext decisions:\n{}\nsteps:\n{}",
            self.seed,
            self.strategy,
            self.nullable,
            self.branched,
            self.budget,
            decisions(&self.encrypted),
            decisions(&self.plain),
            self.log
                .iter()
                .enumerate()
                .map(|(n, step)| format!("  {n}: {step:?}"))
                .collect::<Vec<_>>()
                .join("\n")
        )
    }

    /// Apply `step` to both worlds; a step the encrypted world refuses
    /// (a text edit over a cell it cannot establish yet) is skipped in
    /// both. A write both refuse alike (a frozen view over a row not at
    /// its cut, say) is skipped too.
    fn apply(&mut self, step: Step) {
        let both = |run: &Run, f: &dyn Fn(&World) -> Result<(), jazz::db::Error>| match f(
            &run.encrypted
        ) {
            Ok(()) => {
                if let Err(error) = f(&run.plain) {
                    run.fail(format!(
                        "the plaintext app refused what the encrypted one took: {error:?}"
                    ));
                }
                true
            }
            Err(error)
                if matches!(
                    error.reason.map(|r| r.as_str()),
                    Some("merge-pending") | Some("key-pending")
                ) =>
            {
                false
            }
            Err(error) => match f(&run.plain) {
                Err(_) => false,
                Ok(()) => run.fail(format!(
                    "the encrypted app refused a write the plaintext one took: {error:?}"
                )),
            },
        };
        let applied = match &step {
            Step::Insert { device, row, body } => {
                both(self, &|w| w.insert(*device, *row, body.as_deref()))
            }
            Step::Write {
                device,
                view,
                row,
                body,
            } => both(self, &|w| w.write(*device, *view, *row, body.as_deref())),
            Step::Twice {
                device,
                view,
                row,
                first,
                second,
            } => both(self, &|w| {
                w.write_twice(*device, *view, *row, first.as_deref(), second.as_deref())
            }),
            Step::Edit {
                device,
                view,
                row,
                from,
                text,
            } => both(self, &|w| w.text_edit(*device, *view, *row, from, text)),
            Step::Sync { online, rounds } => {
                self.encrypted.sync_rounds(online, *rounds);
                self.plain.sync_rounds(online, *rounds);
                true
            }
            Step::RelayForgets => {
                self.encrypted.relay.forget_origins_for_test();
                true
            }
            Step::Capture => {
                self.encrypted.capture();
                self.plain.capture();
                true
            }
        };
        if applied {
            if let Step::Insert { row, .. } = &step {
                self.rows.push(*row);
            }
            self.log.push(step);
        }
    }

    /// Every device of the encrypted world shows what the same device of
    /// the plaintext app shows through every view, or leaves a row out
    /// `merge-pending`.
    fn check(&mut self, settled: bool) {
        for device in 0..DEVICES {
            let plain = self.plain.read(device);
            let encrypted = self.encrypted.read(device);
            for (view, plain) in &plain {
                let encrypted = &encrypted[view];
                for (row, shown) in plain {
                    let Ok(value) = shown else {
                        self.fail(format!(
                            "the plaintext app left out {row:?} through {view:?}: {shown:?}"
                        ));
                    };
                    let seen = self.seen[device].entry((*view, *row)).or_default();
                    if seen.last() != Some(value) {
                        seen.push(value.clone());
                    }
                    match encrypted.get(row) {
                        Some(Ok(e)) if e == value => {}
                        Some(Err("merge-pending")) if !settled => self.pending_seen += 1,
                        other => self.fail(format!(
                            "device {device}, {view:?}, row {row:?}: plaintext shows {value:?}, encrypted shows {other:?}"
                        )),
                    }
                }
                if let Some(extra) = encrypted.keys().find(|row| !plain.contains_key(row)) {
                    self.fail(format!(
                        "device {device} shows {extra:?} through {view:?}, which the plaintext app does not"
                    ));
                }
                // A strict read returns exactly the plaintext app's rows, or
                // fails `merge-pending`: never a value as sent, never a
                // skipped row.
                match self.encrypted.read_strict(device, *view) {
                    Ok(strict) => {
                        let expected: BTreeMap<RowUuid, Option<String>> = plain
                            .iter()
                            .map(|(row, shown)| (*row, shown.clone().unwrap()))
                            .collect();
                        if strict != expected {
                            self.fail(format!(
                                "device {device}, {view:?}: a strict read returned {strict:?}, the plaintext app shows {expected:?}"
                            ));
                        }
                    }
                    Err(reason) if reason == "merge-pending" && !settled => {}
                    Err(reason) => self.fail(format!(
                        "device {device}, {view:?}: a strict read failed: {reason}"
                    )),
                }
            }
            // Each live read shows what the plaintext app's same live read
            // shows, or (while inputs are fetched) leaves a row out or
            // still shows a value that read showed before: never a value
            // as sent.
            let plain_live = self.plain.live(device);
            for ((view, live), (_, twin)) in self.encrypted.live(device).into_iter().zip(plain_live)
            {
                for (row, value) in &live {
                    // Live reads refresh on their own schedule (the
                    // encrypted one also when merge data arrives), so mid-run
                    // a value either twin read showed is fine; settled, they
                    // must be equal.
                    let shown = self.live_seen[device].get(&(view, *row));
                    let read = self.seen[device].get(&(view, *row));
                    if twin.get(row) != Some(value)
                        && !shown.is_some_and(|shown| shown.contains(value))
                        && !read.is_some_and(|read| read.contains(value))
                    {
                        self.fail(format!(
                            "device {device}, {view:?} live read shows {row:?} as {value:?}; the plaintext live read shows {:?}",
                            twin.get(row)
                        ));
                    }
                }
                if settled && live != twin {
                    self.fail(format!(
                        "device {device}, {view:?}: settled, the live read shows {live:?}, the plaintext live read {twin:?}"
                    ));
                }
                for (row, value) in twin {
                    let seen = self.live_seen[device].entry((view, row)).or_default();
                    if seen.last() != Some(&value) {
                        seen.push(value);
                    }
                }
            }
        }
    }

    /// One random step, built on what the plaintext device shows (which the
    /// checks make the encrypted device's too).
    fn step(&mut self, rng: &mut Lcg, n: usize) {
        let device = rng.usize(DEVICES);
        let views = self.plain.views();
        let view = views[rng.usize(views.len())];
        let shown = self.plain.read_view(device, view);
        let pick = |rng: &mut Lcg, rows: &[RowUuid]| rows[rng.usize(rows.len())];
        let value = |rng: &mut Lcg, base: Option<&String>, run: &Run| -> Option<String> {
            if run.nullable && rng.chance(1, 10) {
                None
            } else {
                Some(mutate(
                    rng,
                    base.map(String::as_str).unwrap_or(""),
                    run.strategy,
                ))
            }
        };
        let step = if self.rows.len() < 2 || rng.chance(1, 20) {
            // A version 7 UUID unique to the seed and step.
            let mut id = [0u8; 16];
            id[..8].copy_from_slice(&self.seed.to_be_bytes());
            id[8..].copy_from_slice(&(n as u64).to_be_bytes());
            id[6] = 0x70 | (id[6] & 0x0f);
            id[8] = 0x80 | (id[8] & 0x3f);
            let body = value(rng, Some(&"seed text".to_owned()), self);
            Step::Insert {
                device,
                row: RowUuid::from_bytes(id),
                body,
            }
        } else if self.branched && rng.chance(1, 25) {
            Step::Capture
        } else if !shown.keys().any(|row| self.rows.contains(row)) {
            // The device holds none of the docs through this view yet.
            Step::Sync {
                online: (0..DEVICES).collect(),
                rounds: 12,
            }
        } else {
            let held: Vec<RowUuid> = shown.keys().copied().collect();
            let row = pick(rng, &held);
            let current = shown
                .get(&row)
                .and_then(|s| s.as_ref().ok())
                .cloned()
                .flatten();
            match rng.weighted_index(&[30, 8, 12, 30, 3]) {
                0 => Step::Write {
                    device,
                    view,
                    row,
                    body: value(rng, current.as_ref(), self),
                },
                1 => {
                    let first = value(rng, current.as_ref(), self);
                    let second = value(rng, first.as_ref().or(current.as_ref()), self);
                    Step::Twice {
                        device,
                        view,
                        row,
                        first,
                        second,
                    }
                }
                2 => {
                    let seen: Vec<String> = self.seen[device]
                        .get(&(view, row))
                        .into_iter()
                        .flatten()
                        .flatten()
                        .cloned()
                        .collect();
                    let from = if !seen.is_empty() && rng.chance(1, 3) {
                        seen[rng.usize(seen.len())].clone()
                    } else {
                        current.clone().unwrap_or_default()
                    };
                    let text = mutate(rng, &from, self.strategy);
                    Step::Edit {
                        device,
                        view,
                        row,
                        from,
                        text,
                    }
                }
                4 => Step::RelayForgets,
                _ => {
                    let online: Vec<usize> = (0..DEVICES).filter(|_| rng.chance(1, 2)).collect();
                    // Sometimes too short for every answer to arrive.
                    let rounds = if rng.chance(1, 3) {
                        1 + rng.usize(3)
                    } else {
                        12
                    };
                    Step::Sync { online, rounds }
                }
            }
        };
        self.apply(step);
    }
}

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn run_seed(seed: u64, steps: usize) -> Run {
    let mut run = Run::new(seed);
    let mut rng = Lcg::new(seed ^ 0x9e37_79b9_7f4a_7c15);
    for n in 0..steps {
        run.step(&mut rng, n);
        run.check(false);
    }
    // Everyone online, long enough for every fetch to be answered.
    for _ in 0..3 {
        run.encrypted.sync_all();
        run.plain.sync_all();
    }
    run.check(true);
    run.marks = jazz_sim_count(&run.encrypted.server, MERGE_RESOLUTIONS);
    run
}

fn jazz_sim_count(db: &Db, table: &str) -> usize {
    block_on(db.all(
        &db.prepare_query(&Query::from(table)).unwrap(),
        ReadOpts::for_read_tier(ReadTier::LocalOnly),
    ))
    .unwrap()
    .len()
}

/// Contract: for every seed, every key holder's reads equal the plaintext
/// app's at every step, and once everyone is online, every row equal and
/// none pending (E2EE protocol §5.7, "Equivalence with plaintext").
#[test]
fn encrypted_text_merges_read_as_the_plaintext_app_reads() {
    let steps = env("JAZZ_E2EE_MERGE_FUZZ_STEPS", 40) as usize;
    let seeds: Vec<u64> = match std::env::var("JAZZ_E2EE_MERGE_FUZZ_SEED") {
        Ok(seed) => vec![seed.parse().unwrap()],
        Err(_) => (1..=env("JAZZ_E2EE_MERGE_FUZZ_SEEDS", 12)).collect(),
    };
    let (mut marks, mut pending) = (0, 0);
    for seed in seeds {
        let run = run_seed(seed, steps);
        marks += run.marks;
        pending += run.pending_seen;
    }
    // The schedule must actually exercise merges, or it proves nothing.
    assert!(marks > 0, "no seed produced a mark");
    eprintln!("merge rows: {marks}, reads that waited on inputs: {pending}");
}
