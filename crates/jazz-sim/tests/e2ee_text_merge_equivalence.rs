//! The encrypted text merge equivalence fuzz (E2EE protocol §5.7,
//! "Equivalence with plaintext"; `INV-E2EE-MERGE-3`): an app with
//! encrypted text columns and the same app in plaintext run the same
//! random schedule, and at every step every key holder reads exactly what
//! the plaintext app's same device reads.
//!
//! ```text
//!   schedule (seeded) ──┬─► encrypted world: authority + key holders (real hooks), relay
//!                       └─► plaintext twin:  authority + plain clients, relay
//!   after every step, per device and view:
//!     one-shot read == twin's        (a row may be left out `merge-pending`)
//!     strict read   == twin's        (or fails `merge-pending`)
//!     live read     == twin's live or one-shot value now (never one it moved past)
//!     no read shows a merged write's value as sent once the twin moved off it
//!   at the end, all online: everything equal, nothing pending
//!   resolutions (plan step 8): resolver devices save merges in random order,
//!     after random delays, some devices never; at the end every stored
//!     resolution equals the twin's merged value for that write (the
//!     effective history), and no device ever reports `merge-mismatch`
//! ```
//!
//! **The app.** `projects(name)` is the space table; `docs(projectId, title,
//! team, body, notes)` has two encrypted text columns, `body` (required)
//! and `notes` (optional), and plaintext `title` and `team`. Per seed: the
//! strategy (text, markdown, html), whether `body` is optional, a tiny
//! merge budget sometimes, a branched table (main, a live draft view, a view
//! frozen at a capture), and a read policy by team (and, branched, by
//! branch: a draft-only reader).
//!
//! **Devices.** Three, all holding the key: 0 and 1 link to the authority,
//! 2 through a relay (a keyless replica that may lose its annotations, and
//! restart: `Unknown` origins). Restricted seeds put 0 in team red, 1 in
//! team blue (red too when branched, so main sees concurrent edits a draft
//! copy can inherit), 2 in no team (branched: it reads the draft branch
//! only).
//!
//! **Steps.** Writes of one or two columns built on what the device shows,
//! null writes, two writes of a cell in one commit (a chain), text edits
//! (`editedFrom`) from the shown or an older value, occasional values past
//! the inline limit (chunked; rarely past 64 KiB, so resolutions are
//! chunked too), inserts, deletes and restores, team moves
//! (access lost and regained), serializable transactions that read the
//! cell strictly, syncs of random subsets for a full or a short while,
//! reconnects (a fresh link: the resume path), device and relay restarts
//! from their stores, the relay losing its annotations, and captures.
//!
//! Captures (frozen views) run only on seeds without the read policy: a
//! device that may read few rows does not learn that it synced past a cut.
//!
//! **Draft-only readers (E2EE §5.7, "Inherited cells").** A reader of the
//! draft who may not read main reads a draft copy's inherited cell through
//! main's resolution: it may not read main's versions, the mark's inputs,
//! so until main's mark is resolved the row is `merge-pending` for it, at
//! the end too. Once the mark is resolved it must read the twin's value,
//! and every value it shows must be the twin's.
//!
//! **Resolutions.** A second random stream, so every seed's schedule is
//! unchanged, picks which devices ever resolve (some never do) and, between
//! steps, runs a resolve pass on one of them after moving its clock on by
//! 0–5 s: writers resolve their own marks at once, live reads after the
//! 2 s + 0–2 s delay, in whatever order the passes and syncs fall. A
//! device's clock is held still and moves only there. A fourth device, the
//! read-only watcher (encrypted world only, outside the schedule), holds
//! the docs live and resolves too: docs are updatable only by sessions
//! whose `editor` claim matches the row's `editors` cell, which it lacks,
//! so it must be refused `authorization-denied` at most once per row and
//! branch, never report `merge-resolution-refused`, and end with nothing
//! in flight.
//!
//! `JAZZ_E2EE_MERGE_FUZZ_NO_RESOLVE` turns resolving off (a replay of the
//! schedule alone). `JAZZ_E2EE_MERGE_FUZZ_SEEDS` and `JAZZ_E2EE_MERGE_FUZZ_STEPS` scale it;
//! `JAZZ_E2EE_MERGE_FUZZ_SEED=<n>` replays one seed (a failure prints it,
//! with its configuration and every step).

// Behind the `e2ee-text-merge` gate (this crate's feature): CI runs it in its
// own gate-on step, so the workspace build keeps testing the gate off.
#![cfg(feature = "e2ee-text-merge")]

use std::cell::{Ref, RefCell};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::path::PathBuf;
use std::rc::Rc;

use jazz::db::{
    CellRef, Db, DbConfig, DbIdentity, DeleteOptions, ExactWriteTarget, FileOptions, InsertOptions,
    LargeValueUpdate, ReadOpts, ReadTier, RestoreOptions, SyncMessage, Transport, TransportError,
    UpdateOptions, Upstream, WriteTarget, block_on,
};
use jazz::e2ee::{E2eeDeclarations, EncryptedColumn, EncryptionEntry, PlainType, TextMerge};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase, SnapshotRef};
use jazz::query::{Query, col, eq, lit};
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
/// The device that syncs through the relay.
const RELAYED: usize = DEVICES - 1;
/// The read-only watcher's index (encrypted world only, outside the
/// schedule's devices): it holds the docs live and runs resolve passes,
/// but may update no doc, so every resolution of its is refused.
const WATCHER: usize = DEVICES;
/// The encrypted text columns, and the plaintext one steps write.
const ENCRYPTED: [&str; 2] = ["body", "notes"];
const COLUMNS: [&str; 3] = ["body", "notes", "title"];

fn app_id() -> jazz::app_id::AppId {
    jazz::app_id::AppId::from_name("jazz-sim-e2ee-text-merges")
}

/// One seed's app and devices.
#[derive(Clone, Copy, Debug)]
struct Config {
    strategy: ColumnMergeStrategy,
    /// Whether `body` is optional (`notes` always is).
    nullable: bool,
    branched: bool,
    /// Reads by team (and, branched, by branch).
    restricted: bool,
    budget: u64,
}

// ---- the app, twice ----

fn writes() -> TablePolicies {
    TablePolicies::new()
        .with_insert(PolicyExpr::True)
        .with_update(Some(PolicyExpr::True), PolicyExpr::True)
        .with_delete(PolicyExpr::True)
}

/// Docs: any device may insert and delete; only sessions whose `editor`
/// claim is the row's `editors` (`yes`) may update. Every device of the
/// schedule is one; the read-only watcher (encrypted world only) is not.
fn editable() -> TablePolicies {
    let editors = PolicyExpr::eq_session("editors", vec!["claims".to_owned(), "editor".to_owned()]);
    TablePolicies::new()
        .with_insert(PolicyExpr::True)
        .with_update(Some(editors.clone()), editors)
        .with_delete(PolicyExpr::True)
}

fn schema(encrypted: bool, config: Config) -> JazzSchema {
    let table = |columns: Vec<ColumnDescriptor>,
                 branch_by: Vec<String>,
                 policies: TablePolicies,
                 read: PolicyExpr| TableSchema {
        columns: RowDescriptor::new(columns),
        indexed_columns: None,
        composite_indexes: Vec::new(),
        policies: policies.with_select(read),
        branch_by: branch_by.into_iter().map(Into::into).collect(),
        history: Default::default(),
    };
    let text = |name: &str, nullable: bool| {
        if encrypted {
            // Stored as required bytes, as the protocol prescribes.
            ColumnDescriptor::new(name, ColumnType::Bytea).merge_strategy(config.strategy)
        } else {
            let column =
                ColumnDescriptor::new(name, ColumnType::Text).merge_strategy(config.strategy);
            if nullable { column.nullable() } else { column }
        }
    };
    let session = |column: &str, claim: &str| {
        PolicyExpr::eq_session(column, vec!["claims".to_owned(), claim.to_owned()])
    };
    let read = match (config.restricted, config.branched) {
        (false, _) => PolicyExpr::True,
        (true, false) => session("team", "team"),
        (true, true) => PolicyExpr::or(vec![
            session("team", "team"),
            session("branch_id", "branch"),
        ]),
    };
    let mut schema = Schema::from([
        (
            TableName::new("projects"),
            table(
                vec![ColumnDescriptor::new("name", ColumnType::Text)],
                Vec::new(),
                writes(),
                PolicyExpr::True,
            ),
        ),
        (
            TableName::new("docs"),
            table(
                [
                    ColumnDescriptor::new("projectId", ColumnType::Uuid).references("projects"),
                    ColumnDescriptor::new("title", ColumnType::Text),
                    ColumnDescriptor::new("team", ColumnType::Text),
                    ColumnDescriptor::new("editors", ColumnType::Text),
                    text("body", config.nullable),
                    text("notes", true),
                ]
                .into_iter()
                .chain(
                    config
                        .branched
                        .then(|| ColumnDescriptor::new("branch_id", ColumnType::Uuid)),
                )
                .collect(),
                if config.branched {
                    vec!["branch_id".to_owned()]
                } else {
                    Vec::new()
                },
                editable(),
                read,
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

fn declarations(config: Config) -> E2eeDeclarations {
    let column = |nullable| EncryptedColumn {
        plain: PlainType {
            column_type: ColumnType::Text,
            nullable,
            default: None,
        },
        sealed_type: None,
        merge: Some(TextMerge {
            strategy: config.strategy,
            function: jazz_text::MERGE_FN,
        }),
    };
    E2eeDeclarations {
        app_id: app_id(),
        environment: ENVIRONMENT.to_owned(),
        settings: Default::default(),
        tables: BTreeMap::from([(
            "docs".to_owned(),
            EncryptionEntry {
                space: "projectId".to_owned(),
                scope: "projects".to_owned(),
                columns: BTreeMap::from([
                    ("body".to_owned(), column(config.nullable)),
                    ("notes".to_owned(), column(true)),
                ]),
                equality: Vec::new(),
            },
        )]),
    }
}

// ---- who reads what ----

const TEAMS: [&str; 2] = ["red", "blue"];

/// A device's session subject.
fn author(device: usize) -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa0 + device as u8; 16])
}

/// A device's claims: its team, and its branch (the draft, for the
/// draft-only reader of a branched restricted seed).
fn claims(config: Config, device: usize) -> BTreeMap<String, Value> {
    let (team, branch) = match (config.restricted, device) {
        (false, _) => ("red", None),
        (true, 0 | WATCHER) => ("red", None),
        // Branched, device 1 shares device 0's team: main then sees
        // concurrent edits a draft copy can inherit (`maybe_copy`).
        (true, 1) if config.branched => ("red", None),
        (true, 1) => ("blue", None),
        (true, _) => ("none", config.branched.then_some(DRAFT)),
    };
    let mut out = BTreeMap::from([(
        jazz::query::provider_claim_key("team"),
        Value::String(team.to_owned()),
    )]);
    out.insert(
        jazz::query::provider_claim_key("branch"),
        Value::Uuid(uuid::Uuid::from_bytes(branch.unwrap_or([0; 16]))),
    );
    // The watcher reads as device 0 does, and may update nothing.
    out.insert(
        jazz::query::provider_claim_key("editor"),
        Value::String(if device == WATCHER { "no" } else { "yes" }.to_owned()),
    );
    out
}

/// Whether `device` reads only the draft branch: the reader of E2EE §5.7's
/// known limit.
fn draft_only(config: Config, device: usize) -> bool {
    config.restricted && config.branched && device == RELAYED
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

/// Link `client` to `server`, which serves it as `who` with `claims`.
fn link(
    server: &Db,
    client: &Db,
    who: AuthorSubject,
    claims: &BTreeMap<String, Value>,
) -> Upstream {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
    })));
    block_on(server.accept_subscriber_with_claims(
        Box::new(Pipe {
            out: down,
            inbound: up,
        }),
        who,
        Some(claims.clone()),
    ))
    .unwrap();
    block_on(server.set_identity_claims(who, claims.clone()));
    upstream
}

fn identity(node: u8, author: AuthorSubject) -> DbIdentity {
    DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author,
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

const MAIN: [u8; 16] = [0x10; 16];
const DRAFT: [u8; 16] = [0x20; 16];

fn branch(bytes: [u8; 16]) -> BranchSelector {
    BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes(bytes)))])
}

// ---- a world ----

/// A doc as a device shows it: each written column's value (`None`: null),
/// or the code the read left the row out with.
type Doc = BTreeMap<&'static str, Option<String>>;
type Shown = Result<Doc, &'static str>;

struct Device {
    db: Db,
    client: Option<E2eeClient>,
    /// What the runtime reported (encrypted), kept across restarts.
    reports: Rc<RefCell<Vec<jazz_e2ee_client::Report>>>,
    link: Option<Upstream>,
    /// Live reads of the docs through each view, with the docs each shows.
    docs: Vec<(View, jazz::db::SubscriptionStream, BTreeMap<RowUuid, Doc>)>,
}

/// Where a restart finds a node's store.
struct Stores {
    _dir: tempfile::TempDir,
    paths: Vec<PathBuf>,
    relay: PathBuf,
    private: Vec<Rc<MemoryStore>>,
}

struct World {
    /// Rounds of ticks `drive` ran: a step one twin skips gives the other
    /// as many, so both sync alike.
    driven: std::cell::Cell<usize>,
    encrypted: bool,
    config: Config,
    /// The newest capture of the authority, which frozen views are at.
    snapshot: RefCell<Option<SnapshotRef>>,
    server: Db,
    /// The relay the last device syncs through: a keyless replica that
    /// serves it.
    relay: RefCell<(Db, Option<Upstream>, Vec<jazz::db::SubscriptionStream>)>,
    devices: Vec<RefCell<Device>>,
    stores: Stores,
    key: RefCell<Option<jazz_e2ee::protocol::content::HeldSpace>>,
    /// Each device's reports, across its restarts (the watcher's last).
    reports: Vec<Rc<RefCell<Vec<jazz_e2ee_client::Report>>>>,
    /// The read-only watcher (encrypted world only).
    watcher: Option<Device>,
    /// The device whose resolver seals wrong values, if any (the
    /// wrong-resolution runs): kept across its restarts.
    liar: std::cell::Cell<Option<usize>>,
}

const PROJECT: [u8; 16] = [
    0x01, 0x9a, 0x00, 0x00, 0x00, 0x00, 0x70, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x70,
];

impl World {
    fn new(encrypted: bool, config: Config) -> Self {
        let server = block_on(Db::open(DbConfig::new(
            schema(encrypted, config),
            identity(0, AuthorSubject::SYSTEM),
        )))
        .unwrap();
        block_on(server.set_authority()).unwrap();
        server.set_merge_budget_for_test(config.budget);
        let dir = tempfile::tempdir().unwrap();
        let stores = Stores {
            paths: (0..DEVICES)
                .map(|i| dir.path().join(format!("device-{i}.db")))
                .collect(),
            relay: dir.path().join("relay.db"),
            private: (0..DEVICES).map(|_| Rc::new(MemoryStore::new())).collect(),
            _dir: dir,
        };
        let relay = Self::open_relay(&server, encrypted, config, &stores.relay);
        let world = World {
            driven: std::cell::Cell::new(0),
            encrypted,
            config,
            snapshot: RefCell::new(None),
            server,
            relay: RefCell::new(relay),
            devices: Vec::new(),
            stores,
            key: RefCell::new(None),
            reports: (0..=DEVICES).map(|_| Rc::default()).collect(),
            watcher: None,
            liar: std::cell::Cell::new(None),
        };
        let mut world = world;
        // The project, inserted by the authority itself.
        block_on(world.server.insert(
            "projects",
            BTreeMap::from([("name".to_owned(), Value::String("plans".to_owned()))]),
            InsertOptions {
                row_id: Some(RowUuid::from_bytes(PROJECT)),
                ..Default::default()
            },
        ))
        .unwrap();
        for i in 0..DEVICES {
            let device = world.open_device(i);
            world.devices.push(RefCell::new(device));
            world.start_device(i);
        }
        if encrypted {
            world.watcher = Some(world.open_watcher());
        }
        world.sync_all();
        world
    }

    /// The read-only watcher: in memory, linked to the authority, holding
    /// the key and a live read of the docs through each view.
    fn open_watcher(&self) -> Device {
        let client = block_on(E2eeClient::open(ClientConfig {
            store: Rc::new(MemoryStore::new()),
            declarations: declarations(self.config),
            account_id: ACCOUNT.to_owned(),
            registry: Registry::builtin(),
            random: Box::new(OsRandom),
            device_account: None,
        }))
        .unwrap();
        client.set_merge_budget(self.config.budget);
        client.set_merge_mismatch_check(true);
        client.advance_settle_clock(std::time::Duration::ZERO);
        let sink = self.reports[WATCHER].clone();
        client.on_report(move |report| sink.borrow_mut().push(report.clone()));
        let who = author(WATCHER);
        let claims = claims(self.config, WATCHER);
        let db = block_on(Db::open(
            DbConfig::new(schema(true, self.config), identity(0x70, who)).with_e2ee(client.hooks()),
        ))
        .unwrap();
        db.set_merge_budget_for_test(self.config.budget);
        block_on(db.set_identity_claims(who, claims.clone()));
        let link = link(&self.server, &db, who, &claims);
        for _ in 0..12 {
            block_on(db.tick()).unwrap();
            block_on(self.server.tick()).unwrap();
        }
        assert!(block_on(client.prepare(&db)).unwrap());
        let held = self.key.borrow().clone().expect("the devices hold the key");
        client.record_fixture_rotation_check(held.address());
        block_on(client.keep(held)).unwrap();
        let docs = self
            .views()
            .into_iter()
            .map(|view| {
                let query = db.prepare_query(&Query::from("docs")).unwrap();
                let live =
                    block_on(db.subscribe(&query, self.read_opts(view, ReadTier::LocalFirst)))
                        .unwrap();
                (view, live, BTreeMap::new())
            })
            .collect();
        Device {
            db,
            client: Some(client),
            reports: self.reports[WATCHER].clone(),
            link: Some(link),
            docs,
        }
    }

    fn open_relay(
        server: &Db,
        encrypted: bool,
        config: Config,
        path: &std::path::Path,
    ) -> (Db, Option<Upstream>, Vec<jazz::db::SubscriptionStream>) {
        let who = author(RELAYED);
        let claims = claims(config, RELAYED);
        let relay = block_on(Db::open_at(
            DbConfig::new(schema(encrypted, config), identity(0x60, who)),
            path,
            FileOptions::default(),
        ))
        .unwrap();
        block_on(relay.set_identity_claims(who, claims.clone()));
        let upstream = link(server, &relay, who, &claims);
        (relay, Some(upstream), Vec::new())
    }

    /// Device `i`'s database and runtime, from its stores.
    fn open_device(&self, i: usize) -> Device {
        let client = self.encrypted.then(|| {
            let client = block_on(E2eeClient::open(ClientConfig {
                store: self.stores.private[i].clone(),
                declarations: declarations(self.config),
                account_id: ACCOUNT.to_owned(),
                registry: Registry::builtin(),
                random: Box::new(OsRandom),
                device_account: None,
            }))
            .unwrap();
            client.set_merge_budget(self.config.budget);
            client.set_merge_mismatch_check(true);
            // Held still: resolve steps move it on.
            client.advance_settle_clock(std::time::Duration::ZERO);
            let sink = self.reports[i].clone();
            client.on_report(move |report| sink.borrow_mut().push(report.clone()));
            if self.liar.get() == Some(i) {
                client.tamper_resolutions_for_test(true);
            }
            client
        });
        let who = author(i);
        let mut config = DbConfig::new(
            schema(self.encrypted, self.config),
            identity(1 + i as u8, who),
        );
        if let Some(client) = &client {
            config = config.with_e2ee(client.hooks());
        }
        let db = block_on(Db::open_at(
            config,
            &self.stores.paths[i],
            FileOptions::default(),
        ))
        .unwrap();
        db.set_merge_budget_for_test(self.config.budget);
        block_on(db.set_identity_claims(who, claims(self.config, i)));
        Device {
            db,
            client,
            reports: self.reports[i].clone(),
            link: None,
            docs: Vec::new(),
        }
    }

    /// Link device `i`, open its live reads, and (encrypted) give it the
    /// project's key and its kept annotations.
    fn start_device(&self, i: usize) {
        self.connect(i);
        if self.encrypted {
            let device = self.devices[i].borrow();
            let client = device.client.as_ref().unwrap();
            block_on(client.restore_merge_annotations(&device.db)).unwrap();
        }
        self.sync(&[i]);
        if self.encrypted {
            let device = self.devices[i].borrow();
            let client = device.client.as_ref().unwrap();
            assert!(block_on(client.prepare(&device.db)).unwrap());
            let scope = block_on(device.db.table_identity("projects"))
                .unwrap()
                .unwrap()
                .0;
            let address = jazz_e2ee::protocol::records::space::SpaceAddress::new(
                &scope.to_string(),
                &uuid::Uuid::from_bytes(PROJECT).to_string(),
            )
            .unwrap();
            let held = self
                .key
                .borrow_mut()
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
        for view in self.views() {
            self.watch(i, view);
        }
    }

    /// Device `i`'s clock moves on by `after_ms`, then it runs a resolve
    /// pass, as its runtime would.
    fn resolve(&self, i: usize, after_ms: u64) {
        let resolve = |device: &Device| {
            if let Some(client) = &device.client {
                client.advance_settle_clock(std::time::Duration::from_millis(after_ms));
                block_on(client.resolve_merges(&device.db)).unwrap();
            }
        };
        match i {
            WATCHER => {
                if let Some(watcher) = &self.watcher {
                    resolve(watcher);
                }
            }
            i => resolve(&self.devices[i].borrow()),
        }
    }

    /// A fresh link for device `i` (a reconnect: the read resumes).
    fn connect(&self, i: usize) {
        let mut device = self.devices[i].borrow_mut();
        if let Some(old) = device.link.take() {
            device.db.detach_connection(&old);
        }
        let claims = claims(self.config, i);
        let upstream = if i == RELAYED {
            link(&self.relay.borrow().0, &device.db, author(i), &claims)
        } else {
            link(&self.server, &device.db, author(i), &claims)
        };
        device.link = Some(upstream);
    }

    /// Device `i` restarts from its stores: its database file, and
    /// (encrypted) its private store with its keys and annotations.
    fn restart(&self, i: usize) {
        if let Some(client) = &self.devices[i].borrow().client {
            block_on(client.keep_merge_annotations()).unwrap();
        }
        {
            let mut device = self.devices[i].borrow_mut();
            device.docs.clear();
            if let Some(old) = device.link.take() {
                device.db.detach_connection(&old);
            }
        }
        // The old database closes before the new one opens its file.
        let fresh = self.open_device_after_close(i);
        *self.devices[i].borrow_mut() = fresh;
        self.start_device(i);
    }

    fn open_device_after_close(&self, i: usize) -> Device {
        // Drop the open database first: swap in a throwaway in-memory one.
        let throwaway = block_on(Db::open(DbConfig::new(
            schema(false, self.config),
            identity(0xee, AuthorSubject::SYSTEM),
        )))
        .unwrap();
        {
            let mut device = self.devices[i].borrow_mut();
            let old = std::mem::replace(&mut device.db, throwaway);
            device.client = None;
            drop(old);
        }
        self.open_device(i)
    }

    /// The relay restarts from its store: with no annotations, it ships
    /// `Unknown` for marked cells until it is told them again.
    fn restart_relay(&self) {
        {
            let mut relay = self.relay.borrow_mut();
            relay.2.clear();
            if let Some(old) = relay.1.take() {
                relay.0.detach_connection(&old);
            }
            let throwaway = block_on(Db::open(DbConfig::new(
                schema(false, self.config),
                identity(0xef, AuthorSubject::SYSTEM),
            )))
            .unwrap();
            drop(std::mem::replace(&mut relay.0, throwaway));
        }
        let fresh = Self::open_relay(
            &self.server,
            self.encrypted,
            self.config,
            &self.stores.relay,
        );
        *self.relay.borrow_mut() = fresh;
        self.connect(RELAYED);
        self.sync(&[RELAYED]);
        for view in self.views() {
            self.watch_relay(view);
        }
    }

    fn db(&self, i: usize) -> Ref<'_, Db> {
        Ref::map(self.devices[i].borrow(), |device| &device.db)
    }

    /// The views docs are read and written through.
    fn views(&self) -> Vec<View> {
        match (self.config.branched, self.snapshot.borrow().is_some()) {
            (false, _) => vec![View::Root],
            (true, false) => vec![View::Main, View::Draft],
            (true, true) => vec![View::Main, View::Draft, View::Frozen],
        }
    }

    fn target(&self, view: View) -> WriteTarget {
        match view {
            View::Root => WriteTarget::Root,
            View::Main => WriteTarget::BranchView {
                head: branch(MAIN),
                base: None,
            },
            View::Draft => WriteTarget::BranchView {
                head: branch(DRAFT),
                base: Some(BranchViewBase::Current(branch(MAIN))),
            },
            View::Frozen => WriteTarget::BranchView {
                head: branch(DRAFT),
                base: Some(BranchViewBase::Snapshot {
                    branch: branch(MAIN),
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
        // A frozen view needs the authority's state at its cut: a store
        // that has not synced past it yet syncs first.
        let tier = if view == View::Frozen {
            ReadTier::Remote
        } else {
            ReadTier::LocalFirst
        };
        let mut stream = None;
        for _ in 0..4 {
            let opened = {
                let db = self.db(i);
                block_on(db.subscribe(
                    &db.prepare_query(&Query::from("docs")).unwrap(),
                    self.read_opts(view, tier),
                ))
            };
            match opened {
                Ok(opened) => {
                    stream = Some(opened);
                    break;
                }
                Err(error) if error.code == jazz::db::ErrorCode::NotObserved => self.sync(&[i]),
                Err(error) => panic!("subscribe through {view:?}: {error:?}"),
            }
        }
        let stream = stream.unwrap_or_else(|| {
            panic!(
                "device {i} ({}) never syncs past the cut: {:?}",
                if self.encrypted {
                    "encrypted"
                } else {
                    "plaintext"
                },
                self.config
            )
        });
        self.devices[i]
            .borrow_mut()
            .docs
            .push((view, stream, BTreeMap::new()));
        if i == RELAYED {
            self.watch_relay(view);
        }
    }

    /// The relay holds the docs too, through the same view.
    fn watch_relay(&self, view: View) {
        let tier = if view == View::Frozen {
            ReadTier::Remote
        } else {
            ReadTier::LocalFirst
        };
        for _ in 0..4 {
            let opened = {
                let relay = self.relay.borrow();
                block_on(relay.0.subscribe(
                    &relay.0.prepare_query(&Query::from("docs")).unwrap(),
                    self.read_opts(view, tier),
                ))
            };
            match opened {
                Ok(stream) => {
                    self.relay.borrow_mut().2.push(stream);
                    return;
                }
                Err(error) if error.code == jazz::db::ErrorCode::NotObserved => {
                    self.sync(&[RELAYED])
                }
                Err(error) => panic!("relay subscribe through {view:?}: {error:?}"),
            }
        }
        panic!("the relay syncs past the cut");
    }

    /// The authority captures its state: frozen views are at it from now.
    /// Everything in flight settles first, so both twins cut at the same
    /// state (a cut taken while a write crosses the relay could fall on
    /// either side of it, which is timing, not merging).
    fn capture(&self) {
        // The encrypted twin exchanges more messages (merge rows, inputs,
        // annotations): settle long enough that both cut after the same
        // writes.
        for _ in 0..4 {
            self.sync_all();
        }
        let first = self.snapshot.borrow().is_none();
        *self.snapshot.borrow_mut() = Some(block_on(self.server.capture_snapshot()).unwrap());
        self.sync_all();
        if first {
            for i in 0..self.devices.len() {
                self.watch(i, View::Frozen);
            }
        }
    }

    /// One tick of the relay: any error fails the run.
    fn relay_tick(&self) {
        block_on(self.relay.borrow().0.tick()).unwrap();
    }

    fn sync(&self, online: &[usize]) {
        self.sync_rounds(online, 12);
    }

    /// `rounds` rounds of ticks: a short one leaves answers in flight.
    fn sync_rounds(&self, online: &[usize], rounds: usize) {
        let relayed = online.contains(&RELAYED);
        for _ in 0..rounds {
            for &i in online {
                block_on(self.db(i).tick()).unwrap();
            }
            if relayed {
                self.relay_tick();
            }
            block_on(self.server.tick()).unwrap();
            if relayed {
                self.relay_tick();
            }
            if let Some(watcher) = &self.watcher {
                block_on(watcher.db.tick()).unwrap();
            }
        }
        for &i in online {
            block_on(self.db(i).tick()).unwrap();
            // The runtime keeps received annotations after each pass.
            if let Some(client) = &self.devices[i].borrow().client {
                block_on(client.keep_merge_annotations()).unwrap();
            }
        }
    }

    fn sync_all(&self) {
        let all: Vec<usize> = (0..self.devices.len()).collect();
        self.sync(&all);
    }

    fn text(&self, column: &str, text: Option<&str>) -> Value {
        let nullable = column != "body" || self.config.nullable;
        match text {
            Some(text) if nullable && column != "title" => {
                Value::Nullable(Some(Box::new(Value::String(text.to_owned()))))
            }
            Some(text) => Value::String(text.to_owned()),
            None => Value::Nullable(None),
        }
    }

    fn cells(&self, cells: &[(&str, Option<String>)]) -> BTreeMap<String, Value> {
        cells
            .iter()
            .map(|(column, value)| ((*column).to_owned(), self.text(column, value.as_deref())))
            .collect()
    }

    fn insert(
        &self,
        i: usize,
        row: RowUuid,
        team: &str,
        body: Option<&str>,
    ) -> Result<(), jazz::db::Error> {
        let mut cells = BTreeMap::from([
            (
                "projectId".to_owned(),
                Value::Uuid(uuid::Uuid::from_bytes(PROJECT)),
            ),
            ("title".to_owned(), Value::String("t".to_owned())),
            ("team".to_owned(), Value::String(team.to_owned())),
            ("editors".to_owned(), Value::String("yes".to_owned())),
            ("body".to_owned(), self.text("body", body)),
        ]);
        let target = if self.config.branched {
            cells.insert(
                "branch_id".to_owned(),
                Value::Uuid(uuid::Uuid::from_bytes(MAIN)),
            );
            ExactWriteTarget::Branch(branch(MAIN))
        } else {
            ExactWriteTarget::Root
        };
        block_on(self.db(i).insert(
            "docs",
            cells,
            InsertOptions {
                row_id: Some(row),
                target,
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
        cells: &[(&str, Option<String>)],
    ) -> Result<(), jazz::db::Error> {
        block_on(
            self.db(i)
                .update("docs", row, self.cells(cells), self.update_opts(view)),
        )
        .map(drop)
    }

    fn set_team(
        &self,
        i: usize,
        view: View,
        row: RowUuid,
        team: &str,
    ) -> Result<(), jazz::db::Error> {
        block_on(self.db(i).update(
            "docs",
            row,
            BTreeMap::from([("team".to_owned(), Value::String(team.to_owned()))]),
            self.update_opts(view),
        ))
        .map(drop)
    }

    /// Two writes of the cells in one commit: a chain.
    fn write_twice(
        &self,
        i: usize,
        view: View,
        row: RowUuid,
        first: &[(&str, Option<String>)],
        second: &[(&str, Option<String>)],
    ) -> Result<(), jazz::db::Error> {
        let db = self.db(i);
        let tx = block_on(db.mergeable_tx())?;
        for cells in [first, second] {
            block_on(tx.update("docs", row, self.cells(cells), self.update_opts(view)))?;
        }
        block_on(tx.commit()).map(drop)
    }

    /// Poll `future` while device `i`, its relay and the authority tick:
    /// a serializable transaction's reads and commit wait for upstream. The
    /// device's ticks are polled beside it, never blocked on: a tick may
    /// wait for what the transaction holds.
    fn drive<T>(&self, i: usize, future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let db = self.db(i);
        let mut tick: Option<Ticking<'_>> = None;
        for _ in 0..2_000 {
            if let std::task::Poll::Ready(out) = future.as_mut().poll(&mut context) {
                // A tick half done holds the device's operation gate: finish
                // it, never drop it midway.
                if let Some(running) = tick.take() {
                    block_on(running).unwrap();
                }
                return out;
            }
            self.driven.set(self.driven.get() + 1);
            let running = tick.get_or_insert_with(|| Box::pin(db.tick()));
            if let std::task::Poll::Ready(done) = running.as_mut().poll(&mut context) {
                done.unwrap();
                tick = None;
            }
            if i == RELAYED {
                self.relay_tick();
            }
            block_on(self.server.tick()).unwrap();
            if i == RELAYED {
                self.relay_tick();
            }
        }
        panic!("device {i}: no answer from upstream after 2000 rounds")
    }

    /// A serializable transaction that reads the row (strictly, at its
    /// snapshot) and writes `column` built on what it read.
    fn serializable(
        &self,
        i: usize,
        view: View,
        row: RowUuid,
        column: &str,
        append: &str,
    ) -> Result<(), jazz::db::Error> {
        let db = self.db(i);
        let tx = block_on(db.serializable_tx())?;
        let query = db.prepare_query(&Query::from("docs").filter(eq(col("id"), lit(row.0))))?;
        let rows = self.drive(i, tx.all_prepared(&query))?;
        let current = rows
            .first()
            .map(|found| text_of(found.cell(column)).unwrap_or_default())
            .unwrap_or_default();
        block_on(tx.update(
            "docs",
            row,
            BTreeMap::from([(
                column.to_owned(),
                self.text(column, Some(&format!("{current}{append}"))),
            )]),
            self.update_opts(view),
        ))?;
        self.drive(i, tx.commit()).map(drop)
    }

    fn text_edit(
        &self,
        i: usize,
        view: View,
        row: RowUuid,
        column: &str,
        edited_from: &str,
        text: &str,
    ) -> Result<(), jazz::db::Error> {
        block_on(self.db(i).update_with_large_value_mutations(
            "docs",
            row,
            BTreeMap::new(),
            vec![LargeValueUpdate::TextEdit {
                column: column.to_owned(),
                text: text.to_owned(),
                edited_from: edited_from.to_owned(),
            }],
            self.update_opts(view),
        ))
        .map(drop)
    }

    fn delete(&self, i: usize, view: View, row: RowUuid) -> Result<(), jazz::db::Error> {
        block_on(self.db(i).delete(
            "docs",
            row,
            DeleteOptions {
                target: self.target(view),
                ..Default::default()
            },
        ))
        .map(drop)
    }

    fn restore(&self, i: usize, row: RowUuid) -> Result<(), jazz::db::Error> {
        let target = if self.config.branched {
            ExactWriteTarget::Branch(branch(MAIN))
        } else {
            ExactWriteTarget::Root
        };
        block_on(self.db(i).restore(
            "docs",
            row,
            None,
            RestoreOptions {
                target,
                ..Default::default()
            },
        ))
        .map(drop)
    }

    fn doc_of(row: &jazz::db::CurrentRow) -> Doc {
        COLUMNS
            .iter()
            .map(|column| (*column, text_of(row.cell(column))))
            .collect()
    }

    /// The docs the draft holds a copy of, on the authority.
    fn draft_copies(&self) -> BTreeSet<RowUuid> {
        if !self.config.branched {
            return BTreeSet::new();
        }
        let opts = ReadOpts::for_read_tier(ReadTier::LocalOnly).branch_view(branch(DRAFT), None);
        block_on(self.server.all(
            &self.server.prepare_query(&Query::from("docs")).unwrap(),
            opts,
        ))
        .unwrap()
        .iter()
        .map(|doc| doc.row_uuid())
        .collect()
    }

    /// The docs on main the draft holds no copy of, on the authority.
    fn uncopied_rows(&self) -> BTreeSet<RowUuid> {
        let on = |key: [u8; 16]| -> BTreeSet<RowUuid> {
            let opts = ReadOpts::for_read_tier(ReadTier::LocalOnly).branch_view(branch(key), None);
            block_on(self.server.all(
                &self.server.prepare_query(&Query::from("docs")).unwrap(),
                opts,
            ))
            .unwrap()
            .iter()
            .map(|doc| doc.row_uuid())
            .collect()
        };
        let copied = on(DRAFT);
        on(MAIN)
            .into_iter()
            .filter(|row| !copied.contains(row))
            .collect()
    }

    /// The draft's copies whose encrypted text cell inherits a mark on main
    /// that has no resolution yet, on the authority: a reader of the draft
    /// who may not read main cannot derive it (the inputs are main's
    /// versions), and reads it `merge-pending` until the mark is resolved
    /// (E2EE §5.7, "Inherited cells").
    fn base_pending_rows(&self) -> BTreeSet<RowUuid> {
        self.inherited_rows(false)
    }

    /// The draft's copies whose encrypted text cell inherits a mark on
    /// main: pending ones (`resolved` false) or resolved ones.
    fn inherited_rows(&self, resolved: bool) -> BTreeSet<RowUuid> {
        if !self.config.branched {
            return BTreeSet::new();
        }
        let draft = jazz::db::branch_key_for_test(&branch(DRAFT));
        let opts = ReadOpts::for_read_tier(ReadTier::LocalOnly).branch_view(branch(DRAFT), None);
        let docs = block_on(self.server.all(
            &self.server.prepare_query(&Query::from("docs")).unwrap(),
            opts,
        ))
        .unwrap();
        docs.iter()
            .filter(|doc| {
                ENCRYPTED.iter().any(|column| {
                    match block_on(self.server.cell_origin_for_test(
                        "docs",
                        doc.row_uuid(),
                        &draft,
                        column,
                        doc.seq().seq,
                    ))
                    .unwrap()
                    {
                        jazz::db::CellOrigin::Pending(from, _) => !resolved && from != draft,
                        jazz::db::CellOrigin::Resolved(from, _) => resolved && from != draft,
                        _ => false,
                    }
                })
            })
            .map(|doc| doc.row_uuid())
            .collect()
    }

    /// What device `i` shows of every doc through every view, locally;
    /// `None` while a read waits for something only a sync brings (the
    /// chunks of a large value).
    fn read(&self, i: usize) -> Option<BTreeMap<View, BTreeMap<RowUuid, Shown>>> {
        self.views()
            .into_iter()
            .map(|view| Some((view, self.read_view(i, view)?)))
            .collect()
    }

    /// `future`'s output if it is ready without waiting on the network.
    fn now<T>(future: impl Future<Output = T>) -> Option<T> {
        let mut future = std::pin::pin!(future);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..64 {
            if let std::task::Poll::Ready(out) = future.as_mut().poll(&mut context) {
                return Some(out);
            }
        }
        None
    }

    fn read_view(&self, i: usize, view: View) -> Option<BTreeMap<RowUuid, Shown>> {
        let db = self.db(i);
        let query = Query::from("docs");
        let bytes = postcard::to_allocvec(&query).unwrap();
        let (_, unreadable) = Self::now(db.all_serialized_query_reporting(
            &bytes,
            self.read_opts(view, ReadTier::LocalOnly),
            None,
            None,
            None,
        ))?
        .unwrap();
        let rows = Self::now(db.all(
            &db.prepare_query(&query).unwrap(),
            self.read_opts(view, ReadTier::LocalOnly),
        ))?
        .unwrap();
        let mut out: BTreeMap<RowUuid, Shown> = rows
            .iter()
            .map(|row| (row.row_uuid(), Ok(Self::doc_of(row))))
            .collect();
        for left in unreadable {
            out.insert(left.id, Err(left.code));
        }
        Some(out)
    }

    /// Device `i`'s strict read of the docs through `view`: what it
    /// returns, or the reason it fails; `None` while it waits for chunks.
    fn read_strict(&self, i: usize, view: View) -> Option<Result<BTreeMap<RowUuid, Doc>, String>> {
        let db = self.db(i);
        let query = db.prepare_query(&Query::from("docs")).unwrap();
        Some(
            match Self::now(db.all_strict(&query, self.read_opts(view, ReadTier::LocalOnly)))? {
                Ok(rows) => Ok(rows
                    .iter()
                    .map(|row| (row.row_uuid(), Self::doc_of(row)))
                    .collect()),
                Err(error) => Err(error
                    .reason
                    .map(|r| r.as_str().to_owned())
                    .unwrap_or(error.message)),
            },
        )
    }

    /// What each of device `i`'s live reads shows now, by view.
    fn live(&self, i: usize) -> Vec<(View, BTreeMap<RowUuid, Doc>)> {
        let mut device = self.devices[i].borrow_mut();
        let mut out = Vec::new();
        for (view, stream, shown) in device.docs.iter_mut() {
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
                    shown.insert(row.row.row_uuid(), Self::doc_of(&row.row));
                }
            }
            out.push((*view, shown.clone()));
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
/// (and markup for markdown and html), and rarely a run past the inline
/// limit, so the value is chunked.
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
    match rng.usize(5) {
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
        3 if rng.chance(1, 15) => {
            // Past the 4 KiB inline limit of a text-merge column; one in six
            // past the 64 KiB inline limit of a bytes cell too, so the
            // value's merges are stored as chunked resolutions (jazz#6589).
            let w = word(rng);
            let run = if rng.chance(1, 6) { 66_000 } else { 4500 };
            tokens.push("x".repeat(run));
            tokens.push(w);
        }
        _ => {
            let w = word(rng);
            tokens.push(w);
        }
    }
    // Keep the long run if there is one, and some words around it.
    if tokens.len() > 40 {
        tokens.drain(..tokens.len() - 40);
    }
    tokens.join(" ")
}

type Cells = Vec<(&'static str, Option<String>)>;

#[derive(Debug, Clone)]
enum Step {
    Insert {
        device: usize,
        row: RowUuid,
        team: &'static str,
        body: Option<String>,
    },
    Write {
        device: usize,
        view: View,
        row: RowUuid,
        cells: Cells,
    },
    Twice {
        device: usize,
        view: View,
        row: RowUuid,
        first: Cells,
        second: Cells,
    },
    Edit {
        device: usize,
        view: View,
        row: RowUuid,
        column: &'static str,
        from: String,
        text: String,
    },
    Serializable {
        device: usize,
        view: View,
        row: RowUuid,
        column: &'static str,
        append: String,
    },
    Team {
        device: usize,
        view: View,
        row: RowUuid,
        team: &'static str,
    },
    Delete {
        device: usize,
        view: View,
        row: RowUuid,
    },
    Restore {
        device: usize,
        row: RowUuid,
    },
    Sync {
        online: Vec<usize>,
        rounds: usize,
    },
    Reconnect {
        device: usize,
    },
    Restart {
        device: usize,
    },
    RestartRelay,
    /// The relay loses its annotations (a dropped cache).
    RelayForgets,
    /// Both authorities capture their state: frozen views are at it.
    Capture,
    /// Device `device`'s clock moves on by `after_ms`, then its runtime
    /// runs a resolve pass (encrypted only: plaintext Core merged already).
    Resolve {
        device: usize,
        after_ms: u64,
    },
}

/// Values a device has shown, per view, row and column.
type Seen = BTreeMap<(View, RowUuid, &'static str), Vec<Option<String>>>;

/// A device's tick, polled beside a transaction it may wait on.
type Ticking<'a> = std::pin::Pin<Box<dyn Future<Output = Result<(), jazz::db::Error>> + 'a>>;

/// Per merged write the plaintext authority stored as something other than
/// sent: (row, column) → the values as sent.
type AsSent = BTreeMap<(RowUuid, String), BTreeSet<Option<String>>>;

struct Run {
    seed: u64,
    config: Config,
    encrypted: World,
    plain: World,
    rows: Vec<RowUuid>,
    deleted: BTreeSet<RowUuid>,
    /// Values each plaintext device has shown, per view, row and column
    /// (for stale edits).
    seen: Vec<Seen>,
    as_sent: AsSent,
    /// The plaintext decisions already looked at.
    decisions_seen: usize,
    log: Vec<Step>,
    pending_seen: usize,
    /// Steps drawn so far (skipped ones included): what a replay needs.
    drawn: usize,
    /// The devices that ever resolve (plan step 8): the others never do.
    resolvers: Vec<usize>,
    /// Resolutions the history check compared.
    resolved: usize,
}

impl Run {
    fn new(seed: u64) -> Self {
        let mut rng = Lcg::new(seed);
        let strategy = *rng.choose(&[
            ColumnMergeStrategy::Text,
            ColumnMergeStrategy::Markdown,
            ColumnMergeStrategy::Html,
        ]);
        let config = Config {
            strategy,
            nullable: rng.chance(1, 2),
            branched: rng.chance(1, 3),
            restricted: rng.chance(1, 3),
            // Sometimes a budget so small that merges overrun it.
            budget: if rng.chance(1, 5) {
                40
            } else {
                jazz_text::MERGE_WORK_BUDGET
            },
        };
        Run {
            seed,
            config,
            encrypted: World::new(true, config),
            plain: World::new(false, config),
            rows: Vec::new(),
            deleted: BTreeSet::new(),
            seen: vec![BTreeMap::new(); DEVICES],
            as_sent: BTreeMap::new(),
            decisions_seen: 0,
            log: Vec::new(),
            pending_seen: 0,
            drawn: 0,
            // From their own stream: the seed's app and schedule stay as
            // they were. Sometimes nobody resolves at all.
            // `JAZZ_E2EE_MERGE_FUZZ_NO_RESOLVE` replays a seed with nobody
            // resolving: step 7's schedule.
            resolvers: {
                let mut rng = Lcg::new(seed ^ 0x5e5e_0b0b_d00d_f00d);
                let all: Vec<usize> = (0..DEVICES).filter(|_| rng.chance(2, 3)).collect();
                if std::env::var_os("JAZZ_E2EE_MERGE_FUZZ_NO_RESOLVE").is_some() {
                    Vec::new()
                } else {
                    all
                }
            },
            resolved: 0,
        }
    }

    /// Between steps, from `rng` (its own stream): sometimes a resolver
    /// moves its clock on and runs a resolve pass.
    /// On a seed with a draft-only reader: now and then, devices 0 and 1
    /// (which read main) edit a doc's body on main concurrently, so main's
    /// cell gets a mark, and device 0 then copies the doc into the draft by
    /// writing its title alone through the draft view: a draft copy whose
    /// body inherits main's mark, pending until someone resolves it (E2EE
    /// §5.7, "A reader of the head who may not read the base"). A stream
    /// of its own, so every seed's schedule is unchanged.
    fn maybe_copy(&mut self, rng: &mut Lcg) {
        if !(self.config.restricted && self.config.branched) || !rng.chance(1, 4) {
            return;
        }
        let uncopied = self.encrypted.uncopied_rows();
        let shown: Vec<_> = [0, 1]
            .into_iter()
            .map(|device| self.plain.read_view(device, View::Main))
            .collect();
        let (Some(Some(zero)), Some(Some(one))) = (shown.first(), shown.get(1)) else {
            return;
        };
        let rows: Vec<RowUuid> = self
            .rows
            .iter()
            .filter(|row| uncopied.contains(row))
            .filter(|row| {
                matches!((zero.get(row), one.get(row)), (Some(Ok(a)), Some(Ok(b)))
                    if a["body"].is_some() && a == b)
            })
            .copied()
            .collect();
        if rows.is_empty() {
            return;
        }
        let row = rows[rng.usize(rows.len())];
        let Some(Ok(doc)) = zero.get(&row) else {
            return;
        };
        let body = doc["body"].clone().unwrap_or_default();
        let strategy = self.config.strategy;
        let (left, right) = (mutate(rng, &body, strategy), mutate(rng, &body, strategy));
        for (device, text) in [(0, left), (1, right)] {
            self.apply(Step::Write {
                device,
                view: View::Main,
                row,
                cells: vec![("body", Some(text))],
            });
        }
        for online in [vec![0], vec![1], vec![0, 1]] {
            self.apply(Step::Sync { online, rounds: 12 });
        }
        self.apply(Step::Write {
            device: 0,
            view: View::Draft,
            row,
            cells: vec![("title", Some(format!("copy {}", rng.choose(WORDS))))],
        });
    }

    fn maybe_resolve(&mut self, rng: &mut Lcg) {
        if !rng.chance(1, 3) {
            return;
        }
        // The read-only watcher, a fourth of the time; else a resolver.
        let device = if rng.chance(1, 4) || self.resolvers.is_empty() {
            WATCHER
        } else {
            self.resolvers[rng.usize(self.resolvers.len())]
        };
        let after_ms = if rng.chance(1, 2) {
            0
        } else {
            rng.usize(5_001) as u64
        };
        self.apply(Step::Resolve { device, after_ms });
    }

    /// Fail on what no device may ever report: a stored resolution that
    /// differs from its derivation (`merge-mismatch`, on in the simulator),
    /// or a resolution refused for a reason the resolver does not handle.
    fn check_reports(&self) {
        let watcher = self.encrypted.watcher.as_ref().expect("the watcher");
        let devices: Vec<Ref<'_, Device>> =
            self.encrypted.devices.iter().map(RefCell::borrow).collect();
        // The read-only watcher: refused `authorization-denied` at most
        // once per row and branch, nothing accepted, nothing left in flight.
        let metrics = watcher.client.as_ref().unwrap().merge_resolution_metrics();
        let resolved =
            metrics.resolved_by_writer + metrics.resolved_by_write + metrics.resolved_by_fallback;
        // Rows times branches (main and the draft, at most).
        let cells = 2 * self.rows.len() as u64;
        WATCHER_REFUSED.with(|refused| refused.set(refused.get() + metrics.refused as usize));
        if resolved > 0 || metrics.in_flight > 0 || metrics.refused > cells {
            self.fail(format!(
                "the read-only watcher resolved, or kept trying: {metrics:?} over {} rows",
                self.rows.len()
            ));
        }
        for (i, device) in devices.iter().map(|d| &**d).chain([watcher]).enumerate() {
            if let Some(client) = &device.client {
                client.flush_reports();
            }
            for report in device.reports.borrow().iter() {
                if matches!(
                    report,
                    jazz_e2ee_client::Report::MergeMismatch { .. }
                        | jazz_e2ee_client::Report::MergeResolutionRefused { .. }
                        | jazz_e2ee_client::Report::MergeResolutionUnreadable { .. }
                ) {
                    self.fail(format!("device {i} reported {report:?}"));
                }
            }
        }
    }

    /// The effective history (E2EE §5.7): each merged write's stored
    /// resolution, opened, is the value the plaintext authority stored for
    /// that write. The twins' writes pair by row, column and branch in
    /// order (their decisions are equal, `INV-E2EE-MERGE-1`); their seqs
    /// differ, as resolutions are commits of their own. Returns how many
    /// resolutions it compared.
    fn check_history(&self) -> usize {
        type Cell = (RowUuid, String, Vec<u8>);
        let by_cell = |decisions: Vec<jazz::db::DecisionRecord>| {
            let mut out: BTreeMap<Cell, Vec<u64>> = BTreeMap::new();
            for decision in decisions {
                // By logical name: a stored name carries a version suffix
                // (`body~6db0a5`) that differs between the twins.
                let column = decision
                    .column
                    .split('~')
                    .next()
                    .unwrap_or_default()
                    .to_owned();
                out.entry((decision.row, column, decision.branch))
                    .or_default()
                    .push(decision.at);
            }
            out
        };
        let plain = by_cell(self.plain.server.merge_decisions_for_test());
        let encrypted = by_cell(self.encrypted.server.merge_decisions_for_test());
        let server = &self.encrypted.server;
        let column_ids: BTreeMap<uuid::Uuid, &str> = ENCRYPTED
            .iter()
            .map(|column| {
                let id = block_on(server.column_identity("docs", column))
                    .unwrap()
                    .unwrap();
                (id.0, *column)
            })
            .collect();
        let resolutions = block_on(
            server.all(
                &server
                    .prepare_query(&Query::from(MERGE_RESOLUTIONS))
                    .unwrap(),
                ReadOpts::for_read_tier(ReadTier::LocalOnly),
            ),
        )
        .unwrap();
        let device = self.encrypted.devices[0].borrow();
        let client = device.client.as_ref().unwrap();
        let mut compared = 0;
        for resolution in resolutions {
            if resolution.cell("role") != Some(Value::String("resolution".to_owned())) {
                continue;
            }
            let (
                Some(Value::Uuid(row)),
                Some(Value::Bytes(branch)),
                Some(Value::Uuid(column)),
                Some(Value::I64(at)),
            ) = (
                resolution.cell("rowId"),
                resolution.cell("branch"),
                resolution.cell("columnId"),
                resolution.cell("at"),
            )
            else {
                self.fail(format!("a resolution row without its key: {resolution:?}"));
            };
            let row = RowUuid(row);
            let column = column_ids[&column];
            let cell = (row, column.to_owned(), branch.clone());
            let Some(n) = encrypted
                .get(&cell)
                .and_then(|ats| ats.iter().position(|seq| *seq == at as u64))
            else {
                self.fail(format!(
                    "a resolution of no mark: {row:?}.{column} at {at} on {branch:?}; decisions {:?}",
                    encrypted.iter().filter(|(cell, _)| cell.0 == row).collect::<Vec<_>>()
                ));
            };
            let Some(&twin_at) = plain.get(&cell).and_then(|ats| ats.get(n)) else {
                self.fail(format!("{row:?}.{column}: merge {n} has no plaintext twin"));
            };
            let twin = block_on(self.plain.server.stored_by_ref_for_test(
                "docs",
                row,
                column,
                &CellRef::Effective(branch.clone(), twin_at),
            ))
            .unwrap()
            .map(|value| text_of(Some(value)));
            let stored = match resolution.cell("value") {
                Some(Value::Nullable(Some(inner))) => match *inner {
                    Value::Bytes(bytes) => bytes,
                    other => self.fail(format!("a resolution value {other:?}")),
                },
                Some(Value::Bytes(bytes)) => bytes,
                other => self.fail(format!(
                    "{row:?}.{column} at {at}: a resolution without a value ({other:?}), \
                     though every write of the simulator decrypts"
                )),
            };
            let opened = client
                .open_cell_for_test(
                    "docs",
                    row,
                    column,
                    uuid::Uuid::from_bytes(PROJECT),
                    &stored,
                )
                .unwrap_or_else(|| {
                    self.fail(format!(
                        "{row:?}.{column} at {at}: the resolution does not open"
                    ))
                });
            if Some(opened.clone()) != twin {
                self.fail(format!(
                    "{row:?}.{column}: merge {n} resolved as {opened:?}; the plaintext app stored {twin:?}"
                ));
            }
            compared += 1;
        }
        compared
    }

    fn fail(&self, what: String) -> ! {
        panic!(
            "seed {} ({:?}): {what}\nreplay: JAZZ_E2EE_MERGE_FUZZ_SEED={} JAZZ_E2EE_MERGE_FUZZ_STEPS={}\nsteps:\n{}",
            self.seed,
            self.config,
            self.seed,
            self.drawn.max(1),
            self.log
                .iter()
                .enumerate()
                .map(|(n, step)| format!("  {n}: {step:?}"))
                .collect::<Vec<_>>()
                .join("\n")
        )
    }

    /// Apply `step` to both worlds. A write the encrypted world refuses for
    /// want of a key or merge input (a text edit over a cell it cannot
    /// establish yet) is skipped in both; one both refuse alike (a row the
    /// device no longer holds, a serialization conflict) too.
    fn apply(&mut self, step: Step) {
        if std::env::var_os("JAZZ_E2EE_MERGE_FUZZ_VERBOSE").is_some() {
            eprintln!("seed {} step {}: {step:?}", self.seed, self.log.len());
        }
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
            Step::Insert {
                device,
                row,
                team,
                body,
            } => both(self, &|w| w.insert(*device, *row, team, body.as_deref())),
            Step::Write {
                device,
                view,
                row,
                cells,
            } => both(self, &|w| w.write(*device, *view, *row, cells)),
            Step::Twice {
                device,
                view,
                row,
                first,
                second,
            } => both(self, &|w| {
                w.write_twice(*device, *view, *row, first, second)
            }),
            Step::Edit {
                device,
                view,
                row,
                column,
                from,
                text,
            } => both(self, &|w| {
                w.text_edit(*device, *view, *row, column, from, text)
            }),
            Step::Serializable {
                device,
                view,
                row,
                column,
                append,
            } => {
                // Synced alike first; an attempt one twin skips gives the
                // other the rounds of ticks it drove.
                self.encrypted.sync(&[*device]);
                self.plain.sync(&[*device]);
                self.encrypted.driven.set(0);
                let applied = both(self, &|w| {
                    w.serializable(*device, *view, *row, column, append)
                });
                if !applied {
                    self.plain
                        .sync_rounds(&[*device], self.encrypted.driven.get());
                }
                applied
            }
            Step::Team {
                device,
                view,
                row,
                team,
            } => both(self, &|w| w.set_team(*device, *view, *row, team)),
            Step::Delete { device, view, row } => both(self, &|w| w.delete(*device, *view, *row)),
            Step::Restore { device, row } => both(self, &|w| w.restore(*device, *row)),
            Step::Sync { online, rounds } => {
                self.encrypted.sync_rounds(online, *rounds);
                self.plain.sync_rounds(online, *rounds);
                true
            }
            Step::Reconnect { device } => {
                self.encrypted.connect(*device);
                self.plain.connect(*device);
                true
            }
            Step::Restart { device } => {
                self.encrypted.restart(*device);
                self.plain.restart(*device);
                true
            }
            Step::RestartRelay => {
                self.encrypted.restart_relay();
                self.plain.restart_relay();
                true
            }
            Step::RelayForgets => {
                self.encrypted.relay.borrow().0.forget_origins_for_test();
                true
            }
            Step::Capture => {
                self.encrypted.capture();
                self.plain.capture();
                true
            }
            Step::Resolve { device, after_ms } => {
                self.encrypted.resolve(*device, *after_ms);
                true
            }
        };
        if applied {
            match &step {
                Step::Insert { row, .. } => self.rows.push(*row),
                Step::Delete { row, .. } => {
                    self.deleted.insert(*row);
                }
                Step::Restore { row, .. } => {
                    self.deleted.remove(row);
                }
                _ => {}
            }
            self.log.push(step);
        }
    }

    /// Note every merge the plaintext authority stored as something other
    /// than its value as sent: no encrypted read may show that value once
    /// the twin moved off it.
    fn note_merges(&mut self) {
        let decisions = self.plain.server.merge_decisions_for_test();
        for decision in &decisions[self.decisions_seen..] {
            let Some(column) = COLUMNS.iter().find(|c| **c == decision.column) else {
                continue;
            };
            let value = |cell: &CellRef| {
                block_on(self.plain.server.stored_by_ref_for_test(
                    "docs",
                    decision.row,
                    column,
                    cell,
                ))
                .ok()
                .flatten()
                .map(|v| text_of(Some(v)))
            };
            let sent = value(&CellRef::Sent(decision.branch.clone(), decision.at));
            let merged = value(&CellRef::Effective(decision.branch.clone(), decision.at));
            if let (Some(sent), Some(merged)) = (sent, merged)
                && sent != merged
            {
                self.as_sent
                    .entry((decision.row, (*column).to_owned()))
                    .or_default()
                    .insert(sent);
            }
        }
        self.decisions_seen = decisions.len();
    }

    /// Whether `device` through `view` may leave `row` out `merge-pending`
    /// though settled (E2EE §5.7, "Inherited cells"): a draft-only reader
    /// of a draft copy whose cell inherits a mark on main with no
    /// resolution yet. It may not read main's versions, the mark's
    /// inputs, so it reads the cell once main's mark is resolved, and
    /// must read the plaintext app's value from then on.
    fn known_pending(
        &self,
        device: usize,
        view: View,
        row: &RowUuid,
        base_pending: &BTreeSet<RowUuid>,
    ) -> bool {
        self.limited_view(device, view) && base_pending.contains(row)
    }

    /// Whether `device` may leave `row` out of `view` (`masked`: the rows
    /// the draft holds a copy of, on the authority): the draft-only reader
    /// may not read main, so its main view holds only base images it got
    /// through the draft view, and one a draft copy now masks is no longer
    /// shown to it anywhere. The encrypted app may drop such an image
    /// where the plaintext app keeps it: whenever its relay asks again for
    /// the marked row whole (after a restart, or after its annotation
    /// cache dropped it), the authority answers under the reader's own
    /// policy on main, an eviction. At any check, settled or not, the row
    /// may only be absent (a settled `merge-pending` still fails), every
    /// row shown must be the twin's, and no other row may be left out.
    fn masked_cache(
        &self,
        device: usize,
        view: View,
        row: &RowUuid,
        masked: &BTreeSet<RowUuid>,
    ) -> bool {
        draft_only(self.config, device) && view == View::Main && masked.contains(row)
    }

    /// Whether `device` reads `view` as the draft-only reader: through a
    /// draft view, without access to main.
    fn limited_view(&self, device: usize, view: View) -> bool {
        draft_only(self.config, device) && matches!(view, View::Draft | View::Frozen)
    }

    /// Fail if `doc` shows a merged write's value as sent for a cell whose
    /// plaintext value (`now`) is not that value.
    fn never_as_sent(&self, what: &str, row: RowUuid, doc: &Doc, now: Option<&Doc>) {
        for column in COLUMNS {
            let Some(sent) = self.as_sent.get(&(row, column.to_owned())) else {
                continue;
            };
            let shown = &doc[column];
            if sent.contains(shown) && now.is_some_and(|now| &now[column] != shown) {
                self.fail(format!(
                    "{what} shows {row:?}.{column} as {shown:?}, a value as sent, while the plaintext app shows {:?}",
                    now.map(|now| &now[column])
                ));
            }
        }
    }

    /// Every device of the encrypted world reads what the same device of
    /// the plaintext app reads.
    fn check(&mut self, settled: bool) {
        self.note_merges();
        // The draft's copies a draft-only reader cannot derive yet: their
        // cell inherits an unresolved mark on main.
        let copied = self.encrypted.base_pending_rows();
        let inherited_resolved = self.encrypted.inherited_rows(true);
        // The docs the draft holds a copy of: they mask main's.
        let masked = self.encrypted.draft_copies();
        for device in 0..DEVICES {
            // A read waiting for chunks (a large value) gets a round of
            // sync, in both twins alike, until both read.
            let (plain, encrypted) = {
                let mut reads = None;
                for _ in 0..50 {
                    if let (Some(plain), Some(encrypted)) =
                        (self.plain.read(device), self.encrypted.read(device))
                    {
                        reads = Some((plain, encrypted));
                        break;
                    }
                    self.plain.sync_rounds(&[device], 1);
                    self.encrypted.sync_rounds(&[device], 1);
                }
                reads.unwrap_or_else(|| {
                    self.fail(format!(
                        "device {device}: a read waits for chunks that never arrive"
                    ))
                })
            };
            // A device whose own resolutions still wait to upload (commits
            // the plaintext twin never makes) may take a round longer to
            // hear the rest: it gets one, at most two, in both twins alike,
            // while it shows a value other than the twin's that the twin
            // showed earlier (stale, never wrong). Only its resolutions
            // count: its extra uploads must all be resolutions in flight. A
            // value still different after that fails below.
            let (plain, encrypted) = {
                let (mut plain, mut encrypted) = (plain, encrypted);
                for _ in 0..2 {
                    let extra = self
                        .encrypted
                        .db(device)
                        .pending_upload_count()
                        .saturating_sub(self.plain.db(device).pending_upload_count());
                    let resolutions = self.encrypted.devices[device]
                        .borrow()
                        .client
                        .as_ref()
                        .map_or(0, |client| client.merge_resolution_metrics().in_flight);
                    let lagging = extra > 0 && extra <= resolutions;
                    // Each value it shows that is not the twin's must be
                    // one the twin itself showed earlier: stale, never
                    // wrong. Anything else is compared, and fails, below.
                    let mut differs = false;
                    let mut stale = true;
                    for (view, rows) in &plain {
                        for (row, shown) in rows {
                            let Some(Ok(e)) = encrypted[view].get(row) else {
                                continue;
                            };
                            if shown.as_ref().ok() == Some(e) {
                                continue;
                            }
                            differs = true;
                            stale &= e.iter().all(|(column, value)| {
                                self.seen[device]
                                    .get(&(*view, *row, *column))
                                    .is_some_and(|earlier| earlier.contains(value))
                            });
                        }
                    }
                    if settled || !lagging || !differs || !stale {
                        break;
                    }
                    LAG_ROUNDS.with(|rounds| rounds.set(rounds.get() + 1));
                    self.plain.sync_rounds(&[device], 1);
                    self.encrypted.sync_rounds(&[device], 1);
                    match (self.plain.read(device), self.encrypted.read(device)) {
                        (Some(p), Some(e)) => (plain, encrypted) = (p, e),
                        _ => break,
                    }
                }
                (plain, encrypted)
            };
            for (view, plain) in &plain {
                let encrypted = &encrypted[view];
                for (row, shown) in plain {
                    let Ok(doc) = shown else {
                        self.fail(format!(
                            "the plaintext app left out {row:?} through {view:?}: {shown:?}"
                        ));
                    };
                    for (column, value) in doc {
                        let seen = self.seen[device].entry((*view, *row, column)).or_default();
                        if seen.last() != Some(value) {
                            seen.push(value.clone());
                        }
                    }
                    match encrypted.get(row) {
                        Some(Ok(e)) if e == doc => {
                            if self.limited_view(device, *view) && inherited_resolved.contains(row) {
                                THROUGH_HEAD.with(|n| n.set(n.get() + 1));
                            }
                        }
                        Some(Err("merge-pending")) if !settled => self.pending_seen += 1,
                        Some(Err("merge-pending")) if self.known_pending(device, *view, row, &copied) => {}
                        None if self.masked_cache(device, *view, row, &masked) => {}
                        other => self.fail(format!(
                            "device {device}, {view:?}, row {row:?}: plaintext shows {doc:?}, encrypted shows {other:?}"
                        )),
                    }
                    if let Some(Ok(e)) = encrypted.get(row) {
                        self.never_as_sent(
                            &format!("device {device} {view:?} one-shot"),
                            *row,
                            e,
                            Some(doc),
                        );
                    }
                }
                if let Some(extra) = encrypted.keys().find(|row| !plain.contains_key(row)) {
                    self.fail(format!("device {device} shows {extra:?} through {view:?}, which the plaintext app does not"));
                }
                // A strict read returns exactly the plaintext app's rows, or
                // fails `merge-pending`: never a value as sent, never a
                // skipped row.
                let expected: BTreeMap<RowUuid, Doc> = plain
                    .iter()
                    .map(|(row, shown)| (*row, shown.clone().unwrap()))
                    .collect();
                match self.encrypted.read_strict(device, *view).unwrap_or(Err("merge-pending".to_owned())) {
                    Ok(strict) if strict == expected => {}
                    Ok(strict)
                        if strict.iter().all(|(row, doc)| expected.get(row) == Some(doc))
                            && expected.keys().all(|row| {
                                strict.contains_key(row)
                                    || self.masked_cache(device, *view, row, &masked)
                            }) => {}
                    Ok(strict) => self.fail(format!(
                        "device {device}, {view:?}: a strict read returned {strict:?}, the plaintext app shows {expected:?}"
                    )),
                    Err(reason)
                        if reason == "merge-pending"
                            && (!settled
                                || (self.limited_view(device, *view) && !copied.is_empty())) => {}
                    Err(reason) => self.fail(format!("device {device}, {view:?}: a strict read failed: {reason}")),
                }
            }
            // Each live read shows the twin's live value now, or (when
            // merge data refreshed it first) the twin's one-shot value now:
            // never one the twin moved past, never a value as sent.
            let plain_live = self.plain.live(device);
            for ((view, live), (_, twin)) in self.encrypted.live(device).into_iter().zip(plain_live)
            {
                let now = &plain[&view];
                for (row, doc) in &live {
                    let one_shot = now.get(row).and_then(|shown| shown.as_ref().ok());
                    if twin.get(row) != Some(doc) && one_shot != Some(doc) {
                        self.fail(format!(
                            "device {device}, {view:?} live read shows {row:?} as {doc:?}; the plaintext live read shows {:?}, its one-shot read {one_shot:?}",
                            twin.get(row)
                        ));
                    }
                    self.never_as_sent(
                        &format!("device {device} {view:?} live"),
                        *row,
                        doc,
                        one_shot,
                    );
                }
                if settled {
                    let mut live = live;
                    let left_out_masked = |live: &BTreeMap<RowUuid, Doc>| {
                        twin.iter()
                            .filter(|(row, _)| !live.contains_key(*row))
                            .all(|(row, _)| self.masked_cache(device, view, row, &masked))
                    };
                    if draft_only(self.config, device) && view == View::Main {
                        // Every row it shows is the twin's; it leaves out
                        // only masked base images.
                        if let Some((row, doc)) =
                            live.iter().find(|(row, doc)| twin.get(*row) != Some(*doc))
                        {
                            self.fail(format!("device {device}, {view:?}: settled, live shows {row:?} as {doc:?}, plaintext live {:?}", twin.get(row)));
                        }
                        if !left_out_masked(&live) {
                            self.fail(format!("device {device}, {view:?}: settled, live {live:?} leaves out a row it can read; plaintext live {twin:?}"));
                        }
                    } else if self.limited_view(device, view) {
                        // Copies whose main mark is unresolved are not
                        // compared; every other row must be equal.
                        live.retain(|row, _| twin.contains_key(row));
                        let twin: BTreeMap<_, _> = twin
                            .iter()
                            .filter(|(row, _)| live.contains_key(row) || !copied.contains(row))
                            .map(|(r, d)| (*r, d.clone()))
                            .collect();
                        if live != twin {
                            self.fail(format!("device {device}, {view:?}: settled, live {live:?}, plaintext live {twin:?}"));
                        }
                    } else if live != twin {
                        self.fail(format!("device {device}, {view:?}: settled, live {live:?}, plaintext live {twin:?}"));
                    }
                }
            }
        }
    }

    /// One random step, built on what the plaintext device shows (which the
    /// checks make the encrypted device's too).
    fn step(&mut self, rng: &mut Lcg, n: usize) {
        self.drawn = n + 1;
        let device = rng.usize(DEVICES);
        let views = self.plain.views();
        let view = views[rng.usize(views.len())];
        let Some(shown) = self.plain.read_view(device, view) else {
            // It waits for a large value's chunks: let it sync.
            self.apply(Step::Sync {
                online: vec![device],
                rounds: 12,
            });
            return;
        };
        let strategy = self.config.strategy;
        let value = |rng: &mut Lcg,
                     column: &str,
                     base: Option<&String>,
                     config: Config|
         -> Option<String> {
            let nullable = column != "body" || config.nullable;
            if nullable && column != "title" && rng.chance(1, 10) {
                None
            } else {
                Some(mutate(
                    rng,
                    base.map(String::as_str).unwrap_or(""),
                    strategy,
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
            Step::Insert {
                device,
                row: RowUuid::from_bytes(id),
                team: rng.choose(&TEAMS),
                body: value(rng, "body", Some(&"seed text".to_owned()), self.config),
            }
        } else if self.config.branched && !self.config.restricted && rng.chance(1, 30) {
            // Frozen views only where every device reads every row: a
            // device that may read few rows does not learn that it has
            // synced past a cut (a replica position matter, not merging).
            Step::Capture
        } else if rng.chance(1, 40) {
            Step::Restart { device }
        } else if rng.chance(1, 60) {
            Step::RestartRelay
        } else if rng.chance(1, 30) {
            Step::Reconnect { device }
        } else if !self.deleted.is_empty() && rng.chance(1, 15) {
            let deleted: Vec<RowUuid> = self.deleted.iter().copied().collect();
            Step::Restore {
                device,
                row: deleted[rng.usize(deleted.len())],
            }
        } else if !shown.keys().any(|row| self.rows.contains(row)) {
            // The device holds none of the docs through this view yet.
            Step::Sync {
                online: (0..DEVICES).collect(),
                rounds: 12,
            }
        } else {
            let held: Vec<RowUuid> = shown.keys().copied().collect();
            let row = held[rng.usize(held.len())];
            let current = |column: &str| -> Option<String> {
                shown
                    .get(&row)
                    .and_then(|s| s.as_ref().ok())
                    .and_then(|doc| doc[column].clone())
            };
            let pick_column = |rng: &mut Lcg| -> &'static str {
                match rng.weighted_index(&[6, 3, 1]) {
                    0 => "body",
                    1 => "notes",
                    _ => "title",
                }
            };
            let cells =
                |rng: &mut Lcg, config: Config, from: &dyn Fn(&str) -> Option<String>| -> Cells {
                    let first = pick_column(rng);
                    let mut cells = vec![(first, value(rng, first, from(first).as_ref(), config))];
                    if rng.chance(1, 4) {
                        let second = pick_column(rng);
                        if second != first {
                            cells.push((second, value(rng, second, from(second).as_ref(), config)));
                        }
                    }
                    cells
                };
            match rng.weighted_index(&[30, 8, 12, 4, 4, 3, 30, 3]) {
                0 => Step::Write {
                    device,
                    view,
                    row,
                    cells: cells(rng, self.config, &current),
                },
                1 => {
                    let first = cells(rng, self.config, &current);
                    let after: BTreeMap<&str, Option<String>> = first.iter().cloned().collect();
                    let second = cells(rng, self.config, &|column| {
                        after
                            .get(column)
                            .cloned()
                            .unwrap_or_else(|| current(column))
                    });
                    Step::Twice {
                        device,
                        view,
                        row,
                        first,
                        second,
                    }
                }
                2 => {
                    let column = *rng.choose(&ENCRYPTED);
                    let seen: Vec<String> = self.seen[device]
                        .get(&(view, row, column))
                        .into_iter()
                        .flatten()
                        .flatten()
                        .cloned()
                        .collect();
                    let from = if !seen.is_empty() && rng.chance(1, 3) {
                        seen[rng.usize(seen.len())].clone()
                    } else {
                        current(column).unwrap_or_default()
                    };
                    let text = mutate(rng, &from, strategy);
                    Step::Edit {
                        device,
                        view,
                        row,
                        column,
                        from,
                        text,
                    }
                }
                // A transaction reads at the root: unbranched tables only.
                3 if !self.config.branched => Step::Serializable {
                    device,
                    view,
                    row,
                    column: rng.choose(&ENCRYPTED),
                    append: format!(" {}", rng.choose(WORDS)),
                },
                4 if self.config.restricted => Step::Team {
                    device,
                    view,
                    row,
                    team: rng.choose(&TEAMS),
                },
                5 => Step::Delete { device, view, row },
                7 => Step::RelayForgets,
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

fn run_seed(seed: u64, steps: usize) -> (usize, usize) {
    let mut run = Run::new(seed);
    let mut rng = Lcg::new(seed ^ 0x9e37_79b9_7f4a_7c15);
    let mut resolving = Lcg::new(seed ^ 0x0123_4567_89ab_cdef);
    let mut copying = Lcg::new(seed ^ 0x5bd1_e995_c0ff_ee00);
    for n in 0..steps {
        run.step(&mut rng, n);
        run.maybe_copy(&mut copying);
        run.maybe_resolve(&mut resolving);
        run.check(false);
    }
    // Everyone online, long enough for every fetch to be answered; the
    // resolvers' delays pass and they resolve what they hold.
    for _ in 0..3 {
        for device in run.resolvers.clone().into_iter().chain([WATCHER]) {
            run.apply(Step::Resolve {
                device,
                after_ms: 5_000,
            });
        }
        run.encrypted.sync_all();
        run.plain.sync_all();
    }
    run.check(true);
    run.check_reports();
    run.resolved += run.check_history();
    let marks = block_on(
        run.encrypted.server.all(
            &run.encrypted
                .server
                .prepare_query(&Query::from(MERGE_RESOLUTIONS))
                .unwrap(),
            ReadOpts::for_read_tier(ReadTier::LocalOnly),
        ),
    )
    .unwrap()
    .len();
    RESOLVED.with(|resolved| resolved.set(resolved.get() + run.resolved));
    (marks, run.pending_seen)
}

thread_local! {
    /// Resolutions the history checks compared, over the seeds run.
    static RESOLVED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Extra rounds a device lagging behind its own resolutions was given.
    static LAG_ROUNDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The read-only watcher's refused attempts (`authorization-denied`).
    static WATCHER_REFUSED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Reads by the draft-only reader of a draft copy whose cell inherits a
    /// resolved mark on main, equal to the twin's (main's resolution read
    /// through the head).
    static THROUGH_HEAD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

thread_local! {
    /// Wrong resolutions stored, and `merge-mismatch` reports, over the
    /// wrong-resolution runs.
    static LIES: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

/// One wrong-resolution run (E2EE §5.7, "The stored resolution wins"):
/// every device resolves, and `liar`'s resolver seals wrong values. The
/// plaintext twin cannot say what the encrypted app should show once a lie
/// is stored, so the run checks the agreed behaviour instead, at the end,
/// all online: every key holder reads the same values; a cell whose origin
/// is a stored resolution reads exactly what is stored, lie or not; and
/// lies are reported `merge-mismatch` by whoever derives them.
fn run_wrong_resolutions(seed: u64, steps: usize, liar: usize) {
    let mut run = Run::new(seed);
    run.resolvers = (0..DEVICES).collect();
    run.encrypted.liar.set(Some(liar));
    if let Some(client) = &run.encrypted.devices[liar].borrow().client {
        client.tamper_resolutions_for_test(true);
    }
    let mut rng = Lcg::new(seed ^ 0x9e37_79b9_7f4a_7c15);
    let mut resolving = Lcg::new(seed ^ 0x0123_4567_89ab_cdef);
    for n in 0..steps {
        run.step(&mut rng, n);
        run.maybe_resolve(&mut resolving);
    }
    for _ in 0..3 {
        for device in run.resolvers.clone().into_iter().chain([WATCHER]) {
            run.apply(Step::Resolve {
                device,
                after_ms: 5_000,
            });
        }
        run.encrypted.sync_all();
        run.plain.sync_all();
    }
    run.check_stored_resolutions_win();
}

impl Run {
    /// The wrong-resolution run's end state (see [`run_wrong_resolutions`]).
    fn check_stored_resolutions_win(&self) {
        let world = &self.encrypted;
        // Every device reads the same, and nothing is left out.
        let reads: Vec<_> = (0..DEVICES)
            .map(|device| {
                world.read(device).unwrap_or_else(|| {
                    self.fail(format!("device {device}: a read waits for chunks"))
                })
            })
            .collect();
        for device in 1..DEVICES {
            if reads[device] != reads[0] {
                self.fail(format!(
                    "devices 0 and {device} read differently after a wrong resolution: {:?} vs {:?}",
                    reads[0], reads[device]
                ));
            }
        }
        for (view, rows) in &reads[0] {
            for (row, shown) in rows {
                if let Err(code) = shown {
                    self.fail(format!("{view:?} {row:?} is left out: {code}"));
                }
            }
        }
        // A cell whose origin is a stored resolution reads it exactly.
        let server = &world.server;
        let docs = block_on(server.all(
            &server.prepare_query(&Query::from("docs")).unwrap(),
            ReadOpts::for_read_tier(ReadTier::LocalOnly),
        ))
        .unwrap();
        let merges = block_on(
            server.all(
                &server
                    .prepare_query(&Query::from(MERGE_RESOLUTIONS))
                    .unwrap(),
                ReadOpts::for_read_tier(ReadTier::LocalOnly),
            ),
        )
        .unwrap();
        let device = world.devices[0].borrow();
        let client = device.client.as_ref().unwrap();
        let mut lies = 0;
        for doc in docs.iter().filter(|doc| !doc.is_deleted()) {
            let row = doc.row_uuid();
            for column in ENCRYPTED {
                let column_id = block_on(server.column_identity("docs", column))
                    .unwrap()
                    .unwrap()
                    .0;
                let origin =
                    block_on(server.cell_origin_for_test("docs", row, &[], column, doc.seq().seq))
                        .unwrap();
                let jazz::db::CellOrigin::Resolved(_, at) = origin else {
                    continue;
                };
                let stored = merges
                    .iter()
                    .find(|merge| {
                        merge.cell("role") == Some(Value::String("resolution".to_owned()))
                            && merge.cell("rowId") == Some(Value::Uuid(row.0))
                            && merge.cell("columnId") == Some(Value::Uuid(column_id))
                            && merge.cell("at") == Some(Value::I64(at as i64))
                    })
                    .unwrap_or_else(|| {
                        self.fail(format!("{row:?}.{column}: no resolution at {at}"))
                    });
                let Some(Value::Nullable(Some(bytes))) = stored.cell("value") else {
                    continue;
                };
                let Value::Bytes(bytes) = *bytes else {
                    continue;
                };
                let opened = client
                    .open_cell_for_test(
                        "docs",
                        row,
                        column,
                        uuid::Uuid::from_bytes(PROJECT),
                        &bytes,
                    )
                    .unwrap_or_else(|| {
                        self.fail(format!("{row:?}.{column}: the resolution does not open"))
                    });
                if opened.as_deref().is_some_and(|text| text.ends_with('!')) {
                    lies += 1;
                }
                for (view, rows) in &reads[0] {
                    let Some(Ok(shown)) = rows.get(&row) else {
                        continue;
                    };
                    if shown[column] != opened {
                        self.fail(format!(
                            "{view:?} {row:?}.{column}: reads {:?}, the stored resolution is {opened:?}",
                            shown[column]
                        ));
                    }
                }
            }
        }
        let mismatches = (0..DEVICES)
            .map(|i| {
                let device = world.devices[i].borrow();
                if let Some(client) = &device.client {
                    client.flush_reports();
                }
                device
                    .reports
                    .borrow()
                    .iter()
                    .filter(|r| matches!(r, jazz_e2ee_client::Report::MergeMismatch { .. }))
                    .count()
            })
            .sum::<usize>();
        LIES.with(|cell| {
            let (l, m) = cell.get();
            cell.set((l + lies, m + mismatches));
        });
    }
}

/// Contract (E2EE §5.7, "The stored resolution wins"; decided by Joe on
/// jazz#6509): a resolver with write access that stores a wrong merge is
/// believed. Every key holder reads the stored value, no device diverges
/// from another, and those that derive the mark report `merge-mismatch`.
/// Seeds without read restrictions or branches, so every device reads
/// every row alike.
#[test]
fn a_wrong_resolution_is_read_alike_everywhere_and_reported() {
    let steps = env("JAZZ_E2EE_MERGE_FUZZ_STEPS", 40) as usize;
    let mut ran = 0;
    let mut seed = 0;
    while ran < env("JAZZ_E2EE_MERGE_FUZZ_SEEDS", 12) as usize / 2 {
        seed += 1;
        let config = Run::new(seed).config;
        if config.restricted || config.branched {
            continue;
        }
        run_wrong_resolutions(seed, steps, seed as usize % DEVICES);
        ran += 1;
    }
    let (lies, mismatches) = LIES.with(std::cell::Cell::get);
    eprintln!("wrong resolutions read: {lies}, merge-mismatch reports: {mismatches}");
    assert!(lies > 0, "no wrong resolution was ever the effective value");
    assert!(mismatches > 0, "no device reported a wrong resolution");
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
        let (m, p) = run_seed(seed, steps);
        marks += m;
        pending += p;
    }
    // The schedule must actually exercise merges, or it proves nothing (a
    // replayed seed need not).
    if std::env::var_os("JAZZ_E2EE_MERGE_FUZZ_SEED").is_none() {
        // A schedule that stops producing merges, or reads that catch one
        // mid-fetch, must fail loudly, never pass empty: at least one mark
        // per seed, and a mid-fetch read per four seeds, on average.
        let seeds = env("JAZZ_E2EE_MERGE_FUZZ_SEEDS", 12) as usize;
        assert!(
            marks >= seeds,
            "{marks} marks over {seeds} seeds: the schedule barely merges"
        );
        assert!(
            pending >= seeds.div_ceil(4),
            "{pending} reads caught a row mid-fetch over {seeds} seeds"
        );
        // And resolutions must be stored and checked against the twin.
        let resolved = RESOLVED.with(std::cell::Cell::get);
        assert!(
            resolved >= seeds.div_ceil(2),
            "{resolved} resolutions checked over {seeds} seeds"
        );
        // And the read-only watcher must have tried, and been refused.
        let refused = WATCHER_REFUSED.with(std::cell::Cell::get);
        assert!(refused > 0, "the read-only watcher never tried to resolve");
    }
    eprintln!(
        "merge rows: {marks}, reads that waited on inputs: {pending}, resolutions checked: {}, \
         extra rounds for devices behind their own resolutions: {}, \
         the read-only watcher's refused attempts: {}, \
         draft-only reads of main's resolution through the head: {}",
        RESOLVED.with(std::cell::Cell::get),
        LAG_ROUNDS.with(std::cell::Cell::get),
        WATCHER_REFUSED.with(std::cell::Cell::get),
        THROUGH_HEAD.with(std::cell::Cell::get)
    );
}

/// Seed 69: an offline device writes a row on main while the draft holds
/// its own copy of it; its pending main write must not count as writing
/// the draft copy's cell (pending ops name their branch by stored column
/// names), or the draft shows the marked write's value as sent.
#[test]
fn a_pending_main_write_leaves_the_draft_copy_derived() {
    run_seed(69, 40);
}

/// Seed 15 (60 steps), a branched seed with a draft-only reader (E2EE §5.7,
/// "A reader of the head who may not read the base"): draft copies whose
/// body inherits main's marks. The draft-only device reads each such cell
/// as the plaintext app does once main's mark is resolved (main's
/// resolution, read through the head), and leaves the row out
/// `merge-pending` only until then. The run must reach that case.
#[test]
fn a_draft_only_reader_reads_main_s_resolutions_through_the_head() {
    let before = THROUGH_HEAD.with(std::cell::Cell::get);
    run_seed(15, 60);
    let reads = THROUGH_HEAD.with(std::cell::Cell::get) - before;
    assert!(
        reads > 0,
        "seed 15 no longer reads a main resolution through the head"
    );
}

/// Seed 158 (60 steps): the relayed draft-only reader holds main's image of
/// a doc it saw through the draft view, then a draft copy masks it, main's
/// cell is marked, and the relay restarts: it asks again for the marked row
/// whole, and the authority answers under the reader's own policy on main
/// with an eviction. The encrypted reader drops that masked image where the
/// plaintext one keeps it, on its main view (which it may not read): never
/// a row it can read, never a value other than the twin's.
#[test]
fn a_masked_base_image_dropped_after_a_relay_restart_is_no_difference() {
    run_seed(158, 60);
}

/// Seed 11 (60 steps): a row deleted through a live draft view while
/// main's text cell has a pending mark (a head tombstone over the
/// inherited row), then another column of it written through the view.
/// The draft must show main's merged text, as the plaintext app does,
/// never the marked write's value as sent: the tombstone's copy row keeps
/// the cell's origin on main.
#[test]
fn a_delete_through_a_live_view_keeps_the_base_merge() {
    run_seed(11, 60);
}
