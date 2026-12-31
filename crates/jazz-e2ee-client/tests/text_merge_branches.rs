//! Encrypted text merges on branches and inherited cells
//! (`E2EE_PROTOCOL.md` §5.7 "Inherited cells", "A reader of the head who
//! may not read the base", R19, R20; SPEC 11): what key holders read
//! through a draft view over main, what Core marks there, and who saves
//! which merge.
//!
//! ```text
//!   alice-0, alice-1 (editors: read and update everything)
//!   alice-2 (drafter: reads everything, updates the draft only, so it
//!            cannot make a first copy: that updates main's row)
//!   alice-3 (draft reader: reads and updates the draft only)
//!          │
//!          ├── main view ───────────── docs on main
//!          └── draft view over main ── docs on the draft, else main's
//! ```
//!
//! Every device is one of alice's and holds the project's key. The
//! authority serves each as its own session with `team`, `role` and
//! `branch` claims: docs are readable by the row's team or by a session of
//! the row's branch, and updatable by the row's role or by a session of the
//! row's branch. The test holds each runtime's clock still and runs the
//! resolve pass ([`E2eeClient::resolve_merges`]) where a runtime would.

mod common;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;
use std::time::Duration;

use common::{ALICE, ENVIRONMENT, app_id, new_space_key, text};
use jazz::db::{
    Db, DbConfig, DbIdentity, ExactWriteTarget, InsertOptions, ReadOpts, ReadTier, SyncMessage,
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
use jazz_e2ee_client::{
    ClientConfig, E2eeClient, MemoryStore, MergeResolutionMetrics, RESOLUTION_DELAY,
    RESOLUTION_JITTER,
};

// ---- the app ----

const MAIN: [u8; 16] = [0x10; 16];
const DRAFT: [u8; 16] = [0x20; 16];

fn branch(bytes: [u8; 16]) -> BranchSelector {
    BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes(bytes)))])
}

fn claim(column: &str, claim: &str) -> PolicyExpr {
    PolicyExpr::eq_session(column, vec!["claims".to_owned(), claim.to_owned()])
}

/// `projects(name)`; `docs(projectId, title, team, role, branch_id,
/// body)`, branched by `branch_id`, whose encrypted `body` merges as text,
/// readable by the row's team or branch unless titled `hidden`; and the
/// merge table, read as its target row (R19).
fn schema() -> JazzSchema {
    let table = |columns: Vec<ColumnDescriptor>, policies: TablePolicies, branch_by: Vec<&str>| {
        TableSchema {
            columns: RowDescriptor::new(columns),
            indexed_columns: None,
            composite_indexes: Vec::new(),
            policies,
            sharding: None,
            branch_by: branch_by.into_iter().map(Into::into).collect(),
            history: Default::default(),
        }
    };
    // A doc titled `hidden` is readable by nobody.
    let read = PolicyExpr::and(vec![
        PolicyExpr::or(vec![claim("team", "team"), claim("branch_id", "branch")]),
        PolicyExpr::not(PolicyExpr::eq_literal(
            "title",
            jazz::tools::Value::Text("hidden".to_owned()),
        )),
    ]);
    let update = PolicyExpr::or(vec![claim("role", "role"), claim("branch_id", "branch")]);
    let mut merges = merge_resolutions_table();
    merges.policies = TablePolicies::new().with_select(PolicyExpr::InheritsFrom {
        operation: Operation::Select,
        table_column: "tableId".to_owned(),
        id_column: "rowId".to_owned(),
        tables: vec!["docs".to_owned()],
        branch_column: Some("branch".to_owned()),
    });
    JazzSchema::new(&Schema::from([
        (
            TableName::new("projects"),
            table(
                vec![ColumnDescriptor::new("name", ColumnType::Text)],
                common::allow_all(),
                Vec::new(),
            ),
        ),
        (
            TableName::new("docs"),
            table(
                vec![
                    ColumnDescriptor::new("projectId", ColumnType::Uuid).references("projects"),
                    ColumnDescriptor::new("title", ColumnType::Text),
                    ColumnDescriptor::new("team", ColumnType::Text),
                    ColumnDescriptor::new("role", ColumnType::Text),
                    ColumnDescriptor::new("branch_id", ColumnType::Uuid),
                    ColumnDescriptor::new("body", ColumnType::Bytea)
                        .merge_strategy(ColumnMergeStrategy::Text),
                ],
                TablePolicies::new()
                    .with_select(read)
                    .with_insert(PolicyExpr::True)
                    .with_update(Some(update.clone()), update)
                    .with_delete(PolicyExpr::True),
                vec!["branch_id"],
            ),
        ),
        (TableName::from(MERGE_RESOLUTIONS), merges),
    ]))
    .unwrap()
}

fn declarations() -> E2eeDeclarations {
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
                            nullable: false,
                            default: None,
                        },
                        sealed_type: None,
                        merge: Some(TextMerge {
                            strategy: ColumnMergeStrategy::Text,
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

fn author(i: usize) -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xb0 + i as u8; 16])
}

/// A device's claims: (team, role, branch).
const CLAIMS: [(&str, &str, [u8; 16]); 4] = [
    ("red", "editor", MAIN),
    ("red", "editor", MAIN),
    ("red", "none", DRAFT),
    ("none", "none", DRAFT),
];
const DRAFTER: usize = 2;
const DRAFT_READER: usize = 3;

fn claims(i: usize) -> BTreeMap<String, Value> {
    let (team, role, branch) = CLAIMS[i];
    BTreeMap::from([
        (jazz::query::provider_claim_key("team"), text(team)),
        (jazz::query::provider_claim_key("role"), text(role)),
        (
            jazz::query::provider_claim_key("branch"),
            Value::Uuid(uuid::Uuid::from_bytes(branch)),
        ),
    ])
}

/// Link `client` to `server` as device `i`'s session.
fn link(server: &Db, client: &Db, i: usize) -> Upstream {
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
        author(i),
        Some(claims(i)),
    ))
    .unwrap();
    block_on(server.set_identity_claims(author(i), claims(i)));
    upstream
}

// ---- views ----

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum View {
    Main,
    Draft,
    /// The draft over main as of a capture.
    Frozen,
}

// ---- the network ----

struct Device {
    client: E2eeClient,
    db: Db,
    _link: Upstream,
    _live: Vec<jazz::db::SubscriptionStream>,
}

struct Net {
    server: Db,
    devices: Vec<Device>,
    space: uuid::Uuid,
    snapshot: RefCell<Option<SnapshotRef>>,
}

impl Net {
    /// The devices, each holding live queries of the docs through main
    /// and through the draft (writes need the row loaded).
    fn new() -> Self {
        Self::with_live(&ALL_VIEWS)
    }

    /// The devices, each holding live queries of the docs through `live`.
    fn with_live(live: &[View]) -> Self {
        let server = block_on(Db::open(DbConfig::new(schema(), common::identity(0)))).unwrap();
        block_on(server.set_authority()).unwrap();
        let mut net = Net {
            server,
            devices: Vec::new(),
            space: uuid::Uuid::nil(),
            snapshot: RefCell::new(None),
        };
        let mut key = None;
        for i in 0..CLAIMS.len() {
            let client = block_on(E2eeClient::open(ClientConfig {
                store: Rc::new(MemoryStore::new()),
                declarations: declarations(),
                account_id: ALICE.to_owned(),
                registry: Registry::builtin(),
                random: Box::new(OsRandom),
                device_account: None,
            }))
            .unwrap();
            // Held still from here on: the test steps it.
            client.advance_settle_clock(Duration::ZERO);
            client.set_merge_mismatch_check(true);
            let db = block_on(Db::open(
                DbConfig::new(
                    schema(),
                    DbIdentity {
                        node: NodeUuid::from_bytes([1 + i as u8; 16]),
                        author: author(i),
                    },
                )
                .with_e2ee(client.hooks()),
            ))
            .unwrap();
            block_on(db.set_identity_claims(author(i), claims(i)));
            let link = link(&net.server, &db, i);
            net.devices.push(Device {
                client,
                db,
                _link: link,
                _live: Vec::new(),
            });
            net.sync(&[i]);
            assert!(block_on(net.devices[i].client.prepare(&net.devices[i].db)).unwrap());
            if i == 0 {
                net.space = block_on(net.devices[0].db.insert(
                    "projects",
                    BTreeMap::from([("name".to_owned(), text("plans"))]),
                    Default::default(),
                ))
                .unwrap()
                .row_uuid()
                .0;
                net.sync(&[0]);
                let address = common::address(&net.devices[0].db, net.space);
                key = Some(new_space_key(
                    &net.devices[0].client.device().unwrap(),
                    &address,
                ));
            }
            let held = key.clone().unwrap();
            net.devices[i]
                .client
                .record_fixture_rotation_check(held.address());
            block_on(net.devices[i].client.keep(held)).unwrap();
            for &view in live {
                let db = &net.devices[i].db;
                let live = block_on(db.subscribe(
                    &db.prepare_query(&Query::from("docs")).unwrap(),
                    net.opts(view, ReadTier::LocalFirst),
                ))
                .unwrap();
                net.devices[i]._live.push(live);
            }
        }
        net.sync_all();
        net
    }

    fn target(&self, view: View) -> WriteTarget {
        match view {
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

    fn opts(&self, view: View, tier: ReadTier) -> ReadOpts {
        let WriteTarget::BranchView { head, base } = self.target(view) else {
            unreachable!()
        };
        ReadOpts::for_read_tier(tier).branch_view(head, base)
    }

    fn capture(&self) {
        *self.snapshot.borrow_mut() = Some(block_on(self.server.capture_snapshot()).unwrap());
        self.sync_all();
    }

    fn sync(&self, online: &[usize]) {
        for _ in 0..12 {
            for &i in online {
                block_on(self.devices[i].db.tick()).unwrap();
            }
            block_on(self.server.tick()).unwrap();
        }
        for &i in online {
            block_on(self.devices[i].db.tick()).unwrap();
        }
    }

    /// Device `i` loads the docs through `view` with a live read it then
    /// ends: it holds them, with no live query of the view left.
    fn load(&self, i: usize, view: View) {
        let db = &self.devices[i].db;
        let live = block_on(db.subscribe(
            &db.prepare_query(&Query::from("docs")).unwrap(),
            self.opts(view, ReadTier::LocalFirst),
        ))
        .unwrap();
        self.sync(&[i]);
        drop(live);
        self.sync(&[i]);
    }

    fn sync_all(&self) {
        self.sync(&[0, 1, 2, 3]);
    }

    /// The resolve pass of each of `devices`, as their runtimes run it.
    fn resolve(&self, devices: &[usize]) {
        for &i in devices {
            block_on(self.devices[i].client.resolve_merges(&self.devices[i].db)).unwrap();
        }
    }

    /// Rounds of resolve passes and syncs, the clock still.
    fn settle(&self, resolvers: &[usize]) {
        for _ in 0..4 {
            self.resolve(resolvers);
            self.sync_all();
        }
        self.resolve(resolvers);
    }

    /// Every device's clock moves on by `by`.
    fn advance(&self, by: Duration) {
        for device in &self.devices {
            device.client.advance_settle_clock(by);
        }
    }

    /// A doc on main with `body`, inserted by device 0.
    fn insert(&self, body: &str) -> RowUuid {
        let row = block_on(self.devices[0].db.insert(
            "docs",
            BTreeMap::from([
                ("projectId".to_owned(), Value::Uuid(self.space)),
                ("title".to_owned(), text("t")),
                ("team".to_owned(), text("red")),
                ("role".to_owned(), text("editor")),
                ("body".to_owned(), text(body)),
            ]),
            InsertOptions {
                target: ExactWriteTarget::Branch(branch(MAIN)),
                ..Default::default()
            },
        ))
        .unwrap()
        .row_uuid();
        self.sync_all();
        row
    }

    fn write(&self, i: usize, view: View, row: RowUuid, column: &str, value: &str) {
        block_on(self.devices[i].db.update(
            "docs",
            row,
            BTreeMap::from([(column.to_owned(), text(value))]),
            UpdateOptions {
                target: self.target(view),
                ..Default::default()
            },
        ))
        .unwrap();
    }

    /// Devices `a` and `b` edit `row`'s body through `view` offline over
    /// the same value; `b`'s lands second and is marked. Nobody resolves.
    fn concurrent(
        &self,
        (a, b): (usize, usize),
        view: View,
        row: RowUuid,
        left: &str,
        right: &str,
    ) {
        self.write(a, view, row, "body", left);
        self.write(b, view, row, "body", right);
        self.sync(&[a]);
        self.sync(&[b]);
        self.sync_all();
    }

    /// What device `i` reads for `row`'s body through `view`, one-shot and
    /// local: `None` when the read leaves the row out (`merge-pending`).
    fn read(&self, i: usize, view: View, row: RowUuid) -> Option<String> {
        let db = &self.devices[i].db;
        let rows = block_on(db.all(
            &db.prepare_query(&Query::from("docs")).unwrap(),
            self.opts(view, ReadTier::LocalOnly),
        ))
        .unwrap();
        let row = rows.iter().find(|r| r.row_uuid() == row)?;
        match row.cell("body") {
            Some(Value::String(text)) => Some(text),
            other => panic!("not text: {other:?}"),
        }
    }

    /// The authority's merge rows of `role` on `branch`'s key, by `at`.
    fn rows(&self, role: &str, on: [u8; 16]) -> Vec<jazz::db::CurrentRow> {
        let key = jazz::db::branch_key_for_test(&branch(on));
        let query = self
            .server
            .prepare_query(&Query::from(MERGE_RESOLUTIONS))
            .unwrap();
        let mut rows: Vec<_> = block_on(self.server.all(&query, ReadOpts::default()))
            .unwrap()
            .into_iter()
            .filter(|row| {
                row.cell("role") == Some(text(role))
                    && row.cell("branch") == Some(Value::Bytes(key.clone()))
            })
            .collect();
        rows.sort_by_key(|row| match row.cell("at") {
            Some(Value::I64(at)) => at,
            _ => 0,
        });
        rows
    }

    fn metrics(&self, i: usize) -> MergeResolutionMetrics {
        self.devices[i].client.merge_resolution_metrics()
    }
}

/// The ref a mark row stores in `name`, decoded.
fn mark_ref(mark: &jazz::db::CurrentRow, name: &str) -> jazz::db::CellRef {
    let bytes = match mark.cell(name) {
        Some(Value::Bytes(bytes)) => bytes,
        Some(Value::Nullable(Some(inner))) => match *inner {
            Value::Bytes(bytes) => bytes,
            other => panic!("{name}: {other:?}"),
        },
        other => panic!("{name}: {other:?}"),
    };
    jazz::db::CellRef::decode(&bytes).unwrap()
}

const ALL_VIEWS: [View; 2] = [View::Main, View::Draft];

// ---- inherited cells ----

/// Contract (§5.7, "Inherited cells"): a doc the draft has not copied
/// reads main's effective value through the draft view, a pending one
/// derived by every key holder that may read main. A draft reader who may
/// not read main reads main's resolution through the view (R19 through
/// the head) and leaves the row out (`merge-pending`) until there is one:
/// it may not read main's versions, the merge's inputs.
#[test]
fn an_uncopied_row_reads_main_s_effective_value_through_the_draft() {
    let net = Net::new();
    let row = net.insert("a b c");
    net.concurrent((0, 1), View::Main, row, "a B c", "a b C");
    assert_eq!(net.rows("mark", MAIN).len(), 1);
    for i in [0, 1, DRAFTER] {
        for view in ALL_VIEWS {
            assert_eq!(
                net.read(i, view, row).as_deref(),
                Some("a B C"),
                "device {i}, {view:?}"
            );
        }
    }
    assert_eq!(
        net.read(DRAFT_READER, View::Draft, row),
        None,
        "merge-pending until resolved"
    );
    assert!(net.rows("copy", DRAFT).is_empty() && net.rows("mark", DRAFT).is_empty());
    // The writer resolves: the draft reader reads the resolution.
    net.settle(&[1]);
    assert_eq!(net.rows("resolution", MAIN).len(), 1);
    net.sync_all();
    assert_eq!(
        net.read(DRAFT_READER, View::Draft, row).as_deref(),
        Some("a B C")
    );
}

/// Contract (§5.7, "Inherited cells"): a draft write of another column (an
/// editor's: a first copy updates main's row) copies the row into the draft and keeps the body's effective value, its
/// origin still main's pending mark: the draft gets a copy row, no mark.
/// Main's resolution arriving after the copy shows through the draft, the
/// draft reader's included, with nothing written on the draft.
#[test]
fn a_draft_write_of_another_column_keeps_main_s_merge_and_its_later_resolution() {
    let net = Net::new();
    let row = net.insert("a b c");
    net.concurrent((0, 1), View::Main, row, "a B c", "a b C");
    net.write(0, View::Draft, row, "title", "draft title");
    net.sync_all();
    assert!(net.rows("mark", DRAFT).is_empty(), "no mark on the draft");
    assert_eq!(
        net.rows("copy", DRAFT).len(),
        1,
        "the copy keeps main's origin"
    );
    for i in [0, 1, DRAFTER] {
        assert_eq!(
            net.read(i, View::Draft, row).as_deref(),
            Some("a B C"),
            "device {i}"
        );
    }
    assert_eq!(
        net.read(DRAFT_READER, View::Draft, row),
        None,
        "main's mark is unresolved"
    );
    let draft_versions = |net: &Net| net.rows("copy", DRAFT).len() + net.rows("mark", DRAFT).len();
    let before = draft_versions(&net);
    // Main's writer resolves after the copy.
    net.settle(&[1]);
    assert_eq!(net.rows("resolution", MAIN).len(), 1);
    assert!(net.rows("resolution", DRAFT).is_empty());
    assert_eq!(draft_versions(&net), before, "nothing changes on the draft");
    for i in 0..4 {
        assert_eq!(
            net.read(i, View::Draft, row).as_deref(),
            Some("a B C"),
            "device {i}"
        );
    }
}

/// Contract (§5.7, "Inherited cells"): a draft write of the pending body
/// edits its effective value. Alone, it stands as sent with no mark; two
/// concurrent first copies of it get a mark on the draft for the second,
/// whose base names main (`Effective(main, …)`), the version both were
/// built on. Every key holder that may read main derives the merge; the
/// draft reader, who may not read main's version (the base input), reads
/// the draft mark's resolution once there is one.
#[test]
fn a_draft_write_of_the_pending_column_merges_over_main_s_effective_value() {
    let net = Net::new();
    let row = net.insert("a b c");
    net.concurrent((0, 1), View::Main, row, "a B c", "a b C");
    // Alone: built on the effective value, it stands as sent.
    let solo = net.insert("x y z");
    net.concurrent((0, 1), View::Main, solo, "X y z", "x y Z");
    assert_eq!(net.read(0, View::Draft, solo).as_deref(), Some("X y Z"));
    net.write(0, View::Draft, solo, "body", "X y Z!");
    net.sync_all();
    assert!(
        net.rows("mark", DRAFT).is_empty(),
        "no concurrency, no mark"
    );
    for i in 0..4 {
        assert_eq!(
            net.read(i, View::Draft, solo).as_deref(),
            Some("X y Z!"),
            "device {i}"
        );
    }
    // Two first copies of the body over main's same effective value: the
    // second is marked on the draft, its base on main.
    assert_eq!(net.read(0, View::Draft, row).as_deref(), Some("a B C"));
    net.concurrent((0, 1), View::Draft, row, "1 a B C", "a B C 2");
    let marks = net.rows("mark", DRAFT);
    assert_eq!(marks.len(), 1, "the second first copy is marked");
    let main_key = jazz::db::branch_key_for_test(&branch(MAIN));
    assert!(
        matches!(mark_ref(&marks[0], "base"), jazz::db::CellRef::Effective(key, _) if key == main_key),
        "the base names main: {:?}",
        mark_ref(&marks[0], "base")
    );
    for i in [0, 1, DRAFTER] {
        assert_eq!(
            net.read(i, View::Draft, row).as_deref(),
            Some("1 a B C 2"),
            "device {i}"
        );
    }
    assert_eq!(
        net.read(DRAFT_READER, View::Draft, row),
        None,
        "until resolved"
    );
    net.settle(&[1]);
    assert_eq!(
        net.rows("resolution", DRAFT).len(),
        1,
        "the writer resolves"
    );
    assert_eq!(
        net.read(DRAFT_READER, View::Draft, row).as_deref(),
        Some("1 a B C 2")
    );
}

/// Contract (§5.7, "Inherited cells", frozen base): the draft over main as
/// of a capture reads a mark at or before the cut with one effective
/// value, before and after its resolution arrives.
#[test]
fn a_frozen_cut_reads_one_value_across_resolutions() {
    let net = Net::new();
    let row = net.insert("a b c");
    net.concurrent((0, 1), View::Main, row, "a B c", "a b C");
    net.capture();
    // Main moves on after the cut.
    net.write(0, View::Main, row, "body", "later");
    net.sync_all();
    for i in [0, 1, DRAFTER] {
        assert_eq!(
            net.read(i, View::Frozen, row).as_deref(),
            Some("a B C"),
            "device {i}"
        );
    }
    net.settle(&[0, 1]);
    assert_eq!(net.rows("resolution", MAIN).len(), 1);
    for i in [0, 1, DRAFTER] {
        assert_eq!(
            net.read(i, View::Frozen, row).as_deref(),
            Some("a B C"),
            "device {i}"
        );
        assert_eq!(
            net.read(i, View::Main, row).as_deref(),
            Some("later"),
            "device {i}"
        );
    }
}

/// Contract (`INV-E2EE-MERGE-3`, frozen base): an editor who changes the
/// title in the draft over a capture, offline, still reads the body's
/// effective value, which the unsettled first copy carries from main's
/// version at the cut: main's newest, or one main has moved past.
///
/// ```text
///   device 0, 1 (main) ── concurrent bodies ──► mark      capture
///   main ── (moves on: a later title) ─►
///   device 0 (draft over the capture) ── title, not synced: reads the merge
/// ```
#[test]
fn an_unsettled_first_copy_over_a_cut_reads_main_s_effective_value() {
    for moves_on in [false, true] {
        let net = Net::new();
        let row = net.insert("a b c");
        net.concurrent((0, 1), View::Main, row, "a B c", "a b C");
        net.capture();
        if moves_on {
            net.write(0, View::Main, row, "title", "later");
            net.sync_all();
        }
        net.write(0, View::Frozen, row, "title", "draft title");
        let read = || net.read(0, View::Frozen, row);
        assert_eq!(
            read().as_deref(),
            Some("a B C"),
            "offline, main moves on {moves_on}"
        );
        net.sync_all();
        assert_eq!(
            read().as_deref(),
            Some("a B C"),
            "settled, main moves on {moves_on}"
        );
    }
}

// ---- who resolves ----

/// Contract (§5.7, "Inherited cells"; R20): a session that may update the
/// draft but not main derives main's mark through the draft, but may not
/// resolve it: its live read's attempt is refused `authorization-denied`
/// once, and main's mark stays for main's editors.
#[test]
fn a_draft_only_updater_derives_main_s_mark_but_cannot_resolve_it() {
    let net = Net::new();
    let row = net.insert("a b c");
    net.concurrent((0, 1), View::Main, row, "a B c", "a b C");
    net.settle(&[DRAFTER]);
    net.advance(RESOLUTION_DELAY + RESOLUTION_JITTER);
    net.settle(&[DRAFTER]);
    assert!(net.rows("resolution", MAIN).is_empty());
    assert_eq!(
        net.read(DRAFTER, View::Draft, row).as_deref(),
        Some("a B C")
    );
    let metrics = net.metrics(DRAFTER);
    assert_eq!((metrics.refused, metrics.in_flight), (1, 0), "{metrics:?}");
}

/// Contract (§5.7, "Resolving", plan step 9): the writer of a marked
/// write through a branch view resolves it at once, as for a write on the
/// root, though it holds no live query of that view: the resolver reads
/// the written row back through the view it was written through.
#[test]
fn the_writer_of_a_branch_view_write_resolves_at_once() {
    // Nobody holds a live query of the draft: only the writer trigger can
    // find the draft's mark, by reading the row back through the view.
    let net = Net::with_live(&[View::Main]);
    let row = net.insert("a b c");
    net.load(0, View::Draft);
    net.write(0, View::Draft, row, "title", "draft");
    net.sync_all();
    for i in [DRAFTER, DRAFT_READER] {
        net.load(i, View::Draft);
    }
    net.concurrent((DRAFTER, DRAFT_READER), View::Draft, row, "a B c", "a b C");
    assert_eq!(net.rows("mark", DRAFT).len(), 1);
    // No clock moves: only the writer trigger can resolve.
    net.settle(&[DRAFTER, DRAFT_READER]);
    assert_eq!(net.rows("resolution", DRAFT).len(), 1, "resolved at once");
    let metrics = net.metrics(DRAFT_READER);
    assert_eq!(metrics.resolved_by_writer, 1, "{metrics:?}");
    assert_eq!(metrics.resolved_by_fallback, 0, "{metrics:?}");
}

/// Contract (§5.7, "Resolving", plan step 9): a client writing a row
/// through a branch view (here its plaintext title) resolves the row's
/// unresolved marks on that branch at once.
#[test]
fn an_explicit_branch_view_write_resolves_the_branch_s_marks() {
    let net = Net::new();
    let row = net.insert("a b c");
    net.write(0, View::Draft, row, "title", "draft");
    net.sync_all();
    net.concurrent((DRAFTER, DRAFT_READER), View::Draft, row, "a B c", "a b C");
    // The writers never resolve; device 0 reads the draft, then writes it.
    assert_eq!(net.read(0, View::Draft, row).as_deref(), Some("a B C"));
    net.settle(&[0]);
    assert!(net.rows("resolution", DRAFT).is_empty());
    net.write(0, View::Draft, row, "title", "renamed");
    net.settle(&[0]);
    assert_eq!(net.rows("resolution", DRAFT).len(), 1);
    assert_eq!(net.metrics(0).resolved_by_write, 1, "{:?}", net.metrics(0));
    for i in 0..4 {
        assert_eq!(
            net.read(i, View::Draft, row).as_deref(),
            Some("a B C"),
            "device {i}"
        );
    }
}

/// Contract (R19 through the head): the draft reader hides the draft copy
/// from itself (its title): the copy and main's merge rows it read through
/// it leave its replica.
#[test]
fn a_draft_reader_that_loses_the_draft_loses_main_s_merge_rows() {
    let net = Net::new();
    let row = net.insert("a b c");
    net.concurrent((0, 1), View::Main, row, "a B c", "a b C");
    net.write(0, View::Draft, row, "title", "draft");
    net.sync_all();
    net.settle(&[1]);
    assert_eq!(
        net.read(DRAFT_READER, View::Draft, row).as_deref(),
        Some("a B C")
    );
    let held = |net: &Net| {
        let db = &net.devices[DRAFT_READER].db;
        block_on(db.all(
            &db.prepare_query(&Query::from(MERGE_RESOLUTIONS)).unwrap(),
            ReadOpts::for_read_tier(ReadTier::LocalOnly),
        ))
        .unwrap()
        .len()
    };
    assert!(
        held(&net) >= 3,
        "the copy row, main's mark and its resolution"
    );
    net.write(DRAFT_READER, View::Draft, row, "title", "hidden");
    net.sync_all();
    assert_eq!(net.read(DRAFT_READER, View::Draft, row), None);
    assert_eq!(held(&net), 0, "main's merge rows left with the draft copy");
}
