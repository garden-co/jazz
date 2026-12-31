//! Which clients save encrypted text merges, and when (`E2EE_PROTOCOL.md`
//! §5.7 "Resolving", R20, `INV-E2EE-MERGE-4`): the writer after its own
//! write, a live query after the resolution delay, a client writing the
//! row; never a one-shot read, never inside an app's transaction, one
//! resolution per commit. A resolution adds no version, so it never makes
//! a serializable transaction conflict, and one arriving after a
//! transaction's snapshot leaves its reads as they were.
//!
//! ```text
//!   alice-0 (editor) ─┐                 ┌─ resolve pass: due marks ──► one resolution per commit
//!   alice-1 (editor) ─┼─ authority ─────┤
//!   alice-2 (reader) ─┘   (R20)         └─ fates: accepted / already-resolved / stale-inputs /
//!                                                 authorization-denied / …
//! ```
//!
//! Every device is one of alice's, holding the project's key. The authority
//! serves each as its own session with a `role` claim: `editor` may update
//! docs, `reader` may only read them. The test holds each runtime's clock
//! still and steps it ([`E2eeClient::advance_settle_clock`]), and runs the
//! resolve pass ([`E2eeClient::resolve_merges`]) where a runtime would.

mod common;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;
use std::time::Duration;

use common::{ALICE, ENVIRONMENT, app_id, new_space_key, text};
use jazz::db::{
    Db, DbConfig, DbIdentity, Error, ReadOpts, ReadTier, SyncMessage, Transport, TransportError,
    Upstream, block_on,
};
use jazz::e2ee::{E2eeDeclarations, EncryptedColumn, EncryptionEntry, PlainType, TextMerge};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::deployment::artifact::system_tables::{
    MERGE_RESOLUTIONS, merge_resolutions_table,
};
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, OpenTransactionId, Operation, PolicyExpr,
    RowDescriptor, Schema, TableName, TablePolicies, TableSchema,
};
use jazz::tx::DurabilityTier;
use jazz::wire::{WireFeatures, current_wire_features};
use jazz_e2ee::OsRandom;
use jazz_e2ee::registry::Registry;
use jazz_e2ee_client::{
    ClientConfig, E2eeClient, MemoryStore, MergeResolutionMetrics, RESOLUTION_DELAY,
    RESOLUTION_JITTER, Report,
};

// ---- the app ----

fn editors() -> PolicyExpr {
    PolicyExpr::eq_session("role", vec!["claims".to_owned(), "role".to_owned()])
}

/// `projects(name)`; `docs(projectId, title, role, body)`, whose encrypted
/// `body` merges as text, readable by all and updatable by sessions whose
/// `role` claim is the row's `role` (`editor`); and the merge table, read
/// as its target row (R19).
fn schema() -> JazzSchema {
    let table = |columns: Vec<ColumnDescriptor>, policies: TablePolicies| TableSchema {
        columns: RowDescriptor::new(columns),
        indexed_columns: None,
        composite_indexes: Vec::new(),
        policies,
        sharding: None,
        branch_by: Vec::new(),
        history: Default::default(),
    };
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
            ),
        ),
        (
            TableName::new("docs"),
            table(
                vec![
                    ColumnDescriptor::new("projectId", ColumnType::Uuid).references("projects"),
                    ColumnDescriptor::new("title", ColumnType::Text),
                    ColumnDescriptor::new("role", ColumnType::Text),
                    ColumnDescriptor::new("body", ColumnType::Bytea)
                        .merge_strategy(ColumnMergeStrategy::Text),
                ],
                TablePolicies::new()
                    .with_select(PolicyExpr::True)
                    .with_insert(PolicyExpr::True)
                    .with_update(Some(editors()), editors())
                    .with_delete(PolicyExpr::True),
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
    /// A device's end, whose uploads [`HELD_BACK`] may spoil.
    client: bool,
    /// Every message this end sent, when kept.
    sent: Option<Rc<RefCell<Vec<SyncMessage>>>>,
    /// The device's author, on a device's end.
    author: Option<AuthorSubject>,
}

thread_local! {
    /// A test's devices never get a resolution of the mark at this seq
    /// accepted: a resolver's upload of it arrives with a wrong inputs
    /// digest, which the authority refuses (`stale-inputs`).
    static HELD_BACK: std::cell::Cell<Option<i64>> = const { std::cell::Cell::new(None) };
    /// While set, the device of this author sends no `FetchMergeInputs`:
    /// the inputs of its merges never arrive.
    static NO_FETCHES_FROM: std::cell::Cell<Option<AuthorSubject>> = const { std::cell::Cell::new(None) };
}

/// Spoil the inputs digest of each resolution of the mark at `at` that
/// `message` uploads.
fn spoil_resolutions_of(message: &mut SyncMessage, at: i64) {
    let SyncMessage::Commit { ops, .. } = message else {
        return;
    };
    for op in ops.iter_mut() {
        let jazz::db::WireWrite::Insert { table, cells, .. } = &mut op.write else {
            continue;
        };
        // Cells travel under their stored names (`at~…`).
        let named = |cells: &BTreeMap<String, Value>, name: &str| {
            cells
                .keys()
                .find(|key| key.split('~').next() == Some(name))
                .cloned()
        };
        if table != MERGE_RESOLUTIONS
            || named(cells, "at").and_then(|key| cells.get(&key).cloned()) != Some(Value::I64(at))
        {
            continue;
        }
        if let Some(key) = named(cells, "inputs") {
            cells.insert(key, Value::Bytes(vec![0; 16]));
        }
    }
}

impl Transport for Pipe {
    fn send(&mut self, mut message: SyncMessage) -> Result<(), TransportError> {
        if self.client
            && let Some(at) = HELD_BACK.get()
        {
            spoil_resolutions_of(&mut message, at);
        }
        if self.author.is_some()
            && self.author == NO_FETCHES_FROM.get()
            && matches!(message, SyncMessage::FetchMergeInputs { .. })
        {
            return Ok(());
        }
        if let Some(sent) = &self.sent {
            sent.borrow_mut().push(message.clone());
        }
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
    AuthorSubject::for_test_bytes([0xa0 + i as u8; 16])
}

/// Link `client` to `server` as session `who` with `role`.
fn link(server: &Db, client: &Db, who: AuthorSubject, role: &str) -> Upstream {
    link_logged(server, client, who, role, None)
}

/// [`link`], keeping what `client` sends in `sent`.
fn link_logged(
    server: &Db,
    client: &Db,
    who: AuthorSubject,
    role: &str,
    sent: Option<Rc<RefCell<Vec<SyncMessage>>>>,
) -> Upstream {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        client: true,
        sent,
        author: Some(who),
    })));
    let claims = BTreeMap::from([(
        jazz::query::provider_claim_key("role"),
        Value::String(role.to_owned()),
    )]);
    block_on(server.accept_subscriber_with_claims(
        Box::new(Pipe {
            out: down,
            inbound: up,
            client: false,
            sent: None,
            author: None,
        }),
        who,
        Some(claims.clone()),
    ))
    .unwrap();
    block_on(server.set_identity_claims(who, claims));
    upstream
}

// ---- the network ----

struct Device {
    client: E2eeClient,
    db: Db,
    link: RefCell<Option<Upstream>>,
    role: String,
    /// A live read of the docs: of every column, or (a device without a
    /// live query of `body`) of `title` alone.
    live: Option<RefCell<jazz::db::SubscriptionStream>>,
}

struct Net {
    server: Db,
    devices: Vec<Device>,
    space: uuid::Uuid,
    /// The project's key, which every device holds.
    key: Option<jazz_e2ee::protocol::content::HeldSpace>,
}

/// Each device's role: device 2 is a reader.
const ROLES: [&str; 3] = ["editor", "editor", "reader"];

impl Net {
    /// Devices 0 and 1 (the writers) hold a live query of the docs;
    /// device 2 when `reader_live`.
    fn new(reader_live: bool) -> Self {
        Self::with(reader_live, "reader")
    }

    /// [`Self::new`], with device 2 in `role` (`editor`: it may resolve).
    fn with(reader_live: bool, role: &str) -> Self {
        let live = [true, true, reader_live];
        let roles = [ROLES[0], ROLES[1], role];
        let server = block_on(Db::open(DbConfig::new(schema(), common::identity(0)))).unwrap();
        block_on(server.set_authority()).unwrap();
        let mut net = Net {
            server,
            devices: Vec::new(),
            space: uuid::Uuid::nil(),
            key: None,
        };
        let mut key = None;
        for (i, role) in roles.into_iter().enumerate() {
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
            let link = link(&net.server, &db, author(i), role);
            // A device without a live query of the docs still holds them,
            // through one of their plaintext columns alone: it never
            // derives `body` live, so it never makes a mark due.
            let query = match live[i] {
                true => Query::from("docs"),
                false => Query::from("docs").select(["title"]),
            };
            let live = Some(RefCell::new(
                block_on(db.subscribe(&db.prepare_query(&query).unwrap(), Default::default()))
                    .unwrap(),
            ));
            net.devices.push(Device {
                client,
                db,
                link: RefCell::new(Some(link)),
                role: role.to_owned(),
                live,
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
        }
        net.key = key;
        net.sync_all();
        net
    }

    /// Another of alice's devices (node `node`), an editor holding the
    /// project's key, linked and holding the docs through a live query of
    /// their title alone: it receives rows, marks and resolutions, and never
    /// derives `body` live, so it never fetches merge inputs. `tick` syncs it.
    fn late_device(&self, node: u8) -> (E2eeClient, Db, Upstream) {
        self.late_device_logged(node, None)
    }

    /// [`Self::late_device`], keeping what it sends in `sent`.
    fn late_device_logged(
        &self,
        node: u8,
        sent: Option<Rc<RefCell<Vec<SyncMessage>>>>,
    ) -> (E2eeClient, Db, Upstream) {
        let client = block_on(E2eeClient::open(ClientConfig {
            store: Rc::new(MemoryStore::new()),
            declarations: declarations(),
            account_id: ALICE.to_owned(),
            registry: Registry::builtin(),
            random: Box::new(OsRandom),
            device_account: None,
        }))
        .unwrap();
        client.advance_settle_clock(Duration::ZERO);
        let who = AuthorSubject::for_test_bytes([node; 16]);
        let db = block_on(Db::open(
            DbConfig::new(
                schema(),
                DbIdentity {
                    node: NodeUuid::from_bytes([node; 16]),
                    author: who,
                },
            )
            .with_e2ee(client.hooks()),
        ))
        .unwrap();
        let link = link_logged(&self.server, &db, who, "editor", sent);
        let tick = || {
            for _ in 0..12 {
                block_on(db.tick()).unwrap();
                block_on(self.server.tick()).unwrap();
            }
            block_on(db.tick()).unwrap();
        };
        tick();
        assert!(block_on(client.prepare(&db)).unwrap());
        let held = self.key.clone().unwrap();
        client.record_fixture_rotation_check(held.address());
        block_on(client.keep(held)).unwrap();
        let titles = Query::from("docs").select(["title"]);
        // Kept open by the database for as long as it runs.
        std::mem::forget(
            block_on(db.subscribe(&db.prepare_query(&titles).unwrap(), Default::default()))
                .unwrap(),
        );
        tick();
        (client, db, link)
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

    /// Device `i` goes offline: its link is dropped, and nothing the
    /// server sends meanwhile reaches it.
    fn offline(&self, i: usize) {
        let device = &self.devices[i];
        if let Some(old) = device.link.borrow_mut().take() {
            device.db.detach_connection(&old);
        }
    }

    /// Device `i` comes back online over a fresh link (the resume path).
    fn online(&self, i: usize) {
        let device = &self.devices[i];
        let fresh = link(&self.server, &device.db, author(i), &device.role);
        *device.link.borrow_mut() = Some(fresh);
    }

    fn sync_all(&self) {
        self.sync(&[0, 1, 2]);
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

    fn insert(&self, i: usize, body: &str) -> RowUuid {
        block_on(self.devices[i].db.insert(
            "docs",
            BTreeMap::from([
                ("projectId".to_owned(), Value::Uuid(self.space)),
                ("title".to_owned(), text("t")),
                ("role".to_owned(), text("editor")),
                ("body".to_owned(), text(body)),
            ]),
            Default::default(),
        ))
        .unwrap()
        .row_uuid()
    }

    fn write(&self, i: usize, row: RowUuid, column: &str, value: &str) {
        block_on(self.devices[i].db.update(
            "docs",
            row,
            BTreeMap::from([(column.to_owned(), text(value))]),
            Default::default(),
        ))
        .unwrap();
    }

    /// Devices 0 and 1 edit `row`'s body offline over the same value; 1's
    /// lands second and is marked. Nobody resolves yet.
    fn concurrent(&self, row: RowUuid, left: &str, right: &str) {
        self.write(0, row, "body", left);
        self.write(1, row, "body", right);
        self.sync(&[0]);
        self.sync(&[1]);
        self.sync_all();
    }

    /// What device `i` reads for `row`'s body, one-shot and local.
    fn read(&self, i: usize, row: RowUuid) -> Option<String> {
        let db = &self.devices[i].db;
        let rows = block_on(db.all(
            &db.prepare_query(&Query::from("docs")).unwrap(),
            ReadOpts::for_read_tier(ReadTier::LocalOnly),
        ))
        .unwrap();
        let row = rows.iter().find(|r| r.row_uuid() == row)?;
        match row.cell("body") {
            Some(Value::String(text)) => Some(text),
            other => panic!("not text: {other:?}"),
        }
    }

    /// The authority's merge rows of `role`, by `at`.
    fn rows(&self, role: &str) -> Vec<jazz::db::CurrentRow> {
        let query = self
            .server
            .prepare_query(&Query::from(MERGE_RESOLUTIONS))
            .unwrap();
        let mut rows: Vec<_> = block_on(self.server.all(&query, ReadOpts::default()))
            .unwrap()
            .into_iter()
            .filter(|row| row.cell("role") == Some(text(role)))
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

    fn live_updates(&self, i: usize) {
        if let Some(live) = &self.devices[i].live {
            while live.borrow_mut().try_next_event().is_some() {}
        }
    }
}

fn kind(row: &jazz::db::CurrentRow) -> Option<String> {
    match row.cell("kind") {
        Some(Value::String(kind)) => Some(kind),
        Some(Value::Nullable(Some(inner))) => match *inner {
            Value::String(kind) => Some(kind),
            _ => None,
        },
        _ => None,
    }
}

// ---- triggers ----

/// Contract: one-shot reads derive the merge and never resolve it, however
/// long the mark stays unresolved and however often they read it.
#[test]
fn one_shot_reads_never_resolve() {
    let net = Net::new(false);
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    assert_eq!(net.rows("mark").len(), 1);
    for _ in 0..3 {
        for i in 0..3 {
            assert_eq!(net.read(i, row).as_deref(), Some("a B C"));
        }
        net.advance(RESOLUTION_DELAY + RESOLUTION_JITTER + Duration::from_secs(60));
        // Device 2 never wrote the row: only its one-shot reads saw it.
        net.settle(&[2]);
    }
    assert!(net.rows("resolution").is_empty());
    let metrics = net.metrics(2);
    assert_eq!(metrics.unresolved, 1, "known unresolved: {metrics:?}");
    assert_eq!(metrics.in_flight, 0);
}

/// Contract: the writer resolves its own marked write as soon as its write
/// settles, before any live reader's delay runs out: the fallback never
/// fires, and readers adopt the writer's resolution with no emission.
#[test]
fn the_writer_resolves_first() {
    let net = Net::new(true);
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    for i in 0..3 {
        net.live_updates(i);
    }
    net.settle(&[0, 1, 2]);
    let resolutions = net.rows("resolution");
    assert_eq!(resolutions.len(), 1, "resolved at once");
    assert_eq!(kind(&resolutions[0]).as_deref(), Some("merged"));
    assert_eq!(net.metrics(1).resolved_by_writer, 1, "{:?}", net.metrics(1));
    // The delay passes: nobody else resolves.
    net.advance(RESOLUTION_DELAY + RESOLUTION_JITTER + Duration::from_millis(1));
    net.settle(&[0, 1, 2]);
    assert_eq!(net.rows("resolution").len(), 1);
    for i in 0..3 {
        let metrics = net.metrics(i);
        assert_eq!(metrics.resolved_by_fallback, 0, "device {i}: {metrics:?}");
        assert_eq!(metrics.unresolved, 0, "device {i}: {metrics:?}");
        assert_eq!(net.read(i, row).as_deref(), Some("a B C"));
    }
}

/// Contract: when the writer does not resolve, another editor holding the
/// row in a live query resolves after 2 s plus at most 2 s, never before 2 s.
#[test]
fn the_fallback_fires_after_the_delay() {
    let net = Net::with(true, "editor");
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    // The writers never run a resolve pass; device 2's live read saw the
    // mark at this clock.
    net.settle(&[2]);
    assert!(net.rows("resolution").is_empty());
    net.advance(RESOLUTION_DELAY - Duration::from_millis(1));
    net.settle(&[2]);
    assert!(net.rows("resolution").is_empty(), "not before the delay");
    net.advance(RESOLUTION_JITTER + Duration::from_millis(2));
    net.settle(&[2]);
    assert_eq!(net.rows("resolution").len(), 1, "after delay and jitter");
    let metrics = net.metrics(2);
    assert_eq!(metrics.resolved_by_fallback, 1, "{metrics:?}");
    assert_eq!(metrics.resolved_by_writer, 0);
}

/// Contract: a resolution that is lost with the device that made it is not
/// told as a write that waits, and costs nothing: another device makes the
/// same merge.
///
/// ```text
/// writer ──resolution──✗ (never comes back)
/// editor ──after the delay──► resolution, "a B C"
/// ```
#[test]
fn a_resolution_lost_with_its_device_is_made_again_by_another() {
    let net = Net::with(true, "editor");
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    net.settle(&[2]);
    net.resolve(&[1]);
    let writer = &net.devices[1].db;
    assert_eq!(writer.pending_upload_count(), 1, "its resolution waits");
    assert_eq!(writer.upload_status().pending, 0);
    assert!(net.rows("resolution").is_empty(), "it never went up");
    net.offline(1);

    net.advance(RESOLUTION_DELAY + RESOLUTION_JITTER);
    net.settle(&[2]);
    let resolutions = net.rows("resolution");
    assert_eq!(resolutions.len(), 1);
    assert_eq!(kind(&resolutions[0]).as_deref(), Some("merged"));
    for i in [0, 2] {
        assert_eq!(net.read(i, row).as_deref(), Some("a B C"));
    }
}

/// Contract: a client writing the row (here only its plaintext title)
/// resolves the row's unresolved marks at once, in commits of their own.
#[test]
fn an_explicit_write_resolves() {
    let net = Net::new(false);
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    net.read(0, row);
    net.settle(&[0]);
    assert!(net.rows("resolution").is_empty());
    net.write(0, row, "title", "renamed");
    net.settle(&[0]);
    assert_eq!(net.rows("resolution").len(), 1);
    assert_eq!(net.metrics(0).resolved_by_write, 1, "{:?}", net.metrics(0));
    for i in 0..3 {
        assert_eq!(net.read(i, row).as_deref(), Some("a B C"));
    }
}

/// Contract: a resolution is sealed only under a key a write of its row
/// would be given at once. While the space needs rotation (a member was
/// removed and may hold the current version), a write waits for a newer
/// version or is granted the held one only after the device document is
/// read (§6.4); the resolver does neither, so it does not resolve. Readers
/// still derive the merge.
///
/// ```text
/// alice-0, alice-1: concurrent edits ──► one mark
/// alice-2 (editor, live): the space now needs rotation
/// the delay passes; alice-2's resolve pass ──► no resolution, still derived
/// ```
#[test]
fn a_space_that_needs_rotation_is_not_resolved() {
    let net = Net::with(true, "editor");
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    net.settle(&[2]);
    let address = common::address(&net.devices[2].db, net.space);
    net.devices[2]
        .client
        .mark_rotation_pending_for_test(&address);
    net.advance(RESOLUTION_DELAY + RESOLUTION_JITTER + Duration::from_millis(2));
    net.settle(&[2]);
    assert!(
        net.rows("resolution").is_empty(),
        "sealed under the held key"
    );
    assert_eq!(net.read(2, row).as_deref(), Some("a B C"));
    assert_eq!(net.metrics(2).in_flight, 0, "{:?}", net.metrics(2));
}

// ---- permissions ----

/// Contract: a read-only member derives every merge but never stores a
/// resolution. It may not tell from its replica (claims live at the
/// authority), so its first attempt is refused `authorization-denied`, and
/// it never tries that row again in this session.
#[test]
fn a_read_only_member_derives_but_never_resolves() {
    let net = Net::new(true);
    let told: Rc<RefCell<Vec<Report>>> = Rc::default();
    let sink = told.clone();
    net.devices[2]
        .client
        .on_report(move |report| sink.borrow_mut().push(report.clone()));
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    net.settle(&[2]);
    net.advance(RESOLUTION_DELAY + RESOLUTION_JITTER);
    net.settle(&[2]);
    assert!(net.rows("resolution").is_empty());
    assert_eq!(net.read(2, row).as_deref(), Some("a B C"));
    assert_eq!(net.metrics(2).refused, 1, "{:?}", net.metrics(2));
    // A second mark of the same row: derived, not even tried.
    net.concurrent(row, "x a B C", "a B C y");
    net.settle(&[2]);
    net.advance(RESOLUTION_DELAY + RESOLUTION_JITTER);
    net.settle(&[2]);
    assert!(net.rows("resolution").is_empty());
    assert_eq!(net.read(2, row).as_deref(), Some("x a B C y"));
    let metrics = net.metrics(2);
    assert_eq!((metrics.refused, metrics.in_flight), (1, 0), "{metrics:?}");
    // Handled, never reported: no `merge-resolution-refused`.
    net.devices[2].client.flush_reports();
    assert!(
        !told
            .borrow()
            .iter()
            .any(|r| matches!(r, Report::MergeResolutionRefused { .. })),
        "{:?}",
        told.borrow()
    );
}

// ---- unreadable ----

/// Contract: a marked write whose `sent` does not decrypt is resolved
/// `unreadable` (no value), and a later mark of the cell resolves `merged`
/// over it: it blocks nothing.
#[test]
fn an_unreadable_sent_resolves_unreadable_and_blocks_nothing() {
    let net = Net::new(false);
    let row = net.insert(0, "one two");
    net.sync_all();
    // A keyless writer, offline over the same value as device 0, stores
    // bytes no key opens; it lands second and is marked.
    let keyless = block_on(Db::open(DbConfig::new(
        schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([9; 16]),
            author: author(9),
        },
    )))
    .unwrap();
    let _link = link(&net.server, &keyless, author(9), "editor");
    let _docs = block_on(keyless.subscribe(
        &keyless.prepare_query(&Query::from("docs")).unwrap(),
        Default::default(),
    ))
    .unwrap();
    for _ in 0..12 {
        block_on(keyless.tick()).unwrap();
        block_on(net.server.tick()).unwrap();
    }
    net.write(0, row, "body", "one two three");
    net.sync(&[0]);
    block_on(keyless.update(
        "docs",
        row,
        BTreeMap::from([(
            "body".to_owned(),
            Value::Bytes(b"garbage that is no cell record of this column at all".to_vec()),
        )]),
        Default::default(),
    ))
    .unwrap();
    for _ in 0..12 {
        block_on(keyless.tick()).unwrap();
        block_on(net.server.tick()).unwrap();
    }
    net.sync_all();
    assert_eq!(net.rows("mark").len(), 1, "the keyless write is marked");
    net.settle(&[0]);
    net.advance(RESOLUTION_DELAY + RESOLUTION_JITTER);
    net.settle(&[0]);
    let resolutions = net.rows("resolution");
    assert_eq!(resolutions.len(), 1);
    assert_eq!(kind(&resolutions[0]).as_deref(), Some("unreadable"));
    assert_eq!(
        resolutions[0].cell("value"),
        Some(Value::Nullable(None)),
        "no value"
    );
    // Later writes merge over it as an absent held and resolve `merged`.
    net.concurrent(row, "left", "right");
    net.settle(&[0, 1]);
    let resolutions = net.rows("resolution");
    assert_eq!(resolutions.len(), 2, "the later mark resolves too");
    assert_eq!(kind(&resolutions[1]).as_deref(), Some("merged"));
    assert_eq!(net.read(2, row), net.read(0, row));
}

// ---- concurrency ----

/// Contract: three resolvers race over the same two marks of one cell;
/// each mark is resolved exactly once, the others adopt it
/// (`already-resolved`), and every reader shows the stored resolutions.
#[test]
fn concurrent_resolvers_resolve_each_mark_exactly_once() {
    let net = Net::new(true);
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    net.concurrent(row, "x a B C", "a B C y");
    assert_eq!(net.rows("mark").len(), 2);
    // Everybody's delay passes before anybody syncs again.
    net.advance(RESOLUTION_DELAY + RESOLUTION_JITTER);
    net.resolve(&[0, 1, 2]);
    net.sync_all();
    net.settle(&[0, 1, 2]);
    let resolutions = net.rows("resolution");
    assert_eq!(resolutions.len(), 2, "one per mark");
    let (mut accepted, mut adopted) = (0, 0);
    for i in 0..3 {
        let metrics = net.metrics(i);
        accepted +=
            metrics.resolved_by_writer + metrics.resolved_by_write + metrics.resolved_by_fallback;
        adopted += metrics.adopted;
        assert_eq!(metrics.in_flight, 0, "device {i}: {metrics:?}");
        assert_eq!(net.read(i, row).as_deref(), Some("x a B C y"));
    }
    assert_eq!(accepted, 2);
    // Every other attempt of the editors lost a race and adopted the stored
    // one; the reader (device 2) was refused once, for the row.
    for i in 0..2 {
        assert_eq!(
            net.metrics(i).refused,
            0,
            "device {i}: {:?}",
            net.metrics(i)
        );
    }
    assert!(net.metrics(2).refused <= 1, "{:?}", net.metrics(2));
    assert!(adopted <= 4, "{adopted}: at most the two losers per mark");
}

// ---- transactions ----

/// Contract: a resolution never joins an application transaction. A
/// client writing the row inside an open transaction resolves the row's
/// mark in a commit of its own; the transaction commits on its own (R20
/// would refuse a bundle `malformed`) and is accepted.
#[test]
fn no_resolution_joins_an_app_transaction() {
    let net = Net::new(false);
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    net.read(0, row);
    let db = &net.devices[0].db;
    let tx = block_on(db.mergeable_tx()).unwrap();
    block_on(tx.update(
        "docs",
        row,
        BTreeMap::from([("title".to_owned(), text("in a transaction"))]),
        Default::default(),
    ))
    .unwrap();
    // The resolver runs while the transaction is open.
    net.resolve(&[0]);
    let receipt = block_on(tx.commit()).unwrap();
    net.settle(&[0]);
    assert_eq!(net.rows("resolution").len(), 1);
    block_on(db.wait_for_transaction(receipt.0, jazz::tx::DurabilityTier::Global))
        .expect("the app's transaction is accepted on its own");
    let title = block_on(net.server.all(
        &net.server.prepare_query(&Query::from("docs")).unwrap(),
        ReadOpts::default(),
    ))
    .unwrap()
    .into_iter()
    .find(|r| r.row_uuid() == row)
    .unwrap()
    .cell("title");
    assert_eq!(title, Some(text("in a transaction")));
}

/// Contract: nothing the resolver does reaches the app as a rejection or
/// a report, except refusals it does not retry.
#[test]
fn handled_refusals_are_not_reported() {
    let net = Net::new(true);
    let told: Rc<RefCell<Vec<Report>>> = Rc::default();
    let sink = told.clone();
    net.devices[2]
        .client
        .on_report(move |report| sink.borrow_mut().push(report.clone()));
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    net.advance(RESOLUTION_DELAY + RESOLUTION_JITTER);
    net.resolve(&[0, 1, 2]);
    net.settle(&[0, 1, 2]);
    net.devices[2].client.flush_reports();
    assert!(
        !told
            .borrow()
            .iter()
            .any(|r| matches!(r, Report::MergeResolutionRefused { .. })),
        "{:?}",
        told.borrow()
    );
    block_on(
        net.devices[2]
            .db
            .wait_for_sync(jazz::tx::DurabilityTier::Global, None),
    )
    .expect("no rejection of the app's");
}

/// Contract: a one-shot read never makes a mark due, with or without a
/// live query of the same query open beside it: only the live query does,
/// and only after its delay.
#[test]
fn a_one_shot_read_beside_a_live_query_of_it_resolves_no_sooner() {
    let net = Net::with(false, "editor");
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    // No live query of `body` on device 2: one-shot reads alone.
    for _ in 0..3 {
        assert_eq!(net.read(2, row).as_deref(), Some("a B C"));
        net.settle(&[2]);
    }
    net.advance(RESOLUTION_DELAY + RESOLUTION_JITTER + Duration::from_secs(1));
    net.settle(&[2]);
    assert!(net.rows("resolution").is_empty());
    // The same query, live, beside the one-shot reads.
    let db = &net.devices[2].db;
    let _live = block_on(db.subscribe(
        &db.prepare_query(&Query::from("docs")).unwrap(),
        Default::default(),
    ))
    .unwrap();
    net.sync_all();
    for _ in 0..3 {
        assert_eq!(net.read(2, row).as_deref(), Some("a B C"));
        net.settle(&[2]);
    }
    net.advance(RESOLUTION_DELAY - Duration::from_millis(1));
    net.read(2, row);
    net.settle(&[2]);
    assert!(
        net.rows("resolution").is_empty(),
        "not before the live delay"
    );
    net.advance(RESOLUTION_JITTER + Duration::from_millis(2));
    net.settle(&[2]);
    assert_eq!(net.rows("resolution").len(), 1);
    assert_eq!(net.metrics(2).resolved_by_fallback, 1);
}

/// Contract: a refused resolution never reaches the app. The app's
/// `wait_for_sync` and `wait_for_pending_writes` neither wait for the
/// runtime's resolution commits nor report their refusal, even between the
/// refusal arriving and the resolver's next pass. A host's mutation-error
/// channel (upstream rejections), the refusals kept for it, and the upload
/// status's refusal count never hear of it (#review-loop's probes). Core
/// tells a resolution commit from its stored ops, so this holds after a
/// restart too.
#[test]
fn a_refused_resolution_never_reaches_the_app() {
    use futures::FutureExt;
    let net = Net::new(true);
    // As every binding host does.
    net.devices[2].db.track_upstream_rejections();
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    net.settle(&[2]);
    net.advance(RESOLUTION_DELAY + RESOLUTION_JITTER);
    // Device 2 (reader) sends its resolution; the refusal arrives on sync.
    net.resolve(&[2]);
    assert_eq!(net.metrics(2).in_flight, 1, "{:?}", net.metrics(2));
    let db = &net.devices[2].db;
    // While in flight: the app's waits, even for the authority, do not
    // wait on it.
    for tier in [
        jazz::tx::DurabilityTier::Local,
        jazz::tx::DurabilityTier::Global,
    ] {
        let waited = db.wait_for_pending_writes(tier).now_or_never();
        assert!(
            matches!(waited, Some(Ok(()))),
            "{tier:?}: the app waits on the runtime's resolution: {waited:?}"
        );
        let synced = db.wait_for_sync(tier, None).now_or_never();
        assert!(matches!(synced, Some(Ok(()))), "{tier:?}: {synced:?}");
    }
    net.sync_all();
    // Refused, before the resolver's next pass: still not the app's.
    block_on(db.wait_for_sync(jazz::tx::DurabilityTier::Global, None))
        .expect("the app saw no refusal");
    block_on(db.wait_for_pending_writes(jazz::tx::DurabilityTier::Global))
        .expect("the app waits on none of the runtime's commits");
    net.resolve(&[2]);
    assert_eq!(net.metrics(2).refused, 1, "{:?}", net.metrics(2));
    let db = &net.devices[2].db;
    let rejections = db.take_upstream_rejections();
    assert!(
        rejections.is_empty(),
        "the host's mutation-error listener would hear it: {rejections:?}"
    );
    let kept = block_on(db.rejected_transactions()).unwrap();
    assert!(kept.is_empty(), "kept for redelivery after a restart");
    let status = db.upload_status();
    assert_eq!(
        (status.rejected, status.last_rejection.is_none()),
        (0, true),
        "counted as the app's refused upload"
    );
}

// ---- serializable transactions ----

/// `row`'s body as a read in the open transaction `open` of `db` shows it,
/// locally (the transaction's first read pins its snapshot).
fn tx_body(db: &Db, open: OpenTransactionId, row: RowUuid) -> Result<Option<String>, Error> {
    let rows = block_on(db.tx_ref(open).all_prepared_at(
        &db.prepare_query(&Query::from("docs")).unwrap(),
        false,
        None,
        ReadTier::LocalOnly,
    ))?;
    let Some(row) = rows.iter().find(|r| r.row_uuid() == row) else {
        return Ok(None);
    };
    Ok(match row.cell("body") {
        Some(Value::String(text)) => Some(text),
        other => panic!("not text: {other:?}"),
    })
}

/// Contract: a resolution adds no version, so one accepted between a
/// serializable transaction's read of the row and its commit causes no
/// `SerializationConflict` (protocol §5.7 "Serializable transactions",
/// SPEC 3 §3.7 `RowRead`), just as a plaintext merged value is fixed when
/// it is accepted. The transaction's edit of the body, built on the merge
/// it read, commits over the pending mark without a new mark: it saw every
/// version of the row, so it never reaches the merge path.
///
/// ```text
/// alice-0 ──begin serializable──read "a B C"─────────────edit, commit──► accepted
/// alice-1 (wrote the marked edit) ──resolve──► authority ─┘ (no version)
/// ```
#[test]
fn a_resolution_between_a_serializable_read_and_its_commit_is_no_conflict() {
    let net = Net::new(false);
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    assert_eq!(net.rows("mark").len(), 1);
    let db = &net.devices[0].db;
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    assert_eq!(
        tx_body(db, open, row).unwrap().as_deref(),
        Some("a B C"),
        "the transaction reads the merge"
    );
    // The marked write's writer resolves; device 0 receives the resolution.
    net.settle(&[1]);
    assert_eq!(net.rows("resolution").len(), 1, "resolved mid-transaction");
    block_on(db.tx_ref(open).update(
        "docs",
        row,
        BTreeMap::from([("body".to_owned(), text("a B C d"))]),
        Default::default(),
    ))
    .unwrap();
    let receipt = block_on(db.commit_serializable_handle(open)).unwrap();
    net.sync_all();
    block_on(db.wait_for_transaction(receipt.0, DurabilityTier::Global))
        .expect("no serialization conflict");
    assert_eq!(
        net.rows("mark").len(),
        1,
        "a serializable write marks nothing"
    );
    for i in 0..3 {
        assert_eq!(net.read(i, row).as_deref(), Some("a B C d"), "device {i}");
    }
}

/// Contract: no resolution joins a serializable application transaction.
/// A client writing the row inside one runs its resolve pass while the
/// transaction is open: the row's mark resolves in a commit of its own
/// (R20 would refuse a bundle `malformed`), the transaction commits on its
/// own and is accepted, and neither creates a mark.
#[test]
fn no_resolution_joins_a_serializable_transaction() {
    let net = Net::new(false);
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    let db = &net.devices[0].db;
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    assert_eq!(tx_body(db, open, row).unwrap().as_deref(), Some("a B C"));
    block_on(db.tx_ref(open).update(
        "docs",
        row,
        BTreeMap::from([("title".to_owned(), text("in a transaction"))]),
        Default::default(),
    ))
    .unwrap();
    // The resolver runs, and its commit settles, while the transaction is
    // open.
    net.settle(&[0]);
    assert_eq!(net.rows("resolution").len(), 1, "resolved on its own");
    let receipt = block_on(db.commit_serializable_handle(open)).unwrap();
    net.settle(&[0]);
    block_on(db.wait_for_transaction(receipt.0, DurabilityTier::Global))
        .expect("the app's transaction is accepted on its own");
    assert_eq!(net.rows("resolution").len(), 1);
    assert_eq!(net.rows("mark").len(), 1);
    let title = block_on(net.server.all(
        &net.server.prepare_query(&Query::from("docs")).unwrap(),
        ReadOpts::default(),
    ))
    .unwrap()
    .into_iter()
    .find(|r| r.row_uuid() == row)
    .unwrap()
    .cell("title");
    assert_eq!(title, Some(text("in a transaction")));
}

/// Contract: derivation inside a serializable transaction uses the marks,
/// resolutions and inputs visible at its snapshot, so a resolution that
/// arrives later does not change what the transaction reads (SPEC 3
/// `INV-TX-14`). The resolution here is a wrong one (the stored
/// resolution wins, §5.7), so a read that took it would show it: outside
/// the transaction the device reads the stored value at once, inside it
/// still reads the merge it derived at its snapshot.
///
/// ```text
/// alice-0 ──begin──read "a B C"──────────────────read "a B C"──► stable
/// alice-1 (tampering) ──resolve "a B C!"──► authority ──► alice-0
///                                                 └── outside: "a B C!"
/// ```
#[test]
fn a_resolution_arriving_mid_transaction_leaves_its_reads_stable() {
    let net = Net::new(false);
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    net.devices[1].client.tamper_resolutions_for_test(true);
    let db = &net.devices[0].db;
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    assert_eq!(tx_body(db, open, row).unwrap().as_deref(), Some("a B C"));
    net.settle(&[1]);
    assert_eq!(net.rows("resolution").len(), 1);
    assert_eq!(
        net.read(0, row).as_deref(),
        Some("a B C!"),
        "outside the transaction the stored resolution wins"
    );
    assert_eq!(
        tx_body(db, open, row).unwrap().as_deref(),
        Some("a B C"),
        "the transaction reads its snapshot's derivation"
    );
    db.abandon_transaction_handle(open).unwrap();
}

/// Contract: a transaction whose snapshot predates a mark's resolution,
/// and that first reads the row only after the resolution arrived, derives
/// the mark as its snapshot shows it, and never offers the mark (resolved
/// since) to its resolver. Alice-2 holds the inputs; it pins its snapshot
/// by reading another table first.
///
/// ```text
/// alice-2 ──begin──read projects (pins)──────────────read docs: "a B C"
/// alice-1 (tampering) ──resolve "a B C!"──► authority ──► alice-2
///                                           alice-2's resolver: no candidate
/// ```
#[test]
fn a_mark_resolved_after_the_snapshot_is_not_offered_for_resolving() {
    let net = Net::with(false, "editor");
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    net.devices[1].client.tamper_resolutions_for_test(true);
    let db = &net.devices[2].db;
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    block_on(db.tx_ref(open).all_prepared_at(
        &db.prepare_query(&Query::from("projects")).unwrap(),
        false,
        None,
        ReadTier::LocalOnly,
    ))
    .unwrap();
    net.settle(&[1]);
    assert_eq!(net.rows("resolution").len(), 1);
    assert_eq!(
        tx_body(db, open, row).unwrap().as_deref(),
        Some("a B C"),
        "the transaction derives the mark at its snapshot"
    );
    let metrics = net.metrics(2);
    assert_eq!(metrics.unresolved, 0, "offered for resolving: {metrics:?}");
    db.abandon_transaction_handle(open).unwrap();
}

/// Contract: a resolution that lands after a serializable transaction's
/// snapshot gives a cell the transaction could not derive its value. A
/// device that holds the merged row and its mark but not the inputs fails
/// the transaction's strict read `merge-pending`; once the writer's
/// resolution arrives, the same read in the same transaction returns the
/// resolution's value. A mark at or before the cut has one effective value
/// whenever its resolution arrives (protocol §5.7 "Branches"), and the
/// transaction showed no value before, so its reads stay stable (SPEC 3
/// `INV-TX-14`).
///
/// ```text
/// late device: begin serializable ── read ──✗ merge-pending
/// alice-1 (the marked writer) ──resolution──► authority ──► late device
/// late device: same transaction ── read ──► "a B C"
/// ```
#[test]
fn a_resolution_after_the_snapshot_gives_a_transaction_the_value_it_could_not_derive() {
    let net = Net::new(false);
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    let (_client, db, _link) = net.late_device(9);
    let tick = || {
        for _ in 0..12 {
            block_on(db.tick()).unwrap();
            net.sync_all();
        }
        block_on(db.tick()).unwrap();
    };
    let query = db.prepare_query(&Query::from("docs")).unwrap();
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    let read = || {
        block_on(
            db.tx_ref(open)
                .all_prepared_at(&query, false, None, ReadTier::LocalOnly),
        )
    };
    let error = read().expect_err("the inputs are not held");
    assert_eq!(
        error.reason.map(|r| r.as_str()),
        Some("merge-pending"),
        "{error:?}"
    );
    // The marked write's writer resolves; the resolution reaches the device.
    net.settle(&[1]);
    assert_eq!(net.rows("resolution").len(), 1);
    tick();
    let rows = read().expect("the resolution gives the cell its value");
    let found = rows.iter().find(|r| r.row_uuid() == row).expect("the row");
    assert_eq!(found.cell("body"), Some(text("a B C")));
    db.abandon_transaction_handle(open).unwrap();
}

/// Contract: a mark resolved after a serializable transaction's snapshot
/// counts as resolved when the marks below it are looked up, so a device
/// that cannot derive it (a mark below it is not held) reads its
/// resolution, as it would a mark resolved before the snapshot. A read
/// that cannot derive a mark takes its stored resolution, wherever its cut
/// lies (protocol §5.7).
///
/// The late device joins after the first merge (mark M1, whose inputs it
/// never holds) and holds every version after it, so it holds the inputs
/// of the second merge (M2), whose base is M1's effective value. M1 is
/// never resolved (its resolution's upload is spoiled, so the authority
/// refuses it); M2's resolution lands
/// after the device's snapshot. On the root table: a read through a
/// branch view never carries a cut (it reads its branches current, and a
/// serializable transaction refuses views), so the draft-only reader of
/// `text_merge_branches.rs` cannot reach this.
///
/// ```text
/// alice-0, alice-1 ──concurrent──► M1 (never resolved)
/// late device joins: holds M1's row, not its inputs
/// alice-0, alice-1 ──concurrent──► M2 (base: M1's effective value)
/// late device: begin, pin (another table)
/// alice-1 ──resolve M2──► authority ──► late device
/// late device: same transaction ── read ──► M2's resolution
/// ```
#[test]
fn a_mark_resolved_after_the_snapshot_needs_no_mark_below_it() {
    let net = Net::new(false);
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    let m1 = match net.rows("mark")[0].cell("at") {
        Some(Value::I64(at)) => at,
        other => panic!("at {other:?}"),
    };
    HELD_BACK.set(Some(m1));
    let (_client, db, _link) = net.late_device(9);
    let tick = || {
        for _ in 0..12 {
            block_on(db.tick()).unwrap();
            block_on(net.server.tick()).unwrap();
        }
        block_on(db.tick()).unwrap();
    };
    // The second merge, over the first's effective value; the late device
    // receives each version.
    net.write(0, row, "body", "x a B C");
    net.write(1, row, "body", "a B C y");
    net.sync(&[0]);
    tick();
    net.sync(&[1]);
    tick();
    net.sync_all();
    tick();
    assert_eq!(net.rows("mark").len(), 2);
    let merged = "x a B C y";
    assert_eq!(net.read(0, row).as_deref(), Some(merged));

    let query = db.prepare_query(&Query::from("docs")).unwrap();
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    // The snapshot, pinned by a read of another table.
    block_on(db.tx_ref(open).all_prepared_at(
        &db.prepare_query(&Query::from("projects")).unwrap(),
        false,
        None,
        ReadTier::LocalOnly,
    ))
    .unwrap();
    let read = || {
        block_on(
            db.tx_ref(open)
                .all_prepared_at(&query, false, None, ReadTier::LocalOnly),
        )
    };
    // No read of the doc before the resolution lands: a transaction's read
    // asks for missing inputs (M1's), which would make M1 derivable.
    net.settle(&[1]);
    let resolutions = net.rows("resolution");
    assert_eq!(resolutions.len(), 1, "M2's alone");
    assert_ne!(resolutions[0].cell("at"), Some(Value::I64(m1)));
    tick();
    let rows = read().expect("M2's resolution gives the cell its value");
    let found = rows.iter().find(|r| r.row_uuid() == row).expect("the row");
    assert_eq!(found.cell("body"), Some(text(merged)));
    db.abandon_transaction_handle(open).unwrap();
}

/// Contract: a `LocalOnly` read in a serializable transaction asks the
/// authority for nothing, not even a mark's missing inputs (protocol
/// §4.6): over a cell whose inputs the device does not hold, it fails
/// `merge-pending` and sends no `FetchMergeInputs`.
///
/// ```text
/// late device (holds the row and its mark, not the inputs):
///   begin serializable ── LocalOnly read ──✗ merge-pending
///   link upstream: no FetchMergeInputs
/// ```
#[test]
fn a_local_only_transaction_read_fetches_no_merge_inputs() {
    let net = Net::new(false);
    let row = net.insert(0, "a b c");
    net.sync_all();
    net.concurrent(row, "a B c", "a b C");
    let sent = Rc::new(RefCell::new(Vec::new()));
    let (_client, db, _link) = net.late_device_logged(9, Some(Rc::clone(&sent)));
    let fetches = || {
        sent.borrow()
            .iter()
            .filter(|m| matches!(m, SyncMessage::FetchMergeInputs { .. }))
            .count()
    };
    assert_eq!(fetches(), 0, "joining asked for no inputs");
    let open = OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    let error = block_on(db.tx_ref(open).all_prepared_at(
        &db.prepare_query(&Query::from("docs")).unwrap(),
        false,
        None,
        ReadTier::LocalOnly,
    ))
    .expect_err("the inputs are not held");
    assert_eq!(
        error.reason.map(|r| r.as_str()),
        Some("merge-pending"),
        "{error:?}"
    );
    db.abandon_transaction_handle(open).unwrap();
    for _ in 0..3 {
        block_on(db.tick()).unwrap();
    }
    assert_eq!(fetches(), 0, "a LocalOnly read asks for nothing");
}

// ---- resolutions past the inline limit, and ones that do not open ----

/// A body of three edit sites `a`, `b` and `c` far apart, about 85 KB:
/// sealed, it is past the 64 KiB inline limit of a bytes cell, so a
/// resolution of it is stored chunked.
fn large(a: &str, b: &str, c: &str) -> String {
    let filler = |from: usize| {
        (from..from + 7_000)
            .map(|n| format!("w{n}"))
            .collect::<Vec<_>>()
            .join(" ")
    };
    format!("{a}\n{}\n{b}\n{}\n{c}\n", filler(0), filler(7_000))
}

/// The shape of the load bench's corruption, without its timing: devices 0
/// and 1 edit concurrently (device 1's write is marked, and resolved by its
/// writer) while device 2 is offline; device 2 edits the value it shows and
/// comes back. Its write's mark has device 1's resolved mark as its `held`
/// input, whose inputs device 2 never held and never derived.
fn offline_third_editor(net: &Net, corrupt: bool) -> RowUuid {
    let row = net.insert(0, &large("a", "b", "c"));
    net.sync_all();
    net.offline(2);
    net.devices[1].client.corrupt_resolutions_for_test(corrupt);
    net.write(0, row, "body", &large("A", "b", "c"));
    net.write(1, row, "body", &large("a", "B", "c"));
    net.sync(&[0]);
    net.sync(&[1]);
    for _ in 0..4 {
        net.resolve(&[0, 1]);
        net.sync(&[0, 1]);
    }
    net.devices[1].client.corrupt_resolutions_for_test(false);
    assert_eq!(net.rows("mark").len(), 1);
    assert_eq!(net.rows("resolution").len(), 1, "the writer resolved");
    // Device 2 edits what it shows: the inserted value.
    block_on(net.devices[2].db.update_with_large_value_mutations(
        "docs",
        row,
        BTreeMap::new(),
        vec![jazz::db::LargeValueUpdate::TextEdit {
            column: "body".to_owned(),
            text: large("a", "b", "C"),
            edited_from: large("a", "b", "c"),
        }],
        Default::default(),
    ))
    .unwrap();
    net.online(2);
    row
}

/// Regression (the load bench's corruption, seed 99 at 100 KB): a stored
/// resolution past the 64 KiB inline limit reached readers as empty bytes,
/// which do not decrypt. A device that had not derived the mark itself
/// then took it as an unreadable `held`, so its own concurrent write stood
/// as sent and dropped the other writers' edits for everyone. Every
/// device must end with all three edits, and no resolution may differ
/// from its derivation or fail to open.
#[test]
fn a_resolution_past_the_inline_limit_is_read_whole() {
    let net = Net::with(true, "editor");
    let row = offline_third_editor(&net, false);
    net.settle(&[0, 1, 2]);
    net.sync_all();
    // Device 2's editor types on at the end of what it shows: a value
    // that lost the other writers' edits would take the fast path and
    // lose them for everyone.
    let shown = net.read(2, row).expect("device 2 shows the doc");
    block_on(net.devices[2].db.update_with_large_value_mutations(
        "docs",
        row,
        BTreeMap::new(),
        vec![jazz::db::LargeValueUpdate::TextEdit {
            column: "body".to_owned(),
            text: format!("{shown}D\n"),
            edited_from: shown,
        }],
        Default::default(),
    ))
    .unwrap();
    net.settle(&[0, 1, 2]);
    net.sync_all();
    let merged = format!("{}D\n", large("A", "B", "C"));
    let lost: Vec<usize> = (0..3)
        .filter(|&i| net.read(i, row).as_deref() != Some(merged.as_str()))
        .collect();
    assert!(lost.is_empty(), "devices {lost:?} lost edits");
    let resolutions = net.rows("resolution");
    assert_eq!(
        resolutions.len(),
        2,
        "device 2's second write took the fast path"
    );
    for resolution in &resolutions {
        let stored = match resolution.cell("value") {
            Some(Value::Bytes(bytes)) => bytes.len(),
            Some(Value::Nullable(Some(inner))) => match *inner {
                Value::Bytes(bytes) => bytes.len(),
                other => panic!("value {other:?}"),
            },
            other => panic!("value {other:?}"),
        };
        assert!(stored > 64 * 1024, "stored chunked: {stored} bytes");
    }
    for (i, device) in net.devices.iter().enumerate() {
        let reports = device.client.take_reports();
        assert!(
            !reports.iter().any(|r| matches!(
                r,
                Report::MergeMismatch { .. } | Report::MergeResolutionUnreadable { .. }
            )),
            "device {i}: {reports:?}"
        );
    }
}

/// Contract (protocol §5.7, "The stored resolution wins"): a stored
/// resolution that does not decrypt never makes its mark unreadable. A
/// device holding neither the mark's inputs nor its own derivation reports
/// `merge-resolution-unreadable` and leaves the row `merge-pending` (a
/// strict read fails) while it fetches the inputs, then derives the mark:
/// its own write never stands as sent.
#[test]
fn a_resolution_that_does_not_open_is_derived_never_taken_as_unreadable() {
    let net = Net::with(true, "editor");
    let row = offline_third_editor(&net, true);
    // Device 2 takes in its write's fate and the resolved mark below it,
    // but not yet the inputs it asks for.
    for _ in 0..3 {
        block_on(net.server.tick()).unwrap();
        block_on(net.devices[2].db.tick()).unwrap();
    }
    let stands_as_sent = large("a", "b", "C");
    let merged = large("A", "B", "C");
    for _ in 0..12 {
        match net.read(2, row) {
            None => {}
            Some(shown) => {
                assert!(shown != stands_as_sent, "device 2 shows its write as sent");
                if shown == merged {
                    break;
                }
            }
        }
        net.resolve(&[2]);
        net.sync(&[2]);
    }
    let reports = net.devices[2].client.take_reports();
    assert!(
        reports
            .iter()
            .any(|r| matches!(r, Report::MergeResolutionUnreadable { id, .. } if *id == row)),
        "{reports:?}"
    );
    net.settle(&[0, 1, 2]);
    net.sync_all();
    for i in 0..3 {
        assert!(
            net.read(i, row).as_deref() == Some(merged.as_str()),
            "device {i} lost an edit"
        );
    }
}

/// Contract: a resolution that does not open, on a device that holds
/// neither the mark's inputs nor its derivation, is `merge-pending` (a
/// strict read fails with it) until the inputs it fetches arrive, and
/// then the derived value.
#[test]
fn a_resolution_that_does_not_open_is_merge_pending_until_its_inputs_arrive() {
    merge_pending_until_the_inputs_arrive(large, true);
}

/// A body of three edit sites, a few bytes: its resolution is stored
/// inline, so nothing about it is missing but its inputs.
fn small(a: &str, b: &str, c: &str) -> String {
    format!("{a} one {b} two {c}")
}

/// [`a_resolution_that_does_not_open_is_merge_pending_until_its_inputs_arrive`]
/// with a resolution under the 64 KiB inline limit: its value is held,
/// so the only thing that asks for the inputs is the read that finds the
/// resolution does not open (`take_unopened_merges`), and the only thing
/// that gathers them once they arrive is `merge_resolution_unopened`.
#[test]
fn an_inline_resolution_that_does_not_open_fetches_its_inputs() {
    merge_pending_until_the_inputs_arrive(small, false);
}

/// Devices 0 and 1 edit concurrently while device 2 is offline; device 1
/// resolves with a value that does not decrypt. Device 2, a reader holding
/// neither the mark's inputs nor its derivation, comes back: `merge-pending`
/// (a strict read fails) until the inputs it fetches arrive, then the
/// derived value. With `pending`, the test looks while the fetch is out
/// (an inline value's fetch is answered within the ticks that bring the
/// row, so there is nothing to look at).
fn merge_pending_until_the_inputs_arrive(body: fn(&str, &str, &str) -> String, pending: bool) {
    let net = Net::with(true, "reader");
    let row = net.insert(0, &body("a", "b", "c"));
    net.sync_all();
    net.offline(2);
    net.devices[1].client.corrupt_resolutions_for_test(true);
    net.write(0, row, "body", &body("A", "b", "c"));
    net.write(1, row, "body", &body("a", "B", "c"));
    net.sync(&[0]);
    net.sync(&[1]);
    for _ in 0..4 {
        net.resolve(&[0, 1]);
        net.sync(&[0, 1]);
    }
    assert_eq!(net.rows("resolution").len(), 1);
    net.online(2);
    // The new image and its merge rows arrive; the fetch of the inputs
    // they need is not answered yet.
    for _ in 0..3 {
        block_on(net.server.tick()).unwrap();
        block_on(net.devices[2].db.tick()).unwrap();
    }
    if pending {
        let db = &net.devices[2].db;
        let strict = block_on(db.all_strict(
            &db.prepare_query(&Query::from("docs")).unwrap(),
            ReadOpts::for_read_tier(ReadTier::LocalOnly),
        ));
        let error = strict.expect_err("merge-pending");
        assert_eq!(error.reason.map(|r| r.as_str()), Some("merge-pending"));
        assert_eq!(net.read(2, row), None, "left out while pending");
    }
    net.sync_all();
    let merged = body("A", "B", "c");
    assert!(
        net.read(2, row).as_deref() == Some(merged.as_str()),
        "derived once the inputs arrived"
    );
    let reports = net.devices[2].client.take_reports();
    assert!(
        reports
            .iter()
            .any(|r| matches!(r, Report::MergeResolutionUnreadable { id, .. } if *id == row)),
        "{reports:?}"
    );
}

/// Device 2, a reader without a live query of `body`, back online after
/// devices 0 and 1 merged an inline `body` and device 1 resolved it with a
/// value that does not decrypt. Everything the server ships has arrived;
/// device 2 has derived nothing.
fn quiet_reader_behind_an_unopenable_resolution() -> (Net, RowUuid) {
    let net = Net::with(false, "reader");
    let row = net.insert(0, &small("a", "b", "c"));
    net.sync_all();
    net.offline(2);
    net.devices[1].client.corrupt_resolutions_for_test(true);
    net.write(0, row, "body", &small("A", "b", "c"));
    net.write(1, row, "body", &small("a", "B", "c"));
    net.sync(&[0]);
    net.sync(&[1]);
    for _ in 0..4 {
        net.resolve(&[0, 1]);
        net.sync(&[0, 1]);
    }
    assert_eq!(net.rows("resolution").len(), 1);
    net.online(2);
    net.sync(&[2]);
    (net, row)
}

/// A read of device 2 that may ask the server for what it lacks.
fn read_fetching(net: &Net, row: RowUuid) -> Option<String> {
    let db = &net.devices[2].db;
    let rows = block_on(db.all(
        &db.prepare_query(&Query::from("docs")).unwrap(),
        ReadOpts::for_read_tier(ReadTier::LocalFirst),
    ))
    .unwrap();
    let row = rows.iter().find(|r| r.row_uuid() == row)?;
    match row.cell("body") {
        Some(Value::String(text)) => Some(text),
        other => panic!("not text: {other:?}"),
    }
}

/// Contract: the read that finds a resolution does not open asks for the
/// mark's inputs itself (`take_unopened_merges`): nothing else would, since
/// the resolved mark's gather asks for nothing and no live query of the
/// row runs again. One read, then the network alone: the next local read
/// derives the mark.
#[test]
fn the_read_that_finds_a_resolution_does_not_open_fetches_its_inputs() {
    let (net, row) = quiet_reader_behind_an_unopenable_resolution();
    assert_eq!(read_fetching(&net, row), None, "merge-pending at first");
    net.sync(&[2]);
    assert!(
        net.read(2, row).as_deref() == Some(small("A", "B", "c").as_str()),
        "derived from the inputs that read fetched"
    );
}

/// Contract: once the hooks know a resolution does not open, every later
/// gather of its mark takes its inputs and asks for what is missing
/// (`merge_resolution_unopened`), so a fetch whose answer is lost (the link
/// dropped) is asked again by the next read, not left `merge-pending`.
#[test]
fn a_lost_fetch_for_an_unopenable_resolution_is_asked_again() {
    let (net, row) = quiet_reader_behind_an_unopenable_resolution();
    // The first read finds the resolution does not open while the device
    // is offline: its fetch goes nowhere.
    net.offline(2);
    assert_eq!(read_fetching(&net, row), None, "merge-pending at first");
    net.online(2);
    net.sync(&[2]);
    assert_eq!(net.read(2, row), None, "still pending: the fetch was lost");
    // A fetch is not repeated within the operation timeout: it passes.
    net.devices[2].db.forget_merge_fetches_for_test();
    assert_eq!(read_fetching(&net, row), None, "asked again");
    net.sync(&[2]);
    assert!(
        net.read(2, row).as_deref() == Some(small("A", "B", "c").as_str()),
        "derived from the inputs the second read fetched"
    );
}

/// Contract: a mark whose resolution does not open is gathered as a pending
/// mark is, down through the marks its inputs name, so a missing mark
/// below it is asked for (the gather's walk below an unopened mark). Two
/// marks, both resolved with values that do not open: device 0's second
/// write missed device 1's marked write, so its own mark's `held` is that
/// mark. Device 2, a quiet reader, loses the fetch of each, one at a time.
#[test]
fn a_mark_below_an_unopenable_resolution_is_fetched_too() {
    let net = Net::with(false, "reader");
    // Offline from before the insert: the first mark's `base` is no input
    // of the second's, so only a fetch of the first mark brings it.
    net.offline(2);
    let row = net.insert(0, &small("a", "b", "c"));
    net.sync(&[0, 1]);
    net.devices[0].client.corrupt_resolutions_for_test(true);
    net.devices[1].client.corrupt_resolutions_for_test(true);
    // The first mark: device 1's write over device 0's, resolved by its
    // writer. Device 0 does not see it.
    net.write(0, row, "body", &small("A", "b", "c"));
    net.write(1, row, "body", &small("a", "B", "c"));
    net.sync(&[0]);
    net.sync(&[1]);
    for _ in 0..4 {
        net.resolve(&[1]);
        net.sync(&[1]);
    }
    // The second mark: device 0 writes again on its own value; its `held`
    // is the first mark's version.
    net.write(0, row, "body", &small("A", "b", "C"));
    for _ in 0..6 {
        net.sync(&[0, 1]);
        net.resolve(&[0, 1]);
    }
    assert_eq!(net.rows("mark").len(), 2);
    assert_eq!(net.rows("resolution").len(), 2);
    net.online(2);
    net.sync(&[2]);
    let lost = |net: &Net| {
        // Read offline: whatever the read asks for is lost.
        net.offline(2);
        assert_eq!(read_fetching(net, row), None, "merge-pending");
        net.online(2);
        net.sync(&[2]);
        net.devices[2].db.forget_merge_fetches_for_test();
    };
    // The top mark's resolution does not open; its fetch is lost. Asked
    // again, its inputs bring the first mark's version, then the first
    // mark's resolution does not open either; that fetch is lost too.
    lost(&net);
    assert_eq!(
        read_fetching(&net, row),
        None,
        "the top mark's inputs asked again"
    );
    net.sync(&[2]);
    lost(&net);
    // Asked again from below the top mark: nothing else would.
    assert_eq!(
        read_fetching(&net, row),
        None,
        "the first mark's inputs asked"
    );
    net.sync(&[2]);
    assert!(
        net.read(2, row).as_deref() == Some(small("A", "B", "C").as_str()),
        "both marks derived"
    );
}

// ---- editing a cell while its merge is pending ----

/// Device `i` writes `text` to `row`'s body as an edit of `edited_from`
/// (`editedFrom`).
fn edit(net: &Net, i: usize, row: RowUuid, edited_from: &str, text: &str) -> Result<(), Error> {
    block_on(net.devices[i].db.update_with_large_value_mutations(
        "docs",
        row,
        BTreeMap::new(),
        vec![jazz::db::LargeValueUpdate::TextEdit {
            column: "body".to_owned(),
            text: text.to_owned(),
            edited_from: edited_from.to_owned(),
        }],
        Default::default(),
    ))
    .map(|_| ())
}

/// Contract (E2EE protocol §5.7, `editedFrom`): an edit of an encrypted
/// text cell whose merge this device can't work out yet fails
/// `merge-pending` (code `NotObserved` with that reason, which the Rust
/// and FFI clients pass on rather than calling it "no such row"), writes
/// nothing, and doesn't wait. No resolution exists: devices 0 and 1 edit
/// concurrently while device 2 is offline, and nobody saves the merge.
/// Once the inputs device 2 fetches arrive, it reads the merge, its edit
/// of the merged value goes through, and every device reads both earlier
/// edits and its own, and the merge is saved.
///
/// ```text
/// device 0:  a b c ──► A b c ─┐
/// device 1:  a b c ──► a B c ─┴─ mark, no resolution
/// device 2:  (offline) ── back, no inputs ──✗ edit: merge-pending ── inputs ── A B c ── edit ──► A B C
/// ```
#[test]
fn an_edit_of_a_pending_merge_fails_merge_pending_then_edits_the_merge() {
    let net = Net::with(true, "editor");
    let row = net.insert(0, &large("a", "b", "c"));
    net.sync_all();
    net.offline(2);
    net.write(0, row, "body", &large("A", "b", "c"));
    net.write(1, row, "body", &large("a", "B", "c"));
    net.sync(&[0]);
    net.sync(&[1]);
    assert_eq!(net.rows("mark").len(), 1, "the writes merge");
    assert!(net.rows("resolution").is_empty(), "nobody saved the merge");
    // Device 2 comes back, and everything the server sends arrives, but
    // its requests for the merge's inputs go nowhere.
    NO_FETCHES_FROM.set(Some(author(2)));
    net.online(2);
    net.sync(&[2]);
    let db = &net.devices[2].db;
    let strict = block_on(db.all_strict(
        &db.prepare_query(&Query::from("docs")).unwrap(),
        ReadOpts::for_read_tier(ReadTier::LocalOnly),
    ));
    let error = strict.expect_err("a strict read of a pending merge");
    assert_eq!(error.reason.map(|r| r.as_str()), Some("merge-pending"));
    assert_eq!(net.read(2, row), None, "left out while pending");
    let error = edit(&net, 2, row, &large("a", "b", "c"), &large("a", "b", "C"))
        .expect_err("an edit of a pending merge");
    assert_eq!(
        error.reason.map(|r| r.as_str()),
        Some("merge-pending"),
        "{error}"
    );
    assert!(
        error.to_string().contains("NotObserved: merge-pending"),
        "the clients tell it from a missing row by this: {error}"
    );

    // The inputs are let through. A fetch with no answer may be asked
    // again once `REFETCH_AFTER` has passed, which forgetting it stands
    // for; the next read that may ask the server asks.
    NO_FETCHES_FROM.set(None);
    net.devices[2].db.forget_merge_fetches_for_test();
    assert_eq!(read_fetching(&net, row), None, "still pending");
    net.sync_all();
    let merged = large("A", "B", "c");
    assert!(
        net.read(2, row).as_deref() == Some(merged.as_str()),
        "derived once the inputs arrived"
    );
    edit(&net, 2, row, &merged, &large("A", "B", "C")).expect("an edit of the merged value");
    net.settle(&[0, 1, 2]);
    net.sync_all();
    let edited = large("A", "B", "C");
    let lost: Vec<usize> = (0..3)
        .filter(|&i| net.read(i, row).as_deref() != Some(edited.as_str()))
        .collect();
    assert!(lost.is_empty(), "devices {lost:?} lost edits");
    assert!(
        !net.rows("resolution").is_empty(),
        "the merge was saved once it could be worked out"
    );
    for (i, device) in net.devices.iter().enumerate() {
        let reports = device.client.take_reports();
        assert!(
            !reports.iter().any(|r| matches!(
                r,
                Report::MergeMismatch { .. } | Report::MergeFallback { .. }
            )),
            "device {i}: {reports:?}"
        );
    }
}
