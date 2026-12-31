//! Writes under a space key the authority has not settled wait on their
//! device, and are sealed again when another account's key won (protocol
//! §5.4): no order of ordinary writes leaves an accepted row that only its
//! writer can open.

mod common;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::rc::Rc;

use common::*;
use jazz::catalogue::BundleId;
use jazz::db::{
    Db, DbConfig, DbIdentity, HeldFor, HeldUpload, InsertOptions, Reason, RemoteLinkHint,
    SyncMessage, Transport, TransportError, Upstream, block_on,
};
use jazz::e2ee::{E2eeRefusal, UnreadableCode};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::time::TxTime;
use jazz::tools::OpenTransactionId;
use jazz::tools::deployment::artifact::{load, load_client_encrypted};
use jazz::tx::TxId;
use jazz_e2ee::protocol::content::{HeldSpace, KeyMark};
use jazz_e2ee_client::host::bridge::JsStore;
use jazz_e2ee_client::host::runtime::{Built, Encryption, WriteRetry};
use jazz_e2ee_client::{
    AccountStatus, ClientConfig, ClientError, E2eeClient, KeylessHooks, MemoryStore, Report,
    SpaceKeyState,
};
use serde_json::json;

const MEMBERS: &str = "__e2ee_members";
const APP: &str = include_str!("../../../examples/docs/e2ee-ts/jazz.app.json");
/// Only its creator may update a project, and so make its key and manage its
/// members: a root any other member makes for it is refused. Members insert
/// tasks, and insert and update pages.
const PERMISSIONS: &str = include_str!("../../../examples/docs/e2ee-ts/jazz.permissions.json");

/// [`PERMISSIONS`], but every member may update a project.
fn members_update() -> String {
    let mut json = own_permissions();
    json["tables"]["projects"]["update"] = json["tables"]["projects"]["read"].clone();
    json.to_string()
}

/// [`PERMISSIONS`] for a test to change.
fn own_permissions() -> serde_json::Value {
    let mut json: serde_json::Value = serde_json::from_str(PERMISSIONS).unwrap();
    json.as_object_mut().unwrap().remove("$generated");
    json
}

thread_local! {
    /// The app after its next release, once a test made one.
    static RELEASED: Cell<Option<&'static str>> = const { Cell::new(None) };
}

/// The docs app's current tables, without its earlier version.
fn app() -> &'static [u8] {
    if let Some(released) = RELEASED.get() {
        return released.as_bytes();
    }
    static APP_NOW: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    APP_NOW
        .get_or_init(|| {
            let mut json: serde_json::Value = serde_json::from_str(APP).unwrap();
            for key in ["$generated", "history", "migrations"] {
                json.as_object_mut().unwrap().remove(key);
            }
            json.to_string()
        })
        .as_bytes()
}

struct World {
    server: Db,
    bundle: BundleId,
    dir: tempfile::TempDir,
}

/// What outlives a device's sessions.
struct Disk {
    who: AuthorSubject,
    node: u8,
    store: MemoryStore,
    path: PathBuf,
    /// A browser tab syncs through this worker and keeps nothing itself.
    worker: Option<Rc<Worker>>,
}

/// A browser's worker: the store and the connection its tabs share. It holds
/// no keys.
struct Worker {
    who: AuthorSubject,
    node: u8,
    path: PathBuf,
    db: Db,
    link: RefCell<Option<Upstream>>,
}

struct Device {
    who: AuthorSubject,
    client: Rc<E2eeClient>,
    db: Rc<Db>,
    link: Option<Upstream>,
    worker: Option<Rc<Worker>>,
    /// Whether a tab was told its worker is connected.
    online: Cell<bool>,
    runtime: Rc<Encryption>,
    told: Rc<RefCell<Vec<Report>>>,
}

impl Worker {
    /// Its connection went or came, as the browser tells it.
    fn relink(&self, link: Option<Upstream>) {
        if let Some(old) = self.link.replace(link) {
            self.db.detach_connection(&old);
        }
        let online = self.link.borrow().is_some();
        block_on(self.db.set_remote_link_hint(hint(online)));
    }
}

fn hint(online: bool) -> RemoteLinkHint {
    if online {
        RemoteLinkHint::Live
    } else {
        RemoteLinkHint::Failed
    }
}

impl World {
    fn new() -> Self {
        Self::with(PERMISSIONS)
    }

    fn with(permissions: &str) -> Self {
        let files = load(app(), permissions.as_bytes()).unwrap();
        let schema = JazzSchema::new(&files.deployment_request(false).schemas[0].1).unwrap();
        let server = block_on(Db::open(DbConfig::new(schema, identity(0)))).unwrap();
        block_on(server.set_authority()).unwrap();
        let bundle = deploy(&server, &files);
        Self {
            server,
            bundle,
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn disk(&self, who: u8, node: u8) -> Disk {
        Disk {
            who: account(who),
            node,
            store: MemoryStore::new(),
            path: self.dir.path().join(format!("{node}.db")),
            worker: None,
        }
    }

    /// The worker of `who`'s browser, connected.
    fn worker(&self, who: AuthorSubject, node: u8) -> Rc<Worker> {
        self.start_worker(who, self.dir.path().join(format!("{node}.db")), node)
    }

    fn start_worker(&self, who: AuthorSubject, path: PathBuf, node: u8) -> Rc<Worker> {
        let (schema, migrations, declarations) =
            load_client_encrypted(app(), app_id(), ENVIRONMENT).unwrap();
        let config = DbConfig::new(
            JazzSchema::new(&schema).unwrap(),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author: who,
            },
        )
        .with_migrations(migrations.schemas, migrations.lenses)
        .with_e2ee(KeylessHooks::relay(declarations.unwrap()));
        let options = jazz::db::FileOptions::default();
        let db = block_on(Db::open_at(config, &path, options)).unwrap();
        db.defer_durability_acks();
        block_on(db.set_remote_link_hint(RemoteLinkHint::Live));
        let link = RefCell::new(Some(self.connect(&db, who)));
        Rc::new(Worker {
            who,
            node,
            path,
            db,
            link,
        })
    }

    /// A tab of `worker`'s browser. All its tabs share `store`.
    fn tab(&self, worker: &Rc<Worker>, store: &MemoryStore, node: u8) -> Disk {
        Disk {
            who: worker.who,
            node,
            store: store.clone(),
            path: PathBuf::new(),
            worker: Some(worker.clone()),
        }
    }

    fn open(&self, disk: &Disk) -> Device {
        let device = self.start(disk, true);
        assert_eq!(
            drive(
                &self.server,
                &device.dbs(),
                device.client.ensure_account(&device.db)
            )
            .unwrap(),
            AccountStatus::Active
        );
        self.settle(&[&device]);
        device
    }

    fn start(&self, disk: &Disk, online: bool) -> Device {
        let online = match &disk.worker {
            Some(worker) => worker.link.borrow().is_some(),
            None => online,
        };
        let (schema, migrations, declarations) =
            load_client_encrypted(app(), app_id(), ENVIRONMENT).unwrap();
        let client = Rc::new(
            block_on(E2eeClient::open(ClientConfig {
                store: Rc::new(disk.store.clone()),
                declarations: declarations.unwrap(),
                account_id: account_id(disk.who),
                registry: jazz_e2ee::registry::Registry::builtin(),
                random: Box::new(jazz_e2ee::OsRandom),
                device_account: None,
            }))
            .unwrap(),
        );
        client.wait_for_runtime_loop();
        let told: Rc<RefCell<Vec<Report>>> = Rc::default();
        client.on_report({
            let told = told.clone();
            move |report| told.borrow_mut().push(report.clone())
        });
        // A tab keeps nothing, its clock neither: each is a new node.
        let node = match &disk.worker {
            Some(_) => *uuid::Uuid::now_v7().as_bytes(),
            None => [disk.node; 16],
        };
        let config = DbConfig::new(
            JazzSchema::new(&schema).unwrap(),
            DbIdentity {
                node: NodeUuid::from_bytes(node),
                author: disk.who,
            },
        )
        .with_migrations(migrations.schemas, migrations.lenses)
        .with_e2ee(client.hooks());
        let options = jazz::db::FileOptions::default();
        let (db, link) = match &disk.worker {
            Some(worker) => {
                let db = block_on(Db::open(config)).unwrap();
                block_on(db.set_non_durable_client());
                block_on(db.set_remote_link_hint(hint(online)));
                let link = tab_link(&db, worker, TAB_FEATURES);
                for _ in 0..10 {
                    block_on(db.tick()).unwrap();
                    block_on(worker.db.tick()).unwrap();
                }
                (db, Some(link))
            }
            None => {
                let db = block_on(Db::open_at(config, &disk.path, options)).unwrap();
                let link = online.then(|| self.connect(&db, disk.who));
                (db, link)
            }
        };
        let db = Rc::new(db);
        assert!(block_on(client.prepare(&db)).unwrap());
        let runtime = Encryption::new(
            Built {
                spaces: serde_json::json!({}),
                client: client.clone(),
                reports: Rc::default(),
            },
            Rc::new(JsStore::default()),
            db.clone(),
        );
        if !online {
            runtime.set_online(false);
        }
        Device {
            who: disk.who,
            client,
            db,
            link,
            worker: disk.worker.clone(),
            online: Cell::new(online),
            runtime,
            told,
        }
    }

    fn connect(&self, db: &Db, who: AuthorSubject) -> Upstream {
        let features =
            jazz::wire::FEATURE_TYPED_ERROR_REASON | jazz::wire::FEATURE_ENCRYPTED_TEXT_MERGE;
        let (link, _, _) =
            link_pinned_with(db, &self.server, who, self.bundle, None, features, None);
        pump(&self.server, db);
        link
    }

    fn connected(&self, device: &Device) -> bool {
        match &device.worker {
            Some(worker) => worker.link.borrow().is_some(),
            None => device.link.is_some(),
        }
    }

    fn online(&self, device: &mut Device) {
        if let Some(worker) = &device.worker {
            worker.relink(Some(self.connect(&worker.db, worker.who)));
            return;
        }
        device.link = Some(self.connect(&device.db, device.who));
        device.runtime.set_online(true);
    }

    /// Runs the runtimes and the sync of `devices` for a while: a second on
    /// each clock no test holds, however fast the machine is.
    fn settle(&self, devices: &[&Device]) {
        const ROUNDS: u32 = 60;
        for _ in 0..ROUNDS {
            for device in devices {
                (device.client).pass_settle_time(std::time::Duration::from_secs(1) / ROUNDS);
                for _ in 0..4 {
                    device.drive();
                    match &device.worker {
                        Some(worker) => until_quiet(6, || {
                            block_on(device.db.tick()).unwrap();
                            block_on(worker.db.tick()).unwrap();
                            block_on(self.server.tick()).unwrap();
                        }),
                        None if device.link.is_some() => until_quiet(10, || {
                            block_on(device.db.tick()).unwrap();
                            block_on(self.server.tick()).unwrap();
                        }),
                        None => {}
                    }
                }
            }
        }
    }

    fn stored(&self, table: &str) -> usize {
        count(&self.server, table)
    }

    /// A project `owner` creates with itself and then `members` in it.
    fn project(&self, owner: &Device, members: &[&Device]) -> uuid::Uuid {
        let project = owner.create_project();
        for member in members {
            owner.add(project, member);
        }
        let mut all = vec![owner];
        all.extend(members);
        self.settle(&all);
        project
    }
}

const TAB_FEATURES: jazz::wire::WireFeatures = jazz::wire::FEATURE_TYPED_ERROR_REASON
    | jazz::wire::FEATURE_ENCRYPTED_TEXT_MERGE
    | jazz::wire::FEATURE_HOLDS_UPLOADS;

fn tab_link(tab: &Db, worker: &Worker, features: jazz::wire::WireFeatures) -> Upstream {
    link_with_features(tab, &worker.db, worker.who, None, features).0
}

impl Device {
    /// Its databases, down to the one that syncs with the server.
    fn dbs(&self) -> Vec<&Db> {
        let worker = self.worker.as_ref().map(|worker| &worker.db);
        [&*self.db].into_iter().chain(worker).collect()
    }

    /// A turn of its runtime. A worker tells its tabs when its connection
    /// goes or comes.
    fn drive(&self) {
        if let Some(worker) = &self.worker {
            let online = worker.link.borrow().is_some();
            if self.online.replace(online) != online {
                block_on(self.db.set_remote_link_hint(hint(online)));
                self.runtime.set_online(online);
            }
        }
        self.runtime.drive();
    }

    /// Its connection to the server, or a tab's to its worker, ends.
    fn cut(&mut self) {
        if let Some(link) = self.link.take() {
            self.db.detach_connection(&link);
        }
    }

    fn offline(&mut self) {
        if let Some(worker) = &self.worker {
            worker.relink(None);
            return;
        }
        self.runtime.set_online(false);
        self.cut();
    }

    fn scope(&self) -> uuid::Uuid {
        block_on(self.db.table_identity("projects"))
            .unwrap()
            .unwrap()
            .0
    }

    fn member(&self, project: uuid::Uuid, who: AuthorSubject) -> BTreeMap<String, Value> {
        BTreeMap::from([
            ("scopeId".to_owned(), Value::Uuid(self.scope())),
            ("identifier".to_owned(), Value::Uuid(project)),
            (
                "accountId".to_owned(),
                Value::Uuid(who.account_id().unwrap().0),
            ),
        ])
    }

    fn create_project(&self) -> uuid::Uuid {
        let project = uuid::Uuid::now_v7();
        let id = OpenTransactionId::new();
        block_on(self.db.begin_mergeable(id)).unwrap();
        let tx = self.db.tx_ref(id);
        block_on(tx.insert(
            "projects",
            BTreeMap::from([("name".to_owned(), text("plans"))]),
            InsertOptions {
                row_id: Some(RowUuid(project)),
                ..Default::default()
            },
        ))
        .unwrap();
        block_on(tx.insert(MEMBERS, self.member(project, self.who), Default::default())).unwrap();
        block_on(self.db.commit_mergeable_handle(id)).unwrap();
        project
    }

    fn add(&self, project: uuid::Uuid, member: &Device) {
        block_on(self.db.insert(
            MEMBERS,
            self.member(project, member.who),
            Default::default(),
        ))
        .unwrap();
    }

    fn remove(&self, project: uuid::Uuid, member: &Device) {
        let row = all(
            &self.db,
            Query::from(MEMBERS)
                .filter(eq(col("identifier"), lit(Value::Uuid(project))))
                .filter(eq(
                    col("accountId"),
                    lit(Value::Uuid(member.who.account_id().unwrap().0)),
                )),
        )
        .unwrap()[0]
            .row_uuid();
        block_on(self.db.delete(MEMBERS, row, Default::default())).unwrap();
    }

    /// Writes a row as the host does, with the key its refusal asks for.
    fn write(
        &self,
        world: &World,
        table: &str,
        cells: BTreeMap<String, Value>,
    ) -> Result<uuid::Uuid, ClientError> {
        let id = uuid::Uuid::now_v7();
        let options = || InsertOptions {
            row_id: Some(RowUuid(id)),
            ..Default::default()
        };
        drive(
            &world.server,
            &self.dbs(),
            host_write(&self.client, &self.db, async || {
                self.db.insert(table, cells.clone(), options()).await
            }),
        )?;
        Ok(id)
    }

    /// Repeats a write its missing key refused as an app does: its runtime
    /// prepares the key, for as long as a write waits.
    async fn retried<T>(
        &self,
        mut write: impl AsyncFnMut() -> Result<T, jazz::db::Error>,
    ) -> Result<T, ClientError> {
        // Of the 10 s, 8 are over, also on a clock that was moved on.
        let left = std::time::Duration::from_secs(2);
        let deadline = Encryption::write_deadline(std::time::Duration::from_secs(8))
            .max(self.client.settle_clock() + left);
        let (mut repeated, mut last) = (false, false);
        loop {
            let error = match write().await {
                Ok(value) => return Ok(value),
                Err(error) => error,
            };
            let Some(E2eeRefusal::NeedsKey { space } | E2eeRefusal::SpacePending { space }) =
                E2eeRefusal::of(&error)
            else {
                return Err(error.into());
            };
            if last {
                return Err(error.into());
            }
            let retry = self.runtime.retry_write(&space, deadline, repeated).await;
            match retry.map_err(|reason| {
                ClientError::from(jazz::db::Error::new(jazz::db::ErrorCode::Storage, reason))
            })? {
                WriteRetry::Retry => repeated = true,
                WriteRetry::Last => last = true,
                WriteRetry::Stop => return Err(error.into()),
            }
        }
    }

    /// Drives a write of this device, its runtime with it.
    fn wrote<T>(
        &self,
        world: &World,
        write: impl AsyncFnMut() -> Result<T, jazz::db::Error>,
    ) -> Result<T, ClientError> {
        self.run(world, self.retried(write))
    }

    fn run<T>(&self, world: &World, future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let since = std::time::Instant::now();
        while since.elapsed() < std::time::Duration::from_secs(60) {
            if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut cx) {
                return value;
            }
            self.drive();
            for db in self.dbs() {
                block_on(db.tick()).unwrap();
            }
            block_on(world.server.tick()).unwrap();
        }
        panic!("the write did not end");
    }

    fn task(&self, world: &World, project: uuid::Uuid, title: &str) -> uuid::Uuid {
        self.write(world, "tasks", task(project, title)).unwrap()
    }

    /// The titles of `project`'s tasks this device can open, sorted.
    fn titles(&self, world: &World, project: uuid::Uuid) -> Vec<String> {
        let mut titles: Vec<String> = self
            .rows(world, "tasks", project)
            .iter()
            .map(|row| match row.cell("title") {
                Some(Value::String(title)) => title.to_string(),
                other => panic!("no title: {other:?}"),
            })
            .collect();
        titles.sort();
        titles
    }

    fn rows(&self, world: &World, table: &str, project: uuid::Uuid) -> Vec<jazz::db::CurrentRow> {
        let query = self
            .db
            .prepare_query(
                &Query::from(table).filter(eq(col("projectId"), lit(Value::Uuid(project)))),
            )
            .unwrap();
        drive(
            &world.server,
            &self.dbs(),
            host_read(&self.client, &self.db, async || {
                self.db.all(&query, local()).await
            }),
        )
        .unwrap()
    }

    /// How many rows of `project` an equality search of the encrypted
    /// `column` for `value` finds.
    fn find(
        &self,
        world: &World,
        (table, column): (&str, &str),
        project: uuid::Uuid,
        value: &str,
    ) -> usize {
        let query = Query::from(table)
            .filter(eq(col("projectId"), lit(Value::Uuid(project))))
            .filter(eq(col(column), lit(text(value))));
        let query = self.db.prepare_query(&query).unwrap();
        let read = host_read(&self.client, &self.db, async || {
            self.db.all(&query, local()).await
        });
        drive(&world.server, &self.dbs(), read).unwrap().len()
    }

    /// Keeps `table` in this device's store, as an app's open list does.
    fn follow(&self, table: &str) -> impl Sized + use<> {
        let query = self.db.prepare_query(&Query::from(table)).unwrap();
        block_on(self.db.subscribe(&query, Default::default())).unwrap()
    }

    /// One exchange with the server, without a turn of its runtime.
    fn exchange(&self, world: &World) {
        block_on(self.db.tick()).unwrap();
        block_on(world.server.tick()).unwrap();
        block_on(self.db.tick()).unwrap();
    }

    fn held(&self) -> Vec<HeldUpload> {
        self.db.held_uploads()
    }

    /// Takes back waiting commit `id`. Whether it waited.
    fn discard(&self, world: &World, id: TxId) -> bool {
        let discard = self.db.discard_held_upload(id);
        drive(&world.server, &self.dbs(), discard).unwrap()
    }
}

fn task(project: uuid::Uuid, title: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("projectId".to_owned(), Value::Uuid(project)),
        ("title".to_owned(), text(title)),
    ])
}

/// Contract: what a member writes offline, before anyone wrote in a space
/// only its creator may give a key, waits after the reconnect and becomes
/// readable to everyone once the creator wrote; no row is accepted before.
///
/// Bob ──3 offline writes──► held ──► Alice writes, delivers ──► accepted
#[test]
fn offline_first_writes_wait_for_the_creators_key() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = world.open(&world.disk(0xb0, 2));
    let project = world.project(&alice, &[&bob]);
    let _open = (alice.follow("tasks"), bob.follow("tasks"));
    world.settle(&[&alice, &bob]);
    bob.offline();
    for title in ["one", "two", "three"] {
        bob.task(&world, project, title);
    }
    assert_eq!(bob.titles(&world, project), ["one", "three", "two"]);
    world.online(&mut bob);
    world.settle(&[&bob, &alice]);
    assert_eq!(world.stored("tasks"), 0, "nothing goes up under a lost key");
    let held = bob.held();
    assert_eq!(held.len(), 3, "{held:?}");
    assert!(
        held.iter()
            .all(|held| matches!(held.held_for, HeldFor::Key(_)))
    );

    alice.task(&world, project, "owner");
    world.settle(&[&alice, &bob, &alice]);
    assert_eq!(bob.held(), []);
    assert_eq!(world.stored("tasks"), 4);
    let everything = ["one", "owner", "three", "two"];
    assert_eq!(alice.titles(&world, project), everything);
    assert_eq!(bob.titles(&world, project), everything);
}

/// Contract: under the docs example's rules a member who may not make a
/// project's key can write first, and still manages nobody.
///
/// ```text
/// Bob ──task──► waits        Bob ──adds Carol, removes Alice──► refused
/// Alice comes ──key──► task goes up ──► both read it
/// ```
#[test]
fn a_member_writes_first_but_manages_nobody() {
    let world = World::new();
    let mut alice = world.open(&world.disk(0xa1, 1));
    let bob = world.open(&world.disk(0xb0, 2));
    let carol = world.open(&world.disk(0xc0, 3));
    let project = world.project(&alice, &[&bob]);
    let _open = [&alice, &bob, &carol].map(|device| device.follow("tasks"));
    alice.offline();
    bob.task(&world, project, "first");
    bob.add(project, &carol);
    bob.remove(project, &alice);
    world.settle(&[&bob, &carol]);
    assert_eq!(world.stored("tasks"), 0);
    assert_eq!(bob.held().len(), 1);
    assert_eq!(world.stored(MEMBERS), 2, "nobody added or removed");

    world.online(&mut alice);
    alice.task(&world, project, "owner");
    for _ in 0..2 {
        world.settle(&[&alice, &bob, &carol]);
    }
    assert_eq!(bob.held(), []);
    for member in [&alice, &bob] {
        assert_eq!(member.titles(&world, project), ["first", "owner"]);
    }
    assert_eq!(carol.titles(&world, project), [""; 0]);
    assert_eq!(world.stored(MEMBERS), 2, "nobody added or removed");
}

/// Contract: what a member writes after the server refused its key waits like
/// what it wrote before: connected, offline and after a restart.
#[test]
fn writes_after_a_refused_key_wait_too() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let disk = world.disk(0xb0, 2);
    let mut bob = world.open(&disk);
    let project = world.project(&alice, &[&bob]);
    let _open = alice.follow("tasks");
    world.settle(&[&alice, &bob]);
    bob.task(&world, project, "before");
    world.settle(&[&bob, &alice]);
    assert_eq!(bob.held().len(), 1);
    bob.task(&world, project, "after");
    bob.offline();
    bob.task(&world, project, "offline");
    world.online(&mut bob);
    drop(bob);
    let mut bob = world.open(&disk);
    let _open = bob.follow("tasks");
    bob.task(&world, project, "reopened");
    world.settle(&[&bob, &alice]);
    bob.task(&world, project, "refused again");
    world.settle(&[&bob, &alice]);
    let all = ["after", "before", "offline", "refused again", "reopened"];
    assert_eq!(bob.titles(&world, project), all);
    assert_eq!(bob.held().len(), 5);
    assert_eq!(world.stored("tasks"), 0);

    alice.task(&world, project, "owner");
    world.settle(&[&alice, &bob, &alice]);
    assert_eq!(bob.held(), []);
    assert_eq!(alice.titles(&world, project).len(), 6);
    bob.offline();
}

/// Contract: a space's creator does not wait for anyone: its first writes
/// go up once the space's key is accepted and a member was sent it.
#[test]
fn the_creators_first_writes_go_up_and_open_for_members() {
    let world = World::new();
    let mut alice = world.open(&world.disk(0xa1, 1));
    let bob = world.open(&world.disk(0xb0, 2));
    let project = world.project(&alice, &[&bob]);
    let alone = world.project(&alice, &[]);
    let _open = (alice.follow("tasks"), bob.follow("tasks"));
    world.settle(&[&alice, &bob]);
    alice.offline();
    for title in ["one", "two"] {
        alice.task(&world, project, title);
        alice.task(&world, alone, title);
    }
    world.online(&mut alice);
    world.settle(&[&alice, &bob]);
    assert_eq!(alice.held(), []);
    assert_eq!(world.stored("tasks"), 4);
    assert_eq!(bob.titles(&world, project), ["one", "two"]);
}

/// Messages on their way, each with the trip it arrives after.
type Travelling = Rc<RefCell<VecDeque<(usize, SyncMessage)>>>;

/// One end of a link whose messages arrive only once the trip they were sent
/// in is over, as if every one took the same time.
struct Trips {
    now: Rc<Cell<usize>>,
    out: Travelling,
    inbound: Travelling,
}

impl Transport for Trips {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        note_sent();
        let arrives = self.now.get() + 1;
        self.out.borrow_mut().push_back((arrives, message));
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        let mut inbound = self.inbound.borrow_mut();
        let (arrives, _) = inbound.front()?;
        (*arrives <= self.now.get()).then(|| inbound.pop_front().unwrap().1)
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        jazz::wire::FEATURE_TYPED_ERROR_REASON | jazz::wire::FEATURE_ENCRYPTED_TEXT_MERGE
    }

    fn features_known(&self) -> bool {
        true
    }
}

/// A device's link to the server on which every message takes one trip.
#[derive(Default)]
struct SlowLink {
    now: Rc<Cell<usize>>,
}

impl SlowLink {
    fn connect(&self, world: &World, worker: &Option<Rc<Worker>>, device: &mut Device) {
        let (up, down) = (Travelling::default(), Travelling::default());
        let end = |out: &Travelling, inbound: &Travelling| {
            Box::new(Trips {
                now: Rc::clone(&self.now),
                out: out.clone(),
                inbound: inbound.clone(),
            })
        };
        let syncs = worker.as_ref().map_or(&*device.db, |worker| &worker.db);
        let link = block_on(syncs.connect_upstream(end(&up, &down)));
        let served = world.server.accept_pinned_subscriber(
            end(&down, &up),
            device.who,
            None,
            Some(world.bundle),
        );
        block_on(served).unwrap();
        match worker {
            Some(worker) => worker.relink(Some(link)),
            None => {
                device.link = Some(link);
                device.runtime.set_online(true);
            }
        }
    }

    fn trip(&self, world: &World, device: &Device) {
        for _ in 0..6 {
            device.drive();
            for db in device.dbs() {
                block_on(db.tick()).unwrap();
            }
            block_on(world.server.tick()).unwrap();
        }
        self.now.set(self.now.get() + 1);
    }
}

/// Alice writes on a link whose messages all take one trip: the first text of
/// a project of hers, `shared` with Bob or not, or the first after she opened
/// the app again, `idle` trips after she came online, on a device or in a
/// browser `tab`. How many trips later
/// the server has it.
fn trips_until_accepted(shared: bool, tab: bool, reopened: bool, idle: usize) -> usize {
    // 10 s of 150 ms each.
    const MOST: usize = 66;
    let world = World::new();
    let worker = tab.then(|| world.worker(account(0xa1), 9));
    let store = MemoryStore::new();
    let disk = match &worker {
        Some(worker) => world.tab(worker, &store, 1),
        None => world.disk(0xa1, 1),
    };
    let mut alice = world.open(&disk);
    let bob = world.open(&world.disk(0xb0, 2));
    let members: &[&Device] = if shared { &[&bob] } else { &[] };
    let project = world.project(&alice, members);
    if reopened {
        alice.task(&world, project, "earlier");
        world.settle(&[&alice, &bob]);
        alice.offline();
        drop(alice);
        alice = world.start(&disk, false);
    } else {
        alice.offline();
    }
    let before = world.stored("tasks");
    assert_eq!(before, usize::from(reopened));
    let slow = SlowLink::default();
    slow.connect(&world, &worker, &mut alice);
    for _ in 0..idle {
        slow.trip(&world, &alice);
    }
    let start = slow.now.get();
    let mut write = std::pin::pin!(host_write(&alice.client, &alice.db, async || {
        let cells = task(project, "first");
        alice.db.insert("tasks", cells, Default::default()).await
    }));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let mut written = false;
    while world.stored("tasks") == before {
        if !written && let std::task::Poll::Ready(result) = write.as_mut().poll(&mut context) {
            result.unwrap();
            written = true;
        }
        slow.trip(&world, &alice);
        assert!(slow.now.get() - start < MOST, "{:?}", alice.held());
    }
    slow.now.get() - start
}

/// Contract: the first write of a space waits for its key and one delivery,
/// not much longer: on a link that takes 150 ms each way it is accepted
/// within the 10 s an app may give `wait({ tier: "global" })`. That holds in
/// a project without other members too, which takes a look at who they are.
#[test]
fn a_first_write_is_accepted_within_a_bounded_number_of_trips() {
    for shared in [true, false] {
        for tab in [false, true] {
            for (reopened, idle, most) in [
                (false, 40, 40),
                (true, 40, 40),
                (true, 0, if tab { 30 } else { 40 }),
            ] {
                let trips = trips_until_accepted(shared, tab, reopened, idle);
                let case = format!("shared {shared}, tab {tab}, reopened {reopened}, idle {idle}");
                assert!(trips <= most, "{case}: {trips} trips");
            }
        }
    }
}

/// Contract: what the only member of a project writes offline is in their app
/// at once, also after a restart, and goes up after the reconnect.
#[test]
fn the_only_members_writes_show_offline_and_go_up_later() {
    let world = World::new();
    let disk = world.disk(0xa1, 1);
    let mut alice = world.open(&disk);
    let project = world.project(&alice, &[]);
    alice.offline();
    alice.task(&world, project, "first");
    assert_eq!(alice.titles(&world, project), ["first"]);
    drop(alice);
    let mut alice = world.start(&disk, false);
    alice.task(&world, project, "second");
    assert_eq!(alice.titles(&world, project), ["first", "second"]);
    assert_eq!(world.stored("tasks"), 0);
    world.online(&mut alice);
    world.settle(&[&alice]);
    assert_eq!(alice.held(), []);
    assert_eq!(world.stored("tasks"), 2);
    assert_eq!(alice.titles(&world, project), ["first", "second"]);
}

/// Contract: an update of a row that was never stored, as when its insert
/// failed for want of a key, is refused with that reason.
#[test]
fn an_update_of_a_row_that_was_never_stored_says_so() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    world.project(&alice, &[]);
    let row = RowUuid(uuid::Uuid::new_v4());
    let cells = BTreeMap::from([("title".to_owned(), text("typed"))]);
    let update = host_write(&alice.client, &alice.db, async || {
        (alice.db)
            .update("tasks", row, cells.clone(), Default::default())
            .await
    });
    let error = drive(&world.server, &alice.dbs(), update).unwrap_err();
    assert!(error.to_string().contains("never stored here"), "{error}");
}

/// Contract: an app is told once that its writes to a space wait for a key
/// others must make, lists them with what each waits for, and discards one by
/// the ID it was given. A creator, whose writes wait for the server alone, is
/// told nothing.
#[test]
fn an_app_hears_of_waiting_writes_and_lists_them() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = world.open(&world.disk(0xb0, 2));
    let project = world.project(&alice, &[&bob]);
    let _open = (alice.follow("tasks"), bob.follow("tasks"));
    world.settle(&[&alice, &bob]);
    bob.offline();
    let row = bob.task(&world, project, "one");
    bob.task(&world, project, "two");
    world.online(&mut bob);
    world.settle(&[&bob, &alice]);
    let about_writes = |report: &Report| {
        matches!(
            report,
            Report::WritesWaitForSpaceKey { .. } | Report::RowUnreadableToOthers { .. }
        )
    };
    let told = |device: &Device| -> Vec<Report> {
        let told = device.told.take().into_iter();
        told.filter(about_writes).collect()
    };
    let call = |op: &str, args: serde_json::Value| {
        let answer = bob.runtime.call_driven(op.to_owned(), args);
        drive(&world.server, &bob.dbs(), answer)
    };

    let reports = told(&bob);
    assert_eq!(reports.len(), 1, "{reports:?}");
    let Report::WritesWaitForSpaceKey { space } = &reports[0] else {
        panic!("{reports:?}");
    };
    assert_eq!(space.identifier, project.to_string());
    let space = json!({ "scopeId": space.scope_id, "id": space.identifier, "table": "projects" });

    let listed = call("waitingWrites", json!({})).unwrap();
    assert_eq!(listed.as_array().unwrap().len(), 2, "{listed}");
    assert_eq!(
        listed[0]["rows"],
        json!([{ "table": "tasks", "id": row.to_string() }])
    );
    assert_eq!(
        listed[0]["waitsFor"],
        json!({ "type": "space-key", "space": space })
    );
    let first = json!({ "id": listed[0]["id"] });
    assert_eq!(call("discardWaitingWrite", first.clone()), Ok(json!(true)));
    assert_eq!(call("discardWaitingWrite", first), Ok(json!(false)));
    assert!(call("discardWaitingWrite", json!({ "id": "none" })).is_err());

    alice.task(&world, project, "owner");
    world.settle(&[&alice, &bob, &alice]);
    assert_eq!(call("waitingWrites", json!({})), Ok(json!([])));
    assert_eq!(alice.titles(&world, project), ["owner", "two"]);
    assert_eq!(told(&alice), []);
    assert_eq!(told(&bob), []);
}

/// Contract: held writes outlive the app: opened again, offline or not, they
/// still wait, and go up once the key arrives.
#[test]
fn held_writes_survive_a_restart() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let disk = world.disk(0xb0, 2);
    let mut bob = world.open(&disk);
    let project = world.project(&alice, &[&bob]);
    let _open = (alice.follow("tasks"), bob.follow("tasks"));
    world.settle(&[&alice, &bob]);
    bob.offline();
    bob.task(&world, project, "before");
    drop(bob);
    let mut bob = world.start(&disk, false);
    bob.task(&world, project, "after");
    world.online(&mut bob);
    world.settle(&[&bob, &alice]);
    assert_eq!(world.stored("tasks"), 0);
    drop(bob);
    let bob = world.open(&disk);
    world.settle(&[&bob, &alice]);
    assert_eq!(world.stored("tasks"), 0);
    assert_eq!(bob.held().len(), 2);

    alice.task(&world, project, "owner");
    world.settle(&[&alice, &bob, &alice]);
    assert_eq!(bob.held(), []);
    let _bob_open = bob.follow("tasks");
    world.settle(&[&alice, &bob]);
    let everything = ["after", "before", "owner"];
    assert_eq!(alice.titles(&world, project), everything);
    assert_eq!(bob.titles(&world, project), everything);
}

/// Contract: a member removed while its writes wait is told they were
/// refused, and they leave its store: they can never be sealed.
#[test]
fn a_removed_members_held_writes_are_refused() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = world.open(&world.disk(0xb0, 2));
    let project = world.project(&alice, &[&bob]);
    let _open = (alice.follow("tasks"), bob.follow("tasks"));
    world.settle(&[&alice, &bob]);
    bob.offline();
    bob.task(&world, project, "late");
    alice.remove(project, &bob);
    alice.task(&world, project, "owner");
    world.settle(&[&alice]);
    world.online(&mut bob);
    world.settle(&[&bob, &alice, &bob]);
    assert_eq!(bob.held(), []);
    assert_eq!(world.stored("tasks"), 1);
    let refused = bob.db.take_upstream_rejections();
    assert!(!refused.is_empty());
    assert_eq!(bob.titles(&world, project), Vec::<String>::new());
}

/// Bob writes in a project he isn't in, which refuses his text. Then Alice
/// adds him. What he writes from then on waits for the key she makes.
#[test]
fn a_member_added_after_a_refusal_writes_again() {
    for removed_first in [false, true] {
        let world = World::new();
        let alice = world.open(&world.disk(0xa1, 1));
        let bob = world.open(&world.disk(0xb0, 2));
        let members: &[&Device] = if removed_first { &[&bob] } else { &[] };
        let project = world.project(&alice, members);
        let _open = (
            alice.follow("tasks"),
            bob.follow("tasks"),
            bob.follow("projects"),
        );
        world.settle(&[&alice, &bob]);
        bob.db.track_upstream_rejections();
        bob.task(&world, project, "early");
        let settle = || {
            bob.client
                .advance_settle_clock(std::time::Duration::from_secs(60));
            world.settle(&[&alice, &bob]);
        };
        settle();
        if removed_first {
            alice.remove(project, &bob);
            (0..3).for_each(|_| settle());
        }
        let refused = bob.db.take_upstream_rejections().len();
        assert_eq!(refused, 1, "removed first: {removed_first}");

        alice.add(project, &bob);
        settle();
        for title in ["one", "two"] {
            bob.task(&world, project, title);
            (0..2).for_each(|_| settle());
        }
        assert!(bob.db.take_upstream_rejections().is_empty());
        assert_eq!(bob.held().len(), 2, "they wait for the key");

        alice.task(&world, project, "key");
        (0..3).for_each(|_| settle());
        assert!(bob.db.take_upstream_rejections().is_empty());
        assert_eq!(world.stored("tasks"), 3);
        assert_eq!(alice.titles(&world, project).len(), 3);
    }
}

/// Bob goes offline knowing he was removed, is added back, and writes before
/// his device hears of it.
#[test]
fn a_member_added_back_while_offline_keeps_what_it_wrote() {
    for key_made in [false, true] {
        let world = World::new();
        let alice = world.open(&world.disk(0xa1, 1));
        let mut bob = world.open(&world.disk(0xb0, 2));
        let project = world.project(&alice, &[&bob]);
        let _open = (alice.follow("tasks"), bob.follow("tasks"));
        world.settle(&[&alice, &bob]);
        bob.db.track_upstream_rejections();
        bob.task(&world, project, "early");
        world.settle(&[&bob, &alice]);
        alice.remove(project, &bob);
        for _ in 0..3 {
            bob.client
                .advance_settle_clock(std::time::Duration::from_secs(60));
            world.settle(&[&alice, &bob]);
        }
        assert_eq!(bob.db.take_upstream_rejections().len(), 1);

        bob.offline();
        alice.add(project, &bob);
        if key_made {
            alice.task(&world, project, "key");
        }
        world.settle(&[&alice]);
        bob.task(&world, project, "back");
        world.online(&mut bob);
        (0..3).for_each(|_| world.settle(&[&bob, &alice]));
        assert!(bob.db.take_upstream_rejections().is_empty());
        if !key_made {
            alice.task(&world, project, "key");
            (0..3).for_each(|_| world.settle(&[&alice, &bob]));
        }
        assert_eq!(world.stored("tasks"), 2, "key made: {key_made}");
        assert_eq!(alice.titles(&world, project).len(), 2);
    }
}

/// Contract: so is a member who had the key and wrote offline, on a device of
/// its own or in a tab, and nothing of it waits on for good.
#[test]
fn a_removed_member_with_the_key_is_told_its_offline_write_was_refused() {
    for (tab, reopened) in [(false, false), (false, true), (true, false), (true, true)] {
        let world = World::new();
        let alice = world.open(&world.disk(0xa1, 1));
        let worker = tab.then(|| world.worker(account(0xb0), 9));
        let store = MemoryStore::new();
        let disk = |node| match &worker {
            Some(worker) => world.tab(worker, &store, node),
            None => world.disk(0xb0, node),
        };
        let first = disk(2);
        let mut bob = world.open(&first);
        let project = world.project(&alice, &[&bob]);
        alice.task(&world, project, "owner");
        world.settle(&[&alice, &bob]);
        let link = |bob: &mut Device, on: bool| match &worker {
            Some(worker) => worker.relink(on.then(|| world.connect(&worker.db, worker.who))),
            None if on => world.online(bob),
            None => bob.offline(),
        };
        link(&mut bob, false);
        bob.db.track_upstream_rejections();
        bob.task(&world, project, "late");
        alice.remove(project, &bob);
        world.settle(&[&alice]);
        if reopened {
            drop(bob);
            bob = world.start(&if tab { disk(3) } else { first }, false);
            bob.db.track_upstream_rejections();
        }
        link(&mut bob, true);
        for _ in 0..3 {
            (bob.client).advance_settle_clock(std::time::Duration::from_secs(3));
            world.settle(&[&bob, &alice]);
        }
        let case = format!("tab: {tab}, reopened: {reopened}");
        assert_eq!(bob.held(), [], "{case}");
        assert_eq!(world.stored("tasks"), 1, "{case}");
        let refused = bob.db.take_upstream_rejections();
        let reasons: Vec<_> = refused.iter().map(|told| told.error.reason).collect();
        // Of a write of a tab that is closed, no other tab is told.
        let told = if tab && reopened { 0 } else { 1 };
        assert_eq!(
            reasons,
            vec![Some(Reason::AuthorizationDenied); told],
            "{case}"
        );
    }
}

/// Contract: so is a member who adds a row offline after the removal, while
/// their device also lacks a key made before it, whether or not the app reads
/// the project.
///
/// ```text
/// Alice ──new key, not delivered──removes Bob
/// Bob, offline ──adds a row──► online ──► refused
/// ```
#[test]
fn a_row_added_offline_after_a_removal_is_refused_and_told() {
    for case in 0..4 {
        let [only_creators, reads] = [1, 2].map(|bit| case & bit != 0);
        let case = format!("only creators {only_creators}, reads {reads}");
        let world = if only_creators {
            World::new()
        } else {
            World::with(&members_update())
        };
        let alice = world.open(&world.disk(0xa1, 1));
        let mut bob = world.open(&world.disk(0xb0, 2));
        let mallory = world.open(&world.disk(0xc0, 3));
        let project = world.project(&alice, &[&bob, &mallory]);
        let _alices = alice.follow("tasks");
        let open = bob.follow("tasks");
        alice.task(&world, project, "first");
        (0..3).for_each(|_| world.settle(&[&alice, &bob, &mallory]));
        bob.task(&world, project, "his");
        world.settle(&[&alice, &bob]);

        alice.client.limit_rotation_first_batch_for_test(0);
        alice.client.hold_rotation_batches_for_test(true);
        alice.client.fail_rotation_batches_for_test(1000);
        alice.client.hide_pass_writes_for_test(true);
        alice.remove(project, &mallory);
        alice.task(&world, project, "under the new key");
        (0..2).for_each(|_| world.settle(&[&alice]));
        assert_eq!(world.stored("__e2ee_space_successors"), 1, "{case}");
        (0..2).for_each(|_| world.settle(&[&bob]));
        let _open = reads.then_some(open);

        bob.offline();
        alice.remove(project, &bob);
        world.settle(&[&alice]);
        let row = bob.task(&world, project, "late");
        assert!(bob.db.take_upstream_rejections().is_empty(), "{case}");
        world.online(&mut bob);
        (0..3).for_each(|_| world.settle(&[&alice, &bob]));
        assert_eq!(bob.held(), [], "{case}");
        assert_eq!(bob.db.take_upstream_rejections().len(), 1, "{case}");
        assert!(!bob.titles(&world, project).contains(&"late".to_owned()));
        let stored = all(&world.server, Query::from("tasks")).unwrap();
        assert!(stored.iter().all(|task| task.row_uuid().0 != row), "{case}");
    }
}

/// Contract: a change to a held row goes up behind it, sealed again too, and
/// what does not depend on a held commit does not wait.
#[test]
fn only_what_depends_on_a_held_write_waits_with_it() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = world.open(&world.disk(0xb0, 2));
    let project = world.project(&alice, &[&bob]);
    let own = world.project(&bob, &[]);
    let _open = (
        alice.follow("pages"),
        bob.follow("pages"),
        bob.follow("tasks"),
    );
    world.settle(&[&alice, &bob]);
    bob.offline();
    let page = |body: &str| {
        BTreeMap::from([
            ("projectId".to_owned(), Value::Uuid(project)),
            ("body".to_owned(), text(body)),
        ])
    };
    let id = bob.write(&world, "pages", page("draft")).unwrap();
    drive(
        &world.server,
        &bob.dbs(),
        host_write(&bob.client, &bob.db, async || {
            bob.db
                .update(
                    "pages",
                    RowUuid(id),
                    BTreeMap::from([("body".to_owned(), text("draft, finished"))]),
                    Default::default(),
                )
                .await
        }),
    )
    .unwrap();
    bob.task(&world, own, "mine");
    world.online(&mut bob);
    world.settle(&[&bob, &alice]);
    assert_eq!(world.stored("tasks"), 1, "another space's write goes up");
    assert_eq!(world.stored("pages"), 0);
    assert_eq!(bob.held().len(), 2);

    alice.write(&world, "pages", page("owner")).unwrap();
    world.settle(&[&alice, &bob, &alice]);
    assert_eq!(bob.held(), []);
    let bodies = |device: &Device| {
        let mut bodies: Vec<_> = device
            .rows(&world, "pages", project)
            .iter()
            .map(|row| format!("{:?}", row.cell("body").unwrap()))
            .collect();
        bodies.sort();
        bodies
    };
    assert_eq!(bodies(&alice).len(), 2);
    assert!(
        bodies(&alice)[0].contains("draft, finished"),
        "{:?}",
        bodies(&alice)
    );
    assert_eq!(bodies(&alice), bodies(&bob));
}

/// Contract: an app may take back a waiting write, connected or not: it and
/// what was built on it leave the
/// store at once and for good, and the app is told why. What else waits goes
/// on waiting, and goes up once the key is there.
#[test]
fn a_waiting_write_can_be_discarded() {
    for online in [true, false] {
        let world = World::new();
        let alice = world.open(&world.disk(0xa1, 1));
        let disk = world.disk(0xb0, 2);
        let mut bob = world.open(&disk);
        let project = world.project(&alice, &[&bob]);
        let _open = (alice.follow("pages"), bob.follow("pages"));
        world.settle(&[&alice, &bob]);
        bob.db.track_upstream_rejections();
        bob.offline();
        let page = |body: &str| {
            BTreeMap::from([
                ("projectId".to_owned(), Value::Uuid(project)),
                ("body".to_owned(), text(body)),
            ])
        };
        let edit = |bob: &Device, page: uuid::Uuid, body: &str| {
            drive(
                &world.server,
                &bob.dbs(),
                host_write(&bob.client, &bob.db, async || {
                    let cells = BTreeMap::from([("body".to_owned(), text(body))]);
                    bob.db
                        .update("pages", RowUuid(page), cells, Default::default())
                        .await
                }),
            )
            .unwrap();
        };
        let unwanted = bob.write(&world, "pages", page("unwanted")).unwrap();
        bob.write(&world, "pages", page("kept")).unwrap();
        edit(&bob, unwanted, "unwanted, changed");
        world.online(&mut bob);
        world.settle(&[&bob, &alice]);
        let held = bob.held();
        assert_eq!(held.len(), 3, "{held:?}");
        assert_eq!(held[2].held_for, HeldFor::Dependent);
        if !online {
            bob.offline();
        }

        assert!(bob.discard(&world, held[0].id));
        assert!(!bob.discard(&world, held[0].id), "only once");
        let told: Vec<_> = bob
            .db
            .take_upstream_rejections()
            .iter()
            .map(|told| (told.seq, told.error.reason))
            .collect();
        let expected = [
            (held[0].id.time.0, Some(Reason::WriteDiscarded)),
            (held[2].id.time.0, Some(Reason::PredecessorRejected)),
        ];
        assert_eq!(told, expected);
        assert_eq!(bob.rows(&world, "pages", project).len(), 1);

        // Closed right after: the discarded writes do not come back.
        drop(bob);
        let bob = world.open(&disk);
        let _open = (_open, bob.follow("pages"));
        world.settle(&[&bob, &alice]);
        assert_eq!(bob.held().len(), 1);
        alice.write(&world, "pages", page("owner")).unwrap();
        world.settle(&[&alice, &bob, &alice]);
        assert_eq!(bob.held(), []);
        assert_eq!(world.stored("pages"), 2);
        assert_eq!(alice.rows(&world, "pages", project).len(), 2);
        assert_eq!(bob.rows(&world, "pages", project).len(), 2);
    }
}

/// A browser of `who` on `world`: its worker, what its tabs share, and them.
struct Browser {
    worker: Option<Rc<Worker>>,
    store: MemoryStore,
    tabs: Vec<Device>,
}

impl Browser {
    fn open(world: &World, who: u8, node: u8) -> Self {
        let (worker, store) = (world.worker(account(who), node), MemoryStore::new());
        let first = world.open(&world.tab(&worker, &store, node + 1));
        let second = world.open(&world.tab(&worker, &store, node + 2));
        Self {
            worker: Some(worker),
            store,
            tabs: vec![first, second],
        }
    }

    fn worker(&self) -> &Rc<Worker> {
        self.worker.as_ref().unwrap()
    }

    fn offline(&self) {
        self.worker().relink(None);
    }

    fn online(&self, world: &World) {
        self.worker()
            .relink(Some(world.connect(&self.worker().db, self.worker().who)));
    }

    /// The worker starts again, under tabs that stay.
    fn restart(&mut self, world: &World) {
        self.offline();
        for tab in &mut self.tabs {
            tab.cut();
            tab.worker = None;
        }
        let Ok(old) = Rc::try_unwrap(self.worker.take().unwrap()) else {
            panic!("something else holds the old worker");
        };
        let Worker {
            who, node, path, ..
        } = old;
        let worker = world.start_worker(who, path, node);
        for tab in &mut self.tabs {
            tab.link = Some(tab_link(&tab.db, &worker, TAB_FEATURES));
            tab.worker = Some(worker.clone());
        }
        self.worker = Some(worker);
    }
}

/// Contract: what a browser's tabs write before the space has its key waits
/// in their worker, each tab sees it waiting, and it goes up sealed under
/// the space's key once that is there. It does not matter which tab wrote,
/// whether that one is still open, or whether the worker started again.
///
/// ```text
/// tab 1 ──write──► worker holds it ──asks──► tab 1, tab 2
/// Alice's key ──► a tab seals it again ──► worker ──► server
/// ```
#[test]
fn a_tabs_writes_wait_in_its_worker() {
    for (closed, restarted) in [(false, false), (true, false), (false, true), (true, true)] {
        let case = format!("closed {closed}, restarted {restarted}");
        let world = World::new();
        let alice = world.open(&world.disk(0xa1, 1));
        let mut bob = Browser::open(&world, 0xb0, 10);
        let project = world.project(&alice, &[&bob.tabs[0]]);
        let _open = (alice.follow("tasks"), alice.follow("pages"));
        let all = |bob: &Browser| {
            let mut devices: Vec<&Device> = bob.tabs.iter().collect();
            devices.push(&alice);
            world.settle(&devices);
        };
        for tab in &bob.tabs {
            std::mem::forget((tab.follow("tasks"), tab.follow("pages")));
        }
        all(&bob);
        bob.offline();
        bob.tabs[0].task(&world, project, "one");
        bob.tabs[0].task(&world, project, "two");
        // Too large to travel inline.
        let body = "long ".repeat(20_000);
        let cells = BTreeMap::from([
            ("projectId".to_owned(), Value::Uuid(project)),
            ("body".to_owned(), text(&body)),
        ]);
        bob.tabs[0].write(&world, "pages", cells).unwrap();
        all(&bob);
        bob.online(&world);
        all(&bob);
        assert_eq!(world.stored("tasks") + world.stored("pages"), 0, "{case}");
        for tab in &bob.tabs {
            let held = tab.held();
            assert_eq!(held.len(), 3, "{case}: {held:?}");
            assert!(
                held.iter()
                    .all(|held| matches!(held.held_for, HeldFor::Key(_))),
                "{case}: {held:?}"
            );
        }
        if closed {
            drop(bob.tabs.remove(0));
        }
        if restarted {
            bob.restart(&world);
        }
        all(&bob);
        assert_eq!(world.stored("tasks") + world.stored("pages"), 0, "{case}");

        alice.task(&world, project, "owner");
        all(&bob);
        all(&bob);
        for tab in &bob.tabs {
            assert_eq!(tab.held(), [], "{case}");
            assert_eq!(
                tab.titles(&world, project),
                ["one", "owner", "two"],
                "{case}"
            );
        }
        assert_eq!(
            alice.titles(&world, project),
            ["one", "owner", "two"],
            "{case}"
        );
        let pages = alice.rows(&world, "pages", project);
        assert!(pages[0].cell("body") == Some(text(&body)), "{case}");
    }
}

/// Contract: a transaction that also edits a row its worker lacks (the
/// browser's store was cleared under an open tab) waits and is sealed again
/// there as in a worker that holds the row, also if the worker starts again.
///
/// ```text
/// tab ──{ edit a page, first page of a new project }──► new worker, empty:
///     holds it unapplied ──► Alice's key ──► sealed again ──► server
/// ```
#[test]
fn a_write_waits_in_a_worker_that_lacks_a_row_it_edits() {
    for restarted in [false, true] {
        let case = format!("restarted {restarted}");
        let world = World::new();
        let alice = world.open(&world.disk(0xa1, 1));
        let mut bob = Browser::open(&world, 0xb0, 10);
        let old = world.project(&alice, &[&bob.tabs[0]]);
        let new = world.project(&alice, &[&bob.tabs[0]]);
        let _open = (alice.follow("pages"), bob.tabs[0].follow("pages"));
        let page = |project: uuid::Uuid, body: &str| {
            BTreeMap::from([
                ("projectId".to_owned(), Value::Uuid(project)),
                ("body".to_owned(), text(body)),
            ])
        };
        let edited = alice.write(&world, "pages", page(old, "draft")).unwrap();
        world.settle(&[&alice, &bob.tabs[0]]);
        assert_eq!(bob.tabs[0].rows(&world, "pages", old).len(), 1);

        // The tab writes while its worker is gone; the next one is empty.
        bob.offline();
        drop(bob.tabs.pop());
        world.settle(&[&bob.tabs[0]]);
        let tab = &mut bob.tabs[0];
        tab.cut();
        // Too large to travel inline.
        let long = "long ".repeat(20_000);
        let id = OpenTransactionId::new();
        drive(&world.server, &[&tab.db], async {
            tab.db.begin_mergeable(id).await?;
            let tx = tab.db.tx_ref(id);
            host_write(&tab.client, &tab.db, async || {
                let body = BTreeMap::from([("body".to_owned(), text("edited"))]);
                tx.update("pages", RowUuid(edited), body, Default::default())
                    .await
            })
            .await?;
            host_write(&tab.client, &tab.db, async || {
                tx.insert("pages", page(new, &long), Default::default())
                    .await
            })
            .await?;
            tab.db.commit_mergeable_handle(id).await?;
            Ok::<_, ClientError>(())
        })
        .unwrap();
        let empty = world.worker(account(0xb0), 20);
        empty.relink(None);
        tab.link = Some(tab_link(&tab.db, &empty, TAB_FEATURES));
        tab.worker = Some(empty.clone());
        bob.worker = Some(empty);
        world.settle(&[&bob.tabs[0]]);
        assert!(bob.worker().db.pending_upload_count() > 0, "{case}");
        assert_eq!(count(&bob.worker().db, "pages"), 0, "{case}: not applied");
        if restarted {
            bob.restart(&world);
        }
        bob.online(&world);
        world.settle(&[&bob.tabs[0], &alice]);
        let held = bob.tabs[0].held();
        assert_eq!(held.len(), 1, "{case}: {held:?}");
        assert_eq!(world.stored("pages"), 1, "{case}");

        alice.write(&world, "pages", page(new, "owner")).unwrap();
        for _ in 0..2 {
            world.settle(&[&bob.tabs[0], &alice]);
        }
        assert_eq!(bob.tabs[0].held(), [], "{case}");
        for device in [&bob.tabs[0], &alice] {
            let bodies = |project| {
                let rows = device.rows(&world, "pages", project);
                let mut bodies: Vec<_> = rows.iter().map(|row| row.cell("body")).collect();
                bodies.sort_by_key(|body| format!("{body:?}"));
                bodies
            };
            assert_eq!(bodies(old), [Some(text("edited"))], "{case}");
            assert!(
                bodies(new) == [Some(text(&long)), Some(text("owner"))],
                "{case}"
            );
        }
    }
}

/// Contract: a tab never calls what another tab wrote unreadable for good
/// while it only waits: the key it is sealed under was refused, and it goes
/// up sealed under the space's key.
///
/// ```text
/// tab 1 ──its key, task──► worker ──key──► server: refused
///                                 └─task─► tab 2: key pending, never invalid
/// ```
#[test]
fn a_tab_calls_no_waiting_write_invalid() {
    for turns in [0, 3] {
        let world = World::new();
        let alice = world.open(&world.disk(0xa1, 1));
        let bob = Browser::open(&world, 0xb0, 10);
        let project = world.project(&alice, &[&bob.tabs[0]]);
        let all = || world.settle(&[&bob.tabs[0], &bob.tabs[1], &alice]);
        let _open = [&alice, &bob.tabs[0], &bob.tabs[1]].map(|device| device.follow("tasks"));
        all();
        bob.offline();
        bob.tabs[0].task(&world, project, "waits");
        world.settle(&[&bob.tabs[0], &bob.tabs[1]]);
        alice.task(&world, project, "owner");
        world.settle(&[&alice]);
        bob.online(&world);
        for _ in 0..turns {
            for db in [
                &bob.tabs[0].db,
                &bob.worker().db,
                &world.server,
                &bob.worker().db,
            ] {
                block_on(db.tick()).unwrap();
            }
        }
        for _ in 0..3 {
            bob.tabs[1].rows(&world, "tasks", project);
            all();
        }
        for device in [&bob.tabs[0], &bob.tabs[1], &alice] {
            assert_eq!(device.titles(&world, project), ["owner", "waits"]);
            let told = device.told.take();
            let invalid = told.iter().find(|told| {
                matches!(told, Report::Unreadable(told) if told.code == UnreadableCode::InvalidCiphertext)
            });
            assert_eq!(invalid, None, "after {turns} turns");
        }
    }
}

/// Contract: a large text that waits goes up although another tab edited its
/// row meanwhile, and so does all its tab writes after it, also if the
/// worker starts again and the tab sends it once more.
///
/// ```text
/// tab 1 ──long page──► worker holds it ◄──edit── tab 2
/// Alice's key ──► a tab seals both again ──► worker ──► server
/// ```
#[test]
fn a_large_text_waits_with_another_tabs_edit_of_it() {
    for (offline, restarted) in [(false, false), (false, true), (true, true)] {
        let case = format!("offline {offline}, restarted {restarted}");
        let world = World::new();
        let alice = world.open(&world.disk(0xa1, 1));
        let mut bob = Browser::open(&world, 0xb0, 10);
        let project = world.project(&alice, &[&bob.tabs[0]]);
        let _open = [&alice, &bob.tabs[0], &bob.tabs[1]].map(|device| device.follow("pages"));
        let all = |bob: &Browser| world.settle(&[&bob.tabs[0], &bob.tabs[1], &alice]);
        let page = |body: &str| {
            BTreeMap::from([
                ("projectId".to_owned(), Value::Uuid(project)),
                ("body".to_owned(), text(body)),
            ])
        };
        all(&bob);
        if offline {
            bob.offline();
        }
        let long = "long ".repeat(33_000);
        let id = bob.tabs[0].write(&world, "pages", page(&long)).unwrap();
        all(&bob);
        let tab = &bob.tabs[1];
        let edit = BTreeMap::from([("body".to_owned(), text("edited"))]);
        drive(
            &world.server,
            &tab.dbs(),
            host_write(&tab.client, &tab.db, async || {
                tab.db
                    .update("pages", RowUuid(id), edit.clone(), Default::default())
                    .await
            }),
        )
        .unwrap();
        all(&bob);
        if restarted {
            bob.restart(&world);
            if offline {
                bob.offline();
            }
        }
        bob.tabs[0].write(&world, "pages", page("after")).unwrap();
        all(&bob);
        if offline {
            bob.online(&world);
            all(&bob);
        }
        assert_eq!(world.stored("pages"), 0, "{case}");

        alice.write(&world, "pages", page("owner")).unwrap();
        for _ in 0..3 {
            all(&bob);
        }
        for device in [&alice, &bob.tabs[0], &bob.tabs[1]] {
            assert_eq!(device.held(), [], "{case}");
            let rows = device.rows(&world, "pages", project);
            let mut bodies: Vec<_> = rows.iter().map(|row| row.cell("body")).collect();
            bodies.sort_by_key(|body| format!("{body:?}"));
            let expected = ["after", "edited", "owner"].map(|body| Some(text(body)));
            assert!(bodies == expected, "{case}: {} rows", rows.len());
        }
        for tab in &bob.tabs {
            assert_eq!(
                block_on(tab.db.large_value_nodes_for_test()).unwrap().0,
                0,
                "{case}"
            );
        }
    }
}

/// Contract: a large text that is sealed again leaves nothing stored once
/// the server refused it.
///
/// ```text
/// Bob ──long page──► waits; Alice's key ──► Bob seals it again
/// Bob ──► server: only the project's creator adds pages ──► refused
/// ```
#[test]
fn a_refused_large_text_that_was_sealed_again_is_not_kept() {
    let mut json = own_permissions();
    json["tables"]["pages"]["insert"] =
        json!("exists projects(id = this.projectId, $createdBy = session.user)");
    let world = World::with(&json.to_string());
    let alice = world.open(&world.disk(0xa1, 1));
    let bob = world.open(&world.disk(0xb0, 2));
    bob.db.track_upstream_rejections();
    let project = world.project(&alice, &[&bob]);
    let _open = [&alice, &bob].map(|device| device.follow("pages"));
    let page = |body: &str| {
        BTreeMap::from([
            ("projectId".to_owned(), Value::Uuid(project)),
            ("body".to_owned(), text(body)),
        ])
    };
    world.settle(&[&alice, &bob]);
    bob.write(&world, "pages", page(&"long ".repeat(33_000)))
        .unwrap();
    world.settle(&[&alice, &bob]);
    assert_eq!(bob.held().len(), 1);
    let nodes = || block_on(bob.db.large_value_nodes_for_test()).unwrap().0;
    assert!(nodes() > 0, "it waits with its text");

    alice.write(&world, "pages", page("owner")).unwrap();
    world.settle(&[&alice, &bob]);
    assert_eq!(bob.held(), []);
    assert_eq!(bob.db.take_upstream_rejections().len(), 1);
    assert_eq!(world.stored("pages"), 1);
    assert_eq!(nodes(), 0);
}

/// Contract: a tab's new row under a key that was checked does not need the
/// tab again: one that closes right after it wrote leaves nothing behind.
/// One stored offline waits for the check, which the next tab makes.
#[test]
fn a_write_of_a_tab_that_closes_goes_up_with_the_next_tab() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = Browser::open(&world, 0xb0, 10);
    let project = world.project(&alice, &[&bob.tabs[0]]);
    let _open = (alice.follow("tasks"), bob.tabs[0].follow("tasks"));
    alice.task(&world, project, "owner");
    world.settle(&[&alice, &bob.tabs[0]]);
    assert_eq!(bob.tabs[0].titles(&world, project), ["owner"]);
    let mut closing = world.open(&world.tab(bob.worker(), &bob.store, 13));
    // It watches the project's members from its first write on, so the check
    // of the second lasts.
    for _ in 0..2 {
        closing.task(&world, project, "checked");
        world.settle(&[&alice, &closing]);
    }
    assert_eq!(world.stored("tasks"), 3);
    assert_eq!(closing.held(), []);
    closing.task(&world, project, "checked");
    block_on(closing.db.tick()).unwrap();
    block_on(bob.worker().db.tick()).unwrap();
    assert_eq!(closing.held(), []);
    closing.cut();
    drop(closing);
    pump(&world.server, &bob.worker().db);
    assert_eq!(world.stored("tasks"), 4);

    bob.offline();
    bob.tabs[0].task(&world, project, "last");
    block_on(bob.tabs[0].db.tick()).unwrap();
    block_on(bob.worker().db.tick()).unwrap();
    bob.tabs.clear();
    bob.online(&world);
    pump(&world.server, &bob.worker().db);
    // Only a tab can tell whether the key is still the one to use.
    assert_eq!(world.stored("tasks"), 4);
    let next = world.open(&world.tab(bob.worker(), &bob.store, 14));
    world.settle(&[&alice, &next]);
    assert_eq!(world.stored("tasks"), 5);
    world.settle(&[&alice]);
    assert_eq!(
        alice.titles(&world, project),
        ["checked", "checked", "checked", "last", "owner"]
    );
}

/// Contract: a new row whose tab closes while its key is still to be checked
/// stays on the device, and goes up with the next tab.
#[test]
fn a_new_row_whose_key_was_not_checked_goes_up_with_the_next_tab() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = Browser::open(&world, 0xb0, 10);
    let project = world.project(&alice, &[&bob.tabs[0]]);
    let _open = (alice.follow("tasks"), bob.tabs[0].follow("tasks"));
    alice.task(&world, project, "owner");
    world.settle(&[&alice, &bob.tabs[0]]);
    assert_eq!(bob.tabs[0].titles(&world, project), ["owner"]);
    bob.tabs.clear();

    let mut closing = world.open(&world.tab(bob.worker(), &bob.store, 13));
    let insert = (closing.db).insert("tasks", task(project, "last"), Default::default());
    block_on(insert).unwrap();
    block_on(closing.db.tick()).unwrap();
    block_on(bob.worker().db.tick()).unwrap();
    closing.cut();
    drop(closing);
    pump(&world.server, &bob.worker().db);
    assert_eq!(world.stored("tasks"), 1);

    let next = world.open(&world.tab(bob.worker(), &bob.store, 14));
    world.settle(&[&alice, &next]);
    assert_eq!(next.held(), []);
    assert_eq!(world.stored("tasks"), 2);
    assert_eq!(alice.titles(&world, project), ["last", "owner"]);
}

/// Contract: a key made here for a first write is not told as a write that
/// waits, also where nothing has the app's encryption, after a restart too.
///
/// Bob's tab ──key, task──► worker: 2 commits wait, 1 of them his
#[test]
fn a_key_made_for_a_first_write_is_not_counted_as_a_waiting_write() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = Browser::open(&world, 0xb0, 10);
    let project = world.project(&alice, &[&bob.tabs[0]]);
    let _open = (alice.follow("tasks"), bob.tabs[0].follow("tasks"));
    world.settle(&[&alice, &bob.tabs[0]]);
    bob.offline();
    bob.tabs[0].task(&world, project, "his");
    world.settle(&[&bob.tabs[0]]);

    let counts = |db: &Db| {
        let told = db.upload_status();
        assert_eq!(told.pending, db.pending_upload_ids().len());
        assert_eq!(told.oldest_pending_at.is_some(), told.pending > 0);
        (db.pending_upload_count(), told.pending)
    };
    assert_eq!(counts(&bob.tabs[0].db), (2, 1), "in the tab");
    assert_eq!(counts(&bob.worker().db), (2, 1), "in the worker");
    bob.restart(&world);
    assert_eq!(counts(&bob.worker().db), (2, 1), "after a restart");

    bob.online(&world);
    alice.task(&world, project, "owner");
    for _ in 0..2 {
        world.settle(&[&bob.tabs[0], &alice]);
    }
    assert_eq!(counts(&bob.worker().db), (0, 0));
    assert_eq!(alice.titles(&world, project), ["his", "owner"]);
}

/// Contract: any tab may discard a waiting write of its browser, connected
/// or not. Every tab stops showing it, and what else waits goes on.
#[test]
fn a_tab_discards_a_write_its_worker_holds() {
    for online in [true, false] {
        let world = World::new();
        let alice = world.open(&world.disk(0xa1, 1));
        let bob = Browser::open(&world, 0xb0, 10);
        let project = world.project(&alice, &[&bob.tabs[0]]);
        let _open = (
            alice.follow("tasks"),
            bob.tabs[0].follow("tasks"),
            bob.tabs[1].follow("tasks"),
        );
        let all = || world.settle(&[&bob.tabs[0], &bob.tabs[1], &alice]);
        all();
        bob.offline();
        bob.tabs[0].task(&world, project, "unwanted");
        bob.tabs[0].task(&world, project, "kept");
        bob.online(&world);
        all();
        assert_eq!(bob.tabs[1].held().len(), 2);
        if !online {
            bob.offline();
        }
        let unwanted = bob.tabs[1].held()[0].id;
        assert!(bob.tabs[1].discard(&world, unwanted));
        assert!(!bob.tabs[1].discard(&world, unwanted), "only once");
        all();
        for tab in &bob.tabs {
            assert_eq!(tab.held().len(), 1);
            assert_eq!(tab.titles(&world, project), ["kept"], "online {online}");
        }
        if !online {
            bob.online(&world);
        }
        alice.task(&world, project, "owner");
        all();
        all();
        assert_eq!(alice.titles(&world, project), ["kept", "owner"]);
    }
}

/// Contract: a tab told that a write is discarded can rely on it, wherever
/// the worker was when it started again: it did not hear of it yet, or did
/// it and could not say so.
///
/// ```text
/// tab ──discard──► worker ✗ ... worker' ◄──discard again── tab ──► done
/// ```
#[test]
fn a_discard_outlasts_a_restart_of_the_worker() {
    for turns in 0..4 {
        let world = World::new();
        let alice = world.open(&world.disk(0xa1, 1));
        let mut bob = Browser::open(&world, 0xb0, 10);
        let project = world.project(&alice, &[&bob.tabs[0]]);
        let _open = (alice.follow("tasks"), bob.tabs[0].follow("tasks"));
        world.settle(&[&bob.tabs[0], &alice]);
        bob.tabs[0].task(&world, project, "unwanted");
        world.settle(&[&bob.tabs[0]]);
        bob.offline();

        let db = bob.tabs[0].db.clone();
        let unwanted = db.held_uploads()[0].id;
        let mut discard = std::pin::pin!(db.discard_held_upload(unwanted));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(discard.as_mut().poll(&mut cx).is_pending());
        for turn in 0..turns {
            let db = [&*db, &bob.worker().db][turn % 2];
            block_on(db.tick()).unwrap();
        }
        bob.restart(&world);
        let discarded = drive(&world.server, &bob.tabs[0].dbs(), discard).unwrap();
        assert!(discarded, "after {turns} turns");
        assert_eq!(bob.tabs[0].held(), []);
        assert_eq!(bob.tabs[0].titles(&world, project), Vec::<String>::new());

        alice.task(&world, project, "owner");
        world.settle(&[&bob.tabs[0], &alice, &bob.tabs[0]]);
        assert_eq!(alice.titles(&world, project), ["owner"]);
    }
}

/// Contract: a tab of an earlier version, which cannot say what becomes of
/// a held write, is not left waiting: its writes go up as before.
#[test]
fn an_older_tabs_writes_go_up_unasked() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = Browser::open(&world, 0xb0, 10);
    let project = world.project(&alice, &[&bob.tabs[0]]);
    alice.task(&world, project, "owner");
    world.settle(&[&alice, &bob.tabs[0]]);
    bob.tabs.truncate(1);
    let older = TAB_FEATURES & !jazz::wire::FEATURE_HOLDS_UPLOADS;
    bob.tabs[0].cut();
    bob.tabs[0].link = Some(tab_link(&bob.tabs[0].db, bob.worker(), older));
    let _open = bob.tabs[0].follow("tasks");
    world.settle(&[&bob.tabs[0]]);
    bob.tabs[0].task(&world, project, "older");
    world.settle(&[&bob.tabs[0]]);
    assert_eq!(world.stored("tasks"), 2);
}

/// Contract: once a device's keys are erased, what it wrote under a key
/// nobody else was sent never goes up.
#[test]
fn writes_whose_key_was_erased_never_go_up() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = world.open(&world.disk(0xb0, 2));
    let project = world.project(&alice, &[&bob]);
    bob.offline();
    bob.task(&world, project, "lost");
    block_on(bob.client.wipe()).unwrap();
    world.online(&mut bob);
    bob.db.recheck_held_uploads();
    world.settle(&[&bob, &alice]);
    assert_eq!(world.stored("tasks"), 0);
    let held = bob.held();
    assert!(
        matches!(&held[..], [held] if held.held_for == HeldFor::UnknownKey),
        "{held:?}"
    );
}

/// Contract: a device whose verified account a pass dropped verifies it
/// again by itself, and what waited for a key goes up.
#[test]
fn a_dropped_account_does_not_keep_writes_waiting() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let bob = world.open(&world.disk(0xb0, 2));
    let project = world.project(&alice, &[&bob]);
    bob.task(&world, project, "waits");
    world.settle(&[&bob]);
    assert_eq!(bob.held().len(), 1);
    bob.client.contradict_account_for_test();
    alice.task(&world, project, "owner");
    let since = std::time::Instant::now();
    while !bob.held().is_empty() {
        assert!(since.elapsed().as_secs() < 40, "{:?}", bob.runtime.state());
        world.settle(&[&alice, &bob]);
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(world.stored("tasks"), 2);
}

struct Random(u64);

impl Random {
    fn below(&mut self, end: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 33) as usize % end
    }
}

/// One device of [`any_order`]: its disk outlives its sessions.
struct Seat {
    disk: Disk,
    device: Option<Device>,
    pages: Vec<uuid::Uuid>,
}

impl Seat {
    fn device(&self) -> &Device {
        self.device.as_ref().unwrap()
    }
}

/// Starts the tabs' worker again, as it is killed: under tabs that stay.
fn restart_worker(world: &World, seats: &mut [Seat]) {
    let mut worker = None;
    for seat in &mut *seats {
        if let Some(old) = seat.disk.worker.take() {
            let device = seat.device.as_mut().unwrap();
            device.cut();
            device.worker = None;
            let online = old.link.borrow().is_some();
            worker = Some((online, old));
        }
    }
    let (online, old) = worker.unwrap();
    let Ok(old) = Rc::try_unwrap(old) else {
        panic!("something else holds the old worker");
    };
    let Worker {
        who, node, path, ..
    } = old;
    let worker = world.start_worker(who, path, node);
    if !online {
        worker.relink(None);
    }
    for seat in &mut *seats {
        if seat.disk.path == PathBuf::new() {
            seat.disk.worker = Some(worker.clone());
            let device = seat.device.as_mut().unwrap();
            device.link = Some(tab_link(&device.db, &worker, TAB_FEATURES));
            device.worker = Some(worker.clone());
        }
    }
}

/// Opens another device of `first`'s account, which that one approves.
fn second_device(world: &World, first: &Device, disk: &Disk) -> Device {
    let second = world.start(disk, true);
    let dbs: Vec<&Db> = (first.dbs().into_iter()).chain(second.dbs()).collect();
    let ensure = || {
        let status = second.client.ensure_account(&second.db);
        drive(&world.server, &dbs, status).unwrap()
    };
    assert_eq!(ensure(), AccountStatus::AwaitingApproval);
    let id = second.client.device().unwrap().id.clone();
    let challenge = first.client.challenge_device(&first.db, &id);
    let pending = drive(&world.server, &dbs, challenge).unwrap();
    let answer = second.client.answer_challenge(&second.db);
    let shown = drive(&world.server, &dbs, answer).unwrap();
    let approval = first.client.approve_device(&first.db, &pending, &shown);
    drive(&world.server, &dbs, approval).unwrap();
    assert_eq!(ensure(), AccountStatus::Active);
    second
}

/// Runs `steps` random writes, connection changes, restarts and single
/// message exchanges on four devices of three accounts in one new space,
/// then lets one of them never come back, and checks that the others can
/// open every row the server accepted, none of them after a repair.
/// With `discards`, the app also takes back a waiting write now and then,
/// which then never reaches the server. Returns how many commits were ever
/// seen waiting.
fn any_order(seed: u64, steps: usize, discards: bool, tabs: bool) -> usize {
    order_of(seed, steps, discards, tabs, false)
}

/// As [`any_order`]; with `unseen`, every member may update the project, and
/// some write it anew with a task in one transaction, whether their device
/// has loaded it or not.
fn order_of(seed: u64, steps: usize, discards: bool, tabs: bool, unseen: bool) -> usize {
    let world = if unseen {
        World::with(&members_update())
    } else {
        World::new()
    };
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut seats: Vec<Seat> = [(0xa1, 1), (0xb0, 2), (0xc0, 3), (0xa1, 4)]
        .into_iter()
        .map(|(who, node)| Seat {
            disk: world.disk(who, node),
            device: None,
            pages: Vec::new(),
        })
        .collect();
    if tabs {
        // Two tabs of Bob's browser, in place of his device and Alice's phone.
        let (worker, store) = (world.worker(account(0xb0), 9), MemoryStore::new());
        for (seat, node) in [(1, 2), (3, 4)] {
            seats[seat].disk = world.tab(&worker, &store, node);
        }
    }
    for seat in &mut seats[..3] {
        seat.device = Some(world.open(&seat.disk));
    }
    if tabs {
        seats[3].device = Some(world.open(&seats[3].disk));
    } else {
        let phone = second_device(&world, seats[0].device(), &seats[3].disk);
        seats[3].device = Some(phone);
    }
    // Each step takes the same time everywhere: how fast a machine is must not
    // decide which retry comes before which step. Held ahead of the real time,
    // by which preparing a write ends too.
    let hold = |device: &Device| {
        (device.client).advance_settle_clock(std::time::Duration::from_secs(600));
    };
    seats.iter().for_each(|seat| hold(seat.device()));
    if unseen {
        // They have the project's ID from elsewhere, not the project.
        for seat in &mut seats[1..] {
            seat.device.as_mut().unwrap().offline();
        }
    }
    let project = {
        let devices: Vec<&Device> = seats.iter().map(Seat::device).collect();
        // Carol joins later, at some step.
        let project = world.project(devices[0], &[devices[1]]);
        world.settle(&devices);
        project
    };
    let joins = random.below(steps);
    let mut repairs: Vec<Report> = Vec::new();
    let mut waited = 0;
    let mut written = 0;
    let mut discarded: Vec<(String, RowUuid)> = Vec::new();
    let mut reports = |device: &Device| {
        let told = device.told.take().into_iter();
        repairs.extend(told.filter(|told| matches!(told, Report::RowUnreadableToOthers { .. })));
    };
    // How long each step takes comes from the seed, by a generator of its own:
    // the steps themselves stay as they were.
    let mut pace = Random(seed.wrapping_mul(0xd134_2543_de82_ef95) | 1);
    for step in 0..steps {
        let took = [0, 100, 700, 2_000, 5_000, 30_000][pace.below(6)];
        for seat in &seats {
            (seat.device().client).advance_settle_clock(std::time::Duration::from_millis(took));
        }
        if step == joins {
            seats[0].device().add(project, seats[2].device());
        }
        let at = random.below(seats.len());
        if tabs && step % 13 == 12 {
            restart_worker(&world, &mut seats);
        }
        let seat = &mut seats[at];
        if discards && step % 5 == 4 {
            let device = seat.device();
            let held = device.held();
            if let Some(first) = held.get(step % held.len().max(1)) {
                assert!(device.discard(&world, first.id), "seed {seed}");
                let left: Vec<TxId> = device.held().iter().map(|held| held.id).collect();
                for held in held.into_iter().filter(|held| !left.contains(&held.id)) {
                    let tasks = held
                        .rows
                        .into_iter()
                        .filter(|(table, _)| table.starts_with("tasks"));
                    discarded.extend(tasks);
                }
            }
        }
        match random.below(12) {
            0..2 if unseen => {
                let title = format!("{at}-{step}, with its project");
                let stored = seat
                    .device()
                    .project_and_task(&world, project, &title, None);
                written += usize::from(stored.is_ok());
            }
            0..2 => {
                let device = seat.device();
                let title = format!("{at}-{step}");
                written += usize::from(
                    device
                        .wrote(&world, async || {
                            let task = task(project, &title);
                            device.db.insert("tasks", task, Default::default()).await
                        })
                        .is_ok(),
                );
            }
            // A strict transaction that read the tasks first.
            2 => {
                let device = seat.device();
                let stored = device.wrote(&world, async || {
                    let id = OpenTransactionId::new();
                    device.db.begin_serializable(id).await?;
                    let tx = device.db.tx_ref(id);
                    for title in ["first", "second"] {
                        let title = format!("{at}-{step}, {title}");
                        let task = task(project, &title);
                        if let Err(error) = tx.insert("tasks", task, Default::default()).await {
                            device.db.abandon_transaction_handle(id)?;
                            return Err(error);
                        }
                    }
                    device.db.commit_serializable_handle(id).await.map(drop)
                });
                written += 2 * usize::from(stored.is_ok());
            }
            3 => {
                // Some too large to travel inline.
                let body = format!("{at}-{step}").repeat([1, 1, 20_000][random.below(3)]);
                let cells = BTreeMap::from([
                    ("projectId".to_owned(), Value::Uuid(project)),
                    ("body".to_owned(), text(&body)),
                ]);
                let id = uuid::Uuid::now_v7();
                let device = seat.device();
                let stored = device.wrote(&world, async || {
                    let (row, cells) = (RowUuid(id), cells.clone());
                    device
                        .db
                        .upsert("pages", row, cells, Default::default())
                        .await
                });
                if stored.is_ok() {
                    seat.pages.push(id);
                }
            }
            4 if !seat.pages.is_empty() => {
                let page = seat.pages[random.below(seat.pages.len())];
                let device = seat.device();
                let cells =
                    BTreeMap::from([("body".to_owned(), text(&format!("{at}-{step}, changed")))]);
                let _ = device.wrote(&world, async || {
                    let row = RowUuid(page);
                    device
                        .db
                        .update("pages", row, cells.clone(), Default::default())
                        .await
                });
            }
            5 => {
                let device = seat.device.as_mut().unwrap();
                if world.connected(device) {
                    device.offline();
                } else {
                    world.online(device);
                }
            }
            6 => {
                // The app is killed: what is in flight either way is lost.
                let online = random.below(2) == 0;
                let device = seat.device.take().unwrap();
                reports(&device);
                drop(device);
                seat.device = Some(world.start(&seat.disk, online));
                hold(seat.device());
            }
            7 => block_on(world.server.tick()).unwrap(),
            _ => {
                for _ in 0..=random.below(6) {
                    let device = seat.device();
                    device.drive();
                    block_on(device.db.tick()).unwrap();
                    if let Some(worker) = &device.worker {
                        block_on(worker.db.tick()).unwrap();
                    }
                    if random.below(2) == 0 {
                        block_on(world.server.tick()).unwrap();
                    }
                }
            }
        }
        waited = waited.max(seats.iter().map(|seat| seat.device().held().len()).sum());
    }
    // One of the devices never comes back; the creator has another left.
    let gone = if tabs {
        1 + random.below(3)
    } else {
        random.below(seats.len())
    };
    let left = seats.remove(gone);
    reports(left.device());
    let holds = |device: &Device, root: &str| {
        (device.client).with_held(|held| held.spaces().iter().any(|space| space.root_id() == root))
    };
    let first = all(&world.server, Query::from("__e2ee_spaces")).unwrap();
    let first = first.iter().min_by_key(|root| root.seq().seq);
    let first = first.map(|root| root.row_uuid().0.to_string());
    let key_gone = world.stored("__e2ee_space_deliveries") == 0
        && first.is_some_and(|root| {
            holds(left.device(), &root) && !seats.iter().any(|seat| holds(seat.device(), &root))
        });
    drop(left);
    if key_gone {
        // The space's key went with it, but no row did.
        assert_eq!((world.stored("tasks"), world.stored("pages")), (0, 0));
        return waited;
    }
    for seat in &mut seats {
        let device = seat.device.as_mut().unwrap();
        if !world.connected(device) {
            world.online(device);
        }
    }
    if tabs {
        // A tab whose read of the account is older than what another tab of
        // its browser verified since is refused until it is opened again.
        let devices: Vec<&Device> = seats.iter().map(Seat::device).collect();
        world.settle(&devices);
        for seat in &mut seats {
            let refused = seat.device().runtime.state()["error"].is_string();
            if refused && seat.disk.worker.is_some() {
                reports(seat.device());
                seat.device = None;
                seat.device = Some(world.open(&seat.disk));
            }
        }
    }
    let creator = seats
        .iter()
        .position(|seat| seat.disk.who == account(0xa1))
        .unwrap();
    let devices: Vec<&Device> = seats.iter().map(Seat::device).collect();
    let _open: Vec<_> = devices
        .iter()
        .flat_map(|device| [device.follow("tasks"), device.follow("pages")])
        .collect();
    // Settling takes little real time, so what waits on the clock is stepped.
    let settle = || {
        for device in &devices {
            (device.client).advance_settle_clock(std::time::Duration::from_secs(3));
        }
        world.settle(&devices);
    };
    for _ in 0..3 {
        settle();
    }
    devices[creator].task(&world, project, "owner");
    // Retries wait longer each time, on the clock.
    let since = std::time::Instant::now();
    for _ in 0..4 {
        settle();
    }
    while devices.iter().any(|device| !device.held().is_empty())
        && since.elapsed() < std::time::Duration::from_secs(60)
    {
        settle();
    }
    if std::env::var("JAZZ_E2EE_ORDERS").is_ok() {
        eprintln!("seed {seed}: settled after {:?}", since.elapsed());
    }
    // Carol may become a member while a transaction that writes the project is
    // on its way: her device looked, was shown neither the project nor its
    // key, and sent its own with the task. Only the server could tell.
    let raced: Vec<RowUuid> = {
        let carol = Value::Uuid(account(0xc0).account_id().unwrap().0);
        let roots = all(&world.server, Query::from("__e2ee_spaces")).unwrap();
        let first = roots.iter().map(|root| root.seq().seq).min();
        let hers =
            |root: &&jazz::db::CurrentRow| root.cell("creatorAccountId") == Some(carol.clone());
        let lost: Vec<u64> = (roots.iter().filter(hers))
            .map(|root| root.seq().seq)
            .filter(|at| Some(*at) != first)
            .collect();
        let tasks = all(&world.server, Query::from("tasks")).unwrap();
        let raced = tasks.iter().filter(|task| lost.contains(&task.seq().seq));
        raced.map(|task| task.row_uuid()).collect()
    };
    assert!(
        raced.is_empty() || unseen && raced.len() == 1,
        "seed {seed}: {raced:?}"
    );
    let contents = |device: &Device, table: &str| {
        let column = if table == "tasks" { "title" } else { "body" };
        let mut rows: Vec<_> = device
            .rows(&world, table, project)
            .iter()
            .map(|row| (row.row_uuid(), format!("{:?}", row.cell(column))))
            .filter(|(row, _)| !raced.contains(row))
            .collect();
        rows.sort();
        rows
    };
    let members: Vec<Option<Value>> = all(&world.server, Query::from(MEMBERS))
        .unwrap()
        .iter()
        .map(|member| member.cell("accountId"))
        .collect();
    for (device, seat) in devices.iter().zip(&seats) {
        reports(device);
        // Whoever added Carol may never have come back.
        let account = Value::Uuid(seat.disk.who.account_id().unwrap().0);
        if !members.contains(&Some(account)) {
            assert_eq!(seat.disk.node, 3);
            continue;
        }
        let at = seat.disk.node;
        assert_eq!(device.held(), [], "seed {seed}: device {at} still waits");
        for table in ["tasks", "pages"] {
            let rows = contents(device, table);
            let stored = all(&world.server, Query::from(table)).unwrap();
            let expected = stored.iter().filter(|row| !raced.contains(&row.row_uuid()));
            assert_eq!(
                rows.len(),
                expected.count(),
                "seed {seed}: device {at} opens every row of {table} (device {gone} is gone)",
            );
            assert!(
                rows == contents(devices[0], table),
                "seed {seed}: device {at} reads other {table} than the first",
            );
        }
    }
    let of_raced = |told: &Report| matches!(told, Report::RowUnreadableToOthers { id, .. } if raced.contains(id));
    assert!(repairs.iter().all(of_raced), "seed {seed}: {repairs:?}");
    assert!(world.stored("tasks") <= written + 1);
    let stored = all(&world.server, Query::from("tasks")).unwrap();
    assert!(
        stored
            .iter()
            .all(|row| discarded.iter().all(|(_, gone)| *gone != row.row_uuid())),
        "seed {seed}: a discarded write was stored"
    );
    waited.min(if discards { discarded.len() } else { waited })
}

/// Contract: a device that closed before it heard that its key was accepted
/// does not take a later key of its account for the space's: its look for
/// others' keys leaves its own out, which may be the first.
///
/// ```text
/// laptop ──key 1──► accepted ... ✗ closed     phone ──key 2──► accepted
/// laptop' ──look: only key 2── waits for the fate of key 1 ──► key 1 counts
/// ```
#[test]
fn a_key_accepted_unheard_still_counts_for_its_device() {
    let world = World::new();
    let nodes = [(0xa1, 1), (0xb0, 2), (0xc0, 3), (0xa1, 4)];
    let mut seats: Vec<Seat> = nodes
        .into_iter()
        .map(|(who, node)| Seat {
            disk: world.disk(who, node),
            device: None,
            pages: Vec::new(),
        })
        .collect();
    for seat in &mut seats[..2] {
        seat.device = Some(world.open(&seat.disk));
    }
    let phone = second_device(&world, seats[0].device(), &seats[3].disk);
    seats[3].device = Some(phone);
    let laptop = seats[0].device.take().unwrap();
    let (mut phone, bob) = (seats[3].device.take().unwrap(), seats[1].device());
    let project = world.project(&laptop, &[bob]);
    let _open = (phone.follow("tasks"), bob.follow("tasks"));
    world.settle(&[&laptop, &phone, bob]);
    phone.offline();
    phone.task(&world, project, "phone");

    laptop.task(&world, project, "laptop");
    let roots = || {
        let roots = all(&world.server, Query::from("__e2ee_spaces")).unwrap();
        roots.len()
    };
    while roots() == 0 {
        laptop.drive();
        block_on(laptop.db.tick()).unwrap();
        block_on(world.server.tick()).unwrap();
    }
    drop(laptop);
    world.online(&mut phone);
    world.settle(&[&phone]);
    assert_eq!(roots(), 2);

    let laptop = world.start(&seats[0].disk, true);
    let _open = (_open, laptop.follow("tasks"));
    for _ in 0..3 {
        world.settle(&[&laptop, &phone, bob]);
    }
    for device in [&laptop, &phone, bob] {
        assert_eq!(device.held(), []);
        assert_eq!(device.titles(&world, project), ["laptop", "phone"]);
    }
}

/// How the wait for a key that cannot be checked ends.
#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    /// The account's history is whole again.
    Consistent,
    /// An older client of another member makes a key.
    OtherKey,
    /// The member who made the key is removed.
    Removed,
}

/// A second keys row for `account`'s device, which contradicts the first.
fn contradict(server: &Db, account: &Device) {
    let id = Value::Uuid(account.who.account_id().unwrap().0);
    let roots = Query::from("__e2ee_account_roots").filter(eq(col("accountId"), lit(id)));
    let device = all(server, roots).unwrap()[0].cell("deviceId").unwrap();
    let keys = Query::from("__e2ee_device_keys").filter(eq(col("deviceId"), lit(device)));
    let mut cells = cells_of(&all(server, keys).unwrap()[0]);
    cells.insert("signingPublicKey".to_owned(), Value::Bytes(vec![8; 32]));
    block_on(server.insert("__e2ee_device_keys", cells, Default::default())).unwrap();
}

fn cells_of(row: &jazz::db::CurrentRow) -> BTreeMap<String, Value> {
    row.cells()
        .filter_map(|(column, value)| Some((column.to_owned(), value?.clone())))
        .collect()
}

/// The members the app was told cannot be checked, by project.
fn unchecked(device: &Device) -> Vec<(String, String)> {
    let mut told = Vec::new();
    for report in device.told.take() {
        if let Report::UncheckedSpaceKey { space, account } = report {
            told.push((space.identifier, account));
        }
    }
    told
}

/// Contract: while a project's only key is one that a member made whose
/// account contradicts itself, writes there wait, online and offline, and
/// make no second key; the app is told of the project and the member at once,
/// and other projects go on. The wait ends once the account is whole again,
/// once another member's key arrives, or once that member is removed, also
/// after a restart; then everyone reads everything.
#[test]
fn writes_wait_while_a_members_key_cannot_be_checked() {
    for end in [End::Consistent, End::OtherKey, End::Removed] {
        for (offline, restart) in [(false, false), (true, false), (false, true), (true, true)] {
            let case = format!("{end:?}, offline {offline}, restart {restart}");
            let world = World::with(&members_update());
            let mut alice = world.open(&world.disk(0xa1, 1));
            let disk = world.disk(0xb0, 2);
            let mut bob = world.open(&disk);
            let carol = world.open(&world.disk(0xc0, 3));
            let project = world.project(&bob, &[&alice, &carol]);
            let other = world.project(&bob, &[&carol]);
            let _open = (carol.follow("tasks"), carol.follow("projects"));
            let _bobs = (bob.follow("tasks"), bob.follow("projects"));
            let _alices = (alice.follow("tasks"), alice.follow("projects"));
            world.settle(&[&alice, &bob, &carol]);
            bob.offline();
            alice.task(&world, project, "alice");
            world.settle(&[&alice]);
            alice.offline();
            let roots = world.stored("__e2ee_spaces");
            let hidden = || (end == End::Consistent).then(|| alice.client.account_id().to_owned());
            if let Some(alice) = hidden() {
                bob.client.hide_device_keys_for_test(Some(alice));
            } else {
                contradict(&world.server, &alice);
            }
            if offline {
                bob.task(&world, project, "bob");
                world.online(&mut bob);
            } else {
                world.online(&mut bob);
                world.settle(&[&bob]);
                bob.task(&world, project, "bob");
            }
            world.settle(&[&bob]);
            let blamed = (project.to_string(), alice.client.account_id().to_owned());
            assert_eq!(unchecked(&bob), std::slice::from_ref(&blamed), "{case}");
            let stored = world.stored("tasks");
            assert!(!bob.held().is_empty(), "{case}");
            bob.task(&world, other, "elsewhere");
            world.settle(&[&bob, &carol, &bob]);
            assert_eq!(world.stored("tasks"), stored + 1, "{case}");
            assert_eq!(world.stored("__e2ee_spaces"), roots + 1, "{case}");
            if restart {
                drop(bob);
                bob = world.start(&disk, true);
                bob.client.hide_device_keys_for_test(hidden());
                world.settle(&[&bob]);
                assert_eq!(unchecked(&bob), [blamed], "{case}");
                assert_eq!(world.stored("tasks"), stored + 1, "{case}");
            }
            let _bobs = (bob.follow("tasks"), bob.follow("projects"));
            match end {
                End::Consistent => bob.client.hide_device_keys_for_test(None),
                End::OtherKey => {
                    carol.client.write_like_an_older_client_for_test();
                    carol.task(&world, project, "carol");
                    world.settle(&[&carol]);
                }
                End::Removed => bob.remove(project, &alice),
            }
            for _ in 0..4 {
                bob.client
                    .advance_settle_clock(std::time::Duration::from_secs(600));
                world.settle(&[&bob, &carol]);
            }
            assert_eq!(bob.held(), [], "{case}");
            assert_eq!(unchecked(&bob), [], "{case}");
            let mut titles = vec!["bob"];
            match end {
                End::Consistent => titles.insert(0, "alice"),
                End::OtherKey => titles.push("carol"),
                End::Removed => {}
            }
            assert_eq!(bob.titles(&world, project), titles, "{case}");
            assert_eq!(carol.titles(&world, project), titles, "{case}");
        }
    }
}

/// The accounts whose keys of the one project the server has, first to last.
fn key_makers(world: &World) -> Vec<Option<Value>> {
    let mut roots = all(&world.server, Query::from("__e2ee_spaces")).unwrap();
    roots.sort_by_key(|root| root.seq().seq);
    let maker = |root: &jazz::db::CurrentRow| root.cell("creatorAccountId");
    roots.iter().map(maker).collect()
}

/// A look for `project`'s key at the server, which a test takes on by hand.
struct Look(std::pin::Pin<Box<dyn Future<Output = Result<SpaceKeyState, ClientError>>>>);

impl Look {
    fn of(device: &Device, project: uuid::Uuid) -> Self {
        let (client, db) = (device.client.clone(), device.db.clone());
        let space = jazz::e2ee::SpaceAddress {
            scope_id: device.scope().to_string(),
            identifier: project.to_string(),
        };
        Self(Box::pin(async move { client.acquire(&db, &space).await }))
    }

    /// Takes it on as far as it gets without the server. Whether it ended.
    fn goes_on(&mut self) -> bool {
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        self.0.as_mut().poll(&mut cx).is_ready()
    }

    /// Takes it on for `steps` messages to and from the server. Whether it
    /// ended before.
    fn lasts(&mut self, world: &World, device: &Device, steps: usize) -> bool {
        for _ in 0..steps {
            if self.goes_on() {
                return false;
            }
            block_on(device.db.tick()).unwrap();
            block_on(world.server.tick()).unwrap();
            block_on(device.db.tick()).unwrap();
        }
        true
    }
}

/// A device that wrote first in a project works on it for `rounds` exchanges
/// with the server, and once more without one: a key it then lets go is not
/// sent yet.
fn works_on(world: &World, device: &Device, rounds: usize) {
    for _ in 0..rounds {
        device.drive();
        device.exchange(world);
    }
    device.drive();
}

/// As [`works_on`], until a key of the device's own may go up: its next
/// exchange with the server sends it. `false` if none may after 50.
fn works_until_its_key_may_go_up(world: &World, device: &Device) -> bool {
    for _ in 0..50 {
        device.drive();
        if device.client.root_may_go_up_for_test() {
            return true;
        }
        device.exchange(world);
    }
    false
}

/// When Bob loses the connection.
#[derive(Clone, Copy, Debug)]
enum Lost {
    /// That many steps into a look for the project's key. He writes
    /// afterwards, before the look ends.
    InALook(usize),
    /// That many steps after he wrote.
    AfterWriting(usize),
}

/// Bob writes and loses the connection. Meanwhile Alice makes the project's
/// key, which cannot be checked. `false` if his look ended or his key went up
/// before he lost it. His app stands still meanwhile, as one in the background
/// does: the look goes on once he is connected again.
fn a_connection_is_lost(lost: Lost) -> bool {
    let world = World::with(&members_update());
    let mut alice = world.open(&world.disk(0xa1, 1));
    let mut bob = world.open(&world.disk(0xb0, 2));
    let carol = world.open(&world.disk(0xc0, 3));
    let project = world.project(&bob, &[&alice, &carol]);
    let _bobs = (bob.follow("tasks"), bob.follow("projects"));
    let _carols = (carol.follow("tasks"), carol.follow("projects"));
    world.settle(&[&alice, &bob, &carol]);
    let look = match lost {
        Lost::InALook(steps) => {
            let mut look = Look::of(&bob, project);
            if !look.lasts(&world, &bob, steps) {
                return false;
            }
            Some(look)
        }
        Lost::AfterWriting(steps) => {
            bob.task(&world, project, "bob");
            works_on(&world, &bob, steps);
            None
        }
    };
    bob.offline();
    if world.stored("__e2ee_spaces") > 0 {
        return false;
    }
    alice.task(&world, project, "alice");
    world.settle(&[&alice]);
    alice.offline();
    contradict(&world.server, &alice);
    if look.is_some() {
        bob.task(&world, project, "bob");
    }
    world.online(&mut bob);
    if let Some(mut look) = look {
        assert!(!look.lasts(&world, &bob, 50), "{lost:?}: a look waits on");
    }
    world.settle(&[&bob, &carol]);
    let hers = Some(Value::Uuid(alice.who.account_id().unwrap().0));
    assert_eq!(key_makers(&world), [hers], "{lost:?}");
    assert_eq!(world.stored("tasks"), 1, "{lost:?}");
    assert!(!bob.held().is_empty(), "{lost:?}");
    let blamed = (project.to_string(), alice.client.account_id().to_owned());
    assert_eq!(unchecked(&bob), [blamed], "{lost:?}");
    if !matches!(lost, Lost::InALook(0) | Lost::AfterWriting(_)) {
        return true;
    }

    bob.remove(project, &alice);
    for _ in 0..4 {
        for device in [&bob, &carol] {
            (device.client).advance_settle_clock(std::time::Duration::from_secs(600));
        }
        world.settle(&[&bob, &carol]);
    }
    assert_eq!(bob.held(), []);
    for device in [&bob, &carol] {
        assert_eq!(device.titles(&world, project), ["bob"]);
    }
    true
}

/// Contract: that a project has no key counts only for a key the device made
/// before it asked, and only until it loses the connection. Whenever in that
/// look the connection is lost, a key made offline after it does not go up
/// before the server was asked again.
///
/// ```text
/// Bob:  key? ──► none ✗ offline: key 2, task ......... online: key? ──► key 1
/// Alice:                         key 1 (cannot be checked)     task waits
/// ```
#[test]
fn an_answer_from_before_a_lost_connection_lets_no_key_go_up() {
    let lost = (0..).take_while(|steps| a_connection_is_lost(Lost::InALook(*steps)));
    assert!(lost.count() > 1);
}

/// Contract: the same for a key that was looked for before the connection was
/// lost, and had not gone up.
#[test]
fn a_key_that_did_not_go_up_is_looked_for_again_after_a_lost_connection() {
    let lost = (0..).take_while(|steps| a_connection_is_lost(Lost::AfterWriting(*steps)));
    // The last of them let the key go up.
    assert!(lost.count() > 1);
}

/// What becomes of the key accepted right before Bob's.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Other {
    /// It counts.
    Counts,
    /// It cannot be checked until its maker's account is in order again.
    InOrderAgain,
    /// It cannot be checked, and its maker is removed.
    Removed,
    /// It cannot be checked, and the app takes the waiting text back.
    TextDiscarded,
}

/// Contract: another member's key may be accepted between a device's look and
/// its own key, which the device cannot prevent. Its text waits all the same:
/// if the other key counts, for that one; if it cannot be checked, until its
/// maker's account is in order or its maker is removed. The app is told of the
/// project and the member, and lists the text, which it can take back.
///
/// ```text
/// Bob:  key? ──► none, sends key 2 ────────► accepted; key 1 before it: waits
/// Alice:                    key 1 ► accepted
/// ```
#[test]
fn a_text_waits_if_another_key_was_accepted_right_before_its_own() {
    use Other::*;
    for other in [Counts, InOrderAgain, Removed, TextDiscarded] {
        let world = World::with(&members_update());
        let mut alice = world.open(&world.disk(0xa1, 1));
        let bob = world.open(&world.disk(0xb0, 2));
        let carol = world.open(&world.disk(0xc0, 3));
        let project = world.project(&bob, &[&alice, &carol]);
        let _bobs = (bob.follow("tasks"), bob.follow("projects"));
        let _carols = (carol.follow("tasks"), carol.follow("projects"));
        world.settle(&[&alice, &bob, &carol]);
        // No wait from before ends while he works, however fast this runs.
        world.settle(&[&alice, &bob, &carol]);
        bob.task(&world, project, "bob");
        assert!(
            works_until_its_key_may_go_up(&world, &bob),
            "his key was not let go within 50 exchanges"
        );
        assert_eq!(world.stored("__e2ee_spaces"), 0, "his key went up already");
        alice.task(&world, project, "alice");
        world.settle(&[&alice]);
        alice.offline();
        let hers = alice.client.account_id().to_owned();
        match other {
            Counts => {}
            InOrderAgain => {
                for device in [&bob, &carol] {
                    (device.client).hide_device_keys_for_test(Some(hers.clone()));
                }
            }
            Removed | TextDiscarded => contradict(&world.server, &alice),
        }
        for _ in 0..2 {
            world.settle(&[&bob, &carol]);
        }
        let maker = |device: &Device| Some(Value::Uuid(device.who.account_id().unwrap().0));
        assert_eq!(key_makers(&world), [maker(&alice), maker(&bob)]);
        // Hers came with a delivery to him, so that his text could go on.
        let waits = other != Counts;
        assert_eq!(
            world.stored("tasks"),
            if waits { 1 } else { 2 },
            "{other:?}"
        );
        let held = bob.held();
        assert_eq!(held.len(), usize::from(waits), "{other:?}: {held:?}");
        assert!(
            held.iter()
                .all(|held| matches!(&held.held_for, HeldFor::Key(space)
            if space.identifier == project.to_string()))
        );
        let blamed = (project.to_string(), hers);
        let told: &[_] = if waits { &[blamed] } else { &[] };
        assert_eq!(unchecked(&bob), told, "{other:?}");
        // Nor does a third member take his key for the project's meanwhile.
        if matches!(other, InOrderAgain | Removed) {
            assert_eq!(unchecked(&carol), told, "{other:?}");
            carol.task(&world, project, "carol");
            world.settle(&[&carol, &bob]);
            assert_eq!(world.stored("tasks"), 1, "{other:?}");
            assert_eq!(world.stored("__e2ee_spaces"), 2, "{other:?}: a third key");
        }
        match other {
            Counts | InOrderAgain => {
                for device in [&bob, &carol] {
                    device.client.hide_device_keys_for_test(None);
                }
                world.online(&mut alice);
            }
            Removed => bob.remove(project, &alice),
            TextDiscarded => {
                assert!(bob.discard(&world, held[0].id));
                assert_eq!(bob.held(), []);
                bob.remove(project, &alice);
            }
        }
        let connected: Vec<&Device> = ([&alice, &bob, &carol].into_iter())
            .filter(|device| world.connected(device))
            .collect();
        for _ in 0..4 {
            for device in &connected {
                (device.client).advance_settle_clock(std::time::Duration::from_secs(600));
            }
            world.settle(&connected);
        }
        let titles: &[&str] = match other {
            Counts => &["alice", "bob"],
            InOrderAgain => &["alice", "bob", "carol"],
            Removed => &["bob", "carol"],
            TextDiscarded => &[],
        };
        for device in [&bob, &carol] {
            assert_eq!(device.held(), [], "{other:?}");
            assert_eq!(device.titles(&world, project), titles, "{other:?}");
        }
    }
}

/// Contract: what a device already sent under its key, others go on reading,
/// and its later texts neither get lost nor make another key when one appears
/// that cannot be checked: `later`, or before its own, which an earlier
/// version sent without looking. Then, if that version `heard` that its key
/// was accepted, the device goes on under it. If not, later texts wait until
/// the other key's maker is removed.
#[test]
fn texts_after_those_already_sent_make_no_third_key() {
    for (later, heard) in [(true, true), (false, true), (false, false)] {
        let case = format!("later {later}, heard {heard}");
        let world = World::with(&members_update());
        let mut alice = world.open(&world.disk(0xa1, 1));
        let disk = world.disk(0xb0, 2);
        let mut bob = world.open(&disk);
        let carol = world.open(&world.disk(0xc0, 3));
        let project = world.project(&bob, &[&alice, &carol]);
        let _carols = (carol.follow("tasks"), carol.follow("projects"));
        world.settle(&[&alice, &bob, &carol]);
        let writes = |device: &Device, title: &str| {
            // Without a look, as a key that crosses another.
            device.client.write_like_an_older_client_for_test();
            device.task(&world, project, title);
        };
        if later {
            alice.offline();
            writes(&alice, "alice");
            bob.task(&world, project, "first");
            world.settle(&[&bob, &carol]);
            world.online(&mut alice);
            world.settle(&[&alice]);
        } else {
            bob.offline();
            writes(&bob, "first");
            alice.task(&world, project, "alice");
            world.settle(&[&alice]);
        }
        alice.offline();
        contradict(&world.server, &alice);
        if !later {
            bob.link = Some(world.connect(&bob.db, bob.who));
            if heard {
                bob.runtime.set_online(true);
                world.settle(&[&bob, &carol]);
            }
            drop(bob);
            bob = world.open(&disk);
        }
        let _bobs = (bob.follow("tasks"), bob.follow("projects"));
        assert_eq!(world.stored("__e2ee_spaces"), 2, "{case}");
        bob.task(&world, project, "second");
        for _ in 0..2 {
            world.settle(&[&bob, &carol]);
        }
        assert_eq!(bob.held().is_empty(), heard, "{case}");
        if !heard {
            bob.remove(project, &alice);
        }
        for _ in 0..4 {
            for device in [&bob, &carol] {
                (device.client).advance_settle_clock(std::time::Duration::from_secs(600));
            }
            world.settle(&[&bob, &carol]);
        }
        assert_eq!(world.stored("__e2ee_spaces"), 2, "{case}: a third key");
        for device in [&bob, &carol] {
            assert_eq!(device.held(), [], "{case}");
            assert_eq!(
                device.titles(&world, project),
                ["first", "second"],
                "{case}"
            );
        }
    }
}

/// Contract: another device of a key's maker opens the rows stored under that
/// key while it does not count, and takes it for nobody's: what it writes
/// waits, and it makes no other key, until the first maker's account is in
/// order or that maker is removed. This holds after a restart too.
///
/// ```text
/// Alice, older version:  key 1 ............... cannot be checked .... ends
/// Bob, older version:    key 2, task
/// Bob's second device:                         opens it, own task waits ► up
/// ```
#[test]
fn another_device_opens_what_was_stored_under_a_key_that_does_not_count_yet() {
    for (removed, restarts) in [(true, false), (false, false), (true, true), (false, true)] {
        let case = format!("removed {removed}, restarts {restarts}");
        let world = World::with(&members_update());
        let mut alice = world.open(&world.disk(0xa1, 1));
        let disk = world.disk(0xb0, 2);
        let mut bob = world.open(&disk);
        let project = world.project(&bob, &[&alice]);
        let hers = alice.client.account_id().to_owned();
        {
            let _open = [&alice, &bob].map(|device| {
                (device.client).write_like_an_older_client_for_test();
                (device.follow("projects"), device.follow(MEMBERS))
            });
            world.settle(&[&alice, &bob]);
            bob.offline();
            bob.task(&world, project, "bob");
            alice.task(&world, project, "alice");
            world.settle(&[&alice]);
            alice.offline();
            let maker = |device: &Device| Some(Value::Uuid(device.who.account_id().unwrap().0));
            assert_eq!(key_makers(&world), [maker(&alice)], "{case}");
            if removed {
                contradict(&world.server, &alice);
            } else {
                (bob.client).hide_device_keys_for_test(Some(hers.clone()));
            }
            world.online(&mut bob);
            (0..3).for_each(|_| world.settle(&[&bob]));
            assert_eq!(key_makers(&world), [maker(&alice), maker(&bob)], "{case}");
            assert_eq!(world.stored("tasks"), 2, "{case}");
        }
        // Both now run this version.
        drop(bob);
        bob = world.open(&disk);
        let hide = |device: &Device| {
            if !removed {
                (device.client).hide_device_keys_for_test(Some(hers.clone()));
            }
        };
        hide(&bob);
        let _bobs = (bob.follow("tasks"), bob.follow("projects"));
        let settle = |devices: &[&Device]| {
            for _ in 0..4 {
                for device in devices {
                    (device.client).advance_settle_clock(std::time::Duration::from_secs(600));
                }
                world.settle(devices);
            }
        };
        settle(&[&bob]);
        let disk = world.disk(0xb0, 8);
        let mut second = second_device(&world, &bob, &disk);
        hide(&second);
        if restarts {
            settle(&[&bob, &second]);
            drop(second);
            second = world.start(&disk, false);
            hide(&second);
            world.online(&mut second);
        }
        let _seconds = (second.follow("tasks"), second.follow("projects"));
        settle(&[&bob, &second]);
        assert_eq!(second.titles(&world, project), ["bob"], "{case}");
        let found = second.find(&world, ("tasks", "title"), project, "bob");
        assert_eq!(found, 1, "{case}");
        let told = [(project.to_string(), hers.clone())];
        assert_eq!(unchecked(&second), told, "{case}");

        second.task(&world, project, "second");
        settle(&[&bob, &second]);
        assert_eq!(second.held().len(), 1, "{case}");
        assert_eq!(world.stored("tasks"), 2, "{case}");
        assert_eq!(world.stored("__e2ee_spaces"), 2, "{case}: a third key");
        assert_eq!(second.titles(&world, project), ["bob", "second"], "{case}");

        if removed {
            bob.remove(project, &alice);
            settle(&[&bob, &second]);
            for device in [&bob, &second] {
                assert_eq!(device.titles(&world, project), ["bob", "second"], "{case}");
            }
        } else {
            for device in [&bob, &second] {
                device.client.hide_device_keys_for_test(None);
            }
            world.online(&mut alice);
            let _alices = (alice.follow("tasks"), alice.follow("projects"));
            settle(&[&alice, &bob, &second]);
            // Hers is the project's key now, and his text went up under it.
            assert_eq!(alice.titles(&world, project), ["alice", "second"], "{case}");
            let all = ["alice", "bob", "second"];
            assert_eq!(second.titles(&world, project), all, "{case}");
            // The older version took his key for the project's on his first
            // device, which refuses hers as a fork (protocol §3.3).
            let fork = |told: &Report| matches!(told, Report::ChainFork { .. });
            assert!(bob.told.borrow().iter().any(fork), "{case}");
        }
        for device in [&bob, &second] {
            assert_eq!(device.held(), [], "{case}");
        }
        assert_eq!(world.stored("tasks"), 3, "{case}");
    }
}

/// After what Bob's device asks again who holds the project's key.
#[derive(Clone, Copy, Debug, PartialEq)]
enum AsksAfter {
    Restart,
    Reconnect,
    NewMember,
}

/// Alice made the key everyone uses. Then her account contradicts itself, and
/// Bob's device asks again who holds the key, which nobody can tell now. His
/// text goes up under it all the same, and the app is told of Alice. So does
/// one written after her removal, once the key could not be changed.
fn a_key_in_use_cannot_be_checked_any_more(after: AsksAfter) {
    let world = World::with(&members_update());
    let mut alice = world.open(&world.disk(0xa1, 1));
    let disk = world.disk(0xb0, 2);
    let mut bob = world.open(&disk);
    let carol = world.open(&world.disk(0xc0, 3));
    let dave = world.open(&world.disk(0xd0, 4));
    let project = world.project(&bob, &[&alice, &carol]);
    let _carols = (carol.follow("tasks"), carol.follow("projects"));
    {
        let _bobs = (bob.follow("tasks"), bob.follow("projects"));
        world.settle(&[&alice, &bob, &carol, &dave]);
        alice.task(&world, project, "alice");
        for _ in 0..3 {
            world.settle(&[&alice, &bob, &carol]);
        }
        bob.offline();
    }
    alice.offline();
    contradict(&world.server, &alice);
    if after == AsksAfter::Restart {
        drop(bob);
        bob = world.start(&disk, false);
    }
    world.online(&mut bob);
    let _bobs = (bob.follow("tasks"), bob.follow("projects"));
    if after == AsksAfter::NewMember {
        let cells = bob.member(project, dave.who);
        bob.write(&world, MEMBERS, cells).unwrap();
    }
    let settle = || {
        for _ in 0..2 {
            for device in [&bob, &carol] {
                (device.client).advance_settle_clock(std::time::Duration::from_secs(600));
            }
            world.settle(&[&bob, &carol]);
        }
    };
    bob.told.take();
    let sent = bob.task(&world, project, "bob");
    settle();
    assert_eq!(bob.held(), [], "{after:?}");
    let blamed = (project.to_string(), alice.client.account_id().to_owned());
    assert_eq!(unchecked(&bob), [blamed], "{after:?}");

    // The server sends her no text after her removal, though she has its key.
    world.online(&mut alice);
    let _alices = alice.follow("tasks");
    world.settle(&[&alice]);
    let gets = |id| {
        let tasks = all(&alice.db, Query::from("tasks")).unwrap();
        tasks.iter().any(|task| task.row_uuid() == RowUuid(id))
    };
    assert!(gets(sent), "{after:?}");
    bob.remove(project, &alice);
    world.settle(&[&bob, &carol, &alice]);
    bob.told.take();
    let sent = bob.task(&world, project, "removed");
    settle();
    world.settle(&[&alice]);
    assert!(!gets(sent), "{after:?}: sent to a removed member");
    assert_eq!(bob.held(), [], "{after:?}");
    let told = bob.told.take();
    let failed = |report: &Report| matches!(report, Report::RotationFailed { .. });
    assert!(told.iter().any(failed), "{after:?}: {told:?}");
    assert_eq!(world.stored("__e2ee_spaces"), 1, "{after:?}: a second key");
    for device in [&bob, &carol] {
        assert_eq!(
            device.titles(&world, project),
            ["alice", "bob", "removed"],
            "{after:?}"
        );
    }
}

/// Contract: a key this device took for the project's stays in use when its
/// maker's account begins to contradict itself. Nobody can then tell who holds
/// it, nor change it; texts go up under it as before, also after its maker is
/// removed, and the app is told of both. The server sends the latter to members
/// only.
///
/// ```text
/// Alice: key 1, contradicts herself ............ removed
/// Bob:            restarts, text ► accepted      text, key change ✗ ► accepted
/// ```
#[test]
fn a_key_in_use_that_cannot_be_checked_any_more_goes_on_after_a_restart() {
    a_key_in_use_cannot_be_checked_any_more(AsksAfter::Restart);
}

/// Contract: the same after a lost connection.
#[test]
fn a_key_in_use_that_cannot_be_checked_any_more_goes_on_after_a_reconnect() {
    a_key_in_use_cannot_be_checked_any_more(AsksAfter::Reconnect);
}

/// Contract: the same after a member is added.
#[test]
fn a_key_in_use_that_cannot_be_checked_any_more_goes_on_beside_a_new_member() {
    a_key_in_use_cannot_be_checked_any_more(AsksAfter::NewMember);
}

/// Everyone uses Alice's key when her account begins to contradict itself, at
/// some step of `steps` random ones. Bob and Carol write, lose their
/// connections, restart, add a member and remove her at any step. No text
/// waits in the end, none is lost, and nobody makes a second key.
fn others_write_under_a_key_in_use(seed: u64, steps: usize) {
    let world = World::with(&members_update());
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut alice = world.open(&world.disk(0xa1, 1));
    let disks = [(0xb0, 2), (0xc0, 3)].map(|(who, node)| world.disk(who, node));
    let mut others: Vec<Device> = disks.iter().map(|disk| world.open(disk)).collect();
    let dave = world.open(&world.disk(0xd0, 4));
    let project = world.project(&others[0], &[&alice, &others[1]]);
    {
        let _open: Vec<_> = (others.iter())
            .map(|other| (other.follow("tasks"), other.follow("projects")))
            .collect();
        world.settle(&[&alice, &others[0], &others[1], &dave]);
        alice.task(&world, project, "alice");
        for _ in 0..3 {
            world.settle(&[&alice, &others[0], &others[1]]);
        }
    }
    let mut titles = vec!["alice".to_owned()];
    let contradicts = random.below(steps / 3);
    let (mut added, mut removed) = (false, false);
    for step in 0..steps {
        if step == contradicts {
            alice.offline();
            contradict(&world.server, &alice);
        }
        let at = random.below(2);
        let other = &mut others[at];
        match random.below(10) {
            0..3 => {
                let title = format!("{at}-{step}");
                if (other.write(&world, "tasks", task(project, &title))).is_ok() {
                    titles.push(title);
                }
            }
            3..5 => {
                if world.connected(other) {
                    other.offline();
                } else {
                    world.online(other);
                }
            }
            5 => {
                let online = random.below(2) == 0;
                drop(others.remove(at));
                others.insert(at, world.start(&disks[at], online));
            }
            6 if !added && world.connected(other) => {
                let cells = other.member(project, dave.who);
                added = other.write(&world, MEMBERS, cells).is_ok();
            }
            7 if !removed && step > contradicts && world.connected(other) => {
                let _open = other.follow(MEMBERS);
                world.settle(&[other]);
                other.remove(project, &alice);
                removed = true;
            }
            _ => {
                let seconds = [0, 3, 60][random.below(3)];
                (other.client).advance_settle_clock(std::time::Duration::from_secs(seconds));
                for _ in 0..=random.below(6) {
                    other.drive();
                    block_on(other.db.tick()).unwrap();
                    if random.below(2) == 0 {
                        block_on(world.server.tick()).unwrap();
                    }
                }
            }
        }
    }
    for other in others.iter_mut().filter(|other| !world.connected(other)) {
        world.online(other);
    }
    let _open: Vec<_> = (others.iter())
        .map(|other| (other.follow("tasks"), other.follow("projects")))
        .collect();
    for _ in 0..3 {
        for other in &others {
            (other.client).advance_settle_clock(std::time::Duration::from_secs(600));
        }
        world.settle(&[&others[0], &others[1]]);
    }
    assert_eq!(
        world.stored("__e2ee_spaces"),
        1,
        "seed {seed}: a second key"
    );
    titles.sort();
    for other in &others {
        assert_eq!(other.held(), [], "seed {seed}: a text waits");
        assert_eq!(other.titles(&world, project), titles, "seed {seed}");
    }
}

/// Contract: whatever happens after the maker of a key in use begins to
/// contradict itself, no text waits that went up before texts could wait.
#[test]
fn no_order_holds_a_text_under_a_key_in_use() {
    for seed in orders(&[1, 2, 3, 4]) {
        others_write_under_a_key_in_use(seed, 24);
    }
}

/// Alice makes the project's first key at some step of `steps` random ones,
/// and it cannot be checked. Bob and Carol write, lose their connections,
/// restart and add a member at any step. While she makes it, one of them may be in the middle of
/// a look for the key, which ends only later; in some orders both are offline
/// then, in others a key of theirs may cross hers. No text goes up, and in the
/// former no second key, until she is removed: then everyone reads everything.
/// How many texts waited, and whether a key crossed hers; `None` if one of the
/// others made the first key.
fn others_write_beside_an_unchecked_key(seed: u64, steps: usize) -> Option<(usize, bool)> {
    let world = World::with(&members_update());
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut alice = world.open(&world.disk(0xa1, 1));
    let disks = [(0xb0, 2), (0xc0, 3)].map(|(who, node)| world.disk(who, node));
    let mut others: Vec<Device> = disks.iter().map(|disk| world.open(disk)).collect();
    let dave = world.open(&world.disk(0xd0, 4));
    let project = world.project(&others[0], &[&alice, &others[1]]);
    {
        let _open: Vec<_> = (others.iter())
            .map(|other| (other.follow("tasks"), other.follow("projects")))
            .collect();
        world.settle(&[&alice, &others[0], &others[1], &dave]);
    }
    let makes = random.below(steps / 2);
    let crosses = random.below(2) == 0;
    let hers = Some(Value::Uuid(alice.who.account_id().unwrap().0));
    let mut interrupted: Option<(usize, Look)> = None;
    let mut titles = Vec::new();
    let mut added = false;
    for step in 0..steps {
        if step == makes {
            let looks = random.below(2);
            let mut look = Look::of(&others[looks], project);
            let lasts = look.lasts(&world, &others[looks], random.below(8));
            for other in others.iter_mut().filter(|_| !crosses) {
                other.offline();
            }
            if world.stored("__e2ee_spaces") > 0 {
                return None;
            }
            // Looked for right before hers: a key of theirs is on its way.
            for (at, other) in others.iter().enumerate().filter(|_| crosses) {
                let title = format!("{at}-{step}, crossing");
                if random.below(3) > 0
                    && (other.write(&world, "tasks", task(project, &title))).is_ok()
                {
                    titles.push(title);
                    match random.below(3) {
                        0 => works_on(&world, other, random.below(6)),
                        // Not if it has no connection.
                        _ => drop(works_until_its_key_may_go_up(&world, other)),
                    }
                }
            }
            let wrote = alice.write(&world, "tasks", task(project, "alice"));
            world.settle(&[&alice]);
            if wrote.is_err() || key_makers(&world)[0] != hers {
                return None;
            }
            alice.offline();
            contradict(&world.server, &alice);
            // A key of theirs that was let go before arrives after hers.
            for other in others.iter().filter(|_| crosses) {
                block_on(other.db.tick()).unwrap();
                block_on(world.server.tick()).unwrap();
            }
            if random.below(3) > 0 {
                let title = format!("{looks}-{step}, during the look");
                // Not one that started offline: it has no account yet.
                let task = task(project, &title);
                if (others[looks].write(&world, "tasks", task)).is_ok() {
                    titles.push(title);
                }
            }
            interrupted = lasts.then_some((looks, look));
        }
        let at = random.below(2);
        let other = &mut others[at];
        match random.below(10) {
            0..2 => {
                let title = format!("{at}-{step}");
                if (other.write(&world, "tasks", task(project, &title))).is_ok() {
                    titles.push(title);
                }
                // Her turn is to come before their key goes up.
                if step < makes {
                    other.offline();
                }
            }
            2..5 => {
                if world.connected(other) {
                    other.offline();
                } else {
                    world.online(other);
                    if let Some((_, mut look)) = interrupted.take_if(|(looks, _)| *looks == at) {
                        look.lasts(&world, other, 50);
                    }
                }
            }
            5 => {
                let online = random.below(2) == 0;
                interrupted.take_if(|(looks, _)| *looks == at);
                drop(others.remove(at));
                others.insert(at, world.start(&disks[at], online));
            }
            6 if !added && world.connected(other) => {
                let cells = other.member(project, dave.who);
                added = other.write(&world, MEMBERS, cells).is_ok();
            }
            _ => {
                let seconds = [0, 3, 60][random.below(3)];
                (other.client).advance_settle_clock(std::time::Duration::from_secs(seconds));
                for _ in 0..=random.below(6) {
                    other.drive();
                    block_on(other.db.tick()).unwrap();
                    if random.below(2) == 0 {
                        block_on(world.server.tick()).unwrap();
                    }
                }
            }
        }
    }
    for other in others.iter_mut().filter(|other| !world.connected(other)) {
        world.online(other);
    }
    if let Some((looks, mut look)) = interrupted {
        look.lasts(&world, &others[looks], 50);
    }
    let _open: Vec<_> = (others.iter())
        .map(|other| (other.follow("tasks"), other.follow("projects")))
        .collect();
    let settle = || {
        for _ in 0..4 {
            for other in &others {
                (other.client).advance_settle_clock(std::time::Duration::from_secs(600));
            }
            world.settle(&[&others[0], &others[1]]);
        }
    };
    settle();
    if !crosses {
        assert_eq!(key_makers(&world), [hers], "seed {seed}: a second key");
    }
    assert_eq!(world.stored("tasks"), 1, "seed {seed}: a text went up");
    let crossed = key_makers(&world).len() > 1;
    others[0].remove(project, &alice);
    settle();
    titles.sort();
    for other in &others {
        assert_eq!(other.held(), [], "seed {seed}");
        assert_eq!(other.titles(&world, project), titles, "seed {seed}");
    }
    Some((titles.len(), crossed))
}

/// Contract: whatever order others write in, lose the connection and restart
/// in, no text goes up under a second key beside one that cannot be checked.
#[test]
fn no_order_sends_a_text_under_a_second_key() {
    let seeds = [1, 2, 3, 4, 5, 6, 7, 8];
    let run = orders(&seeds);
    let waited: Vec<_> = (run.iter())
        .map(|seed| others_write_beside_an_unchecked_key(*seed, 30))
        .collect();
    // Other orders may be only of one kind.
    for crossed in [false, true].into_iter().filter(|_| run == seeds) {
        let mut kind = waited.iter().flatten().filter(|(_, own)| *own == crossed);
        assert!(kind.any(|(texts, _)| *texts > 0), "{crossed}: {waited:?}");
    }
}

/// Contract: who can end a wait for a key that cannot be checked when its
/// maker created the project. If only the creator may update a project, no
/// other member can remove them. The app's backend can; but then nobody is
/// left who may make a key, so the writes go on waiting, as they would
/// without any key, until the app's rules let someone else update it. If
/// members may update it, any of them can.
///
/// ```text
/// Alice creates, makes a key, contradicts herself; Bob's write waits
/// creator only: Bob removes her ✗, backend ✓ ──► still no key
/// members:      Bob ✓ or backend ✓           ──► Bob's key, write accepted
/// ```
#[test]
fn a_projects_creator_can_be_removed_while_her_key_cannot_be_checked() {
    for members in [false, true] {
        for backend in [false, true] {
            let case = format!("members may update {members}, backend {backend}");
            let mut world = if members {
                World::with(&members_update())
            } else {
                World::new()
            };
            let mut alice = world.open(&world.disk(0xa1, 1));
            let disk = world.disk(0xb0, 2);
            let mut bob = world.open(&disk);
            let carol = world.open(&world.disk(0xc0, 3));
            let project = world.project(&alice, &[&bob, &carol]);
            let _open = (
                bob.follow(MEMBERS),
                bob.follow("projects"),
                bob.follow("tasks"),
            );
            let _carols = (carol.follow("projects"), carol.follow("tasks"));
            world.settle(&[&bob, &carol]);
            alice
                .write(&world, "tasks", task(project, "alice"))
                .unwrap();
            while world.stored("tasks") == 0 {
                alice.drive();
                pump(&world.server, &alice.db);
            }
            alice.offline();
            contradict(&world.server, &alice);
            bob.task(&world, project, "bob");
            world.settle(&[&bob, &carol]);
            let member = |db: &Db| {
                let account = Value::Uuid(alice.who.account_id().unwrap().0);
                let rows = Query::from(MEMBERS).filter(eq(col("accountId"), lit(account)));
                all(db, rows).unwrap().first().map(|row| row.row_uuid())
            };
            assert!(!bob.held().is_empty(), "{case}");
            let removed = if backend {
                let (schema, migrations, declarations) =
                    load_client_encrypted(app(), app_id(), ENVIRONMENT).unwrap();
                let config = DbConfig::new(JazzSchema::new(&schema).unwrap(), identity(9))
                    .with_migrations(migrations.schemas, migrations.lenses)
                    .with_e2ee(KeylessHooks::hooks(declarations.unwrap()));
                let backend = block_on(Db::open(config)).unwrap();
                let _link = world.connect(&backend, AuthorSubject::SYSTEM);
                let members = backend.prepare_query(&Query::from(MEMBERS)).unwrap();
                let _rows = block_on(backend.subscribe(&members, Default::default())).unwrap();
                pump(&world.server, &backend);
                block_on(backend.delete(MEMBERS, member(&backend).unwrap(), Default::default()))
                    .unwrap();
                pump(&world.server, &backend);
                true
            } else {
                bob.remove(project, &alice);
                world.settle(&[&bob]);
                members
            };
            assert_eq!(member(&world.server).is_none(), removed, "{case}");
            for _ in 0..4 {
                bob.client
                    .advance_settle_clock(std::time::Duration::from_secs(600));
                world.settle(&[&bob, &carol]);
            }
            assert_eq!(bob.held().is_empty(), members, "{case}");
            let refused = bob.db.take_upstream_rejections();
            assert!(
                refused.iter().all(|refused| {
                    refused
                        .rows
                        .iter()
                        .all(|row| row.table != "tasks" && row.table != "__e2ee_spaces")
                }),
                "{case}: {refused:?}"
            );
            if removed && !members {
                // The app lets every member update a project from now on.
                let files = load(app(), members_update().as_bytes()).unwrap();
                world.bundle = deploy(&world.server, &files);
                drop(bob);
                bob = world.open(&disk);
                let _open = (bob.follow("projects"), bob.follow("tasks"));
                world.settle(&[&bob, &carol, &bob]);
                assert_eq!(bob.held(), [], "{case}");
            }
            if removed {
                assert_eq!(carol.titles(&world, project), ["bob"], "{case}");
            }
        }
    }
}

/// Contract: a key that is proven invalid, or that someone made who is no
/// member, makes nobody wait.
#[test]
fn an_invalid_key_makes_nobody_wait() {
    for forged in [true, false] {
        let world = World::with(&members_update());
        let alice = world.open(&world.disk(0xa1, 1));
        let bob = world.open(&world.disk(0xb0, 2));
        let carol = world.open(&world.disk(0xc0, 3));
        let project = world.project(&bob, &[&alice, &carol]);
        let _open = (bob.follow("tasks"), carol.follow("tasks"));
        let elsewhere = world.project(&alice, &[&bob]);
        let made_in = if forged { elsewhere } else { project };
        alice.task(&world, made_in, "alice");
        world.settle(&[&alice]);
        if forged {
            let roots = all(&world.server, Query::from("__e2ee_spaces")).unwrap();
            let mut cells = cells_of(&roots[0]);
            cells.insert("identifier".to_owned(), Value::Uuid(project));
            block_on(
                world
                    .server
                    .insert("__e2ee_spaces", cells, Default::default()),
            )
            .unwrap();
        } else {
            contradict(&world.server, &alice);
            bob.remove(project, &alice);
        }
        world.settle(&[&bob, &carol]);
        bob.task(&world, project, "bob");
        world.settle(&[&bob, &carol, &bob]);
        assert_eq!(unchecked(&bob), [], "forged {forged}");
        assert_eq!(bob.held(), [], "forged {forged}");
        assert_eq!(carol.titles(&world, project), ["bob"], "forged {forged}");
    }
}

/// Runs `steps` random writes, membership changes and lost devices on the
/// devices of four accounts in one project, all of whom may manage it, while
/// their connections come and go. Then one account never comes back, and every
/// member left opens every accepted task. The one exception: nobody who is
/// still a member and kept their keys was one when it was accepted. Returns
/// how many tasks fell under it, and how many were seen waiting.
fn members_change(seed: u64, steps: usize) -> (usize, usize) {
    const WHO: [u8; 4] = [0xa1, 0xb0, 0xc0, 0xd0];
    if RELEASED.get().is_none() {
        let mut json: serde_json::Value = serde_json::from_slice(app()).unwrap();
        json["encryption"]["allowAccountReset"] = true.into();
        RELEASED.set(Some(json.to_string().leak()));
    }
    let world = World::with(&members_update());
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut disks: Vec<Disk> = (WHO.iter().zip(1..))
        .map(|(who, node)| world.disk(*who, node))
        .collect();
    let mut devices: Vec<Option<Device>> =
        disks.iter().map(|disk| Some(world.open(disk))).collect();
    let project = {
        let [alice, bob, ..] = devices.as_slice() else {
            unreachable!()
        };
        world.project(alice.as_ref().unwrap(), &[bob.as_ref().unwrap()])
    };
    let id = |at: usize| Value::Uuid(account(WHO[at]).account_id().unwrap().0);
    // The accounts `db` shows as members, with where their rows are.
    let members = |db: &Db| -> Vec<(usize, u64)> {
        let query = Query::from(MEMBERS).filter(eq(col("identifier"), lit(Value::Uuid(project))));
        let rows = all(db, query).unwrap();
        let of = |at| {
            rows.iter()
                .find(|row| row.cell("accountId") == Some(id(at)))
        };
        (0..WHO.len())
            .filter_map(|at| of(at).map(|row| (at, row.seq().seq)))
            .collect()
    };
    let last = |table: &str| {
        let rows = all(&world.server, Query::from(table)).unwrap();
        rows.iter().map(|row| row.seq().seq).max().unwrap_or(0)
    };
    let mut reset = [0; WHO.len()];
    let mut adder = [None; WHO.len()];
    // Whom each writer, online since, may last have seen sent the key when
    // that device was lost: no writer can know this in time.
    let mut crossed = [const { BTreeSet::new() }; WHO.len()];
    let mut lost: BTreeSet<(usize, u64)> = BTreeSet::new();
    let (mut node, mut waited) = (20, 0);
    let mut log = Vec::new();
    for step in 0..steps {
        let at = random.below(WHO.len());
        let device = devices[at].as_ref().unwrap();
        let known: Vec<usize> = members(&device.db).iter().map(|(who, _)| *who).collect();
        let before = last("tasks");
        let other = random.below(WHO.len());
        match random.below(14) {
            0..4 if known.contains(&at) => {
                let title = format!("{at}-{step}");
                let stored = device
                    .wrote(&world, async || {
                        let task = task(project, &title);
                        device.db.insert("tasks", task, Default::default()).await
                    })
                    .is_ok();
                log.push(format!("{at} writes {title}: {stored}"));
            }
            4..6 if known.contains(&at) && !known.contains(&other) => {
                device.add(project, devices[other].as_ref().unwrap());
                adder[other] = Some(at);
                log.push(format!("{at} adds {other}"));
            }
            6..8 if known.contains(&other) && known.contains(&at) && known.len() > 1 => {
                device.remove(project, devices[other].as_ref().unwrap());
                log.push(format!("{at} removes {other}"));
            }
            8 => {
                let device = devices[at].as_mut().unwrap();
                if world.connected(device) {
                    device.offline();
                } else {
                    world.online(device);
                }
                log.push(format!("{at} online: {}", world.connected(device)));
            }
            9 => {
                let online = random.below(2) == 0;
                drop(devices[at].take());
                devices[at] = Some(world.start(&disks[at], online));
                log.push(format!("{at} restarts, online: {online}"));
            }
            10 if world.connected(device) => {
                node += 1;
                let disk = world.disk(WHO[at], node);
                if random.below(2) == 0 {
                    world.settle(&[device]);
                    let second = second_device(&world, device, &disk);
                    world.settle(&[device, &second]);
                    devices[at] = Some(second);
                    log.push(format!("{at} moves to a new device"));
                } else {
                    // Its only device is gone, and with it its keys.
                    drop(devices[at].take());
                    let new = world.start(&disk, true);
                    let ensured = new.client.ensure_account(&new.db);
                    drive(&world.server, &new.dbs(), ensured).unwrap();
                    let status = new.client.reset_account(&new.db);
                    let status = drive(&world.server, &new.dbs(), status).unwrap();
                    assert_eq!(status, AccountStatus::Active);
                    reset[at] = last("tasks").max(last(MEMBERS));
                    let deliveries = Query::from("__e2ee_space_deliveries");
                    if (all(&world.server, deliveries).unwrap().iter())
                        .any(|row| row.cell("recipientAccountId") == Some(id(at)))
                    {
                        for (writer, device) in devices.iter().enumerate() {
                            if device.as_ref().is_some_and(|d| world.connected(d)) {
                                crossed[writer].insert(at);
                            }
                        }
                    }
                    devices[at] = Some(new);
                    log.push(format!("{at} loses its device and starts over"));
                }
                disks[at] = disk;
            }
            _ => {
                for _ in 0..=random.below(8) {
                    device.drive();
                    block_on(device.db.tick()).unwrap();
                    if random.below(2) == 0 {
                        block_on(world.server.tick()).unwrap();
                    }
                }
            }
        }
        for task in all(&world.server, Query::from("tasks")).unwrap() {
            let task = task.seq().seq;
            if task > before {
                lost.extend(crossed[at].iter().map(|who| (*who, task)));
            }
        }
        let device = devices[at].as_ref().unwrap();
        if !world.connected(device) || device.held().is_empty() {
            crossed[at].clear();
        }
        waited = waited.max(devices.iter().flatten().map(|d| d.held().len()).sum());
    }
    let gone = random.below(WHO.len());
    drop(devices[gone].take());
    log.push(format!("{gone} never comes back"));
    for device in devices.iter_mut().flatten() {
        if !world.connected(device) {
            world.online(device);
        }
    }
    let _open: Vec<_> = (devices.iter().flatten())
        .map(|device| device.follow("tasks"))
        .collect();
    let since = std::time::Instant::now();
    let mut reconnected = false;
    loop {
        let left: Vec<&Device> = devices.iter().flatten().collect();
        world.settle(&left);
        let now = members(&world.server);
        let tasks = all(&world.server, Query::from("tasks")).unwrap();
        // Whether someone who can still open it was a member when it came.
        let kept = |task: u64| {
            let opens = |who: usize, since: u64| {
                who != gone && since < task && reset[who] < task && !lost.contains(&(who, task))
            };
            (now.iter()).any(|(who, since)| opens(*who, *since))
        };
        let (due, alone): (Vec<_>, Vec<_>) = tasks.iter().partition(|task| kept(task.seq().seq));
        let mut lacks = Vec::new();
        for (who, _) in now.iter().filter(|(who, _)| *who != gone) {
            let device = devices[*who].as_ref().unwrap();
            let opened = device.rows(&world, "tasks", project);
            let opened: Vec<RowUuid> = opened.iter().map(|row| row.row_uuid()).collect();
            let missing = due.iter().filter(|task| !opened.contains(&task.row_uuid()));
            lacks.extend(missing.map(|task| (*who, task.seq().seq)));
            lacks.extend(device.held().iter().map(|_| (*who, 0)));
        }
        // Whoever is no member any more is told, and nothing waits.
        for (who, device) in devices.iter().enumerate() {
            let member = now.iter().any(|(member, _)| *member == who);
            if let Some(device) = device.as_ref().filter(|_| !member) {
                lacks.extend(device.held().iter().map(|_| (who, 0)));
            }
        }
        // The only device with the project's key may be gone, or its account
        // removed, before anyone was sent it: the others' tasks wait, and nothing went up under it.
        let key_left = now.iter().filter(|(who, _)| *who != gone).any(|(who, _)| {
            let device = devices[*who].as_ref().unwrap();
            let published =
                |space: &HeldSpace| (space.held()).any(|(_, mark)| *mark == KeyMark::Published);
            (device.client).with_held(|held| held.spaces().iter().any(published))
        });
        let settled = since.elapsed() > std::time::Duration::from_secs(5);
        if lacks.is_empty() || !key_left && due.is_empty() && settled {
            return (alone.len(), waited);
        }
        // Who started over, or was added by someone who is gone or left, is
        // sent the key at the next session or reconnect of a member who holds
        // it (protocol §3.4).
        let left_it = |by: usize| by == gone || now.iter().all(|(who, _)| *who != by);
        let later = |(who, task): &(usize, u64)| {
            reset[*who] > 0 || *task > 0 && adder[*who].is_some_and(left_it)
        };
        if settled && !reconnected && lacks.iter().all(later) {
            reconnected = true;
            for device in devices.iter_mut().flatten() {
                device.offline();
                world.online(device);
            }
        }
        assert!(
            since.elapsed() < std::time::Duration::from_secs(40),
            "seed {seed}: members and tasks they lack {lacks:?}, members {now:?}, resets \
             {reset:?}\n{}",
            log.join("\n"),
        );
    }
}

/// The orders to run: `seeds`, or those `JAZZ_E2EE_ORDERS=<first>+<count>`
/// names.
fn orders(seeds: &[u64]) -> Vec<u64> {
    let named = std::env::var("JAZZ_E2EE_ORDERS").ok();
    match named.as_deref().and_then(|named| named.split_once('+')) {
        Some((first, count)) => {
            let first: u64 = first.parse().unwrap();
            (first..first + count.parse::<u64>().unwrap()).collect()
        }
        None => seeds.to_vec(),
    }
}

/// Contract: whatever order members write in, lose the connection, restart
/// and stay away in, every accepted row opens on every other member's device
/// without a repair.
#[test]
fn no_order_of_writes_leaves_a_row_only_its_writer_opens() {
    // 5, 7 and 13 failed once.
    let waited: Vec<usize> = orders(&[1, 2, 3, 4, 5, 7, 13])
        .into_iter()
        .map(|seed| any_order(seed, 40, false, false))
        .collect();
    assert!(waited.iter().any(|waited| *waited > 0), "{waited:?}");
}

/// Contract: the same while members are added, removed and added back, by the
/// writer or another member, move to a new device or lose their only one: each
/// accepted task opens for every member left, unless nobody of them was one
/// when it was accepted.
#[test]
fn no_change_of_members_leaves_a_row_only_its_writer_opens() {
    // 51 and 63 failed once: a look for who holds the key began online and
    // ended offline, where the local store answered it, and an earlier answer
    // still counted after the members had changed. In 381 a member starts over
    // while nobody opens the app or reconnects.
    let runs: Vec<_> = orders(&[1, 2, 3, 4, 7, 51, 63, 381])
        .into_iter()
        .map(|seed| members_change(seed, 40))
        .collect();
    eprintln!("alone when accepted, waited: {runs:?}");
    assert!(runs.iter().any(|(_, waited)| *waited > 0), "{runs:?}");
}

/// Contract: the same with two of the devices tabs of one browser, whose
/// worker starts again now and then, and with discards.
#[test]
fn no_order_of_writes_in_tabs_leaves_a_row_only_its_writer_opens() {
    // 49, 70 and 206 failed once: a tab opened again, and discards as the
    // worker started again, and while it was offline.
    let waited: Vec<usize> = orders(&[1, 2, 49, 70, 206])
        .into_iter()
        .map(|seed| any_order(seed, 40, seed % 2 == 0, true))
        .collect();
    assert!(waited.iter().any(|waited| *waited > 0), "{waited:?}");
}

/// Contract: the same while the app discards waiting writes: those never
/// reach the server, not even after a restart, and the others still open
/// everywhere.
#[test]
fn no_order_of_writes_and_discards_leaves_a_row_only_its_writer_opens() {
    let discarded: Vec<usize> = orders(&[1, 2, 3, 4, 5, 7, 13])
        .into_iter()
        .map(|seed| any_order(seed, 40, true, false))
        .collect();
    assert!(discarded.iter().any(|count| *count > 0), "{discarded:?}");
}

/// Contract: the same where every member may update the project, and some
/// write it anew with a task in one transaction, before their device has
/// loaded it or after.
#[test]
fn no_order_of_writes_with_their_project_leaves_a_row_only_its_writer_opens() {
    // 183, 195 and 299 failed once: another tab let this one's key go up, two
    // tabs each made a key, one of them in one commit with a task, and a tab
    // whose connection never changed took no answer for the server's. In 46 a
    // member added offline got the key 2 s late.
    let waited: Vec<usize> = orders(&[1, 4, 7, 23, 36, 46, 179, 183, 195, 299])
        .into_iter()
        .map(|seed| order_of(seed, 40, seed % 2 == 0, seed % 4 == 3, true))
        .collect();
    assert!(waited.iter().any(|waited| *waited > 0), "{waited:?}");
}

/// Alice alone may make her project's key. She adds, removes and adds back
/// three others in a random order of `steps`, who write, lose their
/// connections and restart, whether they are members or not, mostly before
/// the project has a key. Then she makes one. Every task whose writer was a
/// member from then on arrives, and nothing else waits on. Returns how many
/// tasks were refused, and how many arrived.
fn members_come_and_go(seed: u64, steps: usize) -> (usize, usize) {
    let world = World::new();
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let alice = world.open(&world.disk(0xa1, 1));
    let disks = [(0xb0, 2), (0xc0, 3), (0xd0, 4)].map(|(who, node)| world.disk(who, node));
    let mut others: Vec<Option<Device>> = disks.iter().map(|d| Some(world.open(d))).collect();
    let project = world.project(&alice, &[]);
    let _open = alice.follow("tasks");
    let mut member = [false; 3];
    // Tasks by title, with whether their writer was a member ever since.
    let mut written: BTreeMap<String, (usize, bool)> = BTreeMap::new();
    let mut log = Vec::new();
    for step in 0..steps {
        let at = random.below(3);
        let other = others[at].as_mut().unwrap();
        match random.below(12) {
            0..3 => {
                let title = format!("{at}-{step}");
                let stored = other.write(&world, "tasks", task(project, &title)).is_ok();
                log.push(format!(
                    "{at} writes {title}: {stored}, member: {}",
                    member[at]
                ));
                if stored {
                    written.insert(title, (at, member[at]));
                }
            }
            3..6 => {
                if member[at] {
                    alice.remove(project, other);
                } else {
                    alice.add(project, other);
                }
                world.settle(&[&alice]);
                member[at] = !member[at];
                log.push(format!("{at} member: {}", member[at]));
                for (_, since) in written.values_mut().filter(|(who, _)| *who == at) {
                    *since &= member[at];
                }
            }
            6 => {
                if world.connected(other) {
                    other.offline();
                } else {
                    world.online(other);
                }
                log.push(format!("{at} online: {}", world.connected(other)));
            }
            7 => {
                let online = random.below(2) == 0;
                drop(others[at].take());
                others[at] = Some(world.start(&disks[at], online));
                log.push(format!("{at} restarts, online: {online}"));
            }
            8 if step > steps / 2 && random.below(4) == 0 => {
                alice.task(&world, project, "early key");
                log.push("alice writes".to_owned());
            }
            _ => {
                let seconds = [0, 3, 60][random.below(3)];
                (other.client).advance_settle_clock(std::time::Duration::from_secs(seconds));
                for _ in 0..=random.below(12) {
                    other.drive();
                    block_on(other.db.tick()).unwrap();
                    if random.below(2) == 0 {
                        block_on(world.server.tick()).unwrap();
                    }
                }
                log.push(format!("{at} goes on, {seconds} s later"));
            }
        }
    }
    let mut others: Vec<Device> = others.into_iter().flatten().collect();
    for other in others.iter_mut().filter(|other| !world.connected(other)) {
        world.online(other);
    }
    alice.task(&world, project, "key");
    let everyone: Vec<&Device> = std::iter::once(&alice).chain(&others).collect();
    let since = std::time::Instant::now();
    loop {
        for device in &everyone {
            (device.client).advance_settle_clock(std::time::Duration::from_secs(20));
        }
        world.settle(&everyone);
        let arrived = alice.titles(&world, project);
        let due = written.iter().filter(|(_, (_, since))| *since);
        let missing: Vec<_> = (due.map(|(title, _)| title))
            .filter(|title| !arrived.contains(title))
            .collect();
        let held: usize = others.iter().map(|other| other.held().len()).sum();
        if missing.is_empty() && held == 0 {
            let came = written.keys().filter(|t| arrived.contains(t)).count();
            return (written.len() - came, came);
        }
        assert!(
            since.elapsed() < std::time::Duration::from_secs(20),
            "seed {seed}: of members, missing {missing:?}; members {member:?}, waiting {:?}\n{}",
            (others.iter())
                .map(|other| (
                    other
                        .held()
                        .iter()
                        .map(|held| held.held_for.clone())
                        .collect::<Vec<_>>(),
                    other.runtime.state(),
                    other.told.borrow().clone(),
                ))
                .collect::<Vec<_>>(),
            log.join("\n"),
        );
    }
}

/// Contract: whoever is added back is a member like any other: no answer from
/// before that refuses what they write. What someone wrote who is no member
/// any more waits no longer: they are told.
#[test]
fn no_order_of_membership_refuses_a_members_task() {
    // 2, 14, 49, 75 and 86 failed once: an answer from before the account was
    // added back refused the task. In 36, 79, 82, 99 and 123 the tasks of
    // someone who was removed neither went up nor were refused.
    let runs: Vec<_> = orders(&[2, 14, 36, 49, 75, 79, 82, 86, 99, 123])
        .into_iter()
        .map(|seed| members_come_and_go(seed, 40))
        .collect();
    eprintln!("refused, arrived: {runs:?}");
    assert!(runs.iter().any(|(refused, _)| *refused > 0), "{runs:?}");
    assert!(runs.iter().any(|(_, arrived)| *arrived > 0), "{runs:?}");
}

/// The app with `tasks` renamed to `todos` and its encrypted `title` to
/// `heading`, and permissions to go with it.
fn renamed_app() -> (&'static str, String) {
    let mut json: serde_json::Value = serde_json::from_slice(app()).unwrap();
    let before = json["tables"].clone();
    let mut tasks = json["tables"]
        .as_object_mut()
        .unwrap()
        .remove("tasks")
        .unwrap();
    let columns = tasks["columns"].as_object_mut().unwrap();
    for (old, new) in [
        ("title", "heading"),
        ("__e2ee_eq_title", "__e2ee_eq_heading"),
    ] {
        let column = columns.remove(old).unwrap();
        columns.insert(new.to_owned(), column);
    }
    let encrypted = tasks["encryption"]["columns"].as_object_mut().unwrap();
    let title = encrypted.remove("title").unwrap();
    encrypted.insert("heading".to_owned(), title);
    tasks["encryption"]["equality"] = json!(["heading"]);
    json["tables"]["todos"] = tasks;
    json["history"] = json!({"v1": {"tables": before}});
    json["migrations"] = json!([{
        "from": "v1",
        "renameTables": {"todos": "tasks"},
        "migrate": {"todos": {
            "heading": {"renameFrom": "title"},
            "__e2ee_eq_heading": {"renameFrom": "__e2ee_eq_title"},
        }},
    }]);
    let mut permissions = own_permissions();
    let tables = permissions["tables"].as_object_mut().unwrap();
    let rules = tables.remove("tasks").unwrap();
    tables.insert("todos".to_owned(), rules);
    (json.to_string().leak(), permissions.to_string())
}

/// Contract: a rename of an encrypted table and of its encrypted column
/// changes nothing: what was written before it and what is written after
/// waits, opens for the others, and is found by its title.
#[test]
fn writes_to_a_renamed_table_and_column_wait() {
    let mut world = World::new();
    let disk = world.disk(0xb0, 2);
    let alice_disk = world.disk(0xa1, 1);
    let alice = world.open(&alice_disk);
    let mut bob = world.open(&disk);
    let project = world.project(&alice, &[&bob]);
    let open = (alice.follow("tasks"), bob.follow("tasks"));
    world.settle(&[&alice, &bob]);
    bob.offline();
    bob.task(&world, project, "before");
    drop(open);
    drop((alice, bob));

    let (app_now, permissions) = renamed_app();
    RELEASED.set(Some(app_now));
    let files = load(app(), permissions.as_bytes()).unwrap();
    world.bundle = deploy(&world.server, &files);
    let alice = world.open(&alice_disk);
    let bob = world.open(&disk);
    let todo = |title: &str| {
        BTreeMap::from([
            ("projectId".to_owned(), Value::Uuid(project)),
            ("heading".to_owned(), text(title)),
        ])
    };
    bob.write(&world, "todos", todo("after")).unwrap();
    let _open = (alice.follow("todos"), bob.follow("todos"));
    world.settle(&[&bob, &alice]);
    assert_eq!((bob.held().len(), world.stored("tasks")), (2, 0));

    alice.write(&world, "todos", todo("owner")).unwrap();
    for _ in 0..3 {
        world.settle(&[&alice, &bob]);
    }
    for device in [&alice, &bob] {
        let mut headings: Vec<String> = device
            .rows(&world, "todos", project)
            .iter()
            .map(|row| match row.cell("heading") {
                Some(Value::String(heading)) => heading.to_string(),
                other => panic!("no heading: {other:?}"),
            })
            .collect();
        headings.sort();
        assert_eq!(headings, ["after", "before", "owner"]);
        for title in ["after", "before", "owner"] {
            assert_eq!(device.find(&world, ("todos", "heading"), project, title), 1);
        }
    }
    RELEASED.set(None);
}

/// Contract: a write sealed again under the space's own key is found by an
/// equality search as one sealed under it at once.
#[test]
fn a_write_sealed_again_is_found_by_its_title() {
    for tab in [false, true] {
        let world = World::new();
        let alice = world.open(&world.disk(0xa1, 1));
        let browser = tab.then(|| Browser::open(&world, 0xb0, 10));
        let mut device = (!tab).then(|| world.open(&world.disk(0xb0, 2)));
        let project = {
            let bob = browser
                .as_ref()
                .map_or_else(|| device.as_ref().unwrap(), |b| &b.tabs[0]);
            let project = world.project(&alice, &[bob]);
            world.settle(&[&alice, bob]);
            project
        };
        let _open = alice.follow("tasks");
        match (&browser, &mut device) {
            (Some(browser), _) => {
                browser.offline();
                browser.tabs[0].task(&world, project, "one");
                browser.online(&world);
            }
            (_, Some(bob)) => {
                bob.offline();
                bob.task(&world, project, "one");
                world.online(bob);
            }
            _ => unreachable!(),
        }
        let bob = browser
            .as_ref()
            .map_or_else(|| device.as_ref().unwrap(), |b| &b.tabs[0]);
        world.settle(&[bob]);
        alice.task(&world, project, "owner");
        for _ in 0..3 {
            world.settle(&[&alice, bob]);
        }
        assert_eq!(alice.titles(&world, project), ["one", "owner"], "tab {tab}");
        let found = alice.find(&world, ("tasks", "title"), project, "one");
        assert_eq!(found, 1, "tab {tab}");
    }
}

/// Contract: a peer without keys beside a tab that has them, linked to the
/// same worker, lets nothing go up.
#[test]
fn a_peer_without_keys_lets_nothing_go_up() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let bob = Browser::open(&world, 0xb0, 10);
    let project = world.project(&alice, &[&bob.tabs[0]]);
    let _open = (alice.follow("tasks"), bob.tabs[0].follow("tasks"));
    world.settle(&[&alice, &bob.tabs[0]]);
    let (schema, migrations, declarations) =
        load_client_encrypted(app(), app_id(), ENVIRONMENT).unwrap();
    let config = DbConfig::new(
        JazzSchema::new(&schema).unwrap(),
        DbIdentity {
            node: NodeUuid::from_bytes(*uuid::Uuid::now_v7().as_bytes()),
            author: account(0xb0),
        },
    )
    .with_migrations(migrations.schemas, migrations.lenses)
    .with_e2ee(KeylessHooks::hooks(declarations.unwrap()));
    let peer = block_on(Db::open(config)).unwrap();
    block_on(peer.set_non_durable_client());
    block_on(peer.set_remote_link_hint(RemoteLinkHint::Live));
    let _link = tab_link(&peer, bob.worker(), TAB_FEATURES);
    let settle = |devices: &[&Device]| {
        for _ in 0..3 {
            world.settle(devices);
            for _ in 0..20 {
                block_on(peer.tick()).unwrap();
                block_on(bob.worker().db.tick()).unwrap();
            }
        }
    };
    settle(&[&bob.tabs[0]]);
    bob.offline();
    bob.tabs[0].task(&world, project, "one");
    settle(&[&bob.tabs[0]]);
    bob.online(&world);
    settle(&[&bob.tabs[0], &alice]);
    assert_eq!(world.stored("tasks"), 0);
    alice.task(&world, project, "owner");
    settle(&[&alice, &bob.tabs[0]]);
    assert_eq!(alice.titles(&world, project), ["one", "owner"]);
}

/// Contract: a write that may have reached the server before the app closed
/// cannot be discarded: the server keeps it, and so does the app.
#[test]
fn a_write_sent_before_a_restart_is_not_discarded() {
    let world = World::new();
    let disk = world.disk(0xa1, 1);
    let alice = world.open(&disk);
    let bob = world.open(&world.disk(0xb0, 2));
    let project = world.project(&alice, &[&bob]);
    let _open = bob.follow("tasks");
    world.settle(&[&alice, &bob]);
    let first = alice.task(&world, project, "first");
    let pending = alice.db.pending_upload_txs("tasks", RowUuid(first));
    let sent = TxId {
        time: TxTime(pending.unwrap()[0]),
        node: NodeUuid::from_bytes([1; 16]),
    };
    for _ in 0..5000 {
        if world.stored("tasks") > 0 {
            break;
        }
        alice.drive();
        block_on(alice.db.tick()).unwrap();
        block_on(world.server.tick()).unwrap();
    }
    assert_eq!(world.stored("tasks"), 1);
    drop(alice);

    // She has not heard that it was accepted.
    let alice = world.start(&disk, true);
    assert!(!alice.discard(&world, sent));
    let _open = alice.follow("tasks");
    for _ in 0..3 {
        world.settle(&[&alice, &bob]);
    }
    assert!(alice.db.take_upstream_rejections().is_empty());
    assert_eq!(alice.held(), []);
    for device in [&alice, &bob] {
        assert_eq!(device.titles(&world, project), ["first"]);
    }
}

/// Contract: a write that waited is not sealed again under a key a member
/// removed meanwhile holds: the space's key is replaced first, as it is
/// before a new write.
#[test]
fn a_waiting_write_is_not_sealed_under_a_removed_members_key() {
    let world = World::with(&members_update());
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = world.open(&world.disk(0xb0, 2));
    let mallory = world.open(&world.disk(0xc0, 3));
    let project = world.project(&alice, &[&bob, &mallory]);
    let _open = (
        alice.follow("tasks"),
        bob.follow("tasks"),
        mallory.follow("tasks"),
    );
    world.settle(&[&alice, &bob, &mallory]);
    bob.offline();
    for title in ["one", "two"] {
        bob.task(&world, project, title);
    }
    alice.task(&world, project, "owner");
    for _ in 0..2 {
        world.settle(&[&alice, &mallory]);
    }
    assert_eq!(mallory.titles(&world, project), ["owner"]);
    alice.remove(project, &mallory);
    // Alice closes before she replaces the key.
    for _ in 0..40 {
        block_on(alice.db.tick()).unwrap();
        block_on(world.server.tick()).unwrap();
    }
    drop(alice);
    world.online(&mut bob);
    for _ in 0..3 {
        world.settle(&[&bob]);
    }
    assert_eq!(bob.held(), []);
    assert_eq!(world.stored("__e2ee_space_successors"), 1);
    let rows = all(&world.server, Query::from("tasks")).unwrap();
    let open_to_mallory = rows
        .iter()
        .filter(|row| {
            let Some(Value::Bytes(title)) = cells_of(row).get("title").cloned() else {
                panic!("no title");
            };
            let sealed = jazz_e2ee::records::read_stored_record(&title).unwrap();
            mallory.client.with_held(|held| {
                held.spaces()
                    .iter()
                    .any(|space| space.depth_of(sealed.epoch_id).is_some())
            })
        })
        .count();
    assert_eq!((rows.len(), open_to_mallory), (3, 1), "only the owner's");
    assert_eq!(bob.titles(&world, project), ["one", "owner", "two"]);
}

/// When the owner of a project another member writes to unseen makes its key.
#[derive(Clone, Copy, Debug, PartialEq)]
enum OwnersKey {
    /// Before the member's device is online.
    Before,
    /// While it is getting there.
    Meanwhile,
    /// After.
    After,
}

impl Device {
    /// Writes a project this device has not loaded and a task in it, and with
    /// `added` a member, in one transaction that stays open meanwhile, as an
    /// app that knows only the project's ID.
    fn project_and_task(
        &self,
        world: &World,
        project: uuid::Uuid,
        title: &str,
        added: Option<&Device>,
    ) -> Result<(), ClientError> {
        let id = OpenTransactionId::new();
        let written = self.run(world, async {
            self.db.begin_mergeable(id).await?;
            let tx = self.db.tx_ref(id);
            let name = BTreeMap::from([("name".to_owned(), text("plans"))]);
            tx.upsert("projects", RowUuid(project), name, Default::default())
                .await?;
            if let Some(added) = added {
                let member = self.member(project, added.who);
                tx.insert(MEMBERS, member, Default::default()).await?;
            }
            self.retried(async || {
                tx.insert("tasks", task(project, title), Default::default())
                    .await
            })
            .await?;
            self.db.commit_mergeable_handle(id).await?;
            Ok(())
        });
        if written.is_err() {
            self.db.abandon_transaction_handle(id).unwrap();
        }
        written
    }
}

/// Contract: an app that writes a project its device has not loaded, with a
/// first task in it, in one transaction: the transaction waits until the
/// device has looked for the project's key, and is sealed under that one,
/// whoever makes it and whenever, also if the app is opened again meanwhile.
///
/// ```text
/// Bob, offline: { project, his key, task }  ── waits ──► looks for the key
///   Alice made one: the task is sealed under hers
///   none, but the project is there: a key goes up alone, then the task
/// ```
#[test]
fn a_task_written_with_its_unseen_project_waits_for_the_owners_key() {
    task_with_an_unseen_project(OwnersKey::Before);
}

/// Contract: as above, where both make the project's key at once.
#[test]
fn a_task_written_with_its_unseen_project_goes_up_while_the_owner_makes_the_key() {
    task_with_an_unseen_project(OwnersKey::Meanwhile);
}

/// Contract: as above, where nobody made the project's key before.
#[test]
fn a_task_written_with_its_unseen_project_brings_the_projects_key() {
    task_with_an_unseen_project(OwnersKey::After);
}

/// Contract: a key that goes up in one commit with rows of the app does not
/// hide them: the commit is told as a write that waits.
#[test]
fn a_transaction_that_holds_a_key_and_a_row_is_counted_as_a_waiting_write() {
    let world = World::with(&members_update());
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = world.open(&world.disk(0xb0, 2));
    bob.offline();
    let project = world.project(&alice, &[&bob]);
    bob.project_and_task(&world, project, "his", None).unwrap();
    for table in ["__e2ee_spaces", "projects", "tasks"] {
        let waiting = bob.db.pending_upload_rows(table).unwrap();
        assert_eq!(waiting.len(), 1, "{table}");
    }
    assert_eq!(bob.db.pending_upload_count(), 1, "one commit");
    assert_eq!(bob.db.upload_status().pending, 1);
}

fn task_with_an_unseen_project(owner: OwnersKey) {
    use OwnersKey::*;
    for (restarted, adds) in [(false, false), (true, false), (false, true)] {
        let case = format!("key {owner:?}, restarted {restarted}, adds {adds}");
        let world = World::with(&members_update());
        let alice = world.open(&world.disk(0xa1, 1));
        let disk = world.disk(0xb0, 2);
        let mut bob = world.open(&disk);
        let carol = world.open(&world.disk(0xc0, 3));
        bob.offline();
        let project = world.project(&alice, &[&bob]);
        let _open = (alice.follow("tasks"), carol.follow("tasks"));
        if owner == Before {
            alice.task(&world, project, "owner");
        }
        world.settle(&[&alice, &carol]);
        bob.project_and_task(&world, project, "unseen", adds.then_some(&carol))
            .unwrap();
        if restarted {
            drop(bob);
            bob = world.start(&disk, false);
        }
        let _bob_open = bob.follow("tasks");
        if owner == Meanwhile {
            alice.task(&world, project, "owner");
        }
        world.online(&mut bob);
        let everyone = |bob: &Device| {
            for _ in 0..3 {
                world.settle(&[bob, &alice, &carol]);
            }
        };
        everyone(&bob);
        if owner == After {
            alice.task(&world, project, "owner");
            everyone(&bob);
        }
        assert_eq!(bob.held(), [], "{case}");
        let mut readers = vec![&alice, &bob];
        readers.extend(adds.then_some(&carol));
        for device in readers {
            let titles = device.titles(&world, project);
            assert_eq!(
                titles,
                ["owner", "unseen"],
                "{case}: {}",
                device.client.account_id()
            );
        }
        // Nothing had to be repaired.
        let told = bob.told.borrow();
        assert!(
            !(told.iter()).any(|told| matches!(told, Report::RowUnreadableToOthers { .. })),
            "{case}: {told:?}"
        );
    }
}

/// Contract: the same in a browser, whose worker holds the transaction: a tab
/// that did not write it may answer for it.
#[test]
fn a_tabs_task_with_its_unseen_project_waits_for_the_projects_key() {
    for (closed, restarted) in [(false, true), (false, false), (true, false)] {
        let case = format!("closed {closed}, restarted {restarted}");
        let world = World::with(&members_update());
        let alice = world.open(&world.disk(0xa1, 1));
        let mut bob = Browser::open(&world, 0xb0, 10);
        bob.offline();
        let project = world.project(&alice, &[&bob.tabs[0]]);
        let _open = alice.follow("tasks");
        alice.task(&world, project, "owner");
        world.settle(&[&alice]);
        bob.tabs[0]
            .project_and_task(&world, project, "unseen", None)
            .unwrap();
        for tab in &bob.tabs {
            std::mem::forget(tab.follow("tasks"));
        }
        let all = |bob: &Browser| {
            let mut devices: Vec<&Device> = bob.tabs.iter().collect();
            devices.push(&alice);
            world.settle(&devices);
        };
        all(&bob);
        if closed {
            drop(bob.tabs.remove(0));
        }
        if restarted {
            bob.restart(&world);
        }
        bob.online(&world);
        for _ in 0..3 {
            all(&bob);
        }
        for device in bob.tabs.iter().chain([&alice]) {
            assert_eq!(
                device.titles(&world, project),
                ["owner", "unseen"],
                "{case}"
            );
        }
        for tab in &bob.tabs {
            assert_eq!(tab.held(), [], "{case}");
        }
    }
}

/// Contract: the same online, where the device has looked and nobody made a
/// key: its own goes up ahead of the transaction. A device lost in between
/// then leaves no task that nobody can open.
///
/// ```text
/// Bob, online: { project, task } ──► his key alone ──► delivered ──► the task
///                                              ✗ lost here: no task went up
/// ```
#[test]
fn a_key_goes_up_before_a_task_written_with_its_project() {
    let world = World::with(&members_update());
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = world.open(&world.disk(0xb0, 2));
    bob.offline();
    let project = world.project(&alice, &[&bob]);
    world.online(&mut bob);
    world.settle(&[&alice, &bob]);
    let roots = || world.stored("__e2ee_spaces");
    bob.project_and_task(&world, project, "unseen", None)
        .unwrap();
    while roots() == 0 {
        bob.drive();
        block_on(bob.db.tick()).unwrap();
        block_on(world.server.tick()).unwrap();
    }
    assert_eq!((roots(), world.stored("tasks")), (1, 0));

    let _open = (alice.follow("tasks"), bob.follow("tasks"));
    for _ in 0..3 {
        world.settle(&[&alice, &bob]);
    }
    // The one looked for alone; a spare may have gone with the task.
    assert!(one_key(&[&alice, &bob], project).is_some());
    for device in [&alice, &bob] {
        assert_eq!(device.titles(&world, project), ["unseen"]);
    }
}

/// Contract: a device whose earlier version sent a key with its first row,
/// and closed before it heard they were accepted, does not give that key up
/// once updated: it may be the project's.
///
/// ```text
/// Bob, earlier version ──{ key, task }──► accepted ... ✗ closed, updated
/// Bob' ──look: no key but maybe his──► the same goes again ──► his key counts
/// ```
#[test]
fn a_key_an_earlier_version_sent_unheard_still_counts() {
    let world = World::with(&members_update());
    let alice = world.open(&world.disk(0xa1, 1));
    let disk = world.disk(0xb0, 2);
    let bob = world.open(&disk);
    let project = world.project(&alice, &[&bob]);
    bob.client.write_like_an_older_client_for_test();
    bob.task(&world, project, "first");
    while world.stored("tasks") == 0 {
        block_on(bob.db.tick()).unwrap();
        block_on(world.server.tick()).unwrap();
    }
    drop(bob);
    // That version noted nothing of what it sent.
    let store = rusqlite::Connection::open(&disk.path).unwrap();
    store
        .execute_batch(
            "DROP TABLE IF EXISTS _jazz_sent_uploads;
             DELETE FROM _jazz_meta WHERE k = 'uploads_unnoted_through';",
        )
        .unwrap();
    drop(store);

    let bob = world.open(&disk);
    let _open = [&alice, &bob].map(|device| device.follow("tasks"));
    bob.task(&world, project, "second");
    for _ in 0..3 {
        world.settle(&[&bob, &alice]);
    }
    assert_eq!(world.stored("__e2ee_spaces"), 1);
    for device in [&bob, &alice] {
        assert_eq!(device.held(), []);
        assert_eq!(device.titles(&world, project), ["first", "second"]);
    }
}

/// Contract: a project's first rows go up only once another member was sent
/// its key, whenever its connection drops in between: a device lost before
/// that leaves no row nobody can open.
///
/// ```text
/// Alice ──key──► accepted ──✗ offline ──key for Bob──► accepted ──► the task
///                     ✗ lost here: no task went up
/// ```
#[test]
fn no_row_goes_up_before_another_member_was_sent_its_key() {
    let world = World::new();
    let mut alice = world.open(&world.disk(0xa1, 1));
    let bob = world.open(&world.disk(0xb0, 2));
    let sent_to_bob = |project: uuid::Uuid| {
        let sent = all(&world.server, Query::from("__e2ee_space_deliveries")).unwrap();
        let bob = Value::Uuid(bob.who.account_id().unwrap().0);
        sent.iter().any(|row| {
            row.cell("recipientAccountId").as_ref() == Some(&bob)
                && row.cell("identifier") == Some(Value::Uuid(project))
        })
    };
    for turns in 0.. {
        let project = world.project(&alice, &[&bob]);
        let before = world.stored("tasks");
        alice.task(&world, project, "first");
        let mut turn = 0;
        while world.stored("tasks") == before {
            if turn == turns {
                alice.offline();
                for _ in 0..3 {
                    alice.drive();
                }
                world.online(&mut alice);
            }
            assert!(turn < 1_000, "the task goes up");
            alice.drive();
            block_on(alice.db.tick()).unwrap();
            block_on(world.server.tick()).unwrap();
            turn += 1;
        }
        assert!(sent_to_bob(project), "offline after {turns} turns");
        if turn <= turns {
            break;
        }
        world.settle(&[&alice, &bob]);
    }
}

/// Contract: a tab whose worker has just started again does not take its own
/// key for the project's while the server has not said whether there is one:
/// what its worker's store lacks says nothing. What it writes waits.
#[test]
fn a_tabs_key_counts_only_once_the_server_answered() {
    for (heard, turns) in [(1, 0), (3, 0), (1, 2), (3, 2)] {
        let case = format!("sent {heard} turns before, {turns} turns after the start");
        let world = World::with(&members_update());
        let alice = world.open(&world.disk(0xa1, 1));
        let mut bob = Browser::open(&world, 0xb0, 10);
        let project = world.project(&alice, &[&bob.tabs[0]]);
        let _open = [&alice, &bob.tabs[0], &bob.tabs[1]].map(|device| device.follow("tasks"));
        let settle = |bob: &Browser| world.settle(&[&alice, &bob.tabs[0], &bob.tabs[1]]);
        settle(&bob);
        alice.task(&world, project, "first");
        // Her key goes up once she has looked for another.
        while world.stored("__e2ee_spaces") == 0 {
            alice.drive();
            block_on(alice.db.tick()).unwrap();
            block_on(world.server.tick()).unwrap();
        }
        for _ in 0..heard {
            block_on(alice.db.tick()).unwrap();
            block_on(world.server.tick()).unwrap();
        }
        assert_eq!(world.stored("__e2ee_spaces"), 1, "{case}");
        bob.restart(&world);
        for _ in 0..turns {
            block_on(bob.tabs[1].db.tick()).unwrap();
            block_on(bob.worker().db.tick()).unwrap();
            block_on(world.server.tick()).unwrap();
        }
        // The app's write waits in the host, which tries again.
        while (bob.tabs[1].write(&world, "tasks", task(project, "second"))).is_err() {
            settle(&bob);
        }
        for _ in 0..4 {
            settle(&bob);
        }
        let devices = [&alice, &bob.tabs[0], &bob.tabs[1]];
        assert!(one_key(&devices, project).is_some(), "{case}");
        for device in [&alice, &bob.tabs[0], &bob.tabs[1]] {
            assert_eq!(
                device.titles(&world, project),
                ["first", "second"],
                "{case}"
            );
        }
    }
}

/// Contract: tabs that write while their worker cannot ask the server may each
/// make a key. None of them counts once the server has another member's:
/// every device ends up with that one alone, each spare key is refused, and
/// what was sealed under it opens everywhere.
///
/// ```text
/// tab 1, tab 2 ──keys, writes──► worker, offline
/// Alice ──key, write──► server ──► worker online ──► spare keys: refused
/// ```
#[test]
fn the_spare_keys_of_tabs_are_refused() {
    let world = World::new();
    let alice = world.open(&world.disk(0xa1, 1));
    let bob = Browser::open(&world, 0xb0, 10);
    let [first, second] = &bob.tabs[..] else {
        unreachable!()
    };
    let project = world.project(&alice, &[first]);
    let everyone = [&alice, first, second];
    let _open = everyone.map(|device| device.follow("tasks"));
    world.settle(&everyone);
    for tab in [first, second] {
        tab.client.advance_settle_clock(std::time::Duration::ZERO);
    }
    bob.offline();
    first.task(&world, project, "one");
    second.task(&world, project, "two");
    alice.task(&world, project, "owner");
    world.settle(&[&alice]);
    assert_eq!(world.stored("tasks"), 1);
    bob.online(&world);
    for _ in 0..4 {
        world.settle(&everyone);
        for tab in [first, second] {
            (tab.client).advance_settle_clock(std::time::Duration::from_secs(3));
        }
    }
    for device in everyone {
        assert_eq!(device.held(), []);
        assert_eq!(device.titles(&world, project), ["one", "owner", "two"]);
    }
    let key = one_key(&everyone, project).expect("everyone holds the key");
    let made = first.client.with_held(|held| held.spaces().len())
        + second.client.with_held(|held| held.spaces().len());
    assert!(made > 2, "the tabs made keys of their own");
    assert!(alice.client.with_held(|held| held.space(&key).is_some()));
}

/// The one key of `project` that `devices` hold as the project's, if any
/// does: the same for all, and every other key they hold of it is refused.
fn one_key(devices: &[&Device], project: uuid::Uuid) -> Option<String> {
    let mut key: Option<String> = None;
    for device in devices {
        device.client.with_held(|held| {
            let of_project = |space: &&HeldSpace| space.address().identifier == project.to_string();
            for space in held.spaces().iter().filter(of_project) {
                match space.mark(0) {
                    Some(KeyMark::Published) => {
                        let id = key.get_or_insert_with(|| space.root_id().to_owned());
                        assert_eq!(id, space.root_id(), "two keys count");
                    }
                    mark => assert_eq!(mark, Some(&KeyMark::Refused), "{}", space.root_id()),
                }
            }
        });
    }
    key
}

/// Contract: a tab does not give up a key another tab of its browser made
/// whose commit has not reached their worker yet: the server does not show it
/// and the worker does not know of it.
///
/// ```text
/// tab 1 ──key──► private store ──► tab 2 ──asks──► server: not there
///   └──────commit──────► worker (later) ──► server: the space's key
/// ```
#[test]
fn a_tab_keeps_a_key_another_tab_has_not_handed_over() {
    let world = World::with(&members_update());
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = Browser::open(&world, 0xb0, 10);
    let project = world.project(&alice, &[&bob.tabs[0]]);
    let _open = alice.follow("tasks");
    world.settle(&[&alice, &bob.tabs[0], &bob.tabs[1]]);
    drop(bob.tabs.pop());
    let first = &bob.tabs[0];
    first.task(&world, project, "first");
    assert_eq!(world.stored("__e2ee_spaces"), 0);

    // Another tab opens before the first one's commit is on its way.
    let second = world.open(&world.tab(bob.worker(), &bob.store, 13));
    world.settle(&[&second, &alice]);
    let _tabs = (first.follow("tasks"), second.follow("tasks"));
    let everyone = [&alice, first, &second];
    for _ in 0..3 {
        world.settle(&everyone);
    }
    assert_eq!(world.stored("__e2ee_spaces"), 1);
    second.task(&world, project, "second");
    for _ in 0..3 {
        world.settle(&everyone);
    }
    for device in everyone {
        assert_eq!(device.titles(&world, project), ["first", "second"]);
    }
}

/// Contract: a key whose tab closed before it handed the key to its worker is
/// given up by the tabs that share it, by themselves: the next one's writes
/// go up sealed under a key the others get. At once if the space has another
/// key, else once the server has shown none for a while.
#[test]
fn a_key_its_closed_tab_never_handed_over_is_given_up() {
    for another in [true, false] {
        let world = World::with(&members_update());
        let alice = world.open(&world.disk(0xa1, 1));
        let mut bob = Browser::open(&world, 0xb0, 10);
        let project = world.project(&alice, &[&bob.tabs[0]]);
        let _open = alice.follow("tasks");
        world.settle(&[&alice, &bob.tabs[0], &bob.tabs[1]]);
        drop(bob.tabs.pop());
        bob.tabs[0].task(&world, project, "lost");
        drop(bob.tabs.pop());
        assert_eq!(world.stored("__e2ee_spaces"), 0);

        let tab = world.open(&world.tab(bob.worker(), &bob.store, 13));
        let _tab = tab.follow("tasks");
        // From here its time stands still, unless it is moved on.
        tab.client.advance_settle_clock(std::time::Duration::ZERO);
        tab.task(&world, project, "kept");
        let all = || {
            for _ in 0..4 {
                world.settle(&[&alice, &tab]);
            }
        };
        all();
        assert_eq!(world.stored("tasks"), 0, "the key may still come");
        if another {
            alice.task(&world, project, "owner");
            all();
        } else {
            for _ in 0..4 {
                (tab.client).advance_settle_clock(std::time::Duration::from_secs(3));
                all();
            }
        }
        let expected: &[&str] = if another {
            &["kept", "owner"]
        } else {
            &["kept"]
        };
        for device in [&alice, &tab] {
            assert_eq!(device.held(), [], "another {another}");
            assert_eq!(
                device.titles(&world, project),
                expected,
                "another {another}"
            );
        }
    }
}

/// Contract: a write whose sealing under the space's key fails, on its device
/// or in a tab that answers for the worker, is tried again by itself, and
/// goes up with what was written since.
#[test]
fn a_write_whose_new_sealing_fails_is_sealed_later() {
    for tabs in [false, true] {
        let world = World::new();
        let alice = world.open(&world.disk(0xa1, 1));
        let mut browser = tabs.then(|| Browser::open(&world, 0xb0, 10));
        let mut device = (!tabs).then(|| world.open(&world.disk(0xb0, 2)));
        let project = {
            let bob = device
                .as_ref()
                .unwrap_or_else(|| &browser.as_ref().unwrap().tabs[0]);
            world.project(&alice, &[bob])
        };
        if let Some(browser) = &mut browser {
            drop(browser.tabs.pop());
            browser.offline();
        }
        if let Some(device) = &mut device {
            device.offline();
        }
        let bob = device
            .as_ref()
            .unwrap_or_else(|| &browser.as_ref().unwrap().tabs[0]);
        bob.task(&world, project, "one");
        alice.task(&world, project, "owner");
        world.settle(&[&alice, bob]);
        bob.client.fail_reseals_for_test(2);
        if let Some(browser) = &browser {
            browser.online(&world);
        }
        if let Some(device) = &mut device {
            world.online(device);
        }
        let bob = device
            .as_ref()
            .unwrap_or_else(|| &browser.as_ref().unwrap().tabs[0]);
        let _open = (alice.follow("tasks"), bob.follow("tasks"));
        let since = std::time::Instant::now();
        world.settle(&[&alice, bob]);
        bob.task(&world, project, "two");
        while !bob.held().is_empty() || world.stored("tasks") < 3 {
            assert!(
                since.elapsed() < std::time::Duration::from_secs(30),
                "tabs {tabs}: {:?}",
                bob.held()
            );
            world.settle(&[&alice, bob]);
        }
        world.settle(&[&alice, bob]);
        for device in [&alice, bob] {
            assert_eq!(
                device.titles(&world, project),
                ["one", "owner", "two"],
                "tabs {tabs}"
            );
        }
    }
}

/// What becomes of the tab that stopped waiting for another tab's key.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Then {
    Closes,
    StandsStill,
    LosesItsConnection,
    LosesItsWorker,
    /// It loses its connection and closes, and another tab opens offline.
    OpensAgainOffline,
}

/// Bob's first tab makes the project's key, writes and stands still before
/// anything left it. Another of his tabs, which wrote or not, waits longer
/// than it does for such a key, and `steps` turns later meets its fate
/// `then`. The first one goes on. In the end everybody can write, and read
/// every row, in all of Bob's tabs, a `third` one too.
fn a_key_arrives_late(wrote: bool, steps: u64, then: Then, creator: bool, third: bool) {
    let case =
        format!("wrote {wrote}, steps {steps}, then {then:?}, creator {creator}, third {third}");
    let world = World::with(&members_update());
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = Browser::open(&world, 0xb0, 10);
    let project = if creator {
        world.project(&bob.tabs[0], &[&alice])
    } else {
        world.project(&alice, &[&bob.tabs[0]])
    };
    world.settle(&[&alice, &bob.tabs[0], &bob.tabs[1]]);
    drop(bob.tabs.pop());
    bob.tabs[0].task(&world, project, "slow");
    assert_eq!(world.stored("__e2ee_spaces"), 0, "{case}");

    for node in [13, 14].into_iter().take(1 + usize::from(third)) {
        let tab = world.start(&world.tab(bob.worker(), &bob.store, node), true);
        tab.client.advance_settle_clock(std::time::Duration::ZERO);
        bob.tabs.push(tab);
    }
    let others: Vec<&Device> = bob.tabs[1..].iter().collect();
    world.settle(&others);
    if wrote {
        others[0].task(&world, project, "meanwhile");
    }
    let turn = |bob: &Browser| {
        for tab in &bob.tabs[1..] {
            tab.drive();
            block_on(tab.db.tick()).unwrap();
        }
        block_on(bob.worker().db.tick()).unwrap();
        block_on(world.server.tick()).unwrap();
    };
    for _ in 0..5 {
        for _ in 0..40 {
            turn(&bob);
        }
        for tab in &bob.tabs[1..] {
            (tab.client).advance_settle_clock(std::time::Duration::from_secs(1));
        }
    }
    for _ in 0..steps {
        turn(&bob);
    }
    let mut still = None;
    match then {
        Then::Closes => drop(bob.tabs.remove(1)),
        Then::StandsStill => still = Some(bob.tabs.remove(1)),
        Then::LosesItsConnection => bob.offline(),
        Then::LosesItsWorker => bob.restart(&world),
        Then::OpensAgainOffline => {
            bob.offline();
            drop(bob.tabs.remove(1));
            let tab = world.start(&world.tab(bob.worker(), &bob.store, 15), false);
            tab.client.advance_settle_clock(std::time::Duration::ZERO);
            bob.tabs.push(tab);
        }
    }
    let _open: Vec<_> = (bob.tabs.iter().chain([&alice]))
        .map(|device| device.follow("tasks"))
        .collect();
    let settle = |bob: &Browser, rounds: usize| {
        let mut devices: Vec<&Device> = bob.tabs.iter().collect();
        devices.push(&alice);
        for _ in 0..rounds {
            world.settle(&devices);
        }
    };
    settle(&bob, 2);
    if matches!(then, Then::LosesItsConnection | Then::OpensAgainOffline) {
        bob.online(&world);
        settle(&bob, 2);
    }
    let _again;
    if let Some(tab) = still {
        _again = tab.follow("tasks");
        bob.tabs.push(tab);
        settle(&bob, 2);
    }
    let mut titles = vec!["owner".to_owned(), "slow".to_owned()];
    if wrote && !matches!(then, Then::Closes | Then::OpensAgainOffline) {
        titles.push("meanwhile".to_owned());
    }
    for (at, tab) in bob.tabs.iter().enumerate() {
        titles.push(format!("after {at}"));
        tab.task(&world, project, &titles[titles.len() - 1]);
    }
    alice.task(&world, project, "owner");
    let everyone: Vec<&Device> = bob.tabs.iter().chain([&alice]).collect();
    // Everyone reads each row the server has, and all that must be there is.
    let read_by_all = || {
        everyone.iter().all(|device| {
            let read = device.titles(&world, project);
            device.held().is_empty()
                && read.len() == world.stored("tasks")
                && titles.iter().all(|title| read.contains(title))
        })
    };
    let since = std::time::Instant::now();
    while !read_by_all() && since.elapsed() < std::time::Duration::from_secs(40) {
        settle(&bob, 1);
    }
    for (at, device) in everyone.iter().enumerate() {
        assert_eq!(device.held(), [], "{case}: device {at} still waits");
        let read = device.titles(&world, project);
        assert_eq!(read.len(), world.stored("tasks"), "{case}: {at}: {read:?}");
        for title in &titles {
            assert!(read.contains(title), "{case}: {at}: {title}, {read:?}");
        }
    }
}

/// Contract: a tab may stand still for long between making a space's key and
/// handing it over, as browsers freeze tabs. Whatever its other tabs did
/// meanwhile, and wherever they stopped, nobody is locked out: a key counts
/// as lost only once the server refused it or the space has another.
///
/// ```text
/// tab 1 ──makes a key, writes──► (stands still)
/// tab 2 ──waits, makes its own──► (closes, stands still, is cut off)
/// tab 1 ──hands its key over──► accepted: it is the space's, in every tab
/// ```
#[test]
fn a_key_its_tab_hands_over_late_still_counts() {
    for steps in orders(&[0, 25]) {
        a_key_arrives_late(true, steps, Then::Closes, false, false);
        a_key_arrives_late(true, steps, Then::StandsStill, true, false);
    }
}

/// Contract: the same if the tabs that share it lose their connection or
/// their worker before their own key went up, and if they are closed and
/// opened again before the connection is back.
#[test]
fn a_key_handed_over_late_counts_after_a_lost_connection() {
    for steps in orders(&[12]) {
        a_key_arrives_late(true, steps, Then::LosesItsConnection, false, false);
        a_key_arrives_late(true, steps, Then::LosesItsWorker, true, false);
        a_key_arrives_late(true, steps, Then::OpensAgainOffline, false, false);
    }
}

/// Contract: the same where nobody wrote meanwhile, and with a third tab.
#[test]
fn a_key_handed_over_late_counts_in_every_tab() {
    for steps in orders(&[25]) {
        a_key_arrives_late(false, steps, Then::StandsStill, false, false);
        a_key_arrives_late(true, steps, Then::Closes, false, true);
    }
}

/// Contract: the same with two devices of one account instead of two tabs:
/// they share no keys, and the space gets the first key that arrives.
#[test]
fn a_key_handed_over_late_counts_beside_another_device() {
    for steps in orders(&[0, 25]) {
        let world = World::with(&members_update());
        let alice = world.open(&world.disk(0xa1, 1));
        let mut bob = Browser::open(&world, 0xb0, 10);
        drop(bob.tabs.pop());
        let disk = world.disk(0xb0, 20);
        let phone = second_device(&world, &bob.tabs[0], &disk);
        let project = world.project(&alice, &[&bob.tabs[0]]);
        world.settle(&[&alice, &bob.tabs[0], &phone]);
        bob.tabs[0].task(&world, project, "slow");
        assert_eq!(world.stored("__e2ee_spaces"), 0);

        phone.task(&world, project, "meanwhile");
        for _ in 0..steps {
            phone.drive();
            pump(&world.server, &phone.db);
        }
        drop(phone);
        let slow = &bob.tabs[0];
        let _open = (alice.follow("tasks"), slow.follow("tasks"));
        for _ in 0..2 {
            world.settle(&[&alice, slow]);
        }
        let phone = world.open(&disk);
        let _phone = phone.follow("tasks");
        let everyone = [&alice, slow, &phone];
        for (device, title) in everyone.iter().zip(["owner", "after", "phone"]) {
            device.task(&world, project, title);
        }
        for _ in 0..4 {
            world.settle(&everyone);
        }
        for device in everyone {
            assert_eq!(device.held(), [], "steps {steps}");
            assert_eq!(
                device.titles(&world, project),
                ["after", "meanwhile", "owner", "phone", "slow"],
                "steps {steps}"
            );
        }
    }
}

/// Contract: where several tabs each made a key and closed before anything
/// left them, the next tab's first write is taken at once and goes up under a
/// key of its own.
#[test]
fn a_write_outlasts_the_keys_of_several_closed_tabs() {
    let world = World::with(&members_update());
    let alice = world.open(&world.disk(0xa1, 1));
    let mut bob = Browser::open(&world, 0xb0, 10);
    let project = world.project(&alice, &[&bob.tabs[0]]);
    world.settle(&[&alice, &bob.tabs[0], &bob.tabs[1]]);
    for tab in bob.tabs.drain(..) {
        tab.task(&world, project, "lost");
    }
    assert_eq!(world.stored("__e2ee_spaces"), 0);

    let tab = world.open(&world.tab(bob.worker(), &bob.store, 13));
    let keys = tab.client.with_held(|held| held.spaces().len());
    assert_eq!(keys, 2);
    let _open = (tab.follow("tasks"), alice.follow("tasks"));
    tab.client.advance_settle_clock(std::time::Duration::ZERO);
    tab.task(&world, project, "kept");
    for _ in 0..4 {
        world.settle(&[&alice, &tab]);
        (tab.client).advance_settle_clock(std::time::Duration::from_secs(3));
    }
    for device in [&alice, &tab] {
        assert_eq!(device.held(), []);
        assert_eq!(device.titles(&world, project), ["kept"]);
    }
}

/// Contract: a member added after a tab saw that its user is the only one gets
/// the project's key too, although that tab stood still meanwhile, and closes
/// right after its rows went up. The device that added them sends it at once.
/// If that one closes first, the tab does, before its rows go up (protocol
/// §3.4, §5.4).
///
/// ```text
/// Bob's tab ──looks: nobody else──► (stands still) ──► writes, closes
/// Bob's phone ───────────────adds Alice──► sends her the key
/// ```
#[test]
fn a_member_added_while_a_tab_stands_still_gets_the_key() {
    for phone_stays in [true, false] {
        let world = World::with(&members_update());
        let alice = world.open(&world.disk(0xa1, 1));
        let mut bob = Browser::open(&world, 0xb0, 10);
        drop(bob.tabs.pop());
        let phone = second_device(&world, &bob.tabs[0], &world.disk(0xb0, 20));
        let project = world.project(&bob.tabs[0], &[]);
        bob.tabs[0].task(&world, project, "alone");
        world.settle(&[&bob.tabs[0]]);
        assert_eq!(world.stored("tasks"), 1);
        let _open = (alice.follow("tasks"), phone.follow("tasks"));
        world.settle(&[&phone]);
        assert_eq!(phone.titles(&world, project), ["alone"]);

        // From here the tab stands still.
        phone.add(project, &alice);
        pump(&world.server, &phone.db);
        if phone_stays {
            world.settle(&[&phone, &alice]);
        }
        drop(_open.1);
        drop(phone);

        // It goes on, for as long as its row needs: that goes up only once
        // Alice was sent the key.
        let tab = bob.tabs.pop().unwrap();
        tab.task(&world, project, "after");
        while world.stored("tasks") == 1 {
            tab.drive();
            for db in tab.dbs() {
                block_on(db.tick()).unwrap();
            }
            block_on(world.server.tick()).unwrap();
        }
        drop(tab);
        world.settle(&[&alice]);
        let read = alice.titles(&world, project);
        assert_eq!(read, ["after", "alone"], "phone stays: {phone_stays}");
    }
}

/// Contract: a tab that writes to a project another tab made, which has not
/// handed it over, waits for that tab: the server not knowing the project, nor
/// its members, refuses nothing.
///
/// ```text
/// tab 1 ──makes the project, its key──► stands still ────► hands them over
/// tab 2 ───────────────────────────writes──► online, looks ──► goes up
/// ```
#[test]
fn a_tab_waits_for_a_project_another_tab_has_not_handed_over() {
    let world = World::new();
    let mut alice = Browser::open(&world, 0xa1, 10);
    drop(alice.tabs.pop());
    alice.offline();
    alice.tabs[0].cut();
    let project = alice.tabs[0].create_project();
    alice.tabs[0].task(&world, project, "one");
    let two = world.start(&world.tab(alice.worker(), &alice.store, 20), true);
    two.db.track_upstream_rejections();
    two.task(&world, project, "two");
    alice.online(&world);
    for _ in 0..3 {
        world.settle(&[&two]);
        (two.client).advance_settle_clock(std::time::Duration::from_secs(60));
    }
    assert_eq!(world.stored("projects"), 0);
    assert!(two.db.take_upstream_rejections().is_empty());

    let link = tab_link(&alice.tabs[0].db, alice.worker(), TAB_FEATURES);
    alice.tabs[0].link = Some(link);
    for _ in 0..4 {
        world.settle(&[&alice.tabs[0], &two]);
        (two.client).advance_settle_clock(std::time::Duration::from_secs(60));
    }
    assert!(two.db.take_upstream_rejections().is_empty());
    assert_eq!(two.held(), []);
    assert_eq!(world.stored("tasks"), 2);
    let phone = second_device(&world, &two, &world.disk(0xa1, 30));
    let _open = phone.follow("tasks");
    (0..2).for_each(|_| world.settle(&[&two, &phone]));
    assert_eq!(phone.titles(&world, project), ["one", "two"]);
}

/// Contract: whatever order the tabs of a browser write, stand still, go on,
/// close and open in, while its connection comes and goes, every tab that is
/// left can write in the end, no write waits for good, each row the server has
/// opens on every device, and one key counts: every spare one is refused.
#[test]
fn no_order_of_tabs_standing_still_locks_anyone_out() {
    // 7, 35 and 1019 failed once: a tab gave up the key of one that stood
    // still, which handed it over later. In 723 closed tabs left two keys. In
    // 190 a tab that had not loaded the other member took itself for the only
    // one, and nobody sent that member the key. In 434, 579 and 839 a tab that
    // knew the project's key took over a spare one and never settled it. In
    // 347 and 388 a tab looked for the key of another ever more rarely, and
    // its rows waited that long.
    let stood: Vec<usize> = orders(&[7, 35, 190, 347, 388, 434, 579, 723, 839, 1019])
        .into_iter()
        .map(|seed| tabs_stand_still(seed, 30))
        .collect();
    assert!(stood.iter().any(|stood| *stood > 0), "{stood:?}");
}

/// Runs the order `seed` names, and says how often a tab stood still.
fn tabs_stand_still(seed: u64, steps: usize) -> usize {
    let world = World::with(&members_update());
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let alice = world.open(&world.disk(0xa1, 1));
    let worker = world.worker(account(0xb0), 9);
    let store = MemoryStore::new();
    let first = world.open(&world.tab(&worker, &store, 10));
    let projects = [
        world.project(&alice, &[&first]),
        world.project(&alice, &[&first]),
    ];
    let mut node = 10;
    let mut open = || {
        node += 1;
        let tab = world.start(&world.tab(&worker, &store, node), false);
        tab.client.advance_settle_clock(std::time::Duration::ZERO);
        tab
    };
    let mut tabs = [Some(first), Some(open()), Some(open())];
    let mut still = [false; 3];
    world.settle(&tabs.iter().flatten().chain([&alice]).collect::<Vec<_>>());
    let mut stood = 0;
    for step in 0..steps {
        let at = random.below(3);
        let project = projects[random.below(2)];
        match random.below(20) {
            0..5 => {
                if let Some(tab) = tabs[at].as_ref().filter(|_| !still[at]) {
                    // Offline, a tab that never saw the project's keys waits
                    // for them, until the app gives up.
                    let row = task(project, &format!("{at}-{step}"));
                    let _ = catch_unwind(AssertUnwindSafe(|| tab.write(&world, "tasks", row)));
                    if random.below(2) == 0 {
                        still[at] = true;
                        stood += 1;
                    }
                }
            }
            5 => {
                stood += usize::from(!still[at]);
                still[at] = true;
            }
            6 | 7 => still[at] = false,
            8 | 9 => {
                if tabs.iter().flatten().count() > 1 && tabs[at].take().is_some() {
                    still[at] = false;
                }
            }
            10 | 11 => {
                if tabs[at].is_none() {
                    tabs[at] = Some(open());
                }
            }
            12 => {
                let offline = worker.link.borrow().is_none();
                worker.relink(offline.then(|| world.connect(&worker.db, worker.who)));
            }
            // Time goes by, a moment or long enough to give a key up.
            _ => {
                for turn in 0..random.below(400) {
                    for tab in tabs
                        .iter()
                        .zip(still)
                        .filter(|(_, still)| !still)
                        .filter_map(|(tab, _)| tab.as_ref())
                    {
                        if turn % 40 == 0 {
                            (tab.client).advance_settle_clock(std::time::Duration::from_secs(1));
                        }
                        tab.drive();
                        block_on(tab.db.tick()).unwrap();
                    }
                    block_on(worker.db.tick()).unwrap();
                    block_on(world.server.tick()).unwrap();
                }
            }
        }
    }
    if worker.link.borrow().is_none() {
        worker.relink(Some(world.connect(&worker.db, worker.who)));
    }
    let devices: Vec<&Device> = tabs.iter().flatten().chain([&alice]).collect();
    let _open: Vec<_> = devices
        .iter()
        .map(|device| device.follow("tasks"))
        .collect();
    let settle = |rounds: usize| {
        for _ in 0..rounds {
            for device in &devices {
                (device.client).advance_settle_clock(std::time::Duration::from_secs(3));
            }
            world.settle(&devices);
        }
    };
    settle(3);
    for (at, tab) in devices[..devices.len() - 1].iter().enumerate() {
        for project in projects {
            tab.write(&world, "tasks", task(project, &format!("last {at}")))
                .unwrap_or_else(|error| panic!("order {seed}: tab {at}: {error:?}"));
        }
    }
    // Long enough for a key no tab hands over to be given up.
    settle(6);
    assert_eq!(worker.db.pending_upload_count(), 0, "order {seed}");
    for (at, device) in devices.iter().enumerate() {
        assert_eq!(device.held(), [], "order {seed}: device {at} still waits");
        let read = projects.map(|project| device.rows(&world, "tasks", project).len());
        let stored = world.stored("tasks");
        assert_eq!(read.iter().sum::<usize>(), stored, "order {seed}: {at}");
    }
    for project in projects {
        assert!(one_key(&devices, project).is_some(), "order {seed}");
    }
    stood
}

/// Contract: a row goes up only once a current member besides its writer was
/// sent the space's current key: a member who left does not count, nor does a
/// key the space had before. Alice writes and never comes back; Carol, added
/// before that, reads the row.
///
/// ```text
/// Alone:   Alice ──removes Bob──► new key, nobody to send it ──adds Carol, writes
/// Offline: Alice ──removes Bob, adds Carol, writes──► (app opened again) ──► online
/// ```
#[test]
fn a_member_who_left_does_not_count_as_holding_the_key() {
    #[derive(Debug, PartialEq)]
    enum Alice {
        Alone,
        AloneAndOpensAgain,
        Offline,
        OfflineAndOpensAgain,
    }
    for alices in [
        Alice::Alone,
        Alice::AloneAndOpensAgain,
        Alice::Offline,
        Alice::OfflineAndOpensAgain,
    ] {
        let world = World::with(&members_update());
        let disk = world.disk(0xa1, 1);
        let mut alice = world.open(&disk);
        let bob = world.open(&world.disk(0xb0, 2));
        let carol = world.open(&world.disk(0xc0, 3));
        let _open = carol.follow("tasks");
        let project = world.project(&alice, &[&bob]);
        alice.task(&world, project, "with Bob");
        world.settle(&[&alice, &bob, &carol]);

        let offline = matches!(alices, Alice::Offline | Alice::OfflineAndOpensAgain);
        if offline {
            alice.offline();
            alice.remove(project, &bob);
        } else {
            alice.remove(project, &bob);
            world.settle(&[&alice]);
            alice.task(&world, project, "alone");
            world.settle(&[&alice]);
            assert_eq!(world.stored("__e2ee_space_successors"), 1);
        }
        if alices == Alice::AloneAndOpensAgain {
            drop(alice);
            alice = world.start(&disk, true);
        }
        let before = world.stored("tasks");
        alice.add(project, &carol);
        alice.task(&world, project, "last");
        if alices == Alice::OfflineAndOpensAgain {
            drop(alice);
            alice = world.start(&disk, false);
        }
        if offline {
            world.online(&mut alice);
        }
        for _ in 0..400 {
            if world.stored("tasks") > before {
                break;
            }
            alice.drive();
            block_on(alice.db.tick()).unwrap();
            block_on(world.server.tick()).unwrap();
        }
        assert_eq!(world.stored("tasks"), before + 1, "{alices:?}: it went up");
        drop(alice);
        world.settle(&[&carol]);
        world.settle(&[&carol]);
        let read = carol.titles(&world, project);
        assert!(read.contains(&"last".to_owned()), "{alices:?}: {read:?}");
    }
}

/// Contract: whenever Alice writes after the members changed, on a slow link,
/// the new one was sent the key before the server has the text: also right
/// behind the change, and right after she is back from a time without a
/// connection in which another member made it.
#[test]
fn a_text_right_after_a_change_of_members_waits_for_the_new_ones_key() {
    for tab in [false, true] {
        for away in [false, true] {
            for (gap, offline) in [(0, false), (6, false), (12, false), (20, false), (0, true)] {
                if offline && !away {
                    continue;
                }
                let case = format!("tab {tab}, away {away}, offline {offline}, gap {gap}");
                let world = World::with(&members_update());
                let worker = tab.then(|| world.worker(account(0xa1), 9));
                let disk = match &worker {
                    Some(worker) => world.tab(worker, &MemoryStore::new(), 1),
                    None => world.disk(0xa1, 1),
                };
                let mut alice = world.open(&disk);
                let bob = world.open(&world.disk(0xb0, 2));
                let carol = world.open(&world.disk(0xc0, 3));
                let members: &[&Device] = if away { &[&bob] } else { &[] };
                let project = world.project(&alice, members);
                alice.task(&world, project, "first");
                world.settle(&[&alice, &bob]);
                world.settle(&[&alice, &bob]);
                let slow = SlowLink::default();
                match &worker {
                    Some(worker) => worker.relink(None),
                    None => alice.offline(),
                }
                for _ in 0..4 {
                    alice.drive();
                    block_on(alice.db.tick()).unwrap();
                }
                if away {
                    // Bob, the only other one with the key, is gone before he
                    // sends it to Carol.
                    bob.add(project, &carol);
                    bob.remove(project, &bob);
                    for _ in 0..20 {
                        block_on(bob.db.tick()).unwrap();
                        block_on(world.server.tick()).unwrap();
                    }
                    assert_eq!(world.stored(MEMBERS), 2, "{case}");
                }
                let before = world.stored("tasks");
                if offline {
                    alice.task(&world, project, "last");
                }
                slow.connect(&world, &worker, &mut alice);
                if !away {
                    for _ in 0..40 {
                        slow.trip(&world, &alice);
                    }
                    alice.add(project, &carol);
                }
                for _ in 0..gap {
                    slow.trip(&world, &alice);
                }
                let mut write = std::pin::pin!(host_write(&alice.client, &alice.db, async || {
                    let cells = task(project, "last");
                    alice.db.insert("tasks", cells, Default::default()).await
                }));
                let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                let (mut written, start) = (offline, slow.now.get());
                while world.stored("tasks") == before {
                    if !written
                        && let std::task::Poll::Ready(done) = write.as_mut().poll(&mut context)
                    {
                        done.unwrap();
                        written = true;
                    }
                    slow.trip(&world, &alice);
                    let trips = slow.now.get() - start;
                    assert!(trips < 100, "{case}: {:?}", alice.held());
                }
                let last = |rows: Vec<jazz::db::CurrentRow>| {
                    rows.iter().map(|row| row.seq().seq).max().unwrap()
                };
                let text = last(all(&world.server, Query::from("tasks")).unwrap());
                let to_carol = Value::Uuid(account(0xc0).account_id().unwrap().0);
                let key = Query::from("__e2ee_space_deliveries")
                    .filter(eq(col("recipientAccountId"), lit(to_carol)));
                let key = all(&world.server, key).unwrap();
                assert!(!key.is_empty(), "{case}: Carol has no key");
                assert!(last(key) < text, "{case}: the text came first");
            }
        }
    }
}

/// Contract: as above for an edit made without a connection: it goes up only
/// once the member who was added meanwhile was sent the key. (A new row has
/// its key checked for itself.)
#[test]
fn an_edit_made_offline_waits_for_the_key_of_a_member_added_meanwhile() {
    let mut permissions: serde_json::Value = serde_json::from_str(&members_update()).unwrap();
    let tasks = &mut permissions["tables"]["tasks"];
    tasks["update"] = tasks["read"].clone();
    let world = World::with(&permissions.to_string());
    let mut alice = world.open(&world.disk(0xa1, 1));
    let bob = world.open(&world.disk(0xb0, 2));
    let carol = world.open(&world.disk(0xc0, 3));
    let project = world.project(&alice, &[&bob]);
    let row = alice.task(&world, project, "first");
    (0..2).for_each(|_| world.settle(&[&alice, &bob]));
    alice.offline();
    for _ in 0..4 {
        alice.drive();
        block_on(alice.db.tick()).unwrap();
    }
    // Bob, the only other one with the key, is gone before he sends it to
    // Carol.
    bob.add(project, &carol);
    bob.remove(project, &bob);
    for _ in 0..20 {
        block_on(bob.db.tick()).unwrap();
        block_on(world.server.tick()).unwrap();
    }
    assert_eq!(world.stored(MEMBERS), 2);
    let edited = || {
        let rows = all(&world.server, Query::from("tasks")).unwrap();
        rows.iter().map(|row| row.seq().seq).max().unwrap()
    };
    let before = edited();
    let edit = alice.wrote(&world, async || {
        let cells = task(project, "edited");
        (alice.db)
            .update("tasks", RowUuid(row), cells, Default::default())
            .await
    });
    edit.unwrap();
    let slow = SlowLink::default();
    slow.connect(&world, &None, &mut alice);
    let start = slow.now.get();
    while edited() == before {
        slow.trip(&world, &alice);
        assert!(slow.now.get() - start < 100, "{:?}", alice.held());
    }
    let to_carol = Value::Uuid(account(0xc0).account_id().unwrap().0);
    let key =
        Query::from("__e2ee_space_deliveries").filter(eq(col("recipientAccountId"), lit(to_carol)));
    let key = all(&world.server, key).unwrap();
    let sent = key.iter().map(|row| row.seq().seq).max();
    assert!(
        sent.is_some_and(|sent| sent < edited()),
        "the edit came first"
    );
}

/// Contract: a tab that opens with another tab's undecided key beside the
/// project's writes offline too, under the project's key; and once online it
/// settles the other key by itself, without a write.
///
/// ```text
/// tab 1 ──key 1──► (stands still)      Alice ──key 2──► server: the project's
/// tab 3 opens with both ──offline──► writes under key 2 ──online──► key 1: refused
/// ```
#[test]
fn a_tab_opened_with_a_spare_key_writes_offline() {
    for writes in [true, false] {
        let world = World::with(&members_update());
        let alice = world.open(&world.disk(0xa1, 1));
        let mut bob = Browser::open(&world, 0xb0, 10);
        let project = world.project(&alice, &[&bob.tabs[0]]);
        world.settle(&[&alice, &bob.tabs[0], &bob.tabs[1]]);
        let known = bob.tabs.pop().unwrap();
        bob.tabs[0].task(&world, project, "slow");
        alice.task(&world, project, "owner");
        let open = known.follow("tasks");
        for _ in 0..2 {
            world.settle(&[&alice, &known]);
        }
        drop(open);
        drop(known);
        bob.offline();

        let tab = world.start(&world.tab(bob.worker(), &bob.store, 13), false);
        tab.client.advance_settle_clock(std::time::Duration::ZERO);
        let marks = || -> Vec<bool> {
            let refused = |space: &HeldSpace| space.mark(0) == Some(&KeyMark::Refused);
            (tab.client).with_held(|held| held.spaces().iter().map(refused).collect())
        };
        assert_eq!(marks(), [false, false]);
        let _open = (tab.follow("tasks"), alice.follow("tasks"));
        let mut expected = vec!["owner", "slow"];
        if writes {
            tab.task(&world, project, "offline");
            assert!(tab.titles(&world, project).contains(&"offline".to_owned()));
            expected.insert(0, "offline");
        }
        bob.online(&world);
        for _ in 0..4 {
            (tab.client).advance_settle_clock(std::time::Duration::from_secs(3));
            world.settle(&[&tab, &alice]);
        }
        assert_eq!(marks().iter().filter(|refused| **refused).count(), 1);
        for _ in 0..4 {
            (bob.tabs[0].client).advance_settle_clock(std::time::Duration::from_secs(3));
            world.settle(&[&tab, &bob.tabs[0], &alice]);
        }
        for device in [&tab, &alice] {
            assert_eq!(device.held(), []);
            assert_eq!(device.titles(&world, project), expected, "writes: {writes}");
        }
    }
}

/// Trips until Alice sees a task she adds, and until the server has it.
fn trips_of_a_new_task(
    world: &World,
    slow: &SlowLink,
    alice: &Device,
    project: uuid::Uuid,
) -> (usize, usize) {
    let (before, start) = (world.stored("tasks"), slow.now.get());
    let mut write = std::pin::pin!(alice.retried(async || {
        let cells = task(project, "new");
        alice.db.insert("tasks", cells, Default::default()).await
    }));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let mut shown = None;
    while shown.is_none() || world.stored("tasks") == before {
        if shown.is_none()
            && let std::task::Poll::Ready(result) = write.as_mut().poll(&mut context)
        {
            result.unwrap();
            shown = Some(slow.now.get() - start);
        }
        slow.trip(world, alice);
        assert!(slow.now.get() - start < 80, "{shown:?} {:?}", alice.held());
    }
    (shown.unwrap(), slow.now.get() - start)
}

/// Contract: a new row is in the app before the authority was asked anything
/// about its key: with no key of the project here yet, with one of an earlier
/// run, and after a change of the members.
#[test]
fn a_new_row_is_shown_before_its_key_is_checked() {
    for tab in [false, true] {
        for owner in [true, false] {
            let world = World::with(&members_update());
            let worker = tab.then(|| world.worker(account(0xa1), 9));
            let store = MemoryStore::new();
            let disk = match &worker {
                Some(worker) => world.tab(worker, &store, 1),
                None => world.disk(0xa1, 1),
            };
            let mut alice = world.open(&disk);
            let bob = world.open(&world.disk(0xb0, 2));
            let carol = world.open(&world.disk(0xc0, 3));
            let (own, by) = if owner {
                (&alice, &bob)
            } else {
                (&bob, &alice)
            };
            let project = world.project(own, &[by, &carol]);
            world.settle(&[&alice, &bob, &carol]);
            alice.offline();
            let slow = SlowLink::default();
            slow.connect(&world, &worker, &mut alice);
            for _ in 0..40 {
                slow.trip(&world, &alice);
            }
            let case = format!("tab {tab}, owner {owner}");
            let first = trips_of_a_new_task(&world, &slow, &alice, project);
            assert_eq!(first.0, 0, "{case}: without a key {first:?}");
            world.settle(&[&alice, &bob, &carol]);
            alice.offline();
            drop(alice);
            let mut alice = world.start(&disk, false);
            slow.connect(&world, &worker, &mut alice);
            for _ in 0..40 {
                slow.trip(&world, &alice);
            }
            let again = trips_of_a_new_task(&world, &slow, &alice, project);
            assert_eq!(again.0, 0, "{case}: opened again {again:?}");
            bob.remove(project, &carol);
            for _ in 0..40 {
                slow.trip(&world, &alice);
            }
            let removed = trips_of_a_new_task(&world, &slow, &alice, project);
            assert_eq!(removed.0, 0, "{case}: after a removal {removed:?}");
        }
    }
}

/// The tasks at the authority sealed under a key `device` holds.
fn open_to(world: &World, device: &Device) -> Vec<uuid::Uuid> {
    let rows = all(&world.server, Query::from("tasks")).unwrap();
    let open = rows.iter().filter(|row| {
        let Some(Value::Bytes(title)) = cells_of(row).get("title").cloned() else {
            panic!("no title");
        };
        let sealed = jazz_e2ee::records::read_stored_record(&title).unwrap();
        device.client.with_held(|held| {
            (held.spaces().iter()).any(|space| space.depth_of(sealed.epoch_id).is_some())
        })
    });
    open.map(|row| row.row_uuid().0).collect()
}

/// Contract: a new row stored under a key that was not checked since the app
/// opened stays here over a restart. If the key was replaced meanwhile, the
/// row goes up under the new one, which the removed member cannot open.
#[test]
fn a_new_row_goes_up_under_the_key_that_replaced_its_own() {
    let world = World::with(&members_update());
    let alice = world.open(&world.disk(0xa1, 1));
    let disk = world.disk(0xb0, 2);
    let mut bob = world.open(&disk);
    let mallory = world.open(&world.disk(0xc0, 3));
    let project = world.project(&alice, &[&bob, &mallory]);
    let _open = alice.follow("tasks");
    alice.task(&world, project, "first");
    for _ in 0..3 {
        world.settle(&[&alice, &bob, &mallory]);
    }
    bob.task(&world, project, "earlier");
    world.settle(&[&alice, &bob, &mallory]);
    assert_eq!(bob.held(), []);
    bob.offline();
    alice.remove(project, &mallory);
    alice.task(&world, project, "under the new key");
    world.settle(&[&alice]);
    assert_eq!(world.stored("__e2ee_space_successors"), 1);
    bob.task(&world, project, "new");
    drop(bob);
    let mut bob = world.start(&disk, false);
    let before = world.stored("tasks");
    world.online(&mut bob);
    for _ in 0..3 {
        world.settle(&[&alice, &bob]);
    }
    assert_eq!(bob.held(), []);
    assert_eq!(world.stored("tasks"), before + 1);
    assert_eq!(world.stored("__e2ee_space_successors"), 1);
    let titles = ["earlier", "first", "new", "under the new key"];
    assert_eq!(alice.titles(&world, project), titles);
    assert_eq!(
        open_to(&world, &mallory).len(),
        2,
        "those before the removal"
    );
}

/// Contract: a tab lets a row of another go up only after a check of the key
/// that began once the row was there. One it made for its own row, before a
/// member was removed elsewhere, says nothing about it: the row goes up under
/// the new key, though the tab that wrote it stands still.
///
/// ```text
/// tab 1 ──removes Mallory, writes──► checks the key ──► stands still ──► asked
/// Alice ───────────────────────────────removes Carol──► new key
/// tab 2 ─────────────────────────────────────────────────writes──► stands still
/// ```
#[test]
fn a_tabs_check_does_not_count_for_a_later_row_of_another() {
    let world = World::with(&members_update());
    let alice = world.open(&world.disk(0xa1, 1));
    let mallory = world.open(&world.disk(0xc0, 3));
    let carol = world.open(&world.disk(0xd0, 4));
    let bob = Browser::open(&world, 0xb0, 10);
    let [one, two] = &bob.tabs[..] else {
        panic!("two tabs");
    };
    let project = world.project(&alice, &[one, &mallory, &carol]);
    alice.task(&world, project, "first");
    for _ in 0..2 {
        world.settle(&[&alice, one, two, &mallory, &carol]);
    }
    let turn = |tab: &Device, runs: bool| {
        if runs {
            tab.drive();
        }
        block_on(tab.db.tick()).unwrap();
        block_on(bob.worker().db.tick()).unwrap();
        block_on(world.server.tick()).unwrap();
    };
    one.remove(project, &mallory);
    one.task(&world, project, "one");
    let mut turns = 0;
    while world.stored("tasks") < 2 {
        turn(one, true);
        turns += 1;
        assert!(turns < 1_000, "tab 1's own row went up");
    }
    // She has the key of that row.
    world.settle(&[&alice, &carol]);
    assert_eq!(open_to(&world, &carol).len(), 2);
    alice.remove(project, &carol);
    alice.task(&world, project, "under the new key");
    world.settle(&[&alice]);
    assert_eq!(world.stored("__e2ee_space_successors"), 2);
    let row = two.task(&world, project, "two");
    // Its worker has the row.
    (0..2).for_each(|_| turn(two, false));
    (0..20).for_each(|_| turn(one, false));
    for _ in 0..3 {
        world.settle(&[&alice, one]);
    }
    assert_eq!(world.stored("tasks"), 4);
    assert!(!open_to(&world, &carol).contains(&row));
}

/// Contract: a rotation that failed counts for the rows that waited for it,
/// not for later ones: they have it tried again. If that fails too, they go
/// up under the old key as well, and stay under it; once the reason has
/// passed, nothing goes up under it any more.
#[test]
fn a_rotation_that_failed_is_tried_again_for_a_later_row() {
    let world = World::with(&members_update());
    let alice = world.open(&world.disk(0xa1, 1));
    let bob = world.open(&world.disk(0xb0, 2));
    let mallory = world.open(&world.disk(0xc0, 3));
    let project = world.project(&alice, &[&bob, &mallory]);
    let _open = (alice.follow("tasks"), bob.follow("tasks"));
    alice.task(&world, project, "first");
    (0..3).for_each(|_| world.settle(&[&alice, &bob, &mallory]));
    bob.task(&world, project, "second");
    (0..2).for_each(|_| world.settle(&[&alice, &bob, &mallory]));
    let who = account_id(alice.who);
    alice.remove(project, &mallory);
    world.settle(&[&alice]);
    assert_eq!(world.stored("__e2ee_space_successors"), 0);
    drop(alice);

    bob.client.hide_device_keys_for_test(Some(who));
    world.settle(&[&bob]);
    // None waits, as none would without waiting writes: each has the rotation
    // tried again, and goes up under the old key.
    let failures = || {
        let told = bob.told.borrow();
        let failed = |told: &&Report| matches!(told, Report::RotationFailed { .. });
        told.iter().filter(failed).count()
    };
    let mut during = BTreeSet::new();
    for (before, seconds) in [0, 0, 120, 600].into_iter().enumerate() {
        (bob.client).advance_settle_clock(std::time::Duration::from_secs(seconds));
        let told = failures();
        during.insert(bob.task(&world, project, "while it fails"));
        world.settle(&[&bob]);
        assert_eq!(world.stored("tasks"), 3 + before);
        assert_eq!(bob.held(), []);
        assert!(failures() > told, "{before}: tried again");
    }

    bob.client.hide_device_keys_for_test(None);
    let settle = || {
        (bob.client).advance_settle_clock(std::time::Duration::from_secs(120));
        world.settle(&[&bob]);
    };
    settle();
    for title in ["later", "last"] {
        let row = bob.task(&world, project, title);
        (0..2).for_each(|_| settle());
        assert!(!open_to(&world, &mallory).contains(&row), "{title}");
    }
    assert_eq!(world.stored("tasks"), 8);
    // A row that went up is not sealed again: these stay under the old key.
    let stay: BTreeSet<_> = open_to(&world, &mallory).into_iter().collect();
    assert_eq!(stay.intersection(&during).count(), 4);
    assert_eq!(world.stored("__e2ee_space_successors"), 1);
}

/// Contract: a tab that lets a new row go up first takes in the removal it
/// received, whether it stood still meanwhile and the row is another tab's,
/// or it runs and the row is its own.
///
/// ```text
/// tab 1 ──checked the key──► stands still ─────────────► goes on, is asked
/// Alice ─────────────────────removes Mallory
/// tab 2 ───────────────────────────────────writes──► closes
/// ```
#[test]
fn a_tab_takes_in_a_removal_before_a_new_row_goes_up() {
    for stands_still in [true, false] {
        let world = World::with(&members_update());
        let alice = world.open(&world.disk(0xa1, 1));
        let mallory = world.open(&world.disk(0xc0, 3));
        let mut bob = Browser::open(&world, 0xb0, 10);
        let project = world.project(&alice, &[&bob.tabs[0], &mallory]);
        let mut open: Vec<_> = bob.tabs.iter().map(|tab| tab.follow("tasks")).collect();
        alice.task(&world, project, "first");
        let settle = |tabs: &[Device]| {
            let tabs: Vec<&Device> = [&alice, &mallory].into_iter().chain(tabs).collect();
            (0..2).for_each(|_| world.settle(&tabs));
        };
        settle(&bob.tabs);
        if stands_still {
            for tab in &bob.tabs {
                tab.task(&world, project, "checked");
                settle(&bob.tabs);
            }
        } else {
            // The second tab is opened again while the first one's row waits.
            bob.offline();
            bob.tabs[1].task(&world, project, "offline");
            for _ in 0..4 {
                block_on(bob.tabs[1].db.tick()).unwrap();
                block_on(bob.worker().db.tick()).unwrap();
            }
            drop(bob.tabs.pop());
            let tab = world.start(&world.tab(bob.worker(), &bob.store, 20), true);
            open.push(tab.follow("tasks"));
            bob.tabs.push(tab);
            bob.online(&world);
            settle(&bob.tabs);
        }
        let before = world.stored("tasks");
        alice.remove(project, &mallory);
        world.settle(&[&alice]);
        drop(alice);
        let row = if stands_still {
            let two = bob.tabs.pop().unwrap();
            let turns = || {
                for _ in 0..40 {
                    block_on(two.db.tick()).unwrap();
                    block_on(bob.worker().db.tick()).unwrap();
                    block_on(world.server.tick()).unwrap();
                }
            };
            turns();
            let row = two.task(&world, project, "secret");
            for _ in 0..4 {
                block_on(two.db.tick()).unwrap();
                block_on(bob.worker().db.tick()).unwrap();
            }
            row
        } else {
            bob.tabs[0].task(&world, project, "secret")
        };
        let tabs: Vec<&Device> = bob.tabs.iter().collect();
        (0..3).for_each(|_| world.settle(&tabs));
        let case = format!("stands still: {stands_still}");
        assert_eq!(world.stored("tasks"), before + 1, "{case}: it went up");
        assert!(!open_to(&world, &mallory).contains(&row), "{case}");
    }
}

/// Contract: whoever was removed while their app was closed is told that the
/// row they add then was refused; it never goes up, and is gone here.
#[test]
fn a_new_row_of_someone_removed_while_their_app_was_closed_is_refused() {
    let world = World::with(&members_update());
    let alice = world.open(&world.disk(0xa1, 1));
    let disk = world.disk(0xb0, 2);
    let mut bob = world.open(&disk);
    let project = world.project(&alice, &[&bob]);
    alice.task(&world, project, "first");
    for _ in 0..3 {
        world.settle(&[&alice, &bob]);
    }
    bob.task(&world, project, "earlier");
    world.settle(&[&alice, &bob]);
    bob.offline();
    drop(bob);
    alice.remove(project, &world.start(&disk, false));
    world.settle(&[&alice]);
    let before = world.stored("tasks");
    let bob = world.start(&disk, true);
    // Stored first: the app is told of the refusal afterwards.
    bob.write(&world, "tasks", task(project, "after")).unwrap();
    for _ in 0..4 {
        world.settle(&[&alice, &bob]);
    }
    assert_eq!(world.stored("tasks"), before);
    assert_eq!(bob.held(), []);
    assert!(!bob.titles(&world, project).contains(&"after".to_owned()));
}
