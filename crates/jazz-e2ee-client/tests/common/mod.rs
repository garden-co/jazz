//! A real authority `Db` and client `Db`s opened with the runtime's hooks,
//! linked in memory, and the keys a device holds for a space, made with
//! `jazz-e2ee`'s own record builders.

#![allow(dead_code)]

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::rc::Rc;

use futures::future::LocalBoxFuture;
use jazz::app_id::AppId;
use jazz::db::{
    Db, DbConfig, DbIdentity, ErrorCode, FileOptions, ReadOpts, ReadTier, SubscriberId,
    SyncMessage, Transport, TransportError, Upstream, block_on, encode_frames,
};
use jazz::e2ee::{
    E2eeDeclarations, EncryptedColumn, EncryptionEntry, EncryptionSettings, PlainType,
};
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::protocol::{LensOp, MigrationLens, TableLens};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder};
use jazz_e2ee::OsRandom;
use jazz_e2ee::Zeroizing;
use jazz_e2ee::agility::MechanismConfig;
use jazz_e2ee::protocol::account::build::{self, AccountWriter, LocalDevice, RootAuthority};
use jazz_e2ee::protocol::account::{
    AccountKeyEvidence, AccountReplay, PrivateAccountLedger, PublicAccountLedger, verify_private,
};
use jazz_e2ee::protocol::content::{CreationFate, HeldSpace};
use jazz_e2ee::protocol::domain::AppDomain;
use jazz_e2ee::protocol::records::space::SpaceAddress;
use jazz_e2ee::protocol::space::AccountDirectory;
use jazz_e2ee::protocol::space::build::{Author, RootRecords, SpaceWriter, space_root};
use jazz_e2ee::protocol::{Accepted, Position};
use jazz_e2ee::registry::Registry;
use jazz_e2ee_client::testing::StoreWithSaveHook;
use jazz_e2ee_client::{
    ClientConfig, ClientError, E2eeClient, MemoryStore, PrivateStore, Report, StoreError, Stored,
};

pub const ALICE: &str = "a11ce000-0000-5000-8000-00000000a11c";
pub const SECRET: &str = "PLAINTEXT-SECRET";
pub const ENVIRONMENT: &str = "test";

pub fn app_id() -> AppId {
    AppId::from_name("jazz-e2ee-client-tests")
}

pub fn allow_all() -> TablePolicies {
    TablePolicies::new()
        .with_select(PolicyExpr::True)
        .with_insert(PolicyExpr::True)
        .with_update(Some(PolicyExpr::True), PolicyExpr::True)
        .with_delete(PolicyExpr::True)
}

/// `projects(name)`, the space table; `notes(projectId, title, body,
/// __e2ee_eq_body, note, attachment, rank)` whose `body` (text, with an
/// equality index), `note` (optional text), `attachment` (optional bytes)
/// and `rank` (optional integer) are encrypted, each stored as required
/// bytes, as the protocol prescribes.
pub fn schema() -> JazzSchema {
    JazzSchema::new(&app_schema()).unwrap()
}

/// The app's tables, before compiling.
pub fn app_schema() -> jazz::tools::Schema {
    SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("projects")
                .column("name", ColumnType::Text)
                .policies(allow_all()),
        )
        .table(
            TableSchemaBuilder::new("notes")
                .fk_column("projectId", "projects")
                .column("title", ColumnType::Text)
                .column("body", ColumnType::Bytea)
                .nullable_column("__e2ee_eq_body", ColumnType::Bytea)
                .nullable_column("__e2ee_eq_note", ColumnType::Bytea)
                .column("note", ColumnType::Bytea)
                .column("attachment", ColumnType::Bytea)
                .column("rank", ColumnType::Bytea)
                .nullable_column("plainNote", ColumnType::Text)
                .policies(allow_all()),
        )
        .table(
            TableSchemaBuilder::new("vaults")
                .column("label", ColumnType::Text)
                .column("secret", ColumnType::Bytea)
                .policies(allow_all()),
        )
        .build()
}

/// The schema before a migration added `notes`' encrypted columns.
pub fn schema_before_contents() -> JazzSchema {
    JazzSchema::new(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("projects")
                    .column("name", ColumnType::Text)
                    .policies(allow_all()),
            )
            .table(
                TableSchemaBuilder::new("notes")
                    .fk_column("projectId", "projects")
                    .column("title", ColumnType::Text)
                    .nullable_column("plainNote", ColumnType::Text)
                    .policies(allow_all()),
            )
            .table(
                TableSchemaBuilder::new("vaults")
                    .column("label", ColumnType::Text)
                    .column("secret", ColumnType::Bytea)
                    .policies(allow_all()),
            )
            .build(),
    )
    .unwrap()
}

/// The migration that adds the encrypted columns (and the equality column)
/// with the empty value, as the protocol's lens does.
pub fn add_contents() -> MigrationLens {
    let add = |column: &str| LensOp::AddColumn {
        column: column.into(),
        default: Value::Bytes(Vec::new()),
    };
    MigrationLens::new(
        schema_before_contents().version_id(),
        schema().version_id(),
        vec![TableLens {
            source_table: "notes".into(),
            target_table: "notes".into(),
            ops: [
                "body",
                "__e2ee_eq_body",
                "__e2ee_eq_note",
                "note",
                "attachment",
                "rank",
            ]
            .into_iter()
            .map(add)
            .collect(),
        }],
    )
    .unwrap()
}

/// A database config of the current schema that knows the migration.
pub fn migrated(config: DbConfig) -> DbConfig {
    config.with_migrations(vec![schema_before_contents()], vec![add_contents()])
}

pub fn encrypted(column_type: ColumnType, nullable: bool) -> EncryptedColumn {
    EncryptedColumn {
        plain: PlainType {
            column_type,
            nullable,
            default: None,
        },
        sealed_type: None,
        merge: None,
    }
}

pub fn declarations() -> E2eeDeclarations {
    declarations_with(EncryptionSettings::default())
}

pub fn declarations_with(settings: EncryptionSettings) -> E2eeDeclarations {
    E2eeDeclarations {
        app_id: app_id(),
        environment: ENVIRONMENT.to_owned(),
        settings,
        tables: BTreeMap::from([
            (
                "vaults".to_owned(),
                EncryptionEntry {
                    space: "id".to_owned(),
                    scope: "vaults".to_owned(),
                    columns: BTreeMap::from([(
                        "secret".to_owned(),
                        encrypted(ColumnType::Text, true),
                    )]),
                    equality: Vec::new(),
                },
            ),
            (
                "notes".to_owned(),
                EncryptionEntry {
                    space: "projectId".to_owned(),
                    scope: "projects".to_owned(),
                    columns: BTreeMap::from([
                        ("body".to_owned(), encrypted(ColumnType::Text, false)),
                        ("note".to_owned(), encrypted(ColumnType::Text, true)),
                        ("attachment".to_owned(), encrypted(ColumnType::Bytea, true)),
                        ("rank".to_owned(), encrypted(ColumnType::Integer, true)),
                    ]),
                    equality: vec!["body".to_owned()],
                },
            ),
        ]),
    }
}

/// Opens alice's runtime on `store`.
pub fn open_client(store: Rc<dyn PrivateStore>) -> E2eeClient {
    open_client_with(store, declarations())
}

pub fn open_client_with(store: Rc<dyn PrivateStore>, declarations: E2eeDeclarations) -> E2eeClient {
    block_on(E2eeClient::open(ClientConfig {
        store,
        declarations,
        account_id: ALICE.to_owned(),
        registry: Registry::builtin(),
        random: Box::new(OsRandom),
        device_account: None,
    }))
    .unwrap()
}

pub fn identity(node: u8) -> DbIdentity {
    DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author: AuthorSubject::SYSTEM,
    }
}

pub fn authority() -> Db {
    let server = block_on(Db::open(DbConfig::new(schema(), identity(0)))).unwrap();
    jazz::db::block_on(server.set_authority()).unwrap();
    server
}

/// An online client holding the key of a new `plans` space.
pub fn client_in_space() -> (Db, E2eeClient, Db, Upstream, uuid::Uuid) {
    let server = authority();
    let client = open_client(Rc::new(MemoryStore::new()));
    let (db, link, _) = online(&client, &server, None);
    let space = project(&db, "plans");
    hold_new_space(&client, &db, space);
    (server, client, db, link, space)
}

/// A client database with the runtime's hooks, in memory or at `path`.
pub fn client_db(client: &E2eeClient, path: Option<&Path>) -> Db {
    let config = DbConfig::new(schema(), identity(1)).with_e2ee(client.hooks());
    match path {
        Some(path) => block_on(Db::open_at(config, path, FileOptions::default())).unwrap(),
        None => block_on(Db::open(config)).unwrap(),
    }
}

/// A transport that keeps every frame it sends, as bytes on the wire.
struct Recorded {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    wire: Rc<RefCell<Vec<u8>>>,
    refusals: Option<ReadRefusals>,
    /// Changes each message before it is sent, as another build would
    /// have sent it.
    rewrite: Option<Rewrite>,
    /// The wire features both ends negotiated: none, unless a test asks.
    features: jazz::wire::WireFeatures,
}

thread_local! {
    /// Messages sent over this test's in-memory links, either way.
    static SENT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

pub fn note_sent() {
    SENT.set(SENT.get() + 1);
}

/// Runs `turn` at most `turns` times, until two in a row sent nothing over
/// any link: another would find nothing new to take.
pub fn until_quiet(turns: usize, mut turn: impl FnMut()) {
    let mut quiet = 0;
    for _ in 0..turns {
        let before = SENT.get();
        turn();
        quiet = if SENT.get() == before { quiet + 1 } else { 0 };
        if quiet == 2 {
            return;
        }
    }
}

pub type Rewrite = fn(SyncMessage) -> SyncMessage;

type ReadRefusals = Rc<RefCell<BTreeMap<String, &'static str>>>;

impl Transport for Recorded {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        note_sent();
        let message = match self.rewrite {
            Some(rewrite) => rewrite(message),
            None => message,
        };
        for frame in encode_frames(message.clone())? {
            self.wire.borrow_mut().extend(frame);
        }
        if let SyncMessage::Read { id, query, .. } = &message
            && let Some(refusals) = &self.refusals
            && let Some(message) = refusals.borrow().get(&query.table)
        {
            self.inbound.borrow_mut().push_back(SyncMessage::Refused {
                id: *id,
                code: ErrorCode::Query,
                message: (*message).to_owned(),
            });
        } else {
            self.out.borrow_mut().push_back(message);
        }
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        self.features
    }

    fn features_known(&self) -> bool {
        true
    }
}

/// `client` connected to `server`; every frame either sends is recorded.
pub fn link(client: &Db, server: &Db) -> (Upstream, Rc<RefCell<Vec<u8>>>) {
    link_as(client, server, AuthorSubject::SYSTEM)
}

/// `client` connected to `server`, which serves it as `who`.
pub fn link_as(client: &Db, server: &Db, who: AuthorSubject) -> (Upstream, Rc<RefCell<Vec<u8>>>) {
    link_as_refusing_reads(client, server, who, None)
}

pub fn link_as_refusing_reads(
    client: &Db,
    server: &Db,
    who: AuthorSubject,
    refusals: Option<ReadRefusals>,
) -> (Upstream, Rc<RefCell<Vec<u8>>>) {
    link_with_features(client, server, who, refusals, jazz::wire::FEATURE_NONE)
}

/// [`link_as_refusing_reads`] over a link that negotiated `features`.
pub fn link_with_features(
    client: &Db,
    server: &Db,
    who: AuthorSubject,
    refusals: Option<ReadRefusals>,
    features: jazz::wire::WireFeatures,
) -> (Upstream, Rc<RefCell<Vec<u8>>>) {
    let (link, _, wire) = link_with(client, server, who, refusals, None, features);
    (link, wire)
}

/// [`link_as`], with the server's end of it: once that is disconnected, what
/// the client sent and the server did not take yet is lost.
pub fn link_to_lose(client: &Db, server: &Db, who: AuthorSubject) -> (Upstream, SubscriberId) {
    let none = jazz::wire::FEATURE_NONE;
    let (link, subscriber, _) = link_with(client, server, who, None, None, none);
    (link, subscriber)
}

fn link_with(
    client: &Db,
    server: &Db,
    who: AuthorSubject,
    refusals: Option<ReadRefusals>,
    rewrite: Option<Rewrite>,
    features: jazz::wire::WireFeatures,
) -> (Upstream, SubscriberId, Rc<RefCell<Vec<u8>>>) {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let wire = Rc::new(RefCell::new(Vec::new()));
    let link = block_on(client.connect_upstream(Box::new(Recorded {
        out: up.clone(),
        inbound: down.clone(),
        wire: wire.clone(),
        refusals,
        rewrite: None,
        features,
    })));
    let subscriber = jazz::db::block_on(server.accept_subscriber(
        Box::new(Recorded {
            out: down,
            inbound: up,
            wire: wire.clone(),
            refusals: None,
            rewrite,
            features,
        }),
        who,
    ))
    .unwrap();
    (link, subscriber, wire)
}

/// `client` connected to `server` as `who`'s session pinned to `bundle`:
/// the server checks its writes by that bundle's policies.
pub fn link_pinned(
    client: &Db,
    server: &Db,
    who: AuthorSubject,
    bundle: jazz::catalogue::BundleId,
) -> (Upstream, Rc<RefCell<Vec<u8>>>) {
    let features = jazz::wire::FEATURE_NONE;
    let (link, _, wire) = link_pinned_with(client, server, who, bundle, None, features, None);
    (link, wire)
}

/// [`link_pinned`] for a session with its own claims, over a link that
/// negotiated `features`, `rewrite` changing what the server sends; the
/// server's side of it too.
pub fn link_pinned_with(
    client: &Db,
    server: &Db,
    who: AuthorSubject,
    bundle: jazz::catalogue::BundleId,
    claims: Option<BTreeMap<String, Value>>,
    features: jazz::wire::WireFeatures,
    rewrite: Option<Rewrite>,
) -> (Upstream, SubscriberId, Rc<RefCell<Vec<u8>>>) {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let wire = Rc::new(RefCell::new(Vec::new()));
    let link = block_on(client.connect_upstream(Box::new(Recorded {
        out: up.clone(),
        inbound: down.clone(),
        wire: wire.clone(),
        refusals: None,
        rewrite: None,
        features,
    })));
    let session = block_on(server.accept_pinned_subscriber(
        Box::new(Recorded {
            out: down,
            inbound: up,
            wire: wire.clone(),
            refusals: None,
            rewrite,
            features,
        }),
        who,
        claims,
        Some(bundle),
    ))
    .unwrap();
    (link, session, wire)
}

/// Publish `app` to `server` through the deploy pipeline the server runs,
/// returning its bundle, which is the one the loader computed.
pub fn deploy(
    server: &Db,
    app: &jazz::tools::deployment::artifact::LoadedApp,
) -> jazz::catalogue::BundleId {
    use jazz::catalogue::{CatalogueLens, CataloguePut, Permissions, bundle_id};
    use jazz::tools::SchemaHash;
    use jazz::tools::deployment::{
        DeploymentCatalogue, prepare_catalogue_change, prepare_encrypted_deployment,
    };

    let rows = block_on(server.catalogue()).unwrap();
    let stored = DeploymentCatalogue {
        schemas: rows.schemas.iter().map(|s| s.schema.clone()).collect(),
        ..Default::default()
    };
    let (prepared, _) =
        prepare_encrypted_deployment(&stored, app.deployment_request(false), app.encryption())
            .unwrap();
    let source = prepared.active_schema().public_schema();
    let hash = SchemaHash::compute(source);
    let permissions: Permissions = source
        .iter()
        .filter(|(_, table)| table.policies != TablePolicies::default())
        .map(|(name, table)| (*name, table.policies.clone()))
        .collect();
    let put = CataloguePut {
        schemas: prepared.schemas().iter().map(|s| (s.clone(), 1)).collect(),
        lenses: prepared
            .migrations()
            .iter()
            .map(|lens| CatalogueLens {
                source: lens.source_hash,
                target: lens.target_hash,
                published_at: 1,
                forward: lens.forward.clone(),
            })
            .collect(),
        bundles: vec![(hash, permissions.clone(), 1)],
        ..Default::default()
    };
    let change = prepare_catalogue_change(&prepared, &rows, put).unwrap();
    block_on(server.apply_catalogue(change)).unwrap();
    let bundle = bundle_id(&hash, &permissions).unwrap();
    assert_eq!(bundle, app.bundle());
    bundle
}

pub fn pump(server: &Db, client: &Db) {
    for _ in 0..10 {
        block_on(client.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    block_on(client.tick()).unwrap();
}

/// A client database linked to `server` and synced once, so the runtime
/// knows the catalogue identities.
pub fn online(
    client: &E2eeClient,
    server: &Db,
    path: Option<&Path>,
) -> (Db, Upstream, Rc<RefCell<Vec<u8>>>) {
    let db = client_db(client, path);
    let (upstream, wire) = link(&db, server);
    pump(server, &db);
    assert!(
        jazz::db::block_on(client.prepare(&db)).unwrap(),
        "identities after one sync"
    );
    (db, upstream, wire)
}

pub fn local() -> ReadOpts {
    ReadOpts::for_read_tier(ReadTier::LocalOnly)
}

pub fn all(db: &Db, query: Query) -> Result<Vec<jazz::db::CurrentRow>, jazz::db::Error> {
    let prepared = db.prepare_query(&query)?;
    block_on(db.all(&prepared, local()))
}

pub fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

pub fn project(db: &Db, name: &str) -> uuid::Uuid {
    let row = block_on(db.insert(
        "projects",
        BTreeMap::from([("name".to_owned(), text(name))]),
        Default::default(),
    ))
    .unwrap();
    row.row_uuid().0
}

pub fn note(space: uuid::Uuid, body: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("projectId".to_owned(), Value::Uuid(space)),
        ("title".to_owned(), text("title")),
        ("body".to_owned(), text(body)),
    ])
}

pub fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

/// The space address of project `space` as the runtime sees it.
pub fn address(db: &Db, space: uuid::Uuid) -> SpaceAddress {
    address_in(db, "projects", space)
}

/// The address of the space that row `space` of space table `scope` is.
pub fn address_in(db: &Db, scope: &str, space: uuid::Uuid) -> SpaceAddress {
    let scope = jazz::db::block_on(db.table_identity(scope))
        .unwrap()
        .unwrap()
        .0;
    SpaceAddress::new(&scope.to_string(), &space.to_string()).unwrap()
}

/// Alice's account bootstrapped with `device` and a new root of the space
/// at `address`, with its key, built and checked with the protocol's own
/// builders. The rows stay in this fixture: the runtime's hooks only need
/// the held key.
pub fn new_root(device: &LocalDevice, address: &SpaceAddress) -> RootRecords {
    let registry = Registry::builtin();
    let config = MechanismConfig::default();
    let domain = AppDomain::new(
        &app_id().as_object_id().uuid().to_string(),
        Some(ENVIRONMENT),
    )
    .unwrap();
    let mut random = OsRandom;
    let suite = registry.select(&config).unwrap();
    let writer = AccountWriter {
        account_secret_root_id: None,
        suite,
        registry: &registry,
        domain: &domain,
        account_id: ALICE,
    };
    let mut public = PublicAccountLedger::new(ALICE, Position(1));
    let mut private = PrivateAccountLedger::new(Position(1));
    private
        .requests
        .push(Accepted::new(Position(1), device.request()));
    public.keys.push(Accepted::new(
        Position(1),
        device.keys_row(&mut random).unwrap(),
    ));
    let permit = build::check_bootstrap(&writer, device, &public, &private).unwrap();
    let records =
        build::account_root(&writer, device, &permit, RootAuthority::App, &mut random).unwrap();
    public.through = Position(2);
    private.through = Position(2);
    private
        .identities
        .push(Accepted::new(Position(2), records.identity));
    public.roots.push(Accepted::new(Position(2), records.root));
    public
        .account_keys
        .push(Accepted::new(Position(2), records.account_key));
    let replay = AccountReplay::new(&public, &domain, &registry).unwrap();
    let state = replay.current().unwrap().unwrap();
    let evidence = verify_private(&replay, &state, &private).unwrap();
    let key = AccountKeyEvidence::new(&replay, &state, &evidence)
        .unwrap()
        .acquire(&device.id, std::slice::from_ref(&device.sealing))
        .unwrap();
    let ledgers = vec![public.clone()];
    let directory = AccountDirectory::new(&ledgers, &domain, &registry, Position(2)).unwrap();
    let author = Author::new(&directory, ALICE, &key, device).unwrap();
    let space_writer = SpaceWriter {
        suite,
        registry: &registry,
        domain: &domain,
        account_id: ALICE,
    };
    space_root(&space_writer, address, &author, &mut random).unwrap()
}

/// The device's key of `root` as an accepted creation leaves it.
pub fn held(root: &RootRecords) -> HeldSpace {
    let domain = AppDomain::new(
        &app_id().as_object_id().uuid().to_string(),
        Some(ENVIRONMENT),
    )
    .unwrap();
    let mut held =
        HeldSpace::from_creation(&Registry::builtin(), &domain, root, "creation").unwrap();
    held.settle(CreationFate::Accepted, Some(&root.root.id));
    held
}

/// A new space root's key, held as an accepted creation leaves it.
pub fn new_space_key(device: &LocalDevice, address: &SpaceAddress) -> HeldSpace {
    held(&new_root(device, address))
}

/// Keeps a new key for project `space`, as an accepted creation would,
/// and returns its root's ID.
pub fn hold_new_space(client: &E2eeClient, db: &Db, space: uuid::Uuid) -> String {
    let held = new_space_key(&client.device().unwrap(), &address(db, space));
    let root_id = held.root_id().to_owned();
    client.record_fixture_rotation_check(held.address());
    block_on(client.keep(held)).unwrap();
    root_id
}

/// Reads the stored verification depth of a fixture's held document.
pub fn stored_verified_depth(store: &MemoryStore, root: &str) -> Option<u64> {
    let name = format!("held-{root}");
    store.scopes().into_iter().find_map(|scope| {
        let stored = block_on(store.load(&scope, &name)).unwrap()?;
        let value: serde_json::Value = serde_json::from_slice(&stored.bytes).unwrap();
        value["verification"][0].as_u64()
    })
}

/// A memory store whose protection of secrets stands in for an operating
/// system key store: it scrambles them with a key held only in this
/// process, so what the store keeps cannot be unprotected without it.
#[derive(Clone)]
pub struct ProtectedStore {
    pub inner: MemoryStore,
    pub key: u8,
}

impl PrivateStore for ProtectedStore {
    fn load<'a>(
        &'a self,
        scope: &'a str,
        doc: &'a str,
    ) -> LocalBoxFuture<'a, Result<Option<Stored>, StoreError>> {
        self.inner.load(scope, doc)
    }

    fn open_scope<'a>(&'a self, scope: &'a str) -> LocalBoxFuture<'a, Result<u64, StoreError>> {
        self.inner.open_scope(scope)
    }

    fn save<'a>(
        &'a self,
        scope: &'a str,
        incarnation: u64,
        doc: &'a str,
        bytes: &'a [u8],
        expected: Option<u64>,
    ) -> LocalBoxFuture<'a, Result<u64, StoreError>> {
        self.inner.save(scope, incarnation, doc, bytes, expected)
    }

    fn list<'a>(&'a self, scope: &'a str) -> LocalBoxFuture<'a, Result<Vec<String>, StoreError>> {
        self.inner.list(scope)
    }

    fn delete<'a>(&'a self, scope: &'a str) -> LocalBoxFuture<'a, Result<(), StoreError>> {
        self.inner.delete(scope)
    }

    fn protect<'a>(&'a self, secret: &'a [u8]) -> LocalBoxFuture<'a, Result<Vec<u8>, StoreError>> {
        Box::pin(async move {
            let mut out = b"protected:".to_vec();
            out.extend(secret.iter().map(|byte| byte ^ self.key));
            Ok(out)
        })
    }

    fn unprotect<'a>(
        &'a self,
        blob: &'a [u8],
    ) -> LocalBoxFuture<'a, Result<Zeroizing<Vec<u8>>, StoreError>> {
        Box::pin(async move {
            let body = blob
                .strip_prefix(b"protected:")
                .ok_or_else(|| StoreError::Failed("not a protected blob".to_owned()))?;
            Ok(Zeroizing::new(
                body.iter().map(|byte| byte ^ self.key).collect(),
            ))
        })
    }
}

/// A memory store whose callback replies on a subsequent poll.
pub fn deferred_memory_store() -> Rc<dyn PrivateStore> {
    let serve = jazz_e2ee_client::host::bridge::serve(Rc::new(MemoryStore::new()));
    Rc::new(jazz_e2ee_client::host::bridge::JsStore::served_by(Rc::new(
        move |request| {
            let reply = serve(request);
            Box::pin(async move {
                YieldOnce(false).await;
                reply.await
            })
        },
    )))
}

/// A memory store whose next saves can be made to fail, or to yield to
/// other work and then meet another writer's save: what a full disk or a
/// second tab looks like.
#[derive(Clone, Default)]
pub struct FaultyStore {
    pub inner: MemoryStore,
    /// Saves fail while set.
    pub failing: Rc<std::cell::Cell<bool>>,
    /// Limit disk failures to this document, if specified.
    pub fail_doc: Option<&'static str>,
    /// The next save yields once, then reports a conflict.
    pub contended: Rc<std::cell::Cell<bool>>,
    /// The next save first deletes its scope, as another tab's wipe would.
    pub wiped_first: Rc<std::cell::Cell<bool>>,
    /// How many saves were attempted, failed or not.
    pub saves: Rc<std::cell::Cell<usize>>,
}

/// Returns pending once, waking itself, so that other futures run.
pub struct YieldOnce(pub bool);

impl std::future::Future for YieldOnce {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.0 {
            std::task::Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    }
}

impl FaultyStore {
    pub fn store(&self) -> Rc<dyn PrivateStore> {
        let store = self.clone();
        Rc::new(StoreWithSaveHook::new(
            self.inner.clone(),
            move |scope, doc, _, _| {
                let store = store.clone();
                Box::pin(async move {
                    store.saves.set(store.saves.get() + 1);
                    if store.failing.get() && store.fail_doc.is_none_or(|name| name == doc) {
                        return Err(StoreError::Failed("the disk is full".to_owned()));
                    }
                    if store.wiped_first.replace(false) {
                        store.inner.delete(scope).await?;
                    }
                    if store.contended.replace(false) {
                        YieldOnce(false).await;
                        return Err(StoreError::Conflict);
                    }
                    Ok(())
                })
            },
        ))
    }
}

// ---------------------------------------------------------------------------
// Accounts: the app with Jazz's system tables, their derived policies, and
// a session per account.
// ---------------------------------------------------------------------------

/// The app's schema with the system tables and the policies Jazz derives
/// for them from the declarations, under the app-wide `settings`.
pub fn secure_schema_with(settings: &EncryptionSettings) -> JazzSchema {
    secure_schema_at(settings, 1)
}

/// The secure schema with the system tables of `version`.
pub fn secure_schema_at(settings: &EncryptionSettings, version: usize) -> JazzSchema {
    use jazz::tools::deployment::artifact::system_tables::{
        derive_e2ee_policies, with_system_tables_version,
    };
    let mut schema = with_system_tables_version(&app_schema(), version).unwrap();
    for (table, policies) in
        derive_e2ee_policies(&schema, &declarations().tables, settings).unwrap()
    {
        schema.get_mut(&table).unwrap().policies = policies;
    }
    JazzSchema::new(&schema).unwrap()
}

/// An account of the application's own sign-in.
pub fn account(byte: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([byte; 16])
}

pub fn account_id(who: AuthorSubject) -> String {
    who.account_id().unwrap().0.to_string()
}

/// The device account founded by this secret in the test app, and the secret itself.
pub fn device_account(seed: u8) -> (AuthorSubject, jazz_e2ee::protocol::derive::RecoverySecret) {
    use jazz_e2ee::protocol::derive::RecoverySecret;
    use jazz_e2ee::protocol::device_account::DeviceAccountIdentity;
    let secret = RecoverySecret::from_bytes([seed; 32]);
    let identity = DeviceAccountIdentity::from_secret(&secret).unwrap();
    let subject = identity.subject();
    let app = *app_id().as_object_id().uuid();
    let who = AuthorSubject::reserved(jazz::identity::DEVICE_ACCOUNT_ISSUER, &subject)
        .unwrap()
        .with_account(jazz::account_registry::device_account_id(app, &subject));
    (who, secret)
}

/// The authority of the secure schema, in memory or at `path`.
pub fn secure_authority_with(settings: &EncryptionSettings, path: Option<&Path>) -> Db {
    secure_authority_at(settings, 1, path)
}

/// The authority of the secure schema at system tables `version`.
pub fn secure_authority_at(
    settings: &EncryptionSettings,
    version: usize,
    path: Option<&Path>,
) -> Db {
    let config = DbConfig::new(secure_schema_at(settings, version), identity(0));
    let server = match path {
        Some(path) => block_on(Db::open_at(config, path, FileOptions::default())).unwrap(),
        None => block_on(Db::open(config)).unwrap(),
    };
    jazz::db::block_on(server.set_authority()).unwrap();
    server
}

/// `who`'s runtime on `store`.
pub fn open_account(
    store: Rc<dyn PrivateStore>,
    who: AuthorSubject,
    settings: EncryptionSettings,
    device_account: Option<jazz_e2ee::protocol::derive::RecoverySecret>,
) -> E2eeClient {
    block_on(E2eeClient::open(ClientConfig {
        store,
        declarations: declarations_with(settings),
        account_id: account_id(who),
        registry: Registry::builtin(),
        random: Box::new(OsRandom),
        device_account: device_account.as_ref(),
    }))
    .unwrap()
}

/// Copies a SQLite database and any active sidecars to a test snapshot.
pub fn copy_database(from: &std::path::Path, to: &std::path::Path) {
    for suffix in ["", "-wal", "-shm"] {
        let source = std::path::PathBuf::from(format!("{}{suffix}", from.display()));
        if source.exists() {
            std::fs::copy(&source, format!("{}{suffix}", to.display())).unwrap();
        }
    }
}

/// `who`'s database with the runtime's hooks, linked to `server` as
/// `who`'s session and synced once.
pub fn session(
    client: &E2eeClient,
    server: &Db,
    who: AuthorSubject,
    settings: &EncryptionSettings,
    node: u8,
    path: Option<&Path>,
) -> (Db, Upstream) {
    let (db, upstream, _) = recorded_session(client, server, who, settings, node, path);
    (db, upstream)
}

pub fn recorded_session(
    client: &E2eeClient,
    server: &Db,
    who: AuthorSubject,
    settings: &EncryptionSettings,
    node: u8,
    path: Option<&Path>,
) -> (Db, Upstream, Rc<RefCell<Vec<u8>>>) {
    session_with_features(
        client,
        server,
        who,
        settings,
        node,
        path,
        jazz::wire::FEATURE_NONE,
    )
}

/// [`recorded_session`] over a link that negotiated `features`.
pub fn session_with_features(
    client: &E2eeClient,
    server: &Db,
    who: AuthorSubject,
    settings: &EncryptionSettings,
    node: u8,
    path: Option<&Path>,
    features: jazz::wire::WireFeatures,
) -> (Db, Upstream, Rc<RefCell<Vec<u8>>>) {
    session_on(
        client,
        server,
        who,
        secure_schema_with(settings),
        node,
        path,
        None,
        features,
    )
}

/// [`recorded_session`], with every message from `server` passed through
/// `rewrite`.
pub fn session_with(
    client: &E2eeClient,
    server: &Db,
    who: AuthorSubject,
    settings: &EncryptionSettings,
    node: u8,
    path: Option<&Path>,
    rewrite: Option<Rewrite>,
) -> (Db, Upstream, Rc<RefCell<Vec<u8>>>) {
    session_on(
        client,
        server,
        who,
        secure_schema_with(settings),
        node,
        path,
        rewrite,
        jazz::wire::FEATURE_NONE,
    )
}

/// [`recorded_session`] on the client schema `schema`.
pub fn recorded_session_with(
    client: &E2eeClient,
    server: &Db,
    who: AuthorSubject,
    schema: JazzSchema,
    node: u8,
    path: Option<&Path>,
) -> (Db, Upstream, Rc<RefCell<Vec<u8>>>) {
    session_on(
        client,
        server,
        who,
        schema,
        node,
        path,
        None,
        jazz::wire::FEATURE_NONE,
    )
}

#[allow(clippy::too_many_arguments)]
fn session_on(
    client: &E2eeClient,
    server: &Db,
    who: AuthorSubject,
    schema: JazzSchema,
    node: u8,
    path: Option<&Path>,
    rewrite: Option<Rewrite>,
    features: jazz::wire::WireFeatures,
) -> (Db, Upstream, Rc<RefCell<Vec<u8>>>) {
    let config = DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author: who,
        },
    )
    .with_e2ee(client.hooks());
    let db = match path {
        Some(path) => block_on(Db::open_at(config, path, FileOptions::default())).unwrap(),
        None => block_on(Db::open(config)).unwrap(),
    };
    let (link, _, wire) = link_with(&db, server, who, None, rewrite, features);
    pump(server, &db);
    assert!(
        jazz::db::block_on(client.prepare(&db)).unwrap(),
        "identities after one sync"
    );
    (db, link, wire)
}

/// Runs `future` while the clients and `server` exchange what it waits
/// for.
pub fn drive<T>(server: &Db, clients: &[&Db], future: impl std::future::Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..2_000 {
        if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return value;
        }
        for client in clients {
            block_on(client.tick()).unwrap();
        }
        block_on(server.tick()).unwrap();
    }
    panic!("the operation did not finish within 2,000 turns");
}

/// A new space root of project `space` made by the device's verified
/// account, from the account rows the runtime read: the key a device holds
/// once it created the space (the root row itself stays in this fixture).
pub fn space_key_of_account(client: &E2eeClient, db: &Db, space: uuid::Uuid) -> HeldSpace {
    let registry = Registry::builtin();
    let domain = AppDomain::new(
        &app_id().as_object_id().uuid().to_string(),
        Some(ENVIRONMENT),
    )
    .unwrap();
    let address = address(db, space);
    let records = client
        .with_account(|account| {
            let ledgers = vec![account.public.clone()];
            let directory =
                AccountDirectory::new(&ledgers, &domain, &registry, account.public.through)
                    .unwrap();
            let device = client.device().unwrap().clone();
            let author =
                Author::new(&directory, client.account_id(), &account.key, &device).unwrap();
            let writer = SpaceWriter {
                suite: registry.select(&MechanismConfig::default()).unwrap(),
                registry: &registry,
                domain: &domain,
                account_id: client.account_id(),
            };
            space_root(&writer, &address, &author, &mut OsRandom).unwrap()
        })
        .expect("an active account");
    held(&records)
}

/// Every cell of every table of the SQLite file at `path`, as bytes.
pub fn stored_bytes(path: &std::path::Path) -> Vec<u8> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let tables: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let mut out = Vec::new();
    for table in tables {
        let mut statement = conn.prepare(&format!("SELECT * FROM \"{table}\"")).unwrap();
        let columns = statement.column_count();
        let mut rows = statement.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            for i in 0..columns {
                if let rusqlite::types::ValueRef::Text(bytes)
                | rusqlite::types::ValueRef::Blob(bytes) = row.get_ref(i).unwrap()
                {
                    out.extend_from_slice(bytes);
                }
            }
        }
    }
    out
}

/// Overwrites every stored cell of `column` in `table` of the SQLite
/// database at `path` with `value`: a server altering its own rows.
pub fn tamper(path: &std::path::Path, table: &str, column: &str, value: impl rusqlite::ToSql) {
    let conn = rusqlite::Connection::open(path).unwrap();
    let stored: String = conn
        .prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .find(|name| name == column || name.starts_with(&format!("{column}~")))
        .unwrap();
    let changed = conn
        .execute(
            &format!("UPDATE \"{table}\" SET \"{stored}\" = ?1"),
            [value],
        )
        .unwrap();
    assert!(changed > 0, "nothing to alter in {table}");
}

pub fn count(server: &Db, table: &str) -> usize {
    all(server, Query::from(table)).unwrap().len()
}

/// Repeat key-refused database writes after the host's preparation step.
pub async fn host_write<T>(
    client: &E2eeClient,
    db: &Db,
    mut write: impl AsyncFnMut() -> Result<T, jazz::db::Error>,
) -> Result<T, ClientError> {
    use jazz::e2ee::E2eeRefusal;

    for _ in 0..3 {
        match write().await {
            Ok(value) => return Ok(value),
            Err(error) => {
                let space = match E2eeRefusal::of(&error) {
                    Some(E2eeRefusal::NeedsKey { space } | E2eeRefusal::SpacePending { space }) => {
                        space
                    }
                    None => return Err(error.into()),
                };
                if !client.prepare_host_write(db, &space, None).await? {
                    return Err(error.into());
                }
            }
        }
    }
    write().await.map_err(Into::into)
}

/// Read through the database hooks, then let the host settle missing keys.
pub async fn host_read<T>(
    client: &E2eeClient,
    db: &Db,
    mut read: impl AsyncFnMut() -> Result<T, jazz::db::Error>,
) -> Result<T, ClientError> {
    let value = read().await?;
    let settled = client.settle_reads(db).await;
    client.flush_reports();
    if settled? {
        return read().await.map_err(Into::into);
    }
    Ok(value)
}

/// Observe the named space's result from the host's delivery pass.
pub async fn deliver_for(
    client: &E2eeClient,
    db: &Db,
    space: &jazz::e2ee::SpaceAddress,
) -> Result<usize, ClientError> {
    for (address, result) in client.deliver_keys(db).await? {
        if address == *space {
            return result;
        }
    }
    panic!("delivery pass omitted {space:?}");
}

pub fn observe_reports(client: &E2eeClient) -> Rc<RefCell<Vec<Report>>> {
    let reports = Rc::new(RefCell::new(Vec::new()));
    let sink = reports.clone();
    client.on_report(move |report| sink.borrow_mut().push(report.clone()));
    reports
}
