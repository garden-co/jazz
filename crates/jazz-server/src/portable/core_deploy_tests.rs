//! Deploying to a core that holds its store beside it, as a Durable Object
//! does ([`deploy`]): the body a backend publishes from its loaded files,
//! its encryption declarations kept in the store, and the account rules
//! over the registry the store holds.
//!
//! ```text
//! deploy body ──► prepare (kept declarations) ──► one transaction:
//!                    declarations + catalogue rows ──► core serves the app
//! ```
use std::collections::BTreeMap;

use jazz::account_registry::Principal;
use jazz::db::FileOptions;
use jazz::db::{InsertOptions, WriteIdentity, block_on};
use jazz::host::{HostTables, StoreFile};
use jazz::ids::{AuthorSubject, RowUuid};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::storage::{
    DefaultConnection, SqlConnection, Storage, managed_emulation::EmulatedConnection,
};
use jazz::tools::OpenTransactionId;
use jazz::tools::deployment::artifact::{self, LoadedApp, encryption, system_tables};
use serde_json::{Value as Json, json};

use super::accounts;
use super::deployment::{CoreHost, DECLARATIONS, KeptValues, apply_to_core, deploy};
use crate::runtime::{CatalogueApplyError, ServerCore};

const APP_NAME: &str = "core-deploy-tests";

/// Projects are spaces; a task's title is encrypted in its project's space.
const APP: &str = r#"{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
    "tables": {
        "projects": { "columns": { "name": "string", "ownerId": "uuid" } },
        "tasks": {
            "columns": { "projectId": "uuid", "title": "bytes", "__e2ee_eq_title": "bytes" },
            "relations": { "project": { "rel": "projects", "column": "projectId" } },
            "encryption": { "space": "projectId", "scope": "projects",
                "columns": { "title": "string" }, "equality": ["title"] }
        }
    } }"#;

const PLAIN_APP: &str = r#"{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
    "tables": { "notes": { "columns": { "title": "string" } } } }"#;

const MEMBERS_RULE: &str = "exists __e2ee_members(scopeId = table_id('projects'), identifier = this.id, accountId = session.user)";

fn permissions(tables: Json) -> String {
    json!({
        "$schema": "https://jazz.tools/schemas/jazz.permissions.v1.json",
        "tables": tables,
    })
    .to_string()
}

fn loaded(app: &str) -> LoadedApp {
    let permissions = permissions(json!({
        "projects": {
            "read": MEMBERS_RULE,
            "insert": "$createdBy.account = session.user",
            "update": "ownerId = session.user",
        },
        "tasks": { "read": "allowedTo.read(project)", "insert": "allowedTo.update(project)" },
    }));
    artifact::load(app.as_bytes(), permissions.as_bytes()).unwrap_or_else(|e| panic!("{e}"))
}

fn plain() -> LoadedApp {
    let permissions = permissions(json!({ "notes": { "read": "true", "insert": "true" } }));
    artifact::load(PLAIN_APP.as_bytes(), permissions.as_bytes()).unwrap_or_else(|e| panic!("{e}"))
}

/// A store in a file (WAL, as native keeps one), which each handle the host
/// takes reaches.
struct FileHost {
    dir: tempfile::TempDir,
}

impl FileHost {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn path(&self) -> std::path::PathBuf {
        self.dir.path().join("store.sqlite")
    }
}

/// Open a core for `app` on `store` with `change` and `kept` committed in the
/// transaction that initializes it, as a host's [`CoreHost::open_deployment`].
fn open_deployment<C: SqlConnection + Send>(
    store: StoreFile<C>,
    genesis: JazzSchema,
    app: &str,
    change: jazz::catalogue::CatalogueChange,
    kept: KeptValues,
) -> Result<ServerCore<C>, CatalogueApplyError> {
    ServerCore::open_deployment(genesis, store, Some(app.to_owned()), None, change, kept)
}

impl CoreHost<DefaultConnection> for FileHost {
    fn store(&self) -> Result<StoreFile, String> {
        block_on(StoreFile::open(&self.path(), FileOptions::default()))
            .map_err(|error| error.to_string())
    }

    fn open_deployment(
        &self,
        genesis: JazzSchema,
        app: &str,
        change: jazz::catalogue::CatalogueChange,
        kept: KeptValues,
    ) -> Result<ServerCore<DefaultConnection>, CatalogueApplyError> {
        open_deployment(self.store()?, genesis, app, change, kept)
    }

    fn install_registry(&self, core: &mut ServerCore<DefaultConnection>) -> Result<(), String> {
        block_on(self.store()?.host_write("host_write", async |conn| {
            accounts::open(conn).await.map_err(accounts::storage_error)
        }))
        .map_err(|error| error.to_string())?;
        assert!(core.install_account_registry());
        Ok(())
    }
}

/// A Durable Object's SQL, emulated: one connection, no transaction of its
/// own beyond the callback scopes, and the registry read on that same
/// connection, from inside the core's own transaction, as the object does.
struct ObjectHost {
    sql: jazz::storage::managed_emulation::EmulatedObjectSql,
}

impl ObjectHost {
    fn new() -> Self {
        Self {
            sql: jazz::storage::managed_emulation::EmulatedObjectSql::open_in_memory().unwrap(),
        }
    }

    fn handle(&self) -> Storage<EmulatedConnection> {
        Storage::emulated(self.sql.clone())
    }
}

impl CoreHost<EmulatedConnection> for ObjectHost {
    fn store(&self) -> Result<StoreFile<EmulatedConnection>, String> {
        block_on(StoreFile::from_storage(self.handle())).map_err(|error| error.to_string())
    }

    fn open_deployment(
        &self,
        genesis: JazzSchema,
        app: &str,
        change: jazz::catalogue::CatalogueChange,
        kept: KeptValues,
    ) -> Result<ServerCore<EmulatedConnection>, CatalogueApplyError> {
        open_deployment(self.store()?, genesis, app, change, kept)
    }

    fn install_registry(&self, core: &mut ServerCore<EmulatedConnection>) -> Result<(), String> {
        block_on(accounts::open(&self.handle())).map_err(|error| error.to_string())?;
        assert!(core.install_account_registry());
        Ok(())
    }
}

struct Host<C: SqlConnection + Send, H: CoreHost<C>> {
    host: H,
    core: Option<ServerCore<C>>,
}

impl<C: SqlConnection + Send, H: CoreHost<C>> Host<C, H> {
    fn new(host: H) -> Self {
        Self { host, core: None }
    }

    fn deploy(&mut self, body: &Json) -> Result<Json, (u16, Json)> {
        deploy(
            &mut self.core,
            &self.host,
            APP_NAME,
            body.to_string().as_bytes(),
            1,
        )
        .map(|response| serde_json::to_value(response).unwrap())
        .map_err(|error| (error.status.as_u16(), error.body))
    }

    /// The declarations kept in the store for `version`.
    fn kept(&self, version: &jazz::tools::public_schema::SchemaHash) -> Option<Vec<u8>> {
        block_on(
            self.host
                .store()
                .unwrap()
                .host_get(DECLARATIONS, &version.0),
        )
        .unwrap()
    }
}

/// An app that declares encryption deploys to a core with its own store:
/// the bundle its loader computed, its declarations kept for the version in
/// the table and form the native server uses, and the same deployment again
/// changes nothing.
#[test]
fn an_encrypted_app_deploys_and_keeps_its_declarations() {
    fn check<C: SqlConnection + Send, H: CoreHost<C>>(name: &str, backing: H) {
        let mut host = Host::new(backing);

        let app = loaded(APP);
        let response = host
            .deploy(&app.deployment_body(false))
            .unwrap_or_else(|error| panic!("{name}: {error:?}"));
        assert_eq!(response["bundle"], app.bundle().to_hex());
        assert!(response.get("warnings").is_none(), "{response}");

        assert_eq!(host.core.as_ref().unwrap().encrypts(), Ok(true));
        assert!(
            host.core.as_ref().unwrap().has_account_registry(),
            "the account rules read the store's registry"
        );
        let kept = host.kept(&app.current_hash()).expect("declarations kept");
        jazz::tools::deployment::artifact::encryption::decode_stored(&kept)
            .expect("in the stored declarations form");

        let again = host.deploy(&app.deployment_body(false)).unwrap();
        assert_eq!(again["changed"], false);
    }
    check("native file", FileHost::new());
    check("durable object emulation", ObjectHost::new());
}

/// The declarations of a deployed version are kept from its first
/// deployment: a later deployment that edits an encrypted column's type in
/// place, with the schema unchanged, is refused, and what it names is not
/// kept.
#[test]
fn a_later_deploy_cannot_change_a_versions_declarations() {
    fn check<C: SqlConnection + Send, H: CoreHost<C>>(_: &str, backing: H) {
        let mut host = Host::new(backing);

        let app = loaded(APP);
        host.deploy(&app.deployment_body(false)).unwrap();
        let kept = host.kept(&app.current_hash());

        let edited = loaded(&APP.replace(r#""title": "string""#, r#""title": "int""#));
        assert_eq!(edited.current_hash(), app.current_hash(), "the same schema");
        let (status, refusal) = host.deploy(&edited.deployment_body(false)).unwrap_err();
        assert_eq!(status, 422, "{refusal}");
        assert!(
            refusal["error"]
                .as_str()
                .unwrap()
                .contains("deployed with other encryption declarations"),
            "{refusal}"
        );
        assert_eq!(host.kept(&app.current_hash()), kept);

        // Leaving them out of a deployment of the version is refused as well.
        let mut omitted = app.deployment_body(false);
        omitted.as_object_mut().unwrap().remove("encryption");
        host.deploy(&omitted).unwrap_err();
    }
    check("native file", FileHost::new());
    check("durable object emulation", ObjectHost::new());
}

/// An app without encryption deploys as before: no declarations kept, and
/// its body is read as a plain deploy request.
#[test]
fn an_app_without_encryption_deploys_as_before() {
    fn check<C: SqlConnection + Send, H: CoreHost<C>>(_: &str, backing: H) {
        let mut host = Host::new(backing);

        let app = plain();
        let response = host.deploy(&app.deployment_body(false)).unwrap();
        assert_eq!(response["bundle"], app.bundle().to_hex());
        assert_eq!(host.kept(&app.current_hash()), None);
        assert_eq!(host.core.as_ref().unwrap().encrypts(), Ok(false));
        assert!(
            block_on(
                host.core
                    .as_ref()
                    .unwrap()
                    .db()
                    .host_prefix(DECLARATIONS, &[])
            )
            .unwrap()
            .is_empty()
        );
        assert_eq!(
            host.deploy(&app.deployment_body(false)).unwrap()["changed"],
            false
        );
    }
    check("native file", FileHost::new());
    check("durable object emulation", ObjectHost::new());
}

/// The account rules read the registry the store holds: an account the app
/// founded for an external login may not upload a root of the other kind.
///
/// ```text
/// registry: alice's account founded by an external login (app)
/// alice's account, from a device-account session:
///   device request ──► ✓
///   identity + root "device-account" ──► ✗ (founded by the app)
///   identity + root "app"         ──► ✓
/// ```
#[test]
fn an_account_root_of_the_wrong_kind_is_refused() {
    // A Durable Object core accepts only finished transactions, which this
    // test cannot author on it (see the founders view test below, which
    // reads on the object's connection).
    {
        let mut host = Host::new(FileHost::new());
        // A core whose own schema carries the app's policies, as a session
        // pinned to the deployed bundle is governed by them.
        let app = loaded(APP);

        let mut tables = system_tables::with_e2ee_fragment(app.current_schema());
        let entries = app
            .encryption()
            .entries(&app.current_hash().to_string())
            .expect("the app declares encryption");
        for (table, policies) in
            system_tables::derive_e2ee_policies(&tables, entries, &Default::default()).unwrap()
        {
            tables.get_mut(&table).unwrap().policies = policies;
        }
        let mut core = ServerCore::open(
            JazzSchema::new(&tables).unwrap(),
            host.host.store().unwrap(),
            false,
            Some(APP_NAME.to_owned()),
        )
        .unwrap();
        host.host.install_registry(&mut core).unwrap();
        apply_to_core(
            &mut core,
            app.deployment_body(false).to_string().as_bytes(),
            1,
        )
        .unwrap_or_else(|error| panic!("{}", error.body));
        host.core = Some(core);
        let alice = {
            let mut account = None;
            block_on(
                host.host
                    .store()
                    .unwrap()
                    .host_write("host_write", async |conn| {
                        account = Some(
                            accounts::login_or_register(
                                conn,
                                &Principal {
                                    issuer: "https://issuer.example".into(),
                                    subject: "alice".into(),
                                },
                                || jazz::account_registry::AccountId(uuid::Uuid::new_v4()),
                            )
                            .await
                            .map_err(accounts::storage_error)?
                            .assignment
                            .account,
                        );
                        Ok(())
                    }),
            )
            .unwrap();
            account.unwrap()
        };
        let db = host.core.as_ref().unwrap().db();

        let subject = uuid::Uuid::from_bytes([0x1f; 16]).to_string();
        let session = AuthorSubject::reserved(jazz::identity::DEVICE_ACCOUNT_ISSUER, &subject)
            .unwrap()
            .with_account(alice);
        let bytes = |text: &str| Value::Bytes(text.as_bytes().to_vec());
        let device = RowUuid(uuid::Uuid::new_v4());
        let epoch = uuid::Uuid::new_v4();
        let commit = |writes: Vec<(&'static str, RowUuid, BTreeMap<String, Value>)>| {
            let id = OpenTransactionId::new();
            block_on(db.begin_mergeable(id)).map_err(|error| error.message)?;
            let tx = db.tx_ref(id);
            for (table, row, cells) in writes {
                let staged = block_on(tx.insert(
                    table,
                    cells,
                    InsertOptions {
                        row_id: Some(row),
                        identity: WriteIdentity::session(session, Default::default()),
                        ..Default::default()
                    },
                ));
                if let Err(error) = staged {
                    let _ = db.abandon_transaction_handle(id);
                    return Err(error.message);
                }
            }
            block_on(db.commit_mergeable_handle(id))
                .map(drop)
                .map_err(|error| error.message)
        };
        let request = BTreeMap::from([
            ("publicKey".to_owned(), bytes("pk")),
            ("mechanism".to_owned(), Value::String("m".to_owned())),
            ("version".to_owned(), Value::I64(1)),
            ("signingPublicKey".to_owned(), bytes("spk")),
            ("signingMechanism".to_owned(), Value::String("s".to_owned())),
            ("signingVersion".to_owned(), Value::I64(1)),
            ("nonceCommitment".to_owned(), bytes("n")),
        ]);
        let identity_and_root = |kind: &'static str| {
            vec![
                (
                    system_tables::ACCOUNT_IDENTITIES,
                    RowUuid(alice.0),
                    BTreeMap::from([
                        ("ledgerVersion".to_owned(), Value::I64(1)),
                        ("generation".to_owned(), Value::I64(0)),
                        ("deviceId".to_owned(), Value::Uuid(device.0)),
                        ("epochId".to_owned(), Value::Uuid(epoch)),
                        ("envelope".to_owned(), bytes("e")),
                        ("verification".to_owned(), bytes("v")),
                    ]),
                ),
                (
                    system_tables::ACCOUNT_ROOTS,
                    RowUuid(uuid::Uuid::new_v4()),
                    BTreeMap::from([
                        ("ledgerVersion".to_owned(), Value::I64(1)),
                        ("generation".to_owned(), Value::I64(0)),
                        ("accountId".to_owned(), Value::Uuid(alice.0)),
                        ("deviceId".to_owned(), Value::Uuid(device.0)),
                        ("epochId".to_owned(), Value::Uuid(epoch)),
                        ("kind".to_owned(), Value::String(kind.to_owned())),
                    ]),
                ),
            ]
        };

        commit(vec![(system_tables::DEVICE_REQUESTS, device, request)])
            .unwrap_or_else(|error| panic!("the device request: {error}"));
        // Without the registry the session's issuer would decide, and a
        // device-account session's root would have to say
        // "device-account".
        commit(identity_and_root("device-account"))
            .expect_err("the registry says the app founded the account");
        commit(identity_and_root("app"))
            .unwrap_or_else(|error| panic!("the root the registry names: {error}"));
    }
}

/// On a Durable Object's single connection the founders view reads the
/// registry from inside the scope the core has open, and sees what that
/// scope and earlier ones wrote.
#[test]
fn the_founders_view_reads_on_the_objects_connection_inside_a_scope() {
    use jazz::db::AccountRegistryView;
    let object = ObjectHost::new();
    let app = *accounts::device_account_founding_app(APP_NAME).uuid();
    let registry = object.handle();
    block_on(accounts::open(&registry)).unwrap();
    let view = super::accounts::RegistryFounders::new(app);
    let alice = block_on(accounts::login_or_register(
        &registry,
        &Principal {
            issuer: "https://issuer.example".into(),
            subject: "alice".into(),
        },
        || jazz::account_registry::AccountId(uuid::Uuid::new_v4()),
    ))
    .unwrap()
    .assignment
    .account;
    let stranger = jazz::account_registry::AccountId(uuid::Uuid::new_v4());
    assert_eq!(
        block_on(view.founded_by_device_account(&registry, stranger)),
        Ok(None)
    );
    block_on(registry.scope("core scope", async |conn| {
        // Founded by an external login: not by a device-account identity.
        assert_eq!(
            view.founded_by_device_account(conn, alice).await,
            Ok(Some(false))
        );
        // A device account founded inside the scope is seen at once.
        let device = accounts::execute(
            conn,
            &jazz::account_registry::AccountCommand::FoundDeviceAccount {
                principal: Principal {
                    issuer: jazz::identity::DEVICE_ACCOUNT_ISSUER.into(),
                    subject: uuid::Uuid::from_bytes([3; 16]).to_string(),
                },
                app,
            },
        )
        .await
        .map_err(accounts::storage_error)?;
        let device = accounts::assignment_of(device).account;
        assert_eq!(
            view.founded_by_device_account(conn, device).await,
            Ok(Some(true))
        );
        assert_eq!(
            view.founded_for_another_audience(conn, device).await,
            Ok(false)
        );
        Ok(())
    }))
    .unwrap();
}

/// A host whose registry install leaves the core without one.
struct NoRegistryHost(FileHost);

impl CoreHost<DefaultConnection> for NoRegistryHost {
    fn store(&self) -> Result<StoreFile, String> {
        self.0.store()
    }

    fn open_deployment(
        &self,
        genesis: JazzSchema,
        app: &str,
        change: jazz::catalogue::CatalogueChange,
        kept: KeptValues,
    ) -> Result<ServerCore<DefaultConnection>, CatalogueApplyError> {
        self.0.open_deployment(genesis, app, change, kept)
    }

    fn install_registry(&self, _: &mut ServerCore<DefaultConnection>) -> Result<(), String> {
        Ok(())
    }
}

/// A core that serves an encrypting app without the account registry its
/// checks read is refused, as native refuses it: at open (a host whose
/// install left no registry, on a store a deployment published), and at
/// deploy (a core opened without one). An app without encryption does not
/// need it.
#[test]
fn an_encrypting_app_is_not_served_without_the_account_registry() {
    // At open: a host opens its core on the store its deployment published
    // (a first deployment installs the registry with its transaction), and
    // the install left no registry.
    let reopened = |app: &LoadedApp| {
        let mut host = Host::new(NoRegistryHost(FileHost::new()));
        host.deploy(&app.deployment_body(false)).unwrap();
        assert!(host.core.take().unwrap().has_account_registry());
        let mut core = ServerCore::open(
            JazzSchema::new(app.current_schema()).unwrap(),
            host.host.store().unwrap(),
            true,
            Some(APP_NAME.to_owned()),
        )
        .unwrap();
        super::deployment::install_registry(&host.host, &mut core).map(|()| core)
    };
    let error = reopened(&loaded(APP)).err().expect("refused");
    assert!(error.contains("account registry"), "{error}");
    // Without encryption such a host serves.
    reopened(&plain()).unwrap();

    // At deploy: a core opened for no app has no registry to install.
    let files = FileHost::new();
    let app = loaded(APP);
    let mut core = ServerCore::open(
        JazzSchema::new(app.current_schema()).unwrap(),
        files.store().unwrap(),
        false,
        None,
    )
    .unwrap();
    assert!(!core.has_account_registry());
    let refused = apply_to_core(
        &mut core,
        app.deployment_body(false).to_string().as_bytes(),
        1,
    )
    .unwrap_err();
    assert_eq!(refused.status.as_u16(), 422, "{:?}", refused.body);
    assert!(
        refused.body["error"]
            .as_str()
            .unwrap()
            .contains("needs the account registry"),
        "{:?}",
        refused.body
    );
    assert_eq!(
        block_on(
            files
                .store()
                .unwrap()
                .host_get(DECLARATIONS, &app.current_hash().0)
        )
        .unwrap(),
        None,
        "nothing was kept"
    );
}

/// Make the account registry's tables fail to open on `host`'s store (or
/// mend it): a `_jazz_host_account_links` without the column the registry
/// indexes, which `CREATE TABLE IF NOT EXISTS` keeps and its index refuses.
fn break_registry<C: SqlConnection + Send>(host: &dyn CoreHost<C>, broken: bool) {
    let sql = if broken {
        "CREATE TABLE _jazz_host_account_links (nonce BLOB PRIMARY KEY)"
    } else {
        "DROP TABLE _jazz_host_account_links"
    };
    block_on(
        host.store()
            .unwrap()
            .host_write("test_registry", async |conn| {
                conn.execute_batch(sql)
                    .await
                    .map_err(accounts::storage_error)
            }),
    )
    .unwrap();
}

/// A first deployment whose account registry cannot be opened leaves the
/// store as it was: no catalogue, no declarations and no core, with an
/// error naming the registry. Mended, the same deployment publishes, opens
/// the core and installs its registry.
///
/// ```text
/// registry tables refuse ──► deploy ✗ (500) ── store unchanged, no core
/// mended ──────────────────► deploy ✓ changed ── core with its registry
/// ```
#[test]
fn a_first_deploy_whose_registry_fails_to_open_commits_nothing() {
    fn check<C: SqlConnection + Send, H: CoreHost<C>>(name: &str, backing: H) {
        let mut host = Host::new(backing);
        let app = loaded(APP);
        break_registry(&host.host, true);

        let (status, error) = host
            .deploy(&app.deployment_body(false))
            .expect_err("the registry cannot be opened");
        assert_eq!(status, 500, "{name}: {error}");
        assert!(
            error["error"]
                .as_str()
                .unwrap()
                .contains("account registry"),
            "{name}: {error}"
        );
        assert!(host.core.is_none(), "{name}: no core without its registry");
        let rows = block_on(host.host.store().unwrap().catalogue()).unwrap();
        assert!(
            rows.schemas.is_empty() && rows.head().is_none(),
            "{name}: the deployment was not published"
        );
        assert_eq!(host.kept(&app.current_hash()), None, "{name}: nothing kept");

        break_registry(&host.host, false);
        let response = host
            .deploy(&app.deployment_body(false))
            .unwrap_or_else(|error| panic!("{name}: {error:?}"));
        assert_eq!(response["changed"], true, "{name}: {response}");
        assert!(
            host.core.as_ref().unwrap().has_account_registry(),
            "{name}: the retry installs the registry"
        );
        assert!(host.kept(&app.current_hash()).is_some(), "{name}");
    }
    check("native file", FileHost::new());
    check("durable object emulation", ObjectHost::new());
}

/// The deployed body's v1 schema (as JSON), its hash, and a body for a second
/// version `schema` that follows it through `forward` lens tables, declaring
/// what the first declared.
fn follow_up(
    v1: &Json,
    schema: Json,
    forward: Json,
) -> (Json, jazz::tools::public_schema::SchemaHash) {
    let source: jazz::tools::public_schema::Schema =
        serde_json::from_value(schema.clone()).unwrap();
    let hash = jazz::tools::public_schema::SchemaHash::compute(&source);
    let from = v1["targetSchemaHash"].as_str().unwrap().to_owned();
    let mut body = v1.clone();
    body["targetSchemaHash"] = json!(hash.to_string());
    body["schemas"]
        .as_array_mut()
        .unwrap()
        .push(json!({ "hash": hash.to_string(), "schema": schema }));
    body["migrations"] =
        json!([{ "fromHash": from, "toHash": hash.to_string(), "forward": forward }]);
    let declared = body["encryption"]["versions"][&from].clone();
    body["encryption"]["versions"][hash.to_string()] = declared;
    (body, hash)
}

/// The deploy's rules for Jazz's system tables hold on a Durable Object
/// core, which shares them through `prepare`: a version that follows one
/// with the system tables may not drop them, and no lens may reshape one.
/// Neither deploy is applied or kept.
#[test]
fn the_system_table_rules_hold_on_the_durable_object_host() {
    fn check<C: SqlConnection + Send, H: CoreHost<C>>(name: &str, backing: H) {
        let first = loaded(APP).deployment_body(false);
        let v1 = first["schemas"][0]["schema"].clone();
        let is_system =
            |name: &str| jazz::tools::deployment::artifact::system_tables::is_system_table(name);
        let mut host = Host::new(backing);
        host.deploy(&first)
            .unwrap_or_else(|error| panic!("{name}: {error:?}"));
        let before = block_on(host.core.as_ref().unwrap().db().catalogue()).unwrap();

        // A later version without the system tables.
        let mut without = v1.clone();
        let system: Vec<String> = without["tables"]
            .as_object()
            .unwrap()
            .keys()
            .filter(|table| is_system(table))
            .cloned()
            .collect();
        assert!(!system.is_empty(), "{name}: the first version has them");
        for table in &system {
            without["tables"].as_object_mut().unwrap().remove(table);
        }
        let removed: Vec<Json> = system
            .iter()
            .map(|table| json!({ "table": table, "removed": true, "operations": [] }))
            .collect();
        let (dropped, _) = follow_up(&first, without, Json::Array(removed));
        let (status, refusal) = host.deploy(&dropped).unwrap_err();
        assert_eq!(status, 422, "{name}: {refusal}");
        assert!(
            refusal["error"]
                .as_str()
                .unwrap()
                .contains("the target lacks them"),
            "{name}: {refusal}"
        );

        // A lens that reshapes a system table, beside a plain change to the
        // app's own table that gives the version its own hash.
        let mut reshaped = v1.clone();
        let tasks = reshaped["tables"]["tasks"]["columns"]
            .as_array_mut()
            .unwrap();
        tasks.push(json!({ "name": "note", "nullable": false, "column_type": { "type": "Text" } }));
        let members = jazz::tools::deployment::artifact::system_tables::MEMBERS;
        let text = || json!({ "type": "Text", "value": "" });
        let (reshaping, _) = follow_up(
            &first,
            reshaped,
            json!([
                { "table": "tasks", "operations": [
                    { "type": "introduce", "column": "note", "column_type": { "type": "Text" }, "value": text() }
                ] },
                { "table": members, "operations": [
                    { "type": "introduce", "column": "extra", "column_type": { "type": "Text" }, "value": text() }
                ] }
            ]),
        );
        let (status, refusal) = host.deploy(&reshaping).unwrap_err();
        assert_eq!(status, 422, "{name}: {refusal}");
        assert!(
            refusal["error"]
                .as_str()
                .unwrap()
                .contains("may not change"),
            "{name}: {refusal}"
        );
        assert_eq!(
            block_on(host.core.as_ref().unwrap().db().catalogue()).unwrap(),
            before,
            "{name}: nothing was applied"
        );
    }
    check("native file", FileHost::new());
    check("durable object emulation", ObjectHost::new());
}

/// A registry that cannot be read refuses the check, never reads as "an
/// account nobody founded", which would let the session's issuer decide: a
/// store whose registry tables were never made, read on the object's
/// connection.
#[test]
fn an_unreadable_registry_refuses_the_account_checks() {
    use jazz::db::AccountRegistryView;
    let object = ObjectHost::new();
    let app = *accounts::device_account_founding_app(APP_NAME).uuid();
    let view = super::accounts::RegistryFounders::new(app);
    let account = jazz::account_registry::AccountId(uuid::Uuid::new_v4());
    let handle = object.handle();
    for result in [
        block_on(view.founded_by_device_account(&handle, account)).map(drop),
        block_on(view.founded_for_another_audience(&handle, account)).map(drop),
    ] {
        let error = result.expect_err("the tables do not exist");
        assert!(
            error.contains("the account registry cannot be read"),
            "{error}"
        );
    }
}

/// A version in the catalogue whose declarations the store does not keep
/// counts as one deployed without declarations: a deployment that changes
/// nothing cannot declare them for it as if for the first time, but must
/// pass the transition from no declarations (here, the backfill the earlier
/// rows need), both on the open core and on a host that opens none for it.
/// Nothing is kept for it.
#[test]
fn a_deploy_that_changes_nothing_cannot_declare_for_an_undeclared_version() {
    fn check<C: SqlConnection + Send, H: CoreHost<C>>(name: &str, backing: H) {
        let mut host = Host::new(backing);
        let app = loaded(APP);
        host.deploy(&app.deployment_body(false)).unwrap();
        host.kept(&app.current_hash()).expect("kept on deploy");

        let forget = |host: &Host<C, H>| {
            block_on(
                host.host
                    .store()
                    .unwrap()
                    .host_delete(DECLARATIONS, &app.current_hash().0),
            )
            .unwrap();
            assert_eq!(host.kept(&app.current_hash()), None);
        };
        let refused = |host: &mut Host<C, H>, case: &str| {
            let (status, body) = host.deploy(&app.deployment_body(false)).unwrap_err();
            assert_eq!(status, 422, "{name} ({case}): {body:?}");
            assert_eq!(body["code"], "invalid_schema", "{name} ({case}): {body:?}");
            assert!(
                body["error"]
                    .as_str()
                    .unwrap()
                    .contains("deployed without encryption declarations"),
                "{name} ({case}): {body:?}"
            );
            assert_eq!(host.kept(&app.current_hash()), None, "{name} ({case})");
        };

        forget(&host);
        refused(&mut host, "open core");

        host.core.take().unwrap().close();
        refused(&mut host, "no core open");
        assert!(host.core.is_none(), "{name}: nothing to open a core for");
    }
    check("native file", FileHost::new());
    check("durable object emulation", ObjectHost::new());
}

/// Simulate an older store that published a successor with no encrypted
/// columns before empty declaration records were written.
fn legacy_undeclared_version<C: SqlConnection + Send, H: CoreHost<C>>(
    host: &mut Host<C, H>,
) -> LoadedApp {
    let file = r#"{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
        "tables": { "notes": { "columns": { "done": "boolean" } } },
        "history": { "v1": { "tables": { "notes": {
            "columns": { "title": "bytes", "done": "boolean" },
            "encryption": { "space": "id", "scope": "notes", "columns": { "title": "string" } } } } } },
        "migrations": [{ "from": "v1", "migrate": { "notes": {
            "title": { "drop": "bytes", "backwardsDefault": "" } } } }] }"#;
    let permissions = permissions(json!({
        "notes": {
            "read": "exists __e2ee_members(scopeId = table_id('notes'), identifier = this.id, accountId = session.user)"
        }
    }));
    let app = artifact::load(file.as_bytes(), permissions.as_bytes()).unwrap();
    let first = host.deploy(&app.deployment_body(false)).unwrap();
    assert_eq!(first["changed"], true);
    let version = app.current_hash();
    let kept = host
        .kept(&version)
        .expect("empty declaration record on deploy");
    assert!(encryption::decode_stored(&kept).unwrap().is_empty());
    block_on(
        host.host
            .store()
            .unwrap()
            .host_delete(DECLARATIONS, &version.0),
    )
    .unwrap();
    assert_eq!(host.kept(&version), None);
    app
}

/// With a core open, an unchanged redeploy records that the legacy
/// successor kept the system tables and declared no encryption.
#[test]
fn an_unchanged_deploy_backfills_empty_declarations_on_the_open_core() {
    fn check<C: SqlConnection + Send, H: CoreHost<C>>(name: &str, backing: H) {
        let mut host = Host::new(backing);
        let app = legacy_undeclared_version(&mut host);
        assert!(host.core.is_some(), "{name}");

        let response = host.deploy(&app.deployment_body(false)).unwrap();
        assert_eq!(response["changed"], false, "{name}");
        let kept = host.kept(&app.current_hash()).expect("declarations kept");
        assert!(
            encryption::decode_stored(&kept).unwrap().is_empty(),
            "{name}"
        );
    }
    check("native file", FileHost::new());
    check("durable object emulation", ObjectHost::new());
}

/// With the core closed, an unchanged redeploy records empty declarations
/// in the transaction that opens the core again, as native starts its
/// runtime for one.
#[test]
fn an_unchanged_deploy_backfills_empty_declarations_without_a_core() {
    fn check<C: SqlConnection + Send, H: CoreHost<C>>(name: &str, backing: H) {
        let mut host = Host::new(backing);
        let app = legacy_undeclared_version(&mut host);
        host.core.take().unwrap().close();

        let response = host.deploy(&app.deployment_body(false)).unwrap();
        assert_eq!(response["changed"], false, "{name}");
        assert!(host.core.is_some(), "{name}");
        let kept = host.kept(&app.current_hash()).expect("declarations kept");
        assert!(
            encryption::decode_stored(&kept).unwrap().is_empty(),
            "{name}"
        );
    }
    check("native file", FileHost::new());
    check("durable object emulation", ObjectHost::new());
}

/// The device-account stage stored in `host`'s store, if any.
fn stored_stage<C: SqlConnection + Send>(
    host: &dyn CoreHost<C>,
) -> Option<super::device_account_keys::ClassicalKeys> {
    block_on(host.store().unwrap().host_write("test_stage", async |conn| {
        let tables: i64 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_master \
                 WHERE name = '_jazz_host_device_account_settings'",
                [],
                |row| row.get(0),
            )
            .await
            .map_err(accounts::storage_error)?;
        if tables == 0 {
            return Ok(None);
        }
        let mut statement = conn
            .prepare(
                "SELECT value FROM _jazz_host_device_account_settings WHERE name = 'classical-keys'",
                true,
            )
            .map_err(accounts::storage_error)?;
        let value: Option<String> = jazz::storage::OptionalExtension::optional(
            statement.query_row([], |row| row.get(0)).await,
        )
        .map_err(accounts::storage_error)?;
        Ok(value.map(|value| value.parse().unwrap()))
    }))
    .unwrap()
}

/// Found a device account for `subject` in `host`'s registry.
fn found_device_account<C: SqlConnection + Send>(host: &dyn CoreHost<C>, subject: u8) {
    block_on(
        host.store()
            .unwrap()
            .host_write("test_found", async |conn| {
                accounts::create_tables(conn).await?;
                accounts::execute(
                    conn,
                    &jazz::account_registry::AccountCommand::FoundDeviceAccount {
                        principal: Principal {
                            issuer: jazz::identity::DEVICE_ACCOUNT_ISSUER.into(),
                            subject: uuid::Uuid::from_bytes([subject; 16]).to_string(),
                        },
                        app: *accounts::device_account_founding_app(APP_NAME).uuid(),
                    },
                )
                .await
                .map_err(accounts::storage_error)?;
                Ok(())
            }),
    )
    .unwrap();
}

/// Register an external login in `host`'s registry.
fn register_external_login<C: SqlConnection + Send>(host: &dyn CoreHost<C>) {
    block_on(
        host.store()
            .unwrap()
            .host_write("test_register", async |conn| {
                accounts::create_tables(conn).await?;
                accounts::login_or_register(
                    conn,
                    &Principal {
                        issuer: "https://issuer.example".into(),
                        subject: "alice".into(),
                    },
                    || jazz::account_registry::AccountId(uuid::Uuid::new_v4()),
                )
                .await
                .map_err(accounts::storage_error)?;
                Ok(())
            }),
    )
    .unwrap();
}

/// Forget the stored stage, as a store from before this build has none.
fn clear_stage<C: SqlConnection + Send>(host: &dyn CoreHost<C>) {
    block_on(
        host.store()
            .unwrap()
            .host_write("test_clear_stage", async |conn| {
                conn.execute(
                    "DELETE FROM _jazz_host_device_account_settings WHERE name = 'classical-keys'",
                    [],
                )
                .await
                .map_err(accounts::storage_error)?;
                Ok(())
            }),
    )
    .unwrap();
}

/// Store `stage` in `host`'s store as a backend's setting is stored.
fn set_stage<C: SqlConnection + Send>(
    host: &dyn CoreHost<C>,
    stage: super::device_account_keys::ClassicalKeys,
    allow_lowering: bool,
) {
    block_on(host.store().unwrap().host_write("test_set", async |conn| {
        accounts::create_tables(conn).await?;
        super::device_account_keys::set_classical_keys(conn, stage, allow_lowering)
            .await
            .map_err(accounts::storage_error)
    }))
    .unwrap();
}

/// Reopen `host`'s core on its store, as a restarted host does.
fn reopen<C: SqlConnection + Send, H: CoreHost<C>>(host: &mut Host<C, H>, app: &LoadedApp) {
    host.core = None;
    let mut core = ServerCore::open(
        JazzSchema::new(app.current_schema()).unwrap(),
        host.host.store().unwrap(),
        true,
        Some(APP_NAME.to_owned()),
    )
    .unwrap();
    host.host.install_registry(&mut core).unwrap();
    host.core = Some(core);
}

/// A new app's core stores no stage when it opens: its first device-account
/// founding stores [`NEW_APP_STAGE`](super::device_account_keys::NEW_APP_STAGE),
/// in the founding's transaction, and it stays across a restart and later
/// foundings.
///
/// ```text
/// first deploy, registry empty ──► no stage stored (reads "accept")
/// first device account founded  ──► NEW_APP_STAGE stored
/// second founded, core reopened ──► still NEW_APP_STAGE
/// ```
#[test]
fn a_new_apps_first_device_founding_decides_its_stage() {
    use super::device_account_keys::NEW_APP_STAGE;
    fn check<C: SqlConnection + Send, H: CoreHost<C>>(name: &str, backing: H) {
        let mut host = Host::new(backing);
        let app = plain();
        host.deploy(&app.deployment_body(false)).unwrap();
        assert_eq!(
            stored_stage(&host.host),
            None,
            "{name}: open decides nothing"
        );
        register_external_login(&host.host);
        assert_eq!(
            stored_stage(&host.host),
            None,
            "{name}: an external login neither"
        );
        found_device_account(&host.host, 1);
        assert_eq!(stored_stage(&host.host), Some(NEW_APP_STAGE), "{name}");
        found_device_account(&host.host, 3);
        reopen(&mut host, &app);
        assert_eq!(stored_stage(&host.host), Some(NEW_APP_STAGE), "{name}");
    }
    check("native file", FileHost::new());
    check("durable object emulation", ObjectHost::new());
}

/// A core that opens on a registry already holding a device account (an
/// existing app, upgraded) stores `accept`, refusing no one it admitted
/// before. An external login alone doesn't make the app an existing one.
#[test]
fn an_existing_apps_core_stores_accept() {
    use super::device_account_keys::ClassicalKeys;
    fn check<C: SqlConnection + Send, H: CoreHost<C>>(name: &str, backing: H, device: bool) {
        let mut host = Host::new(backing);
        register_external_login(&host.host);
        if device {
            // Founded before this build: the registry holds a device account
            // and no stage.
            found_device_account(&host.host, 2);
            clear_stage(&host.host);
        }
        host.deploy(&plain().deployment_body(false)).unwrap();
        let expected = device.then_some(ClassicalKeys::Accept);
        assert_eq!(stored_stage(&host.host), expected, "{name}");
    }
    check("native file", FileHost::new(), true);
    check("durable object emulation", ObjectHost::new(), true);
    check("native file, external login only", FileHost::new(), false);
}

/// A backend's setting stored before the first founding wins, even a laxer
/// one: the founding stores nothing over it. Once the founding has stored
/// the new app's stage, a backend's setting only raises it, and lowers it
/// only when it says so (`allowLowering`).
#[test]
fn a_backend_setting_before_the_first_founding_wins() {
    use super::device_account_keys::{ClassicalKeys, NEW_APP_STAGE};
    fn check<C: SqlConnection + Send, H: CoreHost<C>>(name: &str, new: fn() -> H) {
        let app = plain();
        // Opened first without the option, then a backend sets "accept":
        // a preview or CLI deploy opening the core locks nothing in.
        let mut host = Host::new(new());
        host.deploy(&app.deployment_body(false)).unwrap();
        set_stage(&host.host, ClassicalKeys::Accept, false);
        found_device_account(&host.host, 4);
        reopen(&mut host, &app);
        assert_eq!(
            stored_stage(&host.host),
            Some(ClassicalKeys::Accept),
            "{name}: set before the founding"
        );

        // The founding first: a laxer setting doesn't lower it; an explicit
        // one does.
        let mut host = Host::new(new());
        host.deploy(&app.deployment_body(false)).unwrap();
        found_device_account(&host.host, 5);
        set_stage(&host.host, ClassicalKeys::Accept, false);
        assert_eq!(
            stored_stage(&host.host),
            Some(NEW_APP_STAGE.max(ClassicalKeys::Accept)),
            "{name}: a laxer setting after the founding"
        );
        set_stage(&host.host, ClassicalKeys::UnpublishedOnly, true);
        reopen(&mut host, &app);
        assert_eq!(
            stored_stage(&host.host),
            Some(ClassicalKeys::UnpublishedOnly),
            "{name}: lowered on purpose"
        );
    }
    check("native file", FileHost::new);
    check("durable object emulation", ObjectHost::new);
}

/// Two first foundings in one transaction (as two would run one after the
/// other on the store's one writer) store the stage once and both succeed;
/// a backend's setting and a founding in either order leave the stage the
/// first of them stored (the setting only raising a founding's).
#[test]
fn first_foundings_and_a_backend_setting_store_one_stage() {
    use super::device_account_keys::{ClassicalKeys, NEW_APP_STAGE};
    fn check<C: SqlConnection + Send, H: CoreHost<C>>(name: &str, new: fn() -> H) {
        let app = plain();
        let mut host = Host::new(new());
        host.deploy(&app.deployment_body(false)).unwrap();
        block_on(
            host.host
                .store()
                .unwrap()
                .host_write("test_two_foundings", async |conn| {
                    accounts::create_tables(conn).await?;
                    for subject in [6u8, 7] {
                        accounts::execute(
                            conn,
                            &jazz::account_registry::AccountCommand::FoundDeviceAccount {
                                principal: Principal {
                                    issuer: jazz::identity::DEVICE_ACCOUNT_ISSUER.into(),
                                    subject: uuid::Uuid::from_bytes([subject; 16]).to_string(),
                                },
                                app: *accounts::device_account_founding_app(APP_NAME).uuid(),
                            },
                        )
                        .await
                        .map_err(accounts::storage_error)?;
                    }
                    Ok(())
                }),
        )
        .unwrap();
        assert_eq!(stored_stage(&host.host), Some(NEW_APP_STAGE), "{name}");

        for (first_set, stage) in [
            (true, ClassicalKeys::UnpublishedOnly),
            (false, ClassicalKeys::UnpublishedOnly),
        ] {
            let mut host = Host::new(new());
            host.deploy(&app.deployment_body(false)).unwrap();
            if first_set {
                set_stage(&host.host, stage, false);
                found_device_account(&host.host, 8);
                assert_eq!(stored_stage(&host.host), Some(stage), "{name}: set first");
            } else {
                found_device_account(&host.host, 8);
                set_stage(&host.host, stage, false);
                assert_eq!(
                    stored_stage(&host.host),
                    Some(NEW_APP_STAGE.max(stage)),
                    "{name}: founded first"
                );
            }
        }
    }
    check("native file", FileHost::new);
    check("durable object emulation", ObjectHost::new);
}

/// A core opened for no app decides nothing.
#[test]
fn a_core_for_no_app_decides_nothing() {
    let host = FileHost::new();
    let _core = ServerCore::open(
        JazzSchema::new(plain().current_schema()).unwrap(),
        host.store().unwrap(),
        false,
        None,
    )
    .unwrap();
    assert_eq!(stored_stage(&host), None);
}

/// Notes routed by `column` to their project; `earlier`: the deployment
/// before it, routed by `project`, with a migration from it.
fn routed_notes(column: &str, earlier: bool) -> LoadedApp {
    let tables = |column: &str| {
        json!({
            "projects": { "columns": { "name": "string" }, "sharding": { "kind": "root" } },
            "notes": {
                "columns": { "title": "string", "project": "uuid", "billedTo": "uuid" },
                "relations": {
                    "in": { "rel": "projects", "column": "project" },
                    "billed": { "rel": "projects", "column": "billedTo" }
                },
                "sharding": { "kind": "routed", "column": column, "root": "projects" }
            }
        })
    };
    let mut app = json!({
        "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
        "tables": tables(column),
    });
    if earlier {
        app["history"] = json!({ "v1": { "tables": tables("project") } });
        app["migrations"] = json!([{ "from": "v1", "migrate": {} }]);
    }
    let open = json!({ "read": "true", "insert": "true", "update": "true", "delete": "true" });
    let permissions = permissions(json!({ "projects": open, "notes": open }));
    artifact::load(app.to_string().as_bytes(), permissions.as_bytes())
        .unwrap_or_else(|error| panic!("{error}"))
}

/// A deployment that changes only a routing column takes a migration, adds
/// no schema version, and is recorded with its own rule beside the one
/// before it. Alice's client opens on either deployment, also on a core
/// reopened on the store.
///
/// ```text
/// deploy 1: notes by project    ─┐ one version, two definitions,
/// deploy 2: notes by billedTo   ─┘ each with its rule and its bundle
/// ```
#[test]
fn a_routing_only_deployment_is_recorded_without_a_new_version() {
    fn check<C: SqlConnection + Send, H: CoreHost<C>>(name: &str, backing: H) {
        let first = routed_notes("project", false);
        let second = routed_notes("billedTo", true);
        let mut host = Host::new(backing);
        host.deploy(&first.deployment_body(false)).unwrap();

        // Edited in place, with no migration from what is deployed.
        let (status, refusal) = host
            .deploy(&routed_notes("billedTo", false).deployment_body(false))
            .unwrap_err();
        assert_eq!(status, 422, "{name}: {refusal}");
        assert_eq!(
            refusal["code"], "disconnected_migration_graph",
            "{name}: {refusal}"
        );

        let deployed = host.deploy(&second.deployment_body(false)).unwrap();
        assert_eq!(deployed["changed"], true, "{name}");
        assert_eq!(deployed["bundle"], second.bundle().to_hex(), "{name}");

        for reopened in [false, true] {
            if reopened {
                host.core = None;
                let genesis = JazzSchema::new(first.current_schema()).unwrap();
                let store = host.host.store().unwrap();
                let core =
                    ServerCore::open(genesis, store, true, Some(APP_NAME.to_owned())).unwrap();
                host.core = Some(core);
            }
            let core = host.core.as_mut().unwrap();
            let rows = block_on(core.db().catalogue()).unwrap();
            let versions = rows.schemas.iter().filter_map(|schema| schema.version);
            assert_eq!(versions.count(), 1, "{name}: one version");
            let mut routed_by = rows
                .schemas
                .iter()
                .map(|schema| {
                    let json = serde_json::to_value(&schema.schema).unwrap();
                    json["tables"]["notes"]["sharding"]["column"]
                        .as_str()
                        .unwrap_or_else(|| panic!("{name}: {json}"))
                        .to_owned()
                })
                .collect::<Vec<_>>();
            routed_by.sort();
            assert_eq!(routed_by, ["billedTo", "project"], "{name}: both rules");

            let alice = AuthorSubject::authenticated("https://idp.example", "alice").unwrap();
            for app in [&first, &second] {
                let trust = crate::runtime::CommitUnitTrust::Session;
                let opened = core.open_session(alice, BTreeMap::new(), Some(app.bundle()), trust);
                assert!(opened.is_ok(), "{name}: the bundle is served");
            }
            let again = host.deploy(&second.deployment_body(false)).unwrap();
            assert_eq!(again["changed"], false, "{name}");
        }
    }
    check("native file", FileHost::new());
    check("durable object emulation", ObjectHost::new());
}
